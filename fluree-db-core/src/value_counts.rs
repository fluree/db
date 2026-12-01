//! Exact live value frequencies of one (graph, property) entry.
//!
//! [`ValueCounts`] maps each distinct live object value, as its index
//! identity `(o_type, o_key)`, to the number of live rows holding it. It is
//! kept only while the entry has at most a configured number of distinct
//! values, and only for value kinds whose `o_key` is the value's identity:
//! inline values and dictionary handles. An arena handle is not, so an
//! arena-backed value makes the table unavailable.
//!
//! Like [`IntegerSummary`](crate::integer_summary::IntegerSummary), a table
//! is present only when complete: built from a complete live population and
//! then moved by exact live-state deltas. A delta that exceeds the cap, names
//! an ineligible kind or removes a value the table lacks ends it, and nothing
//! but a complete population starts it again.

use crate::integer_summary::{read_uvarint, write_uvarint, IntegerSummaryDecodeError};
use crate::o_type::{DecodeKind, OType};
use std::fmt;
use std::sync::Arc;

/// The most distinct values a decoder accepts, whatever cap the writer used.
/// Bounds what a corrupt table can make a reader allocate.
pub const MAX_DECODED_VALUES: usize = 4096;

/// One distinct live value and its row count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValueCount {
    pub o_type: u16,
    pub o_key: u64,
    pub count: u64,
}

/// See the [module docs](self). Sorted by `(o_type, o_key)`, every count
/// positive.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ValueCounts(Vec<ValueCount>);

/// Why a delta ended a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueCountsEnd {
    /// A new value past the cap.
    OverCap,
    /// A value kind whose `o_key` is not its identity.
    Ineligible,
    /// A removal of a value the table does not hold, or a count past u64:
    /// the population was not the table's.
    Inconsistent,
}

/// Why an encoded table was rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueCountsDecodeError(String);

impl fmt::Display for ValueCountsDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "value counts: {}", self.0)
    }
}

impl std::error::Error for ValueCountsDecodeError {}

impl From<IntegerSummaryDecodeError> for ValueCountsDecodeError {
    fn from(e: IntegerSummaryDecodeError) -> Self {
        Self(e.to_string())
    }
}

fn malformed(msg: impl Into<String>) -> ValueCountsDecodeError {
    ValueCountsDecodeError(msg.into())
}

/// An entry's frequency state as the statistics store holds it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ValueState {
    /// Never established, or ended inconsistently: a complete live
    /// population may establish it.
    #[default]
    Unknown,
    Exact(Arc<ValueCounts>),
    /// More distinct values than the cap, or an ineligible kind: no build
    /// tries again until a full rebuild, since the entry's later shrinking
    /// cannot be seen without one.
    Declined,
}

impl ValueState {
    pub fn exact(&self) -> Option<&Arc<ValueCounts>> {
        match self {
            Self::Exact(t) => Some(t),
            _ => None,
        }
    }

    /// The state after a delta ended the table.
    pub fn ended(end: ValueCountsEnd) -> Self {
        match end {
            ValueCountsEnd::OverCap | ValueCountsEnd::Ineligible => Self::Declined,
            ValueCountsEnd::Inconsistent => Self::Unknown,
        }
    }
}

/// An entry's table as a stats snapshot carries it. `exact` holds for the
/// index snapshot's own stats; a copy merged with novelty keeps the base
/// table for estimates and clears it for the entries novelty touched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueTable {
    pub counts: Arc<ValueCounts>,
    pub exact: bool,
}

impl ValueCounts {
    /// Whether `o_type`'s `o_key` identifies its value, so equal values
    /// share one key.
    pub fn eligible(o_type: u16) -> bool {
        !matches!(
            OType::from_u16(o_type).decode_kind(),
            DecodeKind::Sentinel
                | DecodeKind::JsonArena
                | DecodeKind::VectorArena
                | DecodeKind::NumBigArena
                | DecodeKind::SpatialArena
        )
    }

    /// Whether `o_type`'s `o_key` is the value itself, not an id a
    /// dictionary or arena resolves: a table or an integer summary that
    /// counts such a value holds the value, so an erasure must reach it.
    pub fn key_is_value(o_type: u16) -> bool {
        matches!(
            OType::from_u16(o_type).decode_kind(),
            DecodeKind::Bool
                | DecodeKind::I64
                | DecodeKind::F64
                | DecodeKind::Decimal
                | DecodeKind::Date
                | DecodeKind::Time
                | DecodeKind::DateTime
                | DecodeKind::GYear
                | DecodeKind::GYearMonth
                | DecodeKind::GMonth
                | DecodeKind::GDay
                | DecodeKind::GMonthDay
                | DecodeKind::YearMonthDuration
                | DecodeKind::DayTimeDuration
                | DecodeKind::GeoPoint
        )
    }

    /// Build from values in any order; `None` when any is ineligible, has a
    /// zero count or repeats, or there are more than `cap`.
    pub fn from_values(values: impl IntoIterator<Item = ValueCount>, cap: usize) -> Option<Self> {
        let mut values: Vec<ValueCount> = values.into_iter().collect();
        values.sort_unstable_by_key(|v| (v.o_type, v.o_key));
        let table = Self(values);
        (table.len() <= cap && table.is_valid()).then_some(table)
    }

    pub fn values(&self) -> &[ValueCount] {
        &self.0
    }

    /// Distinct live values.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Live rows; `None` past u64.
    pub fn rows(&self) -> Option<u64> {
        self.0.iter().try_fold(0u64, |n, v| n.checked_add(v.count))
    }

    /// The live rows holding `(o_type, o_key)`.
    pub fn count_of(&self, o_type: u16, o_key: u64) -> u64 {
        self.position(o_type, o_key).map_or(0, |i| self.0[i].count)
    }

    fn position(&self, o_type: u16, o_key: u64) -> Result<usize, usize> {
        self.0
            .binary_search_by(|v| (v.o_type, v.o_key).cmp(&(o_type, o_key)))
    }

    /// Whether the table is canonical: strictly ordered, eligible, counts
    /// positive, rows within u64.
    pub fn is_valid(&self) -> bool {
        self.0
            .windows(2)
            .all(|w| (w[0].o_type, w[0].o_key) < (w[1].o_type, w[1].o_key))
            && self
                .0
                .iter()
                .all(|v| v.count > 0 && Self::eligible(v.o_type))
            && self.rows().is_some()
    }

    /// Apply one live row's change: `delta` +1 for a row that became live,
    /// -1 for one that stopped being live, 0 for neither. A new value past
    /// `cap` distinct ones, an ineligible kind or an inconsistent removal
    /// ends the table, which the caller must then discard.
    pub fn apply(
        &mut self,
        o_type: u16,
        o_key: u64,
        delta: i64,
        cap: usize,
    ) -> Result<(), ValueCountsEnd> {
        if delta == 0 {
            return Ok(());
        }
        if !Self::eligible(o_type) {
            return Err(ValueCountsEnd::Ineligible);
        }
        match (self.position(o_type, o_key), delta) {
            (Ok(i), 1) => {
                let v = &mut self.0[i];
                v.count = v.count.checked_add(1).ok_or(ValueCountsEnd::Inconsistent)?;
            }
            (Ok(i), -1) => {
                self.0[i].count -= 1;
                if self.0[i].count == 0 {
                    self.0.remove(i);
                }
            }
            (Err(i), 1) => {
                if self.0.len() >= cap {
                    return Err(ValueCountsEnd::OverCap);
                }
                self.0.insert(
                    i,
                    ValueCount {
                        o_type,
                        o_key,
                        count: 1,
                    },
                );
            }
            _ => return Err(ValueCountsEnd::Inconsistent),
        }
        Ok(())
    }

    /// The table of two disjoint populations' union, past `cap` distinct
    /// values an error.
    pub fn combine(&self, other: &Self, cap: usize) -> Result<Self, ValueCountsEnd> {
        let mut out = Vec::with_capacity(self.len().max(other.len()));
        let (mut a, mut b) = (self.0.iter().peekable(), other.0.iter().peekable());
        loop {
            let next = match (a.peek(), b.peek()) {
                (None, None) => break,
                (Some(_), None) => *a.next().unwrap(),
                (None, Some(_)) => *b.next().unwrap(),
                (Some(x), Some(y)) => match (x.o_type, x.o_key).cmp(&(y.o_type, y.o_key)) {
                    std::cmp::Ordering::Less => *a.next().unwrap(),
                    std::cmp::Ordering::Greater => *b.next().unwrap(),
                    std::cmp::Ordering::Equal => {
                        let (x, y) = (a.next().unwrap(), b.next().unwrap());
                        ValueCount {
                            count: x
                                .count
                                .checked_add(y.count)
                                .ok_or(ValueCountsEnd::Inconsistent)?,
                            ..*x
                        }
                    }
                },
            };
            if out.len() >= cap {
                return Err(ValueCountsEnd::OverCap);
            }
            out.push(next);
        }
        let table = Self(out);
        if table.rows().is_none() {
            return Err(ValueCountsEnd::Inconsistent);
        }
        Ok(table)
    }

    /// Append the table: the value count, then per value its `o_type`, its
    /// `o_key` (the gap from the previous key of the same `o_type`, else
    /// the key itself) and its count, each LEB128.
    pub fn encode(&self, buf: &mut Vec<u8>) {
        debug_assert!(self.is_valid(), "encoding an invalid {self:?}");
        write_uvarint(buf, self.0.len() as u128);
        let mut prev: Option<(u16, u64)> = None;
        for v in &self.0 {
            write_uvarint(buf, u128::from(v.o_type));
            let key = match prev {
                Some((t, k)) if t == v.o_type => v.o_key - k,
                _ => v.o_key,
            };
            write_uvarint(buf, u128::from(key));
            write_uvarint(buf, u128::from(v.count));
            prev = Some((v.o_type, v.o_key));
        }
    }

    /// Read a table written by [`Self::encode`] at `*pos`, advancing it.
    /// Rejects malformed varints, more than [`MAX_DECODED_VALUES`] values
    /// and a table that fails [`Self::is_valid`].
    pub fn decode(data: &[u8], pos: &mut usize) -> Result<Self, ValueCountsDecodeError> {
        let n = read_uvarint(data, pos)?;
        if n > MAX_DECODED_VALUES as u128 {
            return Err(malformed(format!("{n} values exceed the decode limit")));
        }
        let mut values = Vec::with_capacity(n as usize);
        let mut prev: Option<(u16, u64)> = None;
        for _ in 0..n {
            let o_type = u16::try_from(read_uvarint(data, pos)?)
                .map_err(|_| malformed("o_type exceeds u16"))?;
            let key = u64::try_from(read_uvarint(data, pos)?)
                .map_err(|_| malformed("o_key exceeds u64"))?;
            let o_key = match prev {
                Some((t, k)) if t == o_type => {
                    if key == 0 {
                        return Err(malformed("a repeated value"));
                    }
                    k.checked_add(key)
                        .ok_or_else(|| malformed("o_key gap exceeds u64"))?
                }
                _ => key,
            };
            let count = u64::try_from(read_uvarint(data, pos)?)
                .map_err(|_| malformed("count exceeds u64"))?;
            values.push(ValueCount {
                o_type,
                o_key,
                count,
            });
            prev = Some((o_type, o_key));
        }
        let table = Self(values);
        if !table.is_valid() {
            return Err(malformed(
                "values out of order, ineligible, uncounted or past u64 rows",
            ));
        }
        Ok(table)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INT: u16 = OType::XSD_INTEGER.as_u16();
    const IRI: u16 = OType::IRI_REF.as_u16();

    fn v(o_type: u16, o_key: u64, count: u64) -> ValueCount {
        ValueCount {
            o_type,
            o_key,
            count,
        }
    }

    fn round_trip(t: &ValueCounts) {
        let mut buf = Vec::new();
        t.encode(&mut buf);
        let mut pos = 0;
        assert_eq!(ValueCounts::decode(&buf, &mut pos).as_ref(), Ok(t));
        assert_eq!(pos, buf.len());
    }

    #[test]
    fn round_trips() {
        round_trip(&ValueCounts::default());
        round_trip(
            &ValueCounts::from_values(
                [
                    v(IRI, 9, 1),
                    v(INT, u64::MAX, u64::MAX - 11),
                    v(INT, 0, 3),
                    v(IRI, 2, 7),
                ],
                8,
            )
            .unwrap(),
        );
    }

    #[test]
    fn rejects_a_table_that_is_not_canonical() {
        let encode = |values: &[(u16, u64, u64)]| {
            let mut buf = Vec::new();
            write_uvarint(&mut buf, values.len() as u128);
            for &(t, k, c) in values {
                write_uvarint(&mut buf, u128::from(t));
                write_uvarint(&mut buf, u128::from(k));
                write_uvarint(&mut buf, u128::from(c));
            }
            ValueCounts::decode(&buf, &mut 0)
        };
        assert!(encode(&[(INT, 1, 1), (IRI, 1, 1)]).is_ok());
        assert!(encode(&[(INT, 1, 0)]).is_err(), "a zero count");
        assert!(encode(&[(INT, 1, 1), (INT, 0, 1)]).is_err(), "a repeat");
        assert!(encode(&[(IRI, 1, 1), (INT, 1, 1)]).is_err(), "out of order");
        let arena = OType::NUM_BIG_INTEGER.as_u16();
        assert!(encode(&[(arena, 1, 1)]).is_err(), "an arena handle");
        assert!(
            encode(&[(INT, u64::MAX, 1), (INT, 1, 1)]).is_err(),
            "a gap past u64"
        );
        assert!(
            encode(&[(INT, 1, u64::MAX), (IRI, 1, 1)]).is_err(),
            "rows past u64"
        );
        let mut huge = Vec::new();
        write_uvarint(&mut huge, MAX_DECODED_VALUES as u128 + 1);
        assert!(ValueCounts::decode(&huge, &mut 0).is_err(), "too many");
    }

    #[test]
    fn deltas_track_a_live_population() {
        let mut t = ValueCounts::default();
        t.apply(INT, 5, 1, 2).unwrap();
        t.apply(INT, 5, 1, 2).unwrap();
        t.apply(IRI, 1, 1, 2).unwrap();
        assert_eq!(t.apply(INT, 6, 1, 2), Err(ValueCountsEnd::OverCap));
        assert_eq!(t.count_of(INT, 5), 2);
        t.apply(IRI, 1, -1, 2).unwrap();
        assert_eq!(t.len(), 1, "a value at zero leaves the table");
        t.apply(INT, 6, 1, 2).unwrap();
        t.apply(INT, 7, 0, 2).unwrap();
        assert_eq!(t.rows(), Some(3));
        assert_eq!(
            t.apply(INT, 9, -1, 2),
            Err(ValueCountsEnd::Inconsistent),
            "removing a value never added"
        );
        let arena = OType::NUM_BIG_INTEGER.as_u16();
        assert_eq!(t.apply(arena, 1, 1, 2), Err(ValueCountsEnd::Ineligible));
    }

    #[test]
    fn combines_disjoint_populations() {
        let a = ValueCounts::from_values([v(INT, 1, 2), v(INT, 3, 1)], 4).unwrap();
        let b = ValueCounts::from_values([v(INT, 2, 1), v(INT, 3, 4)], 4).unwrap();
        let ab = a.combine(&b, 3).unwrap();
        assert_eq!(ab.values(), &[v(INT, 1, 2), v(INT, 2, 1), v(INT, 3, 5)]);
        assert_eq!(a.combine(&b, 2), Err(ValueCountsEnd::OverCap));
    }
}
