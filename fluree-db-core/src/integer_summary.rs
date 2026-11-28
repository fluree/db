//! Exact live summary of one (graph, property) entry's integer values.
//!
//! `integers` counts the live values in the embedded integer family (the
//! `o_type`s that decode as an i64), `sum` adds them, and `others` counts every
//! other live value. An aggregate over the property can be answered from the
//! summary only when `others == 0`, so eligibility never depends on the entry's
//! own row count.
//!
//! The summary is present only when complete: built from a complete live
//! population and then kept current by exact live-state deltas. An entry
//! without one is unknown, and ordinary deltas never make it known again; a
//! delta that would leave the bounds below discards the summary instead of
//! wrapping. At most `u64::MAX` i64 values sum within an i128, so `sum` cannot
//! overflow while `integers` holds.

use std::fmt;

/// See the [module docs](self).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct IntegerSummary {
    pub integers: u64,
    pub others: u64,
    pub sum: i128,
}

/// Why an encoded summary was rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntegerSummaryDecodeError(String);

impl fmt::Display for IntegerSummaryDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "integer summary: {}", self.0)
    }
}

impl std::error::Error for IntegerSummaryDecodeError {}

fn malformed(msg: impl Into<String>) -> IntegerSummaryDecodeError {
    IntegerSummaryDecodeError(msg.into())
}

impl IntegerSummary {
    pub const EMPTY: Self = Self {
        integers: 0,
        others: 0,
        sum: 0,
    };

    /// Whether the counts admit the sum: none without integers, and within
    /// `integers` times the i64 range.
    pub fn is_valid(&self) -> bool {
        let n = i128::from(self.integers);
        self.sum >= n * i128::from(i64::MIN) && self.sum <= n * i128::from(i64::MAX)
    }

    /// Whether every live value is an integer, so SUM and AVG over the entry
    /// can be answered from it.
    pub fn all_integers(&self) -> bool {
        self.others == 0
    }

    /// Apply one live value's change: `delta` is +1 for a value that became
    /// live, -1 for one that stopped being live, and `integer` its value when
    /// it is in the integer family. `None` when the result leaves the bounds,
    /// which can only follow from an incomplete population: the caller must
    /// then discard the summary.
    #[must_use]
    pub fn apply(self, delta: i64, integer: Option<i64>) -> Option<Self> {
        let mut next = self;
        match (delta, integer) {
            (0, _) => {}
            (1, Some(v)) => {
                next.integers = next.integers.checked_add(1)?;
                next.sum = next.sum.checked_add(i128::from(v))?;
            }
            (-1, Some(v)) => {
                next.integers = next.integers.checked_sub(1)?;
                next.sum = next.sum.checked_sub(i128::from(v))?;
            }
            (1, None) => next.others = next.others.checked_add(1)?,
            (-1, None) => next.others = next.others.checked_sub(1)?,
            _ => return None,
        }
        next.is_valid().then_some(next)
    }

    /// An object's value when it is in the integer family: an `o_type` that
    /// decodes as i64, which every SUM lane reads as an `xsd:integer`.
    #[inline]
    pub fn integer_of(o_type: u16, o_key: u64) -> Option<i64> {
        (crate::o_type::OType::from_u16(o_type).decode_kind() == crate::o_type::DecodeKind::I64)
            .then(|| crate::value_id::ObjKey::from_u64(o_key).decode_i64())
    }

    /// This summary less `part`, a sub-population of it. `None` when `part`
    /// is not one.
    #[must_use]
    pub fn remove(self, part: Self) -> Option<Self> {
        let next = Self {
            integers: self.integers.checked_sub(part.integers)?,
            others: self.others.checked_sub(part.others)?,
            sum: self.sum.checked_sub(part.sum)?,
        };
        next.is_valid().then_some(next)
    }

    /// The summary of two disjoint populations' union. `None` past the
    /// bounds.
    #[must_use]
    pub fn combine(self, other: Self) -> Option<Self> {
        let next = Self {
            integers: self.integers.checked_add(other.integers)?,
            others: self.others.checked_add(other.others)?,
            sum: self.sum.checked_add(other.sum)?,
        };
        next.is_valid().then_some(next)
    }

    /// The number of live values the summary describes.
    pub fn values(&self) -> Option<u64> {
        self.integers.checked_add(self.others)
    }

    /// Append the summary: `integers` and `others` as LEB128, then `sum`
    /// zigzagged to LEB128.
    pub fn encode(&self, buf: &mut Vec<u8>) {
        debug_assert!(self.is_valid(), "encoding an invalid {self:?}");
        write_uvarint(buf, u128::from(self.integers));
        write_uvarint(buf, u128::from(self.others));
        write_uvarint(buf, zigzag(self.sum));
    }

    /// Read a summary written by [`Self::encode`] at `*pos`, advancing it.
    /// Rejects truncated, overlong or non-canonical varints and a summary
    /// that fails [`Self::is_valid`].
    pub fn decode(data: &[u8], pos: &mut usize) -> Result<Self, IntegerSummaryDecodeError> {
        let integers = u64::try_from(read_uvarint(data, pos)?)
            .map_err(|_| malformed("integer count exceeds u64"))?;
        let others = u64::try_from(read_uvarint(data, pos)?)
            .map_err(|_| malformed("other-value count exceeds u64"))?;
        let sum = unzigzag(read_uvarint(data, pos)?);
        let summary = Self {
            integers,
            others,
            sum,
        };
        if !summary.is_valid() {
            return Err(malformed(format!("{summary:?} is out of bounds")));
        }
        Ok(summary)
    }
}

fn zigzag(v: i128) -> u128 {
    ((v << 1) ^ (v >> 127)) as u128
}

fn unzigzag(v: u128) -> i128 {
    ((v >> 1) as i128) ^ -((v & 1) as i128)
}

pub(crate) fn write_uvarint(buf: &mut Vec<u8>, mut v: u128) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

/// The most bytes a u128 takes: 19 × 7 = 133 bits.
const MAX_VARINT_BYTES: usize = 19;

pub(crate) fn read_uvarint(
    data: &[u8],
    pos: &mut usize,
) -> Result<u128, IntegerSummaryDecodeError> {
    let mut value: u128 = 0;
    for i in 0..MAX_VARINT_BYTES {
        let byte = *data
            .get(*pos)
            .ok_or_else(|| malformed("truncated varint"))?;
        *pos += 1;
        let bits = u128::from(byte & 0x7F);
        let shift = 7 * i as u32;
        if shift == 126 && bits > 0b11 {
            return Err(malformed("varint exceeds 128 bits"));
        }
        value |= bits << shift;
        if byte & 0x80 == 0 {
            if i > 0 && byte == 0 {
                return Err(malformed("non-canonical varint"));
            }
            return Ok(value);
        }
    }
    Err(malformed("varint longer than 19 bytes"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(s: IntegerSummary) {
        let mut buf = Vec::new();
        s.encode(&mut buf);
        let mut pos = 0;
        assert_eq!(IntegerSummary::decode(&buf, &mut pos), Ok(s));
        assert_eq!(pos, buf.len());
    }

    #[test]
    fn round_trips_at_the_bounds() {
        round_trip(IntegerSummary::EMPTY);
        round_trip(IntegerSummary {
            integers: 3,
            others: 7,
            sum: -42,
        });
        round_trip(IntegerSummary {
            integers: u64::MAX,
            others: u64::MAX,
            sum: i128::from(u64::MAX) * i128::from(i64::MAX),
        });
        round_trip(IntegerSummary {
            integers: u64::MAX,
            others: 0,
            sum: i128::from(u64::MAX) * i128::from(i64::MIN),
        });
    }

    #[test]
    fn rejects_a_sum_its_counts_cannot_hold() {
        let mut buf = Vec::new();
        write_uvarint(&mut buf, 0);
        write_uvarint(&mut buf, 5);
        write_uvarint(&mut buf, zigzag(1));
        assert!(
            IntegerSummary::decode(&buf, &mut 0).is_err(),
            "no integers, sum 1"
        );

        let mut buf = Vec::new();
        write_uvarint(&mut buf, 1);
        write_uvarint(&mut buf, 0);
        write_uvarint(&mut buf, zigzag(i128::from(i64::MAX) + 1));
        assert!(
            IntegerSummary::decode(&buf, &mut 0).is_err(),
            "one integer past i64"
        );
    }

    #[test]
    fn rejects_malformed_varints() {
        assert!(read_uvarint(&[0x80], &mut 0).is_err(), "truncated");
        assert!(
            read_uvarint(&[0x80, 0x00], &mut 0).is_err(),
            "non-canonical"
        );
        assert!(read_uvarint(&[0xFF; 20], &mut 0).is_err(), "overlong");
        let mut past = vec![0xFF; 18];
        past.push(0x04);
        assert!(read_uvarint(&past, &mut 0).is_err(), "past 128 bits");
        let mut max = Vec::new();
        write_uvarint(&mut max, u128::MAX);
        assert_eq!(read_uvarint(&max, &mut 0), Ok(u128::MAX));
    }

    #[test]
    fn deltas_track_a_live_population() {
        let s = IntegerSummary::EMPTY
            .apply(1, Some(i64::MAX))
            .and_then(|s| s.apply(1, Some(i64::MAX)))
            .and_then(|s| s.apply(1, None))
            .unwrap();
        assert_eq!(s.sum, 2 * i128::from(i64::MAX));
        assert!(!s.all_integers());
        // Deleting the last non-integer value makes the population eligible.
        let s = s.apply(-1, None).unwrap();
        assert!(s.all_integers());
        assert_eq!(s.apply(0, Some(5)), Some(s), "a zero delta changes nothing");
    }

    #[test]
    fn a_delta_its_population_cannot_hold_discards_the_summary() {
        assert_eq!(
            IntegerSummary::EMPTY.apply(-1, Some(1)),
            None,
            "integer underflow"
        );
        assert_eq!(
            IntegerSummary::EMPTY.apply(-1, None),
            None,
            "other underflow"
        );
        let one = IntegerSummary::EMPTY.apply(1, Some(5)).unwrap();
        assert_eq!(one.apply(-1, Some(4)), None, "removing a value never added");
        assert_eq!(one.apply(2, Some(5)), None, "a delta other than ±1");
    }
}
