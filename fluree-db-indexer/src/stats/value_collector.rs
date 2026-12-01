//! Value frequencies from a graph's POST build.
//!
//! A POST merge yields each live row once in `(p_id, o_type, o_key)` order,
//! so a property's distinct values arrive as runs, already sorted: counting
//! a row is one comparison with the previous one, with no lookup. A property
//! with more distinct values than the cap, or an ineligible value kind, is
//! declined at the value that crosses it, and its remaining rows cost a
//! comparison each.

use fluree_db_core::value_counts::{ValueCount, ValueCounts, ValueState};
use std::sync::Arc;

/// See the [module docs](self).
#[derive(Debug)]
pub struct PostValueCounter {
    cap: usize,
    /// The property being counted, its values so far, or `None` once
    /// declined.
    current: Option<(u32, Option<Vec<ValueCount>>)>,
    finished: Vec<(u32, ValueState)>,
}

impl PostValueCounter {
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            current: None,
            finished: Vec::new(),
        }
    }

    /// Count one live row; rows must arrive in POST order.
    #[inline]
    pub fn record(&mut self, p_id: u32, o_type: u16, o_key: u64) {
        if self.current.as_ref().is_none_or(|(p, _)| *p != p_id) {
            self.finish_property();
            self.current = Some((p_id, Some(Vec::new())));
        }
        let (_, values) = self.current.as_mut().expect("set above");
        let Some(list) = values else {
            return;
        };
        match list.last_mut() {
            Some(last) if last.o_type == o_type && last.o_key == o_key => last.count += 1,
            _ => {
                if list.len() >= self.cap || !ValueCounts::eligible(o_type) {
                    *values = None;
                } else {
                    debug_assert!(
                        list.last()
                            .is_none_or(|l| (l.o_type, l.o_key) < (o_type, o_key)),
                        "rows out of POST order"
                    );
                    list.push(ValueCount {
                        o_type,
                        o_key,
                        count: 1,
                    });
                }
            }
        }
    }

    fn finish_property(&mut self) {
        let Some((p_id, values)) = self.current.take() else {
            return;
        };
        let state = match values {
            None => ValueState::Declined,
            Some(list) => ValueCounts::from_values(list, self.cap)
                .map_or(ValueState::Unknown, |t| ValueState::Exact(Arc::new(t))),
        };
        self.finished.push((p_id, state));
    }

    /// Every property seen, with its state, by `p_id`.
    pub fn finish(mut self) -> Vec<(u32, ValueState)> {
        self.finish_property();
        self.finished
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_core::o_type::OType;

    #[test]
    fn counts_runs_per_property_and_declines_past_the_cap() {
        let int = OType::XSD_INTEGER.as_u16();
        let iri = OType::IRI_REF.as_u16();
        let mut c = PostValueCounter::new(2);
        for (p, t, k) in [
            (1, int, 4),
            (1, int, 4),
            (1, iri, 2),
            (2, int, 1),
            (2, int, 2),
            (2, int, 3),
            (2, int, 3),
            (3, OType::NUM_BIG_INTEGER.as_u16(), 1),
        ] {
            c.record(p, t, k);
        }
        let out = c.finish();
        assert_eq!(out.len(), 3);
        let ValueState::Exact(t) = &out[0].1 else {
            panic!("{:?}", out[0]);
        };
        assert_eq!(
            t.values(),
            &[
                ValueCount {
                    o_type: int,
                    o_key: 4,
                    count: 2
                },
                ValueCount {
                    o_type: iri,
                    o_key: 2,
                    count: 1
                }
            ]
        );
        assert_eq!(out[1], (2, ValueState::Declined), "a third value");
        assert_eq!(out[2], (3, ValueState::Declined), "an arena handle");
    }
}
