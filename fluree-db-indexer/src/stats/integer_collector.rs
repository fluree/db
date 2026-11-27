//! Integer summaries from a stream of unique live facts.
//!
//! An import's SPOT merge yields each live fact once, after cross-chunk
//! duplicates collapse, so counting what it yields gives each entry's exact
//! live population; the import's per-chunk stats hooks see the duplicates.
//!
//! Records arrive in subject order, so the property changes from one record to
//! the next: the current graph's entries are a dense scratch array indexed by
//! `p_id` rather than a map lookup per record. A dedicated graph's build sees
//! one graph and the pooled build sees its graphs one after another (`Gspo`),
//! so when the graph changes the entries it touched move out to a map and
//! the scratch is reset and reused. Retained memory is one array the width
//! of the predicate table plus one slot per entry seen, however many graphs
//! there are. A graph seen again later still counts correctly; its entries
//! combine with what it left.

use fluree_db_binary_index::format::stats_store::StatsKey;
use fluree_db_core::integer_summary::IntegerSummary;
use fluree_db_core::GraphId;
use rustc_hash::FxHashMap;

#[derive(Debug, Clone, Copy, Default)]
enum Slot {
    #[default]
    Unseen,
    Known(IntegerSummary),
    /// A value past the summary's bounds: the entry stays unknown.
    Unknown,
}

impl Slot {
    fn combine(self, other: Slot) -> Slot {
        match (self, other) {
            (Slot::Unseen, s) | (s, Slot::Unseen) => s,
            (Slot::Known(a), Slot::Known(b)) => a.combine(b).map_or(Slot::Unknown, Slot::Known),
            _ => Slot::Unknown,
        }
    }
}

/// See the [module docs](self).
#[derive(Debug, Default)]
pub struct IntegerSummaryCollector {
    /// The graph `scratch` holds.
    current: Option<GraphId>,
    scratch: Vec<Slot>,
    /// The `p_id`s `scratch` holds an entry for.
    touched: Vec<u32>,
    finished: FxHashMap<StatsKey, Slot>,
}

impl IntegerSummaryCollector {
    /// Count one live fact of `(g_id, p_id)`; `integer` is its value when in
    /// the integer family.
    #[inline]
    pub fn record(&mut self, g_id: GraphId, p_id: u32, integer: Option<i64>) {
        if self.current != Some(g_id) {
            self.finish_graph();
            self.current = Some(g_id);
        }
        let i = p_id as usize;
        if i >= self.scratch.len() {
            self.scratch.resize(i + 1, Slot::Unseen);
        }
        let slot = &mut self.scratch[i];
        let prior = match *slot {
            Slot::Unseen => {
                self.touched.push(p_id);
                IntegerSummary::EMPTY
            }
            Slot::Known(s) => s,
            Slot::Unknown => return,
        };
        *slot = prior.apply(1, integer).map_or(Slot::Unknown, Slot::Known);
    }

    fn finish_graph(&mut self) {
        let Some(g_id) = self.current.take() else {
            return;
        };
        for p_id in self.touched.drain(..) {
            let slot = std::mem::take(&mut self.scratch[p_id as usize]);
            let entry = self.finished.entry(StatsKey { g_id, p_id }).or_default();
            *entry = entry.combine(slot);
        }
    }

    /// Every entry seen, with its summary or `None` when unknown, in key
    /// order.
    pub fn into_summaries(mut self) -> impl Iterator<Item = (StatsKey, Option<IntegerSummary>)> {
        self.finish_graph();
        let mut entries: Vec<_> = self
            .finished
            .into_iter()
            .map(|(key, slot)| match slot {
                Slot::Known(s) => (key, Some(s)),
                _ => (key, None),
            })
            .collect();
        entries.sort_unstable_by_key(|(key, _)| (key.g_id, key.p_id));
        entries.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_each_graph_and_property_apart() {
        let mut c = IntegerSummaryCollector::default();
        c.record(0, 3, Some(5));
        c.record(0, 1, None);
        c.record(7, 3, Some(-2));
        c.record(0, 3, Some(i64::MAX));
        c.record(0, 3, Some(1));
        let got: Vec<_> = c.into_summaries().collect();
        let key = |g_id, p_id| StatsKey { g_id, p_id };
        assert_eq!(
            got,
            vec![
                (
                    key(0, 1),
                    Some(IntegerSummary {
                        integers: 0,
                        others: 1,
                        sum: 0
                    })
                ),
                (
                    key(0, 3),
                    Some(IntegerSummary {
                        integers: 3,
                        others: 0,
                        sum: 6 + i128::from(i64::MAX)
                    })
                ),
                (
                    key(7, 3),
                    Some(IntegerSummary {
                        integers: 1,
                        others: 0,
                        sum: -2
                    })
                ),
            ]
        );
    }
}
