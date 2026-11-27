//! Integer summaries from a stream of unique live facts.
//!
//! An import's SPOT merge yields each live fact once, after cross-chunk
//! duplicates collapse, so counting what it yields gives each entry's exact
//! live population; the import's per-chunk stats hooks see the duplicates.
//! Records arrive in subject order, so the property changes from one record to
//! the next: entries are a dense array per graph, indexed by `p_id`, rather
//! than a map lookup per record.

use fluree_db_binary_index::format::stats_store::StatsKey;
use fluree_db_core::integer_summary::IntegerSummary;
use fluree_db_core::GraphId;

#[derive(Debug, Clone, Copy, Default)]
enum Slot {
    #[default]
    Unseen,
    Known(IntegerSummary),
    /// A value past the summary's bounds: the entry stays unknown.
    Unknown,
}

/// See the [module docs](self).
#[derive(Debug, Default)]
pub struct IntegerSummaryCollector {
    graphs: Vec<(GraphId, Vec<Slot>)>,
    /// Index into `graphs` of the last record's graph.
    current: usize,
}

impl IntegerSummaryCollector {
    /// Count one live fact of `(g_id, p_id)`; `integer` is its value when in
    /// the integer family.
    #[inline]
    pub fn record(&mut self, g_id: GraphId, p_id: u32, integer: Option<i64>) {
        let slots = self.slots(g_id);
        let i = p_id as usize;
        if i >= slots.len() {
            slots.resize(i + 1, Slot::Unseen);
        }
        let slot = &mut slots[i];
        let prior = match *slot {
            Slot::Unseen => IntegerSummary::EMPTY,
            Slot::Known(s) => s,
            Slot::Unknown => return,
        };
        *slot = prior.apply(1, integer).map_or(Slot::Unknown, Slot::Known);
    }

    #[inline]
    fn slots(&mut self, g_id: GraphId) -> &mut Vec<Slot> {
        if self
            .graphs
            .get(self.current)
            .is_none_or(|(g, _)| *g != g_id)
        {
            self.current = match self.graphs.iter().position(|(g, _)| *g == g_id) {
                Some(i) => i,
                None => {
                    self.graphs.push((g_id, Vec::new()));
                    self.graphs.len() - 1
                }
            };
        }
        &mut self.graphs[self.current].1
    }

    /// Every entry seen, with its summary or `None` when unknown.
    pub fn into_summaries(self) -> impl Iterator<Item = (StatsKey, Option<IntegerSummary>)> {
        self.graphs.into_iter().flat_map(|(g_id, slots)| {
            slots
                .into_iter()
                .enumerate()
                .filter_map(move |(p_id, slot)| {
                    let key = StatsKey {
                        g_id,
                        p_id: p_id as u32,
                    };
                    match slot {
                        Slot::Unseen => None,
                        Slot::Known(s) => Some((key, Some(s))),
                        Slot::Unknown => Some((key, None)),
                    }
                })
        })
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
                        integers: 2,
                        others: 0,
                        sum: 5 + i128::from(i64::MAX)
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
