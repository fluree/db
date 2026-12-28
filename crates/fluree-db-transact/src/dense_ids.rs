//! Dense numbers for many distinct keys, so that state about each can live in
//! arrays, and work split across threads when there is enough of it.

use hashbrown::HashTable;
use rayon::prelude::*;
use std::ops::Range;

/// Below this many items, work stays on the calling thread: a transaction's
/// lists are found there, so it never waits on the shared thread pool.
pub(crate) const PARALLEL_FROM: usize = 1 << 16;

/// `work` over `0..len`, in ranges run across threads when `len` is large;
/// the ranges' results in order.
pub(crate) fn for_ranges<T: Send>(len: usize, work: impl Fn(Range<usize>) -> T + Sync) -> Vec<T> {
    if len < PARALLEL_FROM {
        return vec![work(0..len)];
    }
    let step = len.div_ceil(rayon::current_num_threads() * 4).max(4096);
    (0..len.div_ceil(step))
        .into_par_iter()
        .map(|k| work(k * step..((k + 1) * step).min(len)))
        .collect()
}

/// Shards a large [`DenseIds`] is built in, one table each.
const SHARDS: usize = 64;

/// A key's shard, by bits of its hash a shard's table does not use: those
/// take the low bits for the bucket and the top seven for the tag.
fn shard_of(hash: u64) -> usize {
    (hash >> 32) as usize % SHARDS
}

/// Distinct keys numbered `0..len`. Callers hash keys themselves, with a
/// good 64-bit hash, and say how a stored key matches.
pub(crate) struct DenseIds<K> {
    shards: Vec<HashTable<(u64, K, u32)>>,
    offsets: Vec<u32>,
    len: usize,
}

impl<K: Send + Sync> DenseIds<K> {
    /// The distinct keys of `items`, each given with its hash: `matches`
    /// says whether a stored key is an item's, `own` stores the first of
    /// each. Many items are numbered in shards across threads.
    pub(crate) fn new<T: Send + Sync>(
        mut items: Vec<(u64, T)>,
        matches: impl Fn(&K, &T) -> bool + Sync,
        own: impl Fn(&T) -> K + Sync,
    ) -> Self {
        let table = |items: &[(u64, T)]| {
            let mut table = HashTable::with_capacity(items.len());
            for (hash, item) in items {
                let hash = *hash;
                if table
                    .find(hash, |(h, k, _)| *h == hash && matches(k, item))
                    .is_none()
                {
                    let id = table.len() as u32;
                    table.insert_unique(hash, (hash, own(item), id), |e| e.0);
                }
            }
            table
        };
        let shards = if items.len() < PARALLEL_FROM {
            vec![table(&items)]
        } else {
            items.par_sort_unstable_by_key(|(hash, _)| shard_of(*hash));
            let mut slices = Vec::with_capacity(SHARDS);
            let mut rest = &items[..];
            for shard in 0..SHARDS {
                let (here, after) =
                    rest.split_at(rest.partition_point(|(hash, _)| shard_of(*hash) == shard));
                slices.push(here);
                rest = after;
            }
            slices.into_par_iter().map(table).collect()
        };
        let mut offsets = Vec::with_capacity(shards.len());
        let mut len = 0;
        for shard in &shards {
            offsets.push(len as u32);
            len += shard.len();
        }
        Self {
            shards,
            offsets,
            len,
        }
    }

    /// The number of the key with hash `hash` that `matches`, if any.
    pub(crate) fn get(&self, hash: u64, matches: impl Fn(&K) -> bool) -> Option<u32> {
        let shard = if self.shards.len() == 1 {
            0
        } else {
            shard_of(hash)
        };
        self.shards[shard]
            .find(hash, |(h, k, _)| *h == hash && matches(k))
            .map(|(_, _, id)| self.offsets[shard] + id)
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(k: &u64) -> u64 {
        xxhash_rust::xxh3::xxh3_64(&k.to_le_bytes())
    }

    fn numbered(keys: &[u64]) -> DenseIds<u64> {
        DenseIds::new(
            keys.iter().map(|k| (hash(k), *k)).collect(),
            |a, b| a == b,
            |k| *k,
        )
    }

    #[test]
    fn distinct_keys_get_distinct_dense_numbers_in_one_table_or_many() {
        for n in [0, 10, PARALLEL_FROM + 1000] {
            let keys: Vec<u64> = (0..n as u64).flat_map(|k| [k, k]).collect();
            let ids = numbered(&keys);
            assert_eq!(ids.len(), n);
            let mut seen = vec![false; n];
            for k in 0..n as u64 {
                let id = ids.get(hash(&k), |s| *s == k).expect("numbered") as usize;
                assert!(!std::mem::replace(&mut seen[id], true), "{k} shares {id}");
            }
            assert_eq!(ids.get(hash(&(n as u64)), |s| *s == n as u64), None);
        }
    }

    #[test]
    fn ranges_cover_every_index_once_in_order() {
        for len in [0, 5, PARALLEL_FROM * 3 + 7] {
            let parts = for_ranges(len, |r| r);
            let flat: Vec<usize> = parts.into_iter().flatten().collect();
            assert_eq!(flat, (0..len).collect::<Vec<_>>());
        }
    }
}
