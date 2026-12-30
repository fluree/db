//! Accumulated derived facts with deduplication.
//!
//! The DerivedSet tracks all facts derived during reasoning, providing
//! efficient deduplication and predicate-indexed lookups for rule joins.

use fluree_db_core::flake::Flake;
use fluree_db_core::value::FlakeValue;
use fluree_db_core::Sid;
use hashbrown::{HashMap, HashSet};

/// Accumulated derived facts with deduplication
#[derive(Debug, Default)]
pub struct DerivedSet {
    /// All derived flakes
    flakes: Vec<Flake>,
    /// Set of (s, p, o) tuples for deduplication
    /// We use a simplified key: (s, p, o_hash) where o_hash is [`Self::term_hash`]
    seen: HashSet<(Sid, Sid, u64)>,
    /// Index by predicate for join lookups
    by_p: HashMap<Sid, Vec<usize>>,
    /// Index by (predicate, subject) for join lookups
    by_ps: HashMap<(Sid, Sid), Vec<usize>>,
    /// Index by (predicate, object) for join lookups (Ref objects only)
    by_po: HashMap<(Sid, Sid), Vec<usize>>,
    /// Content keys of base (seed) facts. Facts matching a base key are
    /// kept for joins/dedup but excluded from the emitted overlay — they
    /// already exist in the database.
    base_keys: HashSet<(Sid, Sid, u64)>,
    /// Aligned with `flakes`: true when the flake matched a base key at insert.
    is_base: Vec<bool>,
    /// Number of entries in `flakes` flagged as base facts.
    base_count: usize,
    /// Approximate heap footprint of every flake held, for the memory budget.
    approx_bytes: usize,
}

impl DerivedSet {
    pub fn new() -> Self {
        Self::default()
    }

    /// Compute a hash key for a flake's object
    pub(crate) fn object_hash(o: &FlakeValue) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        match o {
            FlakeValue::Ref(sid) => {
                0u8.hash(&mut hasher);
                sid.namespace_code.hash(&mut hasher);
                sid.name.hash(&mut hasher);
            }
            FlakeValue::Long(v) => {
                1u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::Double(v) => {
                2u8.hash(&mut hasher);
                // One key per stored value: every NaN, and -0.0 with 0.0.
                fluree_db_core::value_id::canonical_f64_bits(*v).hash(&mut hasher);
            }
            FlakeValue::Boolean(v) => {
                3u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::String(v) => {
                4u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::Json(v) => {
                5u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::Vector(v) => {
                6u8.hash(&mut hasher);
                for f in v.iter() {
                    f.to_bits().hash(&mut hasher);
                }
            }
            FlakeValue::TripleTerm(t) => {
                40u8.hash(&mut hasher);
                Self::object_hash(&FlakeValue::Ref(t.s.clone())).hash(&mut hasher);
                Self::object_hash(&FlakeValue::Ref(t.p.clone())).hash(&mut hasher);
                Self::object_hash(&t.o).hash(&mut hasher);
                t.dt.namespace_code.hash(&mut hasher);
                t.dt.name.hash(&mut hasher);
                t.lang.hash(&mut hasher);
            }
            FlakeValue::Null => {
                7u8.hash(&mut hasher);
            }
            FlakeValue::BigInt(v) => {
                8u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::Decimal(v) => {
                9u8.hash(&mut hasher);
                v.to_string().hash(&mut hasher);
            }
            FlakeValue::DateTime(v) => {
                10u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::Date(v) => {
                11u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::Time(v) => {
                12u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::GYear(v) => {
                13u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::GYearMonth(v) => {
                14u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::GMonth(v) => {
                15u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::GDay(v) => {
                16u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::GMonthDay(v) => {
                17u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::YearMonthDuration(v) => {
                18u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::DayTimeDuration(v) => {
                19u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::Duration(v) => {
                20u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            FlakeValue::GeoPoint(v) => {
                21u8.hash(&mut hasher);
                v.hash(&mut hasher);
            }
        }
        hasher.finish()
    }

    /// The object part of a fact's key.
    ///
    /// An IRI object is identified by itself. A literal also carries its
    /// datatype and language tag.
    pub(crate) fn term_hash(flake: &Flake) -> u64 {
        use std::hash::{Hash, Hasher};
        let value = Self::object_hash(&flake.o);
        if matches!(flake.o, FlakeValue::Ref(_)) {
            return value;
        }
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        value.hash(&mut hasher);
        flake.dt.hash(&mut hasher);
        flake
            .m
            .as_ref()
            .and_then(|m| m.lang.as_ref())
            .hash(&mut hasher);
        hasher.finish()
    }

    /// Register a base (seed) fact's content key.
    ///
    /// Any fact later added with the same (s, p, o) content is retained for
    /// rule joins but treated as pre-existing: it does not count toward
    /// derived totals and is excluded from [`Self::into_derived_flakes`].
    pub fn register_base(&mut self, flake: &Flake) {
        self.base_keys
            .insert((flake.s.clone(), flake.p.clone(), Self::term_hash(flake)));
    }

    /// Try to add a flake, returns true if it was new
    pub fn try_add(&mut self, flake: Flake) -> bool {
        let key = (flake.s.clone(), flake.p.clone(), Self::term_hash(&flake));

        if self.seen.contains(&key) {
            return false;
        }

        let is_base = self.base_keys.contains(&key);
        if is_base {
            self.base_count += 1;
        }
        self.is_base.push(is_base);

        self.seen.insert(key);
        // Seed facts are excluded from the memory total for the same reason
        // `derived_len` excludes them from the fact total: they are the base
        // data the fixpoint was handed, not closure it produced, and
        // `into_derived_flakes` drops them from the overlay this budget
        // bounds. Charging them made the memory cap fire on the seed delta —
        // every fact of every rule-relevant predicate — from round two
        // onward, capping closures far below their fact budget.
        if !is_base {
            self.approx_bytes += crate::cache::approx_flake_bytes(&flake);
        }
        let idx = self.flakes.len();

        // Index by predicate
        self.by_p.entry(flake.p.clone()).or_default().push(idx);

        // Index by (predicate, subject)
        self.by_ps
            .entry((flake.p.clone(), flake.s.clone()))
            .or_default()
            .push(idx);

        // Index by (predicate, object) if object is a Ref
        if let FlakeValue::Ref(o) = &flake.o {
            self.by_po
                .entry((flake.p.clone(), o.clone()))
                .or_default()
                .push(idx);
        }

        self.flakes.push(flake);
        true
    }

    /// Check if a flake is already accounted for — either derived this run or
    /// present in the base data the fixpoint was seeded with.
    ///
    /// Consulting `base_keys` as well as `seen` is what keeps a rule from
    /// re-proposing a fact the ledger already stores. In round 1 the seed is
    /// registered only in `base_keys` (it merges into `seen` at the end of the
    /// round), so without this a ledger that stores its own entailments —
    /// symmetric edges written both ways, a `Student` also typed `Person` —
    /// pushed every re-derived fact into the round's delta, where the in-round
    /// cap counted it. A closure deriving nothing new could report
    /// `capped: "facts"`, and the truncated result was then cached.
    ///
    /// `o` must be an IRI; use [`Self::contains_flake`] for any other object.
    pub fn contains(&self, s: &Sid, p: &Sid, o: &FlakeValue) -> bool {
        debug_assert!(
            matches!(o, FlakeValue::Ref(_)),
            "contains only supports IRI objects; use contains_flake for literals"
        );
        self.contains_key(&(s.clone(), p.clone(), Self::object_hash(o)))
    }

    /// [`Self::contains`] for a fact with any kind of object.
    pub(crate) fn contains_flake(&self, flake: &Flake) -> bool {
        self.contains_key(&(flake.s.clone(), flake.p.clone(), Self::term_hash(flake)))
    }

    fn contains_key(&self, key: &(Sid, Sid, u64)) -> bool {
        self.seen.contains(key) || self.base_keys.contains(key)
    }

    /// Get all flakes with a specific predicate
    pub fn get_by_p(&self, p: &Sid) -> impl Iterator<Item = &Flake> {
        self.by_p
            .get(p)
            .into_iter()
            .flat_map(|indices| indices.iter().map(|&i| &self.flakes[i]))
    }

    /// Get all flakes with a specific (predicate, subject)
    pub fn get_by_ps(&self, p: &Sid, s: &Sid) -> Indexed<'_> {
        Indexed::new(&self.flakes, self.by_ps.get(&(p.clone(), s.clone())))
    }

    /// Get all flakes with a specific (predicate, object)
    pub fn get_by_po(&self, p: &Sid, o: &Sid) -> Indexed<'_> {
        Indexed::new(&self.flakes, self.by_po.get(&(p.clone(), o.clone())))
    }

    /// Get number of derived flakes
    pub fn len(&self) -> usize {
        self.flakes.len()
    }

    /// Number of genuinely derived facts (total minus re-added base facts).
    pub fn derived_len(&self) -> usize {
        self.flakes.len() - self.base_count
    }

    /// Approximate heap footprint of the DERIVED flakes — the population
    /// `into_derived_flakes` yields and `derived_len` counts (see
    /// [`crate::approx_flake_bytes`]).
    pub fn approx_bytes(&self) -> usize {
        self.approx_bytes
    }

    /// Check if empty
    pub fn is_empty(&self) -> bool {
        self.flakes.is_empty()
    }

    /// The flakes [`Self::into_derived_flakes`] would return.
    pub fn derived_flakes(&self) -> impl Iterator<Item = &Flake> {
        self.flakes
            .iter()
            .zip(&self.is_base)
            .filter_map(|(flake, base)| (!base).then_some(flake))
    }

    /// Consume and return all flakes
    pub fn into_flakes(self) -> Vec<Flake> {
        self.flakes
    }

    /// Consume and return only genuinely derived flakes, excluding facts
    /// whose content matches a registered base (seed) fact.
    pub fn into_derived_flakes(self) -> Vec<Flake> {
        let is_base = self.is_base;
        self.flakes
            .into_iter()
            .zip(is_base)
            .filter_map(|(flake, base)| (!base).then_some(flake))
            .collect()
    }
}

/// The flakes one of a [`DerivedSet`]'s indexes lists for a key.
#[derive(Clone)]
pub struct Indexed<'a> {
    flakes: &'a [Flake],
    indices: std::slice::Iter<'a, usize>,
}

impl<'a> Indexed<'a> {
    fn new(flakes: &'a [Flake], indices: Option<&'a Vec<usize>>) -> Self {
        Self {
            flakes,
            indices: indices.map_or([].iter(), |v| v.iter()),
        }
    }
}

impl<'a> Iterator for Indexed<'a> {
    type Item = &'a Flake;

    fn next(&mut self) -> Option<&'a Flake> {
        self.indices.next().map(|&i| &self.flakes[i])
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.indices.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A derived fact and a stored one are the same fact when their objects
    /// are the same value: every NaN is one value, and -0.0 is 0.0.
    #[test]
    fn object_hash_identifies_doubles_by_value() {
        let hash = |bits: u64| DerivedSet::object_hash(&FlakeValue::Double(f64::from_bits(bits)));
        let nan = hash(f64::NAN.to_bits());
        for bits in [
            0xFFF8_0000_0000_0000u64,
            0x7FF0_0000_0000_0001,
            0xFFFF_FFFF_FFFF_FFFF,
        ] {
            assert_eq!(hash(bits), nan, "{bits:#x}");
        }
        assert_eq!(hash((-0.0f64).to_bits()), hash(0.0f64.to_bits()));
        assert_ne!(
            hash(f64::INFINITY.to_bits()),
            hash(f64::NEG_INFINITY.to_bits())
        );
    }
}
