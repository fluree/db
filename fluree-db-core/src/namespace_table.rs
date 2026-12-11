//! A ledger's namespace table: the two-way map between namespace codes and
//! IRI prefixes that every [`Sid`] of the ledger is read through.
//!
//! One table type serves a snapshot, a transaction's registry and anything
//! that decodes a term, so an IRI has one encoding rule and a holder of
//! `Sid`s has one way to say which table they were encoded against
//! ([`NamespaceTableId`]).

use crate::namespaces::default_namespace_codes;
use crate::ns_encoding::{canonical_split, NsAllocError, NsSplitMode, LAST_USER_CODE};
use crate::sid::Sid;
use fluree_vocab::namespaces::{is_full_iri, EMPTY, OVERFLOW, USER_START};
use rustc_hash::FxHashMap;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Names one state of a [`NamespaceTable`].
///
/// Tables with the same id hold the same entries under the same split mode,
/// so `Sid`s encoded against one read alike against the other. Every change
/// to a table gives it an id no table has held, in this process: a table
/// reached by rolling a change back, or by another request extending the
/// same snapshot, never shares an id with the one left behind.
///
/// Tables with different ids may still agree. The id answers "is this the
/// table", not "would this table encode the same".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NamespaceTableId(u64);

impl NamespaceTableId {
    fn fresh() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

#[derive(Debug, Clone, Default)]
struct Entries {
    by_code: FxHashMap<u16, Arc<str>>,
    by_prefix: HashMap<Arc<str>, u16>,
}

impl Entries {
    fn insert(&mut self, code: u16, prefix: Arc<str>) {
        self.by_prefix.insert(Arc::clone(&prefix), code);
        self.by_code.insert(code, prefix);
    }

    fn absorb(&mut self, other: &mut Entries) {
        self.by_code.extend(other.by_code.drain());
        self.by_prefix.extend(other.by_prefix.drain());
    }

    fn len(&self) -> usize {
        self.by_code.len()
    }

    fn is_empty(&self) -> bool {
        self.by_code.is_empty()
    }
}

/// A tail at least this long is folded into a new base once its square
/// reaches the base's length, which bounds both what a clone copies and what
/// each addition pays toward the fold.
const TAIL_FOLD_MIN: usize = 64;

/// Namespace codes and their IRI prefixes, each naming exactly one of the
/// other, with the split mode IRIs are divided under.
///
/// Cloning is cheap whatever the table's size: clones share one set of
/// entries, and an addition to a table whose entries are shared is kept
/// beside them instead of copying them.
#[derive(Debug, Clone)]
pub struct NamespaceTable {
    id: NamespaceTableId,
    split_mode: NsSplitMode,
    /// Shared with this table's clones, and written only while unshared.
    base: Arc<Entries>,
    /// Entries added while `base` was shared. Disjoint from `base`.
    tail: Entries,
    /// The highest code below `OVERFLOW`, or 0 with none.
    max_code: u16,
}

impl NamespaceTable {
    /// A table of no namespaces.
    pub fn empty(split_mode: NsSplitMode) -> Self {
        Self {
            id: NamespaceTableId::fresh(),
            split_mode,
            base: Arc::default(),
            tail: Entries::default(),
            max_code: 0,
        }
    }

    /// A table of the built-in namespaces alone.
    pub fn with_defaults(split_mode: NsSplitMode) -> Self {
        Self::from_code_map(&default_namespace_codes(), split_mode)
    }

    /// A table of `codes` (code → prefix), as an index root or a commit
    /// chain holds them.
    ///
    /// A stored map can name one prefix under two codes, which no
    /// registration here allows. Each such code still decodes, and the
    /// prefix encodes under the lowest of them.
    pub fn from_code_map<'a>(
        codes: impl IntoIterator<Item = (&'a u16, &'a String)>,
        split_mode: NsSplitMode,
    ) -> Self {
        let mut entries = Entries::default();
        let mut max_code = 0;
        for (&code, prefix) in codes {
            let prefix: Arc<str> = Arc::from(prefix.as_str());
            entries
                .by_prefix
                .entry(Arc::clone(&prefix))
                .and_modify(|held| *held = (*held).min(code))
                .or_insert(code);
            entries.by_code.insert(code, prefix);
            if code < OVERFLOW && code > max_code {
                max_code = code;
            }
        }
        Self {
            id: NamespaceTableId::fresh(),
            split_mode,
            base: Arc::new(entries),
            tail: Entries::default(),
            max_code,
        }
    }

    /// This table, shared, where a write staged on `snapshot` registered a
    /// namespace; `None` while it is still the snapshot's own.
    pub fn staged_over(&self, snapshot: &NamespaceTable) -> Option<Arc<NamespaceTable>> {
        (self.id() != snapshot.id()).then(|| Arc::new(self.clone()))
    }

    /// Register each built-in namespace this table lacks, as every registry
    /// layered over it would. A built-in that contradicts an entry is left
    /// out.
    pub fn add_defaults(&mut self) {
        for (code, prefix) in &default_namespace_codes() {
            let _ = self.insert(*code, prefix);
        }
    }

    /// Which state of which table this is.
    #[inline]
    pub fn id(&self) -> NamespaceTableId {
        self.id
    }

    /// How this table's IRIs are split into a prefix and a local name.
    #[inline]
    pub fn split_mode(&self) -> NsSplitMode {
        self.split_mode
    }

    /// Split IRIs under `mode` from here on. The caller answers for the
    /// table holding no code allocated under another mode.
    pub fn set_split_mode(&mut self, mode: NsSplitMode) {
        if self.split_mode != mode {
            self.split_mode = mode;
            self.id = NamespaceTableId::fresh();
        }
    }

    /// The prefix `code` names.
    #[inline]
    pub fn prefix(&self, code: u16) -> Option<&str> {
        match self.base.by_code.get(&code) {
            Some(prefix) => Some(prefix),
            None if self.tail.is_empty() => None,
            None => self.tail.by_code.get(&code).map(|prefix| &**prefix),
        }
    }

    /// The code `prefix` is registered under.
    #[inline]
    pub fn code(&self, prefix: &str) -> Option<u16> {
        match self.base.by_prefix.get(prefix) {
            Some(code) => Some(*code),
            None if self.tail.is_empty() => None,
            None => self.tail.by_prefix.get(prefix).copied(),
        }
    }

    #[inline]
    pub fn contains_code(&self, code: u16) -> bool {
        self.prefix(code).is_some()
    }

    pub fn len(&self) -> usize {
        self.base.len() + self.tail.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Every `(code, prefix)` pair, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = (u16, &str)> {
        self.base
            .by_code
            .iter()
            .chain(self.tail.by_code.iter())
            .map(|(&code, prefix)| (code, &**prefix))
    }

    /// The table as the code → prefix map a commit or an index root records.
    pub fn to_code_map(&self) -> HashMap<u16, String> {
        self.iter()
            .map(|(code, prefix)| (code, prefix.to_string()))
            .collect()
    }

    /// Whether every user code is taken, so a write stores an IRI whose
    /// prefix has no code whole, as `Sid(OVERFLOW, iri)`.
    #[inline]
    pub fn is_full(&self) -> bool {
        self.max_code == LAST_USER_CODE
    }

    /// Whether any user namespace is registered. Once one is, the split mode
    /// is fixed: another mode would split the stored IRIs differently.
    #[inline]
    pub fn has_user_codes(&self) -> bool {
        self.max_code >= USER_START
    }

    /// The code the next new prefix takes; `OVERFLOW` when the table is full.
    #[inline]
    pub fn next_code(&self) -> u16 {
        (self.max_code + 1).max(USER_START)
    }

    /// Whether registering `prefix` under `code` would add to this table:
    /// `Ok(false)` if it already holds the pair, and `Err` if the code names
    /// another prefix or the prefix has another code.
    pub fn admits(&self, code: u16, prefix: &str) -> Result<bool, NsAllocError> {
        if let Some(existing) = self.prefix(code) {
            if existing == prefix {
                return Ok(false);
            }
            return Err(NsAllocError::CodeConflict {
                code,
                new_prefix: prefix.to_string(),
                existing_prefix: existing.to_string(),
            });
        }
        if let Some(existing_code) = self.code(prefix) {
            return Err(NsAllocError::PrefixConflict {
                prefix: prefix.to_string(),
                new_code: code,
                existing_code,
            });
        }
        Ok(true)
    }

    /// Register `prefix` under `code`. `Ok(true)` if the pair is new, and
    /// otherwise as [`Self::admits`].
    pub fn insert(&mut self, code: u16, prefix: &str) -> Result<bool, NsAllocError> {
        let new = self.admits(code, prefix)?;
        if new {
            self.add(code, Arc::from(prefix));
        }
        Ok(new)
    }

    /// [`Self::insert`] each pair of `codes`, stopping at the first conflict.
    pub fn extend(&mut self, codes: &HashMap<u16, String>) -> Result<(), NsAllocError> {
        for (&code, prefix) in codes {
            self.insert(code, prefix)?;
        }
        Ok(())
    }

    /// This table with `codes` registered too.
    pub fn extended(&self, codes: &HashMap<u16, String>) -> Result<Self, NsAllocError> {
        let mut table = self.clone();
        table.extend(codes)?;
        Ok(table)
    }

    fn add(&mut self, code: u16, prefix: Arc<str>) {
        match Arc::get_mut(&mut self.base) {
            Some(base) => {
                base.absorb(&mut self.tail);
                base.insert(code, prefix);
            }
            None => {
                self.tail.insert(code, prefix);
                let tail = self.tail.len();
                if tail >= TAIL_FOLD_MIN && tail * tail >= self.base.len() {
                    let mut folded = (*self.base).clone();
                    folded.absorb(&mut self.tail);
                    self.base = Arc::new(folded);
                }
            }
        }
        if code < OVERFLOW && code > self.max_code {
            self.max_code = code;
        }
        self.id = NamespaceTableId::fresh();
    }

    /// The `Sid` a write stores `iri` as, without registering anything:
    /// under its prefix's code, else whole under `OVERFLOW` once the table is
    /// full. While the table has room, a prefix with no code belongs to no
    /// stored IRI, and the result is `Sid(EMPTY, iri)`: a term that names the
    /// IRI and matches no data.
    pub fn encode_iri(&self, iri: &str) -> Sid {
        let (prefix, suffix) = canonical_split(iri, self.split_mode);
        match self.code(prefix) {
            Some(code) => Sid::new(code, suffix),
            None if self.is_full() => Sid::new(OVERFLOW, iri),
            None => Sid::new(EMPTY, iri),
        }
    }

    /// [`Self::encode_iri`], or `None` for an IRI the ledger cannot hold:
    /// one whose prefix has no code while the table has room. A bare name,
    /// which splits to the empty prefix, is `None` too.
    pub fn encode_iri_strict(&self, iri: &str) -> Option<Sid> {
        let sid = self.encode_iri(iri);
        (sid.namespace_code != EMPTY).then_some(sid)
    }

    /// `iri` under its prefix's code, or `None` if the prefix has none,
    /// whether or not the table is full.
    pub fn encode_iri_coded(&self, iri: &str) -> Option<Sid> {
        let (prefix, suffix) = canonical_split(iri, self.split_mode);
        Some(Sid::new(self.code(prefix)?, suffix))
    }

    /// The IRI `sid` names. `EMPTY` and `OVERFLOW` hold it whole; any other
    /// code this table lacks is `None`.
    pub fn decode_sid(&self, sid: &Sid) -> Option<String> {
        if is_full_iri(sid.namespace_code) {
            return Some(sid.name.to_string());
        }
        self.prefix(sid.namespace_code)
            .map(|prefix| format!("{prefix}{}", sid.name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "http://a.example/";
    const B: &str = "http://b.example/";

    fn table() -> NamespaceTable {
        NamespaceTable::with_defaults(NsSplitMode::default())
    }

    #[test]
    fn a_change_gives_the_table_a_new_id_and_a_clone_keeps_its_own() {
        let mut t = table();
        let before = t.id();
        let kept = t.clone();
        assert_eq!(kept.id(), before, "a clone is the same table");

        assert!(t.insert(USER_START, A).unwrap());
        assert_ne!(t.id(), before);
        assert_eq!(kept.id(), before);
        assert_eq!(kept.prefix(USER_START), None, "the clone did not change");

        let after = t.id();
        assert!(!t.insert(USER_START, A).unwrap());
        assert_eq!(t.id(), after, "registering what is there changes nothing");
    }

    #[test]
    fn two_tables_extended_alike_from_one_do_not_share_an_id() {
        let base = table();
        let mut left = base.clone();
        let mut right = base.clone();
        left.insert(USER_START, A).unwrap();
        right.insert(USER_START, B).unwrap();
        assert_ne!(left.id(), right.id());
        assert_eq!(left.prefix(USER_START), Some(A));
        assert_eq!(right.prefix(USER_START), Some(B));

        let mut again = base.clone();
        again.insert(USER_START, A).unwrap();
        assert_ne!(again.id(), left.id(), "equal entries, separately reached");
    }

    #[test]
    fn an_addition_to_a_shared_table_copies_nothing() {
        let mut snapshot = table();
        for i in 0..1000u16 {
            snapshot
                .insert(USER_START + i, &format!("http://ns{i}.example/"))
                .unwrap();
        }
        let mut registry = snapshot.clone();
        assert!(Arc::ptr_eq(&snapshot.base, &registry.base));
        registry.insert(USER_START + 1000, A).unwrap();
        assert!(
            Arc::ptr_eq(&snapshot.base, &registry.base),
            "the shared entries are not copied"
        );
        assert_eq!(registry.code(A), Some(USER_START + 1000));
        assert_eq!(registry.prefix(USER_START + 1000), Some(A));
        assert_eq!(registry.len(), snapshot.len() + 1);
        assert_eq!(registry.iter().count(), registry.len());
        assert_eq!(snapshot.code(A), None);

        drop(snapshot);
        registry.insert(USER_START + 1001, B).unwrap();
        assert!(
            registry.tail.is_empty(),
            "unshared again, one set of entries"
        );
        assert_eq!(registry.prefix(USER_START + 1000), Some(A));
        assert_eq!(registry.prefix(USER_START + 1001), Some(B));
    }

    #[test]
    fn a_long_tail_is_folded_into_new_shared_entries() {
        let snapshot = table();
        let mut registry = snapshot.clone();
        for i in 0..(TAIL_FOLD_MIN as u16 + 5) {
            registry
                .insert(USER_START + i, &format!("http://ns{i}.example/"))
                .unwrap();
        }
        assert!(registry.tail.len() < TAIL_FOLD_MIN);
        assert!(!Arc::ptr_eq(&snapshot.base, &registry.base));
        assert_eq!(registry.len(), snapshot.len() + TAIL_FOLD_MIN + 5);
        assert_eq!(registry.prefix(USER_START), Some("http://ns0.example/"));
        assert_eq!(snapshot.prefix(USER_START), None);
    }

    #[test]
    fn a_code_or_a_prefix_registered_otherwise_is_a_conflict() {
        let mut t = table();
        t.insert(USER_START, A).unwrap();
        assert!(matches!(
            t.insert(USER_START, B),
            Err(NsAllocError::CodeConflict { .. })
        ));
        assert!(matches!(
            t.insert(USER_START + 1, A),
            Err(NsAllocError::PrefixConflict { .. })
        ));
    }

    #[test]
    fn a_stored_map_with_one_prefix_under_two_codes_loads() {
        let stored = HashMap::from([(USER_START + 1, A.to_string()), (USER_START, A.to_string())]);
        let t = NamespaceTable::from_code_map(&stored, NsSplitMode::default());
        assert_eq!(t.prefix(USER_START), Some(A));
        assert_eq!(t.prefix(USER_START + 1), Some(A));
        assert_eq!(t.code(A), Some(USER_START));
        assert_eq!(t.admits(USER_START + 1, A), Ok(false));
        assert_eq!(t.next_code(), USER_START + 2);
    }

    #[test]
    fn an_iri_encodes_by_its_prefixs_code_and_decodes_back() {
        let mut t = table();
        t.insert(USER_START, A).unwrap();
        let iri = "http://a.example/thing";
        let sid = t.encode_iri(iri);
        assert_eq!(sid, Sid::new(USER_START, "thing"));
        assert_eq!(t.encode_iri_strict(iri), Some(sid.clone()));
        assert_eq!(t.encode_iri_coded(iri), Some(sid.clone()));
        assert_eq!(t.decode_sid(&sid).as_deref(), Some(iri));
        assert_eq!(t.decode_sid(&Sid::new(USER_START + 9, "x")), None);
    }

    #[test]
    fn an_iri_with_no_code_is_held_whole_and_overflows_once_the_table_is_full() {
        let mut t = table();
        let iri = "http://unregistered.example/thing";
        assert_eq!(t.encode_iri(iri), Sid::new(EMPTY, iri));
        assert_eq!(t.encode_iri_strict(iri), None);
        assert_eq!(t.encode_iri_coded(iri), None);
        assert!(!t.is_full());
        assert_eq!(t.next_code(), USER_START);

        t.insert(LAST_USER_CODE, A).unwrap();
        assert!(t.is_full());
        assert_eq!(t.next_code(), OVERFLOW);
        let whole = Sid::new(OVERFLOW, iri);
        assert_eq!(t.encode_iri(iri), whole);
        assert_eq!(t.encode_iri_strict(iri), Some(whole.clone()));
        assert_eq!(t.encode_iri_coded(iri), None);
        assert_eq!(t.decode_sid(&whole).as_deref(), Some(iri));
    }

    #[test]
    fn user_codes_fix_the_split_mode_and_set_the_next_code() {
        let mut t = table();
        assert!(!t.has_user_codes());
        t.insert(USER_START + 4, A).unwrap();
        assert!(t.has_user_codes());
        assert_eq!(t.next_code(), USER_START + 5);

        let id = t.id();
        t.set_split_mode(t.split_mode());
        assert_eq!(t.id(), id);
        t.set_split_mode(NsSplitMode::HostPlusN(1));
        assert_ne!(t.id(), id, "another split mode encodes IRIs differently");
    }

    #[test]
    fn the_code_map_round_trips() {
        let mut t = table();
        t.insert(USER_START, A).unwrap();
        let shared = t.clone();
        t.insert(USER_START + 1, B).unwrap();
        let again = NamespaceTable::from_code_map(&t.to_code_map(), t.split_mode());
        assert_eq!(again.len(), t.len());
        assert!(t
            .iter()
            .all(|(code, prefix)| again.prefix(code) == Some(prefix)));
        assert_eq!(shared.len() + 1, t.len());
    }
}
