//! The name of what a read sees, for caches of what is derived from it.
//!
//! A cache of anything derived from ledger state keys on a [`ReadState`]
//! and adds only what is its own (a query, a rule set, a context). Each one
//! choosing its own fields is how two of them came to share an entry between
//! a dropped ledger and the one created again under its id.

use xxhash_rust::xxh3::Xxh3;

use crate::graph_db_ref::GraphDbRef;

/// What a read sees: one graph of a ledger, in one index, through one
/// overlay, as of one `t`.
///
/// Two reads share a `ReadState` only when they see the same facts. A commit
/// changes the overlay's content version and an index build the root. A
/// ledger created again under a dropped one's id, a rebased branch and a
/// rewritten index can each reach the `t`, index `t` and (reloaded, with no
/// novelty) content version of the state they replace, and the root is then
/// what differs.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReadState(u128);

/// Why a state has no name: nothing would tell it from another.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unnamed {
    /// The snapshot holds indexed facts and does not name their root.
    IndexRoot,
    /// The overlay does not vouch for a content version.
    Overlay,
}

enum Scope {
    Graph,
    LedgerLineage,
}

impl ReadState {
    /// The state `db` reads.
    pub fn of(db: GraphDbRef<'_>) -> Result<Self, Unnamed> {
        Self::named(db, Scope::Graph)
    }

    /// Every graph of the ledger `db` reads, with the overlay named by its
    /// epoch in place of its content version.
    ///
    /// A historical read replays its novelty on every call: each replay has
    /// a content version of its own and the epoch of the last. This is the
    /// name they share, for what is derived from the whole ledger and is
    /// costly to derive again per query.
    ///
    /// An epoch is unique only within one overlay's lineage: a staged view
    /// reports the epoch the novelty reports once a commit lands at its `t`,
    /// whichever transaction that is. Only what may be stale between the two
    /// can be kept under this name.
    pub fn of_ledger_lineage(db: GraphDbRef<'_>) -> Result<Self, Unnamed> {
        Self::named(db, Scope::LedgerLineage)
    }

    pub fn digest(self) -> u128 {
        self.0
    }

    fn named(db: GraphDbRef<'_>, scope: Scope) -> Result<Self, Unnamed> {
        let GraphDbRef {
            snapshot,
            g_id,
            overlay,
            t,
            // How a read is carried out, not what it sees.
            runtime_small_dicts: _,
            eager: _,
            tracker: _,
        } = db;
        let mut h = Xxh3::new();
        h.update(snapshot.ledger_id.as_str().as_bytes());
        h.update(&[0]);
        match snapshot.index_root_id() {
            Some(root) => {
                let digest = root.as_cid().hash().digest();
                h.update(&[1, digest.len() as u8]);
                h.update(digest);
            }
            None if snapshot.t == 0 => h.update(&[0]),
            None => return Err(Unnamed::IndexRoot),
        }
        h.update(&snapshot.t.to_le_bytes());
        h.update(&t.to_le_bytes());
        match scope {
            Scope::Graph => {
                let version = overlay.content_version().ok_or(Unnamed::Overlay)?;
                h.update(&[0]);
                h.update(&version.to_le_bytes());
                h.update(&g_id.to_le_bytes());
            }
            Scope::LedgerLineage => {
                h.update(&[1]);
                h.update(&overlay.epoch().to_le_bytes());
            }
        }
        Ok(Self(h.digest128()))
    }
}

impl std::fmt::Debug for ReadState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ReadState({:032x})", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::comparator::IndexType;
    use crate::content_id::ContentId;
    use crate::content_kind::ContentKind;
    use crate::db::LedgerSnapshot;
    use crate::flake::Flake;
    use crate::ids::GraphId;
    use crate::overlay::{NoOverlay, OverlayProvider};

    struct Stamped {
        epoch: u64,
        version: Option<u64>,
    }

    impl OverlayProvider for Stamped {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn epoch(&self) -> u64 {
            self.epoch
        }
        fn content_version(&self) -> Option<u64> {
            self.version
        }
        fn for_each_overlay_flake(
            &self,
            _: GraphId,
            _: IndexType,
            _: Option<&Flake>,
            _: Option<&Flake>,
            _: bool,
            _: i64,
            _: &mut dyn FnMut(&Flake),
        ) {
        }
    }

    fn indexed(ledger: &str, t: i64, root: &[u8]) -> LedgerSnapshot {
        let mut snapshot = LedgerSnapshot::genesis(ledger);
        snapshot.t = t;
        snapshot.set_index_root_stats(None, ContentId::new(ContentKind::IndexRoot, root));
        snapshot
    }

    #[test]
    fn each_part_of_a_state_tells_it_apart() {
        let snapshot = indexed("a:main", 5, b"root");
        let overlay = Stamped {
            epoch: 2,
            version: Some(7),
        };
        let base = GraphDbRef::new(&snapshot, 0, &overlay, 6);
        let name = ReadState::of(base).expect("named");
        assert_eq!(ReadState::of(base), Ok(name));
        assert_eq!(ReadState::of(base.eager()), Ok(name));

        let other_ledger = indexed("b:main", 5, b"root");
        let other_root = indexed("a:main", 5, b"another root");
        let other_index_t = indexed("a:main", 4, b"root");
        let other_content = Stamped {
            epoch: 2,
            version: Some(8),
        };
        let variants = [
            ("ledger", GraphDbRef::new(&other_ledger, 0, &overlay, 6)),
            ("index root", GraphDbRef::new(&other_root, 0, &overlay, 6)),
            ("index t", GraphDbRef::new(&other_index_t, 0, &overlay, 6)),
            ("overlay", GraphDbRef::new(&snapshot, 0, &other_content, 6)),
            ("t", base.with_t(5)),
            ("graph", GraphDbRef::new(&snapshot, 3, &overlay, 6)),
        ];
        let shared: Vec<&str> = variants
            .iter()
            .filter(|(_, db)| ReadState::of(*db) == Ok(name))
            .map(|(part, _)| *part)
            .collect();
        assert!(shared.is_empty(), "not told apart by: {shared:?}");
    }

    #[test]
    fn a_state_nothing_tells_apart_has_no_name() {
        let unindexed = LedgerSnapshot::genesis("a:main");
        assert!(ReadState::of(GraphDbRef::new(&unindexed, 0, &NoOverlay, 1)).is_ok());

        let mut rootless = LedgerSnapshot::genesis("a:main");
        rootless.t = 5;
        assert_eq!(
            ReadState::of(GraphDbRef::new(&rootless, 0, &NoOverlay, 5)),
            Err(Unnamed::IndexRoot)
        );
        assert_eq!(
            ReadState::of_ledger_lineage(GraphDbRef::new(&rootless, 0, &NoOverlay, 5)),
            Err(Unnamed::IndexRoot)
        );

        let unvouched = Stamped {
            epoch: 1,
            version: None,
        };
        let db = GraphDbRef::new(&unindexed, 0, &unvouched, 1);
        assert_eq!(ReadState::of(db), Err(Unnamed::Overlay));
        assert!(ReadState::of_ledger_lineage(db).is_ok());
    }

    #[test]
    fn replays_share_a_ledger_s_lineage_name() {
        let snapshot = indexed("a:main", 5, b"root");
        let replay = |version| Stamped {
            epoch: 2,
            version: Some(version),
        };
        let (first, second) = (replay(7), replay(8));
        let name = ReadState::of_ledger_lineage(GraphDbRef::new(&snapshot, 0, &first, 6));
        assert_eq!(
            ReadState::of_ledger_lineage(GraphDbRef::new(&snapshot, 3, &second, 6)),
            name
        );
        assert_ne!(
            ReadState::of(GraphDbRef::new(&snapshot, 0, &first, 6)),
            name
        );

        let later = Stamped {
            epoch: 3,
            version: Some(7),
        };
        let other_root = indexed("a:main", 5, b"another root");
        for (part, db) in [
            ("epoch", GraphDbRef::new(&snapshot, 0, &later, 6)),
            ("index root", GraphDbRef::new(&other_root, 0, &first, 6)),
            ("t", GraphDbRef::new(&snapshot, 0, &first, 5)),
        ] {
            assert_ne!(ReadState::of_ledger_lineage(db), name, "{part}");
        }
    }
}
