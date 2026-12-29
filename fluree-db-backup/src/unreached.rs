//! Commit history that no checkpoint reaches any more, in the ledgers a
//! permanent erasure reached.
//!
//! Collection keeps a ledger's commits as long as a checkpoint names the
//! ledger, which costs it nothing to work out. In a ledger with an erasure
//! that is not enough. A branch that was dropped, or a rebase, leaves
//! commits behind that hold what was erased: the erased commit in another
//! folder, or a commit the request never named because nothing served it
//! any more.
//!
//! So such a ledger keeps only what the retained checkpoints reach. Working
//! that out reads every commit the repository has of it: a commit alone
//! names its parents. It is done when an erasure is deleted, and after that
//! only when a checkpoint expires that the one after it does not go on from
//! ([`left_behind`]).

use fluree_db_core::commit::codec::read_commit_envelope;
use fluree_db_core::{ContentId, ContentKind};
use std::collections::{BTreeSet, HashMap, HashSet};

use crate::collect::{in_kept_folder, stem, Loaded};
use crate::copy::{gather, matches, CopyResult, Memory};
use crate::erasures::{original, read_replacement, Erasures};
use crate::plan::Plan;
use crate::store::Area;

/// Commits read at once.
const READS: usize = 32;

/// What a repository has of a ledger's history that nothing reaches, by
/// live key.
#[derive(Default)]
pub(crate) struct Unreached {
    pub objects: Vec<String>,
    pub seals: Vec<String>,
}

/// A commit, by the address digests of what it names.
struct Node {
    parents: Vec<String>,
    txn: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Commit,
    Transaction,
}

/// What of a ledger's history is stored at `key`, if it is a part of it.
fn kind_of(key: &str) -> Option<Kind> {
    let (folder, name) = key.rsplit_once('/')?;
    let (_, kind) = folder.rsplit_once('/')?;
    match (kind, name.rsplit_once('.')?.1) {
        ("commit", "fcv2") => Some(Kind::Commit),
        ("txn", "json") => Some(Kind::Transaction),
        _ => None,
    }
}

/// The ledger folders in `roots` that hold, or held, a commit of `erasures`.
pub(crate) fn erased_roots(erasures: &Erasures, roots: &BTreeSet<String>) -> BTreeSet<String> {
    let mut reached = BTreeSet::new();
    for key in erasures.places() {
        // The deepest: a ledger's folder can lie in another's.
        let folders = key.rmatch_indices('/').map(|(end, _)| &key[..end]);
        let root = folders.into_iter().find(|folder| roots.contains(*folder));
        reached.extend(root.map(str::to_string));
    }
    reached
}

/// Those of `roots` where a checkpoint of `expired` had history that the
/// checkpoint after it may not have. `retained` and `expired` are what is
/// left of one sequence.
pub(crate) fn left_behind(
    roots: &BTreeSet<String>,
    retained: &[Loaded],
    expired: &[Loaded],
) -> BTreeSet<String> {
    let mut sequence: Vec<&Loaded> = retained.iter().chain(expired).collect();
    // Ids sort by when the checkpoint was captured.
    sequence.sort_by(|a, b| a.published.id.cmp(&b.published.id));
    let mut left = BTreeSet::new();
    for gone in expired {
        let id = &gone.published.id;
        let next = sequence.iter().find(|loaded| loaded.published.id > *id);
        let next = next.and_then(|next| next.manifest.as_ref().ok());
        let next = next.filter(|next| next.previous.as_ref() == Some(id));
        let (Ok(plan), Some(next)) = (&gone.plan, next) else {
            left.extend(roots.iter().cloned());
            continue;
        };
        for branch in plan.branches.iter().filter(|b| b.commit.is_some()) {
            let root = branch.chain[0].root().to_string();
            let entry = next.branches.iter().find(|entry| entry.key == branch.key);
            if roots.contains(&root) && !entry.is_some_and(|entry| entry.continues) {
                left.insert(root);
            }
        }
    }
    left
}

/// What `objects` and `seals` have of the history of the ledger in the
/// folder `root` that none of `plans`, the retained checkpoints, reaches,
/// and the originals of `settled` erasures wherever they are. `kept` are
/// the folders of every ledger the checkpoints name.
///
/// An error in the result says why it cannot be told: a commit that a
/// checkpoint reaches cannot be read, so nothing is known of what lies
/// beneath it.
pub(crate) async fn find(
    objects: &Area,
    seals: &Area,
    root: &str,
    kept: &BTreeSet<String>,
    plans: &[&Plan],
    known: &Erasures,
    settled: &Erasures,
) -> CopyResult<Result<Unreached, String>> {
    let prefix = format!("{root}/");
    let mut listed = objects.list_sized(&prefix).await?;
    listed.retain(|(key, _)| kind_of(key).is_some() && !in_kept_folder(key, &prefix, kept));
    let nodes = read(objects, &listed, known).await?;

    let mut reached: HashSet<&str> = HashSet::new();
    let mut transactions: HashSet<&str> = HashSet::new();
    let branches = plans.iter().flat_map(|plan| &plan.branches);
    let mut heads: Vec<String> = branches
        .filter(|branch| branch.chain.iter().any(|ns| ns.root().to_string() == root))
        .filter_map(|branch| Some(branch.commit.as_ref()?.address_digest()))
        .collect();
    heads.sort_unstable();
    heads.dedup();
    let mut pending: Vec<&str> = heads.iter().map(String::as_str).collect();
    while let Some(digest) = pending.pop() {
        if reached.contains(digest) {
            continue;
        }
        let Some((digest, node)) = nodes.get_key_value(digest) else {
            return Ok(Err(format!(
                "{root}: commit {digest}, which a checkpoint reaches, cannot be read"
            )));
        };
        reached.insert(digest);
        pending.extend(node.parents.iter().map(String::as_str));
        if settled.records.of_commit(digest).is_none() {
            transactions.extend(node.txn.as_deref());
        }
    }
    transactions.retain(|txn| !settled.records.is_erased_txn(txn));

    let dead = |key: &String| match kind_of(key) {
        Some(Kind::Commit) => {
            !reached.contains(stem(key)) || settled.records.of_commit(stem(key)).is_some()
        }
        Some(Kind::Transaction) => !transactions.contains(stem(key)),
        None => false,
    };
    let keys = listed.into_iter().map(|(key, _)| key);
    let mut sealed = seals.list(&prefix).await?;
    // A seal on an erased commit still says that what lies beneath it is
    // there.
    sealed.retain(|key| {
        kind_of(key) == Some(Kind::Commit)
            && !in_kept_folder(key, &prefix, kept)
            && !reached.contains(stem(key))
    });
    Ok(Ok(Unreached {
        objects: keys.filter(dead).collect(),
        seals: sealed,
    }))
}

/// Every commit among `listed`, and every one `known` has erased, read as
/// its replacement. One that cannot be read is left out.
async fn read(
    objects: &Area,
    listed: &[(String, u64)],
    known: &Erasures,
) -> CopyResult<HashMap<String, Node>> {
    let mut copies: HashMap<&str, Vec<&(String, u64)>> = HashMap::new();
    for copy in listed {
        let digest = stem(&copy.0);
        if kind_of(&copy.0) == Some(Kind::Commit) && known.records.of_commit(digest).is_none() {
            copies.entry(digest).or_default().push(copy);
        }
    }
    let memory = &Memory::default();
    let copies: Vec<(&str, Vec<&(String, u64)>)> = copies.into_iter().collect();
    let stored = gather(copies, READS, |(digest, copies)| async move {
        let codec = ContentKind::Commit.to_codec();
        let Some(id) = ContentId::from_address_digest(codec, digest) else {
            return Ok(None);
        };
        for (key, size) in copies {
            let _room = memory.room(*size).await;
            let bytes = match objects.get(key).await {
                Ok(bytes) => bytes.filter(|bytes| matches(&id, bytes)),
                Err(e) if e.damaged => None,
                Err(e) => return Err(e.into()),
            };
            if let Some(node) = bytes.and_then(|bytes| node(&bytes)) {
                return Ok(Some((digest.to_string(), node)));
            }
        }
        Ok(None)
    })
    .await?;
    let chains: Vec<_> = known.records.chains().collect();
    let erased = gather(chains, READS, |chain| async move {
        let node = match read_replacement(objects, chain).await {
            Ok((_, bytes)) => node(&bytes),
            Err(crate::copy::CopyError::Missing(_)) => None,
            Err(e) => return Err(e),
        };
        let mut node = node.map(|node| (original(chain).map(|id| id.address_digest()), node));
        if let (Some((_, node)), Some(txn)) = (&mut node, &chain.txn) {
            node.txn = Some(txn.clone());
        }
        node.map(|(digest, node)| Ok((digest?, node))).transpose()
    })
    .await?;
    Ok(stored.into_iter().chain(erased).flatten().collect())
}

fn node(bytes: &[u8]) -> Option<Node> {
    let envelope = read_commit_envelope(bytes).ok()?;
    Some(Node {
        parents: envelope
            .parents
            .iter()
            .map(ContentId::address_digest)
            .collect(),
        txn: envelope.txn.map(|txn| txn.address_digest()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::BranchPlan;
    use crate::repo::Published;
    use fluree_db_core::StorageNamespace;

    /// A checkpoint of one branch, whose manifest says that it came after
    /// `previous` and, if `continues`, goes on from it.
    fn loaded(id: &str, previous: Option<&str>, continues: bool) -> Loaded {
        let commit = ContentId::new(ContentKind::Commit, id.as_bytes());
        let published = serde_json::json!({
            "id": id, "source": {"kind": "raft", "term": 1, "index": 1}, "digest": id,
            "manifest": id, "capturedAtMs": 0, "publishedAtMs": 0
        });
        let published: Published = serde_json::from_value(published).unwrap();
        let mut plan = Plan::default();
        plan.branches.push(BranchPlan {
            key: "bk:main".to_string(),
            ledger: "bk".to_string(),
            branch: "main".to_string(),
            dropped: None,
            chain: vec![StorageNamespace::parse_legacy("bk:main").unwrap()],
            commit: Some(commit.clone()),
            t: 1,
            index: None,
            configs: Vec::new(),
            retention: None,
            reasoning: Vec::new(),
        });
        let entry = serde_json::json!({
            "key": "bk:main", "ledger": "bk", "branch": "main", "root": "bk",
            "namespace": "bk/main", "commit": commit.to_string(), "t": 1,
            "continues": continues, "fingerprint": "", "coverage": {"index": false}
        });
        let manifest = serde_json::json!({
            "format": 2, "checkpoint": published.checkpoint(), "previous": previous,
            "writtenBy": "", "branches": [entry], "graphSources": []
        });
        Loaded {
            published,
            plan: Ok(plan),
            manifest: Ok(serde_json::from_value(manifest).unwrap()),
        }
    }

    #[test]
    fn only_a_checkpoint_the_next_one_goes_on_from_leaves_nothing_behind() {
        let roots = BTreeSet::from(["bk".to_string()]);
        let left =
            |expired: Loaded, next: Loaded| !left_behind(&roots, &[next], &[expired]).is_empty();
        let a = || loaded("a", None, false);
        assert!(!left(a(), loaded("b", Some("a"), true)));
        assert!(
            left(a(), loaded("b", Some("a"), false)),
            "it does not go on"
        );
        assert!(left(a(), loaded("c", Some("b"), true)), "from another one");
        let mut unread = loaded("b", Some("a"), true);
        unread.manifest = Err("damaged".to_string());
        assert!(left(a(), unread));
        let mut unread = a();
        unread.plan = Err("damaged".to_string());
        assert!(left(unread, loaded("b", Some("a"), true)));

        // The one after it may have expired with it.
        let expired = [a(), loaded("b", Some("a"), true)];
        let next = |continues| [loaded("c", Some("b"), continues)];
        assert!(left_behind(&roots, &next(true), &expired).is_empty());
        assert!(!left_behind(&roots, &next(false), &expired).is_empty());
        assert!(left_behind(&BTreeSet::new(), &next(false), &expired).is_empty());
    }
}
