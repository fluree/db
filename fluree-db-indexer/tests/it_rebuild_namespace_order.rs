//! A commit may use a namespace code that only a later commit's
//! `namespace_delta` publishes: a parallel bulk import could publish a new
//! namespace with a later chunk than the first one to use it, and ledgers
//! imported that way keep those commits. Every mapping is in the chain,
//! just late. An index build must resolve such a commit's terms against
//! the chain's namespaces, not rewrite them to bare local names. A code no
//! commit publishes comes from the previous index root, if that has it,
//! and is otherwise an error rather than an empty prefix.

use std::collections::HashMap;
use std::sync::Arc;

use fluree_db_binary_index::IndexRoot;
use fluree_db_core::commit::codec::write_commit;
use fluree_db_core::{
    Commit, ContentId, ContentKind, ContentStore, Flake, FlakeValue, MemoryContentStore, Sid,
};
use fluree_db_indexer::{IndexerConfig, IndexerError};
use fluree_db_nameservice::NsRecord;
use fluree_vocab::namespaces::{USER_START, XSD};

const LEDGER: &str = "ns-order:main";
const SUBJECTS: u16 = USER_START;
const VOCAB: u16 = USER_START + 1;
const SUBJECTS_NS: &str = "http://example.org/id/";
const VOCAB_NS: &str = "http://example.org/vocab#";

fn name_flake(subject: &str, value: &str, t: i64) -> Flake {
    Flake::new(
        Sid::new(SUBJECTS, subject),
        Sid::new(VOCAB, "name"),
        FlakeValue::String(value.to_string()),
        Sid::new(XSD, "string"),
        t,
        true,
        None,
    )
}

async fn put_commit(
    store: &MemoryContentStore,
    t: i64,
    parent: Option<&ContentId>,
    delta: &[(u16, &str)],
) -> ContentId {
    let mut commit = Commit::new(t, vec![name_flake(&format!("s{t}"), &format!("v{t}"), t)]);
    if let Some(parent) = parent {
        commit = commit.with_parent(parent.clone());
    }
    commit.namespace_delta = delta
        .iter()
        .map(|(code, prefix)| (*code, (*prefix).to_string()))
        .collect::<HashMap<_, _>>();
    let bytes = write_commit(&commit, false, None)
        .expect("write commit")
        .bytes;
    store
        .put(ContentKind::Commit, &bytes)
        .await
        .expect("store commit")
}

fn record_at(head: &ContentId, t: i64) -> NsRecord {
    let mut record = NsRecord::new(LEDGER);
    record.commit_head_id = Some(head.clone());
    record.commit_t = t;
    record
}

fn config(staging: &tempfile::TempDir) -> IndexerConfig {
    IndexerConfig {
        data_dir: Some(staging.path().to_path_buf()),
        ..IndexerConfig::small()
    }
}

/// The full IRI of every predicate in a published root.
async fn predicate_iris(store: &MemoryContentStore, root_id: &ContentId) -> Vec<String> {
    let bytes = store.get(root_id).await.expect("root bytes");
    let root = IndexRoot::decode(&bytes).expect("decode root");
    root.predicate_sids
        .iter()
        .map(|(code, name)| {
            let prefix = root
                .namespace_codes
                .get(code)
                .map_or("<no prefix>", String::as_str);
            format!("{prefix}{name}")
        })
        .collect()
}

fn assert_name_kept(iris: &[String]) {
    let full = format!("{VOCAB_NS}name");
    assert!(
        iris.contains(&full),
        "the predicate keeps its namespace: {iris:?}"
    );
    assert!(
        !iris.iter().any(|iri| iri == "name"),
        "no predicate is reduced to its local name: {iris:?}"
    );
}

/// t=1 uses the vocabulary namespace, t=2 publishes it.
#[tokio::test]
async fn rebuild_resolves_a_namespace_published_after_its_first_use() {
    let store = MemoryContentStore::new();
    let c1 = put_commit(&store, 1, None, &[(SUBJECTS, SUBJECTS_NS)]).await;
    let c2 = put_commit(&store, 2, Some(&c1), &[(VOCAB, VOCAB_NS)]).await;

    let staging = tempfile::TempDir::new().expect("tempdir");
    let built = fluree_db_indexer::rebuild_index_from_commits(
        Arc::new(store.clone()) as Arc<dyn ContentStore>,
        LEDGER,
        &record_at(&c2, 2),
        config(&staging),
    )
    .await
    .expect("rebuild");

    assert_name_kept(&predicate_iris(&store, &built.root_id).await);
}

/// An import that registered a Turtle prelude's prefixes before parsing
/// wrote them to its index root and to no commit. A rebuild takes a code the
/// chain leaves undefined from the previous root. Here the previous root is
/// built from a commit that does publish the code, and the rebuilt chain's
/// only commit uses it without publishing it.
#[tokio::test]
async fn rebuild_takes_a_namespace_no_commit_publishes_from_the_previous_root() {
    let store = MemoryContentStore::new();
    let staging = tempfile::TempDir::new().expect("tempdir");
    let cs = Arc::new(store.clone()) as Arc<dyn ContentStore>;

    let published = put_commit(
        &store,
        1,
        None,
        &[(SUBJECTS, SUBJECTS_NS), (VOCAB, VOCAB_NS)],
    )
    .await;
    let prev = fluree_db_indexer::rebuild_index_from_commits(
        cs.clone(),
        LEDGER,
        &record_at(&published, 1),
        config(&staging),
    )
    .await
    .expect("previous root");

    let unpublished = put_commit(&store, 1, None, &[(SUBJECTS, SUBJECTS_NS)]).await;
    let mut record = record_at(&unpublished, 1);
    record.index_head_id = Some(prev.root_id.clone());
    record.index_t = 1;
    let built =
        fluree_db_indexer::rebuild_index_from_commits(cs, LEDGER, &record, config(&staging))
            .await
            .expect("rebuild");

    assert_name_kept(&predicate_iris(&store, &built.root_id).await);
}

/// Reads of one blob fail with a storage error; everything else passes through.
#[derive(Debug)]
struct FailsReading(Arc<dyn ContentStore>, ContentId);

#[async_trait::async_trait]
impl ContentStore for FailsReading {
    async fn has(&self, id: &ContentId) -> fluree_db_core::Result<bool> {
        self.0.has(id).await
    }

    async fn get(&self, id: &ContentId) -> fluree_db_core::Result<fluree_db_core::ContentBytes> {
        if *id == self.1 {
            return Err(fluree_db_core::Error::storage("injected read failure"));
        }
        self.0.get(id).await
    }

    async fn put(&self, kind: ContentKind, bytes: &[u8]) -> fluree_db_core::Result<ContentId> {
        self.0.put(kind, bytes).await
    }

    async fn put_with_id(&self, id: &ContentId, bytes: &[u8]) -> fluree_db_core::Result<()> {
        self.0.put_with_id(id, bytes).await
    }

    async fn release(&self, id: &ContentId) -> fluree_db_core::Result<()> {
        self.0.release(id).await
    }
}

/// When the previous root holds a namespace no commit publishes and cannot
/// be read, the rebuild fails with an error it can retry. Refusing the
/// namespace as `Unindexable` would halt the ledger's indexing over a
/// transient read.
#[tokio::test]
async fn rebuild_retries_when_the_previous_root_cannot_be_read() {
    let store = MemoryContentStore::new();
    let staging = tempfile::TempDir::new().expect("tempdir");

    let published = put_commit(
        &store,
        1,
        None,
        &[(SUBJECTS, SUBJECTS_NS), (VOCAB, VOCAB_NS)],
    )
    .await;
    let prev = fluree_db_indexer::rebuild_index_from_commits(
        Arc::new(store.clone()) as Arc<dyn ContentStore>,
        LEDGER,
        &record_at(&published, 1),
        config(&staging),
    )
    .await
    .expect("previous root");

    let unpublished = put_commit(&store, 1, None, &[(SUBJECTS, SUBJECTS_NS)]).await;
    let mut record = record_at(&unpublished, 1);
    record.index_head_id = Some(prev.root_id.clone());
    record.index_t = 1;
    let failing = Arc::new(FailsReading(
        Arc::new(store) as Arc<dyn ContentStore>,
        prev.root_id.clone(),
    )) as Arc<dyn ContentStore>;
    let err =
        fluree_db_indexer::rebuild_index_from_commits(failing, LEDGER, &record, config(&staging))
            .await
            .expect_err("the previous root cannot be read");
    assert!(err.is_retryable(), "{err:?}");
}

/// The same chain inside an incremental window: the base index holds t=1,
/// which uses only namespaces it publishes; t=2 uses the vocabulary
/// namespace and t=3 publishes it.
#[cfg(feature = "test-utils")]
#[tokio::test]
async fn incremental_build_resolves_a_namespace_published_later_in_its_window() {
    let store = MemoryContentStore::new();
    let mut genesis = Commit::new(
        1,
        vec![Flake::new(
            Sid::new(SUBJECTS, "s1"),
            Sid::new(fluree_vocab::namespaces::RDFS, "label"),
            FlakeValue::String("one".to_string()),
            Sid::new(XSD, "string"),
            1,
            true,
            None,
        )],
    );
    genesis.namespace_delta = HashMap::from([(SUBJECTS, SUBJECTS_NS.to_string())]);
    let c1 = store
        .put(
            ContentKind::Commit,
            &write_commit(&genesis, false, None).expect("write").bytes,
        )
        .await
        .expect("store commit");
    let c2 = put_commit(&store, 2, Some(&c1), &[]).await;
    let c3 = put_commit(&store, 3, Some(&c2), &[(VOCAB, VOCAB_NS)]).await;

    let staging = tempfile::TempDir::new().expect("tempdir");
    let cs = Arc::new(store.clone()) as Arc<dyn ContentStore>;
    let base = fluree_db_indexer::rebuild_index_from_commits(
        cs.clone(),
        LEDGER,
        &record_at(&c1, 1),
        config(&staging),
    )
    .await
    .expect("base index at t=1");

    let mut record = record_at(&c3, 3);
    record.index_head_id = Some(base.root_id.clone());
    record.index_t = 1;
    let built =
        fluree_db_indexer::build_incremental_index_for_record(cs, &record, config(&staging))
            .await
            .expect("incremental build to t=3");
    assert_eq!(built.index_t, 3);

    assert_name_kept(&predicate_iris(&store, &built.root_id).await);
}

/// A code that no commit publishes cannot be resolved to an IRI: the build
/// refuses the commit instead of writing the term under an empty prefix, and
/// says which ledger and how to repair it.
#[tokio::test]
async fn rebuild_refuses_a_namespace_code_no_commit_publishes() {
    let store = MemoryContentStore::new();
    let c1 = put_commit(&store, 1, None, &[(SUBJECTS, SUBJECTS_NS)]).await;

    let staging = tempfile::TempDir::new().expect("tempdir");
    let err = fluree_db_indexer::rebuild_index_from_commits(
        Arc::new(store) as Arc<dyn ContentStore>,
        LEDGER,
        &record_at(&c1, 1),
        config(&staging),
    )
    .await
    .expect_err("an unpublished namespace code is not indexable");
    let IndexerError::Unindexable(msg) = &err else {
        panic!("unexpected error: {err:?}");
    };
    assert!(msg.contains(&format!("namespace code {VOCAB}")), "{msg}");
    // It names the ledger and the way out, and none of the data.
    assert!(msg.contains(&format!("ledger {LEDGER}")), "{msg}");
    assert!(msg.contains("Re-import the ledger"), "{msg}");
    assert!(!msg.contains("v1") && !msg.contains("s1"), "{msg}");
}

/// On a ledger that drops a graph, an op's graph is resolved first, to tell
/// whether the drop took it. A graph namespace no commit publishes fails
/// there too, and is refused as unindexable rather than retried.
#[tokio::test]
async fn rebuild_refuses_an_unpublished_graph_namespace_on_a_ledger_with_drops() {
    const GRAPHS: u16 = USER_START + 2;
    let store = MemoryContentStore::new();
    let mut first = Commit::new(
        1,
        vec![Flake::new_in_graph(
            Sid::new(GRAPHS, "g"),
            Sid::new(SUBJECTS, "s1"),
            Sid::new(VOCAB, "name"),
            FlakeValue::String("v1".to_string()),
            Sid::new(XSD, "string"),
            1,
            true,
            None,
        )],
    );
    first.namespace_delta = HashMap::from([
        (SUBJECTS, SUBJECTS_NS.to_string()),
        (VOCAB, VOCAB_NS.to_string()),
    ]);
    let c1 = store
        .put(
            ContentKind::Commit,
            &write_commit(&first, false, None).expect("write").bytes,
        )
        .await
        .expect("store commit");
    let mut second = Commit::new(2, vec![name_flake("s2", "v2", 2)]).with_parent(c1);
    second.graph_drops = vec!["http://example.org/other-graph".to_string()];
    let c2 = store
        .put(
            ContentKind::Commit,
            &write_commit(&second, false, None).expect("write").bytes,
        )
        .await
        .expect("store commit");

    let staging = tempfile::TempDir::new().expect("tempdir");
    let err = fluree_db_indexer::rebuild_index_from_commits(
        Arc::new(store) as Arc<dyn ContentStore>,
        LEDGER,
        &record_at(&c2, 2),
        config(&staging),
    )
    .await
    .expect_err("an unpublished graph namespace is not indexable");
    let IndexerError::Unindexable(msg) = &err else {
        panic!("unexpected error: {err:?}");
    };
    assert!(msg.contains(&format!("namespace code {GRAPHS}")), "{msg}");
}

/// The refusal covers subjects too: a subject or a ref object whose
/// namespace no commit publishes would otherwise be stored under its local
/// name alone.
#[tokio::test]
async fn rebuild_refuses_an_unpublished_subject_namespace() {
    const OTHER: u16 = USER_START + 2;
    let in_subject = Flake::new(
        Sid::new(OTHER, "s1"),
        Sid::new(VOCAB, "name"),
        FlakeValue::String("v1".to_string()),
        Sid::new(XSD, "string"),
        1,
        true,
        None,
    );
    let in_object = Flake::new(
        Sid::new(SUBJECTS, "s1"),
        Sid::new(VOCAB, "knows"),
        FlakeValue::Ref(Sid::new(OTHER, "s2")),
        Sid::new(fluree_vocab::namespaces::JSON_LD, "id"),
        1,
        true,
        None,
    );
    for (case, flake) in [("subject", in_subject), ("ref object", in_object)] {
        let store = MemoryContentStore::new();
        let mut commit = Commit::new(1, vec![flake]);
        commit.namespace_delta = HashMap::from([
            (SUBJECTS, SUBJECTS_NS.to_string()),
            (VOCAB, VOCAB_NS.to_string()),
        ]);
        let c1 = store
            .put(
                ContentKind::Commit,
                &write_commit(&commit, false, None).expect("write").bytes,
            )
            .await
            .expect("store commit");

        let staging = tempfile::TempDir::new().expect("tempdir");
        let err = fluree_db_indexer::rebuild_index_from_commits(
            Arc::new(store) as Arc<dyn ContentStore>,
            LEDGER,
            &record_at(&c1, 1),
            config(&staging),
        )
        .await
        .expect_err("an unpublished subject namespace is not indexable");
        let IndexerError::Unindexable(msg) = &err else {
            panic!("{case}: unexpected error: {err:?}");
        };
        assert!(
            msg.contains(&format!("namespace code {OTHER}")),
            "{case}: {msg}"
        );
    }
}
