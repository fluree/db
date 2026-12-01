//! A drop committed while an index install reads the class tables of the
//! graphs dropped after its index stays out of the ledger-wide union the
//! install puts in place.
//!
//! Own binary: it holds the install through a tracing subscriber, and
//! callsite interest is process-wide, so concurrently running tests that
//! install their own would disturb it.

#![cfg(feature = "native")]

use fluree_db_api::{FlureeBuilder, ReindexOptions};
use fluree_db_core::index_stats::ClassPlacement;
use fluree_db_indexer::{IndexerConfig, StatsCompactionPolicy};

const LEDGER: &str = "it/class-store-race:main";
const G1: &str = "http://example.org/g1";

/// Holds the first index install at its wait for the ledger's write lock,
/// signalling `arrived`, until `release`. Shared by every worker thread.
#[derive(Clone)]
struct PauseInstall(
    std::sync::Arc<
        std::sync::Mutex<
            Option<(
                tokio::sync::oneshot::Sender<()>,
                std::sync::mpsc::Receiver<()>,
            )>,
        >,
    >,
);

impl tracing::Subscriber for PauseInstall {
    fn enabled(&self, meta: &tracing::Metadata<'_>) -> bool {
        meta.name() == "index_install_wait"
    }
    fn new_span(&self, attrs: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        if attrs.metadata().name() == "index_install_wait" {
            if let Some((arrived, release)) = self.0.lock().unwrap().take() {
                arrived.send(()).unwrap();
                release
                    .recv_timeout(std::time::Duration::from_secs(30))
                    .unwrap();
            }
        }
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// A drop committed while an index install reads its dropped graphs' class
/// tables, before it takes the write lock, still leaves the union the
/// install puts in place.
#[test]
fn a_drop_during_an_index_install_stays_out_of_the_union() {
    drop_during_install(
        &format!("<{G1}> {{ ex:a a ex:Book ; ex:p 1 . }}"),
        &format!("DROP GRAPH <{G1}>"),
    );
}

/// The default graph has no IRI to match by.
#[test]
fn dropping_the_default_graph_during_an_install_stays_out_of_the_union() {
    drop_during_install("ex:a a ex:Book ; ex:p 1 .", "DROP DEFAULT");
}

/// Hold an install of a root that keeps the class union in the store before
/// its write lock, run `drop` over the ledger `data` seeds, then let it go:
/// the union it puts in place must not count the dropped `Book`.
fn drop_during_install(data: &str, drop: &str) {
    let (arrived, at_lock) = tokio::sync::oneshot::channel();
    let (release, go) = std::sync::mpsc::channel();
    let pause = PauseInstall(std::sync::Arc::new(std::sync::Mutex::new(Some((
        arrived, go,
    )))));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .on_thread_start(move || {
            std::mem::forget(fluree_test_support::scoped_default(pause.clone()))
        })
        .build()
        .unwrap();
    runtime.block_on(async move {
        let dir = tempfile::tempdir().unwrap();
        let src = tempfile::tempdir().unwrap();
        std::fs::write(
            src.path().join("data.trig"),
            format!("@prefix ex: <http://example.org/> . {data}"),
        )
        .unwrap();
        let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
            .without_ledger_caching()
            .without_indexing()
            .build()
            .unwrap();
        fluree
            .create(LEDGER)
            .import(src.path())
            .execute()
            .await
            .unwrap();
        let handle = fluree.ledger_cached(LEDGER).await.unwrap();
        let config = IndexerConfig::default().with_stats_compaction(StatsCompactionPolicy {
            class_detail_inline_bytes: 1,
            class_union_inline_bytes: 1,
            ..StatsCompactionPolicy::default()
        });
        fluree
            .reindex(
                LEDGER,
                ReindexOptions::default().with_indexer_config(config),
            )
            .await
            .unwrap();
        let placement = fluree
            .ledger(LEDGER)
            .await
            .unwrap()
            .snapshot
            .stats
            .as_ref()
            .unwrap()
            .class_placement;
        assert_eq!(placement, ClassPlacement::AllInStore);
        let root_id = fluree
            .nameservice()
            .lookup(LEDGER)
            .await
            .unwrap()
            .unwrap()
            .index_head_id
            .unwrap();
        let cs = fluree.branched_content_store(LEDGER).await.unwrap();
        let installing = handle.clone();
        let install = tokio::spawn(async move {
            installing
                .apply_index_v2(&root_id, cs, None, installing.line())
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(30), at_lock)
            .await
            .unwrap()
            .unwrap();
        fluree
            .stage(&handle)
            .sparql_update(drop)
            .execute()
            .await
            .unwrap();
        let books = |s: &fluree_db_core::LedgerSnapshot| {
            s.stats
                .as_ref()
                .and_then(|t| t.classes.as_ref())
                .iter()
                .flat_map(|c| c.iter())
                .filter(|c| c.class_sid.name.as_ref() == "Book")
                .map(|c| c.count)
                .sum::<u64>()
        };
        assert_eq!(books(&handle.clone_state().await.snapshot), 0);
        release.send(()).unwrap();
        assert!(install.await.unwrap().unwrap(), "installed");
        let after = handle.clone_state().await;
        assert_eq!(books(&after.snapshot), 0, "the drop stays out of the union");
    });
}
