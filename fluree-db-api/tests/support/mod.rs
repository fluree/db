//! Shared test harness for fluree-db-api integration tests.
//!
//! Provides type aliases, helpers, and utilities used by integration tests.

// Many helpers are used by *some* integration test groups but not others.
// Keep them centralized here and silence dead_code warnings in group binaries
// that don't reference every helper.
//
// `allow` (not the repo-preferred `expect`) is deliberate: this module is
// compiled once into each `grp_*` test binary, and the subset of helpers used
// differs per group. `#![expect(dead_code)]` would fire an "unfulfilled
// expectation" warning in any group that happens to use *all* of them, so a
// plain `allow` is the only annotation correct across every binary.
#![allow(dead_code)]

pub mod client_index_install;
pub mod hooked_storage;
pub mod reasoning_lanes;
pub mod recording_ns;
pub mod span_capture;

use fluree_db_api::{LedgerState, Novelty};
use fluree_db_core::LedgerSnapshot;
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;

#[cfg(feature = "native")]
use tokio::task::LocalSet;

use fluree_db_api::{GraphDb, QueryResult};

// =============================================================================
// Type aliases (reduce boilerplate in test signatures)
// =============================================================================

/// Type alias for memory-backed Fluree instance.
pub type MemoryFluree = fluree_db_api::Fluree;

/// Type alias for memory-backed ledger state.
pub type MemoryLedger = LedgerState;

// =============================================================================
// The fast-path kill switch
// =============================================================================

/// The fast-path kill switch (`set_fast_paths_disabled`) is process-wide, and
/// a group binary runs its tests on concurrent threads. A test that turns it
/// on holds the write side for as long as it is on; a test in the same binary
/// that asserts the routing of a lane the switch controls holds the read side
/// across its queries, so none of them is planned with the switch flipped.
pub static FAST_PATH_SWITCH: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

// =============================================================================
// Context helpers
// =============================================================================

/// Standard default context used in Fluree tests
pub fn default_context() -> JsonValue {
    json!({
        "xsd": "http://www.w3.org/2001/XMLSchema#",
        "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
        "rdfs": "http://www.w3.org/2000/01/rdf-schema#",
        "sh": "http://www.w3.org/ns/shacl#",
        "schema": "http://schema.org/",
        "skos": "http://www.w3.org/2008/05/skos#",
        "wiki": "https://www.wikidata.org/wiki/",
        "f": "https://ns.flur.ee/db#"
    })
}

// =============================================================================
// Ledger helpers
// =============================================================================

/// Build a `GraphDb` view directly from a loaded `LedgerState`.
///
/// This is the preferred test-time bridge: it exercises the normal `GraphDb`
/// query execution path.
pub fn graphdb_from_ledger(ledger: &LedgerState) -> GraphDb {
    GraphDb::from_ledger_state(ledger)
}

/// Execute a JSON-LD query against a loaded `LedgerState` via the normal `GraphDb` query path.
pub async fn query_jsonld(
    fluree: &fluree_db_api::Fluree,
    ledger: &LedgerState,
    query_json: &JsonValue,
) -> fluree_db_api::Result<QueryResult> {
    let db = graphdb_from_ledger(ledger);
    fluree.query(&db, query_json).await
}

/// Execute a SPARQL query against a loaded `LedgerState` via the normal `GraphDb` query path.
pub async fn query_sparql(
    fluree: &fluree_db_api::Fluree,
    ledger: &LedgerState,
    sparql: &str,
) -> fluree_db_api::Result<QueryResult> {
    let db = graphdb_from_ledger(ledger);
    fluree.query(&db, sparql).await
}

/// Execute a JSON-LD query and return formatted JSON-LD output (async formatting path).
pub async fn query_jsonld_formatted(
    fluree: &fluree_db_api::Fluree,
    ledger: &LedgerState,
    query_json: &JsonValue,
) -> fluree_db_api::Result<JsonValue> {
    let db = graphdb_from_ledger(ledger);
    let result = fluree.query(&db, query_json).await?;
    Ok(result.to_jsonld_async(db.as_graph_db_ref()).await?)
}

/// Execute a SPARQL query and return formatted JSON-LD output (async formatting
/// path). Lets tests assert named-graph reads via `GRAPH <g> { ... }`, which the
/// JSON-LD/FQL default-graph `where` cannot express.
pub async fn query_sparql_formatted(
    fluree: &fluree_db_api::Fluree,
    ledger: &LedgerState,
    sparql: &str,
) -> fluree_db_api::Result<JsonValue> {
    let db = graphdb_from_ledger(ledger);
    let result = fluree.query(&db, sparql).await?;
    Ok(result.to_jsonld_async(db.as_graph_db_ref()).await?)
}

/// Execute a JSON-LD query and format using a provided formatter config (async).
pub async fn query_jsonld_format(
    fluree: &fluree_db_api::Fluree,
    ledger: &LedgerState,
    query_json: &JsonValue,
    config: &fluree_db_api::FormatterConfig,
) -> fluree_db_api::Result<JsonValue> {
    let db = graphdb_from_ledger(ledger);
    let result = fluree.query(&db, query_json).await?;
    Ok(result.format_async(db.as_graph_db_ref(), config).await?)
}

/// Execute a JSON-LD query with policy enforcement via view composition.
pub async fn query_jsonld_with_policy(
    fluree: &fluree_db_api::Fluree,
    ledger: &LedgerState,
    query_json: &JsonValue,
    policy: &fluree_db_policy::PolicyContext,
) -> fluree_db_api::Result<QueryResult> {
    let db = graphdb_from_ledger(ledger).with_policy(Arc::new(policy.clone()));
    fluree.query(&db, query_json).await
}

/// Execute a JSON-LD query with tracking enabled (fuel/time/policy stats).
///
/// This uses the public builder path (`GraphDb::query(...).execute_tracked()`), not
/// the `Fluree::query_ledger_tracked` convenience.
pub async fn query_jsonld_tracked(
    fluree: &fluree_db_api::Fluree,
    ledger: &LedgerState,
    query_json: &JsonValue,
) -> std::result::Result<fluree_db_api::TrackedQueryResponse, fluree_db_api::TrackedErrorResponse> {
    let db = graphdb_from_ledger(ledger);
    db.query(fluree).jsonld(query_json).execute_tracked().await
}

/// Decode every edge-annotation bundle whose reified SUBJECT is `subject_iri`
/// within graph `g_id` of `ledger`, via `EdgeKey::from_reifies_facts` — the
/// exact path both readers (JSON-LD hydration + attachment indexer) take.
///
/// Panics on a decode error (`GraphMismatch` / `Duplicate` — the silent-drop
/// failure mode of a bad graph re-home), so a returned key is proof the bundle
/// is self-consistent. Locating the reifier by `f:reifiesSubject` (not by
/// `@id`) works for both anonymous and explicit reifiers. Returned keys are
/// ordered by reifier Sid.
///
/// Uses point (`Eq`) POST + SPOT lookups rather than an unbounded scan so it
/// works on both the novelty path and the V3 binary-index provider (which
/// rejects `RangeTest::Ge` full scans).
pub async fn decode_annotations_for_subject(
    ledger: &LedgerState,
    g_id: fluree_db_core::GraphId,
    subject_iri: &str,
) -> Vec<fluree_db_core::edge::EdgeKey> {
    use fluree_db_core::comparator::IndexType;
    use fluree_db_core::edge::EdgeKey;
    use fluree_db_core::range::{range_with_overlay, RangeMatch, RangeOptions, RangeTest};
    use fluree_db_core::FlakeValue;

    let subject_sid = ledger
        .snapshot
        .encode_iri(subject_iri)
        .expect("encode subject IRI");
    let reifies_subject_pid = fluree_db_core::namespaces::reifies_subject_sid().clone();

    // Reifier subjects: POST lookup of f:reifiesSubject → subject, in g_id.
    let pointers = range_with_overlay(
        &ledger.snapshot,
        g_id,
        ledger.novelty.as_ref(),
        IndexType::Post,
        RangeTest::Eq,
        RangeMatch::predicate_object(reifies_subject_pid, FlakeValue::Ref(subject_sid)),
        RangeOptions::new().with_to_t(ledger.t()),
    )
    .await
    .expect("scan f:reifiesSubject pointers");

    let mut reifiers: Vec<fluree_db_core::Sid> = pointers
        .iter()
        .filter(|f| f.op)
        .map(|f| f.s.clone())
        .collect();
    reifiers.sort();
    reifiers.dedup();

    let mut keys = Vec::with_capacity(reifiers.len());
    for ann_sid in reifiers {
        let subject_flakes = range_with_overlay(
            &ledger.snapshot,
            g_id,
            ledger.novelty.as_ref(),
            IndexType::Spot,
            RangeTest::Eq,
            RangeMatch::subject(ann_sid.clone()),
            RangeOptions::new().with_to_t(ledger.t()),
        )
        .await
        .expect("scan annotation subject flakes");
        // Index-decoded flakes carry `g: None` — the graph is the index they
        // came from, not a field on the flake — while `f:reifiesGraph` names
        // the graph. `from_reifies_facts` reconciles the two, so without this
        // stamp an indexed named-graph bundle decodes as `GraphMismatch` and
        // this helper reports a defect that isn't there. Production scans of a
        // reifier's own facts stamp for the same reason (`stamp_graph` in
        // `fluree-db-transact`).
        let g_sid = subject_flakes.iter().find_map(|f| {
            (f.op && f.p.name.as_ref() == fluree_vocab::db::REIFIES_GRAPH)
                .then(|| match &f.o {
                    FlakeValue::Ref(sid) => Some(sid.clone()),
                    _ => None,
                })
                .flatten()
        });
        let bundle: Vec<_> = subject_flakes
            .iter()
            .filter(|f| f.op && fluree_db_core::is_reserved_reifies_predicate(&f.p))
            .cloned()
            .map(|mut f| {
                f.g = g_sid.clone();
                f
            })
            .collect();
        let key = EdgeKey::from_reifies_facts(&bundle).unwrap_or_else(|e| {
            panic!(
                "from_reifies_facts failed for reifier {ann_sid} in g_id {g_id}: \
                 {e:?}; bundle: {bundle:#?}"
            )
        });
        keys.push(key);
    }
    keys
}

/// Create a genesis ledger state for the given ledger ID.
///
/// This is the Rust equivalent of `(fluree/create conn "ledger")` prior to the first commit:
/// the nameservice has no record yet, and `commit()` will create one via `publish_commit()`.
pub fn genesis_ledger(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    genesis_ledger_for_fluree(fluree, ledger_id)
}

/// Generic version of `genesis_ledger` for any `Fluree` storage backend.
///
/// The ledger ID is normalized to canonical `name:branch` form (e.g., `"mydb"` → `"mydb:main"`)
/// so that the `LedgerSnapshot.ledger_id` matches the canonical form used by the nameservice and
/// content-addressed storage paths.
pub fn genesis_ledger_for_fluree(_fluree: &fluree_db_api::Fluree, ledger_id: &str) -> LedgerState {
    let canonical = fluree_db_core::ledger_id::normalize_ledger_id(ledger_id)
        .unwrap_or_else(|_| ledger_id.to_string());
    let db = LedgerSnapshot::genesis(&canonical);
    LedgerState::new(db, Novelty::new(0))
}

/// Two instances over one storage and one nameservice, each with its own
/// ledger cache: the shape of several servers sharing S3 and DynamoDB. A
/// change one makes reaches the other only through storage.
pub fn instances_sharing_storage() -> (MemoryFluree, MemoryFluree) {
    let storage = fluree_db_core::MemoryStorage::new();
    let nameservice = Arc::new(fluree_db_nameservice::memory::MemoryNameService::new());
    let instance = || {
        fluree_db_api::FlureeBuilder::memory().build_with(
            storage.clone(),
            fluree_db_api::NameServiceMode::ReadWrite(nameservice.clone()),
        )
    };
    (instance(), instance())
}

// =============================================================================
// SHACL helpers
// =============================================================================

/// A ledger config node that enables SHACL, to write with a test's shapes (in
/// a JSON-LD `@graph`, or on its own). Shapes are enforced only where the
/// ledger config sets `f:shaclEnabled true`. Full IRIs, so it needs no
/// `@context`.
pub fn shacl_enabled_config_node() -> JsonValue {
    json!({
        "@id": "urn:config:main",
        "@type": "https://ns.flur.ee/db#LedgerConfig",
        "@graph": "config",
        "https://ns.flur.ee/db#shaclDefaults": {
            "@id": "urn:config:shacl",
            "https://ns.flur.ee/db#shaclEnabled": true
        }
    })
}

/// Commit [`shacl_enabled_config_node`] to `ledger`.
pub async fn enable_shacl(fluree: &MemoryFluree, ledger: MemoryLedger) -> MemoryLedger {
    fluree
        .insert(ledger, &shacl_enabled_config_node())
        .await
        .expect("enable SHACL in the ledger config")
        .ledger
}

// =============================================================================
// Common seeding helpers
// =============================================================================

/// Seed a ledger with a user that has a sensitive `schema:ssn` property.
///
/// Uses the default graph and returns the updated ledger.
pub async fn seed_user_with_ssn(
    fluree: &MemoryFluree,
    ledger_id: &str,
    user_id: &str,
    ssn: &str,
) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id);
    let txn = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/"
        },
        "@graph": [
            {
                "@id": user_id,
                "@type": "ex:User",
                "schema:name": "Alice",
                "schema:ssn": ssn,
                "ex:age": 25
            }
        ]
    });

    fluree.insert(ledger0, &txn).await.expect("seed").ledger
}

/// Rebuild and publish a binary index for the ledger's current commit head.
///
/// Use this in regression tests that need to exercise the FIR6/binary-only
/// reload path rather than the purely in-memory novelty path. The rebuild
/// replaces an index already published at the same `t`, so a test that asks
/// for a full rebuild reads one ([`publish_built_index`]). A branch's
/// pre-fork commits live in its source's namespace, so the rebuild reads
/// through the branch-aware store.
pub async fn rebuild_and_publish_index(fluree: &fluree_db_api::Fluree, ledger_id: &str) {
    let record = fluree
        .nameservice()
        .lookup(ledger_id)
        .await
        .expect("nameservice lookup")
        .expect("ledger record should exist");
    let result = fluree_db_indexer::rebuild_index_from_commits(
        fluree.branched_content_store(ledger_id).await.unwrap(),
        ledger_id,
        &record,
        fluree_db_indexer::IndexerConfig::default(),
    )
    .await
    .expect("index rebuild should succeed");
    publish_built_index(fluree, ledger_id, result.index_t, &result.root_id).await;
}

/// Like `rebuild_and_publish_index`, but uses `build_index_for_record` which
/// chooses **incremental** indexing when a base index exists and the commit
/// gap is small. The plain rebuild helper always does a full rebuild;
/// callers exercising the incremental code path should use this instead.
pub async fn build_and_publish_index(fluree: &fluree_db_api::Fluree, ledger_id: &str) {
    let record = fluree
        .nameservice()
        .lookup(ledger_id)
        .await
        .expect("nameservice lookup")
        .expect("ledger record should exist");
    let result = fluree_db_indexer::build_index_for_record(
        fluree.branched_content_store(ledger_id).await.unwrap(),
        &record,
        fluree_db_indexer::IndexerConfig::default(),
    )
    .await
    .expect("index build should succeed");
    publish_built_index(fluree, ledger_id, result.index_t, &result.root_id).await;
}

/// Build the index incrementally over the published one and publish it, with
/// no fallback to a full rebuild: the build fails if the incremental path
/// does. For tests whose incremental lane must not quietly become a rebuild.
#[cfg(feature = "native")]
pub async fn build_incrementally_and_publish_index(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
) {
    let record = fluree
        .nameservice()
        .lookup(ledger_id)
        .await
        .expect("nameservice lookup")
        .expect("ledger record should exist");
    assert!(
        record.index_head_id.is_some(),
        "an incremental build needs a published index"
    );
    let result = fluree_db_indexer::build_incremental_index_for_record(
        fluree.branched_content_store(ledger_id).await.unwrap(),
        &record,
        fluree_db_indexer::IndexerConfig::default(),
    )
    .await
    .expect("incremental index build should succeed");
    publish_built_index(fluree, ledger_id, result.index_t, &result.root_id).await;
}

/// Publish the index a test built, and fail closed if it didn't take.
///
/// `publish_index` declines, silently, an index whose `t` is not newer than
/// the one already published. So a second build at one `t` (a full rebuild
/// after an incremental build, a repeat rebuild, or a build that a background
/// indexer beat to that `t`) left the test reading the index it meant to
/// replace. This publishes the way `Fluree::reindex` does, replacing an index
/// of the same `t`, so the test reads the build it asked for. A newer
/// published index can't be replaced, and that panics: the test's reads would
/// not see its build. Build the `Fluree` with `without_indexing()` so no
/// background indexer publishes ahead of the test.
pub async fn publish_built_index(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    index_t: i64,
    root_id: &fluree_db_core::ContentId,
) {
    fluree
        .publisher()
        .expect("read-write nameservice")
        .publish_index_allow_equal(ledger_id, index_t, root_id)
        .await
        .expect("publish index");
    let published = fluree
        .nameservice()
        .lookup(ledger_id)
        .await
        .expect("nameservice lookup")
        .expect("ledger record should exist");
    assert_eq!(
        published.index_head_id.as_ref(),
        Some(root_id),
        "{ledger_id}: the index built at t={index_t} was not published; the \
         nameservice holds one at t={}. The test would read that index instead. \
         Is a background indexer running? Build the Fluree `without_indexing()`.",
        published.index_t
    );
}

// =============================================================================
// Indexing helpers (native tests)
// =============================================================================

/// Trigger background indexing for `ledger_id` at `t` and wait for completion.
#[cfg(feature = "native")]
pub async fn trigger_index_and_wait(
    handle: &fluree_db_indexer::IndexerHandle,
    ledger_id: &str,
    t: i64,
) {
    let _ = trigger_index_and_wait_outcome(handle, ledger_id, t).await;
}

/// Trigger background indexing for `ledger_id` at `t` and return the completion outcome.
#[cfg(feature = "native")]
pub async fn trigger_index_and_wait_outcome(
    handle: &fluree_db_indexer::IndexerHandle,
    ledger_id: &str,
    t: i64,
) -> fluree_db_api::IndexOutcome {
    let completion = handle
        .trigger(&fluree_db_api::LedgerId::parse(ledger_id).unwrap(), t)
        .await;
    match completion.wait().await {
        ok @ fluree_db_api::IndexOutcome::Completed { .. } => ok,
        fluree_db_api::IndexOutcome::Failed(e) => panic!("indexing failed: {e}"),
        fluree_db_api::IndexOutcome::Cancelled => panic!("indexing cancelled"),
    }
}

// =============================================================================
// Background indexing helpers (tests)
// =============================================================================

/// Start a `BackgroundIndexerWorker` on a `tokio::task::LocalSet` and return the handle.
///
/// Equivalent to tests that wait on indexing completion
/// and then block until indexing completes. In Rust, tests should:
/// - transact (get `receipt.t`)
/// - `handle.trigger(ledger_id, receipt.t)`
/// - `completion.wait().await`
#[cfg(feature = "native")]
pub fn start_background_indexer_local(
    backend: fluree_db_core::StorageBackend,
    nameservice: Arc<dyn fluree_db_nameservice::IndexingNameService>,
    config: fluree_db_indexer::IndexerConfig,
) -> (LocalSet, fluree_db_indexer::IndexerHandle) {
    let (worker, handle) =
        fluree_db_api::BackgroundIndexerWorker::new(backend, nameservice, config);

    let local = LocalSet::new();
    local.spawn_local(worker.run());

    (local, handle)
}

/// Variant that wires an `AttachmentEventsProvider` against a
/// running `Fluree`'s `LedgerManager`. Tests that exercise the M2b
/// arena-seal path use this so the worker resolves per-job
/// attachment events from the live overlay.
///
/// The provider returns `Augment(events)` — the safe default
/// matching the api's production behavior.
#[cfg(feature = "native")]
pub fn start_background_indexer_with_attachments(
    fluree: &fluree_db_api::Fluree,
    config: fluree_db_indexer::IndexerConfig,
) -> (LocalSet, fluree_db_indexer::IndexerHandle) {
    use async_trait::async_trait;
    use fluree_db_indexer::{AttachmentEventCoverage, AttachmentEventsProvider};

    struct TestProvider {
        manager: Arc<fluree_db_api::LedgerManager>,
    }

    impl std::fmt::Debug for TestProvider {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("TestProvider").finish()
        }
    }

    #[async_trait]
    impl AttachmentEventsProvider for TestProvider {
        async fn attachment_events(
            &self,
            ledger_id: &fluree_db_api::LedgerId,
        ) -> Option<AttachmentEventCoverage> {
            use fluree_db_api::ledger_manager::RunningCoverage;
            let result = self
                .manager
                .try_running_attachment_events(ledger_id)
                .await?;
            Some(match result.coverage {
                RunningCoverage::Authoritative => {
                    AttachmentEventCoverage::Authoritative(result.events)
                }
                RunningCoverage::Augment => AttachmentEventCoverage::Augment(result.events),
            })
        }
    }

    let manager = fluree
        .ledger_manager()
        .expect("test must be built with with_ledger_cache_config")
        .clone();
    let provider: Arc<dyn AttachmentEventsProvider> = Arc::new(TestProvider { manager });
    let config = config.with_attachment_events_provider(provider);

    start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .publisher_arc()
            .expect("test setup requires ReadWrite nameservice mode"),
        config,
    )
}

/// Force the LedgerManager to apply the just-published index onto
/// the cached ledger handle, then poll until `snapshot.t` (the
/// **indexed** t) catches up.
///
/// `trigger_index_and_wait` only waits on the worker's completion;
/// `apply_index_v2` runs via `notify`. We can't use
/// `Fluree::refresh` directly here — its fast path keys on the
/// commit-t, which already equals `target_index_t` post-insert,
/// short-circuiting before `notify` runs. Instead we call
/// `LedgerManager::notify` directly with the latest ns_record so
/// the IndexOnly branch fires.
#[cfg(feature = "native")]
pub async fn wait_for_index_application(
    fluree: &fluree_db_api::Fluree,
    ledger_id: &str,
    target_index_t: i64,
) {
    use fluree_db_api::NsNotify;
    use std::time::{Duration, Instant};

    let ns_record = fluree
        .nameservice()
        .lookup(ledger_id)
        .await
        .expect("ns lookup")
        .expect("ns record present");
    let canonical = ns_record.ledger_id.clone();

    // Fire notify so the cache applies the new index.
    let mgr = fluree
        .ledger_manager()
        .expect("ledger caching must be enabled");
    let _ = mgr
        .notify(NsNotify {
            ledger_id: canonical.clone(),
            record: Some(ns_record),
        })
        .await
        .expect("notify after reindex");

    // Poll the cached handle's snapshot.t (the *indexed* t). The deadline
    // bounds a broken path, not a loaded runner — nextest hard-kills a true
    // hang at 360s, so a short budget here only buys flakes.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let handle = fluree
            .ledger_cached(&canonical)
            .await
            .expect("ledger_cached during wait");
        let view = handle.snapshot().await;
        if view.snapshot.t >= target_index_t {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for cached handle's snapshot.t to reach {target_index_t}; current={}",
            view.snapshot.t
        );
        tokio::task::yield_now().await;
    }
}

// =============================================================================
// Index config assertions
// =============================================================================

/// Sanity-check that the soft reindex threshold constant is stable.
///
/// `IndexConfig` no longer has a `Default` impl — configuration policy lives
/// at the API layer — so this helper only pins the soft-threshold constant
/// used by production defaults. It's called from many tests as a cheap
/// guard against accidental constant drift; kept for backward compatibility
/// with those call sites.
pub fn assert_index_defaults() {
    assert_eq!(
        fluree_db_api::server_defaults::DEFAULT_REINDEX_MIN_BYTES,
        100
    );
}

// =============================================================================
// Result normalization (for unordered comparisons)
// =============================================================================

/// Normalize JSON-LD row results for unordered comparison.
///
/// Sorts rows by their JSON string representation so tests can compare
/// result sets without relying on a specific order.
pub fn normalize_rows(v: &JsonValue) -> Vec<JsonValue> {
    let mut rows = v.as_array().expect("expected JSON array of rows").to_vec();

    rows.sort_by(|a, b| {
        serde_json::to_string(a)
            .unwrap_or_default()
            .cmp(&serde_json::to_string(b).unwrap_or_default())
    });

    rows
}

/// Normalize SPARQL JSON bindings for unordered comparison.
///
/// Extracts `results.bindings` from a SPARQL JSON response and sorts
/// the bindings by their JSON string representation.
pub fn normalize_sparql_bindings(v: &JsonValue) -> Vec<JsonValue> {
    let bindings = v
        .get("results")
        .and_then(|r| r.get("bindings"))
        .and_then(|b| b.as_array())
        .expect("SPARQL JSON results.bindings should be an array");
    let mut out: Vec<JsonValue> = bindings.to_vec();
    out.sort_by(|a, b| {
        serde_json::to_string(a)
            .unwrap()
            .cmp(&serde_json::to_string(b).unwrap())
    });
    out
}

/// Normalize single-variable results (flat array) for comparison.
pub fn normalize_flat_results(v: &JsonValue) -> Vec<JsonValue> {
    let mut items: Vec<JsonValue> = v.as_array().expect("expected JSON array").to_vec();
    items.sort_by(|a, b| {
        serde_json::to_string(a)
            .unwrap_or_default()
            .cmp(&serde_json::to_string(b).unwrap_or_default())
    });
    items
}

// =============================================================================
// Common @context helpers
// =============================================================================

/// Common @context for ex: and schema: prefixes.
///
/// Returns:
/// ```json
/// {
///   "ex": "http://example.org/ns/",
///   "schema": "http://schema.org/",
///   "xsd": "http://www.w3.org/2001/XMLSchema#"
/// }
/// ```
pub fn context_ex_schema() -> JsonValue {
    json!({
        "ex": "http://example.org/ns/",
        "schema": "http://schema.org/",
        "xsd": "http://www.w3.org/2001/XMLSchema#"
    })
}

// =============================================================================
// Test data fixtures
// =============================================================================

/// People test data
pub fn people_data() -> JsonValue {
    json!([
        {
            "@id": "ex:brian",
            "@type": "ex:User",
            "schema:name": "Brian",
            "schema:email": "brian@example.org",
            "schema:age": 50,
            "ex:favNums": 7
        },
        {
            "@id": "ex:alice",
            "@type": "ex:User",
            "schema:name": "Alice",
            "schema:email": "alice@example.org",
            "schema:age": 50,
            "ex:favNums": [42, 76, 9],
            "schema:birthDate": {"@value": "1974-09-26", "@type": "xsd:date"}
        },
        {
            "@id": "ex:cam",
            "@type": "ex:User",
            "schema:name": "Cam",
            "schema:email": "cam@example.org",
            "schema:age": 34,
            "ex:favNums": [5, 10],
            "ex:friend": ["ex:brian", "ex:alice"]
        },
        {
            "@id": "ex:liam",
            "@type": "ex:User",
            "schema:name": "Liam",
            "schema:email": "liam@example.org",
            "schema:age": 13,
            "ex:favNums": [42, 11],
            "ex:friend": ["ex:brian", "ex:alice", "ex:cam"],
            "schema:birthDate": {"@value": "2011-09-26", "@type": "xsd:date"}
        }
    ])
}

/// Seed the "people" dataset used by JSON-LD filter/optional/union tests.
pub async fn seed_people_filter_dataset(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id);
    let ctx = context_ex_schema();

    let insert = json!({
        "@context": ctx,
        "@graph": [
            {
                "@id": "ex:brian",
                "@type": "ex:User",
                "schema:name": "Brian",
                "schema:email": "brian@example.org",
                "schema:age": 50,
                "ex:last": "Smith",
                "ex:favNums": 7
            },
            {
                "@id": "ex:alice",
                "@type": "ex:User",
                "schema:name": "Alice",
                "schema:email": "alice@example.org",
                "schema:age": 42,
                "ex:last": "Smith",
                "ex:favColor": "Green",
                "ex:favNums": [42, 76, 9]
            },
            {
                "@id": "ex:cam",
                "@type": "ex:User",
                "schema:name": "Cam",
                "schema:email": "cam@example.org",
                "schema:age": 34,
                "ex:last": "Jones",
                "ex:favColor": "Blue",
                "ex:favNums": [5, 10],
                "ex:friend": [{"@id": "ex:brian"}, {"@id": "ex:alice"}]
            },
            {
                "@id": "ex:david",
                "@type": "ex:User",
                "schema:name": "David",
                "schema:email": "david@example.org",
                "schema:age": 46,
                "ex:last": "Jones",
                "ex:favNums": [15, 70],
                "ex:friend": [{"@id": "ex:cam"}]
            }
        ]
    });

    fluree
        .insert(ledger0, &insert)
        .await
        .expect("seed insert should succeed")
        .ledger
}

/// Seed the "people" dataset used by JSON-LD compound query tests.
pub async fn seed_people_compound_dataset(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id);
    let insert = json!({
        "@context": {
            "id":"@id",
            "type":"@type",
            "schema":"http://schema.org/",
            "ex":"http://example.org/ns/"
        },
        "@graph": [
            {"@id":"ex:brian","@type":"ex:User","schema:name":"Brian","schema:email":"brian@example.org","schema:age":50,"ex:favNums":7},
            {"@id":"ex:alice","@type":"ex:User","schema:name":"Alice","schema:email":"alice@example.org","schema:age":50,"ex:favNums":[42,76,9]},
            {"@id":"ex:cam","@type":"ex:User","schema:name":"Cam","schema:email":"cam@example.org","schema:age":34,"ex:favNums":[5,10],"ex:friend":[{"@id":"ex:brian"},{"@id":"ex:alice"}]}
        ]
    });

    fluree.insert(ledger0, &insert).await.expect("seed").ledger
}

/// Seed a small "people" dataset used by policy + query-connection tests.
///
/// Includes `schema:ssn` so view-policy behavior can be tested.
pub async fn seed_people_with_ssn(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id);

    let txn = json!({
        "@context": {
            "ex": "http://example.org/ns/",
            "schema": "http://schema.org/",
            "f": "https://ns.flur.ee/db#"
        },
        "@graph": [
            {
                "@id": "ex:alice",
                "@type": "ex:User",
                "schema:name": "Alice",
                "schema:email": "alice@flur.ee",
                "schema:birthDate": "2022-08-17",
                "schema:ssn": "111-11-1111"
            },
            {
                "@id": "ex:john",
                "@type": "ex:User",
                "schema:name": "John",
                "schema:email": "john@flur.ee",
                "schema:birthDate": "2021-08-17",
                "schema:ssn": "888-88-8888"
            }
        ]
    });

    fluree
        .insert(ledger0, &txn)
        .await
        .expect("seed should succeed")
        .ledger
}

/// Load people test data into a new ledger
pub async fn load_people(fluree: &MemoryFluree) -> Result<String, Box<dyn std::error::Error>> {
    let ledger_id = "test/people:main";
    let ledger = fluree.create_ledger(ledger_id).await?;

    let ctx = json!([
        default_context(),
        {"ex": "http://example.org/ns/"}
    ]);

    let insert_txn = json!({
        "@context": ctx,
        "@graph": people_data()
    });

    fluree.insert(ledger, &insert_txn).await?;
    Ok(ledger_id.to_string())
}

// =============================================================================
// Collector end-to-end scenario (shared by the file and the S3 + DynamoDB suites)
// =============================================================================

/// Indexer settings under which every publish past the second collects:
/// one old version kept, no age guard.
#[cfg(feature = "native")]
pub fn collecting_indexer_config() -> fluree_db_indexer::IndexerConfig {
    fluree_db_indexer::IndexerConfig {
        gc_max_old_indexes: 1,
        gc_min_time_mins: 0,
        ..fluree_db_indexer::IndexerConfig::small()
    }
}

/// Drive a ledger and a fork of it through builds the running worker
/// collects behind, then drop the fork, and check after each stage that
/// every dictionary blob a surviving chain references is still in storage.
///
/// Subject ids are sequential on purpose: that is the key pattern under
/// which a reverse-dictionary leaf split recreates a blob an earlier
/// manifest named as garbage.
///
/// `fluree` must be in background indexing mode on `handle`, whose worker
/// is running with [`collecting_indexer_config`].
#[cfg(feature = "native")]
pub async fn run_collector_and_fork_drop_scenario(
    fluree: &fluree_db_api::Fluree,
    handle: &fluree_db_indexer::IndexerHandle,
    ledger_name: &str,
) {
    use fluree_db_core::ContentStore;
    use fluree_db_indexer::{shared_refs_of_branches, BranchIndexHead};
    use std::time::Duration;

    let main_id = format!("{ledger_name}:main");
    let dev_id = format!("{ledger_name}:dev");
    let index_cfg = fluree_db_api::IndexConfig {
        reindex_min_bytes: 0,
        reindex_max_bytes: 1_000_000_000,
    };

    // One transaction of sequential subjects, then a build through the worker.
    let round = |ledger_id: String, round: usize| {
        let index_cfg = index_cfg.clone();
        async move {
            let ledger = fluree.ledger(&ledger_id).await.expect("load ledger");
            let subjects: Vec<_> = (0..40)
                .map(|i| json!({"@id": format!("ex:item-{:06}", round * 1000 + i), "ex:val": i}))
                .collect();
            let tx = json!({
                "@context": {"ex": "http://example.org/ns/"},
                "@graph": subjects
            });
            let result = fluree
                .insert_with_opts(
                    ledger,
                    &tx,
                    fluree_db_transact::TxnOpts::default(),
                    fluree_db_transact::CommitOpts::default(),
                    &index_cfg,
                )
                .await
                .expect("insert");
            let completion = handle
                .trigger(
                    &fluree_db_api::LedgerId::parse(&ledger_id).unwrap(),
                    result.receipt.t,
                )
                .await;
            match tokio::time::timeout(Duration::from_secs(120), completion.wait())
                .await
                .expect("build timed out: a release window must not wedge the worker")
            {
                fluree_db_api::IndexOutcome::Completed { .. } => {}
                other => panic!("build on {ledger_id} did not complete: {other:?}"),
            }
        }
    };

    // Every dictionary blob `ledger_id`'s whole chain references is present.
    let assert_dicts_present = |ledger_id: String, stage: &'static str| async move {
        // Let a pass the last publish spawned finish before looking.
        drop(
            handle
                .hold_gc(&fluree_db_api::LedgerName::parse(ledger_name).unwrap())
                .await,
        );
        let head = fluree
            .nameservice()
            .lookup(&ledger_id)
            .await
            .expect("lookup")
            .expect("record")
            .index_head_id;
        let refs = shared_refs_of_branches(
            fluree.backend(),
            &[BranchIndexHead {
                ledger_id: fluree_db_api::LedgerId::parse(&ledger_id).unwrap(),
                index_head_id: head,
            }],
            None,
        )
        .await
        .expect("walk chain");
        assert!(
            !refs.is_empty(),
            "{stage}: {ledger_id} references no dictionaries"
        );
        let store = fluree.content_store(&ledger_id);
        for cid in &refs {
            assert!(
                store.has(cid).await.expect("has"),
                "{stage}: {ledger_id} still references dictionary blob {cid}, which is gone"
            );
        }
    };

    fluree.create_ledger(ledger_name).await.expect("create");
    let first_root = {
        round(main_id.clone(), 0).await;
        fluree
            .nameservice()
            .lookup(&main_id)
            .await
            .unwrap()
            .unwrap()
            .index_head_id
            .expect("first build published")
    };
    for r in 1..4 {
        round(main_id.clone(), r).await;
    }
    assert_dicts_present(main_id.clone(), "main alone").await;

    // The collector really ran: the first version is past retention.
    let store = fluree.content_store(&main_id);
    let mut collected = false;
    for _ in 0..100 {
        if !store.has(&first_root).await.expect("has") {
            collected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        collected,
        "the collector never released the first index version"
    );

    // Fork, build on the fork, then keep building on main: main's passes now
    // name blobs the fork's copied root still reads.
    fluree
        .create_branch(ledger_name, "dev", None, None)
        .await
        .expect("create branch");
    for r in 10..12 {
        round(dev_id.clone(), r).await;
    }
    for r in 4..7 {
        round(main_id.clone(), r).await;
    }
    assert_dicts_present(main_id.clone(), "after fork").await;
    assert_dicts_present(dev_id.clone(), "after fork").await;

    let report = tokio::time::timeout(
        Duration::from_secs(120),
        fluree.drop_branch(ledger_name, "dev"),
    )
    .await
    .expect("branch drop timed out")
    .expect("branch drop");
    assert!(report.warnings.is_empty(), "{:?}", report.warnings);
    assert_dicts_present(main_id.clone(), "after fork drop").await;

    // And the worker still builds once the drop's window has closed.
    round(main_id.clone(), 7).await;
    assert_dicts_present(main_id.clone(), "after a build following the drop").await;
}

/// The RDF lists `subject predicate` holds in `ledger`'s default graph, each
/// as its members' integer values, sorted. Read through the shared list
/// reader, so a list reads the same whether it is stored as positioned
/// members or as an explicit `rdf:first`/`rdf:rest` chain.
#[allow(dead_code)]
pub async fn stored_int_lists(
    ledger: &LedgerState,
    subject: &str,
    predicate: &str,
) -> Vec<Vec<i64>> {
    stored_int_lists_in(ledger, 0, subject, predicate).await
}

/// [`stored_int_lists`] in graph `g_id`.
#[allow(dead_code)]
pub async fn stored_int_lists_in(
    ledger: &LedgerState,
    g_id: fluree_db_core::GraphId,
    subject: &str,
    predicate: &str,
) -> Vec<Vec<i64>> {
    use fluree_db_core::comparator::IndexType;
    use fluree_db_core::range::{RangeMatch, RangeTest};
    use fluree_db_core::FlakeValue;
    let snapshot = &ledger.snapshot;
    let (Some(s), Some(p)) = (snapshot.encode_iri(subject), snapshot.encode_iri(predicate)) else {
        return Vec::new();
    };
    let db = ledger.as_graph_db_ref(g_id);
    let values = db
        .range(
            IndexType::Spot,
            RangeTest::Eq,
            RangeMatch {
                s: Some(s),
                p: Some(p),
                ..Default::default()
            },
        )
        .await
        .expect("range");
    let read = fluree_db_core::rdf_list::read_lists(db, &values)
        .await
        .expect("read lists");
    assert!(read.malformed == 0 && read.values.is_empty(), "{read:?}");
    let mut lists: Vec<Vec<i64>> = read
        .lists
        .into_iter()
        .map(|members| {
            members
                .into_iter()
                .map(|m| match m {
                    FlakeValue::Long(n) => n,
                    other => panic!("integer member expected, got {other:?}"),
                })
                .collect()
        })
        .collect();
    lists.sort();
    lists
}

// =============================================================================
// Stored ill-typed literals
// =============================================================================

/// Create `ledger_id` holding `literals`, each `(subject, predicate, lexical,
/// xsd local name)` stored as an ill-typed literal, as text under its
/// datatype, beside the valid statements in `turtle`.
///
/// Every transaction refuses an ill-typed literal, but a ledger may hold one:
/// written before transactions refused them, or by bulk import, which keeps
/// them. A pushed commit carries them in, the way such a commit replicates: a
/// placeholder string per literal is committed on a sender ledger, its object
/// and datatype are rewritten in the commit, and the sender's line is pushed
/// to the new ledger.
pub async fn ledger_with_stored_ill_typed_literals(
    fluree: &MemoryFluree,
    ledger_id: &str,
    turtle: &str,
    literals: &[(&str, &str, &str, &str)],
) -> LedgerState {
    use fluree_db_api::{Base64Bytes, GovernanceOptions, IndexConfig, PushCommitsRequest};
    use fluree_db_core::commit::codec::{read_commit, write_commit};
    use fluree_db_core::{FlakeValue, Sid};

    let placeholder = |i: usize| format!("stored-ill-typed-placeholder-{i}");
    let sender = format!("{ledger_id}-sender");
    let ledger = fluree.create_ledger(&sender).await.expect("create sender");
    let mut doc = turtle.to_string();
    for (i, (subject, predicate, _, _)) in literals.iter().enumerate() {
        doc.push_str(&format!(
            "\n<{subject}> <{predicate}> \"{}\" .",
            placeholder(i)
        ));
    }
    fluree
        .insert_turtle(ledger, &doc)
        .await
        .expect("placeholders");

    let store = fluree.branched_content_store(&sender).await.unwrap();
    let head = fluree
        .ledger(&sender)
        .await
        .unwrap()
        .head_commit_id
        .expect("sender has a head");
    let plan = fluree_db_core::plan_commit_transfer(store.as_ref(), &head, None)
        .await
        .unwrap()
        .expect("a full line");
    let mut commits = Vec::new();
    let mut blobs = std::collections::HashMap::new();
    for cid in &plan.lineage {
        let bytes = store.get(cid).await.unwrap();
        let mut decoded = read_commit(&bytes).unwrap();
        if let Some(txn) = decoded.txn.clone() {
            blobs.insert(txn.to_string(), Base64Bytes(store.get(&txn).await.unwrap()));
        }
        let mut rewrote = false;
        for flake in &mut decoded.flakes {
            for (i, (_, _, lexical, xsd_local)) in literals.iter().enumerate() {
                if flake.o == FlakeValue::String(placeholder(i)) {
                    flake.o = FlakeValue::String(lexical.to_string());
                    flake.dt = Sid::new(fluree_vocab::namespaces::XSD, *xsd_local);
                    rewrote = true;
                }
            }
        }
        let bytes = if rewrote {
            write_commit(&decoded, false, None).unwrap().bytes
        } else {
            bytes
        };
        commits.push(Base64Bytes(bytes));
    }

    fluree.create_ledger(ledger_id).await.expect("create");
    let request = PushCommitsRequest {
        commits,
        blobs,
        missing_blobs: Vec::new(),
        merged_commits: Vec::new(),
    };
    let index_config = IndexConfig {
        reindex_min_bytes: 100_000,
        reindex_max_bytes: 1_000_000_000,
    };
    fluree
        .push_commits(
            ledger_id,
            request,
            &GovernanceOptions::default(),
            &index_config,
        )
        .await
        .expect("push the stored ill-typed literals");
    fluree.ledger(ledger_id).await.expect("ledger")
}
