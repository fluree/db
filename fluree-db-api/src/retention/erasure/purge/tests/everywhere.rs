//! One erased value for each structure that keeps a copy of a ledger's
//! values, on a ledger where only that structure could keep it. The index is
//! built in full and the removal indexed incrementally, as a running server
//! does. After the purge every stored file is read for the value, inside its
//! zstd frames too.

use std::path::{Path, PathBuf};
use std::time::Duration;

use fluree_db_indexer::IndexerConfig;
use fluree_db_nameservice::GraphSourceType;
use serde_json::{json, Value as JsonValue};

use super::super::sources::SourceCopy;
use super::super::structures::IndexStructure;
use super::super::PurgeReport;
use super::{class_stats_name_secret, erasing, insert, statistics_count_977};
use crate::retention::erasure::ErasureRequest;
use crate::retention::FactSelector;
use crate::{Fluree, ReindexOptions};

fn ex(name: &str) -> String {
    format!("http://example.org/{name}")
}

struct Holder {
    dir: tempfile::TempDir,
    fluree: Fluree,
    id: String,
    config: IndexerConfig,
}

/// How a purge rewrote the holder's index.
#[derive(Debug, PartialEq, Eq)]
enum Rewrote {
    Leafwise,
    Rebuilt,
}

impl Holder {
    /// A ledger of `docs`, one commit each, indexed in full.
    async fn indexed(name: &str, docs: &[JsonValue], config: IndexerConfig) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let fluree = erasing(&dir);
        fluree.create_ledger(name).await.unwrap();
        let id = format!("{name}:main");
        for doc in docs {
            insert(&fluree, &id, doc.clone()).await;
        }
        let holder = Self {
            dir,
            fluree,
            id,
            config,
        };
        holder.rebuild().await;
        holder
    }

    async fn rebuild(&self) {
        self.fluree
            .reindex(
                &self.id,
                ReindexOptions::default().with_indexer_config(self.config.clone()),
            )
            .await
            .unwrap();
    }

    async fn update(&self, sparql: &str) {
        let handle = self.fluree.ledger_cached(&self.id).await.unwrap();
        self.fluree
            .stage(&handle)
            .sparql_update(sparql)
            .execute()
            .await
            .unwrap();
    }

    /// Index the commits since the last build, as the background indexer does.
    async fn index_incrementally(&self) {
        let built = fluree_db_indexer::build_index_for_ledger(
            self.fluree.branched_content_store(&self.id).await.unwrap(),
            self.fluree.nameservice(),
            &self.id,
            self.config.clone(),
        )
        .await
        .unwrap();
        let record = self
            .fluree
            .nameservice()
            .lookup(&self.id)
            .await
            .unwrap()
            .unwrap();
        self.fluree
            .publisher()
            .unwrap()
            .publish_index_allow_equal_fenced(
                &self.id,
                record.write_basis(),
                built.index_t,
                &built.root_id,
            )
            .await
            .unwrap();
    }

    async fn root(&self) -> fluree_db_binary_index::IndexRoot {
        use fluree_db_core::ContentStore as _;
        let record = self
            .fluree
            .nameservice()
            .lookup(&self.id)
            .await
            .unwrap()
            .unwrap();
        let store = self
            .fluree
            .content_store_for_record_or_id(Some(&record), &record.storage_namespace())
            .await
            .unwrap();
        let bytes = store
            .get(record.index_head_id.as_ref().unwrap())
            .await
            .unwrap();
        fluree_db_binary_index::IndexRoot::decode(&bytes).unwrap()
    }

    /// The fixture reaches `structure`.
    async fn assert_has(&self, structure: IndexStructure) {
        let present = IndexStructure::present_in(&self.root().await);
        assert!(present.contains(&structure), "{structure:?}: {present:?}");
    }

    /// What the index replays for `subject`'s `predicate`, as of each `t`.
    async fn replayed(&self, subject: &str, predicate: &str) -> Vec<(i64, String)> {
        use fluree_db_core::{range, IndexType, RangeMatch, RangeOptions, RangeTest};
        let state = self.fluree.ledger(&self.id).await.unwrap();
        let s = state.snapshot.encode_iri(&ex(subject)).unwrap();
        let p = state.snapshot.encode_iri(&ex(predicate)).unwrap();
        let mut replayed = Vec::new();
        for t in 1..=state.t() {
            let flakes = range(
                &state.snapshot,
                0,
                IndexType::Spot,
                RangeTest::Eq,
                RangeMatch::subject_predicate(s.clone(), p.clone()),
                RangeOptions {
                    to_t: Some(t),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            replayed.extend(flakes.into_iter().map(|f| (t, format!("{:?}", f.o))));
        }
        replayed
    }

    /// The files under storage holding any of `needles`.
    fn holding(&self, needles: &[Vec<u8>]) -> Vec<PathBuf> {
        files_holding(self.dir.path(), needles)
    }

    /// Erase what `request` matches, publish it, and purge.
    async fn erase(&self, request: ErasureRequest) -> Rewrote {
        self.publish(request).await;
        self.purge().await
    }

    /// Erase what `request` matches and publish it.
    async fn publish(&self, request: ErasureRequest) {
        self.fluree
            .erase_occurrences(&self.id, request, None)
            .await
            .unwrap();
        self.index_incrementally().await;
        assert_eq!(
            self.fluree
                .run_erasure_pass(&self.id)
                .await
                .unwrap()
                .published,
            1
        );
    }

    async fn pass(&self) -> PurgeReport {
        self.fluree
            .run_purge_pass(&self.id, Duration::ZERO)
            .await
            .unwrap()
    }

    /// Purge passes until none has a job left.
    async fn purge(&self) -> Rewrote {
        let (mut leafwise, mut rebuilt) = (0, 0);
        for _ in 0..5 {
            let report = self.pass().await;
            assert!(report.blocked.is_none(), "{report:?}");
            leafwise += report.leafwise;
            rebuilt += report.rebuilt;
            if report.requests.is_empty() {
                return match (leafwise, rebuilt) {
                    (1, 0) => Rewrote::Leafwise,
                    (0, 1) => Rewrote::Rebuilt,
                    other => panic!("{}: rewrote (leafwise, rebuilt) {other:?}", self.id),
                };
            }
        }
        panic!("{} was not purged", self.id);
    }

    /// A graph source record of `source_type` over this ledger, as one
    /// written by another build.
    async fn source_over(&self, name: &str, source_type: GraphSourceType) {
        self.fluree
            .publisher()
            .unwrap()
            .publish_graph_source(
                name,
                "main",
                source_type,
                "{}",
                std::slice::from_ref(&self.id),
            )
            .await
            .unwrap();
    }

    async fn objects(&self, subject: &str, predicate: &str) -> Vec<JsonValue> {
        let results = self
            .fluree
            .query_connection(&json!({
                "from": self.id,
                "select": "?o",
                "where": {"@id": ex(subject), ex(predicate): "?o"}
            }))
            .await
            .unwrap();
        let ledger = self.fluree.ledger(&self.id).await.unwrap();
        results
            .to_jsonld(&ledger.snapshot)
            .unwrap()
            .as_array()
            .cloned()
            .unwrap_or_default()
    }
}

/// The files under `root` holding any of `needles`, as stored or inside a
/// zstd frame.
fn files_holding(root: &Path, needles: &[Vec<u8>]) -> Vec<PathBuf> {
    let holds = |bytes: &[u8]| {
        needles
            .iter()
            .any(|n| bytes.windows(n.len()).any(|w| w == n.as_slice()))
    };
    let mut found = Vec::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            let bytes = std::fs::read(&path).unwrap();
            if holds(&bytes) || zstd_frames(&bytes).iter().any(|f| holds(f)) {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

/// The content of each zstd frame in `bytes`, wherever it starts: a value
/// in a frame is visible as stored only when compression kept it literal.
fn zstd_frames(bytes: &[u8]) -> Vec<Vec<u8>> {
    use std::io::Read;
    const MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];
    (0..bytes.len().saturating_sub(3))
        .filter(|&at| bytes[at..at + 4] == MAGIC)
        .filter_map(|at| {
            let mut content = Vec::new();
            zstd::stream::read::Decoder::with_buffer(&bytes[at..])
                .ok()?
                .single_frame()
                .take(1 << 26)
                .read_to_end(&mut content)
                .ok()?;
            Some(content)
        })
        .collect()
}

fn text(needle: &str) -> Vec<Vec<u8>> {
    vec![needle.as_bytes().to_vec()]
}

fn all_of(subject: &str, predicate: &str) -> ErasureRequest {
    ErasureRequest {
        matching: vec![FactSelector {
            subject: ex(subject),
            predicate: ex(predicate),
            graph: None,
            object: None,
        }],
        ..Default::default()
    }
}

/// People beside the one erased, in two commits.
fn others() -> Vec<JsonValue> {
    vec![
        json!({"@graph": [
            {"@id": ex("bob"), ex("email"): "b@kept", ex("age"): 30},
            {"@id": ex("carol"), ex("name"): "Carol", ex("score"): 3.5}
        ]}),
        json!({"@id": ex("dave"), ex("email"): "d@kept"}),
    ]
}

fn with_others(alice: JsonValue) -> Vec<JsonValue> {
    let mut docs = vec![alice];
    docs.extend(others());
    docs
}

/// Whether a file under `fragment` is among `files`.
fn under(files: &[PathBuf], fragment: &str) -> bool {
    files.iter().any(|f| f.to_string_lossy().contains(fragment))
}

fn no_files() -> Vec<PathBuf> {
    Vec::new()
}

/// Every structure of an index gives up a value erased from it. A structure
/// added to [`IndexStructure`] needs a case here to compile.
#[tokio::test(flavor = "multi_thread")]
async fn an_erased_value_is_left_in_no_structure_of_the_index() {
    let mut cases = Vec::new();
    let mut run = |name: &'static str, case: tokio::task::JoinHandle<()>| cases.push((name, case));
    for &structure in IndexStructure::ALL {
        match structure {
            IndexStructure::Rows => run("number", tokio::spawn(a_number_in_its_row())),
            IndexStructure::PooledRows => {
                run("pooled string", tokio::spawn(a_string_in_a_pooled_graph()));
            }
            IndexStructure::Strings => {
                run("string", tokio::spawn(a_string()));
                run("language string", tokio::spawn(a_language_tagged_string()));
                run("json", tokio::spawn(a_json_value()));
            }
            IndexStructure::Identifiers => run("reference", tokio::spawn(a_reference())),
            IndexStructure::BigNumbers => run("big number", tokio::spawn(a_big_number())),
            IndexStructure::Vectors => run("vector", tokio::spawn(a_vector())),
            IndexStructure::Geometries => run("geometry", tokio::spawn(a_geometry())),
            IndexStructure::FullText => run("full text", tokio::spawn(a_full_text_value())),
            IndexStructure::TripleTerms => {
                run("triple term", tokio::spawn(a_string_a_triple_term_spells()));
            }
            IndexStructure::ValueStatistics => {
                run("segment", tokio::spawn(a_number_a_segment_counts()));
            }
            IndexStructure::ClassStatistics => {
                run("class", tokio::spawn(a_type_a_class_object_names()));
            }
        }
    }
    let mut failed = Vec::new();
    for (name, case) in cases {
        if case.await.is_err() {
            failed.push(name);
        }
    }
    assert_eq!(failed, Vec::<&str>::new());
}

async fn a_number_in_its_row() {
    let holder = Holder::indexed(
        "everywhere/number",
        &with_others(json!({"@id": ex("alice"), ex("email"): "a@kept", ex("age"): 977})),
        IndexerConfig::default(),
    )
    .await;
    holder.assert_has(IndexStructure::Rows).await;
    assert!(!holder.replayed("alice", "age").await.is_empty());

    assert_eq!(
        holder.erase(all_of("alice", "age")).await,
        Rewrote::Leafwise
    );
    assert_eq!(holder.replayed("alice", "age").await, Vec::new());
    assert_eq!(
        holder.objects("alice", "email").await,
        vec![json!("a@kept")]
    );
    assert_eq!(holder.objects("bob", "age").await, vec![json!(30)]);
}

async fn a_string() {
    let holder = Holder::indexed(
        "everywhere/string",
        &with_others(json!({"@id": ex("alice"), ex("email"): "a@secret", ex("age"): 41})),
        IndexerConfig::default(),
    )
    .await;
    holder.assert_has(IndexStructure::Strings).await;
    let secret = text("a@secret");
    assert!(under(&holder.holding(&secret), "/@shared/dicts/"));

    assert_eq!(
        holder.erase(all_of("alice", "email")).await,
        Rewrote::Leafwise
    );
    assert_eq!(holder.holding(&secret), no_files());
    assert_eq!(holder.objects("alice", "age").await, vec![json!(41)]);
    assert_eq!(holder.objects("bob", "email").await, vec![json!("b@kept")]);
}

async fn a_language_tagged_string() {
    let holder = Holder::indexed(
        "everywhere/lang",
        &with_others(json!({"@id": ex("alice"), ex("age"): 41,
            ex("motto"): {"@value": "streng geheim", "@language": "de"}})),
        IndexerConfig::default(),
    )
    .await;
    let secret = text("streng geheim");
    assert!(under(&holder.holding(&secret), "/@shared/dicts/"));

    assert_eq!(
        holder.erase(all_of("alice", "motto")).await,
        Rewrote::Leafwise
    );
    assert_eq!(holder.holding(&secret), no_files());
    assert_eq!(holder.objects("alice", "age").await, vec![json!(41)]);
}

async fn a_json_value() {
    let holder = Holder::indexed(
        "everywhere/json",
        &with_others(json!({"@id": ex("alice"), ex("age"): 41,
            ex("profile"): {"@value": {"passphrase": "zephyrine"}, "@type": "@json"}})),
        IndexerConfig::default(),
    )
    .await;
    let secret = text("zephyrine");
    assert!(under(&holder.holding(&secret), "/@shared/dicts/"));

    assert_eq!(
        holder.erase(all_of("alice", "profile")).await,
        Rewrote::Leafwise
    );
    assert_eq!(holder.holding(&secret), no_files());
    assert_eq!(holder.objects("alice", "age").await, vec![json!(41)]);
}

/// An erased reference's IRI is an identifier: it stays, in the
/// dictionaries alone.
async fn a_reference() {
    let holder = Holder::indexed(
        "everywhere/reference",
        &with_others(json!({"@id": ex("alice"), ex("age"): 41,
            ex("knows"): {"@id": ex("zephyr-contact")}})),
        IndexerConfig::default(),
    )
    .await;
    holder.assert_has(IndexStructure::Identifiers).await;

    assert_eq!(
        holder.erase(all_of("alice", "knows")).await,
        Rewrote::Leafwise
    );
    assert_eq!(holder.replayed("alice", "knows").await, Vec::new());
    let held = holder.holding(&text("zephyr-contact"));
    assert!(
        !held.is_empty()
            && held
                .iter()
                .all(|f| f.to_string_lossy().contains("/@shared/dicts/")),
        "{held:?}"
    );
    assert_eq!(holder.objects("alice", "age").await, vec![json!(41)]);
}

async fn a_big_number() {
    let big = "123456789012345678901234567890";
    let holder = Holder::indexed(
        "everywhere/big",
        &with_others(json!({"@id": ex("alice"), ex("age"): 41, ex("balance"): {
            "@value": big, "@type": "http://www.w3.org/2001/XMLSchema#integer"}})),
        IndexerConfig::default(),
    )
    .await;
    holder.assert_has(IndexStructure::BigNumbers).await;
    // As the arena keeps it.
    let value: num_bigint::BigInt = big.parse().unwrap();
    let secret = vec![big.as_bytes().to_vec(), value.to_signed_bytes_le()];
    assert!(under(&holder.holding(&secret), "/@shared/dicts/"));

    assert_eq!(
        holder.erase(all_of("alice", "balance")).await,
        Rewrote::Rebuilt
    );
    assert_eq!(holder.holding(&secret), no_files());
    assert_eq!(holder.objects("alice", "age").await, vec![json!(41)]);
}

async fn a_vector() {
    let components = [0.814_725_3_f32, 0.271_828_2, 0.577_215_7];
    let holder = Holder::indexed(
        "everywhere/vector",
        &with_others(json!({"@id": ex("alice"), ex("age"): 41, ex("embedding"): {
            "@value": components, "@type": "@vector"}})),
        IndexerConfig::default(),
    )
    .await;
    holder.assert_has(IndexStructure::Vectors).await;
    // As the arena keeps it, and as a commit does.
    let as_f32: Vec<u8> = components.iter().flat_map(|c| c.to_le_bytes()).collect();
    let as_f64: Vec<u8> = components
        .iter()
        .flat_map(|c| f64::from(*c).to_le_bytes())
        .collect();
    assert!(under(
        &holder.holding(std::slice::from_ref(&as_f32)),
        "/@shared/dicts/"
    ));
    let secret = vec![as_f32, as_f64];

    assert_eq!(
        holder.erase(all_of("alice", "embedding")).await,
        Rewrote::Rebuilt
    );
    assert_eq!(holder.holding(&secret), no_files());
    assert_eq!(holder.objects("alice", "age").await, vec![json!(41)]);
}

async fn a_geometry() {
    let track = "LINESTRING(-71.0601 42.3554, -71.0589 42.3601, -71.0573 42.3622)";
    let holder = Holder::indexed(
        "everywhere/geometry",
        &with_others(json!({"@id": ex("alice"), ex("age"): 41, ex("track"): {
            "@value": track, "@type": "http://www.opengis.net/ont/geosparql#wktLiteral"}})),
        IndexerConfig::default(),
    )
    .await;
    holder.assert_has(IndexStructure::Geometries).await;
    let secret = text("42.3601");
    assert!(under(&holder.holding(&secret), "/index/spatial/"));

    assert_eq!(
        holder.erase(all_of("alice", "track")).await,
        Rewrote::Rebuilt
    );
    assert_eq!(holder.holding(&secret), no_files());
    assert_eq!(holder.objects("alice", "age").await, vec![json!(41)]);
}

/// Another value of the property keeps its arena through the incremental
/// build, with the erased value's terms in it.
async fn a_full_text_value() {
    let mut docs = with_others(json!({"@id": ex("alice"), ex("age"): 41, ex("bio"): {
        "@value": "keeps a zephyrine archive", "@type": "@fulltext"}}));
    docs.push(json!({"@id": ex("bob"), ex("bio"): {
        "@value": "an ordinary note", "@type": "@fulltext"}}));
    let holder = Holder::indexed("everywhere/fulltext", &docs, IndexerConfig::default()).await;
    holder.assert_has(IndexStructure::FullText).await;
    // The value's stem, as the arena keeps its terms.
    let secret = text("zephyrin");
    assert!(under(&holder.holding(&secret), "/index/objects/"));

    assert_eq!(holder.erase(all_of("alice", "bio")).await, Rewrote::Rebuilt);
    assert_eq!(holder.holding(&secret), no_files());
    assert_eq!(holder.objects("alice", "age").await, vec![json!(41)]);
    assert_eq!(
        holder.objects("bob", "bio").await,
        vec![json!({"@value": "an ordinary note", "@type": "https://ns.flur.ee/db#fullText"})]
    );
}

async fn a_string_in_a_pooled_graph() {
    let holder = Holder::indexed("everywhere/pooled", &others(), IndexerConfig::default()).await;
    holder
        .update(
            "PREFIX ex: <http://example.org/>
             INSERT DATA { GRAPH ex:g { ex:alice ex:email \"a@secret\" ; ex:age 41 } }",
        )
        .await;
    holder.rebuild().await;
    holder.assert_has(IndexStructure::PooledRows).await;
    let secret = text("a@secret");
    assert!(under(&holder.holding(&secret), "/@shared/dicts/"));

    let request = ErasureRequest {
        matching: vec![FactSelector {
            subject: ex("alice"),
            predicate: ex("email"),
            graph: Some(ex("g")),
            object: None,
        }],
        ..Default::default()
    };
    assert_eq!(holder.erase(request).await, Rewrote::Rebuilt);
    assert_eq!(holder.holding(&secret), no_files());
    assert_eq!(holder.objects("bob", "email").await, vec![json!("b@kept")]);
}

/// A triple term that spells the erased string keeps the string's entry:
/// erasing leaf by leaf would take the entry for unused.
async fn a_string_a_triple_term_spells() {
    let holder = Holder::indexed(
        "everywhere/term",
        &with_others(json!({"@id": ex("alice"), ex("email"): "a@shared", ex("age"): 41})),
        IndexerConfig::default(),
    )
    .await;
    holder
        .update(
            "PREFIX ex: <http://example.org/>
             INSERT DATA { ex:doc ex:mentions <<( ex:bob ex:email \"a@shared\" )>> }",
        )
        .await;
    holder.rebuild().await;
    holder.assert_has(IndexStructure::TripleTerms).await;
    let mentioned = || async {
        let result = holder
            .fluree
            .query_connection_sparql(&format!(
                "PREFIX ex: <http://example.org/>
                 SELECT ?o FROM <{}> WHERE {{ ex:doc ex:mentions <<( ex:bob ex:email ?o )>> }}",
                holder.id
            ))
            .await
            .unwrap();
        let ledger = holder.fluree.ledger(&holder.id).await.unwrap();
        result.to_jsonld(&ledger.snapshot).unwrap()
    };
    assert_eq!(mentioned().await, json!([["a@shared"]]));

    assert_eq!(
        holder.erase(all_of("alice", "email")).await,
        Rewrote::Rebuilt
    );
    assert_eq!(holder.replayed("alice", "email").await, Vec::new());
    assert_eq!(mentioned().await, json!([["a@shared"]]));
    assert_eq!(holder.objects("alice", "age").await, vec![json!(41)]);
}

/// A base segment of the statistics store keeps an entry's earlier copy,
/// with the erased value in its table and integer sum, after an incremental
/// build has counted the value out of the hot copy.
async fn a_number_a_segment_counts() {
    // 1,201 ages, enough rows for an exact table and summary, 977 alice's
    // alone, and more entries than the hot threshold, so the full build
    // writes segments.
    let mut people: Vec<JsonValue> = (0..1200)
        .map(|i| json!({"@id": ex(&format!("p{i}")), ex("age"): 20 + i % 60, ex("n"): i}))
        .collect();
    people.push(json!({"@id": ex("alice"), ex("age"): 977}));
    let mut filler = serde_json::Map::new();
    filler.insert("@id".into(), json!(ex("filler")));
    for k in 0..30 {
        filler.insert(ex(&format!("f{k}")), json!(k));
    }
    people.push(JsonValue::Object(filler));
    let live_sum: i128 = (0..1200).map(|i| 20 + i128::from(i % 60)).sum();
    let config =
        IndexerConfig::default().with_stats_compaction(fluree_db_indexer::StatsCompactionPolicy {
            hot_threshold_entries: 20,
            hot_ceiling_entries: 40,
            normal_steps: 1,
            segment_target_entries: 4,
            ..fluree_db_indexer::StatsCompactionPolicy::default()
        });
    let holder = Holder::indexed("everywhere/segment", &[json!({"@graph": people})], config).await;
    holder.assert_has(IndexStructure::ValueStatistics).await;
    let counted = || statistics_count_977(&holder.fluree, &holder.id, live_sum);
    assert_eq!(counted().await, (true, true));

    assert_eq!(holder.erase(all_of("alice", "age")).await, Rewrote::Rebuilt);
    assert_eq!(counted().await, (false, false));
    assert_eq!(holder.replayed("alice", "age").await, Vec::new());
    assert_eq!(holder.objects("p7", "age").await, vec![json!(27)]);
}

/// A class object keeps naming a class after an incremental build has
/// counted its one instance out.
async fn a_type_a_class_object_names() {
    let mut docs: Vec<JsonValue> = (0..40)
        .map(|i| json!({"@id": ex(&format!("d{i}")), "@type": ex("Doc"), ex("n"): i}))
        .collect();
    docs.push(json!({"@id": ex("alice"), "@type": ex("Secret"), ex("n"): 99}));
    // Described in its own right, the class's IRI outlives the type.
    docs.push(json!({"@id": ex("Secret"), ex("label"): "a class"}));
    let config =
        IndexerConfig::default().with_stats_compaction(fluree_db_indexer::StatsCompactionPolicy {
            class_detail_inline_bytes: 1,
            class_union_inline_bytes: 1,
            ..fluree_db_indexer::StatsCompactionPolicy::default()
        });
    let holder = Holder::indexed("everywhere/class", &[json!({"@graph": docs})], config).await;
    holder.assert_has(IndexStructure::ClassStatistics).await;
    let named = || class_stats_name_secret(&holder.fluree, &holder.id);
    assert!(named().await);

    let request = ErasureRequest {
        matching: vec![FactSelector {
            subject: ex("alice"),
            predicate: "http://www.w3.org/1999/02/22-rdf-syntax-ns#type".into(),
            graph: None,
            object: None,
        }],
        ..Default::default()
    };
    assert_eq!(holder.erase(request).await, Rewrote::Rebuilt);
    assert!(!named().await);
    assert_eq!(holder.objects("alice", "n").await, vec![json!(99)]);
}

/// Every kind of graph source over a holder gives up a value erased from
/// its ledger, or holds the purge until it is dropped. A kind added to
/// [`SourceCopy`] needs a case here to compile.
#[tokio::test(flavor = "multi_thread")]
async fn an_erased_value_is_left_in_no_graph_source() {
    let mut cases = Vec::new();
    let mut run = |name: &'static str, case: tokio::task::JoinHandle<()>| cases.push((name, case));
    for &copy in SourceCopy::ALL {
        match copy {
            SourceCopy::FullText => run("full text", tokio::spawn(a_full_text_index())),
            SourceCopy::Vectors => run("vectors", tokio::spawn(a_vector_index())),
            SourceCopy::Unreadable => {
                run(
                    "geo",
                    tokio::spawn(an_index_this_build_cannot_rebuild(
                        "geo",
                        GraphSourceType::Geo,
                    )),
                );
                run(
                    "unknown",
                    tokio::spawn(an_index_this_build_cannot_rebuild(
                        "unknown",
                        GraphSourceType::Unknown("f:SomeLaterIndex".into()),
                    )),
                );
            }
            SourceCopy::Nothing => run("mapping", tokio::spawn(a_mapping())),
        }
    }
    let mut failed = Vec::new();
    for (name, case) in cases {
        if case.await.is_err() {
            failed.push(name);
        }
    }
    assert_eq!(failed, Vec::<&str>::new());
}

fn alice_with_a_secret_email() -> Vec<JsonValue> {
    vec![
        json!({"@id": ex("alice"), "@type": ex("Person"), ex("email"): "confidential zephyr"}),
        json!({"@id": ex("bob"), "@type": ex("Person"), ex("email"): "ordinary note"}),
    ]
}

/// A sync after the erasure removes the document and keeps its terms: the
/// purge writes the index afresh.
async fn a_full_text_index() {
    let holder = Holder::indexed(
        "everywhere/searched",
        &alice_with_a_secret_email(),
        IndexerConfig::default(),
    )
    .await;
    holder
        .fluree
        .create_full_text_index(crate::Bm25CreateConfig::new(
            "everywhere-search",
            "everywhere/searched",
            json!({
                "where": [{"@id": "?x", "@type": ex("Person"), ex("email"): "?email"}],
                "select": {"?x": ["@id", ex("email")]}
            }),
        ))
        .await
        .unwrap();
    let secret = text("zephyr");
    holder.publish(all_of("alice", "email")).await;
    holder
        .fluree
        .sync_bm25_index("everywhere-search:main")
        .await
        .unwrap();
    assert!(under(&holder.holding(&secret), "/graph-sources/"));

    assert_eq!(holder.purge().await, Rewrote::Leafwise);
    assert_eq!(holder.holding(&secret), no_files());
    let (index, _) = holder
        .fluree
        .load_bm25_index_with_sync("everywhere-search:main", false)
        .await
        .unwrap();
    assert_eq!(index.num_docs(), 1);
    assert!(index.term_idx("note").is_some());
}

#[cfg(feature = "vector")]
async fn a_vector_index() {
    let components = [0.814_725_3_f32, 0.271_828_2, 0.577_215_7];
    let doc = |name: &str, v: [f32; 3]| {
        json!({"@id": ex(name), "@type": ex("Doc"),
               ex("embedding"): {"@value": v, "@type": "@vector"}})
    };
    let holder = Holder::indexed(
        "everywhere/embedded",
        &[doc("alice", components), doc("bob", [0.0, 1.0, 0.0])],
        IndexerConfig::default(),
    )
    .await;
    let created = holder
        .fluree
        .create_vector_index(crate::VectorCreateConfig::new(
            "everywhere-vectors",
            &holder.id,
            json!({
                "where": [{"@id": "?x", "@type": ex("Doc")}],
                "select": {"?x": ["@id", ex("embedding")]}
            }),
            ex("embedding"),
            3,
        ))
        .await
        .unwrap();
    let as_f32: Vec<u8> = components.iter().flat_map(|c| c.to_le_bytes()).collect();
    let as_f64: Vec<u8> = components
        .iter()
        .flat_map(|c| f64::from(*c).to_le_bytes())
        .collect();
    let secret = vec![as_f32, as_f64];
    assert!(under(&holder.holding(&secret), "/everywhere-vectors/"));

    assert_eq!(
        holder.erase(all_of("alice", "embedding")).await,
        Rewrote::Rebuilt
    );
    assert_eq!(holder.holding(&secret), no_files());
    let index = holder
        .fluree
        .load_vector_index(&created.graph_source_id)
        .await
        .unwrap();
    assert_eq!(index.len(), 1);
}

/// A build without vector search cannot write a vector index afresh.
#[cfg(not(feature = "vector"))]
async fn a_vector_index() {
    an_index_this_build_cannot_rebuild("vectors", GraphSourceType::Vector).await;
}

/// It may hold anything it read, so the purge waits until it is dropped.
async fn an_index_this_build_cannot_rebuild(name: &str, source_type: GraphSourceType) {
    let holder = Holder::indexed(
        &format!("everywhere/over-{name}"),
        &alice_with_a_secret_email(),
        IndexerConfig::default(),
    )
    .await;
    let source = format!("everywhere-{name}");
    holder.source_over(&source, source_type).await;
    holder.publish(all_of("alice", "email")).await;

    let blocked = holder.pass().await.blocked;
    assert!(
        blocked
            .as_deref()
            .is_some_and(|why| why.contains("drop them first")),
        "{blocked:?}"
    );
    assert!(!holder.holding(&text("zephyr")).is_empty());

    holder
        .fluree
        .drop_graph_source(&source, None, crate::DropMode::Soft)
        .await
        .unwrap();
    assert_eq!(holder.purge().await, Rewrote::Leafwise);
    assert_eq!(holder.holding(&text("zephyr")), no_files());
}

/// A mapping over tables outside the ledger keeps nothing of it, whatever
/// its record names.
async fn a_mapping() {
    let holder = Holder::indexed(
        "everywhere/mapped",
        &alice_with_a_secret_email(),
        IndexerConfig::default(),
    )
    .await;
    holder
        .source_over("everywhere-mapping", GraphSourceType::R2rml)
        .await;

    assert_eq!(
        holder.erase(all_of("alice", "email")).await,
        Rewrote::Leafwise
    );
    assert_eq!(holder.holding(&text("zephyr")), no_files());
}
