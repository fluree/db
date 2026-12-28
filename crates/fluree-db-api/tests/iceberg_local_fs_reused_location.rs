//! A path-based table deleted and written again at its location (fluree/db#2638):
//! a module of `it_iceberg_local_fs`.
//!
//! A table in the Hadoop layout names its metadata `v1.metadata.json`,
//! `v2.metadata.json`, …, and a table created again at the same location starts
//! again at `v1.metadata.json`. The catalog and Parquet caches outlive a process
//! (they live under the instance's cache directory), so a cache keyed by that
//! name would serve the new table the old one's schema, file list and rows.
//!
//! The tables are committed pyiceberg fixtures staged in that layout: the current
//! metadata file renamed `metadata/v1.metadata.json` beside a `version-hint.text`
//! of `1`, as a table first created there has.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use fluree_db_api::materialize::{verify_twin, CheckOutcome, VerifyMode};
use fluree_db_api::{Fluree, LedgerManagerConfig};
use serde_json::json;

use super::{
    allow_fixture_roots, copy_dir_all, fixtures_dir, span_capture, FlureeBuilder,
    FlureeR2rmlProvider, R2rmlCreateConfig,
};

/// Maps `name` only: what the table first written here has.
const NAMES: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix ex: <http://example.org/> .
    @prefix f: <https://ns.flur.ee/db#> .
    <http://example.org/mapping#People> a rr:TriplesMap ;
      rr:logicalTable [ rr:tableName "db.people" ; f:key ( "id" ) ] ;
      rr:subjectMap [ rr:template "http://example.org/person/{id}" ] ;
      rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
"#;

/// Maps `name` and `city`: only the table written here again has `city`.
const NAMES_AND_CITIES: &str = r#"
    @prefix rr: <http://www.w3.org/ns/r2rml#> .
    @prefix ex: <http://example.org/> .
    @prefix f: <https://ns.flur.ee/db#> .
    <http://example.org/mapping#People> a rr:TriplesMap ;
      rr:logicalTable [ rr:tableName "db.people" ; f:key ( "id" ) ] ;
      rr:subjectMap [ rr:template "http://example.org/person/{id}" ] ;
      rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] ;
      rr:predicateObjectMap [ rr:predicate ex:city ; rr:objectMap [ rr:column "city" ] ] .
"#;

/// `silver.people`: `(id, name, score, active)`.
const FIRST_NAMES: [&str; 5] = ["alice", "bob", "carol", "dave", "erin"];
/// `silver.versions`: `(id, name, city)`; zed has no `id`, so no subject, and
/// ivan no city.
const SECOND_NAMES: [&str; 5] = ["alice", "erin", "gina", "hank", "ivan"];
const SECOND_CITIES: [&str; 4] = ["c1", "c2", "c3", "c5"];

/// Write `fixture` at `dir` in the Hadoop layout's naming, replacing whatever
/// table was there.
fn write_path_based_table(fixture: &Path, dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
    copy_dir_all(fixture, dir);
    let metadata = dir.join("metadata");
    let mut versions: Vec<PathBuf> = std::fs::read_dir(&metadata)
        .expect("metadata dir")
        .map(|e| e.expect("entry").path())
        .filter(|p| p.to_string_lossy().ends_with(".metadata.json"))
        .collect();
    versions.sort();
    let current = versions.pop().expect("a metadata file");
    std::fs::rename(&current, metadata.join("v1.metadata.json")).expect("rename to v1");
    for older in versions {
        std::fs::remove_file(older).expect("remove older metadata");
    }
    std::fs::write(metadata.join("version-hint.text"), "1").expect("version hint");
}

/// A file-backed instance at `data` whose caches live in `cache`: one process
/// of the CLI, whose caches sit under a `$TMPDIR` every process shares.
fn instance(data: &Path, cache: &Path) -> &'static Fluree {
    Box::leak(Box::new(
        FlureeBuilder::file(data.to_string_lossy().to_string())
            .with_ledger_cache_config(LedgerManagerConfig {
                cache_dir: cache.to_path_buf(),
                ..Default::default()
            })
            .build()
            .expect("file-backed fluree"),
    ))
}

async fn map(fluree: &Fluree, name: &str, warehouse: &Path, mapping: &str) {
    let location = format!("file://{}", warehouse.display());
    let config = R2rmlCreateConfig::new_direct(name, &location, mapping)
        .with_mapping_media_type("text/turtle");
    fluree
        .create_r2rml_graph_source(config)
        .await
        .unwrap_or_else(|e| panic!("map {name}: {e}"));
}

/// The sorted values of `ex:<predicate>` in `from`.
async fn values(fluree: &Fluree, from: &str, predicate: &str) -> Vec<String> {
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "from": from,
        "select": ["?v"],
        "where": {"@id": "?s", format!("ex:{predicate}"): "?v"},
    });
    let rows = fluree
        .query_from()
        .jsonld(&query)
        .execute_formatted()
        .await
        .unwrap_or_else(|e| panic!("query {from}: {e}"));
    fn text(v: &serde_json::Value) -> String {
        match v {
            serde_json::Value::String(s) => s.clone(),
            serde_json::Value::Array(row) if row.len() == 1 => text(&row[0]),
            serde_json::Value::Object(o) => o
                .get("@value")
                .or_else(|| o.get("value"))
                .map(text)
                .unwrap_or_else(|| panic!("not a value: {v}")),
            other => other.to_string(),
        }
    }
    let mut values: Vec<String> = rows.as_array().expect("rows").iter().map(text).collect();
    values.sort();
    values
}

/// Build `twin` from `source` and run the full parity gate against it, as
/// `fluree materialize --verify full` does.
async fn materialize_and_verify(fluree: &'static Fluree, source: &str, twin: &str, scratch: &Path) {
    let provider = Arc::new(FlureeR2rmlProvider::new(fluree));
    fluree
        .create(twin)
        .import_r2rml(Arc::clone(&provider), source)
        .threads(2)
        .memory_budget_mb(256)
        .execute()
        .await
        .unwrap_or_else(|e| panic!("materialize {twin}: {e}"));
    let ledger = fluree.ledger(twin).await.expect("load twin");
    let report = verify_twin(
        fluree,
        &ledger,
        &*provider,
        source,
        VerifyMode::Full,
        Some(scratch),
    )
    .await
    .expect("full verify");
    assert!(report.passed, "{twin}: {:?}", report.failures());
    let full = report
        .checks
        .iter()
        .find(|c| c.name == "full-triple-diff")
        .expect("full-diff check present");
    assert_eq!(full.outcome, CheckOutcome::Match, "{twin}");
}

/// fluree/db#2638. Two processes share a cache directory; between them the
/// table is deleted and written again at its location with another schema and
/// other rows, and its metadata is again `v1.metadata.json`. The second
/// process reads the table as it is now, through queries and through
/// `materialize --verify full`; so does the first, once its short-lived
/// location cache has expired.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_written_again_at_its_location_is_read_as_it_is_now() {
    allow_fixture_roots();
    let staging =
        tempfile::TempDir::new_in(fixtures_dir()).expect("staging dir under the fixtures root");
    let warehouse = staging.path().join("wh");
    let table = warehouse.join("db/people");
    let cache = staging.path().join("cache");

    write_path_based_table(&fixtures_dir().join("silver/people"), &table);
    let first = instance(&staging.path().join("project-a"), &cache);
    map(first, "reuse-a", &warehouse, NAMES).await;
    assert_eq!(values(first, "reuse-a:main", "name").await, FIRST_NAMES);
    materialize_and_verify(
        first,
        "reuse-a:main",
        "reuse-a-twin:main",
        &staging.path().join("verify-a"),
    )
    .await;
    assert_eq!(
        values(first, "reuse-a-twin:main", "name").await,
        FIRST_NAMES
    );

    // Deleted and written again: `(id, name, city)`, other rows.
    write_path_based_table(&fixtures_dir().join("silver/versions"), &table);

    let second = instance(&staging.path().join("project-b"), &cache);
    map(second, "reuse-b", &warehouse, NAMES_AND_CITIES).await;
    assert_eq!(
        values(second, "reuse-b:main", "name").await,
        SECOND_NAMES,
        "the rows of the table deleted from this location were served"
    );
    assert_eq!(
        values(second, "reuse-b:main", "city").await,
        SECOND_CITIES,
        "the new table was read through the old one's schema"
    );
    materialize_and_verify(
        second,
        "reuse-b:main",
        "reuse-b-twin:main",
        &staging.path().join("verify-b"),
    )
    .await;
    assert_eq!(
        values(second, "reuse-b-twin:main", "name").await,
        SECOND_NAMES
    );
    assert_eq!(
        values(second, "reuse-b-twin:main", "city").await,
        SECOND_CITIES
    );

    // The first process, past its location cache's two-second bound: every
    // in-memory layer is keyed by what the location holds, too.
    tokio::time::sleep(std::time::Duration::from_millis(2_100)).await;
    assert_eq!(values(first, "reuse-a:main", "name").await, SECOND_NAMES);
}

/// Map `name` over the single table at `table` (named `silver.people` in the
/// mapping) and read its names.
async fn map_and_read(fluree: &Fluree, name: &str, table: &Path) {
    let location = format!("file://{}", table.display());
    let mapping = NAMES.replace("db.people", "silver.people");
    fluree
        .create_r2rml_graph_source(
            R2rmlCreateConfig::new_direct(name, &location, &mapping)
                .with_mapping_media_type("text/turtle"),
        )
        .await
        .unwrap_or_else(|e| panic!("map {name}: {e}"));
    assert_eq!(
        values(fluree, &format!("{name}:main"), "name").await,
        FIRST_NAMES
    );
}

/// The other side of the trade: a catalog's metadata name is unique, so a new
/// process resolving a table another one has read (to map it, then to query
/// it) is served its metadata from the shared cache directory and reads no
/// metadata file. A name that is not unique is read on every resolution.
#[tokio::test(flavor = "current_thread")]
async fn only_a_reused_metadata_name_is_read_again_by_a_warm_process() {
    allow_fixture_roots();
    let disk_cache_on = !matches!(
        std::env::var("FLUREE_ICEBERG_CATALOG_DISK_CACHE")
            .map(|v| v.trim().to_ascii_lowercase())
            .as_deref(),
        Ok("0" | "false" | "off" | "no")
    );
    let staging =
        tempfile::TempDir::new_in(fixtures_dir()).expect("staging dir under the fixtures root");
    let cache = staging.path().join("cache");
    // The committed fixture, named as pyiceberg wrote it: `<version>-<uuid>`.
    let unique = fixtures_dir().join("silver/people");
    // The same table in the Hadoop layout's naming.
    let reused = staging.path().join("wh/db/people");
    write_path_based_table(&unique, &reused);
    let reads_of_metadata =
        |store: &span_capture::SpanStore| store.find_spans("r2rml.read_metadata").len();

    // A first process warms the shared cache directory.
    let first = instance(&staging.path().join("project-a"), &cache);
    map_and_read(first, "unique", &unique).await;
    map_and_read(first, "reused", &reused).await;

    // A second process, its memory cold.
    let second = instance(&staging.path().join("project-b"), &cache);
    let (store, _guard) = span_capture::init_test_tracing();
    map_and_read(second, "unique", &unique).await;
    if disk_cache_on {
        assert_eq!(
            reads_of_metadata(&store),
            0,
            "a warm process read a uniquely named metadata file"
        );
    }
    map_and_read(second, "reused", &reused).await;
    assert!(
        reads_of_metadata(&store) >= 1,
        "a reused metadata name was trusted without being read"
    );
}

/// Mapping refuses a column the table does not have, naming it, and
/// registers nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mapping_refuses_a_column_the_table_does_not_have() {
    allow_fixture_roots();
    let staging =
        tempfile::TempDir::new_in(fixtures_dir()).expect("staging dir under the fixtures root");
    let warehouse = staging.path().join("wh");
    write_path_based_table(
        &fixtures_dir().join("silver/people"),
        &warehouse.join("db/people"),
    );
    let fluree = instance(
        &staging.path().join("project"),
        &staging.path().join("cache"),
    );
    let location = format!("file://{}", warehouse.display());
    let err = fluree
        .create_r2rml_graph_source(
            R2rmlCreateConfig::new_direct("no-city", &location, NAMES_AND_CITIES)
                .with_mapping_media_type("text/turtle"),
        )
        .await
        .expect_err("a mapped column the table lacks is refused");
    let message = err.to_string();
    assert!(
        message.contains("'city'") && message.contains("db.people"),
        "{message}"
    );
    assert!(
        message.contains("id, name, score, active"),
        "names the table's columns: {message}"
    );
    let query = json!({
        "@context": {"ex": "http://example.org/"},
        "from": "no-city:main",
        "select": ["?v"],
        "where": {"@id": "?s", "ex:name": "?v"},
    });
    assert!(
        fluree
            .query_from()
            .jsonld(&query)
            .execute_formatted()
            .await
            .is_err(),
        "nothing was registered"
    );
}

/// A table that loses a column a registered mapping reads: a query reads it
/// as absent (the rows still answer, without its triples), while both
/// materializers refuse before reading or committing anything, naming the
/// column, so no twin silently lacks the predicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_the_table_lost_is_read_as_absent_and_refused_by_materialize() {
    allow_fixture_roots();
    let staging =
        tempfile::TempDir::new_in(fixtures_dir()).expect("staging dir under the fixtures root");
    let warehouse = staging.path().join("wh");
    let table = warehouse.join("db/people");
    write_path_based_table(&fixtures_dir().join("silver/versions"), &table);
    let fluree = instance(
        &staging.path().join("project"),
        &staging.path().join("cache"),
    );
    map(fluree, "lost", &warehouse, NAMES_AND_CITIES).await;
    assert_eq!(values(fluree, "lost:main", "city").await, SECOND_CITIES);

    // Written again without `city`; past the location cache's two seconds.
    write_path_based_table(&fixtures_dir().join("silver/people"), &table);
    tokio::time::sleep(std::time::Duration::from_millis(2_100)).await;

    assert_eq!(values(fluree, "lost:main", "name").await, FIRST_NAMES);
    assert!(values(fluree, "lost:main", "city").await.is_empty());

    let provider = Arc::new(FlureeR2rmlProvider::new(fluree));
    let twin = fluree
        .create("lost-twin:main")
        .import_r2rml(Arc::clone(&provider), "lost:main")
        .threads(2)
        .memory_budget_mb(256)
        .execute()
        .await
        .map(|_| ())
        .expect_err("the twin builder refuses a mapped column the table lost");
    let message = twin.to_string();
    assert!(
        message.contains("materialize refused") && message.contains("'city'"),
        "{message}"
    );

    let tracked = fluree
        .materialize_r2rml_graph_source("lost:main", "lost-tracked:main", false)
        .await
        .map(|_| ())
        .expect_err("the tracking materializer refuses it too");
    let message = tracked.to_string();
    assert!(
        message.contains("materialize refused") && message.contains("'city'"),
        "{message}"
    );
}

/// A mapping registered by address names a place whose content can be
/// replaced: rewritten there, it takes effect at the next query instead of
/// the mapping compiled from its old content being served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mapping_rewritten_at_its_address_is_compiled_again() {
    allow_fixture_roots();
    let staging =
        tempfile::TempDir::new_in(fixtures_dir()).expect("staging dir under the fixtures root");
    let project = staging.path().join("project");
    let fluree = instance(&project, &staging.path().join("cache"));
    let mapping_file = project.join("mappings/people.ttl");
    std::fs::create_dir_all(mapping_file.parent().unwrap()).unwrap();
    let names = NAMES.replace("db.people", "silver.people");
    std::fs::write(&mapping_file, &names).unwrap();

    let location = format!("file://{}", fixtures_dir().join("silver/people").display());
    let mut config = R2rmlCreateConfig::new_direct("by-address", &location, &names)
        .with_mapping_media_type("text/turtle");
    config.mapping =
        fluree_db_api::R2rmlMappingInput::Address("fluree:file://mappings/people.ttl".into());
    fluree
        .create_r2rml_graph_source(config)
        .await
        .expect("map by address");
    assert_eq!(values(fluree, "by-address:main", "name").await, FIRST_NAMES);

    std::fs::write(&mapping_file, names.replace("ex:name", "ex:label")).unwrap();
    assert_eq!(
        values(fluree, "by-address:main", "label").await,
        FIRST_NAMES,
        "the mapping compiled from the address's old content was served"
    );
    assert!(values(fluree, "by-address:main", "name").await.is_empty());
}

/// A query of a mapped column the table lost logs a warning naming it.
#[tokio::test(flavor = "current_thread")]
async fn a_query_of_a_column_the_table_lost_warns_of_it() {
    allow_fixture_roots();
    let staging =
        tempfile::TempDir::new_in(fixtures_dir()).expect("staging dir under the fixtures root");
    let warehouse = staging.path().join("wh");
    let table = warehouse.join("db/people");
    write_path_based_table(&fixtures_dir().join("silver/versions"), &table);
    let fluree = instance(
        &staging.path().join("project"),
        &staging.path().join("cache"),
    );
    map(fluree, "warned", &warehouse, NAMES_AND_CITIES).await;
    write_path_based_table(&fixtures_dir().join("silver/people"), &table);
    tokio::time::sleep(std::time::Duration::from_millis(2_100)).await;

    let (store, _guard) = span_capture::init_test_tracing();
    assert!(values(fluree, "warned:main", "city").await.is_empty());
    let warned = store
        .find_events("The mapping reads a column this table does not have; it maps to no triples");
    assert_eq!(warned.len(), 1, "{:?}", store.all_events());
    assert_eq!(
        warned[0].fields.get("column").map(String::as_str),
        Some("city")
    );
}

/// Add a nullable string `column` to the table at `table` as `ALTER TABLE …
/// ADD COLUMN` does: a new current schema and no new snapshot.
fn add_column_without_snapshot(table: &Path, column: &str) {
    let path = table.join("metadata/v1.metadata.json");
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).expect("read metadata")).expect("parse");
    let field_id = metadata["last-column-id"].as_i64().expect("last-column-id") + 1;
    let schemas = metadata["schemas"].as_array_mut().expect("schemas");
    let schema_id = schemas.len() as i64;
    let mut schema = schemas.last().expect("a schema").clone();
    schema["schema-id"] = json!(schema_id);
    schema["fields"]
        .as_array_mut()
        .expect("fields")
        .push(json!({"id": field_id, "name": column, "type": "string", "required": false}));
    schemas.push(schema);
    metadata["current-schema-id"] = json!(schema_id);
    metadata["last-column-id"] = json!(field_id);
    std::fs::write(&path, serde_json::to_vec(&metadata).unwrap()).expect("write metadata");
}

/// The table at `<staging>/wh/db/people`: `silver.people` with a `city`
/// column added by a schema-only change.
fn people_with_city_added(staging: &Path) -> PathBuf {
    let warehouse = staging.join("wh");
    let table = warehouse.join("db/people");
    write_path_based_table(&fixtures_dir().join("silver/people"), &table);
    add_column_without_snapshot(&table, "city");
    warehouse
}

/// A column added by a schema-only change (no snapshot written since) is the
/// table's: mapping and materializing it are allowed, and a query reads it as
/// null.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_added_without_a_snapshot_is_the_tables() {
    allow_fixture_roots();
    let staging =
        tempfile::TempDir::new_in(fixtures_dir()).expect("staging dir under the fixtures root");
    let warehouse = people_with_city_added(staging.path());
    let fluree = instance(
        &staging.path().join("project"),
        &staging.path().join("cache"),
    );
    map(fluree, "added", &warehouse, NAMES_AND_CITIES).await;
    assert_eq!(values(fluree, "added:main", "name").await, FIRST_NAMES);
    assert!(values(fluree, "added:main", "city").await.is_empty());
    materialize_and_verify(
        fluree,
        "added:main",
        "added-twin:main",
        &staging.path().join("verify"),
    )
    .await;
}

/// A query of a column added without a snapshot does not warn that the
/// table lacks it.
#[tokio::test(flavor = "current_thread")]
async fn a_query_of_a_column_added_without_a_snapshot_does_not_warn() {
    allow_fixture_roots();
    let staging =
        tempfile::TempDir::new_in(fixtures_dir()).expect("staging dir under the fixtures root");
    let warehouse = people_with_city_added(staging.path());
    let fluree = instance(
        &staging.path().join("project"),
        &staging.path().join("cache"),
    );
    map(fluree, "added-quiet", &warehouse, NAMES_AND_CITIES).await;

    let (store, _guard) = span_capture::init_test_tracing();
    assert!(values(fluree, "added-quiet:main", "city").await.is_empty());
    let warned = store
        .find_events("The mapping reads a column this table does not have; it maps to no triples");
    assert!(warned.is_empty(), "{warned:?}");
}
