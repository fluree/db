//! Listing a lake root finds the tables its names reach, and nothing else.

use std::path::Path;

use fluree_db_delta::{list_root, DeltaIoConfig, RootListing};
use fluree_db_iceberg::auth::IdentityContext;

/// Every test must install the same allowlist: the guard reads it once.
fn allow_roots() {
    std::env::set_var(
        "FLUREE_ICEBERG_LOCAL_ROOTS",
        std::env::temp_dir().display().to_string(),
    );
}

/// A folder holding `_delta_log` is a table; a file is put in each folder,
/// as an object store has no empty folders.
fn lake() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for folder in [
        "orders/_delta_log",
        // A table's partitions are not tables.
        "orders/region=us",
        "sales/customers/_delta_log",
        "sales/items/_delta_log",
        "sales/items/day=1",
        // Bookkeeping folders, at either level.
        "_checkpoints/stream/_delta_log",
        "sales/_tmp/_delta_log",
        ".trash/old/_delta_log",
        // No dotted name reaches it, so it is listed and said.
        "raw.events/_delta_log",
        // Nor a table in a dotted folder, which is no schema either.
        "sales.eu/orders/_delta_log",
        // Mapped by its name, `deep.a.b`, but deeper than the listing walks.
        "deep/a/b/_delta_log",
        "empty/nothing",
    ] {
        let path = dir.path().join(folder);
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("00000000000000000000.json"), "{}").unwrap();
    }
    std::fs::write(dir.path().join("sales/notes.txt"), "not a folder").unwrap();
    dir
}

async fn list(root: &Path, schema: Option<&str>) -> RootListing {
    allow_roots();
    list_root(
        root.to_str().unwrap(),
        schema,
        &DeltaIoConfig::default(),
        &IdentityContext::default(),
    )
    .await
    .unwrap()
}

fn names(listing: &RootListing) -> Vec<&str> {
    listing
        .tables
        .iter()
        .map(|t| t.full_name.as_str())
        .collect()
}

#[tokio::test]
async fn a_root_lists_the_tables_its_names_reach() {
    let lake = lake();
    let listing = list(lake.path(), None).await;
    assert_eq!(
        names(&listing),
        [
            "orders",
            "raw.events",
            "sales.customers",
            "sales.items",
            "sales.eu.orders"
        ]
    );
    assert_eq!(listing.schemas, ["sales"]);
    assert!(!listing.truncated);
    let folders = |name: &str| {
        listing
            .tables
            .iter()
            .find(|t| t.full_name == name)
            .and_then(|t| t.path.clone())
            .unwrap()
    };
    assert_eq!(folders("sales.eu.orders"), ["sales.eu", "orders"]);
    assert_eq!(folders("sales.items"), ["sales", "items"]);

    let unreachable: Vec<_> = listing
        .tables
        .iter()
        .filter(|t| t.unreadable.is_some())
        .map(|t| t.full_name.as_str())
        .collect();
    assert_eq!(unreachable, ["raw.events", "sales.eu.orders"]);
    assert!(listing
        .tables
        .iter()
        .all(|t| t.format.as_deref() == Some("DELTA")));
}

/// A root that is really a bucket of everything stops at the folder limit
/// and says the listing may be short.
#[tokio::test]
async fn a_root_past_the_folder_limit_says_it_stopped() {
    let dir = tempfile::tempdir().unwrap();
    for n in 0..2001 {
        let folder = dir.path().join(format!("f{n:04}"));
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("x"), "").unwrap();
    }
    let listing = list(dir.path(), None).await;
    assert!(listing.tables.is_empty());
    assert!(listing.truncated);
}

#[tokio::test]
async fn a_schema_lists_only_its_own_tables() {
    let lake = lake();
    let listing = list(lake.path(), Some("sales")).await;
    assert_eq!(names(&listing), ["sales.customers", "sales.items"]);
    assert_eq!(listing.schemas, ["sales"]);

    assert!(list(lake.path(), Some("empty")).await.tables.is_empty());
}

#[tokio::test]
async fn a_root_or_schema_that_is_a_table_is_refused() {
    let lake = lake();
    allow_roots();
    let io = DeltaIoConfig::default();
    let identity = IdentityContext::default();

    let table = lake.path().join("orders");
    let said = list_root(table.to_str().unwrap(), None, &io, &identity)
        .await
        .unwrap_err()
        .to_string();
    assert!(said.contains("is itself a Delta table"), "{said}");

    let root = lake.path().to_str().unwrap();
    let said = list_root(root, Some("orders"), &io, &identity)
        .await
        .unwrap_err()
        .to_string();
    assert!(said.contains("is a table, not a schema"), "{said}");

    for escape in ["..", "a/b", "a.b", ""] {
        assert!(
            list_root(root, Some(escape), &io, &identity).await.is_err(),
            "{escape:?}"
        );
    }
}

#[tokio::test]
async fn a_root_outside_the_local_allowlist_is_not_listed() {
    allow_roots();
    let error = list_root(
        "/etc",
        None,
        &DeltaIoConfig::default(),
        &IdentityContext::default(),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(error.contains("FLUREE_ICEBERG_LOCAL_ROOTS"), "{error}");
}
