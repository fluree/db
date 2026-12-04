//! What a lake root holds: the Delta tables in its folders, by the names a
//! source places them under (see [`crate::DeltaGsConfig::table_location`]).
//!
//! A root has no catalog to ask, so its tables are found the way the names
//! reach them: a folder holding `_delta_log` is a table. `<root>/<table>` is
//! named `table`, and `<root>/<schema>/<table>` is named `schema.table`. The
//! walk stops at those two levels: a deeper table is still mapped by its name
//! (`a.b.c` is `<root>/a/b/c`), but is not listed, and the listing does not
//! say it is short for that. It never descends into a table (its partition
//! folders are not tables), and skips folders named `_…` or `.…`, which
//! Spark, Databricks and Fabric keep for their own bookkeeping.

use std::sync::Arc;

use delta_kernel::object_store::{path::Path, ObjectStore};
use futures::{StreamExt, TryStreamExt};
use serde::Serialize;

use fluree_db_iceberg::IdentityContext;

use crate::catalog::ListedTable;
use crate::config::DeltaIoConfig;
use crate::error::{DeltaError, Result};
use crate::store::{self, Credentials};

const DELTA_LOG: &str = "_delta_log";
/// Folders listed at once.
const LISTING_CONCURRENCY: usize = 8;
/// Folders looked into before the walk stops and says so. A schema of a few
/// hundred tables fits; a root that is really a bucket of everything does not
/// hang the request.
const MAX_FOLDERS: usize = 2000;

/// The tables a root holds, as [`list_root`] found them.
#[derive(Debug, Clone, Default, Serialize)]
pub struct RootListing {
    /// Folders directly under the root that hold tables: the `schema` of a
    /// `schema.table` name. Sorted.
    pub schemas: Vec<String>,
    /// Every table found, sorted by name. A table whose folder name no dotted
    /// name can reach is listed with the reason in `unreadable`.
    pub tables: Vec<ListedTable>,
    /// The walk stopped at its folder limit; there may be more tables.
    pub truncated: bool,
}

/// List the Delta tables under `root`, or only under `root/<schema>` when
/// `schema` is given. `io` must be hydrated. Credentials are the ones a table
/// under the root is read with, under `identity`'s host-identity policy.
pub async fn list_root(
    root: &str,
    schema: Option<&str>,
    io: &DeltaIoConfig,
    identity: &IdentityContext,
) -> Result<RootListing> {
    if let Some(schema) = schema {
        if !addressable(schema) {
            return Err(DeltaError::Config(format!(
                "'{schema}' is not a schema name under a root"
            )));
        }
    }
    let (url, store) = store::open(root, io, Credentials::Ambient, identity)?;
    let walk = Walk {
        root: root.to_string(),
        base: Path::from_url_path(url.path())
            .map_err(|e| DeltaError::Config(format!("{root}: {e}")))?,
        store,
    };

    // The root itself as a table is a misplaced root, not a listing.
    let top = walk.folders(&walk.base).await?;
    if top.has_log {
        return Err(DeltaError::Config(format!(
            "'{root}' is itself a Delta table: a root is the folder that holds tables \
             (or schemas of tables); use its parent"
        )));
    }

    let (first_level, prefix): (Vec<String>, Vec<String>) = match schema {
        Some(schema) => {
            let folders = walk.folders(&walk.at(&[schema.to_string()])).await?;
            if folders.has_log {
                return Err(DeltaError::Config(format!(
                    "'{schema}' is a table, not a schema"
                )));
            }
            (folders.children, vec![schema.to_string()])
        }
        None => (top.children, Vec::new()),
    };

    let mut budget = MAX_FOLDERS;
    let mut truncated = false;
    let mut tables = Vec::new();
    let mut deeper = Vec::new();
    let level = take(first_level, &mut budget, &mut truncated);
    for (name, folders) in walk.look_into(&prefix, level).await? {
        let mut path = prefix.clone();
        path.push(name);
        if folders.has_log {
            tables.push(path);
        } else if schema.is_none() {
            // Only a top-level folder can be a schema.
            for child in take(folders.children, &mut budget, &mut truncated) {
                deeper.push((path.clone(), child));
            }
        }
    }
    let looked = futures::stream::iter(deeper)
        .map(|(mut path, child)| {
            let walk = &walk;
            async move {
                path.push(child);
                let folder = walk.at(&path);
                walk.folders(&folder).await.map(|f| (path, f.has_log))
            }
        })
        .buffer_unordered(LISTING_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    tables.extend(
        looked
            .into_iter()
            .filter_map(|(path, has_log)| has_log.then_some(path)),
    );

    tables.sort();
    // Only those `list_root` takes back: a dotted folder's tables are
    // listed, with why no name reaches them, but it is not a schema.
    let mut schemas: Vec<String> = tables
        .iter()
        .filter(|path| path.len() == 2 && addressable(&path[0]))
        .map(|path| path[0].clone())
        .collect();
    schemas.dedup();
    Ok(RootListing {
        schemas,
        tables: tables.into_iter().map(listed).collect(),
        truncated,
    })
}

fn take(mut folders: Vec<String>, budget: &mut usize, truncated: &mut bool) -> Vec<String> {
    if folders.len() > *budget {
        folders.truncate(*budget);
        *truncated = true;
    }
    *budget -= folders.len();
    folders
}

/// A name segment a dotted table name can carry.
fn addressable(segment: &str) -> bool {
    !segment.is_empty() && !segment.contains(['.', '/', '\\'])
}

fn listed(path: Vec<String>) -> ListedTable {
    let unreadable = (!path.iter().all(|s| addressable(s))).then(|| {
        "its folder name has a '.', which a table name under the root cannot carry; \
         map it with an explicit `tables` entry"
            .to_string()
    });
    ListedTable {
        full_name: path.join("."),
        path: Some(path),
        kind: "DELTA".to_string(),
        format: Some("DELTA".to_string()),
        comment: None,
        access_rule: None,
        unreadable,
    }
}

struct Walk {
    root: String,
    base: Path,
    store: Arc<dyn ObjectStore>,
}

/// What one folder holds.
struct Folders {
    has_log: bool,
    /// Sub-folders that may be schemas or tables, sorted. None for a table,
    /// which is never descended into.
    children: Vec<String>,
}

impl Walk {
    fn at(&self, path: &[String]) -> Path {
        path.iter()
            .fold(self.base.clone(), |p, segment| p.join(segment.as_str()))
    }

    /// A table is told by its log's first page, so its data files are never
    /// listed: a folder listing collects every page, objects included, and
    /// an unpartitioned table's top level holds all of them.
    async fn folders(&self, folder: &Path) -> Result<Folders> {
        let failed = |e: delta_kernel::object_store::Error| DeltaError::RootListing {
            root: self.root.clone(),
            message: e.to_string(),
        };
        let mut log = self.store.list(Some(&folder.clone().join(DELTA_LOG)));
        if log.next().await.transpose().map_err(failed)?.is_some() {
            return Ok(Folders {
                has_log: true,
                children: Vec::new(),
            });
        }
        drop(log);
        let listed = self
            .store
            .list_with_delimiter(Some(folder))
            .await
            .map_err(failed)?;
        let mut children: Vec<String> = listed
            .common_prefixes
            .iter()
            .filter_map(|prefix| prefix.filename())
            .filter(|name| !name.starts_with(['_', '.']))
            .map(str::to_string)
            .collect();
        children.sort();
        Ok(Folders {
            has_log: false,
            children,
        })
    }

    /// Each of `names` under `prefix`, listed, in order.
    async fn look_into(
        &self,
        prefix: &[String],
        names: Vec<String>,
    ) -> Result<Vec<(String, Folders)>> {
        futures::stream::iter(names)
            .map(|name| async move {
                let mut path = prefix.to_vec();
                path.push(name.clone());
                self.folders(&self.at(&path)).await.map(|f| (name, f))
            })
            .buffered(LISTING_CONCURRENCY)
            .try_collect()
            .await
    }
}
