//! What a lake root holds: the Delta tables in its folders, by the names a
//! source places them under (see [`crate::DeltaGsConfig::table_location`]).
//!
//! A root has no catalog to ask, so its tables are found the way the names
//! reach them: a folder holding `_delta_log` is a table. `<root>/<table>` is
//! named `table`, and `<root>/<schema>/<table>` is named `schema.table`, a
//! folder whose name holds a `.` being named in double quotes (a Spark or Hive
//! warehouse's `<root>/sales.db/orders` is `"sales.db".orders`; see
//! [`crate::config::table_folders`]). The walk stops at those two levels: a
//! deeper table is still mapped by its name (`a.b.c` is `<root>/a/b/c`), but
//! is not listed, and the listing does not say it is short for that. It never
//! descends into a table (its partition folders are not tables), and skips
//! folders named `_…` or `.…`, which Spark, Databricks and Fabric keep for
//! their own bookkeeping.
//!
//! Only the root, and the schema a listing asks for, must list. A folder
//! beneath them that does not (a lake that grants its reader each table but
//! not the folders around them) is listed with the reason, not let fail the
//! listing: what it holds is unknown, and the tables beside it are not.

use std::sync::Arc;

use delta_kernel::object_store::{path::Path, ObjectStore};
use futures::StreamExt;
use serde::Serialize;

use fluree_db_iceberg::IdentityContext;

use crate::catalog::ListedTable;
use crate::config::{table_folders, table_name_of, DeltaIoConfig};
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
    /// Folders directly under the root that hold tables, each as a name
    /// carries it: the `schema` of a `schema.table` name, and what
    /// [`list_root`] takes to list one. Sorted by folder.
    pub schemas: Vec<String>,
    /// Every table found, sorted by folders. A table whose folder name no
    /// name can reach, and a folder that could not be listed, are listed with
    /// the reason in `unreadable`.
    pub tables: Vec<ListedTable>,
    /// The walk stopped at its folder limit; there may be more tables.
    pub truncated: bool,
}

/// List the Delta tables under `root`, or only under its folder `schema` names
/// when given (as [`RootListing::schemas`] names it). `io` must be hydrated.
/// Credentials are the ones a table under the root is read with, under
/// `identity`'s host-identity policy.
pub async fn list_root(
    root: &str,
    schema: Option<&str>,
    io: &DeltaIoConfig,
    identity: &IdentityContext,
) -> Result<RootListing> {
    let schema = match schema {
        Some(schema) => match table_folders(schema).as_deref() {
            Some([folder]) => Some(folder.clone()),
            _ => {
                return Err(DeltaError::Config(format!(
                    "'{schema}' is not a schema name under a root"
                )))
            }
        },
        None => None,
    };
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

    let (first_level, prefix): (Vec<String>, Vec<String>) = match &schema {
        Some(folder) => {
            let folders = walk.folders(&walk.at(std::slice::from_ref(folder))).await?;
            if folders.has_log {
                return Err(DeltaError::Config(format!(
                    "'{}' is a table, not a schema",
                    table_name_of(std::slice::from_ref(folder))
                )));
            }
            (folders.children, vec![folder.clone()])
        }
        None => (top.children, Vec::new()),
    };

    let mut budget = MAX_FOLDERS;
    let mut truncated = false;
    let mut found: Vec<(Vec<String>, Found)> = Vec::new();
    let mut deeper = Vec::new();
    let level = take(first_level, &mut budget, &mut truncated);
    for (name, folders) in walk.look_into(&prefix, level).await {
        let mut path = prefix.clone();
        path.push(name);
        match folders {
            Ok(folders) if folders.has_log => found.push((path, Found::Table)),
            // Only a top-level folder can be a schema.
            Ok(folders) if schema.is_none() => {
                for child in take(folders.children, &mut budget, &mut truncated) {
                    deeper.push((path.clone(), child));
                }
            }
            Ok(_) => {}
            Err(e) => found.push((path, Found::unlisted(e))),
        }
    }
    let looked: Vec<(Vec<String>, Result<Folders>)> = futures::stream::iter(deeper)
        .map(|(mut path, child)| {
            let walk = &walk;
            async move {
                path.push(child);
                let folder = walk.at(&path);
                (path, walk.folders(&folder).await)
            }
        })
        .buffer_unordered(LISTING_CONCURRENCY)
        .collect()
        .await;
    found.extend(
        looked
            .into_iter()
            .filter_map(|(path, folders)| match folders {
                Ok(folders) => folders.has_log.then_some((path, Found::Table)),
                Err(e) => Some((path, Found::unlisted(e))),
            }),
    );

    found.sort_by(|a, b| a.0.cmp(&b.0));
    // Only those `list_root` takes back.
    let mut schemas: Vec<String> = found
        .iter()
        .filter(|(path, found)| matches!(found, Found::Table) && path.len() == 2)
        .map(|(path, _)| &path[..1])
        .filter(|folder| reachable(folder))
        .map(table_name_of)
        .collect();
    schemas.dedup();
    Ok(RootListing {
        schemas,
        tables: found.into_iter().map(listed).collect(),
        truncated,
    })
}

/// What the walk found at a folder it lists.
enum Found {
    Table,
    /// The folder did not list, for this reason: it may be a table, a schema
    /// of tables, or neither.
    Unlisted(String),
}

impl Found {
    /// The store's own message: the root it was listed under is the caller's.
    fn unlisted(e: DeltaError) -> Self {
        Self::Unlisted(match e {
            DeltaError::RootListing { message, .. } => message,
            other => other.to_string(),
        })
    }
}

fn take(mut folders: Vec<String>, budget: &mut usize, truncated: &mut bool) -> Vec<String> {
    if folders.len() > *budget {
        folders.truncate(*budget);
        *truncated = true;
    }
    *budget -= folders.len();
    folders
}

/// Whether a table name reaches `folders` beneath the root.
fn reachable(folders: &[String]) -> bool {
    table_folders(&table_name_of(folders)).as_deref() == Some(folders)
}

fn listed((path, found): (Vec<String>, Found)) -> ListedTable {
    let (kind, format, unreadable) = match found {
        Found::Table => (
            "DELTA",
            Some("DELTA".to_string()),
            (!reachable(&path)).then(|| {
                "its folder name is one no table name under the root can carry; \
                 map it with an explicit `tables` entry"
                    .to_string()
            }),
        ),
        Found::Unlisted(reason) => (
            "UNKNOWN",
            None,
            Some(format!("its folder could not be listed: {reason}")),
        ),
    };
    ListedTable {
        full_name: table_name_of(&path),
        path: Some(path),
        kind: kind.to_string(),
        format,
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

    /// Each of `names` under `prefix`, listed (or why it did not), in order.
    async fn look_into(
        &self,
        prefix: &[String],
        names: Vec<String>,
    ) -> Vec<(String, Result<Folders>)> {
        futures::stream::iter(names)
            .map(|name| async move {
                let mut path = prefix.to_vec();
                path.push(name.clone());
                let folders = self.folders(&self.at(&path)).await;
                (name, folders)
            })
            .buffered(LISTING_CONCURRENCY)
            .collect()
            .await
    }
}
