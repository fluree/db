//! Delta Lake tables as Fluree graph sources.
//!
//! [Delta Kernel](https://docs.delta.io/kernel/rust/) owns the table protocol:
//! log replay and checkpoints, reader-feature checks, column mapping, partition
//! values, and deletion vectors. This crate selects a table version, asks
//! Kernel for that version's logical rows, and hands them to the R2RML layer as
//! [`fluree_db_tabular::ColumnBatch`]es. Tables are never written.

mod azure_cert;
pub mod bridge;
pub mod catalog;
mod chunk_cache;
pub mod config;
mod datafile;
pub mod error;
pub mod filter;
mod lake_root;
mod listing;
mod prune;
mod store;
pub mod table;
#[cfg(test)]
mod test_store;
mod top;
mod unity;

pub use azure_cert::check_client_certificate_pem;
pub use catalog::{
    browse_unity, describe_unity_table, describe_unity_tables, BrowseDepth, DeclaredForeignKey,
    DescribedColumn, ListedTable, TableDescription, UnityListing,
};
pub use chunk_cache::DataBytesRead;
pub use config::{
    table_folders, table_name_of, AzureAuth, DeltaGsConfig, DeltaIoConfig, Placement, UnityConfig,
};
pub use datafile::rows_decoded;
pub use error::{DeltaError, Result};
pub use filter::{ColumnFilter, FilterOp, FilterValue};
pub use lake_root::{list_root, RootListing};
pub use table::{
    DeltaBatchStream, DeltaChanges, DeltaSnapshot, DeltaTable, LoggedRows, VersionSelector,
    CHANGE_TYPE_COLUMN, COMMIT_VERSION_COLUMN,
};
pub use top::TopK;
