//! Reads Delta tables under an ADLS Gen2 or OneLake root as a service
//! principal that signs in with a certificate. Ignored by default:
//!
//! ```text
//! AZURE_ROOT=abfss://<container>@<account>.dfs.core.windows.net/Tables \
//! AZURE_TENANT_ID=… AZURE_CLIENT_ID=… AZURE_CERT_FILE=/path/key-and-cert.pem \
//! AZURE_TABLES=orders,sales.customers \
//!   cargo test -p fluree-db-delta --test azure_live -- --ignored --nocapture
//! ```
//!
//! The principal needs Storage Blob Data Reader on the account or container,
//! and no other credential: none is read from the environment here.

use fluree_db_delta::{AzureAuth, DeltaGsConfig, DeltaIoConfig, DeltaTable, VersionSelector};
use fluree_db_iceberg::auth::IdentityContext;
use fluree_db_iceberg::ConfigValue;
use fluree_db_tabular::ColumnBatch;
use futures::StreamExt;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs an Azure storage account and a service principal with a certificate"]
async fn tables_under_a_root_are_read_as_a_certificate_principal() {
    let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("set {name}"));
    let pem_text = std::fs::read_to_string(var("AZURE_CERT_FILE")).expect("AZURE_CERT_FILE");
    let config = DeltaGsConfig {
        root: Some(var("AZURE_ROOT")),
        io: DeltaIoConfig {
            azure: Some(AzureAuth::ClientCertificate {
                tenant_id: var("AZURE_TENANT_ID"),
                client_id: var("AZURE_CLIENT_ID"),
                certificate: ConfigValue::literal(pem_text),
            }),
            ..Default::default()
        },
        ..Default::default()
    };
    config.validate().unwrap();

    // The root lists every table about to be read, as the same principal.
    let listing = fluree_db_delta::list_root(
        config.root.as_deref().unwrap(),
        None,
        &config.io,
        &IdentityContext::default(),
    )
    .await
    .expect("the root lists");
    let listed: Vec<&str> = listing
        .tables
        .iter()
        .map(|t| t.full_name.as_str())
        .collect();
    println!("listed: {listed:?} (schemas {:?})", listing.schemas);

    for name in var("AZURE_TABLES").split(',') {
        assert!(listed.contains(&name), "{name} was not listed");
        let location = config.table_location(name).unwrap();
        let table = DeltaTable::open(name, &location, &config.io, &IdentityContext::default())
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let snapshot = table
            .snapshot(VersionSelector::Latest)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let columns = snapshot.columns();
        let first = columns.first().expect("a column").0.clone();
        let rows: usize = snapshot
            .scan(&[first], &[])
            .unwrap()
            .map(|b| b.expect("batch"))
            .collect::<Vec<ColumnBatch>>()
            .await
            .iter()
            .map(|b| b.num_rows)
            .sum();
        println!(
            "{name}: version {}, {} columns, {rows} rows",
            snapshot.version(),
            columns.len()
        );
        assert!(rows > 0, "{name} read no rows");
    }
}
