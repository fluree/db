//! A scan for the best `k` rows by one column. What it returns is checked
//! against the table's rows, and what it read against the process-wide count
//! of decoded rows — which is why this is its own test binary, with one test.

use std::path::{Path, PathBuf};

use fluree_db_delta::{
    rows_decoded, DeltaIoConfig, DeltaSnapshot, DeltaTable, TopK, VersionSelector,
};
use fluree_db_iceberg::auth::IdentityContext;
use futures::StreamExt;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

fn open(table: &str) -> DeltaTable {
    DeltaTable::open(
        table,
        fixtures().join(table).to_str().unwrap(),
        &DeltaIoConfig::default(),
        &IdentityContext::default(),
    )
    .unwrap()
}

fn top(column: &str, k: usize, ascending: bool, required: &[&str]) -> TopK {
    TopK {
        column: column.to_string(),
        k,
        ascending,
        required: required.iter().map(ToString::to_string).collect(),
    }
}

/// The `id`s a scan for `top` returns, sorted, and how many rows it decoded.
async fn best(snapshot: &DeltaSnapshot, top: &TopK) -> (Vec<i64>, u64) {
    let before = rows_decoded();
    let mut projection = vec!["id".to_string()];
    if top.column != "id" {
        projection.push(top.column.clone());
    }
    let batches: Vec<_> = snapshot
        .scan_top_k(&projection, top)
        .unwrap()
        .map(|batch| batch.unwrap())
        .collect()
        .await;
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch.column_by_name("id").expect("id");
            (0..batch.num_rows).map(move |row| column.get_i64(row).expect("id"))
        })
        .collect();
    ids.sort_unstable();
    (ids, rows_decoded() - before)
}

fn greatest(ids: &[i64], k: usize) -> &[i64] {
    &ids[ids.len() - k..]
}

#[tokio::test]
async fn the_best_rows_are_found_without_reading_the_table() {
    std::env::set_var("FLUREE_ICEBERG_LOCAL_ROOTS", fixtures());

    // 4096 rows, `amount = id * 10`, in two files of five row groups each:
    // even ids in one, odd in the other, both in id order.
    let table = open("deletion_vectors");
    let plain = table.snapshot(VersionSelector::Version(0)).await.unwrap();

    // The last row group of each file holds the three greatest between them.
    // Which file is read first decides which of the rows that were among the
    // best when read come back with them.
    let (ids, decoded) = best(&plain, &top("id", 3, false, &["id"])).await;
    assert_eq!(greatest(&ids, 3), [4093, 4094, 4095]);
    assert!(ids.len() <= 6 && decoded < 4096 / 4, "{ids:?} of {decoded}");

    let (ids, decoded) = best(&plain, &top("amount", 3, true, &["id", "amount"])).await;
    assert_eq!(ids[..3], [0, 1, 2]);
    assert!(ids.len() <= 6 && decoded < 4096 / 4, "{ids:?} of {decoded}");

    // Nothing drops a row with no `id`, so least first holds only because
    // the log's statistics show there is none.
    let (ids, decoded) = best(&plain, &top("id", 2, true, &[])).await;
    assert_eq!(ids[..2], [0, 1]);
    assert!(ids.len() <= 4 && decoded < 4096 / 4, "{ids:?} of {decoded}");

    // More asked for than a file holds: every row is one of the best.
    let (ids, decoded) = best(&plain, &top("id", 5000, false, &["id"])).await;
    assert_eq!((ids.len(), decoded), (4096, 4096));

    // A partition column has no statistics, so every file is read. Every
    // row of the greater region is returned; rows of the other are too if
    // they were read before three of the greater had been.
    let (ids, decoded) = best(&plain, &top("region", 3, false, &["id"])).await;
    assert!((1..4096)
        .step_by(2)
        .all(|odd| ids.binary_search(&odd).is_ok()));
    assert_eq!(decoded, 4096);

    // The statistics still count rows a deletion vector has since removed
    // (0, 1, 1023, 1024, 2047, 2048, 3071, 4094 and 4095): they are bounds,
    // and the rows counted towards k are the live ones.
    let deleted = table.snapshot(VersionSelector::Latest).await.unwrap();
    let (ids, decoded) = best(&deleted, &top("id", 3, false, &["id"])).await;
    assert_eq!(greatest(&ids, 3), [4091, 4092, 4093]);
    assert!(ids.len() <= 6 && decoded < 4096 / 4, "{ids:?} of {decoded}");
    let (ids, decoded) = best(&deleted, &top("id", 3, true, &["id"])).await;
    assert_eq!(ids[..3], [2, 3, 4]);
    assert!(ids.len() <= 6 && decoded < 4096 / 4, "{ids:?} of {decoded}");

    // Three rows in two files: id 1 in one, 2 and 3 in the other, and row 3
    // null in every other column. A timestamp these files store without
    // footer statistics is bounded by the log's alone.
    let types = open("types")
        .snapshot(VersionSelector::Latest)
        .await
        .unwrap();
    for column in ["at", "wall", "day", "num", "price", "big", "label"] {
        let (ids, decoded) = best(&types, &top(column, 1, false, &["id", column])).await;
        assert_eq!((ids, decoded), (vec![1], 1), "greatest {column}");
        let (ids, decoded) = best(&types, &top(column, 1, true, &["id", column])).await;
        assert_eq!((ids, decoded), (vec![2, 3], 2), "least {column}");
    }
    // Least first, and nothing drops the row with no `at`: it is the answer,
    // and the statistics cannot place it.
    let (ids, decoded) = best(&types, &top("at", 1, true, &["id"])).await;
    assert_eq!((ids, decoded), (vec![1, 2, 3], 3));
    // Types the statistics do not order as the batch holds them.
    for column in ["ratio", "approx", "flag", "blob"] {
        let (ids, decoded) = best(&types, &top(column, 1, false, &["id", column])).await;
        assert_eq!((ids, decoded), (vec![1, 2, 3], 3), "{column}");
    }
    // The log bounds no decimal, so each file is opened for its footer's
    // bounds. With no room to hold footers and one worker, a file is opened
    // and read, or ruled out, before the next is: both are still reached.
    std::env::set_var("FLUREE_DELTA_FOOTER_CACHE_MB", "0");
    std::env::set_var("FLUREE_DELTA_SCAN_CONCURRENCY", "1");
    let types = open("types")
        .snapshot(VersionSelector::Latest)
        .await
        .unwrap();
    let (ids, _) = best(&types, &top("price", 1, false, &["id", "price"])).await;
    assert!(ids.contains(&1), "{ids:?}");
    let (ids, _) = best(&types, &top("price", 1, true, &["id", "price"])).await;
    assert!(ids.contains(&2), "{ids:?}");
}
