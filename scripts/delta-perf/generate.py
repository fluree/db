# /// script
# requires-python = ">=3.12"
# dependencies = ["delta-spark==4.0.0", "pyspark==4.0.0", "pyarrow==21.0.0"]
# ///
"""Generate synthetic Delta tables shaped to exercise the Delta read path.

Run: uv run --python 3.12 scripts/delta-perf/generate.py /tmp/delta-perf-<run>
The destination must not exist. Nothing is uploaded by this script. With
`--answers-only` the destination holds the tables already, and only their
manifest is written again.

Each table is a layout a production lake has, and each is there for a reason:

- orders             few large files of many row groups, in time order
- orders_small_files many small files in time order (a streaming ingest)
- orders_wide        sixty columns, of which a query reads a handful
- orders_dv          large files with deletion vectors
- customers, stores  the parents the orders refer to

`manifest.json` records what Spark itself reads back for the queries a bench
runs, so an answer can be checked without trusting the reader under test.
"""

import argparse
import json
import os
from pathlib import Path
from urllib.parse import unquote

import pyarrow.parquet as pq
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# 2022-01-01T00:00:00Z, and three years of seconds after it.
EPOCH = 1_640_995_200
SPAN = 3 * 365 * 86_400
CUSTOMERS = 1_000_000
STORES = 500
STATUSES = ["placed", "paid", "shipped", "delivered", "returned"]
REGIONS = ["us-east", "us-west", "eu-west", "eu-north", "ap-south", "ap-east", "sa-east", "af-south"]


def pick(seed, values):
    """One of `values`, chosen by a hash of the row's id."""
    index = F.pmod(F.xxhash64("id", F.lit(seed)), F.lit(len(values))).cast("int") + 1
    return F.element_at(F.array(*[F.lit(v) for v in values]), index)


def bounded(seed, modulus):
    return F.pmod(F.xxhash64("id", F.lit(seed)), F.lit(modulus))


def orders(spark, rows, first_id=0):
    """`rows` orders whose time, and running total, rise with their id."""
    quantity = (bounded(5, 20) + 1).cast("int")
    unit_price = (bounded(6, 100_000) / 100).cast("decimal(12,2)")
    seconds = F.lit(EPOCH) + F.floor(F.col("id") * F.lit(SPAN / rows)).cast("long")
    return spark.range(first_id, first_id + rows).select(
        F.col("id").alias("order_id"),
        bounded(1, CUSTOMERS).alias("customer_id"),
        bounded(2, STORES).cast("int").alias("store_id"),
        F.timestamp_seconds(seconds).alias("order_ts"),
        F.to_date(F.timestamp_seconds(seconds)).alias("order_date"),
        pick(3, STATUSES).alias("status"),
        pick(4, REGIONS).alias("region"),
        quantity.alias("quantity"),
        unit_price.alias("unit_price"),
        (quantity * unit_price).cast("decimal(18,2)").alias("amount"),
        # Rises with the id, so its bounds are narrow in every file: the
        # decimal a filter can skip files on. `amount` is the one it cannot.
        (F.col("id") * F.lit(37) / 100).cast("decimal(20,2)").alias("running_total"),
        (bounded(7, 30) / 100).cast("double").alias("discount"),
        (bounded(8, 1000) / 10).cast("float").alias("weight"),
        F.substring(F.sha2(F.col("id").cast("string"), 256), 1, 32).alias("note"),
    )


def wide(spark, rows):
    """An order id and fifty-nine measures: a query reads a few of them."""
    measures = []
    for i in range(59):
        if i % 3 == 0:
            measures.append((bounded(100 + i, 1_000_000) / 1000).cast("double").alias(f"m{i:02}"))
        elif i % 3 == 1:
            measures.append(bounded(100 + i, 10_000).alias(f"m{i:02}"))
        else:
            measures.append(F.substring(F.sha2(F.concat_ws("-", "id", F.lit(i)), 256), 1, 12).alias(f"m{i:02}"))
    return spark.range(rows).select(F.col("id").alias("order_id"), *measures)


def customers(spark):
    return spark.range(CUSTOMERS).select(
        F.col("id").alias("customer_id"),
        F.concat(F.lit("Customer "), F.col("id")).alias("name"),
        pick(11, ["consumer", "small-business", "enterprise", "public-sector"]).alias("segment"),
        pick(12, ["US", "CA", "GB", "DE", "FR", "IN", "JP", "BR", "ZA", "AU"]).alias("country"),
        F.date_add(F.lit("2015-01-01").cast("date"), bounded(13, 3650).cast("int")).alias("signup_date"),
        (bounded(14, 5_000_000) / 100).cast("decimal(12,2)").alias("credit_limit"),
    )


def stores(spark):
    return spark.range(STORES).select(
        F.col("id").cast("int").alias("store_id"),
        F.concat(F.lit("Store "), F.col("id")).alias("store_name"),
        pick(21, REGIONS).alias("region"),
        F.date_add(F.lit("2010-01-01").cast("date"), bounded(22, 4000).cast("int")).alias("opened"),
    )


def write(frame, path, files, key, **options):
    """`frame` as `files` data files, each a contiguous range of `key` in order."""
    writer = frame.repartitionByRange(files, key).sortWithinPartitions(key).write.format("delta")
    for name, value in options.items():
        writer = writer.option(name, value)
    writer.save(str(path))


def layout(path):
    """The live data files of the table at `path`, from its log and footers."""
    live = {}
    for log in sorted((path / "_delta_log").glob("*.json")):
        actions = [json.loads(line) for line in log.read_text().splitlines()]
        # A delete that writes a deletion vector removes a file and adds it
        # again in one commit.
        for action in actions:
            if "remove" in action:
                live.pop(action["remove"]["path"], None)
        for action in actions:
            if "add" in action:
                live[action["add"]["path"]] = action["add"]
    live = list(live.values())
    groups = [pq.ParquetFile(path / unquote(add["path"])).metadata.num_row_groups for add in live]
    sizes = [add["size"] for add in live]
    return {"files": len(live), "bytes": sum(sizes), "largest_file_bytes": max(sizes),
            "row_groups": sum(groups),
            "files_with_deletion_vectors": sum(1 for add in live if add.get("deletionVector"))}


def answers(spark, path, key, extra=()):
    """What Spark reads back from the table at `path`, as JSON values."""
    table = f"delta.`{path}`"
    one = lambda sql: spark.sql(sql).first()[0]
    found = {"rows": one(f"SELECT COUNT(*) FROM {table}"),
             "key": key,
             "min_key": one(f"SELECT MIN({key}) FROM {table}"),
             "max_key": one(f"SELECT MAX({key}) FROM {table}")}
    customers = f"delta.`{path.parent / 'customers'}`"
    for name, sql in extra:
        value = spark.sql(sql.format(table=table, customers=customers)).collect()
        found[name] = [[str(cell) for cell in row] for row in value]
    return found


# The session reads timestamps in UTC; collected as values they would be
# rendered in the zone of whoever ran this.
UTC = "date_format(order_ts, \"yyyy-MM-dd'T'HH:mm:ss'Z'\")"

ORDER_ANSWERS = [
    ("latest_10", "SELECT order_id, " + UTC + " FROM {table} ORDER BY order_ts DESC, order_id DESC LIMIT 10"),
    ("earliest_10", "SELECT order_id, " + UTC + " FROM {table} ORDER BY order_ts ASC, order_id ASC LIMIT 10"),
    ("sum_amount", "SELECT SUM(amount) FROM {table}"),
    ("count_amount_over_15000", "SELECT COUNT(*) FROM {table} WHERE amount > 15000"),
    ("count_running_total_under_1000", "SELECT COUNT(*) FROM {table} WHERE running_total < 1000"),
    ("count_weight_over_99", "SELECT COUNT(*) FROM {table} WHERE weight > 99"),
    ("one_day", "SELECT COUNT(*), SUM(amount) FROM {table} WHERE order_date = DATE'2023-06-15'"),
    ("one_day_by_country", "SELECT c.country, COUNT(*) FROM {table} o JOIN {customers} c "
                           "ON o.customer_id = c.customer_id WHERE o.order_date = DATE'2023-06-15' "
                           "GROUP BY c.country ORDER BY c.country"),
    ("by_status", "SELECT status, COUNT(*), SUM(amount) FROM {table} GROUP BY status ORDER BY status"),
    ("one_order", "SELECT order_id, customer_id, amount FROM {table} WHERE order_id = 1234567"),
]


def generate(root, scale, answers_only=False):
    if not answers_only:
        root.mkdir(parents=True, exist_ok=False)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    builder = (SparkSession.builder.master("local[8]").appName("fluree-delta-perf")
               .config("spark.ui.enabled", "false")
               .config("spark.driver.memory", "12g")
               .config("spark.local.dir", str(root / "spark-tmp"))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.warehouse.dir", str(root / "spark-warehouse")))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    rows = lambda millions: int(millions * 1_000_000 * scale)
    tables = {}

    def record(name, key, extra=()):
        tables[name] = {"layout": layout(root / name), "answers": answers(spark, root / name, key, extra)}
        print(json.dumps({name: tables[name]["layout"], "rows": tables[name]["answers"]["rows"]}), flush=True)

    put = (lambda *arguments, **properties: None) if answers_only else write

    try:
        # The parents first: an order table's answers join them.
        put(customers(spark), root / "customers", 4, "customer_id")
        record("customers", "customer_id", [
            ("one_customer", "SELECT customer_id, name, country FROM {table} WHERE customer_id = 424242"),
        ])
        put(stores(spark), root / "stores", 1, "store_id")
        record("stores", "store_id")

        put(orders(spark, rows(30)), root / "orders", 4, "order_id")
        record("orders", "order_id", ORDER_ANSWERS)

        put(orders(spark, rows(10)), root / "orders_small_files", 400, "order_id")
        record("orders_small_files", "order_id", ORDER_ANSWERS)

        put(wide(spark, rows(3)), root / "orders_wide", 4, "order_id")
        record("orders_wide", "order_id", [
            ("sum_m00", "SELECT SUM(m00) FROM {table}"),
            ("count_m01_under_100", "SELECT COUNT(*) FROM {table} WHERE m01 < 100"),
        ])

        # Deletes spread through every row group of both files, written as
        # deletion vectors: no data file is rewritten.
        deleted = root / "orders_dv"
        put(orders(spark, rows(10)), deleted, 2, "order_id", **{"delta.enableDeletionVectors": "true"})
        before = layout(deleted)
        if not answers_only:
            spark.sql(f"DELETE FROM delta.`{deleted}` WHERE order_id % 100 = 7")
        record("orders_dv", "order_id", ORDER_ANSWERS)
        after = tables["orders_dv"]["layout"]
        assert after["files"] == before["files"] == after["files_with_deletion_vectors"], (before, after)

        manifest = {"writer": "delta-spark 4.0.0 / pyspark 4.0.0", "scale": scale, "tables": tables}
        (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--scale", type=float, default=1.0,
                        help="multiplies every order table's rows (1.0 is about 5 GB)")
    parser.add_argument("--answers-only", action="store_true",
                        help="the tables are at the destination already: write their manifest again")
    args = parser.parse_args()
    generate(args.destination.resolve(), args.scale, args.answers_only)
