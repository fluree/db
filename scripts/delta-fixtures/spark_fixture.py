# /// script
# requires-python = ">=3.12"
# dependencies = ["delta-spark==4.0.0", "pyspark==4.0.0", "pyarrow==21.0.0"]
# ///
"""Generate advanced, synthetic Delta fixtures with Spark; destination must be new.

Requires Java 17 or 21. Downloads the pinned Delta JVM package on first use.
Only the disposable history_loss table created here has a retired file removed.
"""

import argparse
import copy
import hashlib
import json
import os
import shutil
from decimal import Decimal
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pyarrow.parquet as pq
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def actions(path):
    return [json.loads(line) for log in sorted((path / "_delta_log").glob("*.json"))
            for line in log.read_text().splitlines()]


def generate(root):
    root.mkdir(parents=True, exist_ok=False)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    builder = (SparkSession.builder.master("local[2]").appName("fluree-delta-fixture")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.hadoop.parquet.block.size", "8192")
               .config("spark.hadoop.parquet.page.size", "1024")
               .config("spark.hadoop.parquet.enable.dictionary", "false")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.warehouse.dir", str(root / "spark-warehouse"))
               .config("spark.databricks.delta.snapshotPartitions", "2"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    tables = {}

    def sql_table(name):
        return f"delta.`{root / name}`"

    def save(name, expected, filter_column="amount"):
        table = tables.setdefault(name, {"key": "id", "versions": []})
        version = spark.sql(f"DESCRIBE HISTORY {sql_table(name)} LIMIT 1").first().version
        frame = spark.read.format("delta").option("versionAsOf", version).load(str(root / name))
        rows = sorted([r.asDict() for r in frame.collect()], key=lambda r: r["id"])
        assert rows == expected, (name, version, "Spark differs from independent oracle")
        entry = {"version": version, "columns": frame.columns, "rows": copy.deepcopy(expected)}
        if filter_column:
            entry["filter"] = {"column": filter_column, "minimum": 20000,
                               "columns": ["id", filter_column]}
        table["versions"].append(entry)

    try:
        rows = [{"id": i, "amount": i * 10, "region": str(i % 2)} for i in range(4096)]
        dv = root / "deletion_vectors"
        (spark.createDataFrame(rows, "id long, amount long, region string").coalesce(1)
         .write.format("delta").partitionBy("region")
         .option("delta.enableDeletionVectors", "true")
         .option("compression", "uncompressed").save(str(dv)))
        save("deletion_vectors", rows)
        initial = {a["add"]["path"] for a in actions(dv) if "add" in a}
        groups = {p: pq.ParquetFile(dv / unquote(p)).metadata.num_row_groups for p in initial}
        assert all(n > 1 for n in groups.values()), groups
        # Delete across the file, including positions near row-group boundaries.
        removed = {0, 1, 1023, 1024, 2047, 2048, 3071, 4094, 4095}
        spark.sql(f"DELETE FROM {sql_table('deletion_vectors')} WHERE id IN ({','.join(map(str, sorted(removed)))})")
        save("deletion_vectors", [r for r in rows if r["id"] not in removed])
        vector_adds = [a["add"] for a in actions(dv) if a.get("add", {}).get("deletionVector")]
        assert {a["path"] for a in vector_adds} == initial, "delete must reuse both data files with DVs"
        assert sum(a["deletionVector"]["cardinality"] for a in vector_adds) == len(removed)

        mapped = root / "column_mapping"
        small = [{"id": 1, "amount": 100}, {"id": 2, "amount": 30000}]
        (spark.createDataFrame(small, "id long, amount long").coalesce(1).write.format("delta")
         .option("delta.columnMapping.mode", "name").save(str(mapped)))
        save("column_mapping", small)
        spark.sql(f"ALTER TABLE {sql_table('column_mapping')} RENAME COLUMN amount TO renamed_amount")
        save("column_mapping", [{"id": r["id"], "renamed_amount": r["amount"]} for r in small], "renamed_amount")
        spark.sql(f"ALTER TABLE {sql_table('column_mapping')} DROP COLUMN renamed_amount")
        save("column_mapping", [{"id": r["id"]} for r in small], None)
        spark.sql(f"ALTER TABLE {sql_table('column_mapping')} ADD COLUMNS (amount BIGINT)")
        save("column_mapping", [{"id": r["id"], "amount": None} for r in small])
        adds = [a["add"] for a in actions(mapped) if "add" in a]
        assert len(adds) == 1, "rename/drop/re-add must not rewrite Parquet"
        physical = pq.ParquetFile(mapped / unquote(adds[0]["path"])).schema_arrow.names
        assert "id" not in physical and "amount" not in physical, physical

        # In-commit timestamps make time travel independent of file mtimes,
        # which a copied or checked-out table does not preserve.
        timed = root / "in_commit_time"
        first = [{"id": 1, "amount": 100}]
        (spark.createDataFrame(first, "id long, amount long").coalesce(1).write.format("delta")
         .option("delta.enableInCommitTimestamps", "true").save(str(timed)))
        save("in_commit_time", first)
        second = first + [{"id": 2, "amount": 30000}]
        (spark.createDataFrame(second[1:], "id long, amount long").coalesce(1)
         .write.format("delta").mode("append").save(str(timed)))
        save("in_commit_time", second)
        spark.sql(f"DELETE FROM {sql_table('in_commit_time')} WHERE id = 1")
        save("in_commit_time", second[1:])
        stamps = [a["commitInfo"]["inCommitTimestamp"] for a in actions(timed) if "commitInfo" in a]
        assert len(stamps) == 3 and stamps == sorted(set(stamps)), stamps
        tables["in_commit_time"]["commit_timestamps_ms"] = stamps

        # Thirteen commits cross Spark's checkpoint interval of ten. log_cleaned
        # is the same table after log retention: only the checkpoint and the
        # commits after it remain, so versions before it cannot be rebuilt.
        ckpt = root / "checkpointed"
        ckpt_rows = []
        for i in range(13):
            ckpt_rows.append({"id": i, "amount": i * 1000})
            (spark.createDataFrame(ckpt_rows[-1:], "id long, amount long").coalesce(1)
             .write.format("delta").mode("append").save(str(ckpt)))
            save("checkpointed", ckpt_rows)
        assert (ckpt / "_delta_log" / f"{10:020}.checkpoint.parquet").is_file()
        cleaned = root / "log_cleaned"
        shutil.copytree(ckpt, cleaned)
        for log in (cleaned / "_delta_log").iterdir():
            stem = log.name.lstrip(".")[:20]
            if stem.isdigit() and int(stem) < 10:
                log.unlink()
        tables["log_cleaned"] = {"key": "id", "oldest_version": 10, "versions": [
            v for v in copy.deepcopy(tables["checkpointed"]["versions"]) if v["version"] >= 10]}

        # Every scalar type a mapping can address, written by Spark rather than
        # assembled as Arrow arrays, with a null in each nullable column.
        typed = root / "types"
        spark.sql(f"""CREATE TABLE {sql_table('types')} (
            id BIGINT, flag BOOLEAN, tiny TINYINT, small SMALLINT, num INT, ratio DOUBLE,
            approx FLOAT, price DECIMAL(10,2), big DECIMAL(38,10), day DATE, at TIMESTAMP,
            wall TIMESTAMP_NTZ, label STRING, blob BINARY) USING delta""")
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.sql(f"""INSERT INTO {sql_table('types')} VALUES
            (1, true, 7, 300, 70000, 1.5, 2.5, 19.99, 12345678901234567890.0123456789,
             DATE'2024-02-29', TIMESTAMP'2024-02-29 12:34:56.789', TIMESTAMP_NTZ'2024-02-29 01:02:03',
             'alpha', X'00FF10'),
            (2, false, -7, -300, -70000, -0.25, -8.0, -0.01, -1.0000000001,
             DATE'1969-12-31', TIMESTAMP'1969-12-31 23:59:59.5', TIMESTAMP_NTZ'1969-12-31 23:59:59',
             '', X''),
            (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)""")
        tables["types"] = {"key": "id", "versions": [{"version": 1, "rows": 3}]}

        # Decimals in each form Parquet stores them (INT32, INT64, fixed-length
        # bytes), a float and a double, in runs a footer can rule out; then a
        # row for each value at the edge of what a float or a double holds.
        # Two files, the second holding the edges.
        def number_row(i):
            return {"id": i, "cents": Decimal(i * 7 % 1000 - 500).scaleb(-2),
                    "amount": Decimal(i * 37).scaleb(-2),
                    "wide": Decimal((i - 1000) * 123456789).scaleb(-4),
                    "weight": (i % 1000) / 10, "ratio": i / 8, "count": i}

        edges = [(16777216.0, 0.1, 16777216), (16777218.0, 0.30000000000000004, 16777217),
                 (0.0, 0.0, 16777218), (-0.0, -0.0, 9007199254740992),
                 (float("nan"), float("nan"), 9007199254740993),
                 (float("inf"), float("inf"), 9007199254740994),
                 (float("-inf"), float("-inf"), -16777217),
                 (7.038531e-26, 9007199254740992.0, -9007199254740993),
                 (None, None, None), (0.1, 1e-300, 0)]
        number_rows = [number_row(i) for i in range(1990)]
        number_rows += [dict(number_row(1990 + n), weight=weight, ratio=ratio, count=count)
                        for n, (weight, ratio, count) in enumerate(edges)]
        numbers = root / "numbers"
        number_schema = ("id long, cents decimal(9,2), amount decimal(18,2), wide decimal(20,4), "
                         "weight float, ratio double, count long")
        for part in (number_rows[:1000], number_rows[1000:]):
            (spark.createDataFrame(part, number_schema).coalesce(1)
             .write.format("delta").mode("append").save(str(numbers)))
        tables["numbers"] = {"key": "id", "versions": [{"version": 1, "rows": len(number_rows)}]}
        number_files = [pq.ParquetFile(numbers / unquote(a["add"]["path"]))
                        for a in actions(numbers) if "add" in a]
        assert len(number_files) == 2 and all(f.metadata.num_row_groups > 1 for f in number_files)
        stored = {c.name: c.physical_type for c in number_files[0].schema}
        assert (stored["cents"], stored["amount"], stored["wide"], stored["weight"]) == (
            "INT32", "INT64", "FIXED_LEN_BYTE_ARRAY", "FLOAT"), stored
        last = number_files[1].read().to_pylist()
        assert str(last[993]["weight"]) == "-0.0" and last[994]["weight"] != last[994]["weight"], last[990:]

        # Six files whose id ranges and partition values are disjoint, so a
        # predicate on either provably excludes whole files.
        parts = root / "partitioned"
        part_rows = []
        for wave in range(2):
            for r, region in enumerate(["east", "north", "west"]):
                base = (wave * 3 + r) * 100
                rows_here = [{"id": base + i, "amount": (base + i) * 10, "region": region}
                             for i in range(4)]
                part_rows += rows_here
                (spark.createDataFrame(rows_here, "id long, amount long, region string").coalesce(1)
                 .write.format("delta").mode("append").partitionBy("region").save(str(parts)))
        tables["partitioned"] = {"key": "id", "versions": []}
        save("partitioned", sorted(part_rows, key=lambda r: r["id"]))
        live = [a["add"] for a in actions(parts) if "add" in a]
        assert len(live) == 6 and all("minValues" in a["stats"] for a in live), live

        loss = root / "history_loss"
        spark.createDataFrame(small, "id long, amount long").coalesce(1).write.format("delta").save(str(loss))
        retired = [a["add"]["path"] for a in actions(loss) if "add" in a]
        current = [{"id": 3, "amount": 50000}]
        (spark.createDataFrame(current, "id long, amount long").coalesce(1)
         .write.format("delta").mode("overwrite").save(str(loss)))
        save("history_loss", current)
        removed_paths = {a["remove"]["path"] for a in actions(loss) if "remove" in a}
        assert len(retired) == 1 and retired[0] in removed_paths
        victim = (loss / unquote(retired[0])).resolve()
        assert victim.is_relative_to(loss) and victim.suffix == ".parquet"
        victim.unlink()  # Only a retired synthetic file created by this invocation.
        tables["history_loss"]["missing_data_versions"] = [{"version": 0, "file": retired[0]}]
        # Spark must also fail rather than substitute the retained current version.
        try:
            spark.read.format("delta").option("versionAsOf", 0).load(str(loss)).collect()
        except Exception as error:
            assert "FAILED_READ_FILE.FILE_NOT_EXIST" in str(error) or "FileNotFoundException" in str(error), str(error)
        else:
            raise AssertionError("Spark silently read missing historical data")

        # A change data feed across every kind of change: an update, a delete, an
        # append, a MERGE that updates, inserts and deletes in one commit, and a
        # deleted key inserted again. Spark's own feed is checked against changes
        # stated from the inputs, as rows are.
        feed = root / "change_feed"
        schema = "id long, name string, amount long"
        feed_rows = {i: {"id": i, "name": c, "amount": i * 100}
                     for i, c in zip(range(1, 6), "abcde")}
        (spark.createDataFrame(list(feed_rows.values()), schema).coalesce(1).write.format("delta")
         .option("delta.enableChangeDataFeed", "true").save(str(feed)))
        tables["change_feed"] = {"key": "id", "versions": []}

        def save_feed():
            save("change_feed", [feed_rows[k] for k in sorted(feed_rows)])

        save_feed()
        changes = [dict(r, _change_type="insert", _commit_version=0) for r in feed_rows.values()]
        spark.sql(f"UPDATE {sql_table('change_feed')} SET amount = amount + 1 WHERE id IN (2, 3)")
        for k in (2, 3):
            changes.append(dict(feed_rows[k], _change_type="update_preimage", _commit_version=1))
            feed_rows[k] = dict(feed_rows[k], amount=feed_rows[k]["amount"] + 1)
            changes.append(dict(feed_rows[k], _change_type="update_postimage", _commit_version=1))
        save_feed()
        spark.sql(f"DELETE FROM {sql_table('change_feed')} WHERE id = 4")
        changes.append(dict(feed_rows.pop(4), _change_type="delete", _commit_version=2))
        save_feed()
        feed_rows[6] = {"id": 6, "name": "f", "amount": 600}
        (spark.createDataFrame([feed_rows[6]], schema).coalesce(1)
         .write.format("delta").mode("append").save(str(feed)))
        changes.append(dict(feed_rows[6], _change_type="insert", _commit_version=3))
        save_feed()
        merge_source = [(1, None, None, "D"), (5, "e2", 501, "U"), (7, "g", 700, "I")]
        spark.createDataFrame(merge_source, "id long, name string, amount long, op string") \
            .createOrReplaceTempView("feed_merge")
        spark.sql(f"""MERGE INTO {sql_table('change_feed')} t USING feed_merge s ON t.id = s.id
            WHEN MATCHED AND s.op = 'D' THEN DELETE
            WHEN MATCHED THEN UPDATE SET name = s.name, amount = s.amount
            WHEN NOT MATCHED THEN INSERT (id, name, amount) VALUES (s.id, s.name, s.amount)""")
        changes.append(dict(feed_rows.pop(1), _change_type="delete", _commit_version=4))
        changes.append(dict(feed_rows[5], _change_type="update_preimage", _commit_version=4))
        feed_rows[5] = {"id": 5, "name": "e2", "amount": 501}
        changes.append(dict(feed_rows[5], _change_type="update_postimage", _commit_version=4))
        feed_rows[7] = {"id": 7, "name": "g", "amount": 700}
        changes.append(dict(feed_rows[7], _change_type="insert", _commit_version=4))
        save_feed()
        feed_rows[4] = {"id": 4, "name": "d2", "amount": 401}
        (spark.createDataFrame([feed_rows[4]], schema).coalesce(1)
         .write.format("delta").mode("append").save(str(feed)))
        changes.append(dict(feed_rows[4], _change_type="insert", _commit_version=5))
        save_feed()
        change_key = lambda r: (r["_commit_version"], r["id"], r["_change_type"])
        spark_changes = sorted(
            ({k: v for k, v in r.asDict().items() if k != "_commit_timestamp"}
             for r in spark.read.format("delta").option("readChangeFeed", "true")
             .option("startingVersion", 0).load(str(feed)).collect()),
            key=change_key)
        assert spark_changes == sorted(changes, key=change_key), "Spark's feed differs from the oracle"
        assert any((feed / "_change_data").iterdir()), "updates and deletes must write change files"
        tables["change_feed"]["changes"] = sorted(changes, key=change_key)

        # The feed switched on only at version 2: a range that starts before it
        # has no feed to read.
        late = root / "change_feed_late"
        late_rows = {1: {"id": 1, "name": "a", "amount": 100}}
        tables["change_feed_late"] = {"key": "id", "versions": [], "feed_from_version": 2}

        def save_late():
            save("change_feed_late", [late_rows[k] for k in sorted(late_rows)])

        (spark.createDataFrame(list(late_rows.values()), schema).coalesce(1)
         .write.format("delta").save(str(late)))
        save_late()
        late_rows[2] = {"id": 2, "name": "b", "amount": 200}
        (spark.createDataFrame([late_rows[2]], schema).coalesce(1)
         .write.format("delta").mode("append").save(str(late)))
        save_late()
        spark.sql(f"ALTER TABLE {sql_table('change_feed_late')} "
                  "SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
        save_late()
        spark.sql(f"UPDATE {sql_table('change_feed_late')} SET amount = 201 WHERE id = 2")
        late_rows[2] = dict(late_rows[2], amount=201)
        save_late()

        # Keep fixtures portable to an isolated S3 prefix. Only history_loss's
        # explicitly recorded retired file may be missing.
        for name in tables:
            for action in actions(root / name):
                for kind in ("add", "remove"):
                    if kind not in action:
                        continue
                    entry = action[kind]
                    reference = unquote(entry["path"])
                    assert not urlsplit(reference).scheme
                    assert not reference.startswith("/") and ".." not in Path(reference).parts
                    assert (root / name / reference).is_file() or (name == "history_loss" and reference == retired[0])
                    if entry.get("deletionVector"):
                        assert entry["deletionVector"]["storageType"] in ("u", "i"), "absolute DV paths cannot be copied"

        inventory = {str(p.relative_to(root)): {"bytes": p.stat().st_size,
                     "sha256": hashlib.sha256(p.read_bytes()).hexdigest()}
                     for p in sorted(root.rglob("*")) if p.is_file()}
        manifest = {"fixture_version": 2, "writer": "delta-spark 4.0.0 / pyspark 4.0.0",
                    "tables": tables, "files": inventory,
                    "evidence": {"dv_row_groups": groups, "dv_deleted_rows": len(removed),
                                 "mapped_physical_columns": physical},
                    "limitations": ["synthetic correctness fixture, not a benchmark",
                                    "history_loss intentionally lacks one retired data file"]}
        (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        print(json.dumps({"fixture": str(root), "snapshots": sum(len(t["versions"]) for t in tables.values()),
                          "evidence": manifest["evidence"], "status": "passed"}))
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    generate(args.destination.resolve())
