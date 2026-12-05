# Delta read-path test tables

Synthetic Delta tables in the layouts production lakes have, a mapping over
them, and a query set that checks each answer and times it. They are for work
on the Delta read path: a change there should keep every answer and move the
timings of the queries it is aimed at.

| Table | Layout | What reads of it show |
| --- | --- | --- |
| `orders` | 30M rows, 4 files of ~500 MB, 16 row groups, in time order | decode of large files, the data-file cache, `ORDER BY … LIMIT`, decimal and float filters |
| `orders_small_files` | 10M rows, 400 files of ~2 MB, in time order | per-file cost, `ORDER BY … LIMIT` over many files, paging |
| `orders_wide` | 3M rows, 60 columns | a query reading a few columns of many |
| `orders_dv` | 10M rows, 2 files, 1% of rows deleted through deletion vectors | pruning inside files that carry a deletion vector |
| `customers`, `stores` | 1M and 500 rows | joins to a parent on its key |

`running_total` rises with `order_id`, so every file and row group holds a
narrow range of it: it is the decimal a filter can skip files on. `amount` is
spread evenly through every file: a filter on it skips nothing.

## Generate

Needs `uv`, Python 3.12 and Java 17 or 21. About 4.5 GB, a minute and a half.

```sh
uv run --python 3.12 scripts/delta-perf/generate.py /tmp/delta-perf
```

`--scale 0.1` writes a tenth of the order rows. The data is the same on every
run; file names are not. `manifest.json` in the destination records each
table's layout and what Spark reads back for the queries below. The copy here
is from a run at the default scale, so the query set can be checked against
tables generated elsewhere at that scale. `--answers-only` writes the manifest
again for tables already at the destination, for a query added since they
were written.

## Place the tables

Copy the destination's table folders into a folder named `perf` under the
root the graph source will name. For ADLS Gen2:

```sh
az storage fs directory upload -f <container> --account-name <account> \
  -s /tmp/delta-perf/orders -d Tables/perf --recursive   # and each other table
```

## Map and query

```sh
fluree delta map perf --root abfss://<container>@<account>.dfs.core.windows.net/Tables \
  --r2rml scripts/delta-perf/mapping.ttl <credentials>
fluree server run
python3 scripts/delta-perf/bench.py --manifest scripts/delta-perf/manifest.json
```

`bench.py` runs each query several times and prints the first and the best
time. The first run after the server starts with an empty disk cache is the
cold read; restart the server and run again to time a warm disk cache with
cold memory. `--only orders.` runs the queries of one table, and `--json`
writes the timings for comparing two builds. `--log <file>` names the file a
local server's log goes to, and adds to each time what the scans behind it
read: row groups decoded, rows left for the query engine, and megabytes
fetched from the store. A time says a query got faster; these say why, and
whether it would on a slower link. Time release builds only.
