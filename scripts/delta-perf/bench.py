#!/usr/bin/env python3
"""Run the Delta read-path queries against a server and check their answers.

    python3 scripts/delta-perf/bench.py --manifest <dir>/manifest.json \\
        [--server http://127.0.0.1:8090] [--source perf:main] [--runs 3] [--only NAME...]
        [--log SERVER_LOG]

Each query runs `--runs` times. The first run is reported as `first` (cold when
the server has just started and its disk cache is empty) and the fastest of
the rest as `best`. Every run's answer is checked against what Spark read back
when the tables were generated (`manifest.json`), and one wrong answer fails
the query; a query with nothing recorded to compare is marked `-`.

With `--log`, the file a local server writes its log to (at `info`), each run
also reports what its scans read: row groups decoded, rows left for the query
engine, and megabytes fetched from the store. Nothing else may be querying the
server meanwhile.
"""

import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.request
from decimal import Decimal

PREFIX = "PREFIX ex: <http://example.org/perf/>\nPREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n"

# The three tables that hold the same order columns: the class their map
# gives a row, and the path segment of its subject.
ORDER_TABLES = {
    "orders": ("Order", "order"),
    "orders_small_files": ("StreamOrder", "stream-order"),
    "orders_dv": ("DvOrder", "dv-order"),
}


def number(text):
    return Decimal(text)


class Page:
    """What a page of an unordered query must be: `size` different rows, the same
    on every run, and none of them in the page after it."""

    def __init__(self, offset, size):
        self.offset, self.size = offset, size

    def after(self, sparql):
        """The query for the page after `sparql`'s."""
        return sparql.replace(f"OFFSET {self.offset} ", f"OFFSET {self.offset + self.size} ")

    def holds(self, runs, after):
        keys = lambda rows: {tuple(sorted(row.items())) for row in rows}
        return (all(run == runs[0] for run in runs)
                and len(runs[0]) == len(keys(runs[0])) == self.size
                and len(after) == len(keys(after)) == self.size
                and not keys(runs[0]) & keys(after))


def order_queries(cls, segment):
    """The queries one order table answers: name, what it exercises, SPARQL, check."""
    key = f"http://example.org/perf/{segment}"
    scalar = lambda name: lambda rows, answers: number(rows[0]["n"]) == number(answers[name][0][0])
    return [
        ("count", "row count from the log",
         f"SELECT (COUNT(?o) AS ?n) WHERE {{ ?o a ex:{cls} }}",
         lambda rows, answers: int(rows[0]["n"]) == answers["rows"]),
        ("sum_amount", "full scan of one column",
         f"SELECT (SUM(?a) AS ?n) WHERE {{ ?o a ex:{cls} ; ex:amount ?a }}",
         scalar("sum_amount")),
        ("by_status", "full scan, grouped",
         f"SELECT ?st (COUNT(?o) AS ?n) (SUM(?a) AS ?s) WHERE {{ ?o a ex:{cls} ; ex:status ?st ; ex:amount ?a }} "
         "GROUP BY ?st ORDER BY ?st",
         lambda rows, answers: [(r["st"], int(r["n"]), number(r["s"])) for r in rows]
         == [(a[0], int(a[1]), number(a[2])) for a in answers["by_status"]]),
        ("latest_10", "ORDER BY DESC LIMIT",
         f"SELECT ?id WHERE {{ ?o a ex:{cls} ; ex:orderId ?id ; ex:orderTs ?ts }} ORDER BY DESC(?ts) DESC(?id) LIMIT 10",
         lambda rows, answers: [r["id"] for r in rows] == [a[0] for a in answers["latest_10"]]),
        ("earliest_10", "ORDER BY ASC LIMIT",
         f"SELECT ?id WHERE {{ ?o a ex:{cls} ; ex:orderId ?id ; ex:orderTs ?ts }} ORDER BY ?ts ?id LIMIT 10",
         lambda rows, answers: [r["id"] for r in rows] == [a[0] for a in answers["earliest_10"]]),
        ("amount_over", "decimal filter, no file can be skipped",
         f"SELECT (COUNT(?o) AS ?n) WHERE {{ ?o a ex:{cls} ; ex:amount ?a FILTER(?a > 15000) }}",
         scalar("count_amount_over_15000")),
        ("running_total_under", "decimal filter, most files can be skipped",
         f"SELECT (COUNT(?o) AS ?n) WHERE {{ ?o a ex:{cls} ; ex:runningTotal ?t FILTER(?t < 1000) }}",
         scalar("count_running_total_under_1000")),
        ("weight_over", "float filter",
         f"SELECT (COUNT(?o) AS ?n) WHERE {{ ?o a ex:{cls} ; ex:weight ?w FILTER(?w > 99) }}",
         scalar("count_weight_over_99")),
        ("one_day", "date filter, most files can be skipped",
         f"SELECT (COUNT(?o) AS ?n) (SUM(?a) AS ?s) WHERE {{ ?o a ex:{cls} ; ex:orderDate ?d ; ex:amount ?a "
         'FILTER(?d = "2023-06-15"^^xsd:date) }',
         lambda rows, answers: (int(rows[0]["n"]), number(rows[0]["s"]))
         == (int(answers["one_day"][0][0]), number(answers["one_day"][0][1]))),
        ("one_order", "bound subject",
         f"SELECT ?a WHERE {{ <{key}/1234567> ex:amount ?a }}",
         lambda rows, answers: [number(r["a"]) for r in rows] == [number(a[2]) for a in answers["one_order"]]),
        ("one_day_by_country", "join to a parent table on a key",
         f"SELECT ?c (COUNT(?o) AS ?n) WHERE {{ ?o a ex:{cls} ; ex:orderDate ?d ; ex:customer ?cu . "
         '?cu ex:country ?c FILTER(?d = "2023-06-15"^^xsd:date) } GROUP BY ?c ORDER BY ?c',
         lambda rows, answers: [(r["c"], int(r["n"])) for r in rows]
         == [(country, int(count)) for country, count in answers["one_day_by_country"]]),
        ("page", "LIMIT/OFFSET with no ORDER BY",
         f"SELECT ?id WHERE {{ ?o a ex:{cls} ; ex:orderId ?id }} OFFSET 5000 LIMIT 100",
         Page(5000, 100)),
    ]


def queries():
    for table, (cls, segment) in ORDER_TABLES.items():
        for name, exercises, sparql, check in order_queries(cls, segment):
            yield f"{table}.{name}", table, exercises, sparql, check
    yield ("orders_wide.sum_m00", "orders_wide", "one column of sixty",
           "SELECT (SUM(?m) AS ?s) WHERE { ?o a ex:WideOrder ; ex:m00 ?m }",
           lambda rows, answers: abs(float(rows[0]["s"]) - float(answers["sum_m00"][0][0]))
           <= 1e-6 * abs(float(answers["sum_m00"][0][0])))
    yield ("orders_wide.m01_under", "orders_wide", "integer filter, one column of sixty",
           "SELECT (COUNT(?o) AS ?n) WHERE { ?o a ex:WideOrder ; ex:m01 ?m FILTER(?m < 100) }",
           lambda rows, answers: int(rows[0]["n"]) == int(answers["count_m01_under_100"][0][0]))
    yield ("customers.one", "customers", "bound subject",
           "SELECT ?n ?c WHERE { <http://example.org/perf/customer/424242> ex:name ?n ; ex:country ?c }",
           lambda rows, answers: [(r["n"], r["c"]) for r in rows] == [(a[1], a[2]) for a in answers["one_customer"]])


def run(server, source, sparql):
    """The query's rows, each a variable-to-value mapping, and its wall time in seconds."""
    body = (PREFIX + sparql.replace(" WHERE ", f" FROM <{source}> WHERE ", 1)).encode()
    request = urllib.request.Request(
        f"{server}/v1/fluree/query", data=body,
        headers={"Content-Type": "application/sparql-query", "Accept": "application/sparql-results+json"})
    started = time.perf_counter()
    with urllib.request.urlopen(request, timeout=3600) as response:
        result = json.load(response)
    elapsed = time.perf_counter() - started
    rows = [{name: term["value"] for name, term in binding.items()}
            for binding in result["results"]["bindings"]]
    return rows, elapsed


class ScanLog:
    """The scans a server logged, summed over those since the last look."""

    FIELD = re.compile(r"\b(row_groups|rows_decoded|rows_passed_on|bytes_from_source|bytes_from_disk)=(\d+)")
    # A log written to a file may still carry the terminal's colours.
    COLOUR = re.compile(r"\x1b\[[0-9;]*m")

    def __init__(self, path):
        self.log = open(path, errors="replace")
        self.log.seek(0, 2)

    def since_last(self):
        # A scan logs as its last reader lets go, which may be just after the answer.
        read, waited = {}, 0.0
        while True:
            for line in self.log.readlines():
                if "Delta table scan finished" in line:
                    for field, count in self.FIELD.findall(self.COLOUR.sub("", line)):
                        read[field] = read.get(field, 0) + int(count)
            if read or waited >= 1.0:
                return read
            time.sleep(0.05)
            waited += 0.05


def scan_columns(read):
    if not read:
        return f"{'':>7} {'':>11} {'':>9}"
    return (f"{read.get('row_groups', 0):>7} {read.get('rows_passed_on', 0):>11} "
            f"{read.get('bytes_from_source', 0) / 1e6:>7.1f}MB")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--server", default="http://127.0.0.1:8090")
    parser.add_argument("--source", default="perf:main")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--only", nargs="*", help="run only queries whose name contains one of these")
    parser.add_argument("--json", help="also write the results to this file")
    parser.add_argument("--log", help="the server's log file, to report what each run's scans read")
    args = parser.parse_args()
    with open(args.manifest) as handle:
        tables = json.load(handle)["tables"]

    scan_log = ScanLog(args.log) if args.log else None
    results, failed = [], 0
    read = f" {'groups':>7} {'to engine':>11} {'fetched':>9}" if scan_log else ""
    print(f"{'query':<40} {'first':>9}{read} {'best':>9}{read}  ok  exercises")
    for name, table, exercises, sparql, check in queries():
        if args.only and not any(part in name for part in args.only):
            continue
        times, verdict, pages, reads = [], "-", [], []
        try:
            for _ in range(max(args.runs, 1)):
                rows, elapsed = run(args.server, args.source, sparql)
                times.append(elapsed)
                pages.append(rows)
                if scan_log:
                    reads.append(scan_log.since_last())
                # One wrong answer fails the query, whichever run gave it.
                if not isinstance(check, Page) and verdict != "NO":
                    verdict = "yes" if check(rows, tables[table]["answers"]) else "NO"
            if isinstance(check, Page):
                after, _ = run(args.server, args.source, check.after(sparql))
                verdict = "yes" if check.holds(pages, after) else "NO"
                if scan_log:
                    # Not a timed run: its scans are not the next query's.
                    scan_log.since_last()
        except (urllib.error.HTTPError, urllib.error.URLError, KeyError, IndexError, ValueError) as error:
            detail = error.read().decode(errors="replace")[:300] if isinstance(error, urllib.error.HTTPError) else ""
            verdict = f"ERROR {error} {detail}".strip()
        failed += verdict not in ("yes", "-")
        first = f"{times[0] * 1000:.0f}ms" if times else ""
        fastest = min(range(1, len(times)), key=times.__getitem__) if len(times) > 1 else None
        best = f"{times[fastest] * 1000:.0f}ms" if fastest else ""
        first_read = " " + scan_columns(reads[0] if reads else None) if scan_log else ""
        best_read = " " + scan_columns(reads[fastest] if fastest and len(reads) > fastest else None) if scan_log else ""
        print(f"{name:<40} {first:>9}{first_read} {best:>9}{best_read}  {verdict:<3} {exercises}", flush=True)
        result = {"query": name, "exercises": exercises, "seconds": times, "ok": verdict}
        if scan_log:
            result["scans"] = reads
        results.append(result)
    if args.json:
        with open(args.json, "w") as handle:
            json.dump(results, handle, indent=2)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
