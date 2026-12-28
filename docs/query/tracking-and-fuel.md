# Tracking and Fuel Limits

Fluree provides query tracking and fuel limits to monitor and control query execution, ensuring system stability and performance.

## Query Tracking

Query tracking provides visibility into query execution, helping you understand query behavior and performance.

### Enable Tracking

Enable tracking via the `opts` object. Use `"meta": true` to enable all tracking, or selectively enable specific metrics:

```json
{
  "@context": { "ex": "http://example.org/ns/" },
  "select": ["?name"],
  "where": [
    { "@id": "?person", "ex:name": "?name" }
  ],
  "opts": { "meta": true }
}
```

Or enable specific metrics:

```json
{
  "opts": {
    "meta": {
      "time": true,
      "fuel": true,
      "policy": true
    }
  }
}
```

### Tracked Information

Tracking provides:
- **time**: Query execution duration (formatted as "12.34ms")
- **fuel**: Total cost as a decimal value (rounded to 3 places)
- **policy**: Policy evaluation statistics (`{policy-id: {executed: N, allowed: M}}`)
- **policy_enforcement**: Whether policy governed the request at all (`{enforced, denies_all_data}`), present only when it did
- **sql**: The statements the [SQL pushdown lane](../graph-sources/sql.md#the-pushdown-lane-one-statement-per-block) sent to SQL graph sources, in order, as `[{"source": "<graph source id>", "sql": "<statement>"}]`; absent when no block was pushed down

`policy` and `policy_enforcement` are not only performance statistics — they
are the authorization-visibility signal. Policy filtering is otherwise
invisible: a filtered query returns HTTP 200 with the disallowed flakes simply
absent.

`policy` alone cannot carry that signal, because a policy is counted only once
it actually executes. An empty map therefore means one of three different
things: no policy context was built (an anonymous request), a policy context
was built but grants nothing so every flake is denied before any policy runs,
or the query touched only flakes no policy targets. `policy_enforcement`
separates them — it is absent for the first, `denies_all_data: true` for the
second, and `denies_all_data: false` for the third.

Both `policy_enforcement` fields are settled before execution and never depend
on the data the query reads or on the query itself — they are constant for a
given caller and ledger. See
[Detecting that policy was applied](../security/policy-in-queries.md#detecting-that-policy-was-applied)
for how to read them against an empty result set.

## Fuel Limits

Fuel limits control resource consumption, preventing runaway queries from consuming excessive resources.

### What Is Fuel?

Fuel is a decimal measure of query/transaction cost. Internally it is accumulated as **micro-fuel** (1 fuel = 1000 micro-fuel) and reported back rounded to 3 decimal places. Costs reflect actual work — primarily I/O — rather than output cardinality.

Cost ladder (per event):

| Event | Cost (fuel) |
|---|---|
| Query floor (once per query, charged at entry before parsing) | 1.000 |
| Index leaflet touched (per scan batch, regardless of cache state) | 0.010 |
| Forward-dict touch (per dict-backed value resolved during result materialization) | 0.010 |
| History-scan leaflet base (per leaflet; per-row costs below add on top) | 0.010 |
| Flake returned from a `db.range` call (e.g. SHACL graph reads, graph crawl) | 0.001 |
| Row emitted by a binary index scan (per row, charged per batch at the scan boundary) | 0.001 |
| Row joined through a `VALUES` clause (per input row, charged per batch) | 0.001 |
| Row returned by a batched subject probe / SPOT star walk (charged in the primitive, so property-join and nested-loop-join callers pay alike) | 0.001 |
| Row matched by a nested-loop join's own leaflet scan (subject-driven and object-driven lanes) | 0.001 |
| Overlay/novelty row materialized | 0.001 |
| Edge a property path reads while traversing, and row a property path emits | 0.001 each |
| History row scanned (base + in-range sidecar rows) | 0.001 |
| R2RML row emitted (Iceberg/Parquet) | 0.001 |
| Transaction commit baseline (once per commit, including each bulk-import chunk) | 10.000 |
| Staged flake (per flake in a transaction or bulk-import chunk) | 0.001 |
| Indexer CAS write (per successful `ContentStore::put` / `put_with_id` made by an index build) | 1.000 |
| Re-encoded leaflet inside an FLI3 leaf write (passthrough leaflets are not charged) | 1.000 |
| `REGEX` / `REPLACE` evaluation | 0.001 |
| Hash function (`MD5`, `SHA1`, `SHA256`, `SHA384`, `SHA512`) | 0.001 |
| `UUID` / `STRUUID` | 0.001 |
| `geof:distance` | 0.001 |
| Vector similarity (`DotProduct`, `CosineSimilarity`, `EuclideanDistance`) | 0.002 |
| `Fulltext` (per-row BM25 scoring) | 0.005 |
| Fact processed by an OWL 2 RL round, when the query materializes (a query served from the reasoning cache does not pay it) | 0.001 |

Cheap operations (comparisons, arithmetic, type checks, simple string ops, datetime extraction, etc.) cost zero — instrumentation overhead would dwarf the actual cost.

The **query floor** guarantees every fuel-tracked query reports at least `1.000` fuel: a query touching no persisted data still costs the floor, and a query that errors during parsing/planning still reports it. I/O "touches" cost `0.010` each and emitted rows `0.001` each, so a scan-dominated query reports roughly `1.000 + 0.001 × rows emitted + 0.010 × (leaflet/dict touches)`. Rows the encoded prefilters drop *inside* the cursor are never emitted and are not charged — their per-row cost is nanoseconds, and the leaflet touch already prices the I/O. Row charges are applied once per batch at existing cancellation boundaries, never per iteration inside fused merge loops (hot-loop purity). The fuel schedule above is defined in one place — `crates/fluree-db-core/src/tracking.rs` (`tracking::schedule`).

#### Graph-crawl projection: materialization fuel scales with selected predicates

When a JSON-LD query's projection lists explicit forward predicates (e.g. `select: {"?x": ["@id", "ex:a", "ex:b"]}`), the range provider receives a predicate allow-list via `RangeOptions::predicate_filter` and drops base flakes for non-listed predicates **before** decoding the object value, resolving the subject Sid, or charging dict-touch fuel.

What this changes:
- **Per-flake (`0.001`), subject-resolve, object-decode, and dict-touch (`0.010`) fuel** all scale with the number of selected predicates rather than the subject's total predicate count.

What this does **not** change:
- **Index leaflet touches (`0.010` each)** still scale with the cursor's scanned subject range. For K ≥ 2 the cursor opens `SPOT(s,*,*)` and pays one `INDEX_TOUCH` per leaflet batch returned, the same as a full crawl over the subject — the filter narrows which rows get *materialized*, not how many leaflets get *read*. For K = 1 the cursor opens `SPOT(s,p,*)` directly via `RangeMatch::subject_predicate`, which narrows the leaflet key-range to the `(s, p)` prefix — same `INDEX_TOUCH` count for small subjects (one batch either way), strictly fewer touches for subjects whose flakes span multiple batches.

Wildcard projections (`select: {"?x": ["*"]}`) take the unchanged decode-everything path — every flake on the subject is materialized and charged. Refinements on a wildcard level (e.g. `{"ex:friend": ["*"]}` inside a `["*", ...]` selection) keep the parent level wildcard; only the explicit-list form opts into the filter.

Explicit projections with no forward predicates (e.g. `["@id"]` or reverse-only) skip the forward SPOT scan entirely — no cursor, no `INDEX_TOUCH`. `@id` is derived from the subject Sid and reverse properties go through a dedicated POST scan.

The overlay path also honors the filter, so per-subject hydration over a ledger with uncommitted novelty pays only for retracts / asserts on predicates the projection cares about. Novelty-only predicates (no persisted p_id yet) are honored too: the row-loop allow-set is extended with ephemeral p_ids the overlay translator assigned for any selected predicate Sid.

### Indexing Fuel

Indexer CAS writes are billed through a `MeteredContentStore` wrapper that the build entry points install around the caller-supplied content store. Every successful `ContentStore::put` / `put_with_id` charges the base **1.000 fuel** rate — including index leaves, branch manifests, root manifests, dict packs / reverse-tree nodes, history sidecars, garbage records, stats sketches, and (incremental) spatial / fulltext arenas. The lower-level `Storage::content_write_bytes` is **not** currently wrapped; the only indexer code path that uses it is the dead-code spatial rebuild helper. If that path is wired up, add a storage-level wrapper first (or migrate it to `ContentStore::put`).

FLI3 leaf writes carry an additional per-leaflet charge of **1.000 fuel per re-encoded leaflet**. Passthrough leaflets (byte-copies carried forward from a prior leaf during an incremental update) are **not** charged because no zstd encoding work was performed — so a 100-leaflet leaf where only two leaflets were touched by novelty bills `1 + 2 = 3` fuel, not `1 + 100`. The two FLI3 leaf upload sites (`build::upload::upload_indexes_to_cas` for full rebuild, `build::incremental::upload_leaf_blobs` for incremental) compute the count from `LeafInfo::re_encoded_leaflet_count`.

Indexing fuel is **measurement only**: indexer trackers are no-limit. A partial index is worse than a slow one, so the indexer never aborts mid-build on a fuel limit. The plain public entry points (`build_index_for_record`, `rebuild_index_from_commits`) pass a disabled tracker and report `fuel: None`. The `*_with_tracker` variants wrap the store, propagate a fuel-enabled tracker, and stamp the final tally on `IndexResult::fuel` — `Some(0.0)` for an already-current build, `Some(N)` for one that did real work.

Where fuel surfaces depends on who initiated the build:

- **`/reindex` (standalone, user-triggered):** the API creates a per-request fuel tracker, returns `ReindexResponse.fuel`. CLI prints `Fuel: N.NNN`.
- **`trigger_index` (standalone, waits for background completion):** the orchestrator creates a per-build tracker; `TriggerIndexResult.fuel` carries the result. **Coalesced trigger callers** all receive the fuel of the single build that satisfied them.
- **Background indexer (no caller waiting):** the orchestrator still creates a per-build tracker and logs the tally on the completion `info!` line (`fuel = ...`), but does not return it anywhere.
- **Combined transactor + post-commit indexing (`maybe_refresh_after_commit` / `require_refresh_before_commit`):** measured with a per-build tracker and logged on the completion line; intentionally **not** attributed to the transaction's tracking response.

`IndexOutcome::Completed` carries `fuel: Option<f64>` so `wait()` callers and waiter handles see the same value. Already-satisfied early-returns (waiter satisfied by a previously-published index) report `Some(0.0)` so callers can distinguish "no work" from "not tracked".

### Setting Fuel Limits

Set fuel limits via `opts.max-fuel` (decimal allowed). Setting a fuel limit implicitly enables fuel tracking:

```json
{
  "@context": { "ex": "http://example.org/ns/" },
  "select": ["?name"],
  "where": [
    { "@id": "?person", "ex:name": "?name" }
  ],
  "opts": { "max-fuel": 10000 }
}
```

You can also use `"maxFuel"` or `"max_fuel"` as alternative key names. The HTTP equivalent is the `fluree-max-fuel` header. A SPARQL request names both in its text as `# PRAGMA max-fuel: 1000` and `# PRAGMA meta: true` (or `meta: fuel, time`); see [Request options](sparql.md#request-options--pragma). A pragma's `max-fuel` can lower the header's limit but never raise it, and its `meta` adds to the tracking the `fluree-track-*` headers request but cannot switch it off.

Because the `1.000` query floor is charged before execution and counts toward the limit, `max-fuel` must leave room for it:

- `max-fuel: 1` permits exactly the floor — a query that needs even one persisted touch is rejected.
- `max-fuel: 1.01` permits the floor plus one persisted touch.
- `max-fuel` below `1.0` (e.g. `0.5`) is rejected up front, before parsing.

### Fuel Limit Behavior

When fuel limit is exceeded:
- Query execution stops
- Error returned to client
- Partial results not returned

## Response Format

When tracking is enabled, the response includes tracking information as top-level siblings:

```json
{
  "status": 200,
  "result": [...],
  "time": "12.34ms",
  "fuel": 42.317,
  "policy": {
    "http://example.org/myPolicy": {
      "executed": 10,
      "allowed": 8
    }
  },
  "policy_enforcement": {
    "enforced": true,
    "denies_all_data": false
  }
}
```

The `fuel` value is decimal with up to 3 places of precision. The HTTP `x-fdb-fuel` response header carries the same value.

`policy_enforcement` is present only when a non-root policy context governed
the request; a request with no policy inputs omits it entirely. It also rides
the `x-fdb-policy-enforcement` response header as plain JSON (alongside
`x-fdb-policy`, which carries the counters base64-encoded), so formats without
a JSON body — CSV, TSV, SPARQL Results XML — can still read it.

When a reasoning mode ran (e.g. `"reasoning": "owl2rl"`), tracked responses
also include a top-level `reasoning` block describing the OWL2-RL
materialization — most importantly whether it was **capped** (hit its budget
before reaching fixpoint, meaning results may be missing entailments):

```json
{
  "status": 200,
  "result": [...],
  "reasoning": {
    "capped": false,
    "derived_facts": 47213,
    "iterations": 4,
    "duration_ms": 380
  }
}
```

The same JSON rides the `x-fdb-reasoning` response header. Under a non-root
view policy the block holds only `capped`, `duration_ms`, `rule_set` and
`data`; see
[Reasoning — materialization budget](reasoning.md#materialization-budget) for
budget configuration and what the block leaves out.

### Text formats

CSV, TSV, SPARQL Results XML and the graph text formats (Turtle, N-Triples,
RDF/XML, TriG, N-Quads) have no JSON body to wrap a tally in. A tracked request
for one (tracking asked for by `fluree-track-*` / `fluree-max-fuel` headers, a
`# PRAGMA meta` / `max-fuel`, or a JSON-LD query's `opts.meta` / `opts.max-fuel`)
is answered with the body the untracked request gets, byte for byte, and the
tally in the [tracking headers](../api/headers.md#tracking-headers) alone:
`x-fdb-time`, `x-fdb-fuel`, `x-fdb-policy`, `x-fdb-policy-enforcement` and
`x-fdb-reasoning`. Read `capped` from `x-fdb-reasoning` to tell an answer a
reasoning budget cut short from a complete one:

```bash
curl -i -X POST http://localhost:8090/v1/fluree/query/mydb:main \
  -H 'Content-Type: application/sparql-query' \
  -H 'Accept: text/csv' \
  -H 'fluree-track-meta: true' \
  --data-binary $'# PRAGMA reasoning: datalog\n# PRAGMA reasoning-max-facts: 1\nPREFIX ex: <http://example.org/>\nSELECT ?n WHERE { ?p a ex:HighEarner ; ex:name ?n }'
```

```http
HTTP/1.1 200 OK
content-type: text/csv; charset=utf-8
x-fdb-time: 2.41ms
x-fdb-fuel: 1.016
x-fdb-reasoning: {"capped":true,"capped_reason":"facts",...}

n
...
```

A text format is served tracked wherever it is served untracked: on the
ledger-scoped query route (SPARQL, including its `FROM` and identity-scoped
lanes, and JSON-LD), JSON-LD on the connection route, the SPARQL protocol
`GET`, and the [Graph Store](../api/graph-store.md) `GET`. A route that does not
offer a format (CSV/TSV for a SPARQL dataset clause; CSV/TSV and SPARQL
Results XML for an identity-scoped SPARQL query; CSV/TSV for a JSON-LD history,
dataset, identity-scoped or graph-source query; any text format for
connection-scoped SPARQL) refuses it with the same `406` whether the request is
tracked or not. Under a non-root view policy the
`x-fdb-reasoning` header is the trimmed block described above.

From Rust, `execute_tracked_string()` on a query builder returns the same text
as `execute_formatted_string()` with the `TrackingTally` beside it; see
[Output Formats](output-formats.md#text-formats-tracked).

The [streaming endpoint](../api/streaming-query.md) writes NDJSON only; its
`end` record carries `fuel`, `time`, `policy_enforcement` and, when a reasoning
mode ran, the same `reasoning` block (trimmed the same way under a view
policy).

Tracked transaction responses (`/insert`, `/upsert`, `/update`, including Turtle/TriG, and SPARQL UPDATE when tracking headers or pragmas are used) expose the same top-level `time`, `fuel`, and `policy` fields when present, alongside the transaction receipt fields.

## Best Practices

### Tracking

1. **Enable for Debugging**: Use `"opts": {"meta": true}` to debug slow queries
2. **Monitor Performance**: Track query performance over time
3. **Identify Bottlenecks**: Use tracking to identify performance bottlenecks

### Fuel Limits

1. **Set Appropriate Limits**: Set fuel limits based on expected query complexity
2. **Monitor Fuel Usage**: Track fuel usage to optimize queries
3. **Prevent Runaway Queries**: Use fuel limits to prevent resource exhaustion

## Related Documentation

- [JSON-LD Query](jsonld-query.md): JSON-LD Query syntax
- [SPARQL](sparql.md): SPARQL syntax
- [Explain Plans](explain.md): Query execution plans
