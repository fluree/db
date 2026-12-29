# Configuration

Fluree server is configured via a configuration file, command-line flags, and environment variables.

Run the server with `fluree server run` (foreground) or `fluree server start` (background).
Both need a Fluree project directory: a `.fluree/` found by walking up from the working
directory (create one with `fluree init`), or the directory holding the file given to `--config`.
The exception is `run --memory` ([Memory Storage](#memory-storage)), which needs none.
`run` takes `--listen-addr`, `--storage-path`, `--connection-config`, `--memory`, `--log-level`,
`--bolt-listen-addr`, `--bolt-default-db`, `--profile`, and the CLI's `--config <file>`
directly. Every other server flag in this document is passed through after `--`:

```bash
fluree server run --storage-path /var/lib/fluree -- --cache-max-mb 4096 --indexing-enabled
```

## Configuration Methods

### Configuration File (TOML, JSON, or JSON-LD)

The server reads configuration from `.fluree/config.toml` (or `.fluree/config.jsonld`) — the same file used by the Fluree CLI. Server settings live under the `[server]` section (or `"server"` key in JSON/JSON-LD). The server walks up from the current working directory looking for `.fluree/config.toml` or `.fluree/config.jsonld`, falling back to the global Fluree **config** directory (`$FLUREE_HOME`, or the platform config directory — see table below).

#### Global Directory Layout

When `$FLUREE_HOME` is set, both config and data share that single directory. When it is not set, the platform's config and data directories are used:

| Content                     | Linux                   | macOS                                  | Windows                 |
| --------------------------- | ----------------------- | -------------------------------------- | ----------------------- |
| Config (`config.toml`)      | `~/.config/fluree`      | `~/Library/Application Support/fluree` | `%LOCALAPPDATA%\fluree` |
| Data (`storage/`, `active`) | `~/.local/share/fluree` | `~/Library/Application Support/fluree` | `%LOCALAPPDATA%\fluree` |

On Linux, config and data directories are separated per the XDG Base Directory specification. On macOS and Windows both resolve to the same directory. When directories are split, `fluree init --global` writes an absolute `storage_path` into `config.toml` so the server can locate the data directory regardless of working directory.

```bash
# Use default config file discovery
fluree server run

# Override config file path
fluree server run --config /etc/fluree/config.toml

# Activate a profile
fluree server run --profile prod
```

Example `config.toml`:

```toml
[server]
listen_addr = "0.0.0.0:8090"
storage_path = "/var/lib/fluree"
log_level = "info"
query_timeout_ms = 900000  # 15 minutes; set to 0 to disable
query_min_t_timeout_ms = 5000
# max_response_bytes = 104857600  # largest buffered query answer, in bytes; unset or 0: no limit
# multi_query_max_response_bytes = 67108864  # largest multi-query response, in bytes; 0: no limit
graphql_max_depth = 15         # GraphQL nesting depth; 0 disables
graphql_max_complexity = 1000  # GraphQL fields per document; 0 disables
# cache_max_mb = 4096  # global in-memory cache budget (MB); default: tiered by RAM (<4GB: 30%, 4-8GB: 40%, >=8GB: 35%)
# cache_dictionary_max_mb = 2048  # encrypted storage: part of cache_max_mb for whole dictionary packs, given back if unusable; default: 60%
# disk_cache_max_mb = 20480  # global on-disk cache budget (MB), shared across object storage, Iceberg and Delta; default: auto-detect; 0 disables
# query_result_cache_max_mb = 200  # opted-in query answers (MB), in addition to cache_max_mb; default: 10% of cache_max_mb; 0 disables
# iceberg_local_roots = "/data/warehouse:/srv/lake"  # allow catalog-less Iceberg tables under these dirs; default: unset (local-filesystem tables disabled)

[server.query_refresh]
enabled = false
ttl_ms = 1000

[server.indexing]
enabled = true
reindex_min_bytes = 100
# reindex_max_bytes defaults to 20% of system RAM; override only if needed:
# reindex_max_bytes = 536870912  # 512 MB

[server.auth.data]
mode = "required"
trusted_issuers = ["did:key:z6Mk..."]
```

JSON is also supported (detected by `.json` file extension):

```json
{
  "server": {
    "listen_addr": "0.0.0.0:8090",
    "storage_path": "/var/lib/fluree",
    "indexing": { "enabled": true }
  }
}
```

#### JSON-LD Format

JSON-LD config files (`.jsonld` extension) add a `@context` that maps config keys to the Fluree config vocabulary (`https://ns.flur.ee/config#`), making the file valid JSON-LD. Generate one with:

```bash
fluree init --format jsonld
```

Example `.fluree/config.jsonld`:

```json
{
  "@context": {
    "@vocab": "https://ns.flur.ee/config#"
  },
  "_comment": "Fluree Configuration — JSON-LD format.",
  "server": {
    "listen_addr": "0.0.0.0:8090",
    "storage_path": ".fluree/storage",
    "log_level": "info",
    "indexing": {
      "enabled": true,
      "reindex_min_bytes": 100
    }
  },
  "profiles": {
    "prod": {
      "server": {
        "log_level": "warn"
      }
    }
  }
}
```

The `@context` is validated at load time (using the JSON-LD parser) but does not affect config value resolution — `serde` ignores unknown keys like `@context` and `_comment`. If both `config.toml` and `config.jsonld` exist in the same directory, TOML takes precedence and a warning is logged.

### Profiles

Profiles allow environment-specific overrides. Define them in `[profiles.<name>.server]` and activate with `--profile <name>`:

```toml
[server]
log_level = "info"

[profiles.dev.server]
log_level = "debug"

[profiles.prod.server]
log_level = "warn"
[profiles.prod.server.indexing]
enabled = true
[profiles.prod.server.auth.data]
mode = "required"
```

Profile values are deep-merged onto `[server]` — only the fields present in the profile are overridden.

### Command-Line Flags

```bash
fluree server run \
  --listen-addr 0.0.0.0:8090 \
  --storage-path /var/lib/fluree \
  --log-level info
```

### Environment Variables

All CLI flags have corresponding environment variables with `FLUREE_` prefix:

```bash
export FLUREE_LISTEN_ADDR=0.0.0.0:8090
export FLUREE_STORAGE_PATH=/var/lib/fluree
export FLUREE_LOG_LEVEL=info

fluree server run
```

A few operational knobs are environment-only (no CLI flag):

| Variable | Default | Purpose |
|----------|---------|---------|
| `FLUREE_REASONING_MAX_FACTS` | 1,000,000 | Server-wide default OWL2-RL materialization budget (max derived facts). Overridden per ledger by `f:reasoningMaxFacts` and per query by `"reasoningBudget"`; see [Reasoning](../query/reasoning.md#materialization-budget). |
| `FLUREE_REASONING_MAX_SECONDS` | 30 | Server-wide default OWL2-RL materialization budget (wall-clock seconds). Same override chain as above. |
| `FLUREE_REASONING_MAX_MEMORY_MB` | derived from the fact budget | Server-wide default materialization budget: the most megabytes a reasoning result may hold, counting its derived facts and the join translations kept with it (see [Memory a cached result holds](../query/reasoning.md#memory-a-cached-result-holds)). Unset, it is derived from the effective fact budget so the fact cap binds first; set it to bound memory directly. Overridden per ledger by `f:reasoningMaxMemoryMb` and per query by `"reasoningBudget"`. |
| `FLUREE_CYPHER_ALLOW_FULL_SCAN` | off | Allow bare Cypher `MATCH (n)` (no label/property/relationship constraint) to run as a whole-graph distinct-subject scan. Off by default — intended for benchmarks and ad-hoc exploration, not production queries. |
| `FLUREE_MAX_GRAPH_SCAN_FLAKES` | 10,000,000 | Memory backstop for whole-graph transactions (graph sync, `CLEAR`, `COPY`, `MOVE`; `DROP` reads nothing and is not limited). Staging materializes the target graph's currently-asserted flakes, so peak memory scales with the graph, not the delta; the scan stops and the transaction fails with a clear resource-limit error once it passes this many flakes. `0` disables. Read per operation, not cached. The streaming-diff follow-up that removes the materialization is [#1691](https://github.com/fluree/db/issues/1691). |
| `FLUREE_PATH_MAX_VISITED` | 1,000,000 | Visited-node cap for path traversals (variable-length paths, `shortestPath`) — a runaway-closure backstop. Traversals that exceed it fail with a clear resource-limit error; raise for graphs whose legitimate closures are larger (the cap also bounds per-query traversal memory). Read once at startup. |
| `FLUREE_CYPHER_AST_CACHE` | 512 | Capacity (entries) of the process-wide Cypher parsed-AST cache, keyed on statement text. Repeated statements (parameterized workloads, benchmark loops) skip re-parsing; parameters are substituted into a per-request clone. `0` disables the cache. Read once at startup. |
| `FLUREE_STORAGE_ALLOW_UNLOCKED` | off | Open a file storage directory on a filesystem that cannot lock it (some network and FUSE mounts). Unset, such a directory fails to open; set, nothing stops a second process from opening it too. See [One process per directory](storage.md#one-process-per-directory). |
| `FLUREE_STORAGE_LOCK_WAIT_SECS` | 30 | How long a CLI command waits for a file storage directory another process holds before failing; `0` fails at once. A directory a running server holds is refused at once regardless. See [One process per directory](storage.md#one-process-per-directory). |
| `FLUREE_STORAGE_FSYNC` | on | Filesystem syncing is enabled by default so acknowledged commits survive power loss. Set to `0` (also `false`, `off`, or `no`) before starting Fluree to turn it off; a power loss or kernel panic can then lose acknowledged commits. Set to `1` to turn it back on. Overrides the storage node's `durability` setting. Applies only to local file storage; Raft log flushing is independent. See [Storage durability](storage.md#durability). |
| `FLUREE_MMAP_MIN_BYTES` | 65,536 | Local blobs (file storage, the disk cache) larger than this many bytes are memory-mapped; smaller ones are read into the heap. Every mapping counts against the kernel's `vm.max_map_count` (65,530 by default) however much memory is free, and most dictionary packs are a few KiB, so mapping them all can exhaust it. `0` maps every blob. Read once at startup. |

### Precedence

Configuration precedence (highest to lowest):

1. Command-line flags
2. Environment variables
3. Profile overrides (`[profiles.<name>.server]`)
4. Config file (`[server]`)
5. Built-in defaults

### Error Handling

If `--config` (or the `FLUREE_CONFIG` env var) or `--profile` is specified and the configuration cannot be loaded (file not found, parse error, missing profile), the server **exits with an error**. This prevents silent misconfiguration in production.

If the config file is auto-discovered (no explicit `--config`) and cannot be parsed, the server logs a warning and continues with CLI/env/default values only.

## Server Configuration

### Listen Address

Address and port to bind to:

| Flag            | Env Var              | Default        |
| --------------- | -------------------- | -------------- |
| `--listen-addr` | `FLUREE_LISTEN_ADDR` | `0.0.0.0:8090` |

```bash
fluree server run --listen-addr 0.0.0.0:9090
```

### Bolt Protocol Listener

The server can additionally speak the Bolt protocol (Neo4j drivers)
against the openCypher surface. The listener binds only when an address
is configured — unset = disabled. (The `bolt` build feature is on by
default; minimal builds may exclude it.)
See the [Bolt guide](../guides/bolt.md) for driver examples and the
[Bolt reference](../api/bolt.md) for protocol and value-mapping notes.

| Flag                | Env Var                   | Default    |
| ------------------- | ------------------------- | ---------- |
| `--bolt-listen-addr`| `FLUREE_BOLT_LISTEN_ADDR` | (disabled) |
| `--bolt-default-db` | `FLUREE_BOLT_DEFAULT_DB`  | (none)     |

`--bolt-default-db` names the ledger served to sessions that select no
database; drivers can select one per session (`database=` / `db`).
Authentication follows `data_auth_mode` per session, exactly like the
HTTP data plane (bearer tokens through the same verification pipeline);
see the [Bolt reference](../api/bolt.md#authentication).

```bash
fluree server run --bolt-listen-addr 0.0.0.0:7687 --bolt-default-db mydb:main
```

```toml
[server.bolt]
listen_addr = "0.0.0.0:7687"
default_db = "mydb:main"
```

### Storage Path

Path for file-based storage. If not specified, defaults to `.fluree/storage` relative to the working directory (the same location used by `fluree init`):

| Flag             | Env Var               | Default           |
| ---------------- | --------------------- | ----------------- |
| `--storage-path` | `FLUREE_STORAGE_PATH` | `.fluree/storage` |

```bash
# Explicit storage path (e.g. production)
fluree server run --storage-path /var/lib/fluree

# Default: uses .fluree/storage in the working directory
fluree server run
```

### Memory Storage

Keep all ledgers in memory; every ledger is lost when the server stops, which suits tests and
CI:

| Flag       | Env Var                 | Default |
| ---------- | ----------------------- | ------- |
| `--memory` | `FLUREE_MEMORY_STORAGE` | `false` |

```bash
fluree server run --memory
```

`fluree server run --memory` needs no `.fluree/` directory and writes nothing to the directory it
runs in, including `server.meta.json`, so CLI auto-routing does not see it. As in every storage
mode, index builds use the system temp directory for scratch and cache
files. `fluree server start` does not run in memory mode. There is no config file setting for it.

`--memory` cannot be combined with `--storage-path` or `--connection-config`. It replaces a
storage path or connection config set in the environment, a profile, or the config file.
`FLUREE_MEMORY_STORAGE=true` does the same, except that a `--storage-path` or
`--connection-config` flag beats it. When memory storage replaces a configured storage path or
connection config, the server logs a warning at startup naming what it replaced, since that
data is not being read and nothing written is kept.

A query peer (`--server-role peer`) and a Raft node refuse `--memory`: a peer reads the
transaction server's storage, and a Raft log outlives the process that holds the data it refers to.

### Connection Configuration (S3, DynamoDB, etc.)

For storage backends beyond local files — S3, DynamoDB nameservice, split commit/index storage, encryption — use a JSON-LD connection config file:

| Flag                  | Env Var                    | Default |
| --------------------- | -------------------------- | ------- |
| `--connection-config` | `FLUREE_CONNECTION_CONFIG`  | None    |

When set, the server builds its storage and nameservice from the connection config file instead of using `--storage-path`. The file uses the same JSON-LD format as the [Fluree API connection config](../reference/connection-config-jsonld.md).

```bash
# S3 + DynamoDB via connection config
fluree server run --connection-config /etc/fluree/connection.jsonld

# Or via environment variable
FLUREE_CONNECTION_CONFIG=/etc/fluree/connection.jsonld fluree server run
```

Example connection config (`connection.jsonld`):

```json
{
  "@context": {
    "@base": "https://ns.flur.ee/config/connection/",
    "@vocab": "https://ns.flur.ee/system#"
  },
  "@graph": [
    {
      "@id": "commitStorage",
      "@type": "Storage",
      "s3Bucket": "fluree-commits",
      "s3Prefix": "fluree-data/"
    },
    {
      "@id": "indexStorage",
      "@type": "Storage",
      "s3Bucket": "fluree-indexes--use1-az4--x-s3"
    },
    {
      "@id": "publisher",
      "@type": "Publisher",
      "dynamodbTable": "fluree-nameservice",
      "dynamodbRegion": "us-east-1"
    },
    {
      "@id": "conn",
      "@type": "Connection",
      "commitStorage": { "@id": "commitStorage" },
      "indexStorage": { "@id": "indexStorage" },
      "primaryPublisher": { "@id": "publisher" }
    }
  ]
}
```

**Behavior notes:**

- `--connection-config` and `--storage-path` are mutually exclusive. If both are set, `--connection-config` takes precedence (a warning is logged).
- Server-level settings (`--cache-max-mb`, `--indexing-enabled`, `--reindex-min-bytes`, `--reindex-max-bytes`) override any equivalent values from the connection config.
- `--indexing-enabled` defaults to `true`. Set `--indexing-enabled=false` (or `FLUREE_INDEXING_ENABLED=false`, or `[server.indexing] enabled = false`) only when a separate peer/indexer process owns index maintenance for the same storage. File storage is not shared that way: the server locks its directory ([One process per directory](storage.md#one-process-per-directory)). A Raft cluster member refuses to start with it: each member indexes the branches it owns ([Raft clusters](raft-clusters.md#indexing)).
- AWS credentials and region are resolved via the standard AWS SDK chain (env vars, instance profile, `~/.aws/config`, etc.) — they are not part of the connection config.
- The connection config can use `envVar` indirection for sensitive fields like S3 bucket names or encryption keys (see [ConfigurationValue](../reference/connection-config-jsonld.md#configurationvalue-env-var-indirection)).

**Config file equivalent:**

```toml
[server]
connection_config = "/etc/fluree/connection.jsonld"
```

#### Capabilities by Backend

Not all nameservice backends support all features. The server checks capabilities at runtime:

| Feature                 | File (local)   | DynamoDB       | Storage-backed |
| ----------------------- | -------------- | -------------- | -------------- |
| Query / transact        | Yes            | Yes            | Yes            |
| Event subscriptions     | Yes            | No             | No             |
| Default context (read)  | Yes            | Yes            | Yes            |
| Default context (write) | Yes            | Yes            | No             |

If a capability is not available, the server returns an appropriate error (e.g., 501 for event subscriptions with DynamoDB).

### CORS

Enable Cross-Origin Resource Sharing:

| Flag             | Env Var               | Default |
| ---------------- | --------------------- | ------- |
| `--cors-enabled` | `FLUREE_CORS_ENABLED` | `true`  |

When enabled, allows requests from any origin, with any method and any request headers. There are no per-origin allow lists; restrict CORS at a reverse proxy if needed. Disable it with `--cors-enabled=false` (or `FLUREE_CORS_ENABLED=false`, or `cors_enabled = false` in the config file).

### Outbound HTTPS Certificate Trust

The CLI and server's reqwest-based HTTP clients use Rustls with platform
certificate verification (reqwest 0.13). This includes catalog and OAuth requests,
remote HTTP connections, and OTLP HTTP exports. Internal certificate authorities
must be trusted by the operating system or container running Fluree. Ensure
minimal Linux images include CA certificates, and verify enterprise CA settings
when upgrading from the previous bundled-root configuration.

AWS SDK storage connections configure their TLS transport separately. See the
[reqwest migration notes](https://github.com/seanmonstar/reqwest/blob/master/CHANGELOG.md#v0130)
for the underlying certificate-verification change.

### Body Limit

Maximum request body size in bytes:

| Flag           | Env Var             | Default           |
| -------------- | ------------------- | ----------------- |
| `--body-limit` | `FLUREE_BODY_LIMIT` | `52428800` (50MB) |

### Query Timeout

Maximum query execution time in milliseconds. The server starts a timeout task
that signals query cancellation when the limit elapses; query execution observes
that signal at I/O boundaries — operator batch handoffs, leaflet refills in the
fused COUNT fast paths, and parallel-partition starts — never inside per-row
loops (in-loop checks measurably perturb hot-loop codegen). Cancellation
latency is bounded by one leaflet/batch of work, typically well under 10ms. Set to `0` to disable the server-side
timeout. If an HTTP client disconnects while a query is still running, the
server signals cancellation through the same cooperative handle so long-running
operators can stop at the next checkpoint.

| Flag                 | Env Var                    | Default                  |
| -------------------- | -------------------------- | ------------------------ |
| `--query-timeout-ms` | `FLUREE_QUERY_TIMEOUT_MS`  | `900000` (15 minutes)    |
| `--query-min-t-timeout-ms` | `FLUREE_QUERY_MIN_T_TIMEOUT_MS` | `5000` (5 seconds) |
| `--stream-heartbeat-ms` | `FLUREE_STREAM_HEARTBEAT_MS` | `15000` (15 seconds) |

`query_min_t_timeout_ms` caps HTTP read-after-write waits from `Fluree-Min-T`, `opts.min-t`, and numeric `@t` snapshot pins. It remains enforced even when `query_timeout_ms = 0`.

`stream_heartbeat_ms` is the keep-alive cadence for the [streaming query endpoint](../api/streaming-query.md) (`/stream/query`). Records flush at this interval during stalls so a long-running query survives a fronting proxy's idle timeout; set it below that timeout (e.g. under CloudFront/ALB's ~60s). `0` disables heartbeats.

The [GraphQL endpoint](../query/graphql.md) runs inside the same timeout and
cancellation scope, and one document's root fields share a single handle — so a
timeout or a client disconnect stops all of them, not whichever field checks
next.

### Response Size Limit

A buffered query answer (every `/query` response, whether it is JSON, TSV, CSV, SPARQL XML, a
tracked response or a graph format, and a Graph Store `GET`) is held whole in memory before it is sent, so its size is
memory the server spends on it. `max_response_bytes` caps it. Off by default.

| Flag                               | Env Var                                  | Default |
| ---------------------------------- | ---------------------------------------- | ------- |
| `--max-response-bytes`             | `FLUREE_MAX_RESPONSE_BYTES`              | Unset (no limit); `0` disables |
| `--multi-query-max-response-bytes` | `FLUREE_MULTI_QUERY_MAX_RESPONSE_BYTES`  | `67108864` (64 MiB); `0` disables |

The limit is checked while the answer is written, not after it: the answer is refused with
`400 Bad Request` and `"@type": "err:db/ResponseTooLarge"` as soon as its text passes the limit,
and nothing of it is sent. The error says how to proceed: page through the answer with `LIMIT` and
`OFFSET`, or read it from the [streaming query endpoint](../api/streaming-query.md), which this
limit does not apply to (it writes rows as they are found and never holds the answer whole).

What the limit measures is the response body: for a tracked response or a
[multi-query envelope](../api/multi-query.md) the envelope is included. `--multi-query-max-response-bytes`
is the multi-query envelope's own limit; `--max-response-bytes` applies to it as well when it is
the tighter. A sub-query whose result alone passes the limit is reported in the envelope's
`errors` as `response_too_large`; the envelope as a whole fails with the 400 above once the
results it holds pass it.

The limit counts the answer's text. The rows the query collected are held beside it while it is
written and are not counted, so size the limit below the memory you can spare. Some answers are
also built in memory before they are written, and the limit does not bound that build: graph results
(CONSTRUCT / DESCRIBE), JSON-LD hydration (`{"?s": ["*"]}`), Cypher answers, and pretty or
single-row output. The graph text formats (Turtle, N-Triples, RDF/XML, TriG, N-Quads) are the one
exception to the check being made while writing: their text is measured when it is complete.

**Memory-tight deployments.** The server's allocator keeps some of a large answer's memory after
it is sent, for reuse, so a server that serves several large answers in a row rests higher than its
working set. Measured with a 4M-row SPARQL-JSON answer in a 6 GiB container: 1.2 GiB resident
after the first answer, 3.3 GiB after the fifth (anonymous memory, one run). `MIMALLOC_PURGE_DELAY=0` in the server's
environment makes the allocator return memory at once, which brought that rest down to 0.7–1.8 GiB
and let repeated 16M-row JSON-LD answers fit, at 5–10% more time per large answer. Leave it unset
where memory is plentiful.

### GraphQL Document Limits

A GraphQL schema derived from a ledger is cyclic wherever one class references
another, so nesting depth is chosen by the caller rather than by the schema.
Root fields also resolve concurrently, which means aliases multiply whatever one
field costs. Two limits bound a document; both apply only to the GraphQL
surface.

| Flag                        | Env Var                          | Default |
| --------------------------- | -------------------------------- | ------- |
| `--graphql-max-depth`       | `FLUREE_GRAPHQL_MAX_DEPTH`       | `15`    |
| `--graphql-max-complexity`  | `FLUREE_GRAPHQL_MAX_COMPLEXITY`  | `1000`  |

`graphql_max_depth` counts field levels the way GraphQL tooling does: the root
field is level 1 and a leaf is a level of its own, so
`{ persons { knows { name } } }` is depth 3. Fragments and inline fragments are
flattened into the level that holds them and do not count. `graphql_max_complexity`
is a budget of fields per document, across every alias and fragment, which is
what bounds alias fan-out.

Both are checked before execution: a document past either limit comes back as a
`200` with an `errors` array — the GraphQL spec's shape for a refusal — having
run nothing. Set either to `0` to disable that limit, the same way
`query_timeout_ms = 0` disables the timeout.

### Query-Time Refresh

Long-running query servers can opt in to a bounded nameservice freshness check before current-head queries. When enabled, the server calls the same `Fluree::refresh()` API used by serverless query handlers, but gates the call by a per-process, per-ledger TTL so high-QPS traffic does not check DynamoDB on every request.

This is demand-driven, not a background poller: the first current-head query for a ledger after its TTL window expires pays the nameservice round-trip, and idle ledgers are not refreshed.

This is useful for split deployments where writers update a shared DynamoDB nameservice but query servers do not subscribe to a transaction server's SSE event stream.

For a hard read-after-write guarantee when the client knows the transaction `t`, send `Fluree-Min-T` (or JSON-LD `opts.min-t`) on the query request. TTL refresh bounds ordinary staleness; `min-t` waits for a specific transaction time.

| Flag | Env Var | Default | Description |
| ---- | ------- | ------- | ----------- |
| `--query-refresh-enabled` | `FLUREE_QUERY_REFRESH_ENABLED` | `false` | Enable TTL-gated nameservice refresh before current-head query execution |
| `--query-refresh-ttl-ms` | `FLUREE_QUERY_REFRESH_TTL_MS` | `1000` | Minimum interval between refresh checks for the same ledger in one server process; set `0` to check every request |

Config file equivalent:

```toml
[server.query_refresh]
enabled = true
ttl_ms = 200
```

### Log Level

Logging verbosity:

| Flag          | Env Var            | Default |
| ------------- | ------------------ | ------- |
| `--log-level` | `FLUREE_LOG_LEVEL` | `info`  |

Options: `trace`, `debug`, `info`, `warn`, `error`

### Cache Size

Global cache budget (MB):

| Flag              | Env Var              | Default                |
| ----------------- | -------------------- | ---------------------- |
| `--cache-max-mb`  | `FLUREE_CACHE_MAX_MB`| Tiered by RAM: `<4GB: 30%, 4-8GB: 40%, >=8GB: 35%`    |
| `--disk-cache-max-mb` | `FLUREE_DISK_CACHE_MAX_MB`| Auto-detect from free disk; `0` disables. Shared across object storage, Iceberg and Delta |
| `--query-result-cache-max-mb` | `FLUREE_QUERY_RESULT_CACHE_MAX_MB` | 10% of `--cache-max-mb`, in addition to it; `0` disables. Allocated only once a request opts in — see [Query Result Cache](../query/result-cache.md) |

`--query-result-cache-max-mb` is the ceiling for [cached query answers](../query/result-cache.md).
It is its own budget, on top of `--cache-max-mb`, so cached answers never take memory from the
index cache. It is a ceiling, not a reservation: nothing is allocated until a request asks for the
result cache (`Fluree-Cache: true` or `opts.cache`), and then only as answers are stored. Under a
memory limit, size for `--cache-max-mb` plus `--query-result-cache-max-mb` if clients use the
result cache. Set it to `0` to turn result caching off.

### Background Indexing

Enable background indexing and configure novelty backpressure thresholds:

| Flag                  | Env Var                    | Default   | Description                                     |
| --------------------- | -------------------------- | --------- | ----------------------------------------------- |
| `--indexing-enabled`  | `FLUREE_INDEXING_ENABLED`  | `true`    | Enable background indexing (set `false` only when an external indexer process owns this storage; refused on a Raft cluster member) |
| `--reindex-min-bytes` | `FLUREE_REINDEX_MIN_BYTES` | `100`     | Soft threshold (triggers background indexing; default ≈ reindex every commit) |
| `--reindex-max-bytes` | `FLUREE_REINDEX_MAX_BYTES` | 20% of system RAM (256 MB fallback) | Hard threshold: transactions are rejected with HTTP 503 `err:db/NoveltyAtMax` (+ `Retry-After`) until the indexer catches up, and clients should retry. On a [Raft cluster](raft-clusters.md#submission-flow-writes) a transaction, revert or merge waits in its branch's queue for the indexer instead (parked up to 10 minutes; `504` after 60 s through a follower). A transaction whose own novelty reaches the threshold is refused with 413 `err:db/NoveltyDeltaTooLarge` |
| `--index-staging-dir`  | `FLUREE_INDEX_STAGING_DIR`  | `$TMPDIR/fluree-index` | Directory index builds stage in. A full rebuild writes sorted commit runs, dictionaries and leaves here while it runs and removes them when it ends. Applies to background indexing, an admin reindex, a bulk import (unless `FLUREE_IMPORT_DIR` is set), and under Raft the leader's catch-up sweeps. On many Linux hosts `$TMPDIR` is a RAM-backed tmpfs, so set this to a disk with room for a large rebuild. Make it readable only by the server's user, and give each instance its own: crash cleanup judges sessions by process id, so a directory shared across containers or hosts is not safe. The files are not encrypted, so with [encryption at rest](../security/encryption.md#index-build-staging) put it on an encrypted volume |

Index garbage-collection retention (see [Index Retention](../indexing-and-search/background-indexing.md#index-retention)). The age guard (`--gc-min-time-mins`) decides, the ceiling (`--gc-hard-max-old-indexes`) backs it up for ledgers that publish fast, and the floor (`--gc-max-old-indexes`) is optional. These settings apply only on a server that runs the indexer; a peer, or a server with indexing disabled, collects nothing:

| Flag                         | Env Var                           | Default | Description                                     |
| ---------------------------- | --------------------------------- | ------- | ----------------------------------------------- |
| `--gc-max-old-indexes`       | `FLUREE_GC_MAX_OLD_INDEXES`       | `0`     | Old index versions always kept, whatever their age |
| `--gc-min-time-mins`         | `FLUREE_GC_MIN_TIME_MINS`         | `15`    | Minutes a superseded index version is kept, so a query that started on it can finish. Keep it above your longest query: `query_timeout_ms` defaults to 15 minutes, and with it set to `0` nothing bounds a query. Decides retention, up to `--gc-hard-max-old-indexes` |
| `--gc-hard-max-old-indexes`  | `FLUREE_GC_HARD_MAX_OLD_INDEXES`  | `10`    | Version ceiling past which the age guard is overridden and versions are collected regardless of age. Bounds retained versions, not bytes; past it GC can release artifacts a still-running query needs, so raise it above the versions published during your longest query |

Config file equivalent:

```toml
[server.indexing]
enabled = true
reindex_min_bytes = 100            # ≈ every commit — soft trigger
# reindex_max_bytes = 536870912    # 512 MB — defaults to 20% of system RAM if omitted
# index_staging_dir = "/var/lib/fluree-index-staging"  # defaults to $TMPDIR/fluree-index
# gc_max_old_indexes = 0
# gc_min_time_mins = 15
# gc_hard_max_old_indexes = 10     # past 10 old versions, collect even inside the age guard
```

### Periodic Maintenance

The indexer's catch-up tick queues ledgers whose indexing has stalled, collects old index versions, and finishes lifecycle operations a crash interrupted:

- a drop, restore or purge that has not moved since the previous tick is resumed, and completes as if it had not been interrupted;
- a create, import or archive restore that stopped is rolled back: its name is freed and what it wrote is deleted. One that is still running renews its claim on the name every minute, so a create is rolled back only once its claim has gone unrenewed for ten minutes, counted from when this node first saw it. A worker of that create still writing when it is rolled back can leave files behind; only the orphan sweep reclaims them;
- a branch create that stopped before confirming the branch is rolled back ten minutes after this node first saw it, which frees a dropped branch it was created from.

Only the node that owns catch-up runs the tick: never a peer, and under Raft only the leader. It runs only where background indexing is enabled.

Where the tick never runs, nothing is resumed or rolled back on its own: the CLI on a local store, an application that embeds the Rust crate without background indexing, a server with `--indexer-catchup-interval-secs 0`, and serverless functions, which keep nothing between invocations. There, finish each by hand: dropping the name finishes an interrupted drop or rolls back a create that stopped, and `fluree dropped restore` or `fluree dropped purge` resumes its own. A create that stopped leaves the name unreadable and refuses a new create under it, saying a create is in progress or was interrupted.

| Flag                              | Env Var                                | Default | Description |
| --------------------------------- | -------------------------------------- | ------- | ----------- |
| `--indexer-catchup-interval-secs` | `FLUREE_INDEXER_CATCHUP_INTERVAL_SECS` | `300`   | Seconds between ticks. `0` turns the periodic tick off; the sweep for stalled ledgers at start-up still runs |
| `--orphan-sweep-interval-secs`    | `FLUREE_ORPHAN_SWEEP_INTERVAL_SECS`    | `0`     | Seconds between [orphan sweeps](../cli/dropped.md), which delete storage folders that no ledger or dropped ledger owns. `0` never sweeps. Each sweep lists the whole store, which on a large object store is slow and billed per request. Checked on each tick, and first run one interval after start |
| `--garbage-reconcile-interval-secs` | `FLUREE_GARBAGE_RECONCILE_INTERVAL_SECS` | `0` | Seconds between background reconciliations of each ledger's commit and transaction files, which record the files no branch references as garbage. `0` never reconciles in the background. A reconciliation lists the ledger's files and reads its references whole, which on a large ledger runs past the garbage pass's 30-second budget. Garbage already recorded is collected either way, and a [permanent erasure](../transactions/permanent-erasure.md)'s purge reconciles what it needs |
| `--retention-interval-secs`       | `FLUREE_RETENTION_INTERVAL_SECS`       | `15`    | Seconds between retention passes over ledgers that use [TTL](../transactions/ttl.md). Runs on the node that owns background maintenance (the Raft leader in a cluster); ledgers that never wrote a lifetime or configured one are not visited |
| `--reasoning-index-auto-refresh`  | `FLUREE_REASONING_INDEX_AUTO_REFRESH`  | `false` | Refresh registered [reasoning indexes](../query/materialized-reasoning.md#automatic-maintenance) after each commit. Off, an index advances only when something asks for a refresh. Runs on a standalone write server or the Raft leader, never on a peer; it lists every ledger at start-up and every 15 minutes to find registrations |

Config file equivalent:

```toml
[server.indexing]
# indexer_catchup_interval_secs = 300
# orphan_sweep_interval_secs = 86400   # daily; unset or 0 never sweeps
# garbage_reconcile_interval_secs = 0  # unset or 0 never reconciles in the background
# retention_interval_secs = 15         # TTL expiration passes
# reasoning_index_auto_refresh = false # refresh registered reasoning indexes after commits
```

### Permanent erasure

[Permanent erasure](../transactions/permanent-erasure.md) needs file storage and the `fluree-prover` binary; see [Running the erasure prover](erasure-prover.md) for installing and sizing it. These settings are flags and environment variables only, with no config-file keys. A server without a prover of its release runs normally and refuses erasure requests (`501`).

| Flag | Env Var | Default | Description |
| ---- | ------- | ------- | ----------- |
| `--erasure-prover <path>` | `FLUREE_ERASURE_PROVER` | beside the server's binary, else on the `PATH` | The `fluree-prover` binary: a path, or a command name looked up on the `PATH`. The server refuses to start with it on memory storage, a connection config, proxy storage, or a query peer |
| `--disable-erasure` | `FLUREE_DISABLE_ERASURE` | `false` | Refuse erasure requests even where a prover is installed |
| `--erasure-scratch-dir <dir>` | `FLUREE_ERASURE_SCRATCH_DIR` | `<temp>/fluree-erasure` | The prover's temporary files, which hold the plaintext of commits being erased. Each step's directory is removed when the step ends |
| `--erasure-prover-threads <n>` | `FLUREE_ERASURE_PROVER_THREADS` | every core | Proving threads. Fewer leave transactions their cores |
| `--erasure-prover-timeout-secs <n>` | `FLUREE_ERASURE_PROVER_TIMEOUT_SECS` | `14400` | A proving step still running after this long is killed and retried. A request whose steps time out three times fails |

## Server Role Configuration

### Server Role

Operating mode: transaction server or query peer:

| Flag            | Env Var              | Default       |
| --------------- | -------------------- | ------------- |
| `--server-role` | `FLUREE_SERVER_ROLE` | `transaction` |

Options:

- `transaction`: Write-enabled, produces events stream
- `peer`: Read-only, subscribes to transaction server

### Transaction Server URL (Peer Mode)

Base URL of the transaction server (required in peer mode):

| Flag              | Env Var                |
| ----------------- | ---------------------- |
| `--tx-server-url` | `FLUREE_TX_SERVER_URL` |

```bash
fluree server run -- \
  --server-role peer \
  --tx-server-url http://tx.internal:8090
```

### Raft Cluster

Run this server as a node of a [Raft cluster](raft-clusters.md), in a build with the `raft` feature:

| Flag | Env Var | Default |
| --- | --- | --- |
| `--raft-enabled` | `FLUREE_RAFT_ENABLED` | `false` |
| `--raft-node-id` | `FLUREE_RAFT_NODE_ID` | none; required. A number that is unique to this node and never changes |
| `--raft-storage-path` | `FLUREE_RAFT_STORAGE_PATH` | none; required. A durable local directory for this node's Raft log. Do not put it inside `--storage-path` |
| `--raft-listen-addr` | `FLUREE_RAFT_LISTEN_ADDR` | none; required. The address the nodes use to reach each other. It has no authentication, so keep it on a private network |
| `--raft-rpc-timeout-ms` | `FLUREE_RAFT_RPC_TIMEOUT_MS` | `500`; `100` to `5000`. How long one node waits for another to respond. The heartbeat and election timings are calculated from it, so set the same value on every node. Raise it only if the [nodes are far apart](raft-clusters.md#distance-between-nodes) |

```toml
[server.raft]
enabled = true
node_id = 1
storage_path = "/var/lib/fluree/raft"
listen_addr = "0.0.0.0:9090"
# rpc_timeout_ms = 500
```

[Per-node configuration](raft-clusters.md#per-node-configuration) covers the other settings a node needs. Nodes do not form a cluster by themselves: once they are running, [create the cluster](raft-clusters.md#bootstrapping-a-3-node-cluster).

## Authentication Configuration

### Replication vs Query Access

Fluree enforces a hard boundary between **replication-scoped** and **query-scoped** access:

- **Replication** (`fluree.storage.*`): Raw commit and index block transfer for peer sync and CLI `fetch`/`pull`/`push`. These operations bypass dataset policy (data must be bit-identical). Replication tokens are operator/service-account credentials — never issue them to end users.
- **Query** (`fluree.ledger.read/write.*`): Application-level data access through the query engine with full dataset policy enforcement. Query tokens are appropriate for end users and application service accounts.

A user holding only query-scoped tokens **cannot** clone or pull a ledger. They can `fluree track` a remote ledger (forwarding queries/transactions to the server) but cannot replicate its storage locally.

### Events Endpoint Authentication

Protect the `/v1/fluree/events` SSE endpoint:

| Flag                           | Env Var                              | Default |
| ------------------------------ | ------------------------------------ | ------- |
| `--events-auth-mode`           | `FLUREE_EVENTS_AUTH_MODE`            | `none`  |
| `--events-auth-audience`       | `FLUREE_EVENTS_AUTH_AUDIENCE`        | None    |
| `--events-auth-trusted-issuer` | `FLUREE_EVENTS_AUTH_TRUSTED_ISSUERS` | None    |

Modes:

- `none`: No authentication
- `optional`: Accept tokens but don't require them
- `required`: Require valid Bearer token

Events auth is independent of [data auth](#data-api-authentication): requiring tokens on
the data API does not require them here.

Supports both Ed25519 (embedded JWK) and OIDC/JWKS (RS256) tokens when the `oidc` feature is enabled and `--jwks-issuer` is configured. For OIDC tokens, issuer trust is implicit — only tokens signed by keys from configured JWKS endpoints will verify. For Ed25519 tokens, the issuer must appear in `--events-auth-trusted-issuer`.

```bash
# Ed25519 tokens only
fluree server run -- \
  --events-auth-mode required \
  --events-auth-trusted-issuer did:key:z6Mk...

# OIDC + Ed25519 (both work simultaneously)
fluree server run -- \
  --events-auth-mode required \
  --jwks-issuer "https://auth.example.com=https://auth.example.com/.well-known/jwks.json" \
  --events-auth-trusted-issuer did:key:z6Mk...
```

### Data API Authentication

Protect query/transaction endpoints (including `/v1/fluree/query/{ledger...}`,
`/v1/fluree/insert/{ledger...}`, `/v1/fluree/upsert/{ledger...}`,
`/v1/fluree/update/{ledger...}`, `/v1/fluree/info/{ledger...}`, and
`/v1/fluree/exists/{ledger...}`):

| Flag                               | Env Var                                 | Default |
| ---------------------------------- | --------------------------------------- | ------- |
| `--data-auth-mode`                 | `FLUREE_DATA_AUTH_MODE`                 | `none`  |
| `--data-auth-audience`             | `FLUREE_DATA_AUTH_AUDIENCE`             | None    |
| `--data-auth-trusted-issuer`       | `FLUREE_DATA_AUTH_TRUSTED_ISSUERS`      | None    |
| `--data-auth-policy-authority`     | `FLUREE_DATA_AUTH_POLICY_AUTHORITIES`  | None    |
| `--data-auth-default-policy-class` | `FLUREE_DATA_AUTH_DEFAULT_POLICY_CLASS` | None    |

Modes:

- `none`: No authentication (default)
- `optional`: Accept tokens but don't require them (development only)
- `required`: Require either a valid Bearer token **or** a signed request (JWS/VC)

Bearer token scopes:

- **Read**: `fluree.ledger.read.all=true` or `fluree.ledger.read.ledgers=[...]`
- **Write**: `fluree.ledger.write.all=true` or `fluree.ledger.write.ledgers=[...]`

Back-compat: `fluree.storage.*` claims imply **read** scope for data endpoints.

Data auth does not cover `/v1/fluree/events`, which has its own
[`--events-auth-mode`](#events-endpoint-authentication). With data auth `required` and
events auth `none`, `/v1/fluree/events?all=true` lists every ledger and its nameservice
record to anyone, and the server logs a warning at startup. Set both; query peers then
need an events token (`--peer-events-token`).

Applications may select request policies using a credential with
`"fluree.policy": "request"`, or issue a fixed signed `fluree.policy`
selection for downstream clients. Both require the verified issuer to be a
configured policy authority.
This repeatable setting requires a nonempty data-auth audience; policy authorities also establish ordinary issuer trust. See [Trusted policy authorization](../security/policy-authorization.md)
for the TOML configuration, claim format, and embedded SDK equivalent.

```bash
fluree server run -- \
  --data-auth-mode required \
  --data-auth-trusted-issuer did:key:z6Mk...
```

### OIDC / JWKS Token Verification

When the `oidc` feature is enabled, the server can verify JWT tokens signed by external identity
providers (e.g., Fluree Cloud Service) using JWKS (JSON Web Key Set) endpoints. This is in addition to the
existing embedded-JWK (Ed25519 `did:key`) verification path.

The `oidc` feature is not in the default build, so `--jwks-issuer` and `--jwks-cache-ttl` are
rejected by a stock `fluree` binary. Build the CLI with it enabled on the server crate:
`cargo build --release -p fluree-db-cli --features fluree-db-server/oidc`.

**Dual-path dispatch**: The server inspects each Bearer token's header:

- **Embedded JWK** (Ed25519): Uses the existing `verify_jws()` path — no JWKS needed.
- **kid header** (RS256): Uses OIDC/JWKS path — fetches the signing key from the issuer's JWKS endpoint.

Both paths coexist; no configuration change is needed for existing Ed25519 tokens.

| Flag               | Env Var                 | Default | Description                       |
| ------------------ | ----------------------- | ------- | --------------------------------- |
| `--jwks-issuer`    | `FLUREE_JWKS_ISSUERS`   | None    | OIDC issuer to trust (repeatable) |
| `--jwks-cache-ttl` | `FLUREE_JWKS_CACHE_TTL` | `300`   | JWKS cache TTL in seconds         |

The `--jwks-issuer` flag takes the format `<issuer_url>=<jwks_url>`:

```bash
fluree server run -- \
  --data-auth-mode required \
  --jwks-issuer "https://solo.example.com=https://solo.example.com/.well-known/jwks.json"
```

For multiple issuers, repeat the flag or use comma separation in the env var:

```bash
# CLI flags (repeatable)
fluree server run -- \
  --jwks-issuer "https://issuer1.example.com=https://issuer1.example.com/.well-known/jwks.json" \
  --jwks-issuer "https://issuer2.example.com=https://issuer2.example.com/.well-known/jwks.json"

# Environment variable (comma-separated)
export FLUREE_JWKS_ISSUERS="https://issuer1.example.com=https://issuer1.example.com/.well-known/jwks.json,https://issuer2.example.com=https://issuer2.example.com/.well-known/jwks.json"
```

**Behavior details:**

- JWKS endpoints are fetched at startup (`warm()`) but the server starts even if they're unreachable.
- Keys are cached and refreshed when a `kid` miss occurs (rate-limited to one refresh per issuer every 10 seconds).
- The token's `iss` claim must exactly match a configured issuer URL — unconfigured issuers are rejected immediately with a clear error.
- Data API, events, admin, and storage proxy endpoints all support JWKS verification. A single `--jwks-issuer` flag enables OIDC tokens across all endpoint groups. MCP auth continues to use the existing Ed25519 path only.

#### Connection-Scoped SPARQL Scope Enforcement

When a Bearer token is present for connection-scoped SPARQL queries (`/v1/fluree/query` with
`Content-Type: application/sparql-query`), the server enforces ledger scope:

- FROM / FROM NAMED clauses are parsed to extract ledger IDs (`name:branch`).
- Each ledger ID is checked against the token's read scope (`fluree.ledger.read.all` or `fluree.ledger.read.ledgers`).
- Out-of-scope ledgers return 404 (no existence leak).
- If no FROM clause is present, the query proceeds normally (the engine handles missing dataset errors).

### Admin Endpoint Authentication

Protect `/v1/fluree/create`, `/v1/fluree/drop`, `/v1/fluree/reindex`, branch
administration, and Iceberg mapping endpoints:

| Flag                          | Env Var                             | Default |
| ----------------------------- | ----------------------------------- | ------- |
| `--admin-auth-mode`           | `FLUREE_ADMIN_AUTH_MODE`            | `none`  |
| `--admin-auth-trusted-issuer` | `FLUREE_ADMIN_AUTH_TRUSTED_ISSUERS` | None    |

Modes:

- `none`: No authentication (development)
- `required`: Require valid Bearer token (production)

Supports both Ed25519 (embedded JWK) and OIDC/JWKS (RS256) tokens when the `oidc` feature is enabled and `--jwks-issuer` is configured. For OIDC tokens, issuer trust is implicit — only tokens signed by keys from configured JWKS endpoints will verify. For Ed25519 tokens, the issuer must appear in `--admin-auth-trusted-issuer` or the fallback `--events-auth-trusted-issuer`.

```bash
# Ed25519 tokens only
fluree server run -- \
  --admin-auth-mode required \
  --admin-auth-trusted-issuer did:key:z6Mk...

# OIDC (trust comes from --jwks-issuer, no did:key issuers needed)
fluree server run -- \
  --admin-auth-mode required \
  --jwks-issuer "https://auth.example.com=https://auth.example.com/.well-known/jwks.json"
```

If no admin-specific issuers are configured, falls back to `--events-auth-trusted-issuer`.

### MCP Endpoint

Protect and tune the `/mcp` Model Context Protocol endpoint:

| Flag                         | Env Var                           | Default                |
| ---------------------------- | --------------------------------- | ---------------------- |
| `--mcp-enabled`              | `FLUREE_MCP_ENABLED`              | `false`                |
| `--mcp-auth-trusted-issuer`  | `FLUREE_MCP_AUTH_TRUSTED_ISSUERS` | None                   |
| `--mcp-agent-json-max-bytes` | `FLUREE_MCP_AGENT_JSON_MAX_BYTES` | `32768`                |
| `--mcp-query-timeout-ms`     | `FLUREE_MCP_QUERY_TIMEOUT_MS`     | `300000` (5 minutes)   |

`--mcp-agent-json-max-bytes` (config file: `[server.mcp] agent_json_max_bytes`) is the byte
budget for the MCP `sparql_query` tool's Agent JSON result. Results larger than this are
truncated and the envelope sets `hasMore: true`; an agent paginates by re-running with the
returned `t`, an `ORDER BY`, and `OFFSET` advanced by the returned `rowCount`.

`--mcp-query-timeout-ms` (config file: `[server.mcp] query_timeout_ms`) is the
server-side timeout for MCP `sparql_query` execution. It uses the same
cooperative cancellation mechanism as HTTP queries, but defaults lower because
MCP tool calls are usually interactive. Set to `0` to disable the MCP timeout.
This setting does not apply to `get_data_model`, which may perform schema/stat
collection without this query timeout.

```bash
fluree server run -- \
  --mcp-enabled \
  --mcp-auth-trusted-issuer did:key:z6Mk...
```

Whether `/mcp` requires a token follows the data API. With `--data-auth-mode none` (the
default) and no MCP issuer configured (`--mcp-auth-trusted-issuer`, or the
`--events-auth-trusted-issuer` fallback), `/mcp` is as open as the query API: no token is
needed, any token sent is ignored, and every ledger is readable, governed by each ledger's
policy defaults. Configuring an MCP issuer requires tokens regardless of data auth. With
data auth `optional` or `required`, tokens are always required and the server will not
start without an MCP issuer. Under `optional` that makes `/mcp` stricter than the query
API: an anonymous `/query` is served, an anonymous `/mcp` call is a `401`.

Issuer trust admits a token; its ledger claims decide what it can reach. Both MCP tools
authorize the requested ledger against `fluree.ledger.read.all` /
`fluree.ledger.read.ledgers` (falling back to `fluree.storage.*`), the same claims the data
API uses — see [Authentication](../security/authentication.md). A token with neither claim
reaches no ledger; issue `"fluree.ledger.read.all": true` for an agent that should read
everything.

For a walkthrough from a local tryout to a scoped production setup, see
[Connect an agent over MCP](../ai/mcp-server.md).

## Peer Mode Configuration

### Peer Subscription

Configure what the peer subscribes to:

| Flag                              | Description                                     |
| --------------------------------- | ----------------------------------------------- |
| `--peer-subscribe-all`            | Subscribe to all ledgers and graph sources      |
| `--peer-ledger <ledger-id>`       | Subscribe to specific ledger (repeatable)       |
| `--peer-graph-source <ledger-id>` | Subscribe to specific graph source (repeatable) |

```bash
fluree server run -- \
  --server-role peer \
  --tx-server-url http://tx:8090 \
  --peer-subscribe-all
```

Or subscribe to specific resources:

```bash
fluree server run -- \
  --server-role peer \
  --tx-server-url http://tx:8090 \
  --peer-ledger books:main \
  --peer-ledger users:main
```

### Peer Events Configuration

| Flag                  | Env Var                    | Description                                                     |
| --------------------- | -------------------------- | --------------------------------------------------------------- |
| `--peer-events-url`   | `FLUREE_PEER_EVENTS_URL`   | Custom events URL (default: `{tx_server_url}/v1/fluree/events`) |
| `--peer-events-token` | `FLUREE_PEER_EVENTS_TOKEN` | Bearer token for events (supports `@filepath`)                  |

### Peer Reconnection

| Flag                          | Default | Description             |
| ----------------------------- | ------- | ----------------------- |
| `--peer-reconnect-initial-ms` | `1000`  | Initial reconnect delay |
| `--peer-reconnect-max-ms`     | `30000` | Maximum reconnect delay |
| `--peer-reconnect-multiplier` | `2.0`   | Backoff multiplier      |

### Peer Storage Access

| Flag                    | Env Var                      | Default  |
| ----------------------- | ---------------------------- | -------- |
| `--storage-access-mode` | `FLUREE_STORAGE_ACCESS_MODE` | `shared` |

Options:

- `shared`: Direct storage access (requires `--storage-path` or `--connection-config`)
- `proxy`: Proxy reads through transaction server

For proxy mode:

| Flag                         | Env Var                           |
| ---------------------------- | --------------------------------- |
| `--storage-proxy-token`      | `FLUREE_STORAGE_PROXY_TOKEN`      |
| `--storage-proxy-token-file` | `FLUREE_STORAGE_PROXY_TOKEN_FILE` |

## Storage Proxy Configuration (Transaction Server)

Storage proxy provides **replication-scoped** access to raw storage for peer servers and CLI replication commands (`fetch`/`pull`/`push`). Tokens must carry `fluree.storage.*` claims — query-scoped tokens (`fluree.ledger.read/write.*`) are not sufficient. See [Replication vs Query Access](#replication-vs-query-access) above.

Enable storage proxy endpoints for peers without direct storage access:

| Flag                                   | Env Var                                     | Default |
| -------------------------------------- | ------------------------------------------- | ------- |
| `--storage-proxy-enabled`              | `FLUREE_STORAGE_PROXY_ENABLED`              | `false` |
| `--storage-proxy-trusted-issuer`       | `FLUREE_STORAGE_PROXY_TRUSTED_ISSUERS`      | None    |
| `--storage-proxy-default-identity`     | `FLUREE_STORAGE_PROXY_DEFAULT_IDENTITY`     | None    |
| `--storage-proxy-default-policy-class` | `FLUREE_STORAGE_PROXY_DEFAULT_POLICY_CLASS` | None    |
| `--storage-proxy-debug-headers`        | `FLUREE_STORAGE_PROXY_DEBUG_HEADERS`        | `false` |

```bash
# Ed25519 trust (did:key):
fluree server run -- \
  --storage-proxy-enabled \
  --storage-proxy-trusted-issuer did:key:z6Mk...

# OIDC/JWKS trust (same --jwks-issuer flag used by other endpoints):
fluree server run -- \
  --storage-proxy-enabled \
  --jwks-issuer "https://solo.example.com=https://solo.example.com/.well-known/jwks.json"
```

> **JWKS support**: When `--jwks-issuer` is configured, storage proxy endpoints accept RS256 OIDC tokens in addition to Ed25519 JWS tokens. The `--jwks-issuer` flag is shared with data, admin, and events endpoints — a single flag enables OIDC across all endpoint groups.

Storage proxy rejects fixed `fluree.policy` delegation and `"fluree.policy": "request"` credentials. Delegated policy selection is supported by the data API, not storage-proxy endpoints. Use separate replication credentials for storage access; see [Trusted policy authorization](../security/policy-authorization.md).

## Complete Configuration Examples

### Development (Memory Storage)

```bash
fluree server run \
  --memory \
  --log-level debug
```

### Single Server (File Storage)

```bash
fluree server run \
  --storage-path /var/lib/fluree \
  --log-level info \
  -- \
  --indexing-enabled
```

### Production with Admin Auth

```bash
fluree server run \
  --storage-path /var/lib/fluree \
  --log-level info \
  -- \
  --indexing-enabled \
  --admin-auth-mode required \
  --admin-auth-trusted-issuer did:key:z6Mk...
```

### Transaction Server with Events Auth

```bash
fluree server run \
  --storage-path /var/lib/fluree \
  -- \
  --events-auth-mode required \
  --events-auth-trusted-issuer did:key:z6Mk... \
  --storage-proxy-enabled \
  --admin-auth-mode required
```

### Production with OIDC (All Endpoints)

```bash
# Requires a build with the oidc feature (see OIDC / JWKS Token Verification)
fluree server run \
  --storage-path /var/lib/fluree \
  -- \
  --indexing-enabled \
  --jwks-issuer "https://auth.example.com=https://auth.example.com/.well-known/jwks.json" \
  --data-auth-mode required \
  --events-auth-mode required \
  --admin-auth-mode required \
  --storage-proxy-enabled
```

### Query Peer (Shared Storage)

```bash
fluree server run \
  --storage-path /var/lib/fluree \
  -- \
  --server-role peer \
  --tx-server-url http://tx.internal:8090 \
  --peer-subscribe-all \
  --peer-events-token @/etc/fluree/peer-token.jwt
```

### Query Peer (Proxy Storage)

```bash
fluree server run -- \
  --server-role peer \
  --tx-server-url http://tx.internal:8090 \
  --storage-access-mode proxy \
  --storage-proxy-token @/etc/fluree/storage-proxy.jwt \
  --peer-subscribe-all \
  --peer-events-token @/etc/fluree/peer-token.jwt
```

### S3 + DynamoDB (Connection Config)

```bash
fluree server run \
  --connection-config /etc/fluree/connection.jsonld \
  -- \
  --indexing-enabled \
  --reindex-min-bytes 100000 \
  --reindex-max-bytes 5000000 \
  --cache-max-mb 4096
```

With a config file:

```toml
[server]
connection_config = "/etc/fluree/connection.jsonld"
cache_max_mb = 4096
disk_cache_max_mb = 20480

[server.indexing]
enabled = true
reindex_min_bytes = 100000
reindex_max_bytes = 5000000

[server.auth.data]
mode = "required"
trusted_issuers = ["did:key:z6Mk..."]
```

### S3 Peer (Shared Storage via Connection Config)

```bash
fluree server run \
  --connection-config /etc/fluree/connection.jsonld \
  -- \
  --server-role peer \
  --tx-server-url http://tx.internal:8090 \
  --peer-subscribe-all \
  --peer-events-token @/etc/fluree/peer-token.jwt
```

## Environment Variables Reference

| Variable                                | Description                                     | Default                                                                 |
| --------------------------------------- | ----------------------------------------------- | ----------------------------------------------------------------------- |
| `FLUREE_HOME`                           | Global Fluree directory (unified config + data) | Platform dirs (see [Global Directory Layout](#global-directory-layout)) |
| `FLUREE_CONFIG`                         | Config file path                                | `.fluree/config.{toml,jsonld}` (auto-discovered)                        |
| `FLUREE_PROFILE`                        | Configuration profile name                      | None                                                                    |
| `FLUREE_LISTEN_ADDR`                    | Server address:port                             | `0.0.0.0:8090`                                                          |
| `FLUREE_STORAGE_PATH`                   | File storage path                               | `.fluree/storage`                                                       |
| `FLUREE_CONNECTION_CONFIG`              | JSON-LD connection config file path             | None                                                                    |
| `FLUREE_MEMORY_STORAGE`                 | Keep all ledgers in memory (lost on exit)       | `false`                                                                 |
| `FLUREE_CORS_ENABLED`                   | Enable CORS                                     | `true`                                                                  |
| `FLUREE_INDEXING_ENABLED`               | Enable background indexing                      | `true`                                                                  |
| `FLUREE_REINDEX_MIN_BYTES`              | Soft reindex threshold (bytes)                  | `100`                                                                   |
| `FLUREE_REINDEX_MAX_BYTES`              | Hard reindex threshold (bytes)                  | 20% of system RAM (256 MB fallback)                                      |
| `FLUREE_GC_MAX_OLD_INDEXES`             | Old index versions always kept, whatever their age | `0`                                                                  |
| `FLUREE_GC_MIN_TIME_MINS`               | Minutes a superseded index version is kept, so a query that started on it can finish | `15`                              |
| `FLUREE_GC_HARD_MAX_OLD_INDEXES`        | Version ceiling past which the age guard is overridden. Bounds versions, not bytes; past it GC can release artifacts a still-running query needs — see [Index Retention](../indexing-and-search/background-indexing.md#index-retention) | `10` |
| `FLUREE_DICT_COMPACTION`                | Merge forward dictionary packs during incremental index builds. Off (`0`/`false`/`off`/`no`) appends packs without ever merging them, so a dictionary's object and mapping count grows once per build forever — see [Forward pack compaction](../design/index-format.md#forward-pack-compaction). Read once per process. | `true` |
| `FLUREE_POOL_MAX_GRAPH_ROWS`            | Live rows past which a named graph leaves the shared tree of small graphs for trees of its own at the next index build — see [Indexing defaults](../ledger-config/setting-groups.md#indexing-defaults). Read by each index build | `4096` |
| `FLUREE_POOL_MAX_GRAPH_HISTORY`         | History entries (assertions and retractions kept for time travel) past which a named graph leaves the shared tree for trees of its own. Read by each index build | `16384` |
| `FLUREE_CACHE_MAX_MB`                   | Global in-memory cache budget (MB)              | Tiered by RAM: `<4GB: 30%, 4-8GB: 40%, >=8GB: 35%`                                                     |
| `FLUREE_CACHE_DICTIONARY_MAX_MB`        | Encrypted storage: the part of the cache budget dictionary packs may hold decrypted whole. Given back to the leaflet cache when the data cannot use it (version 1 envelopes, remote reads). Capped at 90% of the cache budget | 60% of the cache budget |
| `FLUREE_IO_STATS`                       | Diagnostic: count artifact reads and decryption work per process, for investigating storage costs. Off costs one atomic load per read; on, every count takes a process-wide lock, so timings taken with it on are not comparable to those without. Counts carry artifact kinds only, never addresses, plaintext or keys | Off |
| `FLUREE_DISK_CACHE_MAX_MB`              | Global on-disk cache budget (MB), shared across object storage, Iceberg and Delta | Auto-detect from free disk; `0` disables |
| `FLUREE_DISK_CACHE_BUDGET_BYTES`        | On-disk cache budget (bytes); overrides `FLUREE_DISK_CACHE_MAX_MB`        | Auto-detect from free disk; `0` disables |
| `FLUREE_QUERY_RESULT_CACHE_MAX_MB`      | Query-result cache ceiling (MB), in addition to `FLUREE_CACHE_MAX_MB`; allocated only once a request opts in | 10% of the cache budget; `0` disables |
| `FLUREE_REMOTE_LEAF_FETCH`              | How index leaves are read from remote storage (S3, HTTP). `whole` fetches a leaf in one request on first access, shared by concurrent readers and kept in the disk cache; `ranged` reads the header and directory, then byte ranges per leaflet, until the leaf is reopened or scanned | `whole` |
| `FLUREE_ICEBERG_LOCAL_ROOTS`            | Colon-separated absolute directories under which catalog-less Iceberg tables may be read from the local filesystem. Unset disables local-filesystem tables entirely | Unset (local tables disabled) |
| `FLUREE_BODY_LIMIT`                     | Max request body bytes                          | `52428800`                                                              |
| `FLUREE_QUERY_TIMEOUT_MS`               | Max query execution time in milliseconds (`0` disables) | `900000`                                                     |
| `FLUREE_QUERY_MIN_T_TIMEOUT_MS`         | Max read-after-write min-t wait in milliseconds | `5000`                                                                  |
| `FLUREE_STREAM_HEARTBEAT_MS`            | Streaming-query heartbeat interval in ms (`0` disables) | `15000`                                                         |
| `FLUREE_MAX_RESPONSE_BYTES`             | Largest buffered query answer, in bytes; unset or `0`: no limit — see [Response Size Limit](#response-size-limit) | None |
| `FLUREE_MULTI_QUERY_MAX_RESPONSE_BYTES` | Largest multi-query response, in bytes (`0` disables) | `67108864` |
| `MIMALLOC_PURGE_DELAY`                  | Allocator setting (mimalloc): milliseconds freed memory is kept for reuse before it is returned to the system. `0` returns it at once, trading 5–10% time per large answer for memory headroom — see [Response Size Limit](#response-size-limit) | mimalloc's default |
| `FLUREE_QUERY_REFRESH_ENABLED`          | Enable TTL-gated nameservice refresh before current-head queries | `false`                                                       |
| `FLUREE_QUERY_REFRESH_TTL_MS`           | Query-time refresh interval per ledger per process (`0` checks every request) | `1000`                                           |
| `FLUREE_LOG_LEVEL`                      | Log level                                       | `info`                                                                  |
| `FLUREE_SERVER_ROLE`                    | Server role                                     | `transaction`                                                           |
| `FLUREE_TX_SERVER_URL`                  | Transaction server URL                          | None                                                                    |
| `FLUREE_EVENTS_AUTH_MODE`               | Events auth mode                                | `none`                                                                  |
| `FLUREE_EVENTS_AUTH_TRUSTED_ISSUERS`    | Events trusted issuers                          | None                                                                    |
| `FLUREE_DATA_AUTH_MODE`                 | Data API auth mode                              | `none`                                                                  |
| `FLUREE_DATA_AUTH_AUDIENCE`             | Data API expected audience                      | None                                                                    |
| `FLUREE_DATA_AUTH_TRUSTED_ISSUERS`      | Data API trusted issuers                        | None                                                                    |
| `FLUREE_DATA_AUTH_DEFAULT_POLICY_CLASS` | Data API default policy class                   | None                                                                    |
| `FLUREE_ADMIN_AUTH_MODE`                | Admin auth mode                                 | `none`                                                                  |
| `FLUREE_ADMIN_AUTH_TRUSTED_ISSUERS`     | Admin trusted issuers                           | None                                                                    |
| `FLUREE_MCP_ENABLED`                    | Enable MCP endpoint                             | `false`                                                                 |
| `FLUREE_MCP_AUTH_TRUSTED_ISSUERS`       | MCP trusted issuers                             | None                                                                    |
| `FLUREE_MCP_AGENT_JSON_MAX_BYTES`       | MCP `sparql_query` Agent JSON byte budget       | `32768`                                                                 |
| `FLUREE_MCP_QUERY_TIMEOUT_MS`           | MCP `sparql_query` execution timeout            | `300000`                                                                |
| `FLUREE_STORAGE_ACCESS_MODE`            | Peer storage mode                               | `shared`                                                                |
| `FLUREE_STORAGE_PROXY_ENABLED`          | Enable storage proxy                            | `false`                                                                 |

`FLUREE_CORS_ENABLED` and `FLUREE_INDEXING_ENABLED` accept `true`/`false`, `1`/`0`, `yes`/`no` and `on`/`off`, in any case. The `--cors-enabled` and `--indexing-enabled` flags take the same values after `=` (`--indexing-enabled=off`); the bare flag means `true`.

## Command-Line Reference

```bash
# Flags `run` takes directly
fluree server run --help

# The complete server flag list (everything that can follow `--`)
fluree server run -- --help
```

## Best Practices

### 1. Keep Secrets Out of Config Files

Tokens and credentials should not be stored as plaintext in config files (which may be committed to version control or readable by other processes). Three options, in order of preference:

**Environment variables** (recommended for production):

```bash
export FLUREE_PEER_EVENTS_TOKEN=$(cat /etc/fluree/token.jwt)
export FLUREE_STORAGE_PROXY_TOKEN=$(cat /etc/fluree/proxy-token.jwt)
```

**`@filepath` references** in config files or CLI flags (reads the file at startup):

```toml
[server.peer]
events_token = "@/etc/fluree/peer-token.jwt"
storage_proxy_token = "@/etc/fluree/proxy-token.jwt"
```

```bash
--peer-events-token @/etc/fluree/token.jwt
```

**Direct values** (development only): If a secret-bearing field contains a literal token in the config file, the server logs a warning at startup recommending `@filepath` or env vars.

The following config file fields support `@filepath` resolution:

| Config file key            | Env var alternative          |
| -------------------------- | ---------------------------- |
| `peer.events_token`        | `FLUREE_PEER_EVENTS_TOKEN`   |
| `peer.storage_proxy_token` | `FLUREE_STORAGE_PROXY_TOKEN` |

### 2. Enable Admin Auth in Production

Always protect admin endpoints in production:

```bash
fluree server run -- \
  --admin-auth-mode required \
  --admin-auth-trusted-issuer did:key:z6Mk...
```

### 3. Use File Storage for Persistence

Memory storage is lost on restart:

```bash
# Development only
fluree server run --memory

# Production
fluree server run --storage-path /var/lib/fluree
```

### 4. Monitor Logs

Use structured logging for production:

```bash
fluree server run --log-level info 2>&1 | jq .
```

## Remote Connections

Remote connections enable SPARQL `SERVICE` federation against other Fluree instances. A remote connection maps a name to a server URL and bearer token. Once registered, queries can reference any ledger on that server using `SERVICE <fluree:remote:<name>/<ledger>> { ... }`.

### Rust API

Register remote connections on the `FlureeBuilder`:

```rust
let fluree = FlureeBuilder::file("./data")
    .remote_connection("acme", "https://acme-fluree.example.com", Some(token))
    .remote_connection("partner", "https://partner.example.com", None)
    .build_async()
    .await?;
```

Each call registers a named connection. The name is used in SPARQL queries:

```sparql
SERVICE <fluree:remote:acme/customers:main> { ?s ?p ?o }
SERVICE <fluree:remote:partner/inventory:main> { ?item ex:sku ?sku }
```

### Connection Parameters

| Parameter | Description |
|-----------|-------------|
| `name` | Alias used in `fluree:remote:<name>/...` URIs |
| `base_url` | Server URL (e.g., `https://acme-fluree.example.com`). The query path `/v1/fluree/query/{ledger}` is appended automatically. |
| `token` | Optional bearer token for authentication. Sent as `Authorization: Bearer <token>` on every request. |

The default per-request timeout is 30 seconds. Requests that exceed this produce a query error (or empty results with `SERVICE SILENT`).

### Security

Bearer tokens are stored in memory on the `Fluree` instance. They are never serialized to storage, included in nameservice records, or exposed through info/admin endpoints. If the token needs rotation, rebuild the `Fluree` instance with an updated token, or use `set_remote_service()` to inject a custom executor with token refresh logic.

### Feature Flag

The HTTP transport for remote SERVICE requires the `search-remote-client` Cargo feature (which enables `reqwest`). Without this feature, remote connections can be registered but queries against them will fail at runtime. The feature is enabled by default in the server binary.

See [SPARQL: Remote Fluree Federation](../query/sparql.md#remote-fluree-federation) for query syntax and examples.

## Memory Allocator (mimalloc)

The `fluree` binary (`fluree-db-cli`), `fluree-db-server` and the Python package
use [mimalloc](https://github.com/microsoft/mimalloc) as their global allocator.
It is the `mimalloc` Cargo feature, on by default.

**Why it is the default:**

- Under sustained writes with frequent index builds, the system allocator
  (glibc) keeps most of the memory the process frees, so resident memory climbs
  until the host runs out. On a 64 GB host serving a 236M-flake ledger, RSS
  reached 42–63 GB with glibc, of which a `malloc_trim` could return about 30 GB;
  with mimalloc it stayed between 16 and 32 GB.
- Allocation-heavy, multicore query paths run faster, most notably
  R2RML/Iceberg graph-source scans, which materialize many RDF terms in
  parallel: TPC-H Q1 over a 6M-row Iceberg table took ~62s with the system
  allocator and ~31s with mimalloc.

**Version:** mimalloc v2.2.4, pinned exactly in the workspace `Cargo.toml`.
mimalloc v3 was measured in November 2026 and not adopted; see
[mimalloc v3 evaluation](../design/mimalloc-v3-evaluation.md).

**Building without it:** turn off default features and list the ones you
want, for example

```bash
cargo build --release -p fluree-db-cli --no-default-features \
  --features server,iceberg,sql,delta,shacl,aws,graphql
```

**Embedding Fluree in your own binary:** a library cannot choose the
allocator for the program that links it, so an application built on
`fluree-db-api` (or `fluree-db-server` as a library) uses whatever allocator
it declares. To get the same behavior, declare mimalloc in the application's
binary:

```rust
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
```

The Python package's extension module declares it for its own allocations
only; Python's objects stay with Python's allocator.

Pair it with bounded query parallelism so a single large scan cannot monopolize
cores and allocator pressure under concurrent load.

## Iceberg / R2RML Graph-Source Tuning

Queries against an Iceberg-backed R2RML graph source are tuned by a set of
environment knobs. All are optional; the defaults are chosen for correct,
reasonable behavior out of the box. `FLUREE_ICEBERG_LOCAL_ROOTS` is also
settable from the config file (`[server] iceberg_local_roots`); the rest are
environment-only.

| Variable | Default | Purpose |
|----------|---------|---------|
| `FLUREE_ICEBERG_LOCAL_ROOTS` | unset (local tables **disabled**) | Colon-separated absolute directories under which catalog-less Iceberg tables may be read from the local filesystem, in the style of `PATH`. Unset, a Direct `table_location` that is a `file://` URI or an absolute path is **refused when the graph source is created**, with an error naming this switch. When set, such locations are permitted *and* every path read — table location, metadata, manifests, data files — is confined to these directories, so a manifest reference that climbs out of the table root (`.../table/../../../etc/passwd`) is refused rather than followed. Containment is checked textually and against the canonical path, so a symlink out of a root does not escape it. `/` allows the whole filesystem — reasonable on a single-tenant workstation, risky on a shared deployment. See [Iceberg graph sources](../graph-sources/iceberg.md#enabling-local-tables). |
| `FLUREE_GRAPH_SOURCE_SECRET_ENV_VARS` | unset (none) | Comma-separated names of environment variables that a graph-source request (every Iceberg route, `sql/map`, `api/map`, every Delta route) may name as a secret: `auth_bearer_env`, `oauth2_client_secret_env`, `azure_client_secret_env`, `azure_client_certificate_env`, or an `{"env_var": …}` anywhere in a structured `catalog`, `io`, `auth`, `headers` or `unity` (a Google service-account key included). A request naming any other variable is refused with `400` (`err:api/InvalidGraphSourceConfig`). The request also chooses where the secret is sent, so list only variables that hold graph-source credentials. Does not apply to a local CLI or Python process, which reads its own environment. See [Iceberg connection](../api/endpoints.md#iceberg-connection). |
| `FLUREE_GRAPH_SOURCE_HOST_IDENTITIES` | `all` | Which identities a graph source may borrow from the host, rather than carry itself: a comma-separated list of `aws` (the ambient AWS credential chain: reading object storage, and calling an AWS Glue or S3 Tables catalog), `azure` (the ambient Azure credentials a Delta source with no `io.azure` of its own reads Azure storage with), `google-metadata` (the GCE/GKE metadata server's service account), `google-adc` (the host's application-default credentials file) and `google-wif` (Workload Identity Federation signed with the host's own AWS identity), or `all` or `none`. A source asking for one not listed is refused with `403` (`err:auth/HostIdentityRefused`), naming this variable. Read once at startup; a value that does not parse, or set-but-empty, allows none. On a stack shared by tenants, restrict it: a WIF configuration is not secret, so with `google-wif` allowed one tenant could paste another's and act as it on Google. An embedder can instead give each tenant its own AWS subject (`Fluree::with_aws_subject_credentials`), which this policy does not gate. |
| `FLUREE_GRAPH_SOURCE_AMBIENT_BUCKETS` | unset (any bucket) | Comma-separated bucket names a source reading with the ambient AWS identity may read; any other is refused with `403` (`err:auth/HostIdentityRefused`). While it is set, an ambient source may not name an `s3_endpoint` either (an endpoint can address a bucket of its own), and is refused the same way. Set-but-empty allows none. It governs storage reads only: an AWS Glue or S3 Tables catalog call is gated by `aws` in `FLUREE_GRAPH_SOURCE_HOST_IDENTITIES` alone. Read once at startup. |
| `FLUREE_GOOGLE_METADATA_URL` | unset (Google's own) | Operator-only Google override: the GCE metadata server URL every Google `metadata` identity mints its tokens from, for tests against a mock or an unusual deployment. Never per source: a stored `google_metadata` `metadata_url` other than this is refused. Read once at startup. |
| `FLUREE_GOOGLE_TOKEN_HOSTS` | unset (Google's APIs only) | Operator-only Google override: comma-separated hosts, beyond Google's own APIs (`https` on `googleapis.com` and its subdomains), that a token minted from a **host** identity (the metadata server's, the host's application-default credentials, WIF signed with the host's AWS identity) may be sent to: `host` matches that host exactly, `*.example.com` its subdomains. A request for any other host is refused with `403` (`err:auth/HostIdentityRefused`, naming this variable) before a token is minted, so a source cannot name its own catalog or endpoint and collect the server's token. A source's own identity (a service-account key, WIF signed with an embedder's per-tenant subject) is not limited. For tests (a mock on `127.0.0.1`) and private endpoints. Read once at startup. |
| `FLUREE_GCS_ENDPOINT` | unset (`https://storage.googleapis.com`) | Operator-only Google override: the endpoint every Google-identity GCS read goes to, for tests against a mock or private access. Never per source. A host identity's token is sent there only if it is one of Google's APIs or listed in `FLUREE_GOOGLE_TOKEN_HOSTS`; otherwise the source's storage is refused. Read once at startup. |
| `FLUREE_ICEBERG_LOADTABLE_CACHE` | on | Master switch for all REST catalog caching. Set to `0`/`false`/`off` to build a fresh catalog client and reload the table on **every** scan (restores a per-scan OAuth exchange + `loadTable` round-trip). Disables the client/OAuth reuse, the cross-query `loadTable` cache, and the per-query snapshot pin. **Materialize refusal:** because disabling the cache also disables the per-query snapshot pin, `fluree materialize` **refuses to build** a twin while this is off (the twin's stamped watermark could not be guaranteed to describe its contents) — re-enable the cache to materialize. |
| `FLUREE_ICEBERG_LOADTABLE_TTL_SECS` | `60` | TTL (seconds) for the **cross-query** `loadTable`-response cache. A REST `loadTable` GET against a catalog such as Snowflake Horizon costs ~1.3–3 s, so caching it lets a burst of queries against the same table skip the round-trip. The TTL bounds how stale a snapshot a *new* query may observe; `0` disables the cross-query layer (leaving only the per-query pin). Every cache read is additionally gated on vended-credential expiry (30 s buffer), so a long TTL never hands out about-to-expire credentials. |
| `FLUREE_ICEBERG_LOADTABLE_PTR_TTL_SECS` | `300` | TTL (seconds) for the **persisted** `loadTable` pointer: a table's current `metadata_location`, kept in the on-disk catalog cache so a restarted process can resolve the table without a catalog round-trip. Within the TTL a query reads that location without asking the catalog (see the freshness note below). `0` disables pointer persistence. |
| `FLUREE_ICEBERG_REST_CLIENT_TTL_SECS` | `900` | TTL (seconds) for the process-wide REST **catalog-client** cache (the reused OAuth token + HTTPS pool). The cache is keyed by a fingerprint of the raw config JSON, which does **not** change when a secret referenced by env var / secret store is rotated; this TTL bounds how long a rotated secret stays stale before the client is rebuilt and re-authenticated. `0` rebuilds the client every query (restoring a per-query OAuth exchange). The same TTL bounds the shared handle of a [Delta table](../graph-sources/delta.md#performance): its remembered log state, and, for a table named in Unity Catalog, where the name points. |
| `FLUREE_R2RML_SCAN_CACHE` | on | Toggles the correlated-join inner-scan cache, which reuses a materialized inner (dimension) table across a join's child batches instead of re-scanning it per batch. Set to `0`/`false`/`off` to restore per-child-batch re-scans. |
| `FLUREE_R2RML_LIMIT_PUSHDOWN` | on | Toggles pushing a query's `LIMIT` into the R2RML scan as a row budget, so a scan stops after enough output rows instead of draining the table. Set to `0`/`false`/`off` to always scan fully. |
| `FLUREE_R2RML_CHILD_WINDOW` | on | Toggles joining a correlated R2RML scan's input a window of rows at a time. Each pass over the scan's table joins one window, so a scan under a large input (an `ORDER BY` crawl, an OPTIONAL over a whole class) makes a few passes instead of one per thousand input rows. Under a `LIMIT` the first window is sized to the row budget and later ones grow; otherwise a window holds up to `FLUREE_R2RML_MATERIALIZE_WINDOW_ROWS` input rows. Set to `0`/`false`/`off` to restore one pass per input batch. |
| `FLUREE_ICEBERG_PREDICATE_PUSHDOWN` | on | Toggles pushing simple date/int/bool/string FILTER comparisons into the Iceberg reader for **row-group pruning** (skip groups whose min/max rule out the predicate) and **exact row filtering** (drop non-matching rows during decode — e.g. `= "Acme"` on a name/code column). The in-engine FILTER remains the authority, so this only ever affects performance. Set to `0`/`false`/`off` to disable both. |
| `FLUREE_R2RML_KEY_PUSHDOWN` | on | Toggles narrowing an R2RML scan by what its input already holds: the subjects (or parent keys) a window of input rows binds, pushed into the scan as key-column filters when they are few, and the rows no input row can join dropped as they are read. Results are the same either way. Set to `0`/`false`/`off` to scan every row. |
| `FLUREE_R2RML_FILTER_CONSUMPTION` | on | Toggles folding a fully scan-local FILTER into the single R2RML scan that produces its variables, dropping the standalone filter operator so a `LIMIT` budget can reach the scan (a `FILTER + LIMIT` fact query then stops early). The scan re-applies the filter with the same evaluator, so results are unchanged. Set to `0`/`false`/`off` to keep the filter downstream (no early termination). |
| `FLUREE_FUSED_VECTOR_FOLD` | on | Toggles the vectorized GROUP BY fold (a borrowed-key dense-id dict) for fused R2RML aggregates. Set to `0`/`false`/`off` to restore the byte-identical owned-key `HashMap` fold that clones a fresh key every row. Read at fused-operator construction (per query). |
| `FLUREE_FUSED_R2RML_OUTPUT_BOUND` | on | Toggles emitting a fused GROUP BY rollup in bounded chunks (≤8192 groups per batch) so a high-cardinality result never fully materializes at once. Set to `0`/`false`/`off` to emit a single batch. Same rows either way, but a bare `LIMIT` with no `ORDER BY` can return a different prefix on vs off (group order is unspecified). Read at fused-operator construction (per query). |
| `FLUREE_FUSED_R2RML_MULTIFACT` | on | Toggles the fused multi-fact branching-star join (one GROUP-KEY branch + one SEMI-JOIN branch). Set to `0`/`false`/`off` to decline the branching star to the generic pipeline (byte-identical). Read at fused-operator construction (per query). |
| `FLUREE_FUSED_R2RML_MULTIFACT_GEN` | on | Toggles the S1/S2 generality WIDENING over the one-of-each cut: K≥2 SEMI-JOIN branches (S1) and ≥2 ref-IRI GROUP-BY keys (S2). Set to `0`/`false`/`off` to decline ONLY that increment — a K=1 branching star and a single ref-IRI key still fuse (byte-identical to before the widening). Rides on top of `FLUREE_FUSED_R2RML_MULTIFACT` / `FLUREE_FUSED_R2RML_AGG_JOIN` (either of those off declines the whole family). Read at fused-operator construction (per query). |
| `FLUREE_ARROW_DIRECT_DECODE` | on | Toggles building a column directly from an Arrow array, skipping the two-hop per-cell intermediate. Set to `0`/`false`/`off` to restore the byte-identical two-hop decode. |
| `FLUREE_R2RML_MATERIALIZE_WINDOW_ROWS` | `524288` | Target table rows materialized into RDF-term bindings per parallel window. Bounds resident memory during a scan (materialization explodes the compact columnar form into fat binding rows). Also caps the size of an inner scan eligible for the inner-scan cache above, and how many input rows a correlated scan holds per pass over its table (`FLUREE_R2RML_CHILD_WINDOW`). |
| `FLUREE_ICEBERG_SCAN_CONCURRENCY` | `min(cores, files, 8)` | Number of data files read concurrently within one scan. Raise it for high-latency remote object stores (it is not capped, but is bounded by the number of files in the scan). |
| `FLUREE_ICEBERG_SCAN_FILES_CACHE_MB` | `512` | Memory (MB), across all Iceberg tables, for the data-file lists of snapshots kept between queries. A snapshot's file list is read from its manifests once; every later scan of that snapshot, with or without a filter, selects its files from the kept list instead of reading the manifests again. A list is weighed by its size (a few KB per file, mostly column statistics). A list larger than the whole budget is held in one oversize slot beside the budgeted lists: the latest such list stays warm, and a second one replaces it. Every list is also kept in the on-disk catalog cache. `0` keeps none in memory. |
| `FLUREE_DELTA_SCAN_CONCURRENCY` | `min(cores, 32)` | Number of data files and row groups of a Delta table read concurrently within one scan; the row groups of one file are read side by side. Each holds its projected column chunks in memory, so this also bounds a scan's peak memory: lower it on a host with many cores and a tight memory limit. Raise it for high-latency remote object stores. |
| `FLUREE_DELTA_LOG_CACHE_MB` | `256` | Memory (MB), across all Delta tables, for the data-file lists remembered between queries so a query reads only the commits added since the last one instead of replaying the table's log. A table whose list does not fit is planned from its log on every query. `0` remembers nothing. |
| `FLUREE_DELTA_FOOTER_CACHE_MB` | `128` | Memory (MB), across all Delta tables, for the Parquet footers and page indexes of data files kept between queries. Data files are immutable, so a kept footer is never stale. `0` keeps none: every query re-reads the footer of every file it opens. |
| `FLUREE_MATERIALIZE_MEMORY_BUDGET_MB` | `1024` | Memory budget (MB) for one materialize pass's subject accumulator — the pass's dominant memory term (one retained node per distinct subject in the window). A window whose **estimated** accumulator exceeds the budget fails with a typed error *before any commit* (nothing partially applied, watermark un-advanced) instead of the process being OOM-killed. The failure is deterministic and recurs every poll until the budget or the window changes: shorten the poll interval so incremental windows stay small, or raise the budget for a large full read. `0` disables the gate. |
| `FLUREE_MATERIALIZE_WATERMARK_REFRESH_MINS` | `30` | How old a materialize window may grow before an *empty* poll still persists its watermark. Skipping watermark writes on no-data polls keeps the state ledger from taking ~1,200 empty commits/hour, but never refreshing lets the stored snapshot age out of the source's snapshot retention — after which every poll degrades to a full table read. This bound is the compromise: quiet tables refresh their watermark at most once per interval. |
| `FLUREE_MATERIALIZE_MAX_ROWS_PER_PASS` | derived | Rows one materialize pass may take before checkpointing, on both the full-read and the incremental path. Unset, it is derived from the configured novelty ceiling (`reindex_max_bytes`, however it was set): a quarter of the ceiling divided by `FLUREE_MATERIALIZE_FLAKE_BYTES_PER_ROW`, floored at 1,000 rows, so that a bounded pass can actually commit. A **full read** stops at a commit boundary and records where it got to — as a snapshot checkpoint when a retained snapshot names it, otherwise as a commit-sequence cursor, which survives snapshot expiry. An **incremental window** whose snapshots (sized from their `added-records` summaries) exceed the budget stops at the last snapshot the budget covers and advances the watermark to it, so a backlog drains in bounded steps instead of re-reading a growing window on every poll until the watermark expires. Either way the next poll resumes from where this one stopped. A read pinned to a snapshot is never bounded: a pinned full read returns that snapshot whole, and a pinned window returns the whole window. A Delta source's change data feed window stops at the commit boundary past the budget and the watermark advances to that version; its whole reads (the first pass, `force_full`, and the fallback when the feed cannot serve a window) are never bounded. `0` disables the bound and reads the whole window in one pass. |
| `FLUREE_MATERIALIZE_FLAKE_BYTES_PER_ROW` | `108` | Estimated bytes of novelty one materialized row costs; used only to convert the novelty ceiling into the row budget above. Set this, rather than the row budget, when rows are much wider or narrower, so the budget keeps tracking the ceiling. |

**Google BigLake.** BigLake bills every request to the project named in `x-goog-user-project` and refuses one that names none, whatever the identity: user (application-default) credentials, a service account, Workload Identity Federation and the metadata server alike. Set `quota_project` on the catalog's Google auth. `fluree iceberg map` and Python's `map_iceberg` default it to the project of a `bq://projects/<P>/…` or `bl://projects/<P>/…` warehouse; an HTTP request names it. A missing one is a `403` `err:catalog/QuotaProjectRequired`. That quota project bills BigLake only: storage reads with `storage_auth: catalog` use the catalog's identity but send GCS no billing project. The minimum roles for the catalog identity, as validated against BigLake federation, are in [Google BigLake](../graph-sources/iceberg.md#google-biglake).

**Caching model.** Catalog access is cached at two scopes. Within a single query,
the first scan of a table pins its `metadata_location`, so every scan in that
query reads one consistent Iceberg snapshot even if the table commits mid-query.
Across queries, a process-wide cache reuses the catalog client (REST, AWS Glue or
S3 Tables, so a REST OAuth token — valid ~1 h — and every HTTPS connection pool
survive) and the `loadTable` response (bounded by
`FLUREE_ICEBERG_LOADTABLE_TTL_SECS`); the on-disk catalog cache keeps the table's
metadata location across restarts (bounded by
`FLUREE_ICEBERG_LOADTABLE_PTR_TTL_SECS`). Both are keyed by the source's config,
so a source re-created under the same name with another catalog never reuses the
old one's entries. On a warm server this means the
second and later queries against a table typically skip both the OAuth exchange
and the `loadTable` GET entirely. The cross-query cache always records the
catalog's current state, never a query's pinned snapshot, so pin preservation
cannot leak a stale location to other queries. The client cache is keyed by a
fingerprint of the raw config JSON: editing the config (including an inline
secret) rebuilds the client immediately, but a secret referenced by env var or
secret store is invisible to the fingerprint, so a rotation of that secret is
picked up only when the client cache entry expires
(`FLUREE_ICEBERG_REST_CLIENT_TTL_SECS`, default 15 min) — until then the reused
client keeps presenting the old credential.

**Freshness vs. latency.** Two knobs trade freshness for latency:
`FLUREE_ICEBERG_LOADTABLE_TTL_SECS` (in memory, default 60 s) and
`FLUREE_ICEBERG_LOADTABLE_PTR_TTL_SECS` (on disk, default 300 s). A new query may
read a snapshot as old as the longer of the two, and within them it does not ask
the catalog at all: a table dropped, or catalog access revoked, is noticed only
when the window passes. A REST catalog that vends credentials is asked again
sooner: past the in-memory window, a query that must read data files asks it for
fresh credentials. AWS Glue and S3 Tables vend none, so they are not asked for the
whole disk window. Object-store access is still authorized on every read. These windows are
well within typical warehouse ETL latency; lower them (or set `0`) if each query
must resolve the newest snapshot and the catalog's current permissions, at the
cost of a catalog call per query.

## Related Documentation

- [Query Peers](query-peers.md) - Peer mode and replication
- [Storage Modes](storage.md) - Storage backend details
- [Telemetry](telemetry.md) - Monitoring configuration
- [Admin and Health](admin-and-health.md) - Health check endpoints
