# server

Manage the Fluree HTTP server from the CLI. The server inherits the same `.fluree/` context (config file, storage path) as the CLI — one directory, two modes of interaction.

## Subcommands

| Subcommand | Description |
|------------|-------------|
| `run`      | Run the server in the foreground (Ctrl-C to stop) |
| `start`    | Start the server as a background process |
| `stop`     | Stop a backgrounded server |
| `status`   | Show server status (PID, address, health) |
| `restart`  | Stop and restart a backgrounded server |
| `logs`     | View server logs |

## Common Options

These options are available on `run`, `start`, and `restart`:

| Option | Description |
|--------|-------------|
| `--listen-addr <ADDR>` | Listen address (e.g., `0.0.0.0:8090`) |
| `--storage-path <PATH>` | Storage path override (local file storage) |
| `--connection-config <FILE>` | JSON-LD connection config for S3, DynamoDB, etc. |
| `--log-level <LEVEL>` | Log level (`trace`, `debug`, `info`, `warn`, `error`) |
| `--bolt-listen-addr <ADDR>` | Bolt protocol listen address (e.g., `0.0.0.0:7687`); unset = Bolt disabled |
| `--bolt-default-db <LEDGER>` | Default ledger for Bolt sessions that select no database |
| `--profile <NAME>` | Configuration profile to activate |
| `-- <ARGS>...` | Additional server flags (passed through to server config) |

`run` also takes `--memory` (see [run](#run)).

`--storage-path` and `--connection-config` are mutually exclusive. Use `--storage-path` for local file storage or `--connection-config` for remote backends (S3, DynamoDB, split storage). See [Configuration](../operations/configuration.md#connection-configuration-s3-dynamodb-etc) for details.

When no flags are provided, the server discovers its configuration using the same search as the CLI: it walks up from the current working directory looking for a `.fluree/config.toml` (or `config.jsonld`). Unlike read-only CLI commands, `run` and `start` do not fall back to the global Fluree directory: with no `.fluree/` found they exit with an error (run `fluree init` first, pass `--config`, or use `run --memory`). Server settings live under the `[server]` section. The CLI's `--config` flag is also honored.

## run

Run the server in the foreground. Logs go to stderr. Press Ctrl-C for graceful shutdown.

```bash
# Start with defaults from config.toml
fluree server run

# Override listen address
fluree server run --listen-addr 127.0.0.1:9090

# S3 + DynamoDB backend
fluree server run --connection-config /etc/fluree/connection.jsonld

# Pass through advanced server flags
fluree server run -- --cors-enabled --indexing-enabled

# Throwaway server: data in memory only, no .fluree/ needed
fluree server run --memory
```

`--memory` keeps every ledger in memory: the server needs no `.fluree/` directory, writes nothing
to the directory it runs in (not even `server.meta.json`), and loses all data when it exits. It
cannot be combined with `--storage-path` or `--connection-config`, and it replaces a storage path
set by `FLUREE_STORAGE_PATH`, a profile, or the config file, logging a warning at startup when it
does. `FLUREE_MEMORY_STORAGE=true` does the same as the flag. With no `server.meta.json`, CLI auto-routing does not see a memory server (and,
like any foreground server, it has no PID file for `status` or `stop`); use its HTTP API directly.
It suits tests and CI; see
[Throwaway server for tests and CI](../operations/running-fluree.md#throwaway-server-for-tests-and-ci).

## start

Start the server as a background daemon. Writes PID and metadata to `.fluree/` and redirects output to `.fluree/server.log`. Memory storage is foreground-only: `start` and `restart` refuse `--memory` and `FLUREE_MEMORY_STORAGE`.

```bash
# Start in background
fluree server start

# Preview resolved config without starting
fluree server start --dry-run

# Start with overrides
fluree server start --listen-addr 0.0.0.0:8090 --log-level debug
```

The `--dry-run` flag prints the fully resolved configuration (config file + env + flag overrides merged) without actually starting the server. Useful for debugging "why is it using port X?".

### One server per storage directory

A server on file storage locks its storage directory for as long as it runs. A second
`server run` or `server start` on the same directory is refused with the pid of the process that
holds it, and so is a Python process calling `fluree.connect(".fluree/storage")` meanwhile.
`start` checks before it launches anything, so a refused start leaves the running server's PID
file and `server.meta.json` alone. The lock belongs to the running process, so a crash or
`kill -9` releases it; there is nothing to clean up. Shared-storage query peers and Raft nodes
open a directory that other processes use on purpose, and take no lock.

Most CLI commands are sent through the running server ([Auto-Routing](#auto-routing)). A command
that opens the storage itself, because it has no way through a server yet or ran with `--direct`,
meets the server's lock and is refused, saying which. See
[One process per directory](../operations/storage.md#one-process-per-directory).

## stop

Stop a backgrounded server by sending SIGTERM and waiting for graceful shutdown (up to 10 seconds).

```bash
fluree server stop

# Force kill after timeout
fluree server stop --force
```

## status

Check whether the server is running. Shows PID, listen address, uptime, storage path, and performs an HTTP health check.

```bash
fluree server status
```

Example output:

```
ok: Server is running
  pid:          12345
  listen_addr:  0.0.0.0:8090
  storage_path: /path/to/.fluree/storage
  started_at:   2026-02-16T10:30:00Z
  uptime:       2h 15m 30s
  health:       ok
  log:          /path/to/.fluree/server.log
```

When using `--connection-config`, the status shows the connection config path instead of the storage path:

```
ok: Server is running
  pid:          12345
  listen_addr:  0.0.0.0:8090
  connection:   /etc/fluree/connection.jsonld
  started_at:   2026-02-16T10:30:00Z
  uptime:       2h 15m 30s
  health:       ok
```

## restart

Stop and restart a backgrounded server. Recovers the original arguments from `.fluree/server.meta.json`. New flag overrides can be applied on restart.

```bash
fluree server restart

# Restart with a different log level
fluree server restart --log-level debug
```

## logs

View server log output from `.fluree/server.log`.

```bash
# Last 50 lines (default)
fluree server logs

# Last 100 lines
fluree server logs -n 100

# Follow (like tail -f)
fluree server logs -f
```

## Auto-Routing

When a local server is running on the project's storage (started with `fluree server start` or
`fluree server run`), CLI commands that can run through a server are **sent through its HTTP API**
instead of opening the storage beside it. This applies to:

- ledger commands: `query`, `insert`, `upsert`, `update`, `load`, `show`, `info`, `reindex`,
  `sweep`, `graph`, `sync`, `model` and the `branch` subcommands;
- `create` (including `--from`, which uploads the file for a server-side import), and `use`,
  which asks the server whether the ledger exists;
- connection-wide commands: `list`, `log`, `history`, `export`, `drop`, `dropped`, `context`,
  `bm25`, `sql`, `delta`, `iceberg` and `multi-query`.

The CLI finds the server through `.fluree/server.meta.json`, which the server writes when it starts
and removes when it stops. It routes to that server only when it serves the storage this project's
commands would otherwise open, so a server started on another `--storage-path` is left alone, and
only while it runs. A server on file storage runs for as long as it holds that storage's lock; for
any other server, such as one on a connection config, its process must be alive and a Fluree
server. The choice is made before anything opens the storage. When a command is routed, you'll see
a hint on stderr:

```
  server: routing through local server at 0.0.0.0:8090 (use --direct to bypass)
```

A ledger the server doesn't hold still resolves to a tracked remote of that name, if there is one.

### Opting out

Use the `--direct` global flag to bypass auto-routing and execute directly via the CLI's file-based path:

```bash
# Route through server (default when server is running)
fluree query 'SELECT * WHERE { ?s ?p ?o } LIMIT 10'

# Bypass server, execute directly
fluree query --direct 'SELECT * WHERE { ?s ?p ?o } LIMIT 10'
```

### Crash detection

If the server has crashed or been killed, the CLI finds its storage no longer locked (or, for a
server that does not lock its storage, its PID gone) and falls back to direct execution with a
notice. For a server on file storage this holds even once the system has given its PID to another
process:

```
  notice: local server (pid 12345) is no longer running; executing directly
```

The same happens, with its own notice, when `server.meta.json` names a server on other storage.

Use `fluree server status` to check server health, or `fluree server logs` to view crash output.

## Runtime Files

When a background server is running, these files are created in the `.fluree/` data directory:

| File | Description |
|------|-------------|
| `server.pid` | PID of the background server process |
| `server.log` | stdout + stderr from the background server |
| `server.meta.json` | Metadata for `restart` and `status` (PID, address, args, start time, and the storage root the server locks) |

These files are cleaned up automatically by `fluree server stop`.

## Configuration

The server uses the same config file as the CLI (discovered via walk-up or global fallback — see above). Server-specific settings live under the `[server]` section:

```toml
[server]
listen_addr = "0.0.0.0:8090"
storage_path = "/var/lib/fluree"
log_level = "info"
cors_enabled = true
# cache_max_mb = 4096  # global cache budget (MB); default: tiered by RAM (<4GB: 30%, 4-8GB: 40%, >=8GB: 35%)
# cache_dictionary_max_mb = 2048  # encrypted storage: part of the cache budget for whole dictionary packs, given back if unusable; default: 60%

[server.indexing]
enabled = true
reindex_min_bytes = 100_000
# reindex_max_bytes defaults to 20% of system RAM; uncomment to override
# reindex_max_bytes = 536_870_912  # 512 MB
```

For S3/DynamoDB backends, use `connection_config` instead of `storage_path`:

```toml
[server]
connection_config = "/etc/fluree/connection.jsonld"
cache_max_mb = 4096

[server.indexing]
enabled = true
```

Indexing settings live under the `[server.indexing]` subsection, not directly on `[server]`. Authentication settings similarly use `[server.auth.events]`, `[server.auth.data]`, etc.

See [Configuration](../operations/configuration.md) for the full list of server options.

## Feature Flags

The `server` subcommand requires the `server` Cargo feature (enabled by default). If compiled without it:

```bash
fluree server run
# error: server support not compiled. Rebuild with `--features server`.
```

S3/DynamoDB support via `--connection-config` requires the `aws` feature, which
is **on by default** for the CLI (and the published Docker image). It is dormant
unless an AWS backend is configured. To build a CLI *without* it:

```bash
cargo build -p fluree-db-cli --no-default-features --features server,iceberg,shacl
```

Running as a member of a [Raft cluster](../operations/raft-clusters.md) requires the `raft`
feature, also **on by default**. It is dormant unless the server's configuration
enables Raft; a build without the feature refuses to start when it does.

Without this feature, S3 storage configs in the connection config will produce a clear error at startup.
