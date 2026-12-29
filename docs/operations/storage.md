# Storage Modes

Fluree supports four storage modes, each optimized for different deployment scenarios. This document provides detailed information about each storage mode and guidance for choosing the right one.

## Storage Modes

### Memory Storage

In-memory storage for development, testing, and CI. Start the server with `--memory`
(or set `FLUREE_MEMORY_STORAGE=true`):

```bash
fluree server run --memory
```

The server needs no `.fluree/` directory, writes nothing to the directory it runs in, and loses
every ledger when it exits. See
[Throwaway server for tests and CI](running-fluree.md#throwaway-server-for-tests-and-ci).

A connection config whose storage node has no backend fields also selects memory storage:

```json
{
  "@context": {"@vocab": "https://ns.flur.ee/system#"},
  "@graph": [{
    "@id": "conn",
    "@type": "Connection",
    "indexStorage": {"@id": "mem", "@type": "Storage"}
  }]
}
```

```bash
fluree server run --connection-config memory.jsonld
```

**Characteristics:**
- Data stored in RAM only
- No persistence (data lost on restart)
- Fastest performance
- No external dependencies

**Use Cases:**
- Local development
- Tests and CI runs
- Temporary/ephemeral databases
- Prototyping

**Limitations:**
- No durability (data lost on crash/restart)
- Limited by available RAM
- Single process only

### File Storage

Local file system storage (the server's default, at `.fluree/storage` when no path is given):

```bash
fluree server run --storage-path /var/lib/fluree
```

**Characteristics:**
- Data persisted to local disk
- Survives server restarts
- Good performance (SSD recommended)
- Simple setup

**Use Cases:**
- Single-server production
- Development with persistence
- Edge deployments
- Small to medium scale

**Limitations:**
- Single machine only
- No built-in replication
- Limited by disk capacity
- No cross-region support

### AWS Storage

Distributed storage using S3 and DynamoDB. Buckets, DynamoDB table, and region are set in a
JSON-LD connection config file (requires a server built with the `aws` feature); see the
[example in Configuration](configuration.md#connection-configuration-s3-dynamodb-etc) and the
[connection config reference](../reference/connection-config-jsonld.md):

```bash
fluree server run --connection-config /etc/fluree/connection.jsonld
```

**Characteristics:**
- Distributed, scalable storage
- Multi-process coordination
- Cross-region replication
- High durability (99.999999999%)

**Use Cases:**
- Multi-server production
- High availability requirements
- Geographic distribution
- Cloud-native applications

**Limitations:**
- Requires AWS account
- Higher latency than local storage
- Usage costs
- More complex setup

For cloud and serverless deployments, commit and index storage can be split.
Prefer Standard S3 for commits because commits are the durable source of truth.
Indexes are reproducible from commits, so they can use either Standard S3 or S3
Express One Zone depending on latency and cost requirements. See
[Serverless Storage Choices](serverless-storage.md) for benchmark-backed guidance.

### IPFS Storage (experimental, Rust API only)

Content-addressed storage in IPFS through a local Kubo node. It is available only to programs
that embed Fluree through the Rust API (`FlureeBuilder::build_ipfs`, with the `ipfs` feature on
`fluree-db-api`). The server and CLI cannot use it, and a connection config cannot select it: a
storage node with `ipfsApiUrl` is rejected.

The builder keeps the nameservice in memory, so blocks persist in IPFS but a restarted process no
longer knows each ledger's current commit. Use it to publish and fetch content-addressed Fluree
data, not as durable primary storage.

See the [IPFS Storage Guide](ipfs-storage.md) for setup and details.

## Storage Architecture

### Memory Storage

```text
┌──────────────────────┐
│   Fluree Process     │
│  ┌────────────────┐  │
│  │  Hash Map      │  │
│  │  (In Memory)   │  │
│  └────────────────┘  │
└──────────────────────┘
```

All data in process memory.

### File Storage

```text
┌──────────────────────┐
│   Fluree Process     │
│  ┌────────────────┐  │
│  │   File I/O     │  │
│  └────────┬───────┘  │
└───────────┼──────────┘
            │
     ┌──────▼──────┐
     │ File System │
     │  /var/lib/  │
     │   fluree/   │
     └─────────────┘
```

Data persisted to local files.

### AWS Storage

```text
┌──────────────────────┐  ┌──────────────────────┐
│   Fluree Process 1   │  │   Fluree Process 2   │
│  ┌────────────────┐  │  │  ┌────────────────┐  │
│  │  AWS SDK       │  │  │  │  AWS SDK       │  │
│  └────────┬───────┘  │  │  └────────┬───────┘  │
└───────────┼──────────┘  └───────────┼──────────┘
            │                         │
            └────────┬────────────────┘
                     │
          ┌──────────▼──────────┐
          │     AWS Cloud       │
          │  ┌──────┐  ┌──────┐│
          │  │  S3  │  │Dynamo││
          │  └──────┘  └──────┘│
          └─────────────────────┘
```

Multiple processes coordinate via AWS.

### IPFS Storage

```text
┌──────────────────────┐
│   Fluree Process     │
│  ┌────────────────┐  │
│  │  IpfsStorage   │  │
│  │  (HTTP client) │  │
│  └────────┬───────┘  │
└───────────┼──────────┘
            │ HTTP RPC
     ┌──────▼──────┐
     │  Kubo Node  │
     │  (IPFS)     │
     └──────┬──────┘
            │ libp2p
     ┌──────▼──────┐
     │  IPFS P2P   │
     │  Network    │
     └─────────────┘
```

Data stored as content-addressed blocks in IPFS via Kubo (Rust API only; the nameservice is in memory).

## Storage Encryption

Fluree supports transparent AES-256-GCM encryption for data at rest. When enabled, every blob written through the storage layer is encrypted; the nameservice stays plaintext.

### Enabling Encryption

```bash
# Generate a 32-byte encryption key
export FLUREE_ENCRYPTION_KEY=$(openssl rand -base64 32)
```

Configure via JSON-LD (file storage). Nodes are located by `@id`, so give
every node one:

```json
{
  "@context": {
    "@base": "https://ns.flur.ee/config/connection/",
    "@vocab": "https://ns.flur.ee/system#"
  },
  "@graph": [
    {
      "@id": "storage",
      "@type": "Storage",
      "filePath": "/var/lib/fluree",
      "AES256Key": {"envVar": "FLUREE_ENCRYPTION_KEY"}
    },
    {"@id": "connection", "@type": "Connection", "indexStorage": {"@id": "storage"}}
  ]
}
```

For S3 storage with encryption:

```json
{
  "@context": {
    "@base": "https://ns.flur.ee/config/connection/",
    "@vocab": "https://ns.flur.ee/system#"
  },
  "@graph": [
    {
      "@id": "storage",
      "@type": "Storage",
      "s3Bucket": "my-fluree-bucket",
      "AES256Key": {"envVar": "FLUREE_ENCRYPTION_KEY"}
    },
    {"@id": "publisher", "@type": "Publisher", "dynamodbTable": "fluree-nameservice"},
    {
      "@id": "connection",
      "@type": "Connection",
      "indexStorage": {"@id": "storage"},
      "primaryPublisher": {"@id": "publisher"}
    }
  ]
}
```

**Key Features:**
- AES-256-GCM authenticated encryption
- Works with memory, file and S3 storage (not IPFS). Every terminal build method applies a
  configured key except `build_ipfs()`, which rejects one, and `build_with()`, which leaves it
  to the caller
- Key sets and in-place key rotation; see [Key Rotation](../security/encryption.md#key-rotation)
- Transparent encryption/decryption on read/write
- Portable ciphertext format (encrypted data can be moved between backends)
- Environment variable support for key configuration
- The binary-index disk cache is bypassed, so no decrypted artifact is written
  outside the encrypted storage (the nameservice stays plaintext)

See [Storage Encryption](../security/encryption.md) for full documentation.

## File Storage Details

### Directory Structure

```text
/var/lib/fluree/
├── .fluree-lock                  # Held by the server or Python process that has the directory open
├── ns@v3/                        # Nameservice records
│   ├── @format.json              # Nameservice format
│   ├── @dropped/                 # Dropped ledgers, by instance id
│   ├── mydb/
│   │   ├── @binding.json         # Which instance holds the name, and its branches
│   │   ├── main.json             # Branch record: heads, status, fence
│   │   └── dev.json
│   └── customers/
│       └── ...
├── mydb/
│   ├── @01JB8ZK4X5Y6Z7A8B9C0D1E2F3/   # One incarnation of the name, by instance id
│   │   ├── main/
│   │   │   ├── commit/           # Commit blobs (*.fcv2)
│   │   │   ├── txn/              # Transaction metadata (*.json)
│   │   │   ├── config/           # Ledger config blobs
│   │   │   └── index/
│   │   │       ├── roots/        # Index root descriptors (*.fir6)
│   │   │       ├── objects/
│   │   │       │   ├── branches/
│   │   │       │   ├── leaves/
│   │   │       │   └── history/
│   │   │       ├── garbage/
│   │   │       ├── stats/
│   │   │       └── spatial/
│   │   ├── dev/
│   │   │   └── ...
│   │   └── @shared/
│   │       └── dicts/            # Dictionaries shared by all branches
│   └── @01JC2QW7.../             # The next mydb, created after that one was dropped
└── graph-sources/                # Graph sources
    └── products-search/
        └── main/
            ├── mapping/
            └── snapshots/
```

Every ledger lives in a folder of its own under its name: dropping a ledger and
creating another under the same name never mixes their data, and backing up
`mydb/` captures every incarnation. A ledger created by a release before name
bindings (4.2 and earlier) keeps its data at the name itself — `mydb/main/…`,
`mydb/@shared/…` — and goes on working there.

### Upgrading from a release before name bindings

Releases 4.2 and earlier keep the nameservice under `ns@v2/`. The first start of
this release copies it to `ns@v3/` and binds each ledger to its name where its
data already is; no ledger data is moved. It then retires `ns@v2/`, keeping its
files under `ns@v2.bak/`, so a 4.2 process still running against the store
fails rather than writing where this release never looks. Every process that
shares the store must be upgraded together. See
[Upgrading from 4.2 and earlier](upgrading-from-4.2.md).

### File Formats

**Nameservice (JSON):**
```json
{
  "ledger_id": "mydb:main",
  "name": "mydb",
  "branch": "main",
  "commit_t": 150,
  "index_t": 145,
  "commit_head_id": "bafybeig...commitT150",
  "index_head_id": "bafybeig...indexRootT145",
  "retracted": false
}
```

**Commits (Binary):**
- Compressed flake data
- Transaction metadata
- Cryptographic signatures

**Indexes (Binary):**
- Root descriptors, branch manifests, leaf pages, and history sidecars
- Optimized for query performance

**Shared dictionaries (Binary):**
- Cross-branch dictionary blobs under `{ledger}/@shared/dicts/`
- May be referenced by more than one branch of the same ledger

### File System Requirements

**Minimum:**
- 10 GB free space
- SSD recommended (HDD acceptable)
- Sufficient IOPS for workload

**Recommended:**
- 100 GB+ free space
- NVMe SSD
- High IOPS capability
- Regular backups

### One process per directory

A file storage directory is used by one process at a time; threads within it share it. Two
processes on one directory are not coordinated: each serves its own cached view of the ledgers,
and both index and clean up the same files. To use one directory from several processes, run a
[server](running-fluree.md) on it and send their requests to the server.

Every process that opens a file storage directory locks it for as long as it has it open,
through a `.fluree-lock` file at its root: a Fluree server, a CLI command, the Python package, and
a Rust program. Another process that opens the directory meanwhile is refused, with the process id
of the one that holds it. The lock belongs to the running process, so a crash or `kill -9`
releases it; the file left behind means nothing. Shared-storage query peers and Raft nodes, which
share a directory with other processes on purpose, take no lock.

CLI commands often run side by side, each holding the directory only for its own short run, so a
command that finds it held waits for it: up to 30 seconds, or `FLUREE_STORAGE_LOCK_WAIT_SECS`
(`0` refuses at once). With a server running on the directory, most commands are sent through it
and never open the directory (see [Auto-Routing](../cli/server.md#auto-routing)). The rest, and
any command run with `--direct`, are refused at once, since the server holds the directory for as
long as it runs: `index`, `verify`, `config set-origins`, `graphql`, `track add`, `materialize`,
`doc`, and the commands that copy ledgers between servers (`clone`, `pull`, `push`, `fetch`,
`publish`). Stop the server to run them. `fluree memory` keeps its ledger in memory, rebuilt from `.fluree-memory/*.ttl`, and
never opens the directory.

A Rust program that reads a directory another process owns opts out with
`FlureeBuilder::without_storage_lock()`.

A filesystem that cannot lock (some network and FUSE mounts) fails to open. Set
`FLUREE_STORAGE_ALLOW_UNLOCKED=true` to open it anyway, without protection from a second process.
Any other error taking the lock, such as a lock file the process may not write, fails the open too.

A lock keeps out only the processes whose operating system sees it. A container and its host that
share a directory through a Docker Desktop bind mount both take the lock without error, as do two
machines on an NFS mount with local-only locking (`nolock` or `local_lock`). Neither is refused, so
make sure only one of them opens the directory.

### Durability

**Filesystem syncing (FSYNC) is on by default.** Fluree flushes committed data
to durable storage so acknowledged commits survive a process crash or power
loss. No configuration is needed to enable it.

To turn FSYNC off, set this environment variable before starting Fluree:

```bash
export FLUREE_STORAGE_FSYNC=0
```

With FSYNC off, writes reach the operating system's page cache without waiting
for a disk flush. This can improve performance for development, benchmarks, or
restartable imports, but a power loss or kernel panic can lose acknowledged
commits. Keep FSYNC on for data you need to retain.

To turn it back on, set `FLUREE_STORAGE_FSYNC=1` and restart Fluree. The environment
variable overrides the storage node's `durability` setting and applies only to
local file storage; it does not disable Raft log flushing.

With FSYNC on, Fluree keeps a short write-ahead log in `.fluree-wal/` under the
storage root (one per node in a Raft cluster, under `.fluree-wal/owners/`). Log
segments are written with zeros ahead of use so that each flush carries only
data. A segment's size follows recent write volume, up to 8 MiB, and flushed
segments are removed within about a second, so the log typically occupies one
or two segments. On Linux, removing flushed segments syncs the entire filesystem
holding the root. Other heavy writers on that filesystem, such as a large import
or another service, can therefore slow it. Put the storage root on its own
volume for predictable commit latency.

Writes remain atomic with either setting: readers do not see partially written
files.

Because the staged file is moved into place, each write gives the destination a
new inode. Ownership, permissions, ACLs and hard links applied to a *path* are
therefore dropped on the next write to that path — set them on the containing
directory instead. This is immaterial for content-addressed blobs, which are
written once and never rewritten, but it applies to the paths that are updated
in place: nameservice head refs and ledger config.

Configuration details: [Connection config (JSON-LD)](../reference/connection-config-jsonld.md#durability)
and [Configuration](configuration.md).

### Staging files left by a crash

Because writes stage alongside the destination, a process killed between
staging the bytes and moving them into place leaves the staged copy behind,
named `<file>.<pid>.<token>.<seq>.tmp`. These are never served — listings skip
them, so they can't be read back as content — but they are a full copy of the
object being written, and a crash loop produces one per attempt.

Starting a file-backed Fluree instance — opening a connection, or building an
API client — reclaims them. The sweep is a deliberate startup action, taken
explicitly by those startup paths: merely constructing a storage handle (as a
test or an inspection tool might, on a directory it does not own) never
deletes anything. The sweep is also deliberately timid, because the directory
it walks is shared — by other instances in a multi-instance deployment, and by
other subsystems even in a single process:

- Only files named the way this backend's own staging writer names them are
  considered at all. `.tmp` is a suffix, not a namespace — the indexer, the
  disk cache, the nameservice and the Raft log all stage under it, and the
  nameservice writes into this same tree. Anything whose name doesn't parse as
  ours is ignored outright, whatever its age.
- A staging file carrying **this process's token** is never removed, at any
  age. In flight and already-leaked look identical from a directory entry.
  Staging files written by a pre-token build (v4.1.5/v4.1.6) carry a pid where
  the token now sits, so this rule cannot recognize them as anyone's — for
  those, the 24-hour rule below is the only protection. The deployment where
  that matters is a rolling upgrade, with an old-format process still staging
  into the shared tree.
- A staging file **modified within the last 24 hours** is never removed. A
  staging write is a single write of one in-memory buffer, so a day is far past
  any real one.
- Anything the sweep can't classify — an unparseable name, an entry it can't
  stat, an mtime in the future — is kept.

What this does *not* do is coordinate with other processes. It is an age
heuristic, not a lease: it compares another host's clock against this one's,
and a foreign staging write that somehow stayed open for over a day would be
unlinked. Even then nothing is corrupted — on POSIX the writer keeps its open
descriptor, so only its final rename fails and the write reports an error.

The walk runs at most once per directory per process, and is handed to a
background thread when one is available, so startup never waits on it.

It is also bounded, at 100,000 directory entries by default — a walk bounded in
entries is not bounded in wall-clock on a network mount, where every directory
read is a round trip. **Exhausting that budget is not a deferral.** The walk
restarts from the top each time with no cursor and never removes content files,
so if the first 100,000 entries it encounters are content, every subsequent
start re-walks those same entries and the orphans beyond them are never
reached. That case logs at `warn`; if you see it, raise
`FLUREE_STORAGE_TMP_SWEEP_BUDGET` past the number of files under the directory.
That variable only ever *sizes* the walk — an unparseable value, or `0`, keeps
the 100,000 default rather than meaning "don't walk". Turning the sweep off is
the other variable's job.

Set `FLUREE_STORAGE_TMP_SWEEP=0` to skip the sweep entirely — worth doing if
you want a crash's leftovers preserved for a post-mortem.

## AWS Storage Details

### S3 Structure

```text
s3://fluree-prod-data/
├── ns@v3/                        # Nameservice, when it is S3-backed
├── mydb/
│   └── @01JB8ZK4X5Y6Z7A8B9C0D1E2F3/
│       ├── main/
│       │   ├── commit/
│       │   ├── txn/
│       │   ├── config/
│       │   └── index/
│       │       ├── roots/
│       │       ├── objects/
│       │       │   ├── branches/
│       │       │   ├── leaves/
│       │       │   └── history/
│       │       ├── garbage/
│       │       ├── stats/
│       │       └── spatial/
│       └── @shared/
│           └── dicts/
└── graph-sources/
    └── products-search/
        └── main/
            ├── mapping/
            └── snapshots/
```

### DynamoDB Schema

The nameservice uses a DynamoDB table with a **composite primary key** (`pk` + `sk`) for ledger and graph source metadata coordination. Each ledger or graph source is stored as multiple items (one per concern) under the same partition key.

See [DynamoDB Nameservice Guide](dynamodb-guide.md) for:
- Complete table schema with composite-key layout
- Table creation scripts (AWS CLI, CloudFormation, Terraform)
- GSI setup for listing by kind
- Local development setup with LocalStack
- Production considerations and troubleshooting

**Quick Reference:**
```text
Table: fluree-nameservice
Primary Key: pk (String, ledger-id) + sk (String, concern)
Sort Key Values: meta, head, index, config, status
GSI1 (gsi1-kind): kind (HASH) + pk (RANGE)
Items per ledger: 5 (meta, head, index, config, status)
Items per graph source: 4 (meta, config, index, status)
```

### AWS Permissions

Required IAM permissions:

**S3:**
```json
{
  "Effect": "Allow",
  "Action": [
    "s3:GetObject",
    "s3:PutObject",
    "s3:ListBucket",
    "s3:DeleteObject"
  ],
  "Resource": [
    "arn:aws:s3:::fluree-prod-data",
    "arn:aws:s3:::fluree-prod-data/*"
  ]
}
```

**DynamoDB:**
```json
{
  "Effect": "Allow",
  "Action": [
    "dynamodb:GetItem",
    "dynamodb:PutItem",
    "dynamodb:UpdateItem",
    "dynamodb:DeleteItem",
    "dynamodb:Query",
    "dynamodb:BatchGetItem",
    "dynamodb:BatchWriteItem"
  ],
  "Resource": [
    "arn:aws:dynamodb:us-east-1:*:table/fluree-nameservice",
    "arn:aws:dynamodb:us-east-1:*:table/fluree-nameservice/index/gsi1-kind"
  ]
}
```

### Cost Considerations

**S3 Costs:**
- Storage: ~$0.023/GB/month (Standard)
- PUT requests: ~$0.005/1000 requests
- GET requests: ~$0.0004/1000 requests

**DynamoDB Costs:**
- Provisioned: ~$0.25/WCU/month + $0.05/RCU/month
- On-Demand: ~$1.25/million writes + $0.25/million reads

**Typical Monthly Costs (medium deployment):**
- S3: $50-200 (depending on data size)
- DynamoDB: $10-50 (depending on traffic)
- Total: $60-250/month

## Choosing a Storage Mode

### Decision Matrix

| Requirement | Memory | File | AWS | IPFS (Rust API) |
|-------------|--------|------|-----|------|
| **Development** | Best | Good | Overkill | Experimental |
| **Single server** | No | Best | Overkill | No |
| **Multi-server** | No | No | Best | No |
| **Persistence** | No | Yes | Yes | Blocks only; ledger heads are in memory |
| **Cloud-native** | No | No | Yes | No |
| **Decentralized** | No | No | No | Blocks can replicate |
| **Cost** | Free | Free | Monthly | Free |
| **Setup complexity** | Trivial | Simple | Complex | Moderate |
| **Performance** | Fastest | Fast | Good | Good |
| **Durability** | None | Local | 11 9's | Blocks: network-wide; ledger heads: none |

### Recommendations

**Use Memory when:**
- Developing locally
- Running tests
- Data is temporary
- Maximum performance needed

**Use File when:**
- Single server deployment
- Local persistence needed
- Simple setup preferred
- Predictable costs important

**Use AWS when:**
- Multiple servers needed
- High availability required
- Geographic distribution needed
- Cloud-native architecture

**Use IPFS when:**
- You embed Fluree through the Rust API and want to publish or fetch content-addressed Fluree
  data through IPFS, and don't need ledgers to survive a restart

## Switching Storage Modes

### Memory to File

Export from the running system and import into the new one:

```bash
# Export from memory
curl -X POST http://localhost:8090/v1/fluree/export/mydb:main \
  -H "Content-Type: application/json" \
  -d '{"format": "jsonld"}' > mydb-export.jsonld

# Stop memory server, start file server
fluree server run --storage-path /var/lib/fluree

# Import to file storage
curl -X POST "http://localhost:8090/v1/fluree/insert?ledger=mydb:main" \
  --data-binary @mydb-export.jsonld
```

### File to AWS

Copy files to S3 and create the nameservice table:

```bash
# Copy data directory to S3
aws s3 sync /var/lib/fluree/ s3://fluree-prod-data/

# Create DynamoDB table (see docs/operations/dynamodb-guide.md for full schema)
aws dynamodb create-table \
  --table-name fluree-nameservice \
  --attribute-definitions \
    AttributeName=pk,AttributeType=S \
    AttributeName=sk,AttributeType=S \
    AttributeName=kind,AttributeType=S \
  --key-schema \
    AttributeName=pk,KeyType=HASH \
    AttributeName=sk,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

# Start AWS-backed server (S3 bucket + DynamoDB table named in the connection config)
fluree server run --connection-config /etc/fluree/connection.jsonld
```

### AWS to File

Download from S3:

```bash
# Download data from S3
aws s3 sync s3://fluree-prod-data/ /var/lib/fluree/

# Start file-backed server
fluree server run --storage-path /var/lib/fluree
```

## Backup and Recovery

A Raft cluster is backed up while it runs with [`fluree backup`](../cli/backup.md), into a repository on any storage, and restored from one into a new cluster. See [Backup and restore](raft-clusters.md#backup-and-restore). The approaches below are for a single server.

### Memory Storage

No native backup (data is ephemeral):

```bash
# Export ledger
curl -X POST http://localhost:8090/v1/fluree/export/mydb:main \
  -H "Content-Type: application/json" \
  -d '{"format": "jsonld"}' > backup.jsonld
```

### File Storage

Backup data directory:

```bash
# Stop server (recommended)
systemctl stop fluree

# Backup
tar -czf fluree-backup-$(date +%Y%m%d).tar.gz /var/lib/fluree/

# Start server
systemctl start fluree
```

For online backups, prefer storage-level snapshots or object-store versioning.
The standalone server does not currently expose HTTP read-only toggle endpoints.

### AWS Storage

Use S3 versioning and lifecycle policies:

```bash
# Enable versioning
aws s3api put-bucket-versioning \
  --bucket fluree-prod-data \
  --versioning-configuration Status=Enabled

# Configure lifecycle
aws s3api put-bucket-lifecycle-configuration \
  --bucket fluree-prod-data \
  --lifecycle-configuration file://lifecycle.json
```

DynamoDB backups:

```bash
# Enable point-in-time recovery
aws dynamodb update-continuous-backups \
  --table-name fluree-nameservice \
  --point-in-time-recovery-specification PointInTimeRecoveryEnabled=true
```

## Troubleshooting

### File Storage

**Permission Errors:**
```bash
sudo chown -R fluree:fluree /var/lib/fluree
chmod -R 755 /var/lib/fluree
```

**Disk Full:**
```bash
# Check space
df -h /var/lib/fluree

# Force a full index refresh
curl -X POST http://localhost:8090/v1/fluree/reindex \
  -H "Content-Type: application/json" \
  -d '{"ledger": "mydb:main"}'
```

### AWS Storage

**Connection Errors:**
- Verify AWS credentials
- Check IAM permissions
- Verify S3 bucket exists
- Check DynamoDB table exists

**Throttling:**
- Increase DynamoDB capacity
- Use provisioned capacity mode
- Implement retry logic

## Related Documentation

- [Configuration](configuration.md) - Configuration options
- [IPFS Storage Guide](ipfs-storage.md) - IPFS/Kubo setup and configuration
- [DynamoDB Nameservice Guide](dynamodb-guide.md) - DynamoDB-specific setup
- [Getting Started: Server](../getting-started/quickstart-server.md) - Initial setup
- [Admin and Health](admin-and-health.md) - Administrative operations
