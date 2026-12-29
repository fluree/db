# Raft clusters (replicated transaction servers)

This guide is for operators who want to run `fluree-server` as a Raft-replicated cluster instead of a single-node transaction server. In this mode every node accepts client traffic, but writes are committed through a Raft log so the cluster survives the loss of any minority of nodes.

Coverage:

- [When to use Raft mode](#when-to-use-raft-mode)
- [Architecture](#architecture)
- [Per-node configuration](#per-node-configuration)
- [Bootstrapping a 3-node cluster](#bootstrapping-a-3-node-cluster)
- [Day-2 operations](#day-2-operations)
- [Backup and restore](#backup-and-restore)
- [Admin HTTP surface](#admin-http-surface)
- [Client traffic and follower forwarding](#client-traffic-and-follower-forwarding)
- [Failure modes](#failure-modes)
- [Operational constraints and limits](#operational-constraints-and-limits)
- [Security notes](#security-notes)

For how Raft write availability fits with horizontal query scaling, serverless
compute, and cross-cloud recovery, see
[Scaling and resilience architecture](scaling-and-resilience.md).

For the deeper architecture (log entry types, snapshot model, queue/worker design), see the design doc: [Raft command queue and replicated state machine](../design/raft-command-queue.md).

## When to use Raft mode

Use it when:

- you need high availability for writes (single-node loss must not stop transactions),
- you can put all nodes behind one shared, content-addressed storage backend (typically S3, or a shared file mount in a homogeneous cluster),
- you can give each node a stable identity (node id) and a stable VPC-internal address for inter-node RPC.

Do **not** use Raft mode for:

- single-node deployments — the overhead of running a 1-node cluster is needless complexity. Use the default `transaction` server role instead.
- query-only replicas — `--server-role peer` already solves that, with lighter operational overhead.
- proxy-storage peers — Raft mode replicates writes through the log, which is the opposite of proxy mode (which forwards writes to a remote transaction server). Validation rejects the combination at startup.

## Architecture

A Fluree Raft cluster is a replicated state machine over an [openraft](https://github.com/databendlabs/openraft) log. Every node runs the same state machine; the leader is the only node that proposes new log entries. The state machine's job is to replicate **nameservice state** — branch heads, ledger lifecycle, and a deduplicating idempotency cache — not the commit blobs themselves. Commit blobs live in the shared content-addressed storage backend (CAS) and the log carries content identifiers, not payloads.

This split is the central architectural choice: the Raft log stays narrow (CIDs, branch ids, queue positions) while the heavy bytes (commit envelopes, index artifacts) ride the CAS that every node already needs to reach. A follower that has applied a log entry can serve reads of the new head as soon as the relevant blob arrives from CAS — without an openraft RPC.

### Two-listener topology

Each node listens on **two ports**:

| Port                                              | Default     | Faces        | Routes                                                | Auth                                                              |
| ------------------------------------------------- | ----------- | ------------ | ----------------------------------------------------- | ----------------------------------------------------------------- |
| Client (`--listen-addr`)                          | `0.0.0.0:8080` | Public / load balancer | `/fluree/*`, `/api/*`, `/admin/*`, etc.                | Same as single-node: `--events-auth-*`, `--data-auth-*`, `--admin-auth-*` |
| Raft (`--raft-listen-addr`)                       | (no default; required) | VPC-internal | `/raft/*` (inter-node RPC), `/cluster/*` (admin) | `/raft/*`: none (network trust). `/cluster/*`: `--admin-auth-mode` |

The client port is the public surface and behaves identically to a non-Raft `fluree-server` — reads work on every node, writes are accepted but transparently forwarded to the current leader by middleware. The Raft port is for inter-node openraft traffic plus operator-facing cluster admin; expose it only on a trusted network segment.

### Embedding without `fluree-server`

Everything above is reachable from a process that embeds the engine
directly. `fluree_db_consensus::raft::integration::RaftIntegration::bootstrap`
builds the consensus half; `FlureeBuilder::build_client_with_nameservice`
builds the engine against the replicated nameservice, with
`with_storage_wal_owner(<node id>)` on file storage so the node journals the
shared store under a log of its own and takes no lock on it;
`fluree_db_consensus::raft::embedded::EmbeddedRaftNode::attach` wires the
two and starts the per-node tasks. The routers carry no path prefix, so the
host nests them wherever it likes — `/raft/nameservice` beside other groups
on one listener, say — and registers that prefix as the node's raft address
in membership. Serve that listener with `RaftIntegration::serve_private`, which
runs it on Raft's own threads: served from the host's, a node whose
transactions hold every thread answers no heartbeat, and the others elect a new
leader. Writes must go through `EmbeddedRaftNode::committer`, not the
engine handle. `fluree-db-consensus/tests/it_embedded_node.rs` is a complete
worked example with no server dependency.

**`cluster_admin_router()` carries no authentication.** It exposes
membership changes — adding and removing voters. `fluree-server` layers
`require_admin_token` over `/cluster/*`; an embedding host mounting the
router itself gets no such protection and must wrap it in its own
authorization, or mount it only on an interface it trusts.

### Submission flow (writes)

Writes follow a four-stage path inside the cluster. Only one of the four is tied to the leader; the heavy one is deliberately not:

1. **Forward.** The follower-forward middleware reads `raft.current_leader()`; if this node is not the leader, the request is re-issued as an HTTP call against the leader's `client_addr` (looked up from the membership the cluster replicates) and the leader's response is relayed back to the client verbatim.
2. **Enqueue.** On the leader, the `QueuedTransactor` builds a `QueuedRequest` envelope (the full request body), writes it to the shared CAS, and proposes a `Command::EnqueueCommand` carrying the envelope's CID + body hash. The state machine appends a `QueueEntry` to the target branch's FIFO and assigns a `queue_id`. The transactor arms interest on the per-process `WaiterMap`.
3. **Stage and commit — on whichever node owns the branch.** Every node runs a worker supervisor. Each branch is assigned to one node by rendezvous hashing its key over the worker-eligible voters (`fluree_raft_core::ownership`), so a follower routinely owns branches. The owning node's worker polls that branch's queue, fetches the envelope from CAS, stages the work via its in-process `Fluree` API, writes the resulting commit blob — which can be large — **directly to the shared CAS**, stashes a typed `AppliedReceipt` in its `StagedReceiptMap`, and publishes the head advance. On the leader that is a local `Command::ApplyHead` proposal; on a follower it is ferried to the leader over `POST /raft/apply_staged_commit`, carrying only the CID.
4. **Apply and resolve.** The state-machine adapter applies `ApplyHead` on every node (advancing the replicated head), and on the node that armed interest — the one the client's request landed on — signals the waiter with the stashed receipt. The transactor's `await` returns the typed receipt to the client.

A transaction that changes nothing completes its entry without a commit. On a branch with a head the worker republishes that head. On a ledger created with no commit it proposes `Command::CompleteNoOp` (ferried over `POST /raft/apply_queue_no_op` from a follower), and the ledger keeps no commit. Either way the client gets the receipt it would outside a cluster: the ledger's `t`, no flakes.

A transaction, revert or merge that finds novelty full (see `--reindex-max-bytes` in [Configuration](configuration.md)) waits at the front of its branch's queue until the indexer of the member that owns the branch drains novelty, then commits. The client's request stays parked meanwhile, for up to 10 minutes before it is answered `504` with its outcome unknown (the entry still commits once novelty drains), and new submissions are refused with `503` once the branch's queue is full. A transaction whose own novelty reaches the threshold cannot fit however far novelty drains, and is refused with `413` + `err:db/NoveltyDeltaTooLarge`, as outside a cluster.

A parked request waits on the leader, the node the client's follower forwarded it to. If that leader stops, the client gets `502` or `503` (or a dropped connection) with the outcome unknown: an entry the log had already committed stays queued and commits under the next leader, and one it had not is gone. Retry with the same `Idempotency-Key`, which returns the queued entry's receipt rather than running it twice, or runs a lost entry afresh. A follower stops waiting on the leader after 60 seconds, so a client it forwarded gets `504` once a parked request waits longer than that; the entry stays queued, and a retry with the same key returns its receipt once it commits.
A transaction forwarded to a node that has just stopped leading, or whose wait is cut off when a new leader's snapshot replaces this node's state, is answered `503` + `err:db/LeaderChanged` with `Retry-After`. Retry it with the same `Idempotency-Key`: a write cut off by a snapshot may have committed. While the leader is unreachable, the owning worker stages its entry again on each retry, and keeps every commit file it wrote in case one of them committed. It removes them once one of its attempts commits.

Two things are load-bearing here. **Only the leader can propose log entries**, but the heavy work of staging (parsing, policy evaluation, writing the blob) must happen *before* the head moves — so proposal and staging are decoupled, which keeps the openraft commit path free of blocking work, makes idempotent retries cheap (the second `EnqueueCommand` with the same idempotency key hits the cache and skips staging), and lets a leader change abandon in-flight stages without losing the queue. And **the blob never passes through consensus**: the log carries a CID, and the node that staged the commit is the one that wrote the bytes. Distributing staging across nodes is what lets that scale — were staging leader-only, the leader would be the write bottleneck for the whole cluster and the narrow log would buy nothing.

### Indexing

Each node indexes the branches it owns. Once a commit brings a branch's novelty to `--reindex-min-bytes`, the owning node's indexer builds the index into the shared CAS and publishes its head: on the leader as a local `Command::AdvanceIndexHead`, from a follower over `POST /raft/apply_index_head`. Builds spread across the cluster like staging, and the leader proposes only the head. The leader also sweeps for ledgers whose commits are ahead of their index, every `--indexer-catchup-interval-secs` and whenever it takes leadership, which catches a branch whose owner stopped before it built.

Builds and collector passes on one ledger never overlap, whichever members run them. A collector pass releases index blobs that no retained index root references, and a build can produce one of those blobs again; if the release landed after the build uploaded it, the root the build publishes would name a blob that is gone. The leader arbitrates, through `POST /raft/index_fence` for a member that does not lead:

- A build takes a ticket from the leader before it starts, and publishes with it.
- A collector pass, a branch drop, a sweep or a reindex first opens a window on the ledger, which waits for ticketed builds to finish. No ticket is issued while a window is open.
- The leader refuses the publish of a build that a window overtook. That build is discarded and built again.
- A window is a 10-second lease that its holder renews; a holder that cannot renew stops releasing. A new leader issues no ticket for its first 10 seconds, by which time any window the previous leader granted has ended, so builds pause for that long after a leadership change.

A reindex (`POST /v1/fluree/reindex`) is forwarded to the leader and runs there. A cluster member cannot run with `--indexing-enabled=false`: no process outside the cluster can publish its indexes, so the server refuses to start.

### Storage layering

| Layer                          | Scope            | Backed by                                                                | Notes                                                                                                                                              |
| ------------------------------ | ---------------- | ------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| Raft log + vote + snapshots    | Per node         | Local disk at `--raft-storage-path`                                       | Entries append to segments under `log/` with one flush per batch; the committed watermark is rewritten in place with one flush; vote, purge marker and snapshots use atomic writes (write-to-temp → fsync → rename → fsync parent). Losing this directory on one node is recoverable as long as a quorum survives. |
| Replicated state machine       | Per node, in-memory | `NameServiceState` (branch heads, ledger registry, idempotency cache, per-branch queues) | Persisted via openraft snapshots into `--raft-storage-path/snapshots/`. Restored on restart so log replay starts at `last_applied + 1`. |
| Ledger CAS (commit blobs, envelopes, index artifacts) | Cluster-wide | Whatever `--connection-config` / `--storage-path` resolves to (S3, file, memory) | Must be reachable **read-write** from every node: whichever node owns a branch writes its commit blobs and index artifacts, every node reads. File storage has FSYNC enabled by default. See [Storage durability](storage.md#durability). |

`--raft-storage-path` and `--storage-path` must point at **disjoint** filesystem subtrees. Validation rejects overlapping paths at startup because the Raft log/snapshot tree and the ledger CAS each manage their own layout; overlapping them lets either side blow away the other's files on compaction and tends to surface only after a restart corrupts state.

### Replicated nameservice

`RaftNameService` implements the same `NameServiceLookup` / `CommitPublisher` / `IndexPublisher` traits as the standalone nameservice, but its writes propose log entries and its reads observe the state machine the adapter writes to under apply. Followers see committed state immediately (no openraft RPC on the read path); only `current_leader()` is queried from openraft for the forwarding decision.

Three publish operations cross the log:

- `CommitPublisher::publish_commit` → `Command::ApplyHead { queue_id, head, ... }` — strict head advance, keyed by the queue position the worker is draining.
- `IndexPublisher::publish_index` → `Command::AdvanceIndexHead` — strict monotonic index pointer advance. A follower sends it to the leader over `POST /raft/apply_index_head`.
- Admin rebinds (`bind-ref` / `set-head`) → `Command::RewriteIndexHead` / `Command::CompareAndSetRef` — allow equal-or-different, gated by an expected-prior CID for CAS semantics.

### Idempotency cache

The state machine carries a hash map from `IdempotencyCacheKey` (ledger id + caller-supplied key) to `ApplyOutcome` (either `Applied { head, t, body_cid, ... }` or `Failed { reason, ... }`). On a re-proposal with the same key the state machine short-circuits to `IdempotencyHit` / `IdempotencyFailed` without re-staging. Entries age out via a leader-only `EvictIdempotency` scheduler (default TTL **1 hour**, eviction tick **60 s**). After the TTL elapses, a retry with the same key looks like a fresh submission and may execute again — clients that need stricter at-most-once semantics must use shorter retry windows.

### Snapshots

openraft drives snapshotting on a configured policy (log-entries-since-last-snapshot). The state-machine adapter serializes the full `NameServiceState` via postcard, plus `last_applied` and `last_membership`. Snapshots are stored as `<id>.meta` + `<id>.data` under `--raft-storage-path/raft/snapshots/`, with a `current` file naming the latest. On restart the adapter opens the latest snapshot first so log replay can skip everything before `last_applied`.

Snapshot ids arriving from peers are validated before any disk write: non-empty, ≤ 128 bytes, alphanumeric + `-_.` only, no `..`. Anything else is rejected as `StorageError::Corruption`.

## Per-node configuration

Raft mode is built behind a `raft` Cargo feature. A build without the feature has no `--raft-*` flags at all, so single-node binaries don't pull in openraft.

Unlike single-node deployments, which run the server through `fluree server run`, Raft nodes run the standalone `fluree-server` binary built with the feature (`cargo build --release -p fluree-db-server --features raft`). The Raft bootstrap lives in that binary's startup path; `fluree server run` does not start Raft.

When the feature is enabled, these CLI/env switches govern Raft mode:

| CLI flag                | Env var                        | Required when raft is on |
| ----------------------- | ------------------------------ | ------------------------ |
| `--raft-enabled`        | `FLUREE_RAFT_ENABLED`          | toggle                   |
| `--raft-node-id`        | `FLUREE_RAFT_NODE_ID`          | yes (stable `u64`)       |
| `--raft-storage-path`   | `FLUREE_RAFT_STORAGE_PATH`     | yes                      |
| `--raft-listen-addr`    | `FLUREE_RAFT_LISTEN_ADDR`      | yes                      |
| `--raft-rpc-timeout-ms` | `FLUREE_RAFT_RPC_TIMEOUT_MS`   | no (default `500`, from `100` to `5000`; see [Distance between nodes](#distance-between-nodes)) |

`--raft-storage-path` must point at a directory on **durable** local storage (not tmpfs). Losing this directory loses committed transactions for *this* node — though as long as a quorum still has its log, openraft can re-deliver the lost state when the node is re-added with the same id.

`--raft-storage-path` must also be disjoint from `--storage-path` (see [Storage layering](#storage-layering)).

The same options are accepted in `.fluree/config.toml`:

```toml
[server.raft]
enabled      = true
node_id      = 1
storage_path = "/var/lib/fluree/raft"
listen_addr  = "0.0.0.0:9090"
# rpc_timeout_ms = 500   # the same on every node; raise it only for nodes far apart
```

CLI / env override file values; file values override defaults.

### Storage backend choice

Raft mode is orthogonal to the content-addressed storage choice. In production we recommend shared cloud storage so the **commit blobs any node writes are immediately visible to every other node's reads** through the same backend. Plan the store as multi-writer: commit staging is distributed across nodes by branch ownership, not confined to the leader. Concretely:

- **AWS** — point all nodes at the same S3 bucket(s) via `--connection-config /etc/fluree/s3.jsonld`:

  ```json
  {
    "@context": {
      "@base": "https://example.org/config/",
      "@vocab": "https://ns.flur.ee/system#"
    },
    "@graph": [
      { "@id": "s3", "@type": "Storage", "s3Bucket": "fluree-prod", "s3Prefix": "cluster" },
      { "@id": "nsStore", "@type": "Storage", "s3Bucket": "fluree-prod", "s3Prefix": "nameservice" },
      { "@id": "nameservice", "@type": "Publisher", "storage": { "@id": "nsStore" } },
      {
        "@id": "connection",
        "@type": "Connection",
        "commitStorage": { "@id": "s3" },
        "indexStorage": { "@id": "s3" },
        "primaryPublisher": { "@id": "nameservice" }
      }
    ]
  }
  ```

  Keep the `primaryPublisher` entry, even though a Raft cluster does not use the nameservice it names. The connection opens that nameservice at startup anyway. Without the entry, it tries to open a DynamoDB table named `fluree-nameservice`, and the node does not start if it has no access to one. Give the nameservice a prefix outside the cluster's own prefix, as above. Opening it writes two small files, and [a restore](#restoring-into-a-new-cluster) works only if the cluster's store is empty. The nodes need `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and `s3:ListBucket` on the bucket.
- **On-prem** — point all nodes at the same NFS / object-store mount via `--storage-path /shared/fluree`.

The `RaftNameService` on each node sees committed log state; the CAS backend just has to be reachable from every node.

### A complete per-node startup

```bash
fluree-server \
  --listen-addr 0.0.0.0:8080 \
  --connection-config /etc/fluree/s3.jsonld \
  --raft-enabled \
  --raft-node-id 1 \
  --raft-storage-path /var/lib/fluree/raft \
  --raft-listen-addr 0.0.0.0:9090
```

After this the node is **idle** — it has joined no cluster yet. Subsequent admin calls form the cluster.

## Bootstrapping a 3-node cluster

The general shape is:

1. Start `fluree-server` on every node with its per-node config.
2. On **one** node — call it node 1 — initialize the cluster as a single-voter cluster (node 1 auto-elects itself).
3. Add nodes 2 and 3 as **learners**; the leader replicates the existing log to each new peer.
4. Promote the learners to **voters** so they participate in quorum.

The cluster is now a 3-node Raft group. Future membership changes reuse steps 3–4.

The cleanest way to drive these is the `fluree cluster` CLI subcommand, which wraps the private `/cluster/*` HTTP endpoints. The CLI does not need to be installed on the cluster nodes themselves — it just needs network reachability to each node's admin URL. Run it from your bastion / operator workstation over SSH tunnels or via VPC peering.

```bash
# 1. Start every node first (see "A complete per-node startup" above).

# 2. Initialize node 1 as the seed (single-voter cluster).
fluree cluster init \
  --addr       http://node-1-private:9090 \
  --node-id    1 \
  --raft-url   http://node-1-private:9090/raft \
  --client-url http://node-1:8080

# 3. Add nodes 2 and 3 as learners, blocking on catch-up so the
#    follow-up promote can't race replication.
fluree cluster add \
  --leader     http://node-1-private:9090 \
  --node-id    2 \
  --raft-url   http://node-2-private:9090/raft \
  --client-url http://node-2:8080

fluree cluster add \
  --leader     http://node-1-private:9090 \
  --node-id    3 \
  --raft-url   http://node-3-private:9090/raft \
  --client-url http://node-3:8080

# 4. Promote both learners into the voting set.
fluree cluster promote \
  --leader  http://node-1-private:9090 \
  --members 1,2,3

# 5. Confirm.
fluree cluster status --addr http://node-1-private:9090
```

After step 5 you should see `voters: 1, 2, 3`, a non-empty `leader`, and a non-zero `term`.

If you'd rather script the bootstrap directly against the HTTP surface, each CLI command is a single POST or GET — see the [Admin HTTP surface](#admin-http-surface) section below.

## Day-2 operations

### Adding a node

Same recipe as steps 3–4 of the bootstrap: start the new node, `fluree cluster add` against the current leader (blocking), then `promote` with the new voter set.

### Removing a node

`promote --members 1,2 --retain` keeps the dropped voter as a learner (useful for graceful drain); `promote --members 1,2` (no `--retain`) removes it entirely.

### Restarting a node

Restart the node on the same machine. When a node is stopped with `SIGTERM` or `SIGINT`, it first hands its branches over to the other nodes, so writes to those branches pause for less than half a second. About five seconds after the node is back, it takes over its share of the branches again. If the node is the leader, stopping it still causes an election, which pauses all writes for about 4 seconds. See [How long a failure lasts](#how-long-a-failure-lasts).

openraft re-reads its log and snapshots from `--raft-storage-path` and rejoins automatically once it can reach the leader. The node's HTTP listener is up immediately, but its `RaftNameService` returns stale data until the log catches up — clients targeting that node will see slightly older reads during the gap.

### Recovering a failed node

If a node's Raft storage is lost or corrupted, delete the contents of `--raft-storage-path` on that node, restart it, then on the current leader call `fluree cluster add` with the **same** `--node-id`. The leader will deliver the full log (or a snapshot if the log has been truncated past the join point) to bring the node current. `promote` to re-add it to the voter set when it's caught up.

### Configuration changes

Changes to client-facing config (auth, CORS, indexing thresholds) take effect on next restart and don't need cluster coordination — restart nodes one at a time, observing `fluree cluster status` between restarts to make sure quorum is preserved.

`--raft-node-id` and `--raft-listen-addr` **must not change** for a running node. If you really need to change them, treat it as remove + re-add.

### Rolling upgrades

The Raft log and snapshot encodings (postcard for `Command`, `Response`, and `NameServiceState`) are **not versioned** across binary versions. A node running a different binary may fail to deserialize entries from the leader and crash on startup. Roll upgrades one node at a time:

1. Check `fluree cluster status` — confirm the cluster is healthy (correct voter set, recent `last_applied`).
2. Stop one **follower**; upgrade and restart it. Wait for its `last_applied` to catch up to the others.
3. Repeat for the remaining followers.
4. Trigger a leadership transfer (stop and restart the current leader); upgrade and restart it.

Skipping versions is not supported, except from v4.2.0, which must go directly to 5.0, or to v4.2.10 or a later v4.2 release (see below). Otherwise the safe path is N → N+1; for larger jumps, do them sequentially.

Permanent erasure is accepted once every member runs a release that supports it, and the first
erasure request turns on garbage collection; after that, a member of an earlier release cannot
rejoin. See
[Garbage collection and permanent erasure](#garbage-collection-and-permanent-erasure).

Release 5.0 binds every ledger to its name (see [Upgrading from 4.2 and earlier](upgrading-from-4.2.md)). A cluster moving from an earlier release does this once, on the first leader elected after the upgrade, through commands an older node cannot read — one more reason to finish the upgrade before a newly upgraded node leads. Until then an upgraded follower cannot resolve the ledgers the older release created: it answers `404` to queries for them, so send reads to the nodes not yet upgraded, and a write whose branch it owns waits at the front of the queue until the new leader binds the ledger, then commits. Two more cases also wait for the leader: a no-op on a ledger with no commit completes through a command and a leader endpoint of the same release, and a transaction refused as too large for novelty (`413`) is recorded with a reason an older leader cannot decode. An upgraded follower whose leader is not yet upgraded keeps such an entry at the front of its branch's queue, blocking that branch, until the leader is upgraded; the client, parked on the leader, gets `502` when the leader restarts and retries by key. If an upgraded node does lead early, the older followers reject its entries, and the cluster may commit nothing until a majority is upgraded, logging every rejected append until then, so finish the upgrade promptly.

Before this release, the leader built every index, after every commit. Upgrade the leader last, as above:

- While the leader runs an earlier release, it keeps building after every commit. An upgraded follower builds and collects nothing: the leader answers its `POST /raft/index_fence` with `404`, so it defers each build and writes no index files.
- Once the leader is upgraded, it no longer builds after every commit, and a follower still on an earlier release builds nothing. A branch that follower owns is indexed only by the leader's catch-up sweep: in full when it takes leadership, and afterwards only once the branch's commits have stopped moving between two sweeps (`--indexer-catchup-interval-secs`). A branch that keeps taking writes is indexed once and then not again, until its novelty reaches `--reindex-max-bytes` and its writes are refused with `503` `err:db/NoveltyAtMax`, which clears once that follower is upgraded. Upgrading the leader last keeps this to the time the last node takes to upgrade.

The Raft log's on-disk layout changed in v4.2.1 from one file per entry to append-only segments. A node folds its existing entry files into a segment the first time the new binary opens `--raft-storage-path`; the fold keeps the contiguous run of entries above the purge cutoff (from index 0 on a log never purged) and needs no operator action. From v4.2.10, a node whose fold would drop a committed entry refuses to start and leaves every entry file in place. The fold is per node, so it rolls with the upgrade above. An older binary cannot read segments; downgrading a node means restoring its `--raft-storage-path` from before the upgrade, or letting it rejoin as a fresh node and take a snapshot from the leader.

**Upgrading from v4.2.0 is the one exception to N → N+1.** Releases 4.2.1 through 4.2.9, and 5.0.0-alpha.1 through alpha.4, started that run at index 1, so on a v4.2.0 node whose log was never purged they found no run, deleted every entry file, and failed to start. Such a node has no `last_purged` file in its `--raft-storage-path` and `.entry` files under `log/`. Copy each node's `--raft-storage-path` while it is stopped (see [Before you upgrade](upgrading-from-4.2.md#before-you-upgrade)), then upgrade every node still on v4.2.0 directly to 5.0, or to v4.2.10 or a later v4.2 release, one node at a time as above. If a node already failed to start after such an upgrade, its log is gone: a member whose peers still hold theirs recovers as in [Recovering a failed node](#recovering-a-failed-node), and a single node, or a cluster in which every member lost its log, gets those entries back only from a copy of `--raft-storage-path` taken before that upgrade.

## Garbage collection and permanent erasure

The leader collects the commit and transaction files nothing references: writes a request abandoned,
request envelopes once released, what a rebase replaced, and the retention registration's superseded
chunks. It condemns them through Raft and deletes them a settle period later. Every member checks its
writes against what is condemned: a write that stores a condemned file again keeps it, and one that
began before its member knew of the condemnation is refused and staged again. Deletes stay within the
leader's lease, so a leader deposed mid-pass deletes nothing once another may be writing.

The cluster accepts [permanent erasures](../transactions/permanent-erasure.md#on-a-cluster) only
once every member, voter or learner, runs a release that checks its writes: a member of an earlier
release cannot read the commands involved. The first erasure request it accepts turns collection on,
for good. From then on, do not add or restart a member on an earlier release. A cluster that never
erases never collects: each member deletes what it releases itself, as before, and ref-based pushes
keep working.

Install the prover on every member (`fluree prover install`). The leader takes erasure requests only
with one, and hands each proof to another member: first one that neither leads nor stages the
transactions of the erased ledger's branches. A proof can take most of a host's memory and every
core (`--erasure-prover-threads` caps them), so a learner started with a prover makes a dedicated
proving node.

While the cluster collects, a write that names commits it did not store in the same request is
refused, since nothing checked them: the nameservice ref endpoint's commit-head push
(`POST /v1/fluree/nameservice/refs/:alias/commit`, used by ref-based sync), which answers `501`
naming `POST /v1/fluree/push/{ledger}` to use instead, and transfers through the library API on a
member. Writes through the cluster's transaction, push, merge, rebase and revert
endpoints, archive restores and named-graph drops are checked and accepted.

A member hands out a ledger's raw history (clones, pulls, commit pages, object requests,
`fluree show`) only once it holds what the cluster committed and has installed the erasures among it;
until then it answers `503`, and the client retries.

## Backup and restore

`fluree backup` backs up a running cluster into a repository and restores a new cluster from it. The repository can be a folder or an S3 location, and its storage does not have to match the cluster's. See [`fluree backup`](../cli/backup.md) for every option and for what a backup holds, and [Planning backup and recovery](backup-and-recovery.md) for how long backups and restores take and how often to run them.

### How a backup stays consistent without pausing the cluster

A backup asks the leader for a checkpoint (`GET /cluster/checkpoint`). The leader first confirms with a quorum that it still leads, so the checkpoint holds every write acknowledged before the request. The checkpoint names commits and index files by content id, and those never change once written, so copying them afterwards reproduces the state as of the checkpoint while the cluster keeps writing.

The one hazard is a file that goes away before the run copies it: an index file that garbage collection reclaimed, or commits a rebase replaced. The run notices the missing file, takes a new checkpoint and goes on, reusing what it already copied. A checkpoint is published only once every file it needs is in the repository, so a run that stops partway publishes nothing and the next run resumes it.

### Taking backups

1. Pick a machine that can reach the admin listeners, read the cluster's store and write the repository, then create the repository once:

   ```bash
   fluree backup init --repo s3://fluree-backups/prod --keep-days 30
   ```

2. Run backups on a schedule, from cron or any job runner:

   ```bash
   fluree backup run \
     --repo s3://fluree-backups/prod \
     --connection-config /etc/fluree/s3.jsonld \
     --cluster http://node-1-private:9090 \
     --cluster http://node-2-private:9090 \
     --cluster http://node-3-private:9090
   ```

   List every member: whichever one leads answers. Pass `--admin-token` (or set `FLUREE_ADMIN_TOKEN`) when the nodes run with `--admin-auth-mode`.

   If the cluster's storage is encrypted, give the repository a key too: set `FLUREE_BACKUP_KEY` before `init` and for every later command. See [Encryption](../cli/backup.md#encryption).

   If the job runner cuts jobs off after a while, add `--time-limit`: the run stops in time and the next one continues it. See [Limiting how long a run takes](../cli/backup.md#limiting-how-long-a-run-takes).

3. Check the run's report. A branch whose index could not be copied is restored without one, and items held outside the store are listed for you to copy separately.

`fluree backup list --repo ...` shows the checkpoints a restore can choose from.

On a cluster that takes [permanent erasures](../transactions/permanent-erasure.md#on-a-cluster), each run also brings the repository's erasures up to date and deletes erased data from its checkpoints. An erasure made after the last run is lost if the cluster is. To shorten that window, run `fluree backup sync-erasures` between backups. See [Permanent erasures and removals](../cli/backup.md#permanent-erasures-and-removals).

### Restoring into a new cluster

A restore brings back the whole deployment as of one checkpoint, into a new cluster. To get back a ledger that was dropped with `--hard`, restore a checkpoint taken before the drop into a separate cluster.

1. Start the new nodes over an **empty** store, each with its own `--raft-storage-path`, on a release that has the restore route.
2. Initialize the seed node: `fluree cluster init --addr http://new-1-private:9090 ...`.
3. Restore. Point `--storage-path` or `--connection-config` at the new cluster's store:

   ```bash
   fluree backup restore \
     --repo s3://fluree-backups/prod \
     --connection-config /etc/fluree/s3-restored.jsonld \
     --cluster http://new-1-private:9090
   ```

   This takes the newest checkpoint; pass `--checkpoint <id>` for an earlier one. If the restore stops, run the same command again to resume it. To give it up instead, run `fluree backup abort <job> --cluster <url>` with the job id from `fluree backup list`, then empty the new store before you restore into it again. If the abort answers that the cluster already installed the restore, run the restore command again instead: it finishes the job.

4. Add the other members with `fluree cluster add` and `fluree cluster promote`. They catch up from the leader like any new member.
5. Reindex each ledger the restore lists, and rebuild each graph source it lists: `fluree bm25 sync --index <name>` for BM25, and `resync_vector_index` in the Rust API for vector indexes. Until a ledger is reindexed, its queries read from commits. Geo graph sources come back without their index, and this release cannot rebuild one; the restore lists them separately.
6. Point clients at the new cluster.

The new cluster keeps its own membership. Ledgers and branches appear all at once at their checkpoint heads, with their full commit history; the new cluster's log starts at the restore. The restore refuses a store that already holds data, and a cluster that does.

A client that retries a write with the same `Idempotency-Key` gets the original receipt if the checkpoint includes that write, and nothing is written twice. A receipt keeps its age across a restore, so this works for as long as it would have on the old cluster: 1 hour after the write, the [idempotency cache TTL](#idempotency-cache-ttl). A write the checkpoint does not include is not in the new cluster, and a retry applies it.

## Admin HTTP surface

All four `fluree cluster` actions map 1:1 to a single HTTP call. Useful when scripting in environments where the CLI isn't available. The checkpoint and restore routes below are what `fluree backup` uses.

When `--admin-auth-mode` is set on a node, these endpoints require an admin token. The CLI does not currently mint admin tokens itself — operators either disable admin auth on the Raft port (acceptable when the listener is behind a trusted network boundary) or front it with a proxy that injects the token.

### `POST /cluster/initialize`

Once, on the seed node, to bootstrap a single-voter cluster:

```bash
curl -X POST http://node-1-private:9090/cluster/initialize \
  -H 'Content-Type: application/json' \
  -d '{
        "members": {
          "1": {
            "raft_addr":   "http://node-1-private:9090/raft",
            "client_addr": "http://node-1:8080"
          }
        }
      }'
```

Returns `204 No Content` on success. `409 Conflict` if the cluster has already been initialized.

### `POST /cluster/add-learner`

Against the leader, for each new peer:

```bash
curl -X POST http://node-1-private:9090/cluster/add-learner \
  -H 'Content-Type: application/json' \
  -d '{
        "node_id":     2,
        "raft_addr":   "http://node-2-private:9090/raft",
        "client_addr": "http://node-2:8080",
        "blocking":    true
      }'
```

Returns `204 No Content` when the learner has caught up (with `blocking: true`). `421 Misdirected Request` if you hit a follower — the response body names the current leader.

### `POST /cluster/change-membership`

Against the leader:

```bash
curl -X POST http://node-1-private:9090/cluster/change-membership \
  -H 'Content-Type: application/json' \
  -d '{ "members": [1, 2, 3], "retain": false }'
```

`retain: true` keeps dropped voters as learners; `false` (default) removes them.

### `GET /cluster/status`

Against any node:

```bash
curl http://node-1-private:9090/cluster/status
```

Returns JSON:

```json
{
  "current_leader": 1,
  "current_term": 4,
  "last_applied_index": 1283,
  "voters": [1, 2, 3],
  "learners": []
}
```

### `GET /cluster/checkpoint`

Against the leader. Returns the cluster's nameservice state as a checkpoint file (JSON): every ledger and branch with its commit and index heads, name bindings, configuration, graph sources, dropped ledgers, idempotency answers and permanent erasures. Queued transactions, membership and per-node progress are left out. The leader first confirms with a quorum that it still leads and has applied everything committed, so the checkpoint holds every write acknowledged before the request. The file's `source` names the log entry it was taken at.

```bash
curl -o checkpoint.json http://node-1-private:9090/cluster/checkpoint
```

`421 Misdirected Request` from a member that does not lead (the body names the leader). `409 Conflict` while a restore is staged.

A checkpoint names objects in the shared store; it does not contain them. On its own it is not a backup.

### `POST /cluster/restore?operation=<id>`

Against the leader of a **new** cluster that holds no data. Installs a checkpoint file taken from another cluster:

```bash
curl -X POST 'http://new-1-private:9090/cluster/restore?operation=restore-2026-12-20' \
  -H 'Content-Type: application/json' \
  --data-binary @checkpoint.json
```

Returns `{"log_index": N}`, the log entry that installed it. The new cluster keeps its own membership; ledgers, branches and their heads arrive at once, nothing before. The objects the checkpoint names must already be in the new cluster's store.

The install is resumable: if it stops, post the same file with the same `operation` again, and it sends only what the cluster has not staged. Once installed, the same request answers with the same `log_index`. `409 Conflict` if the cluster holds data, if another operation is restoring, or if this operation is restoring a different file. `400 Bad Request` for a file this release cannot read. Every member of a cluster being restored must run a release that has this route.

### `GET /cluster/restore/store?operation=<id>`

Against the leader. Says whether the store the cluster reads holds the marker of a restore, `@backup/restore.json` with that `operation` in it:

```bash
curl 'http://new-1-private:9090/cluster/restore/store?operation=restore-2026-12-20'
```

Returns `{"holdsMarker": true}` or `{"holdsMarker": false}`. `fluree backup restore` asks this once it has written the marker, so that it does not copy a deployment into a store the cluster never reads. `POST /cluster/restore` does not need it. `421 Misdirected Request` from a member that does not lead.

### `POST /cluster/restore/abort?operation=<id>`

Against the leader of the cluster being restored. Discards what the operation staged, so another operation can restore into the cluster:

```bash
curl -X POST 'http://new-1-private:9090/cluster/restore/abort?operation=restore-2026-12-20'
```

Returns `{"outcome": "discarded"}` once nothing of the operation is staged. An operation that already installed is not undone: the answer is `{"outcome": "installed", "log_index": N}`. `409 Conflict` if another operation is staged.

## Client traffic and follower forwarding

Clients can hit **any** node on its client port. Reads always serve locally. Writes (transact, push, branch admin) are inspected by the follower-forward middleware: if the receiving node is the current leader, the request is handled in place; otherwise it's re-issued against the leader's `client_addr` (looked up from the membership the cluster replicates) and the leader's response is relayed back to the client verbatim. From the client's perspective it's a single round-trip — the extra hop lives inside the cluster.

A forwarded request carries an `x-fluree-raft-forward-hops` header. The forwarder bails with `508 Loop Detected` once the count reaches **2** — the slack absorbs an at-most-one stale membership view across a leader transition. Anything beyond is almost certainly a converging cluster, and the client should see a `503` + retry rather than a runaway forward chain.

If no leader is currently elected (mid-election), follower nodes return `503 Service Unavailable` with body `"no leader currently elected; retry shortly"`. Standard client retry/backoff handles this.

## How long a failure lasts

A cluster of `2f+1` voters can lose `f` of them and still commit. Clients notice a pause while the remaining nodes take over. These times were measured at the default settings, with three nodes in three zones of an AWS region:

| What happens | Which writes pause | How long they pause |
| --- | --- | --- |
| A follower fails or loses its network | Writes to the branches it was committing | 2–3 s |
| The leader fails or loses its network | All writes | 4–5 s, most of it the election |
| A follower is stopped cleanly | Writes to the branches it was committing | Under 0.5 s |
| The leader is stopped cleanly | All writes | About 4 s |
| A node that had lost its network reconnects | In about half of the cases, all writes, because the node forces an election. Otherwise none | About 4 s |
| A node still accepts connections but has stopped acknowledging log entries | Writes to the branches it was committing | About 15 s |

Two things can make the pause longer:

- **A repeated election.** The remaining nodes sometimes need more than one election to choose a leader, because their logs differ or their votes are split. This happened in one of 44 elections, which took 12 s.
- **An index that is far behind.** Before a node can commit to a branch it has taken over, it reads each commit that is not indexed yet. With the store in S3, that takes about 25 ms for each commit.

The remaining nodes keep serving reads. The one exception is a ledger that had a commit on its way to the failed leader: reads of that ledger may wait until the election is over.

What happens to a write depends on which node failed:

- **A follower failed.** Writes to its branches wait until another node takes them over, and then succeed.
- **The leader failed.** Writes that were waiting on it, and writes that arrive during the election, get `502` or `503`. Retry them with the same `Idempotency-Key` until they succeed.

A client that sent its request to the failed node itself has to send it again to another node, also with the same key. No confirmed write is lost, and a write that is retried with its key is not applied twice.

**A machine that has lost power does not respond at all.** A client that sent it a request keeps waiting until its own timeout, even after the other nodes have taken over. Set a request timeout, send the retry to a different node, and have the load balancer check `/health` every few seconds so that it stops sending requests to the failed node.

**A long transaction is not treated as a failure.** Raft runs on its own threads, so a node keeps responding to the other nodes while it works on transactions, however long they take. The other nodes take over a node's branches only when they cannot reach it, or when it stops acknowledging log entries.

### Distance between nodes

The leader sends each follower a heartbeat about three times a second. A heartbeat is a small HTTP request over a connection that stays open. New log entries are sent in the same way, and a follower must receive them, write them to disk and acknowledge them within 250 ms. Every commit waits several times for a majority of the voters to respond, so a longer round trip between the nodes makes every commit slower.

- **Zones in one region** are 1–2 ms apart. Use the default settings.
- **Regions up to about 100 ms apart** also work with the default settings, but commits are slower. We recommend keeping a cluster in one region.
- **Regions further apart** need a higher `--raft-rpc-timeout-ms` (`rpc_timeout_ms` under `[server.raft]`). Set it to at least five times the round-trip time, with the same value on every node.

The other timings between nodes are calculated from `--raft-rpc-timeout-ms`. The heartbeat interval and the time allowed to acknowledge log entries are each half of it. An election starts when there has been no leader for six to eight times its value, which is 6–8 s if you set it to `1000`.

If the value is too low for the distance, followers cannot acknowledge log entries in time and the cluster cannot commit anything, although `fluree cluster status` still shows a leader. The server log then repeats `error replication to target=… error=timeout after …ms`.

## Failure modes

### No leader elected (election in progress)

**Symptom:** Writes to any node return `503` with body `"no leader currently elected; retry shortly"`. Reads succeed against each node's last-applied state.

**When it happens:** Brief leadership transitions (heartbeat miss + election round). Normally 3–5 seconds: a follower waits out the last leader's lease before it stands for election. Persistent `503` means a real partition or majority loss.

**Operator action:** Standard client retry/backoff. Persistent failure → check `fluree cluster status` from every node to identify which side of the partition you're on.

### Quorum lost (minority survives)

**Symptom:** No leader elects. Writes are unavailable. Reads continue to serve from each surviving node's last-applied state but will fall behind whatever the partitioned-off nodes were still applying.

**When it happens:** Loss of `floor(N/2) + 1` voters simultaneously.

**Operator action:** Restore the lost nodes. There is no safe automated way to elect a leader from a minority — doing so risks a split-brain when the partitioned voters return. If the lost nodes are unrecoverable, a manual reset is possible (see [Recovering a failed node](#recovering-a-failed-node)) but should be treated as a recovery operation, not a routine fix.

### Stale leader pointer on a follower

**Symptom:** A follower attempts to forward, can't find a usable `client_addr` for the leader id it sees, and returns `503` with body `"leader node {id} has no usable client address"`.

**When it happens:** Brief window during a membership change where the follower's local view of the cluster lags the new membership.

**Operator action:** Client retry. Persistent failure → confirm via `fluree cluster status` that membership has converged.

### Forwarded request timeout

**Symptom:** Follower returns `504 Gateway Timeout`.

**When it happens:** The follower → leader forwarding budget is a hard-coded **60 seconds** for the full round-trip (connect through response body). Hit when the leader is alive enough to accept the connection but stuck behind a slow stage (e.g. a large transaction blocked on indexing) or a wedged CAS write.

**Operator action:** Client retry with backoff. If the leader is chronically slow, investigate leader-side metrics (queue depth, stage latency) before assuming a Raft-layer problem.

### Hop-limit exceeded

**Symptom:** Follower returns `508 Loop Detected`.

**When it happens:** Two nodes each believe the other is leader (e.g. across a membership-update race), or a misconfigured cluster.

**Operator action:** Confirm via `fluree cluster status` from each node. The hop-limit is **2**, so this requires sustained disagreement.

### Idempotent retry collision

**Symptom:** Two concurrent submissions with the same idempotency key both forward to the leader; the second receives the cached outcome of the first without re-executing.

**When it happens:** By design. The replicated idempotency cache deduplicates on `(ledger_id, idempotency_key)`.

**Operator action:** None — this is correct behavior. Note the cache TTL is **1 hour**; retries after that may execute a second time. Clients needing tighter at-most-once semantics should bound their retry window accordingly.

### Branch lifecycle abort

**Symptom:** Client receives a typed `SubmissionError::Execution { status, ... }` with HTTP status:

- `409 Conflict` — branch head was reset while the request was queued.
- `410 Gone` — branch was dropped, purged, or retracted while queued.
- `403 Forbidden` — a policy denied the staged write after refresh and retry.
- `422 Unprocessable Entity` — another staging failure (malformed body or conflict outcome).

**When it happens:** The queue can outlive the branch state it targets. Admin operations and concurrent writes can invalidate queued work.

**Operator action:** None at the cluster layer — these surface to clients as ordinary application-level errors.

### Snapshot rejected

**Symptom:** A follower logs `StorageError::Corruption` while receiving an install-snapshot RPC and refuses to apply it.

**When it happens:** Either a corrupt snapshot stream, or a peer pushing a snapshot with an unsafe id (empty, `..`, > 128 bytes, or characters outside `[A-Za-z0-9_.-]`). The id validation is a path-traversal guard — a peer cannot make this happen accidentally on a clean cluster.

**Operator action:** Treat as a security signal — investigate the source peer before resuming.

### Single-node storage corruption

**Symptom:** A node fails on startup deserializing its snapshot or log.

**When it happens:** Disk corruption, partial writes that bypassed the atomic write (e.g. the underlying filesystem lost an fsync), or a binary downgrade across an incompatible postcard schema change.

**Operator action:** Wipe `--raft-storage-path` on the affected node and re-join as a learner (see [Recovering a failed node](#recovering-a-failed-node)). The cluster continues operating with `N-1` while you do this.

### Body too large on the Raft port

**Symptom:** Peer logs report `413 Payload Too Large` from the Raft listener.

**When it happens:** A single log entry larger than the append-entries limit. The per-route body limits come from `RaftTransportConfig::default` (vote 1 MiB, append-entries 64 MiB, install-snapshot 1 GiB) — configurable in principle, though the server binary exposes no flag for them. Replication batches are bounded by bytes (see [Catch-up batch sizing](../design/raft-core.md#catch-up-batch-sizing)), so a batch only exceeds the limit when its one entry does. Reaching it usually means an oversized commit blob was somehow encoded inline, which it should not be — commit payloads ride CAS, not the log. openraft resends the entry indefinitely, so the symptom is a single node stuck lagging while the rest of the cluster is healthy.

**Operator action:** Investigate the leader's queue for an over-sized envelope.

### Mixed-version cluster

**Symptom:** A newly-restarted node panics on deserialization of a log entry or snapshot.

**When it happens:** Binary versions across the cluster differ enough that `Command` / `NameServiceState` encodings disagree.

**Operator action:** Roll back the upgraded node; perform the upgrade one-node-at-a-time and only across adjacent versions, except from v4.2.0. See [Rolling upgrades](#rolling-upgrades).

## Operational constraints and limits

### Cluster sizing

Raft requires an odd voter count for liveness. Recommended:

| Voters | Tolerates failed voters | Notes                                    |
| ------ | ----------------------- | ---------------------------------------- |
| 1      | 0                       | No fault tolerance. Prefer non-Raft mode. |
| 3      | 1                       | Smallest production-grade cluster. With one voter in each of three zones, it survives the loss of a zone. |
| 5      | 2                       | Survives a failure even while one voter is down for an upgrade or a repair. Spread the voters 2 + 2 + 1 over three zones. |
| 7      | 3                       | Diminishing returns; commit latency rises with replication fan-out. |

Two zones are not enough, however many voters there are: losing the zone with the majority stops the cluster. Even-numbered voter counts are inadvisable: the failure budget is the same as the next-smaller odd cluster, but commit latency is worse and an exact split is possible.

Learners do not count toward quorum and can be added freely.

### Stable identities

Both `--raft-node-id` and `--raft-listen-addr` must be stable for a given node. The openraft log and snapshots are keyed by node id; changing either at runtime is treated as a new peer joining and a ghost peer remaining in membership. Bake them into each host's deployment config; if you really must change them, treat the operation as remove + re-add.

### Durable local storage

`--raft-storage-path` must be on durable storage — not tmpfs, not a ramdisk, not ephemeral container storage. The vote, log, and snapshots are all required to survive a restart; losing them on a node means re-joining that node from scratch.

### Disjoint storage paths

`--raft-storage-path` and `--storage-path` (the ledger CAS path, when using the file backend) must be different directories, with neither nested under the other. Startup validation rejects overlaps.

### Membership change ordering

The safe sequence:

1. Bootstrap node 1: `cluster init` (single-voter cluster, auto-elects).
2. Add learner: `cluster add --blocking true` against the leader, waits for catch-up.
3. Promote: `cluster promote --members <new voter set>` against the leader.
4. Repeat 2–3 for each additional node.

`--blocking true` (the default on `cluster add`) is what prevents a promote-before-replicated race that could leave the cluster un-quorumed.

### Idempotency cache TTL

- Cache TTL: **1 hour** (default).
- Eviction tick: **60 s** (leader-only).
- Marker TTL (admin clear): **5 minutes**.

Clients that need stricter at-most-once semantics must keep their retry windows well inside the cache TTL. These TTLs are compile-time defaults today; no operator-facing flags expose them.

### Network transport defaults

Per-request settings come from `fluree_raft_core::network::RaftTransportConfig`;
client settings from `HttpClientConfig`, which is separate because it is baked
into the shared `reqwest::Client` and so cannot vary per group. The
nameservice's `NetworkConfig` embeds both.

| Setting                       | Default        | Source                                              |
| ----------------------------- | -------------- | --------------------------------------------------- |
| RPC timeout (vote)            | 500 ms         | `--raft-rpc-timeout-ms`                              |
| Append-entries timeout        | 250 ms         | half of `--raft-rpc-timeout-ms`                      |
| Snapshot install timeout      | 30 s           | `RaftTransportConfig::default`                       |
| Vote body limit               | 1 MiB          | `RaftTransportConfig::default`                       |
| Append-entries body limit     | 64 MiB         | `RaftTransportConfig::default`                       |
| Install-snapshot body limit   | 1 GiB          | `RaftTransportConfig::default`                       |
| Follower forward body limit   | 64 MiB         | `RaftTransportConfig::default`                       |
| Connect timeout               | 250 ms         | half of `--raft-rpc-timeout-ms`                      |
| Pool idle timeout             | 90 s           | `HttpClientConfig::default`                          |
| Follower → leader forward     | 60 s           | `FORWARD_REQUEST_TIMEOUT`, hard-coded                |
| Forward hop limit             | 2              | `MAX_FORWARD_HOPS`, hard-coded                       |
| Per-attempt waiter timeout    | 8 s            | `QueuedTransactor` default                           |
| Idempotency cache TTL         | 1 h            | `EvictionScheduler` default                          |

The only one of these you can change is [`--raft-rpc-timeout-ms`](#distance-between-nodes), together with the timeouts calculated from it. Larger clusters that hit the per-route body limits should raise the issue with the maintainers rather than patching local builds — the limits are tuned against a buffered HTTP body model and changing them blindly can OOM nodes during catch-up.

### What survives a leader change

| State                            | Survives? | Notes                                                                                       |
| -------------------------------- | --------- | ------------------------------------------------------------------------------------------- |
| Branch heads, ledger registry    | Yes       | Replicated via the log.                                                                     |
| Queue entries (`EnqueueCommand`) | Yes       | Replicated. The new leader's `CommitWorker` picks up where the old one left off.            |
| Idempotency cache                | Yes       | Replicated.                                                                                 |
| In-flight staged receipts        | **No**    | `StagedReceiptMap` is per-process. Receipts from in-flight stages on the old leader are lost on transition; the apply path falls back to `AppliedReceipt::Minimal` (head identity only). |
| Per-attempt waiters              | **No**    | `WaiterMap` is per-process. Clients waiting on a forwarded request get `502` or `503` once the old leader is gone, and must retry. Idempotent submissions retry safely; anonymous ones do not. |

## Security notes

- **`/raft/*` inter-node RPC has no built-in authentication.** Peers authenticate to one another via network trust (security groups, VPC ACLs, host firewall rules). Never expose the Raft port to the public internet — a compromised peer that can speak the RPC protocol is already inside the cluster's trust boundary.
- **`/cluster/*` admin endpoints are gated by `--admin-auth-mode` when set.** When admin auth is disabled (the default), the endpoints inherit the same network-trust assumption as the RPC. When admin auth is enabled, requests must carry a valid admin token; the `fluree cluster` CLI does not currently mint admin tokens, so operators using auth must either disable it on the Raft port or front it with a proxy that injects credentials.
- **Snapshot ids from peers are validated** before any path is constructed under the snapshots directory: empty, `..`, > 128 bytes, or characters outside `[A-Za-z0-9_.-]` are rejected. A peer cannot use a malformed snapshot id to escape the snapshots subtree.
- **Body size limits on the Raft port are enforced per-route** (vote 1 MiB, append-entries 64 MiB, install-snapshot 1 GiB) — bounded to prevent a compromised peer from forcing oversized buffer allocation. They are not configurable in the current build.
- **The `--listen-addr` (client) port is governed by the same auth knobs as the single-node transaction server** (`--events-auth-*`, `--data-auth-*`, `--admin-auth-*`). Forwarded requests preserve client auth headers across the follower→leader hop — the leader re-evaluates auth against the same trusted-issuer set, so the auth boundary is unchanged.
- **Outbound HTTP redirects on the Raft transport are disabled** to close SSRF via a 302 to an internal address (such as the EC2 instance-metadata service).
