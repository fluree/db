# Raft command queue and replicated state machine

How `fluree-db-consensus`'s Raft mode replicates writes across a cluster. The operations-facing recipe (cluster bootstrap, day-2 admin, security boundaries) lives in [Raft clusters (replicated writes)](../operations/raft-clusters.md); this doc covers the design choices behind the implementation.

## Goals and constraints

The transactional path on a Fluree server is non-trivial: a write has to parse JSON-LD / SPARQL Update, evaluate policy, generate flakes, resolve conflicts, write a commit blob to content-addressed storage (CAS), and update the branch head. Replicating this naively across a Raft cluster — by replaying the full work on every node — runs into three problems:

1. **The work isn't deterministic in the inputs the log carries.** Policy evaluation, conflict resolution, indexing side-effects, and CAS writes all depend on state the log doesn't replicate (cache contents, wall-clock ordering, storage backend addresses).
2. **The log would bloat.** Commit envelopes can be megabytes; replicating them through the log instead of CAS doubles the network and storage cost of every write for no benefit — every node already has CAS access.
3. **Stage time is unbounded.** Some transactions take seconds (large updates, complex policy, indexing). Blocking the openraft commit path on that work would extend leader heartbeat latency and degrade liveness.

The design splits the work: the Raft log replicates **decisions** (branch head moved to CID `x` at queue position `n`), and the CAS holds the **bytes** (envelopes, commit blobs, index artifacts). Only the leader stages, but every node observes the result.

## Component map

The Raft consensus crate (`fluree-db-consensus/src/raft/`) is structured as a set of cooperating components. The application-agnostic pieces — durable log/snapshot storage, node identity, rendezvous ownership — have been extracted to `fluree-raft-core` so other replicated groups can reuse them; paths below say which crate a component lives in when it is not `fluree-db-consensus`:

| Component                  | Lives where                                              | Job                                                                                                         |
| -------------------------- | -------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `Command`, `Response`      | `state_machine.rs`                                       | The log entry types. ~20 variants spanning transaction flow, ledger lifecycle, and metadata.                |
| `NameServiceState`         | `state_machine.rs`                                       | The replicated in-memory state: branch heads, ledger registry, per-branch queues, idempotency cache.        |
| `NameServiceApp`           | `app.rs`                                                 | The pure reduction: routes a `Command` through `state_machine::apply`, mirrors membership, owns the snapshot codec. |
| `NameServiceObserver`      | `app.rs`                                                 | The effects: event bus, waiter resolution, staged receipts, releases, ledger-cache watermark. Captured under the state lock, published after it drops. |
| `StateMachineAdapter`      | `state_machine_adapter.rs`                               | The two above composed with `fluree_raft_core::state_machine::StateMachineAdapter`, which owns last-applied, membership, and snapshot persistence. |
| `RaftIntegration`          | `integration.rs`                                         | One-call consensus assembly: storage, adapters, `Raft`, `RaftNameService`, routers, channels. Host-agnostic — moved here from the server binary, which it never depended on. |
| `EmbeddedRaftNode`         | `embedded.rs`                                            | Wires a `Fluree` engine to a `RaftIntegration`: the committer, worker supervisor, leader watcher, release task, and their shutdown order. What an embedding process calls instead of re-deriving `FlureeServerBuilder::build`. |
| `LogStore`, `SnapshotStore`| `fluree-raft-core` `log_adapter.rs`, `storage/{fs,memory}.rs` | openraft's `RaftLogStorage`/`RaftLogReader`/`RaftSnapshotBuilder`. Local-disk persistence. The backends are openraft-free — they store opaque `Vec<u8>` payloads. |
| `HttpRaftNetworkFactory`   | `fluree-raft-core` `network.rs`                          | Inter-node RPC (`/raft/vote`, `/raft/append-entries`, `/raft/install-snapshot`) over HTTP. Generic over the type config; `network.rs` here keeps only the nameservice-specific `NetworkConfig` fields. |
| `RaftAdmin` / `/cluster/*` | `fluree-raft-core` `admin.rs`                            | Operator-facing membership endpoints (`initialize`, `add-learner`, `change-membership`, `status`).         |
| Follower-forward middleware| `fluree-raft-core` `forward.rs`                          | Axum middleware that proxies leader-only client requests to the current leader. Generic over a `LeaderView` source. |
| `QueuedTransactor`         | `queued_transactor.rs`                                   | Client-side proposer. Builds envelopes, writes to CAS, proposes `EnqueueCommand`, awaits the typed receipt. |
| `commit_worker::Worker`             | `commit_worker.rs`                                       | Node-scoped, one per branch this node owns under rendezvous. Drains the queue, stages work, writes the blob to CAS, publishes `ApplyHead` — locally if leader, via `apply_staged_commit` if not. |
| `EvictionScheduler`        | `eviction_scheduler.rs`                                  | Leader-only. Periodically proposes `EvictIdempotency` to age out the cache.                                |
| `PeerContact`              | `contact.rs`                                             | Runs on every node. Opens a connection to each other voter twice a second and remembers since when that has failed. A connection rather than a request: the kernel completes it for a process too busy to answer. |
| `LivenessMonitor`          | `liveness_monitor.rs`                                    | Leader-only. Proposes `SetWorkerEligibility` to take a voter's branches away, once it has been out of contact and acknowledged nothing for 2 s or has fallen behind for 15 s, and to give them back. |
| `RaftThreads`              | `threads.rs`                                             | The runtime Raft's tasks, its RPC client, the private listener, `PeerContact` and `LivenessMonitor` run on. Staging holds the process's other threads for as long as a transaction computes; nothing that does may run here. |
| `RaftNameService`          | `nameservice.rs`                                         | The replicated `NameService` impl. Reads observe `NameServiceState`; writes propose log entries.            |
| `WaiterMap`                | `waiter.rs`                                              | Per-process registry of *local interest*. Armed by `request_cid` before proposing, bound to a `queue_id` when this node applies the enqueue. Only local proposals are tracked, so a follower's map stays empty. |
| `StagedReceiptMap`         | `staged_receipt.rs`                                      | Per-process map carrying typed apply receipts (flake counts, tally, conflict resolution) from worker to transactor on the same node. |

Three of these (`EvictionScheduler`, `LivenessMonitor`, the indexer's catch-up sweep) are gated on leadership: the leader watcher spawns / stops them in response to `current_leader()` changes. `commit_worker::Worker` is deliberately **not**: the worker supervisor runs on every node and owns whichever branches rendezvous-hash to it, so the blob-writing half of a commit is spread across the cluster rather than serialized through the leader. Indexing follows ownership too: the worker triggers its node's background indexer once a commit brings novelty to `reindex_min_bytes`, and that node publishes the index head through `RaftNameService`, which a follower sends to the leader over `apply_index_head`. The follower-forward middleware runs everywhere and simply does nothing on the leader.

## Submission flow in detail

Stages, traced end-to-end:

```
Client → POST /api/transact
   ↓ (any node)
[follower-forward middleware]
   ├─ this node is leader  → next.run() (continue locally)
   └─ this node is follower → HTTP forward to leader's client_addr
        ↓
[QueuedTransactor on leader]
   1. stamp the QueuedRequest envelope with a fresh submission id and
      write it to CAS  → request_cid
      (the stamp makes request_cid unique per submission, so identical
       requests never share an envelope; body_hash leaves it out, so a
       keyed retry still matches the original)
   2. arm interest on WaiterMap keyed by request_cid → ticket
      (before proposing: the queue_id does not exist yet, and arming
       first is what lets a fast worker's ApplyHead find a waiter)
   3. propose Command::EnqueueCommand { request_cid, body_hash, kind, idempotency_key? }
        ↓
[Raft consensus]
   4. leader appends to log, replicates to quorum
   5. on quorum, state machine applies on every node:
        - state.queues[branch].push_back(QueueEntry { queue_id, envelope_cid, ... })
        - each node binds any locally-armed interest for request_cid to
          queue_id; a follower has none, so this is a no-op there
        ↓
[commit_worker::Worker on the node that OWNS branch — rendezvous, often a follower]
   6. polls state.queues[branch].front()
   7. fetches envelope from CAS, stages via `Fluree` API
   8. writes commit blob to CAS → head_cid   (the bytes never enter the log)
   9. stashes AppliedReceipt in StagedReceiptMap[queue_id]
  10. publish ApplyHead { branch, queue_id, head_cid, ... }:
        leader   → propose locally
        follower → POST /raft/apply_staged_commit to the leader (CID only)
        ↓
[Raft consensus]
  11. leader appends, replicates to quorum
  12. on quorum, state machine applies on every node:
        - state.refs[branch].head = head_cid
        - state.queues[branch].pop_front()
        - take StagedReceiptMap[queue_id] → resolve WaiterMap[queue_id]
          with the receipt. No local waiter (every follower) → dropped,
          not buffered
        ↓
[QueuedTransactor on leader]
  13. ticket.wait() returns the receipt → return to client
        ↓
[follower-forward middleware (if forwarded)]
  14. relay response verbatim to client
```

Why two separate log entries (`EnqueueCommand` then `ApplyHead`) instead of one combined "apply this transaction"?

- The state machine must apply deterministically given the log entry alone. The output of staging (head CID, flake count, conflict outcome) depends on the leader's local state and CAS writes — neither is in the log. Putting the *result* on the log lets every node apply the same outcome without re-running the stage.
- An idempotent retry that lands while the original is still queued can be deduplicated at `EnqueueCommand` (the state machine sees the matching idempotency key and short-circuits) — without needing to re-stage.
- The queue is the unit of fairness. Multiple writers to the same branch land in a FIFO; the worker drains in order and `ApplyHead` references the `queue_id` it's draining. A racing admin operation that resets the branch head produces a `BranchHeadReset` poison record on the front entry rather than corrupting the queue.

### Receipts: replicated vs. process-local

Apply receipts come in two flavors:

- **`AppliedReceipt::Detailed { tally, conflict_outcome, ... }`** — the typed result of a successful stage, including flake counts, indexing status, and conflict resolution. Carried out-of-band in `StagedReceiptMap` on the leader and signaled to the local waiter. Not in the log.
- **`AppliedReceipt::Minimal { head, t }`** — head identity only. Synthesized on every node when applying `ApplyHead`, used by remote nodes and as a fallback on the leader when the staged receipt is missing (e.g. after a leader transition that stranded the receipt).

The split keeps the log encoding small (the heavy receipt fields don't replicate) while still giving the proposing client the rich result on the happy path. Followers that forwarded the original request see the leader's full response; followers reading the head independently see the minimal version.

### Waiting for the outcome

The leader's `QueuedTransactor` parks on its waiter ticket in probe intervals (default 8 s; `EmbeddedRaftConfig::with_submit_wait`). A probe that fires is a check, not a verdict: while the entry is still in the replicated per-branch queue and the cluster has a leader, the submission is alive and the wait continues without spending a retry attempt. Only a probe that finds the entry gone, or the node leaderless, spends an attempt on the idempotent re-propose path. A ceiling on total parked time (default 10 minutes; `with_submit_max_wait`) backstops a worker that never finishes, and reports the outcome as unknown rather than failed, because the commit may still land.

Each waiter sleep is capped at the remaining ceiling budget, so a shorter ceiling takes effect before the next scheduled probe. An already-ready receipt still wins; a missing entry retains its outcome grace and retry handling.

Two consequences of that shape:

- The entry leaves the queue under the state lock, but the waiter resolves in the observer's effects, after the lock drops. A probe can see the entry gone a moment before the receipt lands, so a gone-entry probe waits a short grace on the ticket before spending an attempt.
- The ceiling is longer than every other timeout on the path. The follower → leader forward middleware gives up after 60 s (`FORWARD_REQUEST_TIMEOUT` in `fluree-raft-core`), and the server binary applies no request timeout of its own, so a forwarded write whose stage outlasts 60 s returns a 504 at the follower while the leader commits it. Load balancers in front of the server usually sever idle requests sooner still. Aligning these is tracked in #1382.

### Envelope lifetime

Every submission writes an envelope of its own. `QueuedTransactor` stamps the request with a fresh submission id before encoding it, so `request_cid` is unique per submission even when two requests are byte-identical. `body_hash` is derived from the request with the stamp cleared, so a keyed retry still matches the original's idempotency entry.

The envelope is released in one place, once the propose loop has settled what became of it. On a cluster that collects garbage, a release records the envelope for the cluster's collection, which alone deletes blobs there; elsewhere it deletes the envelope directly:

- **Turned away** on every attempt (a state-machine rejection or idempotency answer, or a Raft error before the log) — nothing will read it, so the proposer releases it.
- **Joined** another submission's in-flight entry under the same key (`InFlight`) — that entry reads its own envelope, so this one is released.
- **Queued** (`Enqueued`) — the queue owns the envelope from then on. It is released at apply (keyless) or at idempotency eviction; a later attempt that fails must not release it from under the entry.
- **Unknown** (Raft `Fatal`) — the entry may have committed before the local loop crashed and a worker on the new leader may read it, so it is left in place. Eviction sweeps it if the entry never committed.

## Log entry types

`Command` variants are grouped by purpose:

**Transaction flow:**

- `EnqueueCommand { branch, envelope_cid, body_hash, kind, idempotency_key? }` — append a queue entry.
- `ApplyHead { branch, queue_id, head_cid, ... }` — strict head advance, pop the queue front.
- `CompleteNoOp { branch, queue_id, ... }` — pop the queue front of a branch with no head whose entry changed nothing, recording the no-op receipt at `t` 0; the branch keeps no head.
- `PoisonQueueEntry { branch, queue_id, reason }` — abandon a queued entry with a typed reason (`BranchHeadReset`, `BranchDropped`, `Poisoned { ... }`).
- `EvictIdempotency { cutoff_millis }` — age out idempotency cache entries older than the cutoff. Released CAS envelopes fan out per node.

**Ledger lifecycle:**

- `CreateLedger`, `CreateBranch`, `DropBranch`, `PurgeLedger`, `RetractLedger`, `ResetHead` — admin operations that mutate the registry. Each has companion entries to clear matching idempotency entries / queues.

**Metadata and refs:**

- `AdvanceIndexHead`, `RewriteIndexHead` — index pointer updates. `Advance` is strict-monotonic; `Rewrite` allows equal-or-different for admin rebinds.
- `CompareAndSetRef` — generic CAS over a named ref, gated by an expected-prior CID.
- `PushStatus`, `PushConfig`, `PublishGraphSource*` — peer / graph-source state.

**Restore:**

- `Restore(Begin | Part | Commit | Abort)` — install a checkpoint file into a group that holds no data, in pieces of at most 128 KiB staged out of sight until the commit checks them against the file's digest and installs it at once. Only a new group restoring a backup proposes them.

The log can carry any of these; the state machine resolves them deterministically against the in-memory `NameServiceState`.

## Snapshot design

openraft snapshots the state machine every N entries (configured via `RaftConfig::snapshot_policy`). The adapter serializes `NameServiceState` via [postcard](https://github.com/jamesmunns/postcard) — chosen for its compact binary representation and stable schema-by-struct discipline — plus `last_applied` and `last_membership`.

Snapshots are stored as:

```
<raft_storage_path>/raft/snapshots/
   current             # plain-text snapshot id
   <id>.meta           # postcard-encoded SnapshotMeta
   <id>.data           # raw NameServiceState bytes
```

Atomic writes throughout: write to a temp file, fsync, rename, fsync the parent directory. A crash mid-snapshot leaves the previous snapshot intact via `current`.

On restart, `StateMachineAdapter::open` restores the latest snapshot first; openraft then replays the log from `last_applied + 1`. Without the restore step, log replay would have to start at index 0, which fails once the log has been compacted past it (i.e. always after the first snapshot).

Snapshot ids are validated against a path-traversal guard before any disk path is constructed: non-empty, ≤ 128 bytes, alphanumeric + `-_.` only, no `..`. This is enforced on receipt of an `install-snapshot` RPC — a malicious or buggy peer cannot push a snapshot id that would escape the snapshots subtree.

## Network transport

Inter-node RPC is plain HTTP over `reqwest`, with:

Per-request settings live on `fluree_raft_core::network::RaftTransportConfig`:

- `rpc_timeout` (vote, append): 500 ms (default)
- `snapshot_timeout`: 30 s (default)
- Per-route body size limits: vote 1 MiB, append-entries 64 MiB, install-snapshot 1 GiB
- `forward_max_body_bytes`: 64 MiB — what a follower buffers before relaying

Client settings live on `HttpClientConfig`, separately, because they are baked
into the shared `reqwest::Client` and cannot vary per request or per group:

- `connect_timeout`: 250 ms (default)
- `pool_idle_timeout`: 90 s (default)
- Redirects disabled (SSRF guard against 302s to internal addresses). The
  `RaftHttpClient` newtype carries that guarantee in its type, so an injected
  client cannot quietly reinstate them.

The nameservice's own `NetworkConfig` embeds both as `transport` and
`http_client`, and adds the fields only it needs (`cross_node_propose_timeout`,
the staged-commit and queue-poison body caps). All are overridable at
integration time, though the server binary doesn't currently expose tuning
knobs for them.

Why plain HTTP rather than gRPC or a custom protocol? Two reasons:

- The same axum router that hosts the inter-node port also hosts `/cluster/*` admin, which fits naturally in HTTP. Operators can curl the admin endpoints; tooling can intercept with standard HTTP proxies.
- openraft's `RaftNetworkFactory` trait abstracts the transport. HTTP is the lowest-overhead option that's portable across operator environments. Switching to gRPC later doesn't disturb the state machine.

## Why this design

A few alternatives we considered and rejected:

**Replicate commit blobs through the log.** Simplest design, but the log inflates with the size of every transaction. With a 64 MiB append-entries limit and large commits, the log churns through snapshots aggressively, and follower catch-up bandwidth scales with the total commit history rather than with the head set.

**Stage on every node (deterministic state machine apply).** Would let a follower verify the leader's work, but staging touches non-deterministic state: cache contents, wall-clock timestamps in indexing decisions, CAS write outcomes that depend on backend behavior. Forcing determinism would require reworking the entire commit path. The current design treats the leader as the source of truth for the *result* and replicates the result.

**Use openraft's built-in linearizable read API.** openraft offers a primitive for serving reads through the consensus log, but our reads have stricter latency requirements than that path provides. Reading directly from the locally-applied `NameServiceState` is much faster and is correct because the state machine applies under the same lock that the read path acquires.

**Single combined "apply commit" log entry.** Discussed under [Submission flow](#submission-flow-in-detail). The two-entry design (`EnqueueCommand` → `ApplyHead`) gives idempotent retries cheap deduplication and lets the staging work happen between the two replication rounds.

## See also

- [Raft clusters (replicated writes)](../operations/raft-clusters.md) — operator-facing recipe.
- [`fluree cluster` CLI](../cli/cluster.md) — admin subcommand reference.
- [Nameservice schema v2](nameservice-schema-v2.md) — the underlying nameservice model that the Raft variant replicates.
- [Storage-agnostic commits and sync](storage-agnostic-commits-and-sync.md) — the CAS layer the Raft state machine sits on top of.
