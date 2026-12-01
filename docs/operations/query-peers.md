# Query peers and replication

This document describes how to run the Fluree server (`fluree server run`) in **transaction** mode (event source + transactions) and **peer** mode (read replica). It also documents the **events stream** (`/v1/fluree/events`) and **storage proxy** endpoints (`/v1/fluree/storage/*`) used to keep peers up to date and/or to proxy storage reads.

This guide is written from an **operator / end-user** standpoint: what to deploy, how to configure it, and what to expect from each mode.

For the broader deployment model, including serverless compute, Raft write
availability, and cross-cloud recovery, see
[Scaling and resilience architecture](scaling-and-resilience.md).

## Server roles

The server supports two roles:

- **Transaction server** (`--server-role transaction`)
  - Write-enabled.
  - Produces the nameservice events stream at `GET /v1/fluree/events`.
  - Optionally exposes storage proxy endpoints at `/v1/fluree/storage/*`.
- **Query peer** (`--server-role peer`)
  - Read-only API surface for clients (queries, history, etc.).
  - Subscribes to `GET /v1/fluree/events` from a transaction server to learn about nameservice updates.
  - Reads ledger data from storage (shared-storage deployments), and applies each event to the ledgers it has cached.
  - Forwards write/admin operations to the configured transaction server.

## Events stream (SSE): `GET /v1/fluree/events`

The transaction server exposes a Server-Sent Events (SSE) stream that emits **nameservice changes** for ledgers and graph sources. Query peers use this stream to stay up to date.

### Query parameters

- **`all=true`**: subscribe to all ledgers and graph sources
- **`ledger=<ledger_id>`**: subscribe to a ledger ID (`name:branch`, repeatable)
- **`graph-source=<graph_source_id>`**: subscribe to a graph source ID (`name:branch`, repeatable)

### Events

| Event | Sent when | Payload |
|-------|-----------|---------|
| `ns-record` | A ledger or graph source is created, restored or updated, or a branch is created | `kind` (`ledger` or `graph-source`), `resource_id`, `record`, `emitted_at`. A ledger's `record` carries its heads (`commit_head_id`, `commit_t`, `index_head_id`, `index_t`), its index head revision (`index_seq`), its `storage_root` and its `instance`. |
| `ns-retracted` | A ledger branch or graph source is dropped | `kind`, `resource_id`, `emitted_at`, and for a ledger branch, the `instance` it belonged to when the server knows it |
| `ns-refresh` | A ledger branch's stored history changed without its heads moving: a [permanent erasure](../transactions/permanent-erasure.md) published over its commits, or a purge rewrote its index | `kind` (`ledger`), `resource_id`, `erasures` (the server's erasure generation), `emitted_at` |
| `snapshot-complete` | After the snapshot sent on connecting | `records` (how many the snapshot sent), `erasures` (the server's erasure generation, when it holds erasures), `emitted_at` |

On connecting, a subscriber first receives an `ns-record` for each resource in scope, then `snapshot-complete`, then live events. The same event may be sent more than once.

A resource the subscriber holds that the snapshot did not name was dropped while it was disconnected, and a peer drops it at `snapshot-complete`.

A peer evicts a ledger it cached on `ns-refresh`, and reads its erasure map and decoded index leaves again; a browser peer also drops the blocks it holds in memory and in IndexedDB, which are cached under CIDs an erasure does not change. A server's erasure generation at `snapshot-complete` other than the one at the peer's last snapshot means it may have missed a refresh while disconnected, so it evicts every ledger it cached. A ledger record naming another index at the same `index_t` (a reindex, or a purge rewriting the index) makes a peer reload the ledger. `index_seq` orders a branch's index heads where `index_t` cannot: a record at a lower revision than the index a peer holds is older, whatever its `index_t`, and a peer neither installs it nor reloads for it. The exception is such a record naming another index at a later `index_t`: it may predate a reset, or the branch's count may have gone back (a nameservice restored from a copy, or an earlier 5.0 alpha publishing to it). The peer reads the current record, and if that is the one, the count went back, so it orders that branch by `index_t` again. A server that does not send `index_seq` leaves peers ordering by `index_t`. Older peers ignore `ns-refresh`, and must restart after an erasure publishes.

A proxy-storage peer reads an erased commit through `GET /storage/objects`, which answers with the commit's erasure: the peer reads the replacement, after checking that the chain is that commit's and names that replacement. It takes the proofs on its server's word, as it takes policy-filtered leaves. A subscriber that falls too far behind the live events has its stream ended, so it reconnects and receives a fresh snapshot instead of missing events.

Every ledger has an **instance** id, fixed when it is created. A ledger dropped and created again under the same name gets a new instance and starts again from `t` 0, so heads compare only within one instance:

- A record with another instance than the one a peer holds replaces it, whatever its `t`.
- A retraction naming another instance than the one a peer holds is older than that ledger, and the peer ignores it.
- A retraction without an `instance` applies to whatever the peer holds under the name.

### Authentication and authorization

The `/v1/fluree/events` endpoint can be configured to require Bearer tokens:

- **`--events-auth-mode none|optional|required`**
- **`--events-auth-audience <aud>`** (optional)
- **`--events-auth-trusted-issuer <did:key:...>`** (repeatable)

When authentication is enabled, the token can restrict what the client may subscribe to. Requests that ask for resources not covered by the token are **silently filtered** to the allowed scope.

The repo includes a token generator binary for operator workflows:

- **`fluree-events-token`**: generates Bearer tokens suitable for `GET /v1/fluree/events`

## Peer mode behavior

In peer mode:

- **Write forwarding**: write and admin endpoints are forwarded to the transaction server configured by `--tx-server-url`.
- **Read serving**: query endpoints are served locally, using ledger/index data obtained either from shared storage or via storage proxy reads (see below). History queries are executed via the standard `/query` endpoint with time range specifiers.
- **Staying current**: each event names a ledger's commit head and index. A peer applies it to the ledger it has cached, in place: new commits are added and a new index is installed, while queries go on against the cached state. A ledger the peer has not cached loads on its first query. Each ledger's events are applied in order, one at a time, and apart from other ledgers', so one waiting on slow storage holds up no other; events that arrive faster than a ledger applies them collapse to the latest. An event can arrive after the peer has already read a newer state from storage; one for a commit the peer has passed changes nothing. An event that replaces the ledger's history (a [rebase](../cli/branch.md#fluree-branch-rebase) can move a branch's head back, or lower its index) reloads the ledger, and the cached state serves queries until the reload lands.
- **Index retention**: a peer query reads an index version the transaction server's indexer published, and keeps reading it after a newer one arrives. That indexer's garbage collector decides how long a superseded version stays in storage, so a peer query that outlasts its age guard (15 minutes by default) or its version ceiling (10 old versions by default) can lose the version it is reading. A peer does not collect garbage itself, so set retention on the transaction server; see [Index Retention](../indexing-and-search/background-indexing.md#index-retention).

### Peer configuration (SSE subscription)

- **`--server-role peer`**
- **`--tx-server-url <base-url>`** (required)
- **`--peer-events-url <url>`** (optional; default is `{tx_server_url}/v1/fluree/events`)
- **`--peer-events-token <token-or-@file>`** (optional; Bearer token for `/v1/fluree/events`)
- Subscribe scope:
  - **`--peer-subscribe-all`** or
  - **`--peer-ledger <ledger_id>`** (repeatable) and/or **`--peer-graph-source <graph_source_id>`** (repeatable)

### Peer storage access modes

Peer servers support two storage access modes:

- **Shared storage** (`--storage-access-mode shared`, default)
  - The peer reads the same storage backend as the transaction server (shared filesystem, shared bucket credentials, etc.).
  - Requires `--storage-path`.
  - The peer only reads: the nameservice, write-ahead log, staging files and indexes on that storage are the transaction server's. A peer runs no indexer, whatever `--indexing-enabled` says.
  - **Upgrading from v4.2.7:** a v4.2.7 shared-storage peer writes the transaction server's nameservice record and can move its head back, losing acknowledged commits. Upgrade (or stop) every shared-storage peer before, or together with, the transaction server.
- **Proxy storage** (`--storage-access-mode proxy`)
  - The peer does **not** need direct storage credentials.
  - The peer fetches all storage reads through the transaction server’s `/v1/fluree/storage/objects/{cid}` endpoint (raw CAS bytes, verified against the CID client-side), including index leaves and dictionary blobs — so queries execute locally on the peer against remotely served index content.
  - Requires `--tx-server-url` and a **storage proxy token** via `--storage-proxy-token` or `--storage-proxy-token-file`. The token's ledger scope is full-access per ledger (see the storage proxy section below).
  - `--storage-path` is ignored in this mode.

## Storage proxy endpoints (transaction server): `/v1/fluree/storage/*`

Storage proxy endpoints allow a peer to read storage **through** the transaction server, rather than holding storage credentials directly. This is intended for environments where storage is private and peers cannot access it.

Storage proxy supports two read tiers:

- **Raw CAS object reads** (`GET /v1/fluree/storage/objects/{cid}`): canonical
  content-addressed bytes for any replication-relevant kind, including raw
  index leaves and dictionary blobs. Bytes are integrity-verified against the
  CID by the server before serving, and clients verify them again on receipt.
  This tier serves **full ledger content without policy filtering** — the
  bearer token's ledger scope is the access decision.
- **Policy-mediated block reads** (`POST /v1/fluree/storage/block`): leaf
  blocks are always decoded and policy-filtered before transport (FLKB
  format); raw FLI3 leaf bytes are never returned on this endpoint. Non-leaf
  blocks are returned as raw bytes.

Peers in proxy storage mode read through the **raw object tier** (with
client-side CID verification). The policy-mediated tier is the transport for
future fine-grained (row-filtered) peer access.

### Enablement

Storage proxy endpoints are disabled by default. Enable them on the transaction server:

- **`--storage-proxy-enabled`**
- **`--storage-proxy-trusted-issuer <did:key:...>`** (repeatable; optional if you reuse `--events-auth-trusted-issuer`)
- **`--storage-proxy-default-identity <iri>`** (optional; used when token has no `fluree.identity`)
- **`--storage-proxy-default-policy-class <class-iri>`** (optional; applies policy in addition to identity-based policy)
- **`--storage-proxy-debug-headers`** (optional; debug only—can leak information)

### AuthZ claims (Bearer token)

Storage proxy endpoints require a Bearer token that grants storage proxy permissions:

- **`fluree.storage.all: true`**: access all ledgers (graph source artifacts are denied in v1)
- **`fluree.storage.ledgers: ["books:main", ...]`**: access specific ledgers
- **`fluree.identity: "ex:PeerServiceAccount"`** (optional): identity used for policy evaluation in policy-filtered read mode

Unauthorized requests return **404** (no existence leak).

### Endpoints

#### `GET /v1/fluree/storage/ns/{ledger-id}`

Fetch a nameservice record for a ledger ID. Requires storage proxy authorization for that ledger.

The response includes a `serving` array (`"query"`, `"blocks"`) advertising the tiers this server offers for the ledger, computed from the ledger's `f:servingDefaults` setting group (see [setting groups](../ledger-config/setting-groups.md)). Clients use it to negotiate between query-shipping and peer (local compute) modes. A ledger with `f:serveBlocks false` returns 404 from all raw-content endpoints (`/storage/block`, `/storage/objects`, `/commits`, `/pack`); one with `f:serveQuery false` returns 403 from query endpoints on the origin. The server-wide coarse view is advertised unauthenticated in `/.well-known/fluree.json` under `serving`.

#### `GET /v1/fluree/storage/config/{ledger-id}`

Fetch what a reader needs of the ledger's config (`null` when the ledger has no retention registration), with the same authorization as the nameservice record: the registration's activation and its [removal journal](../transactions/history-retention.md), the journal's removals inline, readable without the server's storage. A peer reads it before each time-travel query, so it refuses the history the ledger refuses. The response carries an `ETag`; a request whose `If-None-Match` names the current one is answered `304` with no body, as the peer's repeat reads are. A server without this endpoint answers 404, which a peer reads as no journal; a peer treats any other refusal, such as a 403 from a proxy in front of the server, as an error rather than an empty journal, and fails the query.

A ledger with a removal serves its raw content only to a token with audit access (`fluree.ledger.audit.all`, or `fluree.ledger.audit.ledgers` naming the ledger; see [History retention](../transactions/history-retention.md)): its commits and transactions, and its index (root, branches, leaves, dictionaries, history sidecars, spatial and statistics artifacts), any of which can hold a removed value. Only its config is served without. A peer serving such a ledger therefore needs an audit token; it refuses the removed history at query time from the journal it reads.

#### `GET /v1/fluree/storage/objects/{cid}?ledger={ledger-id}`

Fetch a CAS object by **CID** as canonical raw bytes (`application/octet-stream`).
Serves all replication-relevant kinds: commits, txns, ledger config, index
roots, branches, **raw FLI3 leaves**, and dictionary blobs; only internal GC
records are refused. The server verifies the bytes against the CID before
responding (a mismatch is treated as storage corruption), and clients verify
again on receipt — the payload is canonical, so it is safe to cache
indefinitely under its CID.

Because raw index content bypasses policy filtering, this endpoint's access
model is **all-or-nothing per ledger**: the token's `fluree.storage.*` scope
must cover the requested ledger, and such tokens must only be issued to
principals entitled to the ledger's full contents.

Single-range `Range: bytes=start-end` requests are honored with a 206
Partial Content response (`Content-Range` included). The server verifies the
**full** object against its CID before slicing, so partial responses carry
the same corruption guarantee; peers use this for leaflet-granular index
reads instead of pulling whole objects.

#### `GET /v1/fluree/storage/credentials?ledger={ledger-id}`

For S3-backed servers: mint short-lived STS credentials scoped to the
ledger's S3 prefix so the peer reads index content **directly from S3**
(native ranged reads, no origin bandwidth). Guarded exactly like raw object
serving. Enable with:

- **`--storage-vend-enabled`** (`FLUREE_STORAGE_VEND_ENABLED`)
- **`--storage-vend-role-arn <arn>`** — IAM role the server assumes per
  grant; the role's permissions are the ceiling, each grant is narrowed by a
  session policy to the requested ledger's prefix. The server's own AWS
  identity needs `sts:AssumeRole` on this role.
- **`--storage-vend-ttl-secs`** (default 900, the STS minimum). A minted
  grant stays valid until expiry — token revocations and `f:serveBlocks`
  changes take effect at grant expiry, so keep TTLs short.

Requires single-bucket S3 storage (split commit/index bucket layouts are
refused). Peers probe this endpoint and fall back to proxied block reads on
404, so enabling/disabling it is transparent to consumers.

#### `POST /v1/fluree/storage/block`

Fetch a block/blob by **CID** with policy mediation. The request includes the **ledger ID** so the server can authorize the request and derive the physical storage address internally. Currently supports:

- `Accept: application/octet-stream` (raw bytes for **non-leaf** blocks; leaf blocks still return FLKB — raw FLI3 leaves are never served on this endpoint)
- `Accept: application/x-fluree-flakes` (binary “FLKB” transport of policy-filtered **leaf** flakes only)
- `Accept: application/x-fluree-flakes+json` (debug-only JSON flake transport; leaf flakes only)

If the client requests a flakes format for a **non-leaf** block, the server returns **406 Not Acceptable**. Clients (and peers in proxy mode) should retry with `Accept: application/octet-stream` in that case.

Example request body:

```json
{
  "cid": "bafy...leafOrBranchCid",
  "ledger": "mydb:main"
}
```

##### Policy filtering semantics (leaf flakes)

When a flakes format is requested and the block is a ledger leaf:

- The transaction server loads policy restrictions using the **effective identity** and **effective policy class**:
  - **effective identity**: token `fluree.identity` if present, otherwise `--storage-proxy-default-identity` (if configured)
  - **effective policy class**: `--storage-proxy-default-policy-class` (if configured; token-driven policy class selection may be added later)
- If the resolved policy is **root/unrestricted**, the server returns all leaf flakes (still encoded as FLKB in `application/x-fluree-flakes` mode).
- If the resolved policy is **non-root**, the server filters leaf flakes before encoding them for transport.

> Note: the peer can still apply additional client-facing policy enforcement on top of this. Client-side policy can only further restrict results; it cannot “recover” facts filtered out upstream.

### Security notes and limitations

- **Branch/commit leakage (v1 limitation)**: filtering leaves without rewriting branches/commits can leak structure/existence information to the peer identity. This is currently an accepted v1 limitation.
- **Graph source artifacts (v1)**: storage proxy denies graph-source artifacts by returning 404 even when `fluree.storage.all` is present.

## Deployment examples

### Transaction server (events + storage proxy)

```bash
fluree server run \
  --listen-addr 0.0.0.0:8090 \
  --storage-path /var/lib/fluree \
  -- \
  --server-role transaction \
  --events-auth-mode required \
  --events-auth-trusted-issuer did:key:z6Mk... \
  --storage-proxy-enabled
```

### Query peer (shared storage)

```bash
fluree server run \
  --listen-addr 0.0.0.0:8091 \
  --storage-path /var/lib/fluree \
  -- \
  --server-role peer \
  --tx-server-url http://tx.internal:8090 \
  --peer-subscribe-all \
  --peer-events-token @/etc/fluree/peer-events.jwt
```

### Query peer (proxy storage mode)

In proxy storage mode, the peer does not need `--storage-path` and instead needs a storage proxy token:

```bash
fluree server run \
  --listen-addr 0.0.0.0:8091 \
  -- \
  --server-role peer \
  --tx-server-url http://tx.internal:8090 \
  --storage-access-mode proxy \
  --storage-proxy-token @/etc/fluree/storage-proxy.jwt \
  --peer-subscribe-all \
  --peer-events-token @/etc/fluree/peer-events.jwt
```
