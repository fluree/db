# Storage Traits Design

This document describes the storage trait architecture in Fluree DB, explaining the design rationale and providing guidance for implementing new storage backends.

## Overview

Fluree uses a layered storage abstraction that separates:
- **Content-addressed access** (`fluree-db-core`): The `ContentStore` trait provides get/put/has operations keyed by `ContentId` (CIDv1). This is the primary interface for all immutable artifact access (commits, index roots, leaves, dicts).
- **Physical storage traits** (`fluree-db-core`): Runtime-agnostic storage operations (`StorageRead`, `StorageWrite`, `ContentAddressedWrite`) with standard `Result<T>` error handling. These handle the physical I/O layer beneath ContentStore.
- **Extension traits** (`fluree-db-nameservice`): Nameservice-specific operations with `StorageExtResult<T>` for richer error semantics (CAS operations, pagination, etc.).

See [ContentId and ContentStore](content-id-and-contentstore.md) for the content-addressed identity model.

## Quick Start: The Prelude

For convenient imports, use the storage prelude:

```rust
use fluree_db_core::prelude::*;

// Now you have access to:
// - Storage, StorageRead, StorageWrite, ContentAddressedWrite (traits)
// - MemoryStorage, FileStorage (implementations)
// - ContentKind, ContentWriteResult, ReadHint (types)

async fn example<S: Storage>(storage: &S) -> Result<()> {
    let bytes = storage.read_bytes("some/address").await?;
    storage.write_bytes("other/address", &bytes).await?;
    Ok(())
}
```

For API consumers, `fluree-db-api` re-exports all storage traits:

```rust
use fluree_db_api::{Storage, StorageRead, MemoryStorage};
```

## Trait Hierarchy

```text
              ┌──────────────────────┐
              │    ContentStore      │  get(ContentId), put(ContentKind, bytes), has(ContentId)
              └──────────────────────┘
                    (primary interface for immutable artifacts)

              ┌─────────────────┐
              │   StorageRead   │  read_bytes, exists, list_prefix
              └────────┬────────┘
                       │
              ┌────────┴────────┐
              │  StorageWrite   │  write_bytes, delete
              └────────┬────────┘
                       │
        ┌──────────────┴──────────────┐
        │   ContentAddressedWrite     │  content_write_bytes[_with_hash]
        └──────────────┬──────────────┘
                       │
              ┌────────┴────────┐
              │     Storage     │  (marker trait - blanket impl)
              └─────────────────┘
                    (physical I/O layer)
```

`ContentStore` is the content-addressed layer that sits above the physical storage traits. It maps `ContentId` values to physical storage locations via the underlying `Storage` implementation.

## ContentStore (fluree-db-core)

The `ContentStore` trait is the primary interface for accessing immutable, content-addressed artifacts (commits, index roots, leaves, dictionaries, etc.).

```rust
#[async_trait]
pub trait ContentStore: Debug + Send + Sync {
    /// Retrieve bytes by content ID
    async fn get(&self, id: &ContentId) -> Result<ContentBytes>;

    /// The bytes when this machine already has them, without fetching.
    /// Sync readers try this before bridging to `get`.
    fn get_local(&self, id: &ContentId) -> Result<Option<ContentBytes>> { Ok(None) }

    /// Store bytes, returning the computed ContentId
    async fn put(&self, kind: ContentKind, bytes: &[u8]) -> Result<ContentId>;

    /// Check whether an object exists
    async fn has(&self, id: &ContentId) -> Result<bool>;

    /// Whether `get_range` reads only the requested bytes. When it does not,
    /// readers fetch an object whole once instead of range-reading it.
    fn supports_ranged_reads(&self) -> bool { false }

    /// Hints, ignored by a store with no local tier: warm it with `id`
    /// ahead of sync reads, or keep bytes just written for reads to come.
    async fn prefetch(&self, id: &ContentId) -> Result<()> { Ok(()) }
    fn keep_local(&self, id: &ContentId, bytes: &[u8]) {}
}
```

Readers never ask a `ContentStore` whether it is remote. The disk artifact
cache is a store wrapper, `CachedContentStore`, that serves reads from the
inner store's local tier, then its cache directory, then a coalesced fetch
that writes the directory; it never copies what the inner store serves
locally. `StorageBackend::with_disk_cache` applies it where the store stack is
assembled, from the storage's own answers (below): a remote plaintext storage
gets the cache, a remote storage that decrypts on read gets coalesced fetches
and nothing on disk, and a local one is left alone. Every `Fluree` and
`LedgerManager` constructor applies it. Cache entries are keyed by CID and
shared, but a fetch is coalesced only among one backend's readers of one
namespace: a waiter takes the leader's outcome without running its own read,
so a child branch's miss must not fail its parent's concurrent read, and a
reader with a different key must not receive another's plaintext. A release
reaches the inner store first and evicts the cache entry after. Ledger verification reads through
`StorageBackend::without_disk_cache`, since a cached copy would hide an object
the storage has lost.

**Design notes:**
- `ContentId` is a CIDv1 value encoding the hash function, digest, and content kind (multicodec). See [ContentId and ContentStore](content-id-and-contentstore.md).
- `ContentKind` enables routing to different storage tiers (commit store vs index store) without parsing URL paths.
- `put` computes the content hash and returns the derived `ContentId`.
- Implementations include `MemoryContentStore` (for testing), `StorageContentStore<S>` (adapts a `Storage` backend), and `BranchedContentStore` (branch-scoped reads).

## Physical Storage Traits (fluree-db-core)

The physical storage traits handle raw byte I/O against storage backends (filesystem, S3, memory). `ContentStore` implementations typically wrap these.

### StorageRead

Read-only storage operations. Implement this for any storage that can retrieve data.

```rust
#[async_trait]
pub trait StorageRead: Debug + Send + Sync {
    /// Read raw bytes from an address
    async fn read_bytes(&self, address: &str) -> Result<Vec<u8>>;

    /// Read with a hint for content type optimization
    /// Default implementation ignores the hint
    async fn read_bytes_hint(&self, address: &str, hint: ReadHint) -> Result<Vec<u8>> {
        self.read_bytes(address).await
    }

    /// Check if an address exists
    async fn exists(&self, address: &str) -> Result<bool>;

    /// Read a `[start, end)` byte range from an address.
    /// Default implementation fetches the full object and slices; backends
    /// that support native range reads (S3, HTTP) should override.
    async fn read_byte_range(&self, address: &str, range: std::ops::Range<u64>)
        -> Result<Vec<u8>>;

    /// List all addresses with a given prefix
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>>;

    /// List addresses under a prefix together with byte sizes.
    /// Default implementation returns an error indicating the backend does
    /// not support cheap metadata listing. Backends with native list+size
    /// (S3 `list_objects_v2`, GCS, etc.) should override.
    async fn list_prefix_with_metadata(&self, prefix: &str)
        -> Result<Vec<RemoteObject>>;

    /// The bytes at `address` when this machine already has them: a local
    /// file (mapped, or read when small) or bytes held in memory. `Ok(None)`
    /// when absent or remote; `Err` when a local copy cannot be read.
    fn get_local(&self, address: &str) -> Result<Option<ContentBytes>> { Ok(None) }

    /// Whether bytes read here may be persisted unencrypted outside this
    /// storage. Plain backends answer `true`; `EncryptedStorage` answers
    /// `false`; wrappers delegate.
    fn permits_plaintext_cache(&self) -> bool;

    /// Whether reads leave the machine. A routing storage answers `true` when
    /// any backend it routes to is remote; wrappers delegate.
    fn is_remote(&self) -> bool;

    /// The key-rotation surface when this storage encrypts at rest, else
    /// `None`. Wrappers delegate; `EncryptedStorage` returns itself.
    fn encryption_admin(&self) -> Option<Arc<dyn EncryptionAdmin>>;
}

/// `(address, size)` pair returned by `list_prefix_with_metadata`.
pub struct RemoteObject {
    pub address: String,
    pub size_bytes: u64,
}
```

`is_remote`, `permits_plaintext_cache` and `encryption_admin` have no default
on purpose. A wrapper that forgot to delegate would otherwise attach a
plaintext disk cache to an encrypted ledger, leave a remote one uncached, or
report an encrypted store as plaintext (to the status endpoint and to key
rotation). Every implementation has to answer, so the compiler catches a
missing delegation. The first two are read once, by
`StorageBackend::with_disk_cache`, when the store stack is assembled.

`EncryptionAdmin` is what key rotation drives:

```rust
#[async_trait]
pub trait EncryptionAdmin: Send + Sync {
    /// Ids of every key the storage can decrypt with, current first.
    fn key_ids(&self) -> Vec<u32>;
    /// Id of the key that encrypts new writes.
    fn current_key_id(&self) -> u32;
    /// The key id in the envelope at `address`, from its header alone.
    async fn key_id_at(&self, address: &str) -> Result<Option<u32>>;
    /// Re-envelope the blob at `address` under the current key, in place.
    async fn reencrypt(&self, address: &str) -> Result<Option<u64>>;
}
```

**Design notes:**
- `read_bytes_hint` enables optimizations like returning pre-encoded flakes for leaf nodes
- `read_byte_range` allows partial reads against backends with native HTTP/S3 range support;
  the default impl is correct but does N full-object fetches for N range reads
- `list_prefix` is essential for garbage collection and administrative operations
- `list_prefix_with_metadata` is used by the bulk-import remote-source path so the
  importer can size each chunk before fetching. Backends without cheap size metadata
  return an error; callers can fall back to caller-supplied object lists
- `get_local` lets sync readers use bytes already on the machine — a mapping of a
  `FileStorage` file, `MemoryStorage`'s own allocation, or `EncryptedStorage`'s
  decryption of its inner storage's local copy — without a fetch or a copy
- All methods return `fluree_db_core::Result<T>` (alias for `std::result::Result<T, Error>`)

### StorageWrite

Mutating storage operations. Implement alongside `StorageRead` for read-write storage.

```rust
#[async_trait]
pub trait StorageWrite: Debug + Send + Sync {
    /// Write raw bytes to an address
    async fn write_bytes(&self, address: &str, bytes: &[u8]) -> Result<()>;

    /// Delete data at an address
    async fn delete(&self, address: &str) -> Result<()>;
}
```

**Design notes:**
- `delete` is part of the core write trait (not separate) because any writable storage should support deletion
- Implementations should be idempotent: deleting a non-existent address succeeds silently

**Write visibility and durability.** The trait does not say when a write becomes
visible or when it is safe against power loss; that is each backend's contract:

| Backend | Visibility | Durability |
|---|---|---|
| `FileStorage` | Atomic. Bytes are staged beside the destination and moved into place, so a reader at the address sees the previous contents or the complete new contents, never a partial file. | Per `Durability` on the instance — `Sync` (default) flushes the file and its parent directory before returning; `PageCache` returns once the bytes reach the OS page cache. |
| `MemoryStorage` | Atomic (map insert). | None — process lifetime only. |
| `S3Storage` | Atomic (object PUT). | Acknowledged after replication. |

`FileStorage` also narrows durability by `ContentKind`: kinds for which
`ContentKind::is_derived()` is true (index nodes, dictionaries, sketches) are
written `PageCache` in either mode, because they are
rebuildable from the commit chain and are written at much higher volume than
commits. Source-of-truth kinds — `Commit`, `Txn`, `LedgerConfig`,
`GraphSourceMapping` — follow the instance setting. The match is exhaustive, so
adding a `ContentKind` forces this decision at compile time.

`StorageWrite::sync` (and `ContentStore::sync`, which forwards to it) flushes
whatever the backend reported complete short of the device: for `FileStorage`,
the derived content written since the last call. Publishing a pointer to
derived content — an index head — calls it first, so the pointer never names
files that did not reach the device, and the flushes are paid once per build
rather than once per object. Backends whose writes are durable on return keep
the default no-op.

Callers that need a durability guarantee should get it from the backend rather
than adding flushes of their own; see
[Storage durability](../operations/storage.md#durability).

### ContentAddressedWrite

Extension trait for content-addressed (hash-based) writes. Extends `StorageWrite`.

```rust
#[async_trait]
pub trait ContentAddressedWrite: StorageWrite {
    /// Write bytes with a pre-computed content hash
    /// Returns the canonical address and metadata
    async fn content_write_bytes_with_hash(
        &self,
        kind: ContentKind,
        namespace: &StorageNamespace,
        content_hash_hex: &str,
        bytes: &[u8],
    ) -> Result<ContentWriteResult>;

    /// Write bytes, computing the hash internally
    /// Default implementation computes SHA-256 and delegates
    async fn content_write_bytes(
        &self,
        kind: ContentKind,
        namespace: &StorageNamespace,
        bytes: &[u8],
    ) -> Result<ContentWriteResult> {
        let hash = sha256_hex(bytes);
        self.content_write_bytes_with_hash(kind, namespace, &hash, bytes).await
    }
}
```

**Design notes:**
- `ContentKind` indicates whether data is a commit or index, enabling routing to different storage tiers
- `StorageNamespace` says where a branch's artifacts live: its ledger's storage root plus the branch (`{root}/{branch}/…`, and `{root}/@shared/…` for dictionaries). Take it from the branch's nameservice record (`NsRecord::storage_namespace`) or loaded state (`LedgerState::storage_namespace`), never from a ledger id
- The default `content_write_bytes` implementation handles hash computation, so most backends only need to implement `content_write_bytes_with_hash`
- Content-addressed storage enables deduplication and integrity verification

### Storage (Marker Trait)

A convenience marker trait indicating full storage capability.

```rust
/// Full storage capability: read + content-addressed write + method reporting.
/// Used for type erasure in `AnyStorage`.
pub trait Storage: StorageRead + ContentAddressedWrite + StorageMethod {}

/// Blanket implementation for any type implementing all three traits
impl<T: StorageRead + ContentAddressedWrite + StorageMethod> Storage for T {}
```

**Usage:**
```rust
// Instead of this verbose bound:
fn process<S: StorageRead + ContentAddressedWrite + StorageMethod>(storage: &S)

// Use this:
fn process<S: Storage>(storage: &S)
```

## Extension Traits

Additional traits using `StorageExtResult<T>` for richer error handling (e.g. `PreconditionFailed` for CAS operations). These live alongside the core traits in `crates/fluree-db-core/src/storage.rs`.

### StorageList

Paginated listing for large-scale storage backends.

```rust
#[async_trait]
pub trait StorageList {
    async fn list_prefix(&self, prefix: &str) -> StorageExtResult<Vec<String>>;

    async fn list_prefix_paginated(
        &self,
        prefix: &str,
        continuation_token: Option<String>,
        max_keys: usize,
    ) -> StorageExtResult<ListResult>;
}
```

### StorageCas

Compare-and-swap operations for consistent distributed updates.

```rust
#[async_trait]
pub trait StorageCas: Debug + Send + Sync {
    /// Write bytes only if the key does not already exist.
    /// Returns `true` if the key was created, `false` if it already existed.
    async fn insert(&self, address: &str, bytes: &[u8]) -> StorageExtResult<bool>;

    /// Atomic read-modify-write. The closure may be called more than once on
    /// retry, so it must be a pure function of its input.
    ///
    /// The closure is `'static` so an implementation can run it off the
    /// calling task, for example on a blocking thread.
    async fn compare_and_swap<T, F>(&self, address: &str, f: F) -> StorageExtResult<CasOutcome<T>>
    where
        F: Fn(Option<&[u8]>) -> std::result::Result<CasAction<T>, StorageExtError>
            + Send
            + Sync
            + 'static,
        T: Send + 'static;
}
```

This is the nameservice head path: `compare_and_swap` publishes a new head
against the exact head a commit was built on, and `insert`'s create-if-absent
answer is what detects a duplicate ledger.

Both follow the same visibility and durability rules as `StorageWrite` above. On
`FileStorage` they take the instance's `Durability` — nameservice records are
source-of-truth, never derived — so with the default an acknowledged head
publish has been flushed to the device.

`insert` stages its bytes and hard-links them into place, since a rename would
overwrite an existing file and destroy the create-if-absent answer. Filesystems
that refuse `link(2)` outright — exFAT, some FUSE and NFS mounts, which report
`EPERM` or `EOPNOTSUPP` — fall back to `O_CREAT|O_EXCL` and write in place. The
create-if-absent answer and the durability are unchanged there; only the staged
file's atomicity is lost, so on those mounts a reader can observe a partial file
at a *newly created* address. Overwrites and CAS write-backs are unaffected.

### StorageDelete (nameservice)

Delete with nameservice error semantics.

```rust
#[async_trait]
pub trait StorageDelete {
    async fn delete(&self, address: &str) -> StorageExtResult<()>;
}
```

**Why separate from core `StorageWrite::delete`?**
- Nameservice operations need `StorageExtResult` for errors like `PreconditionFailed`
- Core operations use standard `Result` for simplicity
- Storage backends typically implement both, with the nameservice version delegating to core

## Implementing a Storage Backend

### Minimal Read-Only Backend

For a read-only backend (e.g., `ProxyStorage` that fetches via HTTP):

```rust
#[async_trait]
impl StorageRead for MyReadOnlyStorage {
    async fn read_bytes(&self, address: &str) -> Result<Vec<u8>> {
        // Fetch from remote
    }

    async fn exists(&self, address: &str) -> Result<bool> {
        // Check existence (can implement as try-read)
        match self.read_bytes(address).await {
            Ok(_) => Ok(true),
            Err(Error::NotFound(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    async fn list_prefix(&self, _prefix: &str) -> Result<Vec<String>> {
        Err(Error::storage("list_prefix not supported"))
    }

    fn permits_plaintext_cache(&self) -> bool {
        true
    }

    fn is_remote(&self) -> bool {
        true
    }

    fn encryption_admin(&self) -> Option<Arc<dyn EncryptionAdmin>> {
        None
    }
}

// Must also implement StorageWrite (with error stubs) and ContentAddressedWrite
// if you want to satisfy the Storage marker trait
#[async_trait]
impl StorageWrite for MyReadOnlyStorage {
    async fn write_bytes(&self, _: &str, _: &[u8]) -> Result<()> {
        Err(Error::storage("read-only storage"))
    }
    async fn delete(&self, _: &str) -> Result<()> {
        Err(Error::storage("read-only storage"))
    }
}

#[async_trait]
impl ContentAddressedWrite for MyReadOnlyStorage {
    async fn content_write_bytes_with_hash(&self, ...) -> Result<ContentWriteResult> {
        Err(Error::storage("read-only storage"))
    }
}
```

### Full Read-Write Backend

For a complete backend (e.g., S3, filesystem):

```rust
// 1. Implement core traits
#[async_trait]
impl StorageRead for MyStorage {
    async fn read_bytes(&self, address: &str) -> Result<Vec<u8>> { ... }
    async fn exists(&self, address: &str) -> Result<bool> { ... }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> { ... }
    fn permits_plaintext_cache(&self) -> bool { true }
    fn is_remote(&self) -> bool { true }
    fn encryption_admin(&self) -> Option<Arc<dyn EncryptionAdmin>> { None }
}

#[async_trait]
impl StorageWrite for MyStorage {
    async fn write_bytes(&self, address: &str, bytes: &[u8]) -> Result<()> { ... }
    async fn delete(&self, address: &str) -> Result<()> { ... }
}

#[async_trait]
impl ContentAddressedWrite for MyStorage {
    async fn content_write_bytes_with_hash(
        &self,
        kind: ContentKind,
        namespace: &StorageNamespace,
        content_hash_hex: &str,
        bytes: &[u8],
    ) -> Result<ContentWriteResult> {
        // Build address from kind + namespace + hash
        let address = content_address("mystore", kind, namespace, content_hash_hex);
        self.write_bytes(&address, bytes).await?;
        Ok(ContentWriteResult {
            address,
            content_hash: content_hash_hex.to_string(),
            size_bytes: bytes.len(),
        })
    }
}

// Storage marker trait is automatically satisfied via blanket impl

// 2. Optionally implement nameservice traits for advanced features
#[async_trait]
impl StorageList for MyStorage {
    async fn list_prefix(&self, prefix: &str) -> StorageExtResult<Vec<String>> {
        // Delegate to core trait, convert error
        StorageRead::list_prefix(self, prefix)
            .await
            .map_err(|e| StorageExtError::Other(e.to_string()))
    }
    // ... paginated version
}
```

## BranchedContentStore (fluree-db-core)

`BranchedContentStore<S>` is a recursive `ContentStore` implementation that provides namespace-scoped fallback reads for branched ledgers. When a branch is created, it gets its own storage namespace for new writes, but needs to read pre-branch-point content (commits, dictionaries) from ancestor namespaces.

### Structure

```rust
pub struct BranchedContentStore<S: Storage> {
    branch_store: StorageContentStore<S>,
    parents: Vec<BranchedContentStore<S>>,
}
```

- **`branch_store`** — the branch's own namespace store; all writes go here
- **`parents`** — ancestor stores to fall back to for reads (recursive tree)

The recursive structure supports arbitrarily deep branch chains (main → dev → feature) and is designed to support future merge scenarios where a branch may have multiple parents (DAG ancestry).

### Constructors

```rust
// Root branch (e.g., main) — no parents
let store = BranchedContentStore::leaf(storage, "mydb:main");

// Branch with parent fallback
let parent = BranchedContentStore::leaf(storage, "mydb:main");
let store = BranchedContentStore::with_parents(storage, "mydb:dev", vec![parent]);
```

### Read Behavior

`get()` tries the branch's own namespace first, then recurses into parents:

1. Try `branch_store.get(id)` — if found, return immediately
2. If `NotFound` and parents exist, try each parent in order
3. If no parent finds it, return the last `NotFound` error
4. **Non-`NotFound` errors propagate immediately** — only `NotFound` triggers fallback

`has()` and `get_local()` follow the same fallback pattern.

### Write Behavior

`put()` and `put_with_id()` always write to `branch_store` — never to parents. This ensures branch isolation: new content is always scoped to the branch's own namespace.

### What Is and Isn't Copied at Branch Time

| Artifact | Copied? | Reason |
|----------|---------|--------|
| **Commits** | No | Immutable chain, never deleted; read via fallback |
| **Index structure files** (root, leaves, branches, arenas) | Yes | Source may GC old indexes after reindexing |
| **String dictionaries** | No | Stored globally in the `@shared` namespace; all branches read from the same location |

### Global Dictionary Storage (`@shared` Namespace)

String dictionaries (mappings between IRIs/strings and compact integer IDs) are the largest index artifact. Rather than copying them per-branch or relying on `BranchedContentStore` fallback reads, dictionaries are stored in a **global namespace** shared by all branches of a ledger.

The `content_path` function routes all `DictBlob` CIDs to a shared path:

```text
mydb/@shared/dicts/<sha256hex>.subject    # Subject dict
mydb/@shared/dicts/<sha256hex>.string     # String dict
mydb/@shared/dicts/<sha256hex>.predicate  # Predicate dict
...
```

The `@shared` prefix uses the `@` character, which is forbidden in branch names by `validate_branch_name`, so it cannot collide with any branch namespace. The constant is defined as `SHARED_NAMESPACE` in `fluree-db-core::address_path`.

**Legacy fallback:** Existing deployments may have dictionaries stored at the old per-branch path (e.g., `mydb/main/index/objects/dicts/<sha>.dict`). `StorageContentStore` automatically falls back to the legacy path when a dict CID is not found at the new `@shared` location. After the next index build, new writes go to the `@shared` path — no manual migration is needed.

### Building the Store Tree

`LedgerState::build_branched_store()` recursively walks the branch ancestry via nameservice `source_branch` metadata, constructing the `BranchedContentStore` tree. This uses `Box::pin` for the recursive async calls.

The actual ancestry walk lives in **`fluree-db-nameservice`** (`branched_store::build_branched_store`), and `LedgerState::build_branched_store` is a thin wrapper that delegates there. This keeps the helper available to crates that don't depend on `fluree-db-ledger` (notably `fluree-db-indexer`'s background worker).

### When to Use BranchedContentStore

Any code path that walks the commit chain or loads index blobs for a branched ledger MUST use a branch-aware content store. Per-query reads against an already-loaded `LedgerState` are fine — `LedgerState::load` already wires the branched store up.

Use the nameservice helpers, not the flat `StorageBackend::content_store(...)`:

| Helper | When to use |
|---|---|
| `fluree_db_nameservice::branched_content_store_for_record(backend, ns, &record)` | An `NsRecord` is in scope (no extra lookup) |
| `fluree_db_nameservice::branched_content_store_for_id(backend, ns, ledger_id)` | No `NsRecord` available — does one nameservice lookup |
| `Fluree::branched_content_store(&self, ledger_id)` | API / CLI callers — wraps `_for_id` |

Both helpers return the flat namespace store unchanged for non-branched ledgers, so adding them to non-branch code paths costs at most a single nameservice lookup.

A flat `backend.content_store(&record.storage_namespace())` on the commit-chain walk path will 404 the moment the walker steps past the fork point and tries to read an ancestor commit from the wrong namespace.

## Type Erasure with AnyStorage

For dynamic dispatch (e.g., runtime-selected storage backends), use `AnyStorage`:

```rust
/// Type-erased storage wrapper
pub struct AnyStorage {
    inner: Arc<dyn Storage>,
}

impl AnyStorage {
    pub fn new<S: Storage + 'static>(storage: S) -> Self {
        Self { inner: Arc::new(storage) }
    }
}
```

**When to use:**
- `FlureeClient` uses `AnyStorage` to support any backend at runtime
- Generic code should prefer concrete types (`S: Storage`) for better optimization
- Use `AnyStorage` when storage type is determined at runtime (e.g., from config)

## Wrapper Storages

Several wrapper types add functionality to underlying storage:

### TieredStorage

Routes commits and indexes to different backends:

```rust
pub struct TieredStorage<S> {
    commit_storage: S,
    index_storage: S,
}
```

### EncryptedStorage

Adds transparent encryption:

```rust
pub struct EncryptedStorage<S, K> {
    inner: S,
    keys: Arc<K>,
}
```

Built with `EncryptedStorage::new(inner, keys)` or `with_arc_keys`. It answers
`permits_plaintext_cache() == false`, serves `get_local` by decrypting the
inner storage's local copy, and implements `EncryptionAdmin` for key rotation.
Its range reads decrypt the whole object, so it reports no ranged reads.

### AddressIdentifierResolverStorage

Routes reads based on address format (e.g., different storage backends by identifier segment):

```rust
pub struct AddressIdentifierResolverStorage {
    default_storage: Arc<dyn Storage>,
    identifier_storages: HashMap<String, Arc<dyn Storage>>,
}
```

## Error Handling

### Core Errors (`fluree_db_core::Error`)

Standard errors for storage operations:
- `NotFound` - Address doesn't exist
- `Storage` - Generic storage failure
- `Io` - Underlying I/O error

### Nameservice Errors (`StorageExtError`)

Extended errors for nameservice operations:
- `NotFound` - Address doesn't exist
- `PreconditionFailed` - CAS condition not met
- `Other` - Generic error with message

## Summary

| Type | Crate | Purpose | Error Type |
|------|-------|---------|------------|
| `ContentStore` (trait) | core | Content-addressed get/put/has by `ContentId` | `Result<T>` |
| `BranchedContentStore` (struct) | core | Recursive `ContentStore` with namespace fallback for branches | `Result<T>` |
| `StorageRead` (trait) | core | Physical read operations | `Result<T>` |
| `StorageWrite` (trait) | core | Physical write + delete | `Result<T>` |
| `ContentAddressedWrite` (trait) | core | Hash-based physical writes | `Result<T>` |
| `Storage` (trait) | core | Marker (full physical capability) | - |
| `StorageList` (trait) | nameservice | Paginated listing | `StorageExtResult<T>` |
| `StorageCas` (trait) | nameservice | Compare-and-swap | `StorageExtResult<T>` |
| `StorageDelete` (trait) | nameservice | Delete with ext errors | `StorageExtResult<T>` |

Application code typically interacts with `ContentStore` for immutable artifact access. Storage backend implementors implement the physical traits (`StorageRead`, `StorageWrite`, `ContentAddressedWrite`) and the `Storage` marker trait is automatically satisfied. For branched ledgers, `BranchedContentStore` wraps the physical storage with recursive namespace fallback — see [BranchedContentStore](#branchedcontentstore-fluree-db-core) above.
