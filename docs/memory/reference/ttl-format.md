# TTL file format

The `.fluree-memory/repo.ttl` and `.fluree-memory/.local/user.ttl` files hold the serialized form of every memory in their respective scope. Each memory is a block of [Turtle](https://www.w3.org/TR/turtle/) triples.

## Structure

Each memory is a Turtle subject block: the IRI, followed by `a mem:<Kind>` (RDF type), then a predicate list in a canonical order. Multi-valued predicates (`mem:tag`, `mem:artifactRef`) repeat once per value.

```ttl
# Fluree Memory — repo-scoped
# Auto-managed by `fluree memory`. Manual edits are supported.
@prefix mem: <https://ns.flur.ee/memory#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

mem:fact-01JDXYZ a mem:Fact ;
    mem:content "Tests use cargo nextest" ;
    mem:tag "cargo" ;
    mem:tag "testing" ;
    mem:scope mem:repo ;
    mem:createdAt "2026-02-22T14:00:00Z"^^xsd:dateTime .

mem:decision-01JDABC a mem:Decision ;
    mem:content "Use postcard for compact index encoding" ;
    mem:tag "encoding" ;
    mem:tag "indexer" ;
    mem:scope mem:repo ;
    mem:artifactRef "crates/fluree-db-indexer/" ;
    mem:createdAt "2026-02-22T14:05:00Z"^^xsd:dateTime ;
    mem:updatedAt "2026-07-30T09:12:00Z"^^xsd:dateTime ;
    mem:rationale "no_std compatible, smaller output than bincode" ;
    mem:alternatives "bincode, CBOR, MessagePack" .
```

Tags and artifact refs are sorted alphabetically within a memory for deterministic diffs. When a memory is updated, the TTL file is rewritten with the changes in place and git tracks the history.

`mem:updatedAt` appears only once a memory has been updated, and every update stamps it — including one that changes no other field, which is how a re-verification against HEAD is recorded. [`fluree memory audit`](../cli/audit.md) reads it to decide whether a ref's file has moved on since the memory was last confirmed.

## Why TTL and not JSON

Three reasons:

- **Diff-friendly** — predicates are one per line within a subject block, so git diffs are readable. Memories are sorted by `(branch, id)`, which groups memories from the same branch together and reduces merge conflicts across feature branches.
- **Merge-friendly** — because the sort distributes memories by originating branch, two feature branches adding memories will insert into different regions of the file and won't conflict on merge.
- **Semantically exact** — Turtle is RDF, so there's no impedance mismatch between what's in the file and what's in the `__memory` ledger.

## Sync direction

The TTL file is the **canonical** store for a given scope. The `__memory` ledger is a derived cache rebuilt from the TTL files when they change.

When you `memory add`, the CLI / MCP server:

1. Splices the new memory's block into its sorted `(branch, id)` position in the TTL file (authoritative). It reads and rewrites the file text directly — it does **not** re-derive the file from the ledger — so an add stays fast as the store grows. (`update` and `forget` rewrite the whole file, since they change or remove an existing block.)
2. Transacts the new triples into the `__memory` ledger (so recall is fast).
3. Writes a content-hash watermark to `.fluree-memory/.local/build-hash`.

If the ledger write fails, the hash is left stale and the next `ensure_synced` call rebuilds the ledger from the files. When git pulls in a new version of `repo.ttl`, the hash mismatch triggers the same rebuild. In practice this is invisible.

## Concurrent access

It's normal for several processes to touch one project's memory at once — Cursor and Claude Code together, or several Claude sessions, each running its own `fluree mcp serve`. Two guarantees keep that safe:

- **The TTL file is the only shared mutable state, and writes are serialized.** Every mutation takes a cross-process file lock (`.fluree-memory/.local/rebuild.lock`) before touching the file, and re-reads the file under that lock, so two writers can't lose each other's memories. The lock wait is bounded (30s default, override with `FLUREE_MEMORY_LOCK_TIMEOUT_SECS`): if another process is wedged holding it, the operation fails with a clear error instead of hanging.
- **Each process keeps its ledger cache private.** The `mcp serve` ledger is held **in-memory** and rebuilt from the TTL files on startup, so one process refreshing its cache can never disturb another's. Each process also tracks, in memory, the file content its own ledger reflects — the shared on-disk `build-hash` alone can't tell a long-running process that *another* process changed the files, so the per-process watermark is what triggers its rebuild. `fluree memory` CLI commands keep theirs in memory too, so a memory command never opens the project's `.fluree/storage`: it runs while a server or another program holds that storage, and any number run at once. (Outside a project, in global mode, there are no TTL files and the ledger is the store, so it stays on disk.)

## Editing by hand

You *can* edit `repo.ttl` or `user.ttl` directly if you need to — fix a typo, reorder, batch-retag. After editing:

```bash
fluree memory status
```

…to verify the store parses cleanly. If there's a syntax error, `status` will point at it.

For most fixes, though, prefer `update` / `forget` — they'll produce cleaner git history than hand-edits.

## File size

TTL is compact. A project with ~200 memories typically lands under 50 KB. At that size, `repo.ttl` stays pleasant to review in a PR.

If a file grows past that, consider whether you're memorizing task state instead of durable knowledge — a `fluree memory status` + skim + cleanup pass is usually all it takes.
