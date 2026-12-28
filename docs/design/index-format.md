# Binary index format (leaf / leaflet / dictionaries)

This document describes the on-disk / blob-store formats used by Fluree’s binary indexes:
the **branch → leaf → leaflet** hierarchy for fact indexes, and the **dictionary artifacts**
used to translate between IRIs/strings and compact numeric IDs.

The intent is to make the formats easy to reason about (for debugging and tooling) and to
highlight why **leaf files contain multiple leaflets**: it materially improves performance and
cost characteristics on blob/object storage by reducing object counts and request rates while
preserving fine-grained decompression and caching at the leaflet level.

## Overview

A binary index build produces:

- **Per-graph, per-sort-order fact indexes**:
  - a content-addressed **branch manifest** (`FBR3`, file extension `.fbr`)
  - a set of content-addressed **leaf files** (`FLI3`, file extension `.fli`)
  - each leaf contains multiple **leaflets** (groups of independently compressed per-column blocks)
- **Shared dictionary artifacts**:
  - small dictionaries (predicates, graphs, datatypes, languages) embedded in the **index root** (CAS) and/or persisted as flat files in local builds
  - large dictionaries (subjects, strings): reverse as **CoW single-level B-tree-like trees**
    (a branch manifest, `DTB1` or for strings `DTB2`, + leaf blobs, front-coded `DLR2` for
    subjects and strings), forward as ID-range-routed **`FPK1` packs**
- **Manifests / roots** that describe how to load the above either from a local directory layout
  or from the content store via `IndexRoot` (FIR6 binary format, CID-based).

Fact indexes exist in up to four sort orders (see `RunSortOrder`):

- **SPOT**: \((g, s, p, o, dt, t, op)\)
- **PSOT**: \((g, p, s, o, dt, t, op)\)
- **POST**: \((g, p, o, dt, s, t, op)\)
- **OPST**: \((g, o, dt, p, s, t, op)\)

## Design goals

- **Blob-store efficiency**: keep object counts low and object sizes in a “healthy” range for
  S3/GCS/Azure-like stores, avoiding “many tiny objects” request overhead.
- **Fast routing**: branch manifest enables binary search routing to the relevant leaf range(s).
- **Cheap decompression**: leaflets are internally structured so query paths can decompress
  *only what they need* (e.g. the key columns to filter, before paying to decode `T` or `OI`).
- **Content-addressed immutability**: leaves/branches/dict leaves can be cached aggressively
  and safely, because their CAS address (or content hash filename) uniquely identifies content.
- **Simple versioning**: each binary artifact begins with a magic + version and can be rejected
  early if incompatible.

## Terminology

- **Leaflet**: a compressed block of rows (default build target: `leaflet_rows = 25_000`).
- **Leaf**: a container of multiple leaflets (default build target: `leaf_rows = 250_000`) plus a
  directory for random access to its leaflets.
- **Branch manifest**: maps key ranges to leaf files; used for routing.
- **Column block**: a separately compressed single-column section inside a leaflet.
- **History sidecar**: a separate CAS object holding a leaf's time-travel transition log.
- **Dictionary tree**: a branch + leaves holding the reverse (value → ID) direction for large keyspaces (subjects, strings, triple terms). Subject trees have a `DTB1` branch and front-coded `DLR2` leaves: each key stores only what it does not share with the one before, restarting every 16 entries, and ids are varints of the local id. A new string tree keys a string longer than 81 bytes by its first 48 bytes, a `0xFF` marker and its SHA-256, and has a `DTB2` branch, which records that scheme and the groups it keys by value instead, and `DLR2` leaves. Triple-term trees are `DTB1` + `DLR1`. Readers take either leaf layout, so a tree may mix them. See "Large dictionaries" below.
- **Forward pack**: an `FPK1` blob holding a contiguous ID range of a forward (ID → value) dictionary, routed from the index root.
- **ContentId**: a CIDv1 value that uniquely identifies a content-addressed artifact by its hash and type. See [ContentId and ContentStore](content-id-and-contentstore.md).

## Physical layout (local build output)

When built to a filesystem directory (see `IndexBuildConfig`), the output layout is:

```text
index/
  index_manifest_spot.json
  index_manifest_psot.json
  index_manifest_post.json
  index_manifest_opst.json
  graph_<g_id>/
    spot/
      <branch_hash>.fbr
      <leaf_hash_0>.fli
      <leaf_hash_1>.fli
      ...
    psot/
      ...
    post/
      ...
    opst/
      ...
```

The `.fbr` and `.fli` files are content-addressed by **SHA-256 hex** of their bytes (the filename is the hash).
`index_manifest_<order>.json` is a small routing manifest that points to the per-graph directory and branch hash.

### Per-order index manifest (`index_manifest_<order>.json`)

The per-order manifest is JSON and summarizes all graphs for a sort order:

- `total_rows`: total indexed asserted facts for that order
- `max_t`: max transaction `t` in the indexed snapshot
- `graphs[]`: `g_id`, `leaf_count`, `total_rows`, `branch_hash`, and `directory` (relative path)

## Root descriptor (CAS): `IndexRoot` (FIR6)

When publishing an index to nameservice / CAS, the canonical entrypoint is the **FIR6 root**
(`IndexRoot`, binary wire format, magic bytes `FIR6`).

Key properties:

- **CID references** for all artifacts (dicts, branches, leaves).
- Deterministic binary encoding so the root itself is suitable for content hashing to derive its own ContentId.
- Tracks `index_t` (max transaction covered) and `base_t` (earliest time for which history-sidecar replay is valid).
- Embeds **predicate ID mapping** and **namespace prefix table** inline, so query-time predicate IRI → `p_id` translation does not require fetching a redundant predicate dictionary blob.
- Embeds small dictionaries (**graphs**, **datatypes**, **languages**) inline, so query-time graph/dt/lang resolution does not require fetching tiny dict blobs (important for S3 cold starts).
- **Default graph routing is inline**: leaf entries (first/last key, row count, leaf CID) are embedded directly, avoiding an extra branch fetch for the common single-graph case.
- **Named graph routing uses branch CID pointers**: larger multi-graph setups reference branch manifests by CID.
- Optional binary sections for **stats**, **schema**, **prev_index** (GC chain), **garbage** manifest, and **sketch** (HLL).
- Import-only performance hint: `IndexRoot.lex_sorted_string_ids` indicates whether `StringId` assignment preserves
  lexicographic UTF-8 byte order of strings (true for bulk imports). Every id up to `string_watermark` is then in
  that order, and `ORDER BY` compares such plain strings by id without reading them. A string written since has
  a higher id and is ordered by its text.
  The first write that adds strings to the dictionary out of order (an incremental build, or an import into a
  named graph) clears the flag and records how many ids the import ordered (`import_ordered_string_ids`, an
  optional last section of the root), so the ids below that count keep comparing by id. A root with neither orders every string by its text.
- **Header flag bytes.** Byte 5 carries section/feature flags (`HAS_STATS`, `HAS_ANNOTATIONS`, …).
  Bit 7 is reserved: roots from earlier releases set it for an annotation-arena section (`u32` length +
  CBOR, before the term dictionary) that readers skip, keeping only its two branch CIDs so the next
  build releases the arena's blobs. Byte 6 is the *extended-flags* byte (low byte of the
  historically-zero `pad(2)` field; legacy roots wrote `0`):
  - bit 0 — reserved (a retired annotation-arena bit; ignored).
  - bit 1 `LIST_META_TRACKED` + bit 2 `HAS_LIST_META` — three-state `IndexRoot.has_list_meta:
    Option<bool>`. `Some(false)` (tracked, clear) means the indexer observed every row and none carries
    an RDF-list position (`o_i == LIST_INDEX_NONE`); filtered-DELETE staging then skips its
    per-retraction list-meta hydration when novelty agrees. `Some(true)` is sticky. A zero byte decodes
    to `None` (untracked — legacy roots, bulk import) and consumers must assume lists may exist; a full
    rebuild, or any incremental pass that sees a list row, moves the root out of that state.
  - bit 3 `GRAPH_DROPS` — as in `main`'s roots, a `graph_drops` section follows the last optional
    section (16-bit graph ids in a v2 root, 32-bit in v5): per dropped graph,
    `g_id`, the `t` of its latest drop (its *floor*) and, when written again since, the `t` of that
    write. A dropped graph keeps its `graph_iris` entry; the index holds none of its facts from before
    the floor, and readers refuse a query naming it as of a `t` before the floor. A drop the root does
    not cover yet (floor above `index_t`) is known from the commits after it; until a build covers it,
    readers serve the graph from novelty alone (`BinaryIndexStore::without_graphs`). The commit side
    is the envelope's `graph_drops` field, by IRI (see `Commit::graph_drops`).
  - bit 7 `HAS_TERM_DICT` — the triple-term dictionary section follows the optional sections above,
    before `graph_drops`.

  Byte 7 is the second extended-flags byte (v5 only; zero in every earlier root):
  - bit 0 `HAS_STATS_STORE` — the statistics store's references (hot object, base segments) end the root.
    The store's objects are FSS2, whose entries can carry an exact integer summary (live integer count,
    other-value count, sum) and a value-frequency state: unknown, an exact table of each distinct live
    value's row count (at most a configured number of values), or declined until a full rebuild. The
    stats section can carry the summaries and exact tables of its inline per-graph stats in tagged
    tails (4 and 5).
  - bit 1 `GRAPH_STATS_IN_STORE` — the per-graph property stats live in the store, not the stats section.
  - bit 2 `CLASS_DETAIL_IN_STORE` — the per-graph class tables live in the store's class objects, whose
    references follow the store's (a hot object and base segments, each segment bounded by a first and
    last `(g_id, class Sid)` key). Class objects are FSC1: a 20-byte header (magic, kind, flags,
    reserved, record count, body length, frame length; flag bit 0 marks an object holding union
    records, the only class objects an install reads) and one zstd frame holding the records as the stats
    section's class tail encodes per-graph tables. A record is one (graph, class); one with a zero count
    and no properties is a tombstone, which compaction drops with what it shadows, so the class family
    has no drop markers. The stats section's class tail then holds only the ledger-wide union, under
    graph id `u32::MAX`. The tables move once their inline encoding outgrows a byte budget, at any
    build, and stay until a full rebuild decides again. An incremental build reads only the tables of
    the graphs its window touches or purges, writes each changed record and a tombstone for each class
    a graph lost into a new hot object, and moves the union by difference; past the hot threshold it
    folds the hot object into the segments its keys fall in, leaving the others as they were. A window
    that changes no class record keeps every class object.
  - bit 3 `CLASS_UNION_IN_STORE` (with bit 2) — the union is in the class objects too, under graph id
    `u32::MAX`, and the stats section carries none; it is read from the store when the index is
    attached.

At a high level the root contains:

- **Inline small dictionaries** (embedded in the binary root):
  - `graph_iris[]` (dict_index → graph IRI; `g_id = dict_index + 1`)
  - `datatype_iris[]` (dt_id → datatype IRI). Positions 0–14 hold the reserved datatypes
    (`DatatypeDictId::RESERVED_IRIS`). A custom datatype's `o_type` carries its `dt_id` as a
    14-bit payload, so `dt_id` is at most 16,383. Writes that would need a larger one are refused.
  - `language_tags[]` (lang_id-1 → tag string; `lang_id = index + 1`, 0 = "no tag")
- **Dictionary ContentIds** (CAS artifacts):
  - tree blobs: subject reverse (`DTB1` branch + `DLR2` leaves) and string reverse (`DTB2`
    branch + `DLR2` leaves, keyed by prefix and hash; `DTB1` + `DLR1` where an earlier build
    wrote it)
  - forward packs: subject (per namespace) & string (`FPK1`), routed by ID range
  - optional per-predicate numbig arenas: each a list of chunks (see below)
  - optional per-predicate vector arenas (manifest + shards)
- **Default graph routing** (inline leaf entries per sort order)
- **Named graph routing** (branch CIDs per sort order per graph)

## Branch manifest (`FBR3`, `.fbr`)

A branch manifest is a single-level index mapping key ranges to leaf files. It is written per graph
per order and read via binary search to route a lookup/range scan.

### File format

```text
[BranchHeader: 16 bytes]
  magic: "FBR3" (4B)
  version: u8
  _pad: [u8; 3]
  leaf_count: u32
  _reserved: u32
[LeafEntries: leaf_count × 104 bytes]
  first_key: key bytes (44B, little-endian)  [1]
  last_key:  key bytes (44B, little-endian)  [1]
  row_count: u64
  path_offset: u32
  path_len: u16
  _pad: u16
[PathTable]
  Concatenated UTF-8 relative paths (typically "<leaf_hash>.fli")
```

Notes:

- `first_key` and `last_key` use the same 44-byte key wire encoding produced by the index builder (see footnote [1]).
- The path table stores **relative filenames**; on read, paths are resolved against the `.fbr`’s directory.
- In local builds, paths are `<leaf_hash>.fli` to match the content-addressed leaf filenames.

**[1] Key encoding note (internal)**: the 44-byte key is the `RunRecord` wire layout used by the import/index-build
pipeline and stored here only for routing. It is an internal build artifact detail (not a core runtime fact type).

## Leaf file (`FLI3`, `.fli`)

A leaf file groups multiple leaflets into a single blob, and includes a small directory so leaflets can
be accessed without scanning the entire file.

### File format

```text
[LeafHeaderV3: fixed 72 bytes]
  magic: "FLI3" (4B)
  version: u8
  order: u8              (RunSortOrder wire id)
  _pad: [u8; 2]
  leaflet_count: u32
  total_rows: u64
  first_key: [u8; 30]    (ORDERED_KEY_V2; 34 for a pooled order)
  last_key:  [u8; 30]
[LeafletDirectory: leaflet_count × variable]
  row_count: u32
  lead_group_count: u32
  first_key: [u8; 30]    routing keys: bound the rows AND the history
  last_key:  [u8; 30]
  p_const: u32           (u32::MAX = not present)
  o_type_const: u16      (u16::MAX = not present)
  flags: u32             (HAS_O_I | HAS_O_TYPE_COL)
  payload_offset: u32    (relative to payload section start)
  payload_len: u32
  column_count: u16
  [ColumnBlockRef × column_count]   (16 bytes each)
  history_offset: u64    ─┐ locator into the history SIDECAR blob,
  history_len: u32        │ not into this leaf
  history_min_t: u32      │
  history_max_t: u32     ─┘
  live_first: [u8; G]    group of the first row ─┐ zero when row_count = 0;
  live_last:  [u8; G]    group of the last row  ─┘ absent in a v4 leaf
[LeafletData: concatenated compressed column blocks]
```

Directory entries are variable-length because `column_count` varies with the sort
order and which values were hoisted to constants.

**Routing keys and live groups.** `first_key` / `last_key` are routing bounds. A
leaflet's history can sort past its rows (a subject's last fact retracted, a fully
retracted subject between two leaflets), and the writer widens the keys over it so
that a time-travel read still reaches that history. So the keys bound every row the
leaflet holds, but they need not be the keys of its first and last rows. They are
safe for pruning ("no row outside `[first_key, last_key]`") and never safe as a
value ("the leaflet's minimum is `first_key`") or as proof that a row exists.

`live_first` / `live_last` name the rows themselves: the group, in the sense
`lead_group_count` counts, of the leaflet's first and last row. `G` is the group's
length as a prefix of the order's key:

| Order | Group | `G` |
|---|---|---|
| SPOT, SPOT-g | subject | 8 |
| PSOT, PSOT-g | predicate, subject | 12 |
| POST, POST-g | predicate, object | 14 |
| OPST, OPST-g | object | 10 |
| GSPO | graph, subject | 12 |

Every writer derives them from the rows it encodes (`encode_leaflet`), and a leaflet
copied without re-encoding keeps its rows and so its groups. They make directory-only
aggregates exact: distinct groups over a run of leaflets are `Σ lead_group_count`,
less one wherever a leaflet's `live_first` equals the previous leaflet's
`live_last`; a predicate's numeric minimum in POST is its first leaflet's
`live_first`. This is what makes the directory-only aggregates in
[Performance architecture](performance.md) `O(leaflets)` rather than `O(rows)`.

A v4 leaf (version 1) stores no live groups. A reader serving a v4 index takes a
leaflet's routing keys as its rows' keys only where the leaflet has no history (v4
writers never drop history, so no history means no widening), and otherwise reads
the group from the leaflet's lead column.

**History locators.** The four `history_*` fields address a segment inside the
leaf's [history sidecar](#history-sidecar-fhs1) — the leaf itself never contains
history bytes. `history_min_t` / `history_max_t` let a time-travel query skip a
leaflet's history segment without reading it, and a HEAD-only query ignores these
fields entirely.

### Why “leaf contains leaflets” (blob-store optimization)

If every leaflet were its own object:

- range scans and joins would issue **many more GETs** (request overhead dominates)
- caches would be pressured by **object metadata overhead** and higher churn

By grouping N leaflets into one leaf object:

- we reduce object count and request rate roughly by a factor of N
- we still keep leaflet-sized “micro-partitions” internally for:
  - selective decompression (column-by-column)
  - caching hot leaflets (decoded) independent of unrelated ones
  - future optimizations like ranged reads (leaflet offsets are explicit)

The default build targets (`leaflet_rows = 25_000`, `leaf_rows = 250_000`) yield a leaf that is
large enough to amortize object-store overhead but still small enough to cache and move efficiently.
Rebuild and incremental builds share both. A bulk import writes leaflets of 20,000 rows, four
fifths of the target, so later writes have room before an incremental build splits a leaflet.
Neither target is user-configurable: readers take any geometry, so the defaults can change without
a reindex.

An incremental build that takes a leaflet past the target cuts it into equal pieces, so each has
room for the writes that follow. Rows that all sort after the leaflet's own are an append: the
leaflet is left full and the rest start a new one, which later appends extend. When a build
rewrites a leaf it also folds a leaflet under a quarter of the target into its neighbour, if the
two hold one predicate (one object type in OPST) and together stay within four fifths of the
target.

## Leaflet format (compressed block inside a leaf)

A V3 leaflet is a set of **independently zstd-compressed per-column blocks**. There is no
fixed multi-region header: the leaflet's directory entry carries a `ColumnBlockRef` per
column present, and the payload is the concatenation of those compressed blocks. Which
columns are present depends on the sort order and on which values can be hoisted to
constants.

> **History is not stored in the leaflet.** It lives in a separate CAS object — the
> per-leaf **history sidecar** (`FHS1`). See
> [History sidecar](#history-sidecar-fhs1) below.

### Leaflet directory entry

Per leaflet (see `EncodedLeaflet` in `crates/fluree-db-binary-index/src/format/leaflet.rs`):

```text
row_count: u32
lead_group_count: u32          // distinct values of the leading sort key
first_key: [u8; 30]            // order-specific routing key (see above)
last_key:  [u8; 30]
live_edges: Option<(LiveGroup, LiveGroup)>  // groups of the first and last row
p_const:      Option<u32>      // POST/PSOT: the leaflet's constant predicate
o_type_const: Option<u16>      // OPST always; POST/PSOT when single-typed
flags: u32                     // HAS_O_I | HAS_O_TYPE_COL
column_refs: [ColumnBlockRef]  // one per column actually stored
```

`ColumnBlockRef`:

```text
col_id: u16          // SId=0, PId=1, OType=2, OKey=3, OI=4, T=5, GId=6
codec: u8            // currently always Zstd
elem_width: u8       // 2, 4, or 8 bytes
offset: u32          // relative to leaflet payload start
compressed_len: u32
uncompressed_len: u32
```

### Columns

The full column set is `SId`, `PId`, `OType`, `OKey`, `OI`, `T`. A column is omitted
entirely when its value is constant for the leaflet or absent for every row:

- **POST / PSOT** leaflets are predicate-homogeneous, so `p_id` is hoisted to `p_const`.
- **OPST** leaflets are type-homogeneous by segmentation design, so `o_type` is always
  hoisted to `o_type_const`. POST and PSOT hoist it too when the leaflet is single-typed
  (common for a single-datatype predicate); `HAS_O_TYPE_COL` marks the mixed case.
  SPOT always stores the `o_type` column.
- **`o_i`** (list place) is only materialized when at least one row is a list member —
  `HAS_O_I`. It packs which of its subject and predicate's lists the row is in (high 32
  bits) and its position there (low 32), `LIST_INDEX_NONE` (`u64::MAX`) for a value that is
  no list member; a leaf from a v4 index stores it in 32 bits, its position alone, read as
  list 0.

Readers use the constants instead of decoding a block, and decode only the columns a
given query actually projects or filters on.

> **Note:** V3 uses a **unified `o_type` tag** (`RunRecordV2.o_type: u16`) that carries
> datatype identity. There are no separate `dt` / `lang_id` columns — earlier revisions of
> this document described a V2 layout that had them, along with `o_kind`.

#### Column presence by sort order

The leading sort key compresses best and is the natural RLE candidate; the remaining
columns are stored densely. Constants are hoisted out of the block set entirely:

| Order | Hoisted constant | Columns stored |
|-------|------------------|----------------|
| SPOT  | (none)           | `SId`, `PId`, `OType`, `OKey`, `T` (+ `OI` when present) |
| PSOT  | `p_const`        | `SId`, `OKey`, `T` (+ `OType` when mixed, `OI` when present) |
| POST  | `p_const`        | `OKey`, `SId`, `T` (+ `OType` when mixed, `OI` when present) |
| OPST  | `o_type_const`   | `OKey`, `PId`, `SId`, `T` (+ `OI` when present) |

Each column has a fixed element width, recorded in `ColumnBlockRef.elem_width`: 8 bytes
for `SId`, `OKey` and `OI`, 4 for `PId` and `T`, and 2 for `OType`. A leaf from a v4
index stores `OI` in 4 bytes. Pooled-tree leaflets also carry a `GId` column, each row's
graph, 2 bytes wide unless the leaflet holds a graph id past `u16`, then 4. Each block is
then zstd-compressed.

## History sidecar (FHS1)

Time-travel history is **not** stored inside the leaflet. Each leaf may have a companion
**history sidecar**: a separate content-addressed object whose CID is carried on the
branch manifest's leaf entry (`LeafEntry.sidecar_cid`, `Option<ContentId>` — the single
source of truth for locating it). Leaves with no history have no sidecar.

Keeping history out of the leaflet means a HEAD-only query never fetches, decompresses, or
caches history bytes at all — the leaflet cache deliberately does not hold sidecar data,
since it is cold-path.

### Sidecar blob layout

```text
magic:   [u8; 4]   "FHS1"
version: u8        3 (4 when entries carry their graph)
padding: [u8; 3]   reserved
[HistorySegment for leaflet 0]
[HistorySegment for leaflet 1]
...
[HistorySegment for leaflet N]
```

Each segment corresponds positionally to one leaflet of the leaf:

```text
entry_count: u32
[HistEntryV2 × entry_count]     // sorted by t DESCENDING (newest first)
```

`HistEntryV2` wire layout (36 bytes, little-endian; 40 with a trailing `g_id: u32`):

```text
s_id:     u64
p_id:     u32
o_type:   u16
o_key:    u64
o_i:      u64
t:        u32
op:       u8      // 0 = retract, 1 = assert
reserved: u8      // zero
```

A v4 index's sidecar (version 1, or 2 with the graph) stores a 32-bit `o_i` (31 and 35
bytes). The reserved byte keeps every width distinct, so a segment's width follows from its
length and entry count.

### Semantics

Valid from `base_t` onward (see the index root). The sidecar is a **transition log**, not a
commit log:

- Entries record only presence *changes*. An assert entry means the fact was absent
  immediately before its `t`; a retract entry means it was present immediately before.
  No-op events (re-asserting a present fact, retracting an absent one) are never recorded.
- **Row-assert conservation**: a fact's materialized assert lives either as its base row or
  as a sidecar entry — never both, never neither. Replay synthesizes the assert event from
  the base row.
- **Segment co-location**: a fact's transition entries must land in the segment matching the
  leaflet holding its materialized row. Replay is per-leaflet, so entries stranded in a
  neighbouring segment would silently drop the fact from time-travel results. The writer
  buffers pushed history until the row's leaflet is known, so entries follow their row
  across a predicate/`o_type` segment boundary — see `LeafWriter::commit_all_pending` in
  `crates/fluree-db-binary-index/src/format/leaf.rs`.
- Index-served history is **transition-grade**: it reports state changes, not every commit
  event.

Authoritative semantics: the module docs of
`crates/fluree-db-binary-index/src/format/transitions.rs` and
`crates/fluree-db-binary-index/src/format/history_sidecar.rs`.

## Dictionary artifacts

Binary indexes store facts in numeric-ID form. Dictionaries are required to:

- translate query inputs (IRIs, strings) to numeric IDs for scans
- decode numeric IDs back to user-visible values when returning flakes

### Small flat dictionaries (`FRD1`)

Several dictionaries use a simple “count + length-prefixed UTF-8” format:

```text
magic: "FRD1" (4B)
count: u32
for each entry:
  len: u32
  utf8_bytes: [u8; len]
```

This format is used for predicate-like dictionaries. In local builds these are written
as flat files (e.g., `graphs.dict`, `datatypes.dict`, `languages.dict`), but in CAS
publishes (FIR6 root) these small dictionaries are embedded inline in the binary root.

### Legacy forward files + index (`FSI1`) (primarily build-time)

Some build paths still write a forward file (`*.fwd`) plus a separate index (`*.idx`):

`FSI1` index format:

```text
magic: "FSI1" (4B)
count: u32
offsets: [u64] × count
lens:    [u32] × count
```

The forward file itself is a raw concatenation of bytes; access is via `(offset,len)` from the index.

### Large dictionaries

Subjects and strings are large enough to need their own artifacts, and the two
directions use different structures:

- **Reverse** (value → ID) is a single-level **CoW tree**: a branch mapping
  key ranges to leaf ContentIds. Subject trees have a `DTB1` branch and
  front-coded `DLR2` leaves; string trees a `DTB2` branch, which records how
  they key long strings (below), and `DLR2` leaves; triple-term trees a `DTB1`
  branch and `DLR1` leaves. An incremental update rewrites only the leaves
  whose key range it touches; untouched leaves keep their CIDs, so a subject
  tree an earlier build wrote can hold `DLR1` leaves beside the `DLR2` leaves
  written since. A string tree an earlier build wrote keeps its raw keys,
  `DTB1` branch and `DLR1` leaves until a full rebuild.
- **Forward** (ID → value) is a set of **`FPK1` packs** routed by ID range
  directly from the index root — not a tree. See below.

#### Dictionary branch (`DTB1`)

```text
[magic: 4B "DTB1"]
[leaf_count: u32]
[offset_table: u32 × leaf_count]  // byte offset of each leaf entry
[leaf entries...]
  entry :=
    [first_key_len: u32] [first_key_bytes]
    [last_key_len: u32]  [last_key_bytes]
    [entry_count: u32]
    [content_id_len: u16]   [content_id_bytes]
```

Keys are treated as raw bytes and compared lexicographically. For forward trees keyed by numeric ID,
the branch uses **8-byte big-endian** keys (so lexical order matches numeric order).

#### Keyed dictionary branch (`DTB2`)

A string tree keys a string longer than 81 bytes by its first 48 bytes, a `0xFF` marker and
its 32-byte SHA-256. UTF-8 never holds `0xFF`, so a hashed key can't be taken for a string, and
every key keeps its string's first 48 bytes, so a prefix of up to 48 bytes still maps to one key
range. A string of at most 81 bytes, the hashed key's own length, is keyed by itself.

A longer prefix must check each hashed string sharing its first 48 bytes against its value, so the
strings sharing those bytes, a *group*, hash at most 32. Past that the branch lists the group, and
its new strings are keyed by value, where a prefix finds them exactly. A full build counts groups
first, so a group it lists holds no hashed string; an incremental build counts a group's hashed
keys before keying; an import into an existing tree may reach 64 before it notices. A group listed
after it began hashing keeps those keys and is flagged, so a lookup there tries the value key, then
the hashed one, and a prefix scan checks its hashed range. A removal stops listing a group it
leaves no key under, and clears the flag on one it leaves no hashed key in.

The branch records the scheme and the listed groups ahead of the `DTB1` layout:

```text
[magic: 4B "DTB2"] [leaf_count: u32]
[scheme: u8 = 2] [prefix_len: u8 = 48] [cap: u16 = 32]
[raw_group_count: u32]
[raw groups...]  // sorted by prefix
  group := [flags: u8 (bit 0: also holds hashed strings)] [prefix: prefix_len bytes]
[offset_table and leaf entries, as in DTB1]
```

Each listed group costs 49 bytes, and the branch is decoded on every open and rewritten on every
incremental pass. Text whose first 48 bytes repeat across many strings (templated per-entity text,
serialized records) lists a group per repeated prefix, so the branch grows with the number of such
prefixes, not with the strings in them.

#### Forward dict pack (`FPK1`)

Forward dictionaries are paged packs, each covering a contiguous ID range:

```text
Header (40 bytes):
  [magic: 4B "FPK1"] [version: u8=1] [kind: u8] [ns_code: u16 LE]
  [first_id: u64 LE] [last_id: u64 LE]
  [page_count: u32 LE] [page_dir_offset: u64 LE] [reserved: u32=0]

Pages (concatenated):
  page := [entry_count: u32 LE] [offsets: u32 LE × (entry_count+1)] [value bytes]

Page directory (at page_dir_offset, 20 bytes per entry):
  [page_first_id: u64 LE] [entry_count: u32 LE]
  [page_offset: u32 LE] [page_len: u32 LE]
```

IDs within a page are contiguous, so a lookup binary-searches the page
directory and then indexes directly: `value = data[offsets[local]..offsets[local+1]]`.
`kind` is `0` for the single global string stream and `1` for subject packs,
which are per-namespace (`ns_code`). Targets are **512 KiB** per page and
**16 MiB** per pack.

Because the encoded length is `page_dir_offset + page_count * 20`, a pack can
be sized from its 40-byte header alone — a range read, not a full fetch.

**Routing** lives inline in the index root (`DictPackRefs`), as
`{first_id, last_id, pack_cid}` per pack. Ranges must be ascending and
non-overlapping; gaps between packs are legal.

#### Forward pack compaction

Each incremental build appends at least one pack per dict stream it touched,
including a small trailing pack for a handful of new entries. Left alone that
grows the routing table once per build forever — unbounded objects, unbounded
mappings, and a root that grows on every publish.

So after appending, the indexer merges qualifying **runs** in each touched
stream: scanning left to right for the longest contiguous run that fits the
16 MiB target and whose members are either all small (≤ 64 KiB) or within a 4×
size ratio of each other, requiring either 8 packs or a group already at half
the target. Merging preserves input pages verbatim, rebasing their offsets —
no dictionary value is decoded.

Runs rather than suffixes, because a merge output is larger than the packs
around it. Anchoring candidates at the newest pack means that once a merge
lands, every later candidate contains it, it fails the size ratio against its
smaller neighbours, and any fragmentation *behind* it is unreachable forever —
which would leave a table inherited from before compaction permanently stuck.

Nothing records which packs were previously compacted: the rule is scale-free,
decided from sizes and ID ranges alone, which is why no compaction state is
carried in the root. Sizes come from an in-cycle memo, local file metadata, or
a 40-byte header range read — never a full fetch.

Each stream's **tail is examined first and unconditionally**, because that is
where new packs land and so what keeps the table bounded. Only then are older
regions swept for inherited fragmentation. Sweeping head-first instead lets a
table larger than the scan budget hide its own tail: the budget is spent
walking mature packs, the newest packs are never reached, and growth becomes
unbounded again for exactly the largest dictionaries.

Compaction also runs for streams that received **no novelty** this cycle. An
active stream keeps itself tidy, but one that goes quiet — or whose work was
cut short when a budget ran out — would otherwise keep its fragmentation
forever while its packs are still loaded with the index. Coverage rotates with
`index_t`, so a ledger with more streams than one cycle can service still
reaches all of them over time without persisting a cursor.

Work per cycle is bounded two ways, both shared across every stream: 64 MiB of
merge input, and a count of storage operations. The byte budget alone does not
bound *requests* — a backlog of 113-byte packs consumes almost none of it while
still costing a probe and a GET per pack — and a per-stream counter would be
multiplied by the namespace count. Every probe and fetch that reaches storage
is charged against one cycle-wide budget, so a large backlog drains over
several cycles instead of stalling one publish behind thousands of round trips.
Probes and fetches issue concurrently.

Superseded packs are diffed out of the routing table by
`IncrementalRootBuilder::set_dict_refs` and land in the garbage manifest, so
they are reclaimed by the normal retention-aware GC — older roots keep
referencing them until those roots age out. Packs *created and consumed inside
one cycle* — a freshly appended pack that compaction immediately absorbed, or a
cascade's own intermediate output — appear in neither the base root nor the
published one, so that diff cannot see them; the indexer records those
explicitly as garbage instead.

The routing table is `u16`-counted on the wire, so a stream cut at a fixed
16 MiB would hit a hard wall around a terabyte of dictionary: packs stop fitting
and the ledger cannot publish at all. Two things prevent that.

A build **cuts packs at a target that scales with the stream** once a fixed one
could no longer keep the count under a quarter of the cap — 16 MiB until the
dictionary passes 256 GiB, then doubling. Below that threshold the target is
exactly what it always was, so an ordinary ledger's packs are cut identically
and nothing is re-written by deploying the rule. Doubling rather than tracking
size continuously keeps the target stable as a dictionary grows.

**Compaction deliberately does not follow that target.** Raising the merge
ceiling would make every already-compacted pack eligible again — eight adjacent
16 MiB packs are size-comparable and would qualify under a larger ceiling — so
every byte of every dictionary would be rewritten `log_8(new / old)` times for
no benefit to any ledger that is not near the wall. Packs above the merge
ceiling are simply inert to compaction; there is no split operation, which is
also why *lowering* the target is free while raising it is not.

If a table does reach the cap anyway, the incremental build **aborts to a full
rebuild** rather than failing to encode. The encoder refuses to truncate a
count, since a truncated routing table reads back cleanly having lost ID ranges;
but that refusal comes at the end of a build, after compaction has already
uploaded its merged packs, so on its own it would discard that progress every
cycle and never recover. A rebuild re-cuts the whole stream by size and is the
only operation that shrinks the table outright.

#### Reverse dict leaf (`DLR1`)

```text
[magic: 4B "DLR1"]
[entry_count: u32]
[offset_table: u32 × entry_count]
[data section]
  entry := [key_len: u32] [key_bytes] [id: u64 LE]
```

Subject reverse key format is:

```text
[ns_code: u16 BE][suffix bytes]
```

The `u16` big-endian prefix ensures that lexicographic byte comparisons match logical `(ns_code, suffix)` ordering.

#### Front-coded reverse dict leaf (`DLR2`)

Subject and string reverse leaves are written front-coded (a string tree's only once it keys
long strings by hash, under a `DTB2` branch):

```text
[magic: 4B "DLR2"]
[entry_count: u32]
[restart_count: u32]
[flags: u8]                          // bit 0: ids stored namespace-relative
[restart_table: u32 × restart_count] // byte offset of each restart entry in the data section
[data section]
  entry := [shared: varint] [unshared_len: varint] [unshared bytes] [id: varint]
```

- Each key stores only the bytes it does not share with the key before it.
- Every 16th entry is a restart: `shared` is 0, so its key is whole.
- A lookup binary-searches the restart keys, then walks at most 15 entries,
  comparing only the bytes each entry adds.
- With namespace-relative ids (flag bit 0, set on every subject leaf and on no
  string leaf), an id is stored XORed with the key's `ns_code` in its top 16
  bits, which leaves the subject's local id.

A leaf is cut where a `DLR1` leaf of the same entries would reach the target
size, so it holds the entries it would have held as `DLR1`, in fewer bytes.
Fenced range reads (encrypted local stores) apply to `DLR1` leaves only: a
`DLR2` leaf is read whole, once. Readers take either layout, leaf by leaf.

### NumBig arena

Integers beyond `i64` and decimals that don't fit the inline encoding are kept in a
per-(graph, predicate) arena. A row's `o_key` is the value's handle there, assigned in
arrival order (so not value-ordered), and its `o_type` names the declared datatype:
`NUM_BIG_INTEGER`, `NUM_BIG_DECIMAL`, and one per integer subtype that reaches past `i64`
(`NUM_BIG_UNSIGNED_LONG`, `NUM_BIG_NON_NEGATIVE_INTEGER`, `NUM_BIG_POSITIVE_INTEGER`,
`NUM_BIG_NON_POSITIVE_INTEGER`, `NUM_BIG_NEGATIVE_INTEGER`; `0x800E`–`0x8014`). The arena
deduplicates by value, so one handle can be live under several of them. A v4 index types
every arena row `NUM_BIG_OVERFLOW` (`0x800B`) and reads its datatype from the decoded
value; a v5 index never writes that o_type.

An arena is stored as chunks of consecutive handles, each an `NBA1` blob:

```text
[magic: 4B "NBA1"]
[entry_count: u32 LE]
entry := [repr_tag: u8 (0 BigInt, 1 BigDec)] [repr_len: u32 LE] [repr_bytes]
```

The root lists each arena as `p_id: u32`, `chunk_count: u32`, then per chunk
`entries: u32` and its CID. A v4 root lists one CID per arena with no count. Chunks are
cut greedily: one closes when the next entry would take it past the target size (16 MiB;
an entry larger than that is a chunk of its own). A closed chunk never changes as values
are appended, so an incremental build keeps every chunk but the last and splits from the
start of the last one. The counts let a reader find the chunk holding a handle without
decoding the others.

## Endianness and encoding conventions

- Numeric fields in file formats are **little-endian**, unless explicitly stated otherwise.
- Subject reverse keys embed `ns_code` in **big-endian** for byte-sort correctness.
- Compression is currently **zstd**, applied independently per column block within a leaflet.
- Fact keys are keyed by numeric IDs; ID assignment is provided by dictionary artifacts and/or the root.

## Integrity, caching, and lifecycle

- Every artifact is identified by a ContentId (CIDv1 over **SHA-256**) on every storage backend; storage paths use the hex digest.
- Content-addressed artifacts are immutable; caches can key by ContentId.
- `IndexRoot` (FIR6) provides a GC chain (`prev_index`) and an optional garbage manifest pointer to
  support retention-based cleanup of replaced artifacts.
- A structure that keeps a copy of a value a commit states (an arena, a dictionary, a statistics
  table) has to be reachable by a [permanent erasure](../transactions/permanent-erasure.md)'s purge.
  Register it as an `IndexStructure` in `crates/fluree-db-api/src/retention/erasure/purge/structures.rs`,
  which says whether erasing leaf by leaf reaches it and how the purge's scan reads it. A new section
  of the root does not compile there until it is given a structure, and each structure needs a case in
  `purge/tests/everywhere.rs`. A graph source that keeps a copy of its ledger is classified the same
  way, as a `SourceCopy` in `purge/sources.rs`.

## Versioning notes

- Fact artifacts (an index from v4 carries the earlier version, with a 32-bit `o_i`, and is
  read as list 0; a root of an earlier format is served, and the next build is a full
  rebuild):
  - root: magic `FIR6`, version `4` (v4: `2`)
  - branch: magic `FBR3`, version `3` (v4: `1`)
  - leaf: magic `FLI3`, version `2` (v4: `1`)
  - history sidecar: magic `FHS1`, version `3`/`4` (v4: `1`/`2`)
- Dictionary tree artifacts:
  - branch: magic `DTB2` for string trees (keyed by prefix and hash), `DTB1` for subject and
    triple-term trees. A string tree's `DTB1` branch an earlier build wrote is read as a raw
    tree. `v5.0.0-alpha.2` and `alpha.3` refuse a `DTB2` branch when they load the index
  - reverse leaves: magic `DLR2` for subjects and hashed string trees (front-coded), `DLR1` for
    raw string trees and triple terms. A `DLR1` leaf an earlier build wrote is read as it is.
    `v5.0.0-alpha.2` and `alpha.3` refuse a `DLR2` leaf, at the first subject lookup rather
    than at load
  - forward packs: magic `FPK1`
- Small dict blobs: magic `FRD1`

When adding new fields, prefer:

- bumping the per-file `version` byte (when present), and
- keeping old readers strict (fail fast on unsupported versions)
  to avoid silent corruption.

