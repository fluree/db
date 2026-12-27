# Explain Plans

Explain plans provide insight into how the query planner reorders WHERE-clause
patterns, helping you understand optimization decisions and diagnose
performance issues.

## Overview

Explain plans show:
- Whether patterns were reordered and why
- Whether database statistics were available for optimization
- The cardinality category and cost estimate assigned to each pattern
- The original vs. optimized pattern order
- Execution strategy hints for special fast paths such as fused property-join stars

Explain plans the query without running it. To run it and see what each
operator actually did, rows and time next to the planner's estimates, use
[Explain Analyze](#explain-analyze).

## Requesting Explain Plans

### JSON-LD Query

Use the `/fluree/explain` endpoint (or the CLI `fluree query --explain ...`) to get a plan without executing.
For JSON-LD, the explain request body is the same as a normal JSON-LD query body.

```json
{
  "@context": { "ex": "http://example.org/ns/" },
  "select": ["?name"],
  "where": [
    { "@id": "?person", "ex:name": "?name" }
  ],
  "from": "mydb:main"
}
```

### SPARQL

Use the explain endpoint with SPARQL content type:

```sparql
PREFIX ex: <http://example.org/ns/>

SELECT ?name
WHERE {
  ?person ex:name ?name .
}
```

## How the Query Planner Works

The query planner reorders WHERE-clause patterns to minimize the number of
intermediate rows flowing through the execution pipeline. It uses a greedy
algorithm that places patterns one at a time, choosing the cheapest eligible
pattern at each step.

### Pattern Categories

Every pattern is classified into one of three categories:

| Category     | Meaning                                       | Patterns                                                                          |
| ------------ | --------------------------------------------- | --------------------------------------------------------------------------------- |
| **Source**   | Produces rows (estimated row count)           | Triple, VALUES, UNION, Subquery, IndexSearch, VectorSearch, GeoSearch, S2Search, Graph, PropertyPath, R2rml, Service |
| **Expander** | Grows the stream (multiplier >= 1.0)          | OPTIONAL                                                                          |
| **Deferred** | Placed once the variables it reads are bound  | FILTER, BIND, MINUS, EXISTS, NOT EXISTS, correlated subqueries                    |

### Placement Priority

The greedy loop places patterns in this priority order:

1. **Sources** (lowest row count first, preferring patterns that join on
   already-bound variables) — most selective first.
2. **Eligible expanders** (lowest multiplier first) — defer row expansion
   until prerequisite variables are bound. An expander is "eligible" when at
   least one of its variables is already bound by a previously placed pattern.

Deferred patterns are integrated into the greedy loop: after each source or
expander is placed, any deferred patterns whose input variables are now
satisfied are drained in original-position order. MINUS, EXISTS and NOT EXISTS
are order-sensitive, so each also waits until every pattern written before it
that binds variables has been placed. For BIND
patterns, only the expression's input variables must be bound — the target
variable is an output that feeds back into `bound_vars`, potentially enabling
further deferred patterns to be placed immediately (cascading placement).

### Starting a Short Chain

For a short chain the cheapest first pattern is not always the cheapest
plan: a small class whose members fan out can cost more than a larger but
selective start. When a group is 3 to 8 connected triples with at most
FILTERs beside them (no BIND, VALUES, OPTIONAL or subquery, and no FILTER
that bounds a triple's object, such as `FILTER(?price < 100)`), nothing is bound
on entry, and every predicate has statistics, the planner also completes the
order from each of a few other starting triples anchored by a constant
subject or object, and estimates the rows every step produces. It takes
another start when that start is estimated to produce at most half of the
rows of the greedy one, and keeps the greedy start otherwise. A query with a
small `LIMIT` (up to 1,024 rows with its `OFFSET`) keeps the greedy start,
since only its first rows matter. So the first pattern in an EXPLAIN is not
always the one with the smallest estimate.

### Compound Pattern Nesting

When a deferred pattern (FILTER or BIND) becomes ready and the last placed
pattern is a compound pattern (UNION, Graph, or Service), the planner nests
the deferred pattern *into* the compound pattern's inner lists instead of
appending it after. This enables the deferred pattern to participate in the
compound pattern's inner `reorder_patterns` pipeline, unlocking:

- Optimal placement after the specific triple that binds its variable
- Range-safe filter pushdown to index scans
- Inline evaluation during joins

Nesting occurs only when the compound pattern **guarantees** the deferred
pattern's required variable is bound:

| Compound     | Nest? | Guarantee                                              |
| ------------ | ----- | ------------------------------------------------------ |
| **UNION**    | Yes   | Variable must appear in the intersection of all branches |
| **Graph**    | Yes   | Variable is in inner patterns or is the graph name variable |
| **Service**  | Yes   | Variable is in inner patterns or is the endpoint variable |
| OPTIONAL     | No    | Left-join: inner vars may be Unbound                   |
| MINUS        | No    | Anti-join: inner vars not exported to outer scope      |
| EXISTS       | No    | Filter-only: inner vars not exported                   |
| NOT EXISTS   | No    | Filter-only: inner vars not exported                   |

For UNION, the deferred pattern is cloned into every branch. For Graph and
Service, it is appended to the inner pattern list. Recursion is handled
naturally: when a nested filter lands inside a branch containing another
compound pattern, the branch's `reorder_patterns` call applies the same logic.

### Bound-Variable-Aware Estimation

The planner tracks which variables become bound as each pattern is placed.
This significantly affects estimates for subsequent patterns:

- A triple `?s :name ?name` with `?s` **unbound** is a property scan —
  estimated at the full property count (or a 1000-row fallback).
- The same triple with `?s` **already bound** from an earlier pattern is a
  per-subject lookup — estimated at `count / ndv_subjects` (typically ~10
  rows).

This context-aware scoring also applies inside compound patterns: UNION
branches and subqueries receive database statistics and use the same
selectivity model for their inner patterns.

### Statistics-Based vs. Fallback Scoring

When a `StatsView` is available (after at least one indexing cycle), the
planner uses HLL-derived property statistics:

- **count**: total number of triples for this predicate
- **ndv_subjects**: number of distinct subjects
- **ndv_values**: number of distinct objects

Without statistics, the planner falls back to heuristic constants:

| Pattern Type   | Fallback Estimate |
| -------------- | ----------------: |
| ExactMatch     |                 1 |
| BoundSubject   |                10 |
| BoundObject    |             1,000 |
| PropertyScan   |             1,000 |
| FullScan       |            1e12   |

### Search and Graph Source Estimates

Search patterns (IndexSearch, VectorSearch, GeoSearch, S2Search) use their
`limit` field when present. Without an explicit limit, the planner assumes a
default of 100 rows. Graph patterns recursively estimate their inner
patterns. Service patterns use a very high estimate (1e12) so they are placed
last among sources, minimizing data sent to the remote endpoint.

## Reading Explain Output

Explain returns a JSON object `{ "query": <echo>, "plan": { ... } }`. The
`plan` object contains:

| Field                  | Meaning |
| ---------------------- | ------- |
| `optimization`         | `"reordered"`, `"unchanged"`, or `"none"` (no statistics) |
| `statistics-available` | whether HLL statistics were available for cost estimation |
| `statistics`           | summary stats (e.g. `total-flakes`) |
| `logical`              | the **compound-aware** join order the planner produces (see below) |
| `physical`             | the **planned physical operator tree** the executor will build (see below) |
| `original`             | the query's triple patterns in original order, with selectivity inputs |
| `optimized`            | the same triples in the planner's chosen order |
| `execution-hints`      | specialized execution strategies the executor will use (see [Execution Hints](#execution-hints)) |

The `original` and `optimized` arrays are a flattened, triple-level view. The
`optimized` order is produced by the **same** `reorder_patterns` routine the
executor uses, so the order shown is the order that runs — there is no separate
explain-only ordering algorithm. It plans from the statistics execution reads,
unindexed writes included. That includes the start a small, unordered
`LIMIT` keeps for first-row latency: `logical`, `optimized`, `execution-hints`
and `physical` all plan for the query's own row goal. The exception is a non-root policy: EXPLAIN then
plans without statistics, so a scoped caller cannot learn cardinalities it may not
see, while execution still plans with them. The plan's `reason` says so, and the
order and estimates shown can differ from the ones that run.

### The `logical` plan

`logical` is the recommended view. Unlike `original`/`optimized` (which flatten
all triples into one list), it preserves compound structure — `OPTIONAL`,
`UNION`, `MINUS`, `EXISTS`, subqueries — and shows each node in the planner's
chosen execution order. It is present even when statistics are unavailable
(the planner falls back to heuristic estimates). Each node carries:

- `kind`: `triple`, `optional`, `union`, `minus`, `exists`, `not-exists`,
  `subquery`, `filter`, `bind`, `values`, `property-path`, `graph`, `service`,
  or a search kind.
- `category`: `source` (produces rows), `expander` (grows — e.g. `OPTIONAL`),
  or `deferred` (`FILTER`, `BIND`, `MINUS`, `EXISTS`, `NOT EXISTS`).
- `estimate`: `{ "row-count": N }` for sources, `{ "multiplier": M }` for
  expanders; deferred nodes carry none.
- For triples, a `pattern` object (`subject`/`property`/`object`); for compound
  nodes, a `patterns` array (or `branches` for `UNION`) of child nodes.

Example (`?person :name ?name . OPTIONAL { ?person :email ?email }`):

```jsonc
"logical": [
  { "kind": "triple",   "category": "source",
    "estimate": { "row-count": 50 },
    "pattern": { "subject": "?person", "property": "ex:name", "object": "?name" } },
  { "kind": "optional", "category": "expander",
    "estimate": { "multiplier": 1.0 },
    "patterns": [
      { "kind": "triple", "category": "source",
        "estimate": { "row-count": 50 },
        "pattern": { "subject": "?person", "property": "ex:email", "object": "?email" } }
    ] }
]
```

Key things to look for:

- **Source `row-count`**: Lower values are placed first. A high row count early
  in the plan may indicate missing statistics or an inherently broad pattern.
- **Deferred placement**: FILTERs and BINDs appear immediately after all of
  their input variables become bound. BIND outputs cascade — a BIND placed
  early can enable subsequent FILTERs or BINDs that depend on its target
  variable. If a FILTER appears late, check whether its variables could be
  bound sooner.
- **`optimization: "none"`**: No statistics were available (a governed view,
  or a ledger with nothing indexed or written), so cost-based reordering is
  skipped for the `original`/`optimized` arrays. The `logical` view still shows
  the planner's heuristic order. A ledger not yet indexed plans from the
  statistics of its unindexed writes, as execution does.

### The `physical` plan

`physical` is the operator tree the executor will actually build — the
"join plan". It is produced by building the **real** operator tree (the same
`build_operator_tree` execution uses) and walking it; the query is **not
executed** (no scans, no joins run). Because the fast-path / count-planner /
fold selection happens at build time, `physical` shows what `logical` cannot:
the chosen physical operators.

Each node has:

- `op`: the operator (e.g. `ProjectOperator`, `HashJoinOperator`,
  `PropertyJoinOperator`, `CyclicBgpOperator`, `NestedLoopJoinOperator`,
  `DatasetOperator`, a count or other fast-path operator).
- `est-rows`: the operator's own build-time estimate, when it exposes one. It
  is a local heuristic (a nested-loop join reports ten times its left input's),
  not the planner's estimate for the step; that is `details.estimate`.
- `details.estimate`, on the operator of each join step: the planner's running
  estimate where it chose the step's physical join. `input-rows` is the rows
  estimated to enter the step, the size a hash join is weighed against;
  `pattern-rows` the step's pattern estimated with the variables bound before
  it (rows per entering row, or absolute for the first step), as the physical
  join choice reads it. Join ordering ranks on its own estimate, which can use
  more than the pattern (a predicate a sibling filter pins, for one), so it
  may differ; `output-rows` their product, which the next step enters
  with. A step's `input-rows` equals the `output-rows` of the step it joins
  onto.
- `details`: operator-specific attributes (e.g. a scan's `pattern` and planned
  `index-hint`; a `PropertyJoinOperator`'s fused `predicates`).
- `children`: child edges, each `{ "rel": ..., "node": { ... } }`.

For an object→subject join, the node carries the planner's hash-join decision,
so you can see **whether** a hash join was chosen and **why**:

- `hash-join-chosen`: `true` on a `HashJoinOperator`, `false` on a
  `NestedLoopJoinOperator` that was a hash-join candidate but lost.
- `hash-join-reason`: `forced-on` / `forced-off` (the `FLUREE_HASH_JOIN` env),
  `cost-wins`, `probe-too-small`, `scan-ratio-too-high`, `no-probe-stats`, or
  `subject-driven-forward-join`.
- `probe-count`, `driving-est`, `scan-ratio`: the cost inputs the planner
  weighed (present when statistics are available).

For eligible fixed-predicate triangle/square BGPs, the physical plan may show
`CyclicBgpOperator`. This is a conservative fast path for cyclic joins that
would otherwise be planned as left-deep nested-loop joins. Its `details` include:

- `strategy`: `cyclic_bgp_join`
- `shape`: `triangle` or `square`
- `predicates`: predicates in the detected cyclic block
- `predicate-row-estimates`: per-predicate row-count estimates, aligned with
  `predicates`; `null` when statistics are unavailable
- `enabled`: whether `FLUREE_CYCLIC_BGP` allows the fast path
- `max-predicate-rows`: the per-predicate row cap used by the fast path
- `object-only-values`: `iri-ref` for the raw SID-only cycle path, or `encoded`
  when object-only cycle variables can join on late-materialized encoded object
  values, not just IRI references
- `pruning`: `semi_join` when the runtime fast path prunes each edge to values
  supported by the other edge incident to the same cycle variable
- `driver-selection`: how the runtime driver edge is selected after pruning
- `square-strategy`: `wedge_pair_hash` when an encoded square uses exact wedge
  pair sizing, hashes the smaller opposite-vertex wedge, and streams the other
  wedge by center
- `square-build-pairs` / `square-probe-pairs`: exact wedge pair counts for the
  chosen square decomposition, present after the fast path has opened
- `square-wedge-pair-cap`: the hard cap for materializing the build wedge
- `bounded-probe-strategy`: `cascading_subject_probe` when at least one edge
  was loaded by per-subject PSOT probes instead of a full predicate scan. The
  cascade scans the cheapest edge first, then repeatedly probes any remaining
  edge whose subject variable is bounded to a small frontier by the relations
  already loaded (each new relation tightens the frontiers), falling back to a
  full scan per edge when the probe-vs-scan gate fails
- `bounded-probe-edges`: how many edges were loaded by probing
- `bounded-probe-subject-cap`: the maximum frontier size eligible for probing
- `bounded-probe-scan-ratio`: minimum estimated scan rows per probe required
  to probe instead of scanning
- `raw-relation-rows` / `pruned-relation-rows`: runtime row totals, present when
  a plan is described after the fast path has opened

Set `FLUREE_CYCLIC_BGP=0` (or `false`) to disable this operator for A/B
testing. `FLUREE_CYCLIC_BGP_MAX_ROWS` can lower or raise the per-predicate row
cap. `FLUREE_CYCLIC_BGP_MAX_WEDGE_PAIRS` controls the encoded-square build-side
wedge cap (default 5,000,000 pairs); when both exact wedge decompositions exceed
the cap, the operator falls back to the regular cyclic enumerator.
`FLUREE_CYCLIC_BGP_MAX_BOUNDED_SUBJECTS` controls the per-edge frontier cap for
bounded subject probing (default 65,536 subjects), and
`FLUREE_CYCLIC_BGP_PROBE_SCAN_RATIO` controls the probe-vs-scan gate (default
64: probe only when the edge's estimated row count is at least 64× the frontier
size). Probing requires HEAD execution (no overlay, `to_t == max_t`); otherwise
every edge is loaded by a full overlay-correct scan as before. Setting
`FLUREE_CYCLIC_BGP_MAX_BOUNDED_SUBJECTS=0` disables probing without disabling
the operator. When statistics prove no probe can ever pass the subject cap
(every edge's subject variable is only exposed by edges whose distinct counts
exceed the cap with margin), the edge scans and relation-index builds run
concurrently on the shared worker pool instead of the sequential cascade. The node exposes the old nested-loop
plan as a `fallback` child; the fallback runs when the runtime mode is
unsupported by the fast path.

The edge `rel` distinguishes a real input from an alternative:

| `rel`         | Meaning |
| ------------- | ------- |
| `child`       | a real input the operator consumes |
| `fallback`    | a correctness fallback run *instead* of the fast path when it bails at open (overlay/history/policy/multi-graph). Only one of the two executes. |
| `conditional` | a path chosen at runtime |

Example — a same-subject star collapses to a single fused operator:

```jsonc
"physical": {
  "op": "ProjectOperator",
  "children": [
    { "rel": "child", "node": { "op": "PropertyJoinOperator" } }
  ]
}
```

**Planned vs. actual.** `physical` is the *planned* tree. A few decisions are
finalized only at execution `open()` and are **not** reflected here: the
multi-graph hash-join → nested-loop downgrade, whether a fast path takes its
fallback, and the exact index permutation (SPOT/POST/OPST/PSOT) a scan chooses.
[Explain Analyze](#explain-analyze) runs the query and shows which nodes
executed (a `fallback` that did not run means its fast path answered) and what
each operator reported once it opened.

**Attached API sources.** Over a graph with [an API source
attached](../graph-sources/api.md#attaching-a-source-to-a-graph), the plan is the one
for stored values, and `live` lists the properties that are read from each source
instead. Explain Analyze shows the reads as `LookupOperator`, with the requests they
make.

### Whole-graph distinct object counts

For `SELECT (COUNT(DISTINCT ?o) AS ?n) WHERE { ?s ?p ?o }`, the indexed fast
path counts overflow integers and decimals exactly using their NumBig arenas,
one term per value and datatype.
`FLUREE_NUMBIG_EXACT_MAX_ENTRIES` optionally caps the total arena entries in
the queried graph, including stale entries and values repeated across
predicates. It is unset by default. Setting it to `0` forces queries with
NumBig objects to the general pipeline; exceeding any configured cap does the
same. This fallback scans the whole graph and can be substantially slower.
The former `FLUREE_NUMBIG_EXACT_MAX_ROWS` setting is no longer used.

The exact branch builds and sorts keys on every execution. Modern arenas
already store normalized values; legacy arenas require normalization. Key
storage scales with live entries across predicates before deduplication, plus
wide-value allocations and temporary buffers. Predicates with stale arena
handles require scanning their NumBig rows; mixed-type or legacy leaflets may
also need decoding to establish liveness.

### Execution Hints

Explain responses may also include an `execution-hints` array. These are not
generic cardinality estimates; they describe when the executor expects to use a
specialized path after planning.

For the star-join work, look for:

- `property_join`: the planner chose the same-subject property-join path
- `property_join_fused_star`: the planner chose property join and also fused
  trailing same-subject single-triple `OPTIONAL`s plus eligible trailing
  `FILTER`/`BIND` patterns into the same star operator

Typical fields include:

- `required_triples`: number of required star predicates
- `fused_optional_triples`: number of fused trailing `OPTIONAL` triples
- `fused_filters`: number of trailing filters evaluated inside the star path
- `fused_binds`: number of trailing binds evaluated inside the star path
- `width_score`: weighted star width used by the property-join gate
- `optional_bonus`: how much of the width score came from trailing optionals

This is the clearest signal that a query like:

```sparql
?deal a crm:Deal ;
      crm:name ?name ;
      crm:amount ?amount ;
      crm:stage ?stage .
OPTIONAL { ?deal crm:probability ?probability }
OPTIONAL { ?deal crm:closedAt ?closedAt }
FILTER (!STRSTARTS(STR(?stage), "Closed"))
```

is using the fused two-pass star path rather than falling back to separate
OPTIONAL and FILTER operators.

## Explain Analyze

`EXPLAIN ANALYZE` runs the query and reports the operator tree that
executed, so an estimate can be compared with what actually happened. It is
the tool for a slow query whose plan looks reasonable: it shows where the
planner's row estimates first part from the real rows, and how much time each
part of the tree took.

The query runs in full; its results are counted and discarded. Measuring adds
a cost for each operator tree built while the query runs, so a query whose
operators rebuild an inner tree per row (a correlated `EXISTS` or `OPTIONAL`)
takes longer analyzed than plain, and the times inside that tree include the
cost. Compare times within one report rather than with an unanalyzed run.
Request it with `analyze=true` on the ledger-scoped explain endpoint, for a
SPARQL query without `FROM` clauses:

```bash
curl -X POST 'http://localhost:8090/v1/fluree/explain/mydb?analyze=true' \
  -H "Content-Type: application/sparql-query" \
  --data 'PREFIX ex: <http://example.org/ns/>
SELECT ?s WHERE { ?s a ex:Person ; ex:age ?a FILTER(?a > 30) }'
```

From Rust, `Fluree::explain_analyze(&db, query, options)` takes SPARQL or
JSON-LD.

The response is an `analyze` object:

- `query-ms`: the whole query call, results counted but not formatted.
- `prepare-ms` and `prepares`: the time spent preparing the query
  (reasoning preparation, rewrites and planning), and how many prepares ran.
- `rows`: the rows the query returned.
- `prepare-fast-paths`: fast-path decisions the planner made.
- `roots`: the measured operator tree.

Each node has:

- `id`, `op` and `details`, as in the physical plan, with the planner's
  `details.estimate` on each join step; `operator-est-rows` is the physical
  plan's `est-rows`.
- `edge`: how the node relates to its parent. `child` and `fallback` are as in
  the physical plan; `runtime` is a tree the parent built while it ran, such
  as a subquery's body or a correlated branch.
- `instances`: how many times that tree was built. A tree rebuilt per input
  row or batch accumulates into one node, described by its first build.
- `executed`: whether the node was opened. An unexecuted `fallback` is a fast
  path that answered.
- `actual`: `rows`, `batches`, `opens`, `next-calls`, the count drains it
  answered (`count-drains`, `grouped-count-drains`) and `inclusive-ms`
  (`open`, `next`, `drain`, `total`). Counts are cumulative over every open
  and every instance; `rows-per-open` divides them for a node opened more than
  once. Times are **inclusive**: a parent's time includes the time it waits on
  its children, so node times do not add up.
- `runtime-details`: what the operator reported once it first opened, when
  that differs from its planned `details`.
- `fast-paths`: the fast-path decisions (`site`, `outcome`, `count`) made by
  this node's calls.

Example, for
`SELECT ?s ?z WHERE { ?s ex:country ex:US . ?s ex:size ?z FILTER(?z > 2) }`
over 60 subjects, half of them in the US (`actual.counts` and the per-phase
times trimmed):

```jsonc
{
  "analyze": {
    "prepare-ms": 2.555,
    "prepares": 1,
    "query-ms": 5.817,
    "rows": 17,
    "prepare-fast-paths": [ { "site": "fused_chain", "outcome": "proceed", "count": 1 } ],
    "roots": [ {
      "id": 0, "op": "ProjectOperator", "edge": "child", "instances": 1, "executed": true,
      "actual": { "rows": 17, "batches": 1, "opens": 1, "next-calls": 2,
                  "inclusive-ms": { "total": 1.463 } },
      "children": [ "…" ]
    } ]
  }
}
```

The two nodes under the projection, flattened here:

| `id` | `op` | step | `details.estimate.output-rows` | `actual.rows` | `inclusive-ms.total` |
| ---- | ---- | ---- | ------------------------------: | ------------: | -------------------: |
| 2 | `DatasetOperator` | `?s ex:country ex:US` | 20 | 30 | 0.841 |
| 1 | `NestedLoopJoinOperator` | `?s ex:size ?z`, filter inside | 20 | 17 | 1.452 |

### Finding a bad estimate

Start at the deepest join step, where the chain starts, and work up the tree,
comparing each step's `details.estimate.output-rows` with its `actual.rows`:

1. The **first** step where they part by a large factor is where the plan's
   picture went wrong. Steps above it inherit the error, so a later
   divergence is often the same one carried forward. In the example, the
   country check was estimated at 20 rows and produced 30.
2. Check that step's `pattern-rows` against the data. Here the country check
   is estimated at the property's average per distinct value (60 subjects
   over 3 countries, so 20), and US holds half the subjects. An estimate
   built from averages misses a skewed value. When the index keeps a value
   table for the property (at least 1,000 values, at most 128 distinct), a
   constant object is estimated from that value's own row count instead.
3. Look at the time. `inclusive-ms.total` includes the node's children, so the
   time a step itself spent is its total minus its children's. A wrong
   estimate that costs little time is not worth chasing.
4. If the estimate decided the plan, look for its trace in `physical`: a
   `hash-join-reason` such as `probe-too-small` (see
   [The `physical` plan](#the-physical-plan)) or a start order that put the
   misestimated step early.

`rows-per-open` matters for a node under a nested-loop join or a subquery:
its `rows` add up over every open, so compare the estimate with the rows per
open instead.

Analyze runs as `/query` would run the request: under the caller's verified
identity, the server's query timeout, and the tighter of the
`fluree-max-fuel` header and a `# PRAGMA max-fuel` in the query.

Analyze is not available under a policy, a ledger's configured default policy
included, since the measured rows would reveal what the policy hides from
estimates. The other explain lanes (JSON-LD and Cypher over HTTP, `FROM`
clauses, the connection-scoped endpoint) return `400` for `analyze=true`, as do
the query endpoints. Work a search or vector operator builds while it runs is
measured as part of that operator.

The report is diagnostic output: its fields and their shape can change between
releases.

A query that is not analyzed runs its own operators: the instrumentation is
chosen once, when the query is prepared.

## Indexes

Scan operations use one of four index permutations depending on which
components of the triple pattern are bound:

- **SPOT**: Subject-Predicate-Object-Time — used when the subject is bound
- **POST**: Predicate-Object-Subject-Time — used for predicate+object lookups
- **OPST**: Object-Predicate-Subject-Time — used for object-based lookups
- **PSOT**: Predicate-Subject-Object-Time — used for full predicate scans

## Filter Optimization

Filters are automatically optimized by the query engine in three ways:

- **Dependency-based placement**: Filters and BINDs are placed as soon as all
  their input variables are bound, as part of the greedy reordering loop.
  BIND target variables feed back into the bound set, enabling cascading
  placement of dependent patterns.
- **Index pushdown**: Range-safe filters (comparisons like `>`, `<`, `>=`,
  `<=` on indexed properties) are pushed down to the index scan, reducing the
  number of rows read. A pushed comparison keeps the filter's semantics: a
  string comparison reads only the property's `xsd:string` values, and
  `= "a"` seeks the one value.
- **Inline evaluation**: Filters whose variables are all bound by a join are
  evaluated inside the join operator itself, avoiding the overhead of a
  separate filter pass.
- **BIND filter fusion**: When a FILTER's last required variable is the output
  of a BIND, the filter is fused into the BindOperator and evaluated inline
  after computing each row's BIND value. Failing rows are dropped before
  materialization, eliminating a separate FilterOperator pass.

## Best Practices

1. **Review plans for new queries**: Use explain to verify that the planner
   chose a reasonable order, especially for queries with many patterns.
2. **Ensure statistics are available**: Statistics enable much better estimates.
   If explain shows "Statistics available: no", check that at least one
   indexing cycle has completed.
3. **Check for high row counts early in the plan**: A source with a very high
   row count placed first can indicate a missing join variable or an overly
   broad pattern.
4. **Use LIMIT on search patterns**: IndexSearch, VectorSearch, GeoSearch, and
   S2Search patterns use their `limit` field for cost estimation. Providing an
   explicit limit helps the planner place them more accurately.

## Related Documentation

- [JSON-LD Query](jsonld-query.md): JSON-LD Query syntax
- [SPARQL](sparql.md): SPARQL syntax
- [Indexing and Search](../indexing-and-search/README.md): Index details
- [Debugging Queries](../troubleshooting/debugging-queries.md): Troubleshooting guide
