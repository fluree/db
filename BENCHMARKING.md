# Internal benchmarks (regression gating)

> **Looking for competitive benchmarks?** Head-to-head results against QLever,
> Virtuoso, MillenniumDB, Memgraph, Neo4j, FalkorDB and others — reproducible
> from pinned datasets — live in
> [**fluree/benchmark-db**](https://github.com/fluree/benchmark-db). For the
> architecture behind those numbers, see
> [Performance architecture](docs/design/performance.md).
>
> This document covers something different: the in-repo criterion benches that
> guard against *drift* between releases. They measure Fluree against its own
> prior baselines, not against other engines.

Performance benchmarks for the Fluree DB workspace. Use this doc to:

- learn what benches exist and what hot paths they cover,
- run them locally,
- read criterion's output and understand regression budgets.

For *adding* a new bench (or a new bench category), see
[`docs/contributing/benches.md`](docs/contributing/benches.md). The
chassis is documented in
[`crates/fluree-bench-support/README.md`](crates/fluree-bench-support/README.md).

## Running benches

```bash
# Run every bench in the workspace (long; uses default Quick profile).
cargo bench

# One specific bench at default scale:
cargo bench -p fluree-db-api --bench insert_formats

# Quick validation — single iteration, no statistics, useful for "did I
# break something":
cargo bench -p fluree-db-api --bench insert_formats -- --test

# Bigger inputs:
FLUREE_BENCH_SCALE=medium cargo bench -p fluree-db-api --bench insert_formats

# Full criterion sample counts (nightly profile):
FLUREE_BENCH_PROFILE=full cargo bench -p fluree-db-api --bench insert_formats

# Tracing on (writes spans to stderr; useful for debugging slow scenarios):
FLUREE_BENCH_TRACING=1 cargo bench -p fluree-db-api --bench insert_formats
```

## Env vars

| Var | Values | Default | Effect |
|---|---|---|---|
| `FLUREE_BENCH_PROFILE` | `quick` \| `full` | `quick` | sample-count + warmup discipline |
| `FLUREE_BENCH_SCALE` | `tiny` \| `small` \| `medium` \| `large` | `small` | per-bench input size |
| `FLUREE_BENCH_HOST_CLASS` | any name | `{os}-{arch}` | comparability class for baseline capture/compare |
| `FLUREE_BENCH_HOST` | any name | `$HOSTNAME` | host name recorded as provenance |
| `FLUREE_BENCH_TRACING` | `1` (or unset) | unset | install a stderr tracing subscriber |
| `FLUREE_BENCH_RUNTIME` | `multi` (or unset) | single-threaded | tokio runtime shape |
| `RUST_LOG` | tracing-subscriber filter | `info` when `FLUREE_BENCH_TRACING=1` | tracing levels per crate |

Those defaults are what a bare `cargo bench` on a laptop uses. **Both CI jobs
pin `FLUREE_BENCH_PROFILE=quick` and `FLUREE_BENCH_SCALE=tiny`** — including the
nightly, which is quick-profile despite the name — so a nightly number is not a
`full`-profile number. `FLUREE_BENCH_RUNNER_CLASS` is still read as the
pre-rename spelling of `FLUREE_BENCH_HOST_CLASS`.

## Current benches

Hand-maintained, and reconciled against the `[[bench]]` declarations plus
`regression-budget.json` — `cargo test -p fluree-bench-support --test
workspace_reconcile` enforces those two against each other, but nothing enforces
this table, so it is the one that rots. Add a row when you add a bench file.

| Crate | Bench file | Topic |
|---|---|---|
| `fluree-db-api` | `insert_formats.rs` | JSON-LD vs Turtle insert throughput, matrix of (format × txn count × nodes/txn); also Turtle upsert (new subjects and over existing ones) and TriG insert with a trailing graph block |
| `fluree-db-api` | `vector_query.rs` | End-to-end vector similarity through the query engine, 1K/5K articles, 768-dim |
| `fluree-db-api` | `fulltext_query.rs` | Full-text query through novelty + index |
| `fluree-db-api` | `import_bulk.rs` | Bulk Turtle import via `fluree.create(id).import(path).execute()`; single- vs default-threaded |
| `fluree-db-api` | `transact_commit.rs` | Single-commit latency on a fresh and a populated ledger (`iter_batched` setup) |
| `fluree-db-api` | `transact_upsert_replace.rs` | Upsert that replaces existing values: default/named graph × novelty/indexed, lang + `@list`, 16-predicate subjects, novelty-heavy base, and the new-subject control |
| `fluree-db-api` | `transact_delete_wide_slot.rs` | Delete of every value of one wide `(subject, predicate)` slot on an indexed ledger: a JSON-LD delete naming each value, and a WHERE-witnessed delete on a ledger that stores a list |
| `fluree-db-api` | `query_cold_reload.rs` | File-backed cold reload (load only, and load + first query) |
| `fluree-db-api` | `reindex_full.rs` | `Fluree::reindex(...)` end-to-end against a single-txn populated ledger |
| `fluree-db-api` | `reindex_incremental.rs` | Orchestrator's incremental path via `Fluree::trigger_index(...)` over delta novelty |
| `fluree-db-api` | `novelty_replay.rs` | Cold reload with `without_indexing()` so populate stays in novelty; scaled by commit count |
| `fluree-db-api` | `query_hot_bsbm.rs` | Warm-cache SPARQL: BSBM-shape Q3/Q5/Q9 against a reindexed ledger |
| `fluree-db-api` | `query_hot_bsbm_bi.rs` | BSBM Business-Intelligence "bowtie" (BI-1 F2): join-ordering tie-break between two equally-selective anchors |
| `fluree-db-api` | `query_hot_property_path.rs` | Hot-cache SPARQL property paths, one scenario per execution mode of the operator (`*` closure, sequence, `?`, …) |
| `fluree-db-api` | `query_hot_whole_graph_agg.rs` | Cypher aggregate folds from `fast_whole_graph_agg` (whole-graph + class scalars, histograms) against a linear-cost pipeline baseline |
| `fluree-db-api` | `query_hot_list_view.rs` | What one unrelated list costs SPARQL queries that do not read it: whole-graph and per-predicate counts, variable-predicate joins, a bound subject, a fixed-predicate control, CONSTRUCTs over a fixed and a variable predicate and a JSON-LD crawl of blank-node values, each on a ledger with and without the list |
| `fluree-db-api` | `query_hot_pooled_graphs.rs` | Reads of small named graphs sharing the pooled index tree: a whole read, a count and a bound subject in one graph, which should not grow with the pool, and a `GRAPH ?g` quad block and a cross-graph value lookup |
| `fluree-db-api` | `query_overlay_matrix.rs` | The same query shapes at four ledger conditions — base / overlay / cached / novelty — so the columnar+novelty merge lane and a cached handle's steady state after background indexing have coverage |
| `fluree-db-api` | `dataset_build.rs` | Dataset resolution and build per member (`build_dataset_view`, and `FROM NAMED` × 1/4/16 through `query_from()`), graphs of one ledger vs separate ledgers, file-backed |
| `fluree-db-api` | `datalog_fixpoint.rs` | Datalog rule materialization on the first reasoning query after a commit: linear and nonlinear transitive closures (evaluated as paths), an iterated linear recursion, and recursion feeding non-recursive rules |
| `fluree-db-server` | `dataset_http.rs` | Warm in-process HTTP requests with dataset clauses and `GRAPH` scopes on `/query`, `/query/{ledger}` and `/stream/query/{ledger}`, including a bearer-token case and a 2 KB `VALUES` body |
| `fluree-db-query` | `vector_math.rs` | SIMD vs scalar dot/L2/cosine micro-bench |
| `fluree-db-spatial` | `spatial_bench.rs` | S2 covering build + within/intersects/radius latency |

## Reading criterion output

Each bench produces a console line per scenario like

```
insert_formats/jsonld/100txn_10nodes
                        time:   [184.59 ms 188.42 ms 192.71 ms]
                        thrpt:  [129.32K elem/s 132.34K elem/s 135.10K elem/s]
```

The triple in `time` is `[lower_bound mean upper_bound]` of a 95%
confidence interval. `thrpt` is the throughput unit chosen by the bench
(elements/sec, bytes/sec, etc.).

Criterion also emits an HTML report at
`target/criterion/<group>/<bench>/report/index.html`. Open it to see
plots and prior-run comparisons.

## Regression budgets

`regression-budget.json` at the workspace root sets the per-bench, per-scale
percentage regression that CI's gated job will accept once the gate is in
its final shape. The default is 5% for any (crate, bench, scale) tuple
not explicitly listed.

### CI gate — phases

Normal CI runs correctness checks on every PR and push to main: workspace
nextest, documentation tests, Clippy, default-feature compilation, SPARQL and
SQL bridge tests, and WASM/browser checks. Default-feature compilation runs
alongside Clippy, in parallel with the workspace test job.

Benchmark execution runs in `bench.yml` on the nightly schedule and on demand.
Clippy still checks benchmark compilation on every PR. Runtime and performance
regressions specific to benchmarks are detected nightly, or before merge by
manually running the workflow against the PR branch:

```bash
# Quick comparison only, without compiling all workspace benchmarks:
gh workflow run bench.yml --ref <branch> -f compare_only=true
# Full benchmark smoke and comparison:
gh workflow run bench.yml --ref <branch>
```

The benchmark workflow has three jobs:

1. **Reconcile + smoke (`bench.yml` `bench-gate`, nightly).**
   - **Reconcile.** `cargo test -p fluree-bench-support --test workspace_reconcile`
     asserts every `[[bench]]` declared in a workspace member's `Cargo.toml`
     has a matching entry in `regression-budget.json`, and vice versa. A
     missing or stale entry fails with a message naming the `crate/bench` pair.
   - **Smoke.** `cargo bench --workspace --bench '*' --features fluree-db-api/graphql --no-fail-fast -- --test`
     runs each explicit benchmark's scenarios once at `tiny` scale, catching
     runtime failures (bad SPARQL, broken setup, missing API surface).
     The quoted target glob includes all declared benches without also building
     every library/binary's libtest harness under fat LTO. Unit and integration
     tests run in the per-PR nextest job. All benchmark binaries are attempted
     even if an earlier one fails.
2. **Nightly/on-demand compare (`bench.yml` `bench-compare`).** Runs the cheap subset
   (`query_overlay_matrix`, `query_hot_bsbm`, `query_hot_negation_count`,
   `query_hot_limit_startup`) at `tiny`/`quick` and compares
   against the committed baseline via the `bench-baseline` bin. **Time and peak
   memory enforce only when the baseline's `host_class` matches the runner's**
   (see [Baselines](#baselines-capture--compare) for why). Today's committed
   baseline is `host_class=local` and the runner is `ci-cd-large-8core`, so the
   step passes `--allow-host-mismatch` and both metrics annotate rather than
   gate; **phase-share drift enforces regardless of host class.** Comparison
   runs in parallel with `bench-gate`, on its own runner, so it does not wait
   for the full workspace smoke build or add to its duration. `compare_only`
   skips `bench-gate` for a faster manual check.

   All three benchmark jobs use `ci-cd-large` (8 cores / 32 GB), Rust 1.97.0,
   and `host_class=ci-cd-large-8core`. Keep their runner and host-class settings
   aligned; changing hardware requires a newly captured baseline. They retain
   the normal release optimization profile. The selected binaries build in
   one Cargo invocation; benchmark measurements still execute sequentially.

3. **CI-class capture (`bench.yml` `bench-capture`, `workflow_dispatch`).**
   Enable the `capture_baseline` dispatch checkbox to run this additional job;
   ordinary manual runs only run the nightly checks. Captures the cheap subset
   on `ci-cd-large` (8 cores / 32 GB), tagged with
   `host_class=ci-cd-large-8core`, and uploads it as an artifact. Committing it plus dropping
   `--allow-host-mismatch` from the compare step makes nightly/on-demand
   comparisons enforce. The `capture_samples` dispatch input (1–10) controls
   how many repeat runs are folded into
   one median + MAD — use ≥ 5 for a baseline meant to gate, since without a noise
   estimate the budget has to absorb shared-runner flap on its own.

> Benchmark runtime failures and phase/performance regressions are detected
> nightly rather than on every PR. Run the workflow manually for changes to
> benchmark setup or performance-sensitive engine code. The ordinary correctness
> suite still runs on every PR.

To intentionally accept a regression (or tighten a budget), edit
`regression-budget.json` in the same PR and explain in the PR body.

## Baselines: capture & compare

Committed performance reference points live in
[`tools/bench-baselines/`](tools/bench-baselines/README.md) as one JSON file per phase
reference (`guardrails-pre.json`, …), captured and compared by the
`bench-baseline` bin. (This supersedes the earlier single `bench-baselines.json`
scheme — it is now a directory plus a bin.)

**Capture** — run the benches, then snapshot criterion's estimates plus the
memory and meta sidecars into a git-stamped baseline:

```bash
cargo bench -p fluree-db-api --bench query_overlay_matrix
cargo run -p fluree-bench-support --bin bench-baseline -- \
    capture --label guardrails-pre --out tools/bench-baselines/guardrails-pre.json
```

The baseline records provenance: `git_sha`, `captured_at`, `profile`, `scale`,
and a `host` block — os, arch, cpu model, physical/logical cores, and,
load-bearing for the gate, `host.class`. The `"pre"` reference for a phase is
captured at the branch's **merge-base** (see `tools/bench-baselines/README.md`).

**Compare** — after a change, rerun the benches and compare:

```bash
# --allow-host-mismatch is required against the committed baseline, which is
# host_class=local; without it compare refuses (exit 2) rather than compare
# absolute numbers across machines. Drop it once you have a same-class baseline.
cargo run -p fluree-bench-support --bin bench-baseline -- \
    compare --baseline tools/bench-baselines/guardrails-pre.json --allow-host-mismatch \
    [--only <substr>] [--share-drift-pp 5] [--advisory]
```

Each scenario present in both runs is checked against `baseline × (1 +
budget_pct/100)` from `regression-budget.json`, for wall-clock time, peak memory
(`peak_bytes`), and — for benches that record them — per-phase time and per-phase
share.

| metric | units | gated across host classes? |
| --- | --- | --- |
| `time` | ns | no |
| `peak_mem` | bytes | no |
| `phase_time` | ns | no |
| `phase_share` | percentage points | **yes** |

**Absolute metrics enforce only within a host class.** A mismatch is a *refusal*
— exit 2, no verdict — unless `--allow-host-mismatch` downgrades them to
`::warning::` annotations. `--advisory` forces the downgrade even on a match.

> **No bench emits phases yet.** The `meta` sidecar and everything below about
> phases is Tier-1 scaffolding for the `fluree rdf` conversion lane: the schema,
> the recorder, and the gate are in place, but no bench in the workspace calls
> `meta::record_scenario` today, so no phase or corpus row appears in any current
> report. The share gate goes live with the first producer. Corpus identity is in
> the same state — the refusal rules are real, they simply have nothing to check
> until a bench declares what it read.

**Share drift always enforces**, because a share is a ratio within a single run:
the machine cancels. Only share *growth* gates; shares sum to 100, so gating both
directions would fail a clean improvement twice, once for the phase that got
better and once for its complement. This is the metric that catches the
regression an aggregate number hides — a scenario 2% slower overall whose parse
share moved 60% → 75% has a parse regression masked by a write improvement.

**A phase that appears or disappears is gated on its share alone.** Comparing
only same-named phases is how a regression hides: move work into a phase the
baseline never had and the old phase's share *falls*, reading as an improvement,
while the new phase carrying the cost produces no row. So a phase new in the
current run breaches when it claims more than the drift threshold, and a phase
that has vanished from the current run breaches when it *used to* claim more than
the threshold — work that large did not evaporate, it moved somewhere unmeasured.
Such rows are marked `(NEW)` / `(VANISHED)` and carry no `phase_time` row, since
there is no ratio to report against a missing side.

**A corpus mismatch is always a refusal, with no override.** Benches that read an
input record its SHA-256, byte length, element count, input/output syntax, and
thread count; comparing a run over one input against a baseline captured over
another is the most expensive silent failure this gate can produce, because the
output is indistinguishable from a real regression.

| condition | outcome | exit |
| --- | --- | --- |
| within budget | pass | 0 |
| enforced breach | fail | 1 |
| host class differs, no `--allow-host-mismatch` | refuse | 2 |
| corpus sha256 / syntax / thread count differs | refuse | 2 |
| baseline `schema_version` newer than the binary | refuse | 2 |

### Noise floors

`ubuntu-latest` flap is not a regression, and criterion's confidence interval
does not measure it — it describes iterations *within* one run. Accumulate
several independent runs instead:

```bash
for i in 1 2 3 4 5; do
  cargo bench -p fluree-db-api --bench query_overlay_matrix
  cargo run -p fluree-bench-support --bin bench-baseline -- \
      capture --label ci-pre --out tools/bench-baselines/ci-pre.json --accumulate
done
```

With ≥ 5 samples the baseline records a median and a MAD, the gate compares
medians instead of single-run means, and the wall-clock budget widens to
`max(budget_pct, 3 × MAD / median)`. MAD rather than standard deviation because
one outlier run is the common failure here and barely moves it.

Three bounds on that, each of which exists because dropping it inverts the gate:

- **Widening only.** A budget tighter than the measured noise can only produce
  false alarms; a quiet scenario keeps its declared budget.
- **Wall-clock only.** The floor applies to `time` and `phase_time`, never to
  `peak_mem`. A tracking allocator's peak is near-deterministic for a given
  workload, so widening the memory budget by a *timing* MAD would let a real
  allocation regression through on the strength of a noisy clock.
- **Baseline only.** The current run's own spread never widens its own budget.
  Otherwise the worse a run behaves, the more it is forgiven.

`capture --accumulate` refuses to pool samples across host classes or across
corpora. Blending two populations into one median and MAD destroys the evidence
that they were ever different, and the accumulated file inherits the fresh run's
provenance — so there would be nothing left for a later `compare` to catch.

### Why the gate has two phases

Neither metric survives a cross-machine comparison. `ubuntu-latest` shared
runners flap, so a 5–10% threshold on a single run comparing absolute
nanoseconds against a baseline captured on different (local Apple-silicon)
hardware can produce false positives. Peak memory is steadier but not
portable either: allocator behaviour, page size, and background load all move a
tracking allocator's peak, and the ±2.2% local-vs-CI figure this gate was first
built on is one measurement between two specific machines — not a portability
result. Gating on it while merely warning on time would also put the *less*
portable of the two signals in the blocking position.

So the gate runs in two phases:

- **Phase 1 (today).** The committed `guardrails-pre.json` is `host_class=local`,
  CI runs as `ci-cd-large-8core`, the classes don't match, and the compare step
  passes `--allow-host-mismatch` so both absolute metrics annotate without
  gating. The job still earns its keep: the annotations surface real movement on
  the tested commit, share drift gates for any bench that records phases, and
  the compare itself exercises the capture/compare machinery.
- **Phase 2.** Commit a CI-class baseline and drop `--allow-host-mismatch`, and
  both absolute metrics enforce on subsequent nightly/on-demand runs.

A note on `host_class` values. The derived default is `{os}-{arch}`, which is
deliberately coarse and deliberately not a promise: an M1 and an M4 both derive
`macos-aarch64` and their absolute numbers are not interchangeable. A class is a
claim *a human makes* that two machines' numbers may be compared, so any host
whose numbers are meant to gate should set `FLUREE_BENCH_HOST_CLASS` explicitly
(`ci-cd-large-8core`, `bench-m8gd`, …) rather than inherit the default.

Two ways to reach phase 2:

1. **Committed CI-class baseline (implemented).** Note the **filename change** —
   the capture job writes `guardrails-pre-ci.json`, but the compare job reads
   `guardrails-pre.json`. Committing the artifact under its own name leaves CI
   reading the old `host_class=local` file, which without
   `--allow-host-mismatch` refuses every run. So:

   ```bash
   # 1. Run bench.yml's workflow_dispatch `bench-capture` job with
   #    capture_baseline: true and capture_samples: 5, and download the artifact.
   # 2. REPLACE the committed baseline — do not add it alongside:
   mv guardrails-pre-ci.json tools/bench-baselines/guardrails-pre.json
   # 3. Drop `--allow-host-mismatch` from bench.yml's compare step.
   ```

   The replaced file's `host_class=ci-cd-large-8core` then matches CI and its
   noise floor absorbs runner flap, so both metrics enforce. (Keeping the
   `-ci` suffix instead would work only if you also repoint every
   `--baseline` path; one rename is the smaller change.)
2. **Same-runner interleaved base-vs-HEAD (documented future option).** Measure
   merge-base and HEAD in the *same* job on the *same* runner and compare those,
   instead of any committed cross-machine file — the only design that survives
   shared-runner variance at a tight time budget. Deliberately not wired: it
   doubles the per-PR build cost, the exact eviction risk that had removed an
   earlier per-PR compare.

The nightly reconcile + smoke still catches the regressions that don't depend on
baseline comparison: API breakage, panics, missing budgets.

> **Void pre-fix numbers — `query_hot_whole_graph_agg`.** Before the `@vocab`
> fix in this PR, that bench's class-anchored scenarios (`scalars/class`,
> `histogram/class`, `histogram/class_filtered`) matched zero nodes and silently
> measured *empty* results — so any historical numbers for them are void and
> must be re-baselined the first time a committed baseline includes that bench.
> The committed `guardrails-pre.json` subset is `query_overlay_matrix` +
> `query_hot_bsbm` **only** — it does not include `query_hot_whole_graph_agg` —
> so there is no collision, and the recaptured baseline is unaffected.

## Architecture

The bench chassis lives in
[`fluree-bench-support`](crates/fluree-bench-support/README.md):

- `init_tracing_for_bench()` — opt-in tracing subscriber.
- `next_ledger_alias(prefix)` — atomic unique-alias generation.
- `bench_runtime()` — tokio runtime with bench-friendly defaults.
- `BenchProfile`, `BenchScale` — env-driven knobs.
- `gen::*` — deterministic data generators (people graphs, vectors,
  paragraphs).
- `fixtures::*` — vendored / fetched fixture loaders.
- `budget::*` — regression-budget loader and `check()` helper.
- `report::*` — opt-in human-readable end-of-run summary tables.

Benches start from `crates/fluree-bench-support/templates/BENCH_TEMPLATE.rs` and
reuse these helpers rather than reimplementing them. See
[`docs/contributing/benches.md`](docs/contributing/benches.md) for the
six-step workflow to add one.

## Tracing inside a bench

A bench that wants per-stage timings (e.g., bulk import: parse → chunk →
resolve → root-build → publish) can run with
`FLUREE_BENCH_TRACING=1` and inspect the stderr output. The eventual
`FLUREE_BENCH_TRACING=file:./out.json` mode (handled by `BenchSpanLayer`)
will dump JSON spans for offline analysis; that mode is reserved today and
falls back to stderr until it ships.

For tracing conventions inside the database itself (where to put
`debug_span!` vs `trace_span!`, how to use `.instrument()` safely across
`.await`), see [`docs/contributing/tracing-guide.md`](docs/contributing/tracing-guide.md).

## Where benches live

```
crates/fluree-bench-support/        # chassis (helpers, generators, templates, fixtures)
crates/fluree-bench-alloc/          # tracking allocator behind the peak_mem metric
<crate>/benches/<name>.rs    # one file per bench; criterion harness=false
regression-budget.json       # per-bench, per-scale budgets at the workspace root
tools/bench-baselines/             # committed reference points (see its README)
.github/workflows/ci.yml     # correctness checks (every PR and main push)
.github/workflows/bench.yml  # smoke + compare (nightly/on demand), optional capture
target/criterion/            # criterion estimates — what `capture` reads
target/fluree-bench-mem/     # peak/total allocation sidecars
target/fluree-bench-meta/    # corpus identity + phase timing sidecars
```

## Troubleshooting

- **"could not find `Cargo.toml` in `…`"** — run `cargo bench` from the
  workspace root or pass `-p <crate>` to scope to a specific crate.
- **A bench compiles but `cargo bench --bench X` says "no benchmark named X"** —
  check that the crate's `Cargo.toml` has a matching `[[bench]] name = "X"`
  entry.
- **Regression budget fails with no obvious cause** — re-run with
  `FLUREE_BENCH_PROFILE=full` to widen the sample. If still flaky, the
  budget for that bench/scale needs raising; edit the JSON and explain
  in your PR.
- **Tracing output appears in CI but not locally** — set
  `FLUREE_BENCH_TRACING=1` explicitly. CI may set it; local runs do not.
