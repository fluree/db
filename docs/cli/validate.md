# fluree validate

Validate data against SHACL shapes and print a **validation report** —
instead of rejecting a transaction the way staging-time enforcement does,
`validate` inspects existing state (or a standalone file) and reports every
result it finds.

```bash
fluree validate [<ledger[:branch]> | <file.ttl|file.nt|file.jsonld>] [options]
```

Requires the `shacl` build feature (enabled by default).

## Two modes

**Ledger mode** validates the current state of a local ledger — indexed data
plus any commits not yet indexed — against its attached shapes (or ad-hoc
shapes you supply):

```bash
fluree validate mydb                          # attached shapes
fluree validate mydb --shacl proposed.ttl     # trial new shapes (replaces attached)
fluree validate mydb --shacl-graph http://example.org/graphs/shapes
```

**File mode** validates an RDF file with no ledger at all: the data loads
into an ephemeral in-memory ledger, the report prints, and nothing persists.
This is the recommended pre-flight for [bulk import](create.md#description), which
deliberately never runs SHACL:

```bash
fluree validate data.ttl --shacl shapes.ttl
fluree validate dataset.jsonld --shacl shapes.jsonld --format jsonld
fluree validate data-with-embedded-shapes.ttl
```

A file that embeds its own shapes validates against them (staging-time
enforcement is disabled during the ephemeral load, so violating data can't
be rejected before the report is produced).

File mode reads Turtle (`.ttl`, or `.nt` for N-Triples), JSON-LD and
RDF/XML (`.rdf`, `.owl`). It
validates one graph, so a TriG file is refused, including one saved under
another extension. To validate TriG data, load it into a ledger with
`fluree insert` and validate that ledger with `--graph <iri>` for each named
graph.

## Options

| Option | Description |
|--------|-------------|
| `--graph <iri>` | Validate a named data graph instead of the default graph. It is read with the [`f:additionalDataSource`](../guides/cookbook-shacl-across-graphs.md) graphs the ledger config lists for it |
| `--shacl <file>` | Shapes file (Turtle, N-Triples, JSON-LD or RDF/XML; TriG is refused). **Replaces** the ledger's attached shapes by default |
| `--shacl-graph <iri>` | Named graph in the target ledger holding the shapes (conflicts with `--shacl`) |
| `--include-attached` | Union ad-hoc shapes with the attached shapes instead of replacing them |
| `--format <fmt>` | `table` (default, human), `jsonld`, or `turtle` (W3C `sh:ValidationReport`) |
| `--fail-on <sev>` | Exit non-zero when results at or above this severity exist: `violation` (default), `warning`, or `info` |

## Replace vs union semantics

`--shacl` answers "does this data conform to *these* rules?" — the ledger's
attached shapes are not evaluated. This makes trialing a stricter shape
predictable before you transact it. Pass `--include-attached` to evaluate
both sets together.

## Exit codes

| Code | Meaning |
|------|---------|
| 0 | Report conforms under the `--fail-on` threshold |
| 1 | Validation results at or above the threshold exist (or an operational error) |
| 2 | Usage error (bad flags/arguments) |

CI example:

```bash
fluree validate export.ttl --shacl contracts.ttl --fail-on warning \
  || { echo "source data failed SHACL pre-flight"; exit 1; }
```

## Output

`table` prints one block per result plus a summary line:

```
Violation: http://example.org/ns/bob
    path:      http://schema.org/name
    component: MinCountConstraintComponent
    message:   Expected at least 1 value(s) but found 0

Conforms: false — 1 violation(s), 0 warning(s), 0 info (1 shape(s) checked at t=3)
```

`t` is the ledger commit the report describes — the exact state (index plus
unindexed commits) the shapes were evaluated against. Anything you measure
alongside the results, such as record counts for a violation rate, should be
read at that same `t` (`fluree query --at 3 ...`), or the two numbers come
from different states.

`jsonld` and `turtle` emit a W3C-shaped `sh:ValidationReport` with
`sh:focusNode`, `sh:resultPath` (single-predicate paths only — complex paths
are omitted rather than misrepresented), `sh:resultSeverity`,
`sh:sourceShape`, `sh:sourceConstraintComponent`, `sh:resultMessage`, and
`sh:value`. The validated `t` rides on the report node as `f:t`
(`f` = `https://ns.flur.ee/db#`), since `sh:ValidationReport` has no slot
for a ledger time. In file mode `t` is the ephemeral ledger's head: `2`, since
the loader commits the staging-SHACL-disable config before your data.

If the shapes source produces no shapes, the report is vacuously conforming
and a warning is printed to stderr.

## Current limitations

- The CLI validates local ledgers; for a remote server, call the
  [`/validate` HTTP endpoint](../api/endpoints.md#getpost-validateledger)
  directly (CLI `--remote` wiring is not yet implemented).
- Shapes from a *different* ledger must be exported to a file first.

## Related

- [Cookbook: SHACL validation](../guides/cookbook-shacl.md) — shape authoring
  and transaction-time enforcement
- [create](create.md#description) — bulk import via `--from` (SHACL-exempt by design; validate first)
