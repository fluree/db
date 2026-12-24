# fluree api

Check mappings from JSON APIs to RDF. A mapping says how to ask an API about a
subject and which triples its response holds; the format is described in
[API mappings](../graph-sources/api-mapping.md).

These commands read files only: no `.fluree/` directory, no ledger, and no call
to the API.

## Usage

```bash
fluree api <COMMAND>
```

## Subcommands

| Command | Description |
|---------|-------------|
| `test` | Check a mapping, and show the request it makes and the triples it reads |
| `schema` | Print the JSON Schema of the mapping format |

## fluree api test

```bash
fluree api test <MAPPING> [--input NAME=VALUE]... [--response FILE]
```

| Argument | Description |
|----------|-------------|
| `<MAPPING>` | The mapping file (JSON) |
| `--input <NAME=VALUE>` | A value for one of the mapping's inputs, by the name in its placeholder, such as `payeeId=8f2` or `session.customerId=42`. Repeatable. |
| `--response <FILE>` | A saved response to read triples from (JSON) |

With the mapping alone, it checks the mapping and lists the inputs its request
needs. With a value for each, it shows the request. With a response as well, it
shows the triples. Values for `new.uuid` and `new.now` are made up unless you
give them.

```bash
fluree api test payees.json \
  --input payeeId=8f2 --input session.customerId=42 \
  --response sample.json
```

```text
Subjects
  those that match `subject` in the connection's ledger, as the caller sees it

Inputs
  payeeId             the subject's IRI
  session.customerId  the caller's session
  new.uuid            made for each call

Request
  GET /v1/payees/8f2
  X-Customer: 42
  X-Request-Id: 6f0c2f5e-0a53-4a0e-9a53-2f8f3f0f9f11

Triples (10)
  <https://example.org/payee/8f2> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <https://example.org/pay#Payee> .
  <https://example.org/payee/8f2> <https://example.org/pay#status> "ACTIVE" .
  …
```

A node whose `@id` reads something its object does not have is left out. The
last lines count those, by the place in the mapping:

```text
Skipped
  3 nodes: no value at `$.id` for `node > ex:order > ex:line > @id`
```

A mistake in either file is an error that names the file and the place in it:

```text
error: sample.json: response, at `$.data.methods[0].type`: is a code the @map does not list and has no @default for: `WIRE`
```

## fluree api schema

```bash
fluree api schema > api-mapping.schema.json
```

Add `"$schema": "./api-mapping.schema.json"` to a mapping for completion and
checking in an editor. `fluree api test` also checks what a schema cannot, such
as whether every placeholder has a source.

## See also

- [API mappings](../graph-sources/api-mapping.md)
- [`fluree sql`](sql.md) for tables behind a SQL endpoint
