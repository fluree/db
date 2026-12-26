# fluree api

Manage [API graph sources](../graph-sources/api.md), which read properties from a
JSON API while a query runs, and check the [mappings](../graph-sources/api-mapping.md)
they are made of.

## Usage

```bash
fluree api <COMMAND>
```

## Subcommands

| Command | Description |
|---------|-------------|
| `test` | Check a mapping, and show the request it makes and the triples it reads |
| `schema` | Print the JSON Schema of the mapping format |
| `map` | Map a JSON API as a graph source |
| `list` | List mapped graph sources |
| `info` | Show details for a mapped graph source |
| `drop` | Drop a mapped graph source |

## fluree api test

```bash
fluree api test <MAPPING> [--input NAME=VALUE]... [--response FILE]
```

| Argument | Description |
|----------|-------------|
| `<MAPPING>` | The mapping file (JSON) |
| `--input <NAME=VALUE>` | A value for one of the mapping's inputs, by the name in its placeholder, such as `payeeId=8f2` or `session.customerId=42`. Repeatable. |
| `--response <FILE>` | A saved response to read triples from (JSON) |

It reads files only: no `.fluree/` directory, no ledger, and no call to the API.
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

## fluree api map

```bash
fluree api map <NAME> --base-url <URL> --mapping <FILE>... [OPTIONS]
```

| Argument / Option | Description |
|---|---|
| `<NAME>` | Graph source name (required). Queries name it `<NAME>:main`. |
| `--base-url <URL>` | What every request's path is under (required) |
| `--mapping <FILE>` | Mapping file (required, repeatable). Messages call the mapping by its file name. |
| `--ledger <LEDGER>` | Ledger that a mapping's `subject` shape is checked in. Required when a mapping has one. |
| `--branch <NAME>` | Branch name (default: `main`) |
| `--auth-bearer <TOKEN>` / `--auth-bearer-env <VAR>` | Bearer token, or the environment variable that holds it |
| `--oauth2-token-url`, `--oauth2-client-id`, `--oauth2-client-secret` / `--oauth2-client-secret-env`, `--oauth2-scope`, `--oauth2-audience` | OAuth2 client credentials |
| `--header <NAME=VALUE>` | Header sent with every request (repeatable). Stored with the source. |
| `--header-env <NAME=VAR>` | Header whose value an environment variable holds (repeatable), such as an API key |
| `--session-header <NAME=TEXT>` | Header made from the [session](../graph-sources/api.md#values-from-the-callers-session) of whoever runs a query (repeatable), such as `'Authorization=Bearer {session.accessToken}'` |
| `--limit <NAME=NUMBER>` | A [limit](../graph-sources/api.md#limits) on what a query may ask (repeatable) |
| `--ledger-policy` | Read the source [under the policy of `--ledger`](../graph-sources/api.md#view-policy), in place of the two below |
| `--model <LEDGER>` | Model ledger whose default graph supplies the source's view policies |
| `--default-allow <BOOL>` | Fallback for governed requests that match no policy (unset: deny) |
| `--remote <NAME>` | Run on a remote server |

No request is made. A variable named with `-env` is read by the process that
makes the requests: this one, or the server when one is running or `--remote` is
given. A server must list it in
[`FLUREE_GRAPH_SOURCE_SECRET_ENV_VARS`](../operations/configuration.md).

```bash
fluree api map payee-api --base-url https://api.example.com/v1 \
  --mapping payees.json --ledger payments:main --auth-bearer-env PAYEE_API_TOKEN
```

```text
Mapped API as graph source 'payee-api:main'
  Base URL:    https://api.example.com/v1
  Mapping:     payees (bafkrei…)
  Ledger:      payments:main
```

## fluree api list, info, drop

`fluree api list`, `fluree api info <NAME>` and `fluree api drop <NAME> --force`
work as they do for [`fluree iceberg`](iceberg.md), and list every mapped source.

## See also

- [API sources](../graph-sources/api.md)
- [API mappings](../graph-sources/api-mapping.md)
- [`fluree sql`](sql.md) for tables behind a SQL endpoint
