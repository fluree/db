# API sources

An API graph source reads properties from a JSON API while a query runs. The
ledger knows that something exists; the API holds its current detail.

```sparql
PREFIX ex: <https://example.org/pay#>
SELECT ?name ?status
FROM <payments:main>
FROM NAMED <payee-api:main>
WHERE {
  ?payee ex:customer <https://example.org/customer/42> ; ex:displayName ?name .
  OPTIONAL { GRAPH <payee-api:main> { ?payee ex:status ?status } }
}
```

The payees come from the ledger. Fluree then asks the API about each one, and
the query goes on with what it says.

An API is not a table. It is asked about one subject at a time, so it cannot be
listed, searched or counted. Copy its data into a ledger for that.

A source can also be [attached to a graph](#attaching-a-source-to-a-graph). Queries
of the graph then read `?payee ex:status ?status` like any other property, with no
`GRAPH` block.

## Registering a source

A source is a connection (where the API is, and how to authenticate) and one or
more [mappings](api-mapping.md) (what to ask, and what the answer means).

```bash
fluree api map payee-api \
  --base-url https://api.example.com/v1 \
  --mapping payees.json \
  --ledger payments:main \
  --auth-bearer-env PAYEE_API_TOKEN
```

[`POST /api/map`](../api/endpoints.md#post-api_base_urlapimap) does the same
over HTTP, and `Fluree::create_api_graph_source` in Rust. Registering makes no
request: there is no subject to ask about yet. Try a mapping first with
[`fluree api test`](../cli/api.md#fluree-api-test).

Several mappings can share a connection. Each property of a node must come from
one of them, so a query always knows which request to make.

### What a mapping can use

- A `get`, or a `post` that only reads.
- Inputs from the subject's IRI, from its properties in the ledger, and from
  [the caller's session](#values-from-the-callers-session), and `{new.uuid}` and
  `{new.now}`.
- One node, or [a list](#lists) of them, with properties of one value or many, and
  [nodes nested in it](#nested-nodes).

### Lists

An API may have no way to fetch one transfer, and list an account's instead. The
mapping takes the account from the ledger, and reads a node for each element:

```json
{
  "version": 1,
  "@context": { "ex": "https://example.org/pay#" },
  "subject": {
    "@type": "ex:Transfer",
    "ex:account": { "ex:branchCode": "{branch}", "ex:accountNumber": "{account}" }
  },
  "request": {
    "post": "/v1/transfers/search",
    "body": { "account": { "branch": "{branch}", "number": "{account}" } }
  },
  "node": {
    "@from": "$.transfers[*]",
    "@id": "https://example.org/transfer/{$.transferId}",
    "ex:status": "$.state"
  }
}
```

- **Transfers that share an account share a request.** A transfer that refers to
  two accounts is asked about in both.
- **A query still names its transfers.** It gets those of the list that it asked
  about and that pass the [subject check](#who-can-look-up-what). The rest of the
  list is not read, so it cannot show a caller what the ledger hides.
- **A transfer whose account has no number, or an empty one, is no match,** and
  makes no request.
- The response has to hold the whole list. Of one that comes in pages, only the
  first page is read.

### Nested nodes

An answer about a payee can hold its payment methods, and each of those its bank.
A mapping reads them as nodes of their own:

```json
"node": {
  "@id": "https://example.org/payee/{payeeId}",
  "ex:status": "$.status",
  "ex:method": {
    "@from": "$.methods[*]",
    "@id": "https://example.org/payee/{payeeId}/method/{$.id}",
    "ex:dailyLimit": { "@value": "$.limit", "@type": "xsd:decimal" },
    "ex:bank": {
      "@from": "$.bank",
      "@id": "https://example.org/bank/{$.id}",
      "ex:bankName": "$.name"
    }
  }
}
```

A query follows the properties to them in one block, for one request a payee:

```sparql
GRAPH <payee-api:main> { ?payee ex:method ?m . ?m ex:dailyLimit ?limit ; ex:bank/ex:bankName ?bank }
```

- **Only `?payee` has to be found first.** `?m` comes with the answer about it.
  That holds where the property that leads to `?m` is in the same group as what is
  read of `?m`, or in one around it. Two `OPTIONAL`s side by side do not see each
  other.
- **A method can be asked about by its own IRI**, since that IRI holds the
  payee's key. Fluree makes the request about the payee, and checks the payee.
- **A bank cannot.** No request could be about `bank/7`, so a query that has only
  its IRI is an error, and not an empty answer.
- **Two payees' answers may not agree on their bank.** What a query reads of a bank
  is what the answer about that row's payee says.
- **A link can lead to a node described elsewhere in the answer**, such as a payee's
  default method. See [links within an answer](api-mapping.md#links-within-an-answer).

### Credentials

`auth` takes the same forms as [an Iceberg catalog](iceberg.md): a bearer token,
OAuth2 client credentials, or a Google identity. An API key goes in a header of
the connection, such as `--header-env X-Api-Key=CRM_KEY`. Give either by
environment variable, so the value is not stored with the source. A server reads
only the variables listed in
[`FLUREE_GRAPH_SOURCE_SECRET_ENV_VARS`](../operations/configuration.md).

A mapping cannot name a credential, or set a header that authenticates. A header
that both a mapping and the connection set is refused.

### Values from the caller's session

An API may need to know which of your customers is asking. A mapping puts a value
of the caller's session in its request as `{session.customerId}`. When the API
wants the customer's *own* token and not one credential for all, the connection
sends it:

```bash
fluree api map payee-api --base-url https://api.example.com/v1 \
  --mapping payees.json --ledger payments:main \
  --session-header 'Authorization=Bearer {session.accessToken}'
```

The host of the query gives the values. A query cannot name or change one.

- **In a Rust application**, with the query's options:
  `QueryExecutionOptions::new().with_session_values([("customerId", id), ("accessToken", token)])`.
- **On a server**, the operator says where each comes from, a claim of the
  verified bearer token or a header of the request:

  ```bash
  fluree server run -- \
    --data-auth-session-value customerId=claim:customer_id \
    --data-auth-session-value accessToken=header:x-customer-token
  ```

  **The caller can put anything in a header.** Take one only for what the API
  verifies itself, such as a token, and never for an id that the API trusts.
  Values reach queries over HTTP and GraphQL, and not over Bolt or MCP.

A query that reads a source which needs a value nobody gave is refused before any
request. The values are sent with each request and never stored, logged or shown.
Whoever can register a source decides where they are sent.

## Subjects must be found first

A block runs only when every subject it reads is bound, on every row. Otherwise
the query is refused before any request is made, and the error says why. What a
query cannot tell in advance is a `BIND` that fails on some rows: that is an error
when such a row is reached, after requests for the rows before it.

```text
graph source 'payee-api:main' answers only about subjects the query has already
found, and nothing binds ?payee. Bind it with a pattern over a ledger, or with VALUES
```

| The subject is | Result |
|---|---|
| Bound by a pattern, a `VALUES` or a `BIND`, before or after the block | Runs |
| Bound on some rows only: by an `OPTIONAL`, one branch of a `UNION`, or a `VALUES` with `UNDEF` | Refused. Move the block into the `OPTIONAL` or the branch. |
| Bound only outside a `MINUS` or a sub-`SELECT` that holds the block | Refused. SPARQL evaluates these on their own, so repeat the pattern that binds it inside. |
| Bound only after a `MINUS` that is written after the block, by a pattern that binds another variable of that `MINUS` too | Refused. The three would wait for each other. Write that pattern before the `MINUS`. |
| Reached from another subject in the block, and [nested in its answer](#nested-nodes) | Runs, with no request of its own |
| Reached the same way, but in an `OPTIONAL` or a branch beside the one that reads it | Refused. Read both in one group. |
| Reached the same way, but described by another request, such as a payee's `ex:agent` that is a payee | Refused. Read it in one `GRAPH` block, and use it in a second. |
| One that is only ever nested in another, such as a bank, with nothing in the block that leads to it | Refused. If only the IRI shows it, as in `?x ?p ?o`, that is known when the row is reached, after requests for the rows before it. |
| An IRI that the mapping's `@id` does not make | No match, and no request |
| An IRI whose key is empty, or would put a `.` or `..` in the request's path | No match, and no request, which would ask about something else |

Inside `EXISTS`, `NOT EXISTS`, `OPTIONAL` and `UNION` the block sees the rows
around it, so it runs with their subjects.

The order you write patterns in does not matter. The block runs after every join
that can drop rows, so a filter or another ledger pattern saves requests.
`GRAPH ?g` ranges over an API source under the same rule.

A block can hold triples, `OPTIONAL`, `UNION`, `FILTER`, `BIND`, `VALUES`,
`MINUS` and `EXISTS`. A sub-`SELECT` or a path that repeats (`+`, `*`) is
refused.

Name the source in `FROM NAMED` (JSON-LD: `fromNamed`). A `GRAPH` block over an
API source that is missing from the dataset is an error, since matching nothing
would look like the API having no answer. So is a `SERVICE` that names one.

**An update cannot read an API source.** Its `WHERE` reads the ledger it changes,
so a `GRAPH` block over the source matches nothing there, without an error.
To write what an API answers, run a query first and insert its results.

## How many requests

One request for each subject and mapping the block reads, whatever the shape of
the query, and fewer where subjects share one, as in [a list](#lists). Within one
query:

- **A subject is asked about once.** Two blocks that read the same payee share
  one request and one answer. Nothing is kept between queries.
- **Requests overlap**, up to a limit.
- **A property nobody reads costs nothing**, if it has a mapping of its own.
- **A `LIMIT` above the block** makes it ask in small steps: an `OPTIONAL` block
  under `LIMIT 10` makes 10 requests. An `ORDER BY` needs every row, so put the
  `ORDER BY` and `LIMIT` in a sub-`SELECT` ahead of the block when it sorts by
  local values:

```sparql
SELECT ?name ?status FROM <payments:main> FROM NAMED <payee-api:main> WHERE {
  { SELECT ?payee ?name WHERE { ?payee ex:displayName ?name } ORDER BY ?name LIMIT 10 }
  GRAPH <payee-api:main> { ?payee ex:status ?status }
}
```

### Limits

Set them with `--limit NAME=NUMBER`. Going over one is an error that names it.

| Limit | Default | Bounds |
|---|---|---|
| `calls_per_query` | 1000 | Requests one query makes. Checked before each batch is sent. |
| `in_flight_per_query` | 8 | Requests of one query at a time |
| `in_flight` | 32 | Requests of every query on this server at a time |
| `timeout_secs` | 10 | One request |
| `retry_secs` | 30 | How long to wait on an API that answers 429 or 503 |
| `response_bytes` | 1 MiB | One response |
| `kept_bytes` | 64 MiB | The responses one query keeps. They also count against its memory budget. |

## Attaching a source to a graph

An attached source supplies some of a graph's own properties. Queries need not know
that an API is behind them:

```sparql
PREFIX ex: <https://example.org/pay#>
SELECT ?name ?status
FROM <payments:main>
WHERE { ?payee a ex:Payee ; ex:displayName ?name ; ex:status ?status }
```

Attach it in the ledger's [config graph](../ledger-config/setting-groups.md#live-defaults),
once it is registered with `--ledger`:

```trig
@prefix f: <https://ns.flur.ee/db#> .

GRAPH <urn:fluree:payments:main#config> {
  <urn:fluree:payments:main:config:ledger> a f:LedgerConfig ;
    f:liveDefaults <urn:payments:live> .
  <urn:payments:live> f:liveSource <urn:payments:live:payees> .
  <urn:payments:live:payees> f:apiSource <payee-api:main> .
}
```

Registering a source changes nothing for the queries of a ledger. Attaching it does,
from the next query on, and `f:liveEnabled false` turns it off again.

### Which values are live

The mapping says which: the properties it gives the node that a request is about, for
the class in its [`subject`](api-mapping.md#subject). With
`"subject": { "@type": "ex:Payee" }` and `"ex:status": "$.status"`, the status of every
`ex:Payee` in the graph comes from the API. The status of an `ex:Payment` is still what
the graph stores, though both use `ex:status`. A subject that is both is live.

The graph has to store the class of a subject. It is how a query knows whom to ask
about. When the `subject` is `"any"`, the class is the one in the node's `@type`.

**When only some subjects of a class are behind an API, name a narrower class.** Say
that one API knows the domestic payees, another the foreign ones, and none the internal
ones. Store `ex:DomesticPayee` and `ex:ForeignPayee` as well, and use one of them as the
`subject` of each mapping. A query of `ex:Payee` then asks each API about its own, and
the internal payees show what is stored.

A `subject` that names several classes, or that asks for one fixed value of a property,
cannot be attached: no class says which subjects it means.

A value the graph stores for a live property is hidden, not deleted: the API's
answer takes its place, also when the API has none. Writes to the property still
[work](#writing-to-a-live-property), and what they write shows again when the source
is turned off. To keep
showing the stored values of one property, list it:

```trig
<urn:payments:live:payees> f:apiSource <payee-api:main> ;
  f:keepStored ex:displayName .
```

Several sources can be attached to a graph, as long as no two of them supply the
same property of the same class of subjects.

**Nested nodes are live only where a query comes to them from their subject.** A payment
method or an address that is nested in the answer about a payee has no request of its
own. `?payee ex:address ?a . ?a ex:city ?city` reads the city from the API, when
`ex:address` is live for that payee. Reached any other way, as in
`?a a ex:Address ; ex:city ?city`, an address shows what the graph stores, and nothing
is asked. So the addresses of other subjects are left alone, whatever their class. If
the graph stores copies of nested nodes, a query that goes to them directly shows the
copies. A property that the mapping does not give a nested node is always read from the
graph.

### Reading live values

Every query language reads them, and so do [node
selections](../query/jsonld-query.md), GraphQL and Cypher. What
[is found first](#subjects-must-be-found-first) and [how many
requests](#how-many-requests) are as for a `GRAPH` block: `?payee ex:status "ACTIVE"`
alone is refused, and `?payee a ex:Payee ; ex:status "ACTIVE"` asks about every
payee.

A pattern that names no property reads what is stored. `?payee ?p ?o`, a `*`
in a node selection, `DESCRIBE`, and a whole node in Cypher make no request, and
leave the live properties out. Name a property to get it:

```json
{ "select": { "?payee": ["*", "ex:status"] },
  "where": { "@id": "?payee", "@type": "ex:Payee" } }
```

These are refused, with an error that names the live property:

- A query that does not narrow down to subjects first
- A property path that repeats (`ex:partner+`), and a shortest path
- `GRAPH ?g { … }`, where one of the named graphs has a source attached. The default
  graph counts too when something else binds `?g`, as `VALUES` can name it
- An `EXISTS` in `HAVING`, `ORDER BY` or a `SELECT` expression
- The reverse of a live property in a node selection

To read a [nested node](#which-values-are-live) live, have the query come to it over the
link: `?payee ex:method ?m . ?m ex:limit ?limit`. The link can also be in an `OPTIONAL`
or a `UNION` before it, or in a sub-select that selects both `?payee` and `?m`. A link in
a `GRAPH` block counts only inside that block. In a node selection, nest it:
`{ "?payee": ["@id", { "ex:method": ["ex:limit"] }] }`.

The answers about two payees can name the same bank differently. In a query, each row has
the name from its own payee's answer. A node selection shows a node with the same values
wherever it appears, so the bank has both names under each payee.

GraphQL offers the fields it finds in the data, and a property that has never been
stored is not among them. Declare it with [a shape or a
schema](../query/graphql.md).

### Writing to a live property

Inserts, upserts and syncs write to the graph, whatever is attached to it. So does an
update that replaces the value:

```sparql
PREFIX ex: <https://example.org/pay#>
DELETE { ?payee ex:status ?old }
INSERT { ?payee ex:status "CLOSED" }
WHERE {
  ?payee ex:displayName "Acme" .
  OPTIONAL { ?payee ex:status ?old }
}
```

`?old` is the value that the graph stores, and all the update does with it is delete
it. The same goes for `SET` and `REMOVE` in Cypher. Without the `OPTIONAL`, payees that
store no value are left alone, as in any update.

An update that uses a live value in another way is an error, once it comes to a
subject whose values are live. The stored value is out of date, and the API's holds
only for the moment, so neither is safe to write from:

- A test of it: `FILTER(?old = "OPEN")`, `BOUND(?old)`, `NOT EXISTS`, or a value in
  place of `?old`
- A join on it, or a copy of it in the `INSERT`
- A match that nothing deletes: `WHERE { ?payee ex:status ?old }` alone

### What reads the stored values

- **A query that names a time**, such as `payments:main@t:42`, and history. An API has
  no past. This holds for the latest time too, so the answer is the same once there is
  a later one, and it is how to see what the graph stores now. `@t:latest` names no
  time, and reads live values.
- **Exports**, and a sync of a graph with a file.
- **SHACL validation, uniqueness, and full-text and vector indexes.** A shape that
  requires a live property fails for a subject that does not store it.
- **Rules**: policy rules that run a query, and Datalog.

### Whom live values are shown to

Live values are under the policy of the graph, as its stored values are. Whoever may
not see `ex:limit` does not see it live either, and a rule on some payees holds for
what the API says of them.

A source can be attached only to graphs of the ledger that it was registered with,
and must have no model or default of its own: `--model` and `--default-allow false`
are for sources that queries name. The same source can be attached to a graph and
named in a `GRAPH` block, which then reads it as registered.

A config that cannot be followed, such as one that names a source that was dropped,
is an error for every query of the graph. It is not read as attaching nothing, which
would show the hidden values. A clone of the ledger on a server that does not have the
source is in the same position: register the source there under the same name, or write
`f:liveEnabled false` to the clone's config.

### On a branch

A branch starts with the config of the branch it is made from, so the same sources are
attached to it. It does not ask them: a source is asked only by queries of the branch
in its `--ledger`. Someone who can write to `payments:fixes` alone could otherwise add
a payee there and look it up.

On the branch, the stored values are hidden as they are on `payments:main`, and a query
that reads a live property is refused with an error that says where to read it. All
other queries work as on any branch, and so do [writes](#writing-to-a-live-property),
under the same rules as on `payments:main`. To join live values to what the branch
holds, name both:

```sparql
PREFIX ex: <https://example.org/pay#>
SELECT ?payee ?name ?status
FROM <payments:fixes>
FROM NAMED <payments:main>
WHERE {
  ?payee a ex:Payee ; ex:displayName ?name .
  GRAPH <payments:main> { ?payee ex:status ?status }
}
```

A source registered with `--ledger payments:fixes` can be attached to that branch, and
is asked there.

## Who can look up what

A connection often holds one credential for everybody. Without a check, a caller
could name a subject the ledger hides from them and read it through the API. So
every mapping has a [`subject`](api-mapping.md#subject):

- **A shape**, such as `{ "@type": "ex:Payee" }`. Before asking, Fluree checks
  that the subject matches it in the source's `--ledger`, as the caller sees it.
  One that does not match gives no values and no error, the same as one that does
  not exist.
- **`"any"`**. The API decides. Use it only when every caller of the query may
  see everything the credential can.

The check of a payee covers what its answer holds, such as its methods and their
banks. **A nested node that could be asked about itself is checked itself.** When
a payee's `ex:partner` is a payee too, the caller sees it, and that it is the
partner, only if it passes the shape as well. This is for nodes that the mapping
reads something of. One it only points at, as in `{ "@id": "…/payee/{$.agent}" }`,
is a value of the payee like any other.

The check reads the ledger the source names, never one the query adds. It reads
the ledger as it is now, even when the query reads an earlier time. **Anyone who
can write matching triples to that ledger can give themselves a lookup.**

If that ledger is dropped and another created under its name, queries of the
source fail with `409` until the source is registered again.

### View policy

Register a source with `--ledger-policy` to read it under the policy of its
`--ledger`. Whoever queries it then sees of the API's data what that ledger would
show them if it held it:

- **The ledger decides which rules apply**, from its own
  [`f:policyDefaults`](../ledger-config/setting-groups.md#policy-defaults) and the
  request, wherever the rules are: in the ledger itself, or in another that its
  `f:policySource` names. An override that the ledger refuses, the source refuses
  too.
- **Rules are decided in the ledger.** A payee has the classes the ledger gives it,
  as well as the mapping's, and a rule that runs a query (`f:query`), such as
  "customers see only their own payees", runs there. It finds what the ledger
  holds, and nothing that is only in the answer: a rule about a payment method
  that no ledger has heard of finds nothing.
- **A change of the rules applies to the next query.** They are read as they are
  now, even when the query reads the ledger at an earlier time.

A rule whose query reads the value itself (`?$value`) cannot run here, and denies.
[The tracked response](iceberg.md#seeing-what-policy-did) names it.

Without `--ledger-policy`, a source has a view policy of its own, from the model
ledger named with `--model`, as [every mapped source](iceberg.md#access-policy)
can. A rule that runs a query denies there, since there is no graph to run it on.

Either way, a property the policy hides is left out. When the block cannot match
without it, and the rules alone show that, no request is made.

## When a request fails

| The API | Result |
|---|---|
| Answers 404, 410 or 204 | No triples |
| Answers 429 or 503 | Asked again after `Retry-After`, and never without a pause, up to `retry_secs`, then an error. A `post` is asked again only if its mapping says `repeatable`. |
| Answers anything else but 200, or a redirect | An error |
| Times out, or cannot be reached | An error |
| Never asked, as no credential could be obtained for it | An error. It does not say why, since whoever issues the credential can quote what it was sent. |
| Answers 200, and says in the body that the request failed | An error, if the mapping names [where it says so](api-mapping.md#failure) |
| Answers something the mapping cannot read | An error that names the place in the response |

An error fails the query (`502`, `err:db/GraphSourceCall`), also inside an
`OPTIONAL`. A value left out would read as the API saying there is none, and
inside `NOT EXISTS` or a total it would change the answer.

Only the properties a query reads are checked, so a change to one field of the
API does not break queries that never ask for it.

Errors, logs and traces name a request by its template, `GET /payees/{payeeId}`.
They never hold a key, a credential or part of a response. With debug logging,
each request is an `api_call` span with its status, attempts, size and time. Each
batch of subjects also logs how many were not asked about: `not_made` for an IRI
that no mapping makes, such as `payee/Jos%C3%A9`, and `not_allowed` for one that
does not match the mapping's `subject`.

## Time

An API answers for now. A time on the source (`@time:`) is refused. A query that
reads the ledger at an earlier time still gets the API's current values from a
`GRAPH` block. A source [attached to a graph](#attaching-a-source-to-a-graph) is not
asked by a query that names a time, which reads what the graph stored then.

## See also

- [API mappings](api-mapping.md): the mapping format
- [`fluree api`](../cli/api.md)
- [Graph sources overview](overview.md)
