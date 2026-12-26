# API mappings

An API mapping describes one kind of request to a JSON API and the RDF its
response holds. It is a JSON file. `fluree api test` checks one and shows what
it does with a saved response; see [`fluree api`](../cli/api.md).

To query through one, register it as an [API source](api.md). A source does not
yet accept everything this format can say: see
[what works today](api.md#what-a-mapping-can-use-today).

## An example

An API returns one payee and its payment methods:

```json
{
  "data": {
    "id": "8f2",
    "status": { "code": "ACTIVE" },
    "enrolled": "03/14/2025",
    "methods": [
      { "id": "m1", "type": "BANK", "dailyLimit": 3000.10 }
    ]
  }
}
```

This mapping asks for it and reads it:

```json
{
  "version": 1,
  "@context": {
    "ex": "https://example.org/pay#",
    "xsd": "http://www.w3.org/2001/XMLSchema#"
  },

  "subject": { "@type": "ex:Payee" },

  "request": {
    "get": "/v1/payees/{payeeId}",
    "headers": { "X-Customer": "{session.customerId}", "X-Request-Id": "{new.uuid}" }
  },

  "node": {
    "@from": "$.data",
    "@id": "https://example.org/payee/{payeeId}",
    "@type": "ex:Payee",
    "ex:status": "$.status.code",
    "ex:enrolledOn": { "@value": "$.enrolled", "@type": "xsd:date", "@format": "MM/dd/yyyy" },
    "ex:method": {
      "@from": "$.methods[*]",
      "@id": "https://example.org/payee/{payeeId}/method/{$.id}",
      "@type": "ex:PaymentMethod",
      "ex:dailyLimit": { "@value": "$.dailyLimit", "@type": "xsd:decimal" },
      "ex:delivery": {
        "@value": "$.type",
        "@map": { "BANK": { "@id": "ex:BankDeposit" }, "CASH": { "@id": "ex:CashPickup" } }
      }
    }
  }
}
```

The format borrows JSON-LD's keywords, but a mapping is not a JSON-LD document.
A key it does not know is an error.

| Key | Holds |
|---|---|
| `version` | `1` |
| `@context` | Prefixes and terms that stand for IRIs. Nothing else of JSON-LD's contexts. |
| `subject` | Which subjects may be looked up |
| `request` | What to ask the API |
| `failure` | Where a response says that the request failed. Only for an API that says so in a 200. |
| `node` | What the response holds |

`fluree api schema` prints a JSON Schema for editors. Point a mapping at your
copy with a `$schema` key.

## Placeholders and paths

A string in a mapping is one of three things:

| Written | Is |
|---|---|
| `$.status.code` | A path: a value of the response |
| `Payee {payeeId}` or `ex:method/{$.id}` | Text with placeholders. `{name}` is an input, and `{$.path}` a value of the response. |
| `ACTIVE` | Text as it is |

A brace or a backslash that is not part of a placeholder is written `\{`, `\}`
or `\\`, which in a JSON file is `\\{` and so on. Text that starts as a path does
is written with `\$`: `"\\$"` is a dollar sign.

Paths are a small part of JSONPath: `$.name`, `$['any name']`, `$[0]` and
`$.items[*]`, which reads every element. There are no filters, slices or
scripts. A path is relative to the JSON object its node is built from, and `$`
alone is that object itself.

### Inputs

An input is a value the request needs. Its name says where it comes from:

| Written | Comes from |
|---|---|
| `{payeeId}`, used in the node's `@id` | The IRI of the subject being looked up |
| `{branch}`, used in `subject` | Another property of the subject, in the ledger |
| `{session.customerId}` | [The caller's session](api.md#values-from-the-callers-session), which the host of the query gives |
| `{new.uuid}`, `{new.now}` | Made for each call |

Every input from the subject must be used in the request. Otherwise the
response would be the same for every subject and would be credited to all of
them. This checks the mapping, not the API: if the API ignores the value, every
subject still gets the same response.

## `subject`

Every mapping says which subjects may be looked up. It is required, because
leaving it out by accident would be an access decision.

- `"any"`: any IRI that fits the node's `@id`. Use it when the API itself checks
  the caller, for example from a session value in the request.
- A shape, such as `{ "@type": "ex:Payee" }`: only a subject that matches it in
  the ledger, as the caller sees it. Use it when every caller shares one
  credential.

A shape has an `@type` and properties. A property's value is a term it must
have, a nested shape, or `"{name}"`, which takes the value as an input:

```json
"subject": {
  "@type": "ex:Transfer",
  "ex:account": { "ex:branchCode": "{branch}", "ex:accountNumber": "{account}" }
}
```

Each way the subject matches is one set of inputs, so a branch is never paired
with another account's number.

## `request`

| Key | Holds |
|---|---|
| `get` or `post` | The path, after the connection's base URL. It starts with `/` and has no query. |
| `query` | Query parameters. A list repeats the parameter. |
| `headers` | Headers |
| `body` | JSON for a `post`. Its strings may hold placeholders, at any depth. |
| `repeatable` | `true` if this `post` may be sent again after a failure |

A `post` must be a safe read: a query may send it more than once, or abandon it.

Values are escaped for the place they go in. Two are refused, since they would
ask for something else: an empty value anywhere, because many APIs read `?id=`
as no filter at all, and one that puts a `.` or `..` between the slashes of the
path, even escaped ones. In the path itself, a character a URL's path cannot hold
is percent-encoded, such as `%20`. A mapping cannot set `Authorization`, `Cookie` or the headers
that describe the message: credentials belong to the connection. `Accept` is
`application/json` unless the mapping or the connection sets it.

A header holds printable ASCII alone. A mapping that puts a subject's key in one
fails a query that reaches a key such as `José`, so use the path or the query
where keys can have such letters.

An API key in any other header, such as `X-Api-Key`, belongs there too. The
check cannot tell one from an ordinary value, and a mapping is a file that people
commit and share.

## `failure`

Some APIs answer 200 and put the error in the body. Read for its nodes, such a
response would say that there are none. Name the place where one reports a
failure, or a list of places:

```json
"failure": "$.fault"
```

If anything is there but `null`, `false`, `""`, `[]` or `{}`, the call has failed,
whatever else the response holds. The error names the place, and leaves out what
the API said. `fluree api test` shows it. A code that means success, such as `0`
or `"OK"`, counts as something, so name a field that only a failure has.

## `node`

| Key | Holds |
|---|---|
| `@from` | The path of the object the node is built from. With `[*]`, a node per element. Without it, the object of the node around it, or the whole response. |
| `@id` | The node's IRI, required: a prefixed name or IRI with placeholders, or the path of a whole IRI |
| `@type` | Its class, or a list of classes |
| anything else | A property |

A property is a prefixed name, a term of the `@context`, or an IRI in full. Its
value is one of:

| Value | Gives |
|---|---|
| `"$.status.code"` | The string at the path |
| `"$.tags[*]"` | A value for each element |
| `"Payee {payeeId}"`, `"fixed"` | Text |
| `{ "@value": …, … }` | A value with a datatype, language, date format or code list |
| `{ "@firstOf": […], … }` | The same, from the first of several fields that has one |
| `{ "@id": "ex:bank/{$.bankId}" }` | An edge to a node, by its IRI alone |
| `{ "@id": "ex:bank/{$.bankId}", "@sameAnswer": true }` | An edge to a node [described elsewhere in the same answer](#links-within-an-answer) |
| A node | An edge to that node, and the node's own triples |

A node is built from a JSON object. It may also be built from:

- **A string, number or boolean**, if the node reads it with `$`. For
  `["a", "b"]`, `{ "@from": "$.tags[*]", "@id": "ex:tag/{$}" }` makes two nodes.
- **An array that is itself an element read by `[*]`**, for rows such as
  `["m1", 3000.10]`. The node reads it by position: `$[0]`.

A nested node's `@id` may use the inputs. A `{$.path}` in it is always relative
to its own object, and nothing yet reads a value of the node around it. So a
child's own id has to be unique by itself. Order lines numbered 1, 2, 3 within
each order are not: `ex:line/{$.no}` makes one node of every order's line 1.

A node read with `[*]`, or nested in one that is, must have a `{$.path}` in its
`@id`, or a path for it. Otherwise all of them would be one node. A nested node
that reads nothing of the response, such as a fixed publisher, is one node, and
may have a fixed `@id`.

Put the inputs in a nested node's `@id` where you can, as in
`payee/{payeeId}/method/{$.id}`. Its IRI then says which request is about it, so
[a query can start from it](api.md#nested-nodes).

An input in an `@id` must be readable back from the IRI. Each placeholder must
end the IRI, or be followed by a character that a value always escapes, such as
`/`: `payee/{a}/{b}` works, and `payee/{a}-{b}` does not.

#### Links within an answer

An answer may name a node in one place and describe it in another, such as a
payee's default method among its methods:

```json
"ex:defaultMethod": { "@id": "https://example.org/payee/{payeeId}/method/{$.defaultId}" },
"ex:method": {
  "@from": "$.methods[*]",
  "@id": "https://example.org/payee/{payeeId}/method/{$.id}",
  "ex:dailyLimit": { "@value": "$.limit", "@type": "xsd:decimal" }
}
```

A query can go on from the link, in one block and for one request:
`?payee ex:defaultMethod ?m . ?m ex:dailyLimit ?limit`. Nothing more is needed
here. Both IRIs hold `{payeeId}`, so a method that the link names can only be in
the answer about this payee.

The IRI of an account or a bank often holds no input, and then any answer might be
the one that describes it. Add `"@sameAnswer": true` to the link when the API
always describes the node in the answer that names it. If it does not, the node
has no values, and nothing says so. Without the key, a query that goes on from
such a link is refused.

#### How a value is written in an IRI

A value keeps its letters and digits, whatever their script, and the punctuation
that a path segment can hold: `- . _ ~ ! $ & ' ( ) * + , ; = : @`. Everything
else is percent-encoded, including white space and invisible characters.

| Value | In the node's IRI | In the request's path |
|---|---|---|
| `José` | `José` | `Jos%C3%A9` |
| `ann@x.com` | `ann@x.com` | `ann%40x.com` |
| `A/B` | `A%2FB` | `A%2FB` |

The ledger's IRI for a subject must be written the same way. `payee/José` and
`payee/Jos%C3%A9` are two IRIs, and only the first is one this mapping makes. The
second gets no request and no values.

SQL and Iceberg sources [percent-encode every character outside
ASCII](r2rml.md#bound-subject-key-pushdown), so a key with such a letter has
another IRI there. All other keys are written alike.

### Values

| Key | Meaning |
|---|---|
| `@value` | A path, or text with placeholders |
| `@firstOf` | Two or more of those, in place of `@value`: the value is the first that is there |
| `@type` | The datatype, or `@id` for an IRI: `{ "@value": x, "@type": "@id" }` is `{ "@id": x }` |
| `@language` | The language tag |
| `@format` | How a date is written, when it is not ISO 8601 |
| `@map` | The term for each code |
| `@default` | The term for a code that is not in `@map`, or `null` for no value |

- **Without an `@type`, the value must be a JSON string.** A number or boolean
  needs one, so that a property's datatype does not depend on the response.
  `xsd:string` takes the text of either, and so do `@map` and text with
  placeholders.
- **Numbers are exact.** They are read from the response's own text, never
  through a float: `3000.10` stays `3000.10`.
- **`@firstOf`** passes over a field that is missing, `null` or `""`, and a code
  that `@default` gives no value. One that is there and does not fit its `@type`
  is an error. The last may be text, for when none is there:
  `{ "@firstOf": ["$.nickname", "$.name", "Unnamed"] }`. It takes one value, so no
  path of it may hold `[*]`.
- **`@format`** is for `xsd:date` and `xsd:dateTime`. It is `epoch-seconds`,
  `epoch-millis`, or a pattern of `yyyy`, `MM`, `M`, `MMM` (Mar), `MMMM`
  (March), `dd`, `d`, `HH`, `H`, `hh` or `h` with `a` (AM or PM), `mm`, `ss`,
  `SSS`, and a final `XXX` for an offset. Other letters go in single quotes.
  Text that is not written exactly that way is an error, not a guess.
- **The date of a time.** An `xsd:date` may be read from any of those that holds a
  time, and from an ISO 8601 one with `"@format": "iso-date-time"`. It is the date
  as written, in the time's own offset, and in UTC for an epoch:
  `2025-03-14T23:30:00-05:00` is March 14, though it is March 15 in UTC.
- **`@map`** entries are terms: text, `{ "@id": … }`, or `{ "@value": … }` with
  an `@type` or `@language`. All must be the same kind.

## What a response may leave out

| In the response | Result |
|---|---|
| A missing or `null` value | No triple |
| A missing or `null` value in a node's `@id` | No node. `fluree api test` counts them. |
| `null` where the root `@from` points, or a position past the end of a list, as in `$.data[0]` of `[]` | No nodes |
| Nothing where the root `@from` points | An error |
| An array where the path has no `[*]`, or an object where a value was expected | An error |
| `[]`, `false`, `""` or `0` where one node's object was expected | An error, since the node would otherwise be there |
| A value that does not fit its `@type` or `@format` | An error |
| A code missing from `@map`, with no `@default` | An error |

A response is read as the whole answer. When an API returns a list in pages, the
nodes of the page in the response are the only ones there are.

An error names the place in the response, such as `$.data.methods[2].type`, and
the kind of value found there. It leaves the value itself out. `fluree api test`
adds the code that an `@map` is missing, and what a `failure` holds.
