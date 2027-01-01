# Standards and Feature Flags

This document covers Fluree's compliance with standards and feature flags.

## Standards Compliance

### RDF 1.1

**Status:** Fully compliant

Fluree implements the W3C RDF 1.1 specification:
- RDF triples (subject-predicate-object)
- IRI identifiers
- Typed literals
- Language tags
- Blank nodes
- RDF datasets

**Deviation (ill-typed literals):** RDF 1.1 admits a literal whose lexical form is not in its datatype's lexical space, such as `"xyz"^^xsd:integer`, as a literal that denotes no value. Fluree stores typed values rather than lexical forms, so every transaction refuses one. Bulk import keeps one as text under its datatype. See [Text That Is Not a Value of Its Datatype](../concepts/datatypes.md#text-that-is-not-a-value-of-its-datatype).

**Deviation (a number is its value):** RDF 1.1 tells literals apart by lexical form, so `"01"^^xsd:integer`, `"+1"^^xsd:integer` and `"1"^^xsd:integer` are three terms with one value, as are `"1.50"^^xsd:decimal` and `"1.5"^^xsd:decimal`. Fluree stores a number as its value, so each of these is one term. It reads back in canonical form: `1`, `1.5`, and `100` for `100.00`. An `xsd:float` is a single-precision value, so `"0.1234567890123"^^xsd:float` and `"0.12345679"^^xsd:float` are one term, which reads back as `1.2345679E-1`. A double or float `-0.0` is stored as `0.0`: XSD 1.1 counts negative and positive zero as two values that compare equal, and Fluree counts them as one. `DISTINCT`, `GROUP BY`, `sameTerm` and `STR()` all see one term. This applies to a write on every surface and to a query constant. A value a query computes keeps the scale its arithmetic gives: the sum of `1.5` and `1.5` is `3.0`. A number a graph source reads from a table keeps the table's form: a decimal its column's scale, and a double its `-0.0` (see [SQL graph sources](../graph-sources/sql.md)). W3C tests that tell such terms apart are registered as not supported, among them `grouping/group01` and the RDF 1.1 Turtle tests with numeric lexical forms.

**Specification:** https://www.w3.org/TR/rdf11-concepts/

### RDF 1.2

**Status:** Partial support (edge annotations / reification)

Fluree implements the RDF 1.2 reification model used for edge annotations:
- `rdf:reifies` with triple terms (`<<( s p o )>>`) as the reified object
- Reifiers identified by IRI, blank node, or variable
- Triple terms as values under any predicate, on every write surface

Fluree also exposes a non-standard extension that reads commit metadata off a
quoted triple (`<< s p o >> f:t ?t`, `f:op ?op`) for transaction-time and
assert/retract introspection.

Turtle 1.2 annotation syntax is accepted on ingest — `{| ... |}` annotation
tails, the `~` reifier, `<< s p o >>` reified triples and
`r rdf:reifies <<( s p o )>>` — on every Turtle write path (insert, upsert,
import, graph sync over the CLI or `/sync`), inside TriG `GRAPH { }` blocks, and in N-Triples and
N-Quads files. As in RDF 1.2, only the annotation syntax asserts the triple;
`<< s p o >>` and `rdf:reifies <<( s p o )>>` reify it without asserting it.
The `VERSION "1.2"` / `@version`
directive and `--ltr` / `--rtl` base-direction language tags are accepted.
The vendored W3C RDF 1.1 and RDF 1.2 Turtle, N-Triples, N-Quads, TriG and
RDF/XML suites run in CI (`testsuite-sparql/tests/w3c_rdf.rs`), with known gaps in the
skip register.

Not yet supported:
- Annotation-of-annotation (a `{| ... |}` or `<< ... >>` inside an annotation body)

See [Edge annotations](../concepts/edge-annotations.md).

Base-direction language tags (`"text"@en--ltr`) parse and round-trip, but are
stored as a single `rdf:langString` whose language is the whole `en--ltr`
string, rather than as `rdf:dirLangString` with a separate direction. Nothing
is dropped, but `LANG()` returns `en--ltr`, so `LANG(?x) = "en"` does not
match it (`langMatches(LANG(?x), "en")` does). JSON-LD reads a value object's `@direction` into that tag
(`{"@value": "text", "@language": "en", "@direction": "ltr"}` is
`"text"@en--ltr`, in a transaction, a query or `fluree.parse`) and writes the
tag back as `@language` and `@direction`. A `@direction` with no language is
dropped. Bare strings take their direction from the property's term definition
or the context default. A null direction clears the default. Explicit value
objects take their own language and direction. Older versions discarded
context-derived directions at write time. Restoring them requires the original
source document because the stored tag contains only the language. Queries are affected too: see [A context's `@language` and `@direction` narrow a JSON-LD `where` string](#a-contexts-language-and-direction-narrow-a-json-ld-where-string-breaking).

**Specification:** https://www.w3.org/TR/rdf12-concepts/

### JSON-LD 1.1

**Status:** Compliant, with the deviations listed below; the other gaps the W3C suite reports are tracked in #2395

Fluree supports JSON-LD 1.1:
- @context for namespace mappings
- @id for resource identification
- @type for type specification
- @graph for multiple entities, and named graph objects (an object whose `@id` names the graph and whose `@graph` holds its nodes)
- @reverse, @included and @nest
- @value and @type for literals
- @language for language tags. A context can alias `@value`, `@language` and `@direction`, so `{"text": "bonjour", "lang": "fr"}` denotes `"bonjour"@fr` under `{"text": "@value", "lang": "@language"}`.
- Term definitions that coerce values with `@type` (`@id`, `@vocab`, `@json` or a datatype) or set `@language` (`null` included), and terms defined as `null`, whose properties are dropped. A term's `@type` and `@language`, and the default `@language`, apply to a bare value; a value object (`{"@value": ...}`) takes only its own
- A term with `"@type": "@none"` preserves native JSON numbers, booleans and strings. A bare string still takes the applicable language and direction.
- `@container` values `@list`, `@set`, `@language` and `@index`
- Nested objects
- Arrays
- @json literals, stored in the canonical form the Object-to-RDF transformation requires (RFC 8785). Integers past 2^53 are kept exact rather than rounded through a double

**Bulk import and transactions read some JSON-LD differently.** [Bulk import](../cli/create.md) and [`rdf::parse`](rdf-documents.md) read a blank-node `@type` (`"@type": "_:t"`) as a blank node; a JSON-LD transaction (insert, upsert) reads `_:t` as an IRI. Bulk import refuses a node with its own `@graph`, whether it names a graph or selects one; load named graphs as TriG or N-Quads.

**Numbers are typed by value (JSON-LD 1.1 API § 8.2.2).** A number is an `xsd:double` when it has a fractional part or is 10^21 or more, and an `xsd:integer` otherwise, so `1.0` and `1e3` are the integers `1` and `1000`. A transaction, a bulk import, a query's `values` and patterns, and [`rdf::parse`](rdf-documents.md) all read a number that way. For the double `1.0`, give the value its type: `{"@value": 1.0, "@type": "xsd:double"}`, or a term whose `@type` is `xsd:double`. See [the change in 5.0](#a-json-ld-number-is-typed-by-its-value-breaking).

Fluree extension: a node's own `"@graph": "<graph IRI>"` writes the node, and every node nested in it, to that graph (`"default"` and `"config"` name the default graph and the ledger's config graph). `@index` is accepted and ignored.

Deviations from the JSON-LD 1.1 expansion algorithm:
- **Plain names, by design.** A key the context maps to no IRI is stored as written, as a plain name, where the algorithm drops it. A `@type` resolves as the algorithm resolves it: against `@vocab`, and otherwise against the base, as an `@id` does; with neither, it is a plain name too. So with no `@vocab` and no `@base`, `{"@type": "Person", "name": "Ann"}` writes the class `Person` and the property `name`. Fluree keeps plain names because Cypher reads and writes the same ones (as a Cypher import does by default), so a JSON-LD write and a Cypher query meet on one ledger. A term defined only in a property-scoped context, used outside it, is a plain name the same way. Transactions can reject these names with `opts.rejectUnmappedTerms`. By default a misspelled key is stored under its misspelling; a SHACL shape with `sh:closed` refuses properties a class does not declare.
- A string starting with `?` is a variable, not a relative IRI reference, as a key, an `@id` or a `@type` (see [Relative IRIs](../concepts/iri-and-context.md#relative-iris)).
- Other `@`-keywords on a node object are refused, by a transaction and by a bulk import alike, where the algorithm drops them with a warning. So is a key starting with `@` inside `@reverse`, and a string in keyword form that names a node (`{"@id": "@ignoreMe"}`, a value a term coerces to an `@id`, or a node's `@type`), which the algorithm ignores. A refusal names the key or the value, so the document can drop it or rename it.
- A node with several types applies their scoped contexts in the order written rather than in lexicographic order. `@propagate` is honored on a type's scoped context only.
- By default a string `@context` sets the vocabulary, with a `/` added unless it ends in `/` or `#`. For example, `"@context": "https://schema.org"` reads bare terms as schema.org IRIs. With `opts.rejectUnmappedTerms` a transaction rejects string contexts, including those in arrays and scoped definitions. Use an explicit `{"@vocab": "https://schema.org/"}` or inline term definitions. All modes reject `@import`.
- `@container` values `@id`, `@type` and `@graph` are refused. A property-valued `@index` is refused where an index map uses it.
- A string `@value` on a value object typed `@json` is read as a serialized JSON document: `{"@value": "{\"a\": 1}", "@type": "@json"}` is the object, not a string. A string under a term typed `@json` is the JSON string itself.
- A top-level object with an `@graph`, other properties and no `@id` is a transaction envelope: the other properties are the commit's metadata (see [Commit metadata](../transactions/overview.md#commit-metadata)). JSON-LD reads it as a node whose `@graph` is a graph named by a blank node.
- There is no JSON-LD 1.0 processing mode: every document is read as JSON-LD 1.1.
- The `rdfDirection` option of JSON-LD's conversion to RDF is not offered: a `@direction` is kept in the language tag (see base-direction tags above).

The W3C json-ld-api expand and toRdf suites run in CI. `testsuite-jsonld/tests/registers/mod.rs` lists each test Fluree fails, with its cause: one of the deviations above, or an open issue (see [the JSON-LD compliance suite](../contributing/jsonld-compliance.md)).

**Specification:** https://www.w3.org/TR/json-ld11/

### SPARQL 1.1 Query

**Status:** In progress toward full compliance

Supported SPARQL features:
- SELECT queries
- CONSTRUCT queries
- ASK queries
- DESCRIBE queries
- FROM and FROM NAMED clauses
- GRAPH patterns
- OPTIONAL patterns
- UNION patterns
- FILTER expressions
- BIND expressions
- Aggregations (COUNT, SUM, AVG, MIN, MAX, SAMPLE, GROUP_CONCAT) with DISTINCT modifier
- GROUP BY (variables and expressions, including bare built-in calls like `GROUP BY DATATYPE(?v)`)
- ORDER BY
- LIMIT and OFFSET
- Subqueries (evaluated independently — an inner `ORDER BY`/`LIMIT`/`OFFSET` scopes the sub-SELECT before it joins the enclosing pattern, per SPARQL 1.1 §18.2; there are no correlated/LATERAL sub-SELECTs)
- Blank-node property lists (`[ :p ?o ]`) in subject and object position
- Property paths (`+`, `*`, `?`, `^`, `|`, `/`, `!` negated sets, and transitive over a sequence including inverse steps `(^a/b)+`; see [SPARQL docs](../query/sparql.md#property-paths))
- MINUS, VALUES, and FILTER EXISTS / NOT EXISTS
- SERVICE against local ledgers (`fluree:ledger:<name>`); remote HTTP endpoints are not supported
- Result formats: SELECT/ASK as SPARQL-results JSON or XML, CSV or TSV; CONSTRUCT/DESCRIBE as JSON-LD, Turtle, N-Triples, RDF/XML, TriG or N-Quads (see [SPARQL output negotiation](../api/endpoints.md#post-queryledger))
- `GRAPH` blocks in a CONSTRUCT template, writing into named graphs (an extension, as in Apache Jena ARQ; see [CONSTRUCT](../query/construct.md#named-graphs-in-the-template))

**Aggregate result types:** COUNT and SUM of integers return `xsd:integer` (per W3C spec), not `xsd:long`. SUM of mixed types and AVG return `xsd:double`.

**Empty-group aggregates:** Over an implicit single group (no `GROUP BY`) whose pattern matches nothing, `COUNT`, `SUM`, and `AVG` return their identity `"0"^^xsd:integer` (SPARQL 1.1 §18.5.1); `MIN`, `MAX`, and `SAMPLE` have no identity element and return unbound. A query *with* `GROUP BY` over an empty pattern returns zero rows.

**Grouped queries:** A query groups when it has a `GROUP BY` or an aggregate anywhere in SELECT, HAVING or ORDER BY (§18.2.4.1). Its SELECT expressions are evaluated once per group, in SELECT order (§18.2.4.4), after HAVING unless HAVING reads them (below), and `SELECT *` projects its GROUP BY keys. In HAVING and ORDER BY, a variable that is neither a key nor aggregated means `SAMPLE(?v)` (§18.2.4.1); HAVING without grouping filters the solutions (§18.2.4.2). ASK and CONSTRUCT group the same way: ASK is true when some group passes HAVING, and CONSTRUCT instantiates its template once per group, where a template variable that is not a GROUP BY key is unbound and the triples that read it are skipped (DESCRIBE refuses GROUP BY and HAVING). Two shapes are rejected rather than evaluated literally: a projected variable that is neither a GROUP BY key nor aggregated (§11.4, including when the only aggregate is in HAVING or ORDER BY), and an aggregate over an alias of the same SELECT clause, which the spec would evaluate as unbound (`COUNT` = 0 for every group).

**HAVING reads SELECT aliases (extension of §18.2.4):** In a grouped query, HAVING can read an alias of the same SELECT clause, whether the alias names an aggregate (`(COUNT(?e) AS ?n) … HAVING (?n > 1)`) or an expression (`(COUNT(?e) + 0 AS ?n)`, `(IF(?a = "Net", "network", "other") AS ?seg) … HAVING (?seg = "network")`). The expressions HAVING reads, and the aliases they read in turn, are evaluated before HAVING; the others after it. Each is evaluated once per group either way, so HAVING tests the value the query returns, even for `RAND()` or `STRUUID()`. SPARQL 1.1 evaluates every SELECT expression after HAVING, so there such an alias is unbound and the HAVING condition fails. Many SPARQL engines make the same extension, and the W3C aggregate tests always repeat the aggregate in HAVING, so they pin neither reading. For a query that behaves the same everywhere, repeat the aggregate or expression in HAVING instead of reading its alias. JSON-LD `having` and Cypher `WITH … WHERE` follow the same rule.

**Trailing VALUES in a grouped query (deviation from §18.2.4.3):** A `VALUES` block after the WHERE clause, at the top level of any query form or in a sub-SELECT, is joined with the WHERE solutions before grouping, so it restricts what the aggregates count: `SELECT ?a (COUNT(?e) AS ?n) WHERE { ?e ex:area ?a } GROUP BY ?a VALUES ?e { ex:e1 }` counts `ex:e1` alone. The spec joins it after HAVING instead, pairing each group row with each VALUES row. The expressions the level evaluates before grouping (an aggregate's input expression, a `GROUP BY` expression, and the SELECT expressions placed before grouping: all of them in a query that does not group) run after the join, so they read the VALUES variables: `SELECT (SUM(?n * ?v) AS ?s) WHERE { ?e ex:n ?n } VALUES ?v { 2 }` doubles the sum, at the top level as in a sub-SELECT. HAVING still reads a VALUES variable as unbound, as it would in the spec's order, unless the WHERE binds it or it is a GROUP BY key. For queries that behave the same on any SPARQL processor, put the `VALUES` block inside the WHERE clause to restrict the aggregates' input, or move the grouped query into a sub-SELECT and put the `VALUES` block after the outer WHERE to join it with the grouped rows.

**FILTER string comparisons are term-exact:** `FILTER(?o = "a")`, and `<`, `<=`, `>`, `>=` against a plain-string constant, compare the `xsd:string` term `"a"` (§17.4.1.7, §17.3). A language-tagged `"a"@en` is not equal to it, and a literal of another datatype (`"a"^^ex:T`, `"a"^^xsd:anyURI`) is a type error, which excludes the row, as it does for `!=`. `=` never equates a plain string with a date or other temporal value, while `<`, `<=`, `>` and `>=` order a plain string against one by reading it as a value of that type, so `FILTER(?d >= "2026-01-01")` over `xsd:date` values still works, and so does `FILTER(?d < "2026-02-01"^^xsd:date)` over a plain string stored as `"2026-01-01"`. A language-tagged or custom-typed literal is never read as a temporal. `@fulltext` and `rdf:JSON` values are datatypes of their own too: `=` and `<` against a string exclude them, while the string functions (`CONTAINS`, `REGEX`, `STRSTARTS`, `SUBSTR`, `STRLEN`, `CONCAT`, …) read them as text. JSON-LD filters and Cypher `WHERE` follow the same rules. To compare the text whatever the tag, use `STR(?o) = "a"`; to match one tag, compare with `"a"@en`. A bare JSON string as a constant object in a JSON-LD `where` clause keeps its lenient matching; see [Datatypes](../concepts/datatypes.md).

**Expression error semantics:** A *dynamic value* error in a `SELECT`/`BIND`/`ORDER BY` expression (e.g. arithmetic on incompatible operand types) leaves that variable unbound for the solution and the query still returns the remaining rows (SPARQL 1.1 §18.5 `Extend`); the same error in a `FILTER` eliminates the solution (§17.2). *Structural* errors — a built-in called with the wrong arity — describe a malformed query and are reported as a query error. (Transactions evaluate their `WHERE` clause in strict mode, so a computed value error fails the transaction rather than silently writing an unbound value.) `STRDT` takes any IRI as its datatype, including one in a namespace the ledger has not seen; a datatype that cannot be an IRI (a number, or a string holding a space or another character no IRI holds) is a type error, which leaves the value unbound in a query and fails a transaction.

**Timezone offsets are not supported (deviation from §17.4.5.5-9 and from lexical round-tripping):** Every temporal value is canonicalized the moment it is parsed, and the source offset is retained nowhere — not in novelty, not in the commit log, not in the index. An `xsd:dateTime` is a UTC instant: the offset is *applied*, so `"2010-12-21T15:38:02-08:00"` is stored, compared, and rendered as `"2010-12-21T23:38:02Z"`, and a lexical form with no offset is read as UTC. An `xsd:date`, `xsd:time`, or gYear-family value carries no designator at all: the offset is validated and then *discarded, not applied* — `"2026-01-01+05:00"` is `"2026-01-01"` and `"17:00:00-06:00"` is `"17:00:00"`, because applying it would move a calendar day, and the index has only ever stored the day / the wall clock. Consequences a caller will see: `STR()` and every result format return the canonical form, not the lexical written (`…T09:00:00+01:00` reads back as `…T08:00:00Z`; `2001-01-01Z` as `2001-01-01`; fractional seconds lose trailing zeros); the calendar accessors read UTC components, so `HOURS("…T15:38:02-08:00")` is `23`; `TZ` is always `"Z"` and `TIMEZONE` always `"PT0S"`; and two lexicals that canonicalize alike are one value for `=`, `DISTINCT`, and `GROUP BY`. Six W3C tests that assert the source offset or lexical are registered as not-supported: `functions/tz-01`, `functions/timezone-01`, `functions/hours-01`, and `open-world/date-2`, `date-3`, `date-4`.

Why: before this, a parsed value kept its offset and source lexical while it sat in novelty and lost both once indexed (the binary index stores an instant for `dateTime`, and days / microseconds-since-midnight for `date` / `time`, with no room for an offset). So every consumer that read either — comparison, equality, hashing, arithmetic, the accessors, `TZ`, rendering — answered one thing before a background reindex and another after: the same query over unchanged data returning a different result, with no write behind it and no way for a caller to predict which they would get. Those six tests passed only because the conformance harness never reindexes. Preserving the offset instead does not fit: an `ObjKey` is a `u64` already spending 59 bits on a microsecond-range instant, an arena handle would destroy the inline key ordering that dateTime range pushdown depends on, and a sidecar would keep the offset for a value the caller can render in whichever zone they want. Discarding it at the door is what makes there be exactly one representation. **Ordering, comparison and range queries are unchanged for `dateTime`** — they always used the normalized instant. Applications that need a wall-clock offset should store it as its own property.

**Fractional seconds past the microsecond are not kept (deviation from XSD's arbitrary precision):** an `xsd:dateTime` or `xsd:time` keeps six fractional digits, and digits past them are dropped the moment the value is parsed, in a write and in a query alike: `"2010-12-21T15:38:02.123456789Z"` is `"2010-12-21T15:38:02.123456Z"`. So two lexicals that differ only past the microsecond are one value for `=`, `DISTINCT`, `GROUP BY` and `ORDER BY`, and `SECONDS` returns at most six fractional digits. A query constant is held to the microsecond like every value, so it compares as the value written with it, for equality and for ordering alike: `FILTER(?t >= "2020-01-01T00:00:00.123456789Z"^^xsd:dateTime)` finds a value written with that lexical, `<` the same constant does not, and exactly one of `<`, `=` and `>` holds between a stored value and a constant. That holds for a typed literal and a cast in SPARQL, a Cypher `datetime()`/`time()` constant, and a constant bound first through `VALUES` or `BIND`, which all answer alike. A plain string compared with a temporal value (the JSON-LD filter form) is ordered as the temporal it reads as, held to the microsecond the same way. Exactly one of `<`, `=` and `>` holds for typed temporal operands only: a plain string is not value-equal to a temporal, as on earlier versions, so a string that orders equal to one satisfies `<=` and `>=` but need not satisfy `=`. Why: the commit log writes six digits and the index keys microseconds, so a value held with more matched itself only until the ledger was reloaded or indexed, and then stopped: a `DELETE DATA` naming it as written committed nothing after a restart, and a constant written past the microsecond never equalled a stored value. Dropping the digits where the value is read makes the value written the value stored. Applications that need more precision should store it as its own property.

**Date/time arithmetic (extension beyond §17.3):** The operator mapping table maps `-` only over numeric operands, so `?d1 - ?d2` on two temporal values is a type error under the published spec — and, per the expression-error rule above, that surfaces as an unbound variable rather than a failure. Fluree instead implements the XPath operators [SEP-0002](https://github.com/w3c/sparql-dev/blob/main/SEP/SEP-0002/sep-0002.md) specifies: the three *differences* (`dateTime`/`date`/`time` minus its own kind) yield a signed `xsd:dayTimeDuration`, and the *shifts* (`± xsd:dayTimeDuration` or `± xsd:yearMonthDuration`, plus duration ± duration within one family) yield the left operand's kind. Shifting is calendar-aware: month arithmetic clamps to the end of the month (`2026-01-31 + P1M` = `2026-02-28`), `xsd:time` wraps within its day, and `xsd:date ± dayTimeDuration` keeps only the date part. This matches SEP-0002's XPath semantics for every `xsd:dateTime` operand and for `xsd:date`/`xsd:time` operands written without an offset (see the next paragraph for the rest), but queries using it are **not portable** to a processor implementing only the published spec.

**Arithmetic over offset-carrying `xsd:date` / `xsd:time` operands (deviation from XPath):** follows from the paragraph above. XPath anchors each such operand in its own timezone; Fluree has already discarded it, so `"2026-01-01+05:00" - "2026-01-01Z"` is `PT0S` where XPath says `-PT5H`, and XPath's own `op:subtract-times` example `"17:00:00-06:00" - "08:00:00+09:00"` answers `PT9H` rather than `P1D`. `xsd:dateTime` arithmetic matches XPath exactly, since the instant is the value. Pinned across both storage lanes by `it_temporal_lane_stability`.

**Lists are read as their members (deviation from RDF's list structure):** A list written as `( … )` or `{"@list": [...]}` is stored in order under the subject and property that hold it, and SPARQL reads its members as values of that property, as JSON-LD does. Its `rdf:first`/`rdf:rest` cells are not triples a query can match, so a `( ?x ?y )` pattern finds nothing for it (W3C tests `list-2` to `list-4`). The exceptions are `ex:items/rdf:rest*/rdf:first`, which reaches each member, and a `( … )` in a `DELETE WHERE`, which matches a list whole. The Graph Store `GET`, `fluree export` and the JSON-LD crawl return each list whole and in order, and so do a CONSTRUCT whose template repeats the WHERE triple that read the list, and DESCRIBE. See [Lists](../query/sparql.md#lists).

**Dataset clauses (§13.2):** A `FROM` / `FROM NAMED` clause defines the query's dataset exhaustively — the default graph is the union of the `FROM` clauses, and `GRAPH ?g` ranges over exactly the `FROM NAMED` graphs. `FROM NAMED` with no `FROM` therefore gives an **empty default graph**. **Changed in 4.1.4:** the HTTP endpoints now implement this; earlier releases substituted a ledger's default graph, and separately enumerated the ledger alias as an extra named graph, which duplicated every `GRAPH ?g` solution. The embedded Rust API was already conformant, so this removes a divergence between surfaces rather than introducing one. The change covers all four HTTP query surfaces — ledger-scoped and connection-scoped `/query`, plus both streaming routes — and the JSON-LD `fromNamed` form follows the identical semantics, so byte-equivalent SPARQL and JSON-LD queries return the same result. A query with no dataset clause keeps its existing behavior. Requests that name only named graphs while also carrying patterns outside `GRAPH { ... }` / `["graph", ...]` receive an `x-fdb-warning` response header. See [Datasets and named graphs](../concepts/datasets-and-named-graphs.md#http-endpoints-and-default-graph-behavior).

**`x-fdb-warning` is a permanent advisory, not a migration aid.** It has no sunset and no opt-out. It describes a query *shape* whose §13.2 semantics are perennially surprising — naming only named graphs and then matching outside them — so it fires on every query surface wherever that shape appears, including the connection-scoped route where §13.2 was already in force before 4.1.4 and no behavior changed. It is named `warning` rather than `deprecation` deliberately: nothing it points at is going away. The response body and status are unaffected — the status is always the one the request earned on its own — so clients should treat the header as informational and must not key error handling on its presence.

**Graph selectors in dataset source objects (4.1.4):** A source object may narrow a source from a whole ledger to one named graph inside it. The selector is now accepted as either `graph` or `@graph` in **both** object forms — `fromNamed` entries and `from` / `to` source objects. Earlier releases read only `@graph` in `fromNamed` and only `graph` in `from`, and silently ignored the other spelling, so a source written with the wrong key resolved to the entire ledger and returned a wider result set with a `200` rather than an error. Queries that were relying on that silent widening will now see only the graph they named.

**W3C Compliance Testing:** Fluree runs the official W3C SPARQL test suite via the `testsuite-sparql` crate. The suite automatically discovers and runs 700+ test cases from W3C manifest files. See the [compliance test guide](../contributing/sparql-compliance.md) for details.

**Specification:** https://www.w3.org/TR/sparql11-query/

### SPARQL 1.1 Update

**Status:** Supported, except remote `LOAD`

Supported:
- INSERT DATA and DELETE DATA, including `GRAPH <iri> { ... }` blocks
- DELETE WHERE, including `GRAPH <iri>` and `GRAPH ?g` blocks
- DELETE/INSERT WHERE, including the `DELETE { } WHERE { }` and
  `INSERT { } WHERE { }` short forms, `WITH` / `USING` / `USING NAMED`, and
  `GRAPH <iri>` or `GRAPH ?g` blocks in templates
- Graph management: CLEAR and DROP (`GRAPH <iri>`, `DEFAULT`, `NAMED`, `ALL`),
  CREATE, ADD, COPY and MOVE, each with `SILENT`
- Several operations in one request, separated by `;`: they run in order, each
  seeing the previous one's changes, and commit as one transaction

Differences from the specification:
- Remote `LOAD` is not supported; `LOAD SILENT` is accepted as a no-op
- `DROP` takes the graph's history with it: a query as of an earlier `t` that
  names the graph is refused. `MOVE` drops its source the same way. Only an
  identity without a restricting policy may drop. The commits keep the
  dropped facts, so a branch from before the drop has them
- `CREATE` registers the graph without making it visible until it holds a
  triple, so `CREATE` of an existing graph is not an error, and `CLEAR` of a
  graph that does not exist is not an error either
- The reserved `#config` and `#txn-meta` graphs cannot be the target of graph
  management operations
- A list is written and deleted through its members: deleting a value deletes
  every entry of a list that holds it, and a `( … )` in `DELETE WHERE` deletes
  the lists that are it, whole ([Writing lists](../query/sparql.md#writing-lists))
- Inserting a list a subject and property already hold, the same members in
  the same order, restates it rather than adding a second list there
- `ADD` of a list the destination already holds restates it, and so does
  `ADD` of the same list again beside another list there

See [SPARQL UPDATE](../query/sparql.md#sparql-update-restrictions). JSON-LD
transactions remain available as an alternative write surface.

**Specification:** https://www.w3.org/TR/sparql11-update/

### SPARQL 1.1 Graph Store HTTP Protocol

**Status:** Supported, indirect graph identification

`GET`, `HEAD`, `PUT`, `POST` and `DELETE` on `/v1/fluree/data/{ledger}` with
`?graph={iri}` or `?default`. `PUT` commits only the difference from the
graph's current contents. `DELETE` of a named graph is `DROP GRAPH`, which
takes its history; of the default graph, `CLEAR DEFAULT`, which keeps it. `GET` returns JSON-LD, Turtle, N-Triples or RDF/XML.
Direct graph identification (the request URL as the graph IRI)
is not supported. See [Graph Store Protocol](../api/graph-store.md).

**Specification:** https://www.w3.org/TR/sparql11-http-rdf-update/

### SPARQL Service Description

**Status:** Supported

A `GET` on `/v1/fluree/query` or `/v1/fluree/query/{ledger}` with no `query`
parameter returns a description of the endpoint in JSON-LD, Turtle, N-Triples
or RDF/XML, chosen by `Accept`. It names the endpoint, the SPARQL query
language (`sd:SPARQLQuery` at versions 1.0 through 1.2, and `sd:SPARQL11Query`
for older clients), the result formats, and simple entailment, plus
`sd:UnionDefaultGraph` on a ledger whose
[union default graph](../concepts/datasets-and-named-graphs.md#union-default-graph)
is on. See [Service description](../api/endpoints.md#service-description).

**Specification:** https://www.w3.org/TR/sparql11-service-description/ and the
SPARQL 1.2 Service Description draft

### SPARQL 1.2

**Status:** Partial support (annotations)

Supported query and update annotation syntax:
- Anonymous annotation blocks: `?s ?p ?o {| ?ap ?av |}`
- Named reifiers: `?s ?p ?o ~ ?r {| ... |}` (IRI, blank-node, or variable reifier)
- `rdf:reifies` form with `<<( s p o )>>` triple terms
- Annotations in `INSERT DATA` / `DELETE DATA`
- Annotations in `CONSTRUCT` templates (`~ ?r`, `{| ... |}`, `<< s p o >>` reified triples and
  `?r rdf:reifies <<( s p o )>>`),
  written by every result format

Also supported: triple terms as values, nested ones included, in patterns, `VALUES`,
`INSERT DATA` / `DELETE DATA` / `DELETE WHERE` and templates; value equality (`=`) on
triple terms; and the triple-term functions `TRIPLE()`, `SUBJECT()`, `PREDICATE()`,
`OBJECT()` and `isTRIPLE()`.

Not yet supported:
- Nested annotations (annotation-of-annotation)

**Specification:** https://www.w3.org/TR/sparql12-query/

### Turtle

**Status:** Fully supported

Fluree parses Turtle 1.1:
- @prefix declarations
- Base IRIs
- Abbreviated syntax (a, ;, ,)
- Literals with datatypes and language tags
- Collections
- Blank nodes

Resource limits: recursive constructs (property lists, collections, reified
triples) may nest at most 128 levels deep, and a single parse accepts at most
4 GiB of input; either limit produces a clean parse error.

**Specification:** https://www.w3.org/TR/turtle/

### JSON Web Signature (JWS)

**Status:** Partial (EdDSA only)

Supported algorithms:
- EdDSA (Ed25519) - **Only supported algorithm**

Not yet supported:
- ES256, ES384, ES512 (ECDSA)
- RS256 (RSA)
- HS256, HS384, HS512 (HMAC)

**Specification:** RFC 7515

**Note:** Requires the `credential` feature flag.

### Verifiable Credentials

**Status:** Planned (not yet implemented)

The credential module currently supports JWS verification only. Full VC support
(proof verification, JSON-LD canonicalization) is planned but not yet available.

**Specification:** https://www.w3.org/TR/vc-data-model/

### Decentralized Identifiers (DIDs)

**Status:** Partial support

Supported DID methods:
- did:key (Ed25519 keys only)

Not yet supported:
- did:web
- did:ion
- did:ethr

**Specification:** https://www.w3.org/TR/did-core/

**Note:** Requires the `credential` feature flag.

## Compile-Time Feature Flags (Cargo)

These features are controlled at compile time via Cargo:

### `fluree-db-api` Features

| Feature | Default | Description |
|---------|---------|-------------|
| `native` | Yes | File storage support |
| `aws` | No | AWS-backed storage support (S3, storage-backed nameservice). Enables `FlureeBuilder::s3()` and S3-based JSON-LD configs. |
| `credential` | No | DID/JWS/VerifiableCredential support for signed queries/transactions. Pulls in crypto dependencies (`ed25519-dalek`, `bs58`). |
| `iceberg` | No | Apache Iceberg/R2RML graph source support |
| `shacl` | No | SHACL constraint validation (requires fluree-db-transact + fluree-db-shacl). Default in server/CLI. |
| `graphql` | No | GraphQL endpoint over a schema derived from ledger data and SHACL shapes. Implies `shacl` (tier 2 reads shapes); pulls in `async-graphql`. Default in server/CLI. |
| `sql` | No | SQL graph sources (R2RML over a Trino-protocol endpoint). Implies `iceberg` |
| `delta` | No | Delta Lake graph sources (R2RML over Delta tables). Implies `iceberg` |
| `vector` | No | Embedded vector similarity search (HNSW indexes via usearch) |
| `ipfs` | No | IPFS-backed storage via Kubo HTTP RPC |
| `search-remote-client` | No | HTTP client for remote BM25 and vector search services |
| `residency` | No | Leaf-residency instrumentation for the query and index crates |
| `aws-testcontainers` | No | Opt-in LocalStack-backed S3/DynamoDB tests (auto-start via testcontainers) |
| `full` | No | Convenience bundle: `native`, `credential`, `iceberg`, `sql`, `shacl`, `ipfs`, `graphql` |

Example:
```toml
[dependencies]
fluree-db-api = { path = "../fluree-db-api", features = ["native", "credential"] }
```

### `fluree-db-server` Features

| Feature | Default | Description |
|---------|---------|-------------|
| `native` | Yes | File storage support (forwards to `fluree-db-api/native`) |
| `credential` | Yes | Signed request verification (forwards to `fluree-db-api/credential`) |
| `shacl` | Yes | SHACL constraint validation (forwards to `fluree-db-api/shacl`) |
| `iceberg` | Yes | Apache Iceberg/R2RML graph source support (forwards to `fluree-db-api/iceberg`) |
| `sql` | Yes | SQL graph sources over a Trino-protocol endpoint (forwards to `fluree-db-api/sql`) |
| `delta` | Yes | Delta Lake graph sources (forwards to `fluree-db-api/delta`) |
| `graphql` | Yes | GraphQL endpoints (forwards to `fluree-db-api/graphql`) |
| `bolt` | Yes | Bolt protocol listener for Neo4j drivers; binds only when `bolt_listen_addr` is configured |
| `aws` | No | AWS S3 storage + DynamoDB nameservice (forwards to `fluree-db-api/aws`) |
| `oidc` | No | OIDC JWT verification via JWKS (RS256 tokens from external IdPs) |
| `raft` | No | Raft-replicated clusters (see [Raft clusters](../operations/raft-clusters.md)) |
| `mimalloc` | No | mimalloc as the global allocator |
| `swagger-ui` | No | Swagger UI endpoint |
| `otel` | No | OpenTelemetry tracing |

To build the server without credential support (faster compile):
```bash
cargo build -p fluree-db-server --no-default-features --features native
```

## Runtime Behavior

Reasoning, SPARQL property paths, and GeoSPARQL functions are always
available in any build that links the corresponding crate features (see
the build-time feature tables above). They are not gated behind a runtime
flag.

Reasoning is opted into per query (via the `reasoning` parameter or the
SPARQL `PRAGMA reasoning` directive) or per ledger (via
`f:reasoningDefaults` in the ledger configuration graph). See
[Query-time reasoning](../query/reasoning.md) and
[Setting groups](../ledger-config/setting-groups.md).

## API Versioning

Current API version: v1. Every HTTP endpoint is under `/v1/fluree/`.

### Behavior changes

Changes within v1 that a client may need to account for.

#### `fluree doc` reads with fluree-doc-parse 1.1.0 and re-ingests every document once

The first `fluree doc ingest` after the upgrade re-parses every document, re-embeds every chunk and re-extracts the chunks whose text changed. With a hosted embedding or extraction model, that run is billed like a first ingest. Ledgers nobody re-ingests are unchanged. The text changes where a document raises or lowers its digits: Word files now read `10⁴` and `H₂SO₄` where they read `104` and `H2SO4`, and so do more lines of a PDF. Word equations read in a linear form (`a/b`, `√(x)`), pictures on a PowerPoint slide are `doco:Figure` nodes, and more PDF tables keep their rows and headings apart. A query that compares `doc:text` or `nif:isString` with the flat digits has to match the raised ones. Element IRIs may shift, as on any re-extraction.

#### Full-text and BM25 search read a subscript digit as the digit

A search for `CO2` or `CO₂` now finds text holding either. A subscript digit used to be dropped as punctuation, so neither search found `CO₂`. An index built before the upgrade keeps the terms it has, so text already indexed with subscript digits is found once it is indexed again: `fluree reindex <ledger>` for [`fulltext()`](../indexing-and-search/fulltext.md), and dropping and creating a [BM25 index](../indexing-and-search/bm25.md). `fluree doc ingest` indexes the chunks it rewrites, so a document ledger needs nothing more than the re-ingest above.

#### `ENCODE_FOR_URI` keeps the unreserved characters (breaking)

`ENCODE_FOR_URI`, and `encodeForUri` in a JSON-LD query, percent-encoded `-`, `_`, `.` and `~`, so `"2026-12-21"` came back as `"2026%2D12%2D21"`. Both now leave those four characters as they are, as SPARQL 1.1 §17.4.3.11 requires. An IRI or key already stored in the old spelling keeps it, and the same expression no longer produces it, so a pipeline that mints IRIs this way writes a second node unless the stored ones are rewritten first.

#### The CLI applies its policy and tracking flags on every route (breaking)

`fluree query` ran a query whose dataset names another ledger (SPARQL `FROM` / `FROM NAMED`, a JSON-LD `from` list, a history range), a query given `--connection`, and a query of a graph source with none of its policy flags: `--as`, `--policy-class`, `--policy` / `--policy-file`, `--policy-values` / `--policy-values-file`, `--default-allow` / `--no-default-allow`. There was no warning. In local mode such a query ran with no policy at all; through a server it ran with the token's own access. These queries now apply the flags as a single-ledger query does, so **a query that used to over-return now returns what the policy allows**: a preview with `--as` shows what that identity sees, and `--no-default-allow` reads nothing that no policy grants. The same routes now honor `--track`, `--track-fuel`, `--track-time`, `--track-policy` and `--max-fuel`, which they also dropped.

Related changes, all toward applying what a request asks for:

- **A query's or a write's own policy options apply locally.** A JSON-LD body's `opts` (`identity`, `policy-class`, `policy`, `policy-values`, `default-allow`) and SPARQL `# PRAGMA` policy lines were ignored by a local query of a single ledger and by local `fluree insert`, `upsert` and `update`, which ran without them; a server applied them. They now apply in local mode too.
- **A flag that disagrees with the request is refused.** When a flag and the request's own `opts` or `# PRAGMA` lines name the same option with different values, the command now fails with an error naming both, on every route. This covers `fluree query`, `insert`, `upsert`, `update`, and every level of a `fluree multi-query` envelope. In local mode the request's value used to win and the flag was dropped; through a server the flag replaced the request's value. A `null` for an option a flag sets, or a null `opts`, is refused the same way: in a multi-query sub-query or body it used to clear the flag, and a null `opts` through a server dropped every flag. Values that agree, and options only one side names, combine.
- **An unreadable policy flag fails the command.** A `--policy` or `--policy-values` that is not valid JSON, or a `--policy-file` or `--policy-values-file` that cannot be read, now fails every command before it runs. Through a server the request used to go out without it.
- **`fluree query --cypher --explain` through a server** now sends the policy flags with the explain request.

See [fluree query](../cli/query.md#policy-flags) and [Testing policies from the CLI](../security/policy-in-queries.md#testing-policies-from-the-cli).

#### `REPLACE` reads its replacement by XPath's rules (breaking)

`REPLACE`, and `replace` in a JSON-LD query, read the replacement string in the syntax of the regex library beneath them, where `$1x` and `$2_` name groups. There is no such group, so the reference was dropped with the text joined to it, without an error. Both now follow XPath's `fn:replace`, as SPARQL 1.1 §17.4.3.15 requires, so with the pattern `([0-9]+)-([0-9]+)`, `$2_$1` turns `2026-12` into `12_2026` rather than `2026`:

- `$N` is group N, whatever follows it. With fewer groups than N, the last digits are text: with one group, `$10` is group 1 and a `0`.
- `\$` is a dollar sign and `\\` a backslash. Both used to keep the backslash.
- A `$` before anything but a digit or `{` is text, so `$cost` stays `$cost`, and `$$` still writes one `$`. XPath makes both an error.
- Under the `q` flag, the replacement is taken literally.

`${1}` and `${name}` still name a group, as an extension.

#### A list of lists is stored as one list (breaking)

A list holding lists, a Turtle or SPARQL `((1 2) 3)` or a JSON-LD `{"@list": [{"@list": [1, 2]}, 3]}`, is stored as one list: every value in it is a value of the property that holds it, so `ex:s ex:p ?o` binds `1`, `2` and `3`, and the list keeps its shape. Since 4.2.5 a Turtle or SPARQL `((1 2) 3)` stored the inner list as its `rdf:first` / `rdf:rest` triples, its head a member of the outer list, so `ex:s ex:p ?o` bound that blank node and `3`; JSON-LD refused a nested `@list`, and an array inside the value of a term whose `@container` is `@list`, which JSON-LD 1.1 reads as an inner list and Fluree now does too. Bulk import now stores a list of lists as a transaction does.

Lists stored the earlier way stay so and read as before in SPARQL. A JSON-LD crawl reads them as the nested list, where it used to write the inner list's head as a node with its `rdf:rest` folded. [Converting them](../operations/upgrading-from-4.2.md#lists-stored-as-triples) stores them as one list. Deleting a value of a nested list keeps the lists around it. See [Lists](../concepts/lists.md#lists-of-lists).

#### A new ledger files an IRI ending in a delimiter under the namespace before it (breaking)

A ledger created by this release encodes an IRI that ends in `/` or `#` under the namespace before that delimiter: `http://example.com/vendor7/Offer12/` is the name `Offer12/` in the namespace `http://example.com/vendor7/`. Earlier releases gave each such IRI a namespace of its own, so data whose IRIs are page addresses filled the namespace table. IRIs read and write as before; only how the ledger stores them changes.

A ledger created by this release cannot be read by an earlier one, which refuses it rather than reading new IRIs differently from the ledger. A ledger created earlier keeps the encoding it was created with. To move one to the new encoding, export it and import the export into a new ledger.

For Rust embedders: `LedgerSnapshot::genesis()` and `NamespaceRegistry::new()` now split under `NsSplitMode::NamedLocal`, `NsSplitMode` has that new variant, and `HOST_PLUS_N_MAX` is 253.

#### Integers too large for 64 bits keep their subtype (breaking)

An integer beyond the 64-bit range keeps the XSD subtype it was written with: `"18446744073709551615"^^xsd:unsignedLong` reads back as `xsd:unsignedLong`, and the same value written as `xsd:integer` or `xsd:nonNegativeInteger` is another term. Earlier releases read every such integer back from the index as `xsd:integer`, and stored two subtypes of one value as one fact. Now, as for any literal:

- `DATATYPE()`, `COUNT(DISTINCT ...)`, `GROUP BY` and a datatype filter see the declared subtype, before and after indexing.
- Writing one value under two subtypes keeps both. A `DELETE DATA` naming another subtype than the stored one deletes nothing, and a `BIND(?o AS ?v)` keeps `?o`'s subtype, so a `DELETE` of `?v` deletes it.
- Index statistics count such a value under its datatype rather than as unknown, so the literal-count fold and the bound-decimal seeks apply to properties that hold them.

A decimal that doesn't fit the index's inline encoding is stored the same way and still reads back as `xsd:decimal`.

**Upgrading.** An index an earlier release built is served as it was, by value, until the ledger's next index build. That build is a full rebuild from the commits, which hold each value's datatype, so it restores every subtype: a ledger that held one value under two subtypes then holds two terms. From then on a delete names one term, so a delete naming the `xsd:integer` an earlier release read back deletes nothing where the value was written under another subtype: name the subtype it was written with. A ledger with no new commits keeps its earlier index until one is built (`fluree reindex`). Each branch has its own index and keeps the earlier one until its own next build, so reindex branches too.

Until that build, a write is read against the earlier index, which holds one such value's subtypes as one fact read back as `xsd:integer`, so deleting a value it holds under any of its subtypes deletes all of them, as an earlier release did. A value first written since is held under each subtype it was written with: deleting it under one of those deletes all of them, and deleting it under another subtype deletes nothing.

**Deletions written before the upgrade keep their effect.** An earlier release named a deleted value as its index read it back, `xsd:integer`, whatever subtype it was written with. Each commit records whether it was written against an index that keeps subtypes; one that wasn't (any commit an earlier release wrote, and one written over an earlier release's index) deletes such a value by value. Wherever it is read, its deletion of a value deletes every subtype of it held at that subject and property just before the commit. This covers the rebuild, a push of the commit, another instance catching up, reopening the ledger, a query as of a later `t`, a rebase, a merge of a branch holding it, and a revert of it, which restores every subtype it deleted. A value deleted or replaced before the upgrade stays deleted. Commits keep their bytes, so their ids and signatures don't change.

A merge or revert reads what such a commit deleted from its branch's index. While that index is still an earlier release's, which holds a value's subtypes as one fact, the merge or revert is refused (HTTP 409) until the branch is reindexed.

A commit written against an index that keeps subtypes deletes the one term it names. An incremental index build over a commit that deletes by value builds the index in full instead, since only a replay from the first commit knows what that commit deleted.

#### A bound integer keeps its subtype (breaking)

`BIND(?o AS ?v)` of an integer binds `?o`'s term, XSD subtype included, in SPARQL and in JSON-LD's `["bind", "?v", "?o"]`: an `xsd:int`, `xsd:short` or `xsd:unsignedLong` stays one, where earlier releases bound `xsd:integer`. So `DATATYPE(?v)`, `GROUP BY ?v` and `DISTINCT` over the bound variable see the declared subtype, and a `DELETE` of `?v` deletes the stored term.

#### A SPARQL constant of any integer subtype names its value (breaking)

A typed constant of an XSD integer subtype is the number it spells, under that subtype: `{ ?s ex:n "5"^^xsd:short }` finds a stored `"5"^^xsd:short`, and `"18446744073709551615"^^xsd:unsignedLong` finds that term. Earlier releases read every subtype but `xsd:integer`, `xsd:int` and `xsd:long` as a string, which matched nothing. A constant outside its subtype's range, such as `"70000"^^xsd:short`, `"-1"^^xsd:unsignedLong` or `"5000000000"^^xsd:int`, is refused as a write refuses it; `xsd:int` used to accept any 64-bit value.

#### JSON-LD reads `@base` as JSON-LD 1.1 does, and a type's scoped context stops at nested nodes (breaking)

A relative `@id` or reference in JSON-LD resolves against `@base` by RFC 3986, as one in Turtle already did; it used to be joined to `@base` as a string. A base ending in `/` resolves as before. Otherwise the result differs:

- Under a base ending in `#`, `alice` resolves beside the document: `http://example.org/alice` under `http://example.org/ns#`. Write `#alice` for `http://example.org/ns#alice`.
- Under a base ending in a path segment, the segment is replaced: `alice` under `http://example.org/doc` is `http://example.org/alice`.
- Under a non-hierarchical base such as `urn:ex:`, `alice` is `urn:alice`. Define a prefix for such a namespace instead.

A relative `@base` resolves against the base already in effect, and a relative `@vocab` joins the vocabulary in effect or, with none, resolves against the base (see [A JSON-LD `@vocab` is taken as written](#a-json-ld-vocab-is-taken-as-written-breaking)). A relative `@base` with no base to resolve against is refused; it used to be joined as written.

**`@base` no longer names properties and types.** Earlier releases read a top-level `@base` with no `@vocab` as the `@vocab` too, in a transaction, a query, a datalog rule and a BM25 index definition, so `{"@base": "http://example.org/ns#"}` put ids, types and properties in one namespace. `@base` now resolves references only, as JSON-LD 1.1 defines, everywhere JSON-LD is read:

- A key the context maps to no IRI is a plain name: `name` is `name`, where it was `http://example.org/ns#name`.
- A `@type` (and a value object's datatype) that no term, prefix or `@vocab` maps resolves against the base, as an `@id` does: `Person` under `http://example.org/ns#` is `http://example.org/Person`. Write `#Person` for `http://example.org/ns#Person`. A bulk import, [`rdf::parse`](rdf-documents.md) and inline shapes used to store such a type as written.
- `{"@id": "alice", "@type": "Person"}` writes `http://example.org/alice` typed `http://example.org/Person`.

To keep properties and types in the base's namespace, set `@vocab` to the same IRI: `{"@base": "http://example.org/ns#", "@vocab": "http://example.org/ns#"}`. A stored datalog rule or BM25 index definition reads its context the new way too, so give a lone `@base` there its `@vocab` as well.

**Check any context with a lone `@base`.** Data already written stays as it is, so on a ledger written before the upgrade the same document writes its ids, properties and types beside the stored ones, and a `where`, delete or upsert with that context no longer reaches them. Nothing reports an error; the server logs a warning, once, the first time a context sets `@base` with no `@vocab`.

Query results change the same way. An `@id` under a base ending in `#` is written `#alice`, where it was `alice`. Under any other base, an id whose remainder starts with `/`, has a `:` in its first segment or holds a `.` or `..` segment is written as the full IRI, since the shortened form would resolve to something else.

A type's scoped context applies to the typed node's own properties, and no longer to the node objects nested in it: JSON-LD 1.1's default. Mark it `"@propagate": true` to keep it in force for them. A property's scoped context now applies to each node object in an array value, as it did to a single one.

#### A JSON-LD `@vocab` is taken as written (breaking)

A term under an explicit `@vocab` is the vocabulary joined to the term, as JSON-LD 1.1 defines. A `@vocab` that ends in neither `/` nor `#` used to get a `/` first: under `"@vocab": "urn:ex:"`, `name` and the type `Person` were `urn:ex:/name` and `urn:ex:/Person`. They are now `urn:ex:name` and `urn:ex:Person`, and under `"@vocab": "http://example.org/ns"`, `name` is `http://example.org/nsname`. Under `"@vocab": "https://schema.org"`, an IRI with no path, `name` is `https://schema.orgname`, while `"@context": "https://schema.org"` still reads `https://schema.org/name`; the server logs a warning, once, the first time a `@vocab` has no path. An absolute `@vocab` ending in `/` or `#` reads as before.

A `@vocab` written as a compact IRI or a term now expands: after `{"ex": "http://example.org/"}`, `"@vocab": "ex:ns/"` is `http://example.org/ns/`, where it was the IRI `ex:ns/`. A relative `@vocab` joins the vocabulary already in effect (`"./rel#"` after `http://example.org/v/` is `http://example.org/v/./rel#`), and with none it resolves against `@base` by RFC 3986. So an empty `@vocab` is the base without its fragment, with no `/` added: under `"@base": "http://example.org/ns#"`, `name` was `http://example.org/ns#name` and is now `http://example.org/nsname`, and under `"@base": "http://example.org/doc"` it was `http://example.org/doc/name` and is now `http://example.org/docname`. Write the vocabulary out, as `"@vocab": "http://example.org/ns#"`, to keep the earlier IRIs.

A JSON-LD query reads its context the same way and compacts results with it, so `urn:ex:name` comes back as `name` under `"@vocab": "urn:ex:"`. Cypher and GraphQL read a ledger default context's `@vocab` as JSON-LD resolves it too. Cypher already joined an absolute `@vocab` as written, so under one like `urn:ex:` it read other IRIs than a JSON-LD write stored; and both read a relative or compact-IRI `@vocab` as its text, so under `{"@base": "http://example.org/doc/", "@vocab": ""}` neither found what a JSON-LD write stored. Each now names what a JSON-LD write under the same context stores.

A string `@context`, Fluree's fallback for a remote context, keeps the `/`: `"@context": "https://schema.org"` is the vocabulary `https://schema.org/`.

Data an earlier release wrote under such a `@vocab` stays as it is, and the same context no longer reaches it: a `where` pattern, a delete or an upsert under `"@vocab": "urn:ex:"` matches `urn:ex:name`, not the stored `urn:ex:/name`. Nothing reports an error. See [Data written by an earlier release that reads differently](#data-written-by-an-earlier-release-that-reads-differently) to rename it.

#### A JSON-LD scoped context's term takes the vocabulary in effect (breaking)

A term that a property- or type-scoped context defines with no `@id` is now the vocabulary in effect joined to the term, as a term of the enclosing context is: the scoped context's own `@vocab`, else the enclosing one. It used to be the term itself, a plain name. An `@id`, `@reverse` or `@type` datatype that the term gives with no `:` is joined to the vocabulary the same way, where it used to be stored as written. Under `{"@vocab": "http://example.org/", "foo": {"@context": {"bar": {"@type": "@id"}}}}`, `bar` inside `foo` wrote the property `bar`. It now writes `http://example.org/bar`. Likewise, in `foo`'s context, `"qux": {"@id": "baz"}` names `http://example.org/baz`, `"bar": {"@type": "myType"}` types a value `http://example.org/myType`, and `"up": {"@reverse": "rel"}` writes the reverse property `http://example.org/rel`. A scoped context's own `@vocab` expands against the context it applies to, as a top-level one does, so a relative one joins the enclosing vocabulary: with `"@vocab": "rel/"` in `foo`'s context, `bar` is `http://example.org/rel/bar`, where it was `rel/bar`. A JSON-LD query under the same context already read `bar` through the enclosing `@vocab`, so it did not find what such an insert stored; now it does. With no vocabulary in effect, the term is still a plain name. A scoped `"@vocab": null` now clears the enclosing vocabulary, so its terms and every other key under it are plain names; the enclosing vocabulary used to stay in effect for keys the scoped context did not define.

Data an earlier release wrote this way keeps the plain name. A query or a `where` pattern under the same context never found it, since a query reads `bar` through the enclosing `@vocab`. A delete under the context now removes the rest of what it names and leaves the plain-name statement, and an upsert writes a second value beside it. Nothing reports an error. See [Data written by an earlier release that reads differently](#data-written-by-an-earlier-release-that-reads-differently) to rename it.

A string in keyword form that names a node is now refused, in a transaction and in a bulk import alike: `{"@id": "@ignoreMe"}`, `"@ignoreMe"` under a term typed `@id` or `@vocab`, or a node's `"@type": "@ignoreMe"`, which names a class. It used to be stored as the IRI `@ignoreMe`. Data stored that way still answers a query that names it, but a JSON-LD write that names it is refused: a delete, an upsert, or a re-import of the ledger's own export. See [Data written by an earlier release that reads differently](#data-written-by-an-earlier-release-that-reads-differently) to move it to an IRI. A bulk import and `rdf::parse` also refuse a key starting with `@` inside `@reverse`, as a transaction already did; they used to write it as a predicate.

#### A JSON-LD number is typed by its value (breaking)

A JSON-LD number with no `@type` now takes the datatype JSON-LD 1.1 gives it, which goes by the number's value: `xsd:double` with a fractional part (or from 10^21), `xsd:integer` otherwise. Earlier releases went by its spelling, so `1.0` and `1e3` were stored as `xsd:double`; they are now the integers `1` and `1000`, in a transaction, a bulk import, a query's `values`, a SPARQL parameter and a removal selector alike. The same document then stores the same data whichever client sends it: a JavaScript client never could send `1.0`, since its JSON writer drops the `.0`. An integer up to 18446744073709551615 is kept exact as an `xsd:integer`, typed or not, rather than rounded into a double; a larger one has already been read as a double, and is stored as that double's integer value.

**Check clients whose JSON writer keeps the `.0`** (Python, Java, Rust). A property they wrote as doubles now takes an integer for each whole value unless the value is typed: `{"@value": 1.0, "@type": "xsd:double"}`, or a context term with `"@type": "xsd:double"`. Data already written stays as it is, so on a ledger that holds `10.0^^xsd:double`:

- Inserting the same document again adds a second value, `10^^xsd:integer`, beside the stored double. `COUNT(DISTINCT ?v)` counts both, `GROUP BY ?v` gives two groups, and a JSON-LD `where` that names `10.0` returns the subject once for each.
- An upsert of the document retracts the double and asserts the integer once, and is a no-op after that.
- A delete that names the stored double as a bare `10.0` no longer removes it; name it with its type, or bind it in `where`.
- With SHACL, a `sh:datatype xsd:double` shape rejects a bare whole number (`10.0`) and accepts `9.5`, so whether a write succeeds depends on the value. A `sh:maxCount 1` shape rejects the re-insert above, which used to be a no-op.

Type the property's values `xsd:double` in the client's context to keep writing doubles, or convert the whole doubles already stored (see [Data written by an earlier release that reads differently](#data-written-by-an-earlier-release-that-reads-differently)). Comparisons, a bare number in a query pattern and aggregates go by value, and are unchanged. A number in a filter expression is read as before.

JSON-LD output from CONSTRUCT, `rdf::serialize` and the ontology writer writes a number or boolean bare only where a JSON-LD reader gets the same literal back: a whole `xsd:double` is written `{"@value": 10.0, "@type": "http://www.w3.org/2001/XMLSchema#double"}`, and a number or boolean under any datatype other than `xsd:integer`, `xsd:double` or `xsd:boolean` (`xsd:int`, `xsd:long`, `xsd:float`, a datatype of your own) carries its `@type`. Each used to be a bare number, read back as `xsd:integer` or `xsd:double`. A SELECT result still writes a stored `xsd:double` as a bare number, so a whole one sent back untyped is an integer.

A JSON number of 16 or more significant digits can also read differently; see [A JSON number reads as the nearest double](#a-json-number-reads-as-the-nearest-double).

#### Literal keyword aliases and uncoerced values

An insert or query can now use the context's aliases for `@value`, `@language` and `@direction` inside a value object. Earlier versions could interpret the object as a nested node or lose its language. A property declared with `"@type": "@none"` now accepts an ordinary string, number or boolean. To correct older data that used one of these forms, compare the stored facts with the original document before replacing them.

A JSON-LD update's `values` cell written as a value object binds the term it names: its language tag, joined with its `@direction`, or its datatype, through an alias too. Earlier releases bound the bare value, so `{"@value": "x", "@language": "ar"}` matched the plain string `"x"` and not `"x"@ar`, and `{"@value": "abc", "@type": "ex:dt"}` matched the plain string `"abc"`. An update that relied on that matches what its row names now.

#### A context's `@language` and `@direction` narrow a JSON-LD `where` string (breaking)

A bare string as a constant object in a JSON-LD `where` matches the term a write under the same context stores. With no language in scope it still matches the text under any string datatype or language tag. With a language in scope, from the context's `@language` or the property's term, it matches only that tag, joined with the `@direction` in scope. Earlier releases matched every tag:

| context | earlier releases | now |
|---|---|---|
| none | `"bob"`, `"bob"@en`, `"bob"@fr`, `"bob"@en--rtl` | the same |
| `"@language": "en"` | all four | `"bob"@en` |
| `"@language": "en", "@direction": "rtl"` | all four | `"bob"@en--rtl` |
| term `name` with `"@language": "fr"` | all four | `"bob"@fr` |

The same parser reads an update's `where`, so an update narrows the same way.

**Data written under a context `@direction` by an earlier release stops matching.** Earlier releases dropped a context's `@direction` on write, so `"x"` under `{"@language": "ar", "@direction": "rtl"}` was stored as `"x"@ar`, and the same context now looks for `"x"@ar--rtl`. To match both, filter on the text (`FILTER (STR(?v) = "x")`, or `(= (str ?v) "x")` in JSON-LD) or on the language (`langMatches(LANG(?v), "ar")`). To make the stored values match, rewrite them with their direction from the original documents.

A `where` reads the top-level context and the property's term, but not a property-scoped context (`@context` inside a term definition) on a nested node, so a nested pattern under such a term matches with the top-level context alone. A write applies the scoped context, so query such values with an explicit value object or a variable.

#### A scoped `@language`, and a context's `@direction`, apply on write (breaking)

A property- or type-scoped context's `@language`, and the `@direction` of a context or term, now apply to the bare strings a document writes, as they apply to a top-level `@language`. Earlier releases ignored them: under a property whose scoped context sets `"@language": "de"`, `"x"` was stored as the plain `"x"`, and is now `"x"@de`; under `{"@language": "ar", "@direction": "rtl"}`, `"x"` was `"x"@ar`, and is now `"x"@ar--rtl`.

Data already written keeps its old term. Inserting the same document again adds the new literal beside the old one, and an upsert replaces it. To keep writing the old term, give the value its own value object (`{"@value": "x"}` or `{"@value": "x", "@language": "ar"}`).

#### JSON-LD prefixes are declared as JSON-LD 1.1 defines (breaking)

A term is a prefix, usable in a compact IRI such as `ex:a`, only when its definition is a string IRI ending in a delimiter (`/`, `#`, `:`, `?`, `[`, `]` or `@`), or an object with `"@prefix": true`. Earlier releases read any term as a prefix, so `{"name": "http://schema.org/name"}` expanded `name:x` to `http://schema.org/namex`. Now:

- `ex:a` under `{"ex": {"@id": "http://example.org/"}}` is refused: an object definition is a prefix only with `"@prefix": true`. Under `{"ex": "http://example.org/ns"}` it is refused too, as the IRI does not end in a delimiter. The error says the term is defined but is not a prefix.
- Output compacts only under prefixes: `http://example.org/a` is written in full under the object definition of `ex` above, where it was `ex:a`, and a term whose IRI ends in `:` now compacts (`urn:x:1` is `u:1` under `{"u": "urn:x:"}`).
- A ledger's saved default context is read by the same rule when it supplies SPARQL's default prefixes and a JSON-LD query's context, so an entry such as `{"exns": "http://example.org/ns"}` that an earlier release saved from a Turtle or SPARQL namespace no longer works as a prefix there: a SPARQL query using it fails with `Undefined prefix 'exns'`, and a JSON-LD query refuses `exns:a`. This applies only to an entry whose IRI ends in no delimiter; this release saves such a namespace with `"@prefix": true`. An entry the context cannot parse with is left out, and the rest still apply.

To keep a term working as a prefix, add `"@prefix": true` to its definition (`{"ex": {"@id": "http://example.org/ns", "@prefix": true}}`), or end its IRI with `/` or `#` if the IRIs it should form allow it. Re-save a ledger's default context the same way.

#### A JSON-LD value object is taken as written (breaking)

A value object (`{"@value": ...}`) takes only the `@type` or `@language` it names itself, as JSON-LD 1.1 defines. Earlier releases also gave it the context's default `@language` and the datatype of the term it sits under, as they do a bare value:

- Under `"@language": "en"`, `{"@value": "obj"}` is the plain string `"obj"`. It was `"obj"@en`, so the JSON-LD way to keep one string out of the default language had no effect.
- Under a term typed `xsd:integer`, `{"@value": "5"}` is the string `"5"`. It was the integer `5`. A number takes its datatype from its value: `{"@value": 5}` under a term typed `xsd:decimal` is the integer `5`.
- A bare value is unchanged: `"plain"` takes the default language, and `"5"` under the term is the integer.

This applies to every JSON-LD reader: a transaction, a bulk import, [`rdf::parse`](rdf-documents.md) and inline shapes. A JSON-LD `where` reads a constant value object the same way, so a pattern written like the insert matches what it stored. A variable written as a value object (`{"@value": "?v", "@t": "?t"}`) keeps its term's datatype, as `"?v"` does, so it matches only values of that datatype: under a term typed `xsd:integer` it does not return the string that `{"@value": "5"}` writes.

Three kinds of document that were refused are accepted, and one that was accepted is refused:

- A value object whose `@value` does not read as its term's datatype is stored as written: `{"@value": "abc"}` under a term typed `xsd:integer` is the string `"abc"`. It was refused, so the typed term no longer checks a value object. A value object's own `@type` is still checked (`{"@value": "abc", "@type": "xsd:integer"}` is refused), and so is a bare value under the term. To hold a property to one datatype however a document writes it, use a SHACL shape with `sh:datatype` (see the [SHACL cookbook](../guides/cookbook-shacl.md)).
- An annotated value object (`@annotation`) under a typed term or a default language annotates the value as written. It was refused unless it named its own `@type` or `@language`.
- `{"@value": [...]}` under a term typed `@vector` needs its own `"@type": "@vector"`, and is refused without it. A bare array under the term is unchanged. Every JSON-LD reader refuses an array or map `@value` without a `@json` or `@vector` type: a bulk import and `rdf::parse` used to drop it without an error.

**Check documents that write value objects under a default `@language` or a typed term.** To keep the values they wrote, give each value object the language or datatype it used to take (`{"@value": "obj", "@language": "en"}`), or write the value bare. Data already written stays as it is, so on a ledger that holds `"obj"@en` from `{"@value": "obj"}`:

- Inserting the same document again adds `"obj"` beside the stored `"obj"@en`.
- An upsert of the document retracts `"obj"@en` and asserts `"obj"`.
- A delete written with the same value object no longer removes the stored value.
- A `where` pattern written with the same value object no longer finds a value stored under a typed term: `{"@value": "5"}` looks for the string. A `where` string with no language matches a stored string in any language, so it still finds `"obj"@en`.

To make the stored values match, see [Data written by an earlier release that reads differently](#data-written-by-an-earlier-release-that-reads-differently).

#### A JSON-LD `context` key is data (breaking)

Only `@context` sets a JSON-LD node's context. Earlier releases also read a `context` key as one, in a transaction, a bulk import, [`rdf::parse`](rdf-documents.md) and inline shapes, so a property named `context` was dropped, and a string value rewrote the node's other keys (`{"context": "notes", "title": "x"}` wrote the property `notes/title`). The key is now a property like any other: a plain name, with no `@vocab`.

A document that set its context with `context` no longer gets the prefixes and terms it defined, and a transaction refuses a compact IRI whose prefix only that key defined. Rename the key to `@context`. A query's top-level `context` is unchanged.

#### A result compacts every node by the query's prefixes (breaking)

In JSON-LD and typed JSON results, a node IRI that a query produced rather than read from storage was written in full, even under a prefix the query declared. That covered a `GRAPH` variable's graph, an `IRI()` or `UUID()` outside the namespaces the ledger stores, a row from `SERVICE`, and a search hit from another ledger. With `PREFIX ex: <http://example.org/ns/>`, `SELECT ?g ?o WHERE { GRAPH ?g { ?s ?p ?o } }` returned `["http://example.org/ns/g1", "ex:g1"]` for a graph `ex:g1` that is also a stored object. Such a node is now compacted as a stored one is, so the row is `["ex:g1", "ex:g1"]`. The same applies when the CLI prints SPARQL JSON, CSV or TSV. A client that matched the full IRI should expand it with the query's context.

When the CLI prints CSV or TSV, a node is no longer shortened by `@vocab`, as JSON-LD results already did not (see [IRIs](../query/output-formats.md#iris)). The W3C result formats (SPARQL JSON and XML, CSV and TSV) still write every node as its absolute IRI.

Every IRI a graph source (R2RML, Iceberg) returns is such a node, so JSON-LD and typed JSON results now compact them too. Earlier only the CLI's SPARQL JSON output compacted them, behind the `FLUREE_R2RML_CURIE_ALIGN` switch. That switch is removed, along with the API only it used: the `from_graph_source` field of `QueryResult`, and `IriCompactor::with_graph_source_iri_compaction` and `compacts_graph_source_iris`. An embedder that set the switch, or built a `QueryResult` by hand, drops them; nothing replaces them, since every result now writes its nodes one way.

#### Python RDF terms compare as RDF terms (breaking)

In the Python binding, `fluree.IRI`, `fluree.BlankNode` and `fluree.LangString` are still `str` subclasses, and print, slice and pass as their text. They no longer equal a plain string with that text: `row.s == "http://example.org/alice"` is now `False`, and so is a `dict` or `set` lookup by the plain string. An `IRI` equals only an `IRI`, a `BlankNode` only a `BlankNode`, and a `LangString` only a `LangString` with the same language and direction. Compare with `fluree.IRI("http://example.org/alice")`, or with `str(row.s)` for the text alone.

#### `DROP` drops a graph's history (breaking)

SPARQL `DROP GRAPH`, `DROP DEFAULT`, `DROP NAMED` and `DROP ALL` used to retract the graph's facts, as `CLEAR` does. They now take the graph out of the ledger: what it held is no longer queryable at the head or as of any earlier `t`, and a query that names the graph as of a `t` before the drop is refused with a 404. The drop commits without retracting anything, so it costs the same for any size of graph and is not limited by `FLUREE_MAX_GRAPH_SCAN_FLAKES`. Writing to the graph again starts it afresh, under the same IRI. The commits that wrote the dropped facts keep them: a branch created at a `t` before the drop reads them. A drop is therefore not a deletion: the facts stay in the ledger's storage. The same applies to `fluree graph drop`, `POST /v1/fluree/drop-graph`, the Graph Store Protocol's `DELETE` of a named graph, the Python `Ledger.drop_graph`, and the source graph of `MOVE`.

- Dropping needs an identity without a restricting policy; others get a 403. `CLEAR` is unchanged and remains available under policy.
- `DROP GRAPH` of a graph that does not exist, or that was dropped, is an error unless `SILENT` (it used to be a no-op).
- A commit that drops a graph cannot be read by a release before this one, which refuses it rather than showing the dropped graph. A ledger that never drops a graph is unchanged and stays readable by them.
- Merging, rebasing or reverting across a drop is supported only when the result keeps the drop as committed: a fast-forward merge or rebase. Push and pull carry a drop like any other commit. The receiver applies it as the writer did, and pushing one needs an identity without a restricting policy.
- A BM25 or vector index whose indexing query reads a dropped graph is rebuilt at its next sync, and BM25 retires its snapshots from before the drop. Until that sync, searches serve the snapshot they had.
- A reasoning query as of a `t` before the drop of a graph its `f:schemaSource` reads (the starting graph, or one it follows through `owl:imports`) is refused with a 404, as a query naming the graph is.
- A governed query as of a `t` before the drop of the graph its stored policies live in is refused with a 404: the default graph after `DROP DEFAULT` or `DROP ALL`, or the `f:policySource` graph. Governing it with the policies gone would show what they hid. The same query without policy reads as it did.

#### Configured policy and SHACL `reject` hold unless the ledger delegates overrides (breaking)

A `f:policyDefaults` or `f:shaclDefaults` group that names no `f:overrideControl` used to read as `f:OverrideAll`, so any request could replace the policy a ledger configured, or soften its SHACL `reject` to `warn`. Now such a group holds:

- **Policy.** The configured `f:policyClass` and `f:defaultAllow` are the policy a request gets. A request's identity still binds `?$identity` and selects its own classes where config names none, and `default-allow: false` still narrows. A request that sends a different `policy-class`, inline `policy`, `policy-values`, or `default-allow: true` over a configured deny is refused with a 400 naming the option. This includes a server's default policy class and a credential's fixed selection, which reach the ledger as request options, and a graph source registered with `default-allow` and no model ledger.
- **SHACL.** A transaction's `opts.validationMode: "warn"` (or `# PRAGMA validation-mode: warn`) over a configured `reject` is refused with a 400 naming `validationMode`. Inline shapes are still accepted.
- **Explicit controls.** Under `f:OverrideNone`, or an allow-list without the caller's verified identity, such requests used to be answered under the configured policy, or validated in `reject`, with the option dropped. They are now refused with the same 400.
- **Unknown modes.** An `f:controlMode` this release does not recognize reads as naming no control.

Ledgers with no policy or SHACL config, and reasoning, datalog, full-text and transact groups, are unchanged. An application that selects policy per request names `f:OverrideAll` on each ledger it configures, or `f:IdentityRestricted` listing its verified identity. See [Override control](../ledger-config/override-control.md) and [Upgrading from 4.2](../operations/upgrading-from-4.2.md).

#### Writing schema triples is checked by modify policy

Schema triples (`rdfs:subClassOf`, `rdfs:subPropertyOf`, `rdfs:domain`, `rdfs:range`, and `rdf:type` declaring a class or property) used to be exempt from `f:modify` policy, so any identity able to transact could write or retract them. A policy on a class or property also covers its subclasses and subproperties, so writing the hierarchy changes what policies allow. Schema triples are now checked like any other flake. An identity with `f:defaultAllow` or no policy is unaffected. A restricted identity that maintains the ontology needs modify permission for those triples: an `f:onProperty` policy on the four schema properties, and one on `rdf:type` whose condition admits only class and property types ([Schema writes](../security/policy-in-transactions.md#schema-writes) has the pair). This includes `CLEAR` and `DROP` of a graph holding schema triples. Reading the schema is unchanged: view policy still lets every schema triple through. See [Schema writes](../security/policy-in-transactions.md#schema-writes).

The class and property hierarchy that policy targeting, SHACL targeting, GraphQL interfaces and `rdfs` reasoning read is now built from the default graph's current state alone. A retracted `rdfs:subClassOf` or `rdfs:subPropertyOf` edge stops counting at once; it used to count until the next index build. An edge in a named graph no longer counts at all; it used to count after an index build.

SHACL `sh:class` now reads the same hierarchy. A retracted edge stops counting at once, and an edge in a named graph counts only when that graph is an `f:shapesSource` or [`f:additionalDataSource`](../guides/cookbook-shacl.md#validating-against-other-graphs) graph. Before, both counted for `sh:class` until the next index build, so a value that conformed only through such an edge could be accepted on an indexed ledger and refused on an unindexed one.

#### SHACL is enforced only where the ledger config enables it (breaking)

Shapes no longer enable SHACL on their own. A ledger that holds shapes but has no config setting `f:shaclEnabled true` used to validate every write against them in reject mode; it now validates nothing until its config enables SHACL, ledger-wide or per graph. Ledgers whose config already enables SHACL are unchanged, and so are configs without a SHACL group, which were already unenforced. The same applies to shapes published through GraphQL or `fluree model entity define`, and to branch merge, rebase, revert and push. In a GraphQL schema, `sh:minCount ≥ 1` makes a field non-null only where the config enables SHACL; elsewhere the field is nullable.

Ledger info reports an affected ledger as `shapes present; SHACL enforcement not configured` (`configDiagnostics`; `fluree info` prints it), and the ledger logs the same as a warning once each time it loads. A shape counts whether it is typed (`sh:NodeShape`, `sh:PropertyShape`) or only has a target (`sh:targetClass`, `sh:targetNode`, `sh:targetSubjectsOf`, `sh:targetObjectsOf`); a config that sets `f:shaclEnabled false` is not reported. A branch created from a ledger that has no index yet reads none of its source's config, so SHACL is off on that branch, where the source's shapes used to be enforced (tracked in #2069). To keep enforcing, enable SHACL in the config. For a ledger that holds shapes and no config, that is one `INSERT DATA` writing a config with `f:shaclEnabled true`; a ledger that already has a config attaches the setting to its existing config subject: [Enabling SHACL](../ledger-config/writing-config.md#enabling-shacl).

Inline shapes sent with a transaction (`opts.shapes`) are now governed by the SHACL group's `f:overrideControl` rather than by `f:shaclEnabled`: they apply without config and under a group that names no control, since they only add constraints, and under `f:OverrideAll` even where `f:shaclEnabled false`; under `f:OverrideNone` (or `f:IdentityRestricted` without a matching verified identity) the transaction is refused with a 400. They validate only themselves. They are not supported in a policy-scoped request (one with an identity or policy inputs, or on a ledger whose config sets policy defaults, ledger-wide or for a graph, other than an unrestricted `f:defaultAllow true`), which is refused with a 400; support is a follow-up. The same rule applies to inline uniqueness constraints (`opts.uniqueProperties`). See [Inline shapes](../guides/cookbook-shacl.md#inline-shapes-per-transaction). A transaction body's `opts.shapes` and `opts.uniqueProperties` are now read by the embedded API and by the CLI in local mode as well as by the server (they were ignored there), a malformed value is refused, and a build without SHACL support refuses inline shapes. Inline shapes, a requested validation mode and inline uniqueness constraints passed programmatically (`TxnOpts`) now apply to a plain Turtle insert as they did to TriG (a plain Turtle document ignored them).

#### Branch operations are validated like transactions, fast-forwards included

A fast-forward merge used to adopt the source's commits without validation. Into a target whose config enables SHACL or uniqueness (ledger-wide or for any graph), it is now validated against the target's config as it was before the merge, as a transaction writing the adopted change would be, and refused on a violation; `fluree branch diff` and `GET /merge-preview` report its `validation`. Merge, rebase and revert now enforce uniqueness constraints as well as SHACL, and a plain Turtle insert enforces uniqueness like the other write paths.

Merges (fast-forwards included), rebases and reverts also re-check the target's config groups, and refuse, as a conflict with the target's state (HTTP 409), a result that would leave a setting group's fields outside the config graph or a single-valued setting with two values. A branch that carries a split config from before these checks is refused until the config is repaired ([Repairing a config split across graphs](../ledger-config/writing-config.md#repairing-a-config-split-across-graphs)). A fast-forward into a target that enables neither SHACL nor uniqueness, whose commits carry no config settings, is unchanged.

A merge or rebase that would carry what a branch wrote to its own config graph (`urn:fluree:mydb:dev#config`) or `#txn-meta` graph into another branch is refused (HTTP 409). Such writes configure only the branch that made them; on the target they would land in an ordinary graph. Merging from a branch the target was created from is not affected. Likewise, a merge (fast-forward or not) that would change the target's own config or `#txn-meta` graph with what another branch wrote there, where that graph is an ordinary one, is refused (HTTP 409): change a branch's config on that branch.

Push validates each named graph a pushed commit writes under that graph's own config. A pushed commit that writes a graph which neither the receiving ledger nor the pushed commits register is refused (HTTP 422).

#### Config writes are checked, and config-only writes are never blocked by validation

A transaction that writes a setting group into the config graph with its fields in another graph (in that transaction or split across two), types an `f:LedgerConfig` / `f:GraphConfig` outside the config graph, writes config fields outside it on the recommended config subject `urn:fluree:{ledger_id}:config:ledger` (on a ledger with no config too), or leaves a single-valued setting (or the ledger's `f:LedgerConfig` subject) with two values is refused with a `Parse error` (HTTP 400). Writing the same value again is still accepted. See [What a config write is checked for](../ledger-config/writing-config.md#what-a-config-write-is-checked-for).

Each operation of a multi-operation SPARQL update, each clause of a Cypher write, and each write staged in a transaction (`Fluree::begin_transaction`) is validated against the shapes, uniqueness constraints and config in effect before the request, as a single transaction is: an earlier operation that changes the config, a shape or a constraint does not change how a later one in the same request is checked. A model ledger the config names (a cross-ledger `f:shapesSource`, say) is read at one head for the whole request: the one its first lookup found. The config checks run once, on the request's result. Explicit Bolt transactions are not requests of this kind: they commit each statement as it runs, so each statement is checked against the state before it, as separate transactions are. A write or transaction staged before another commit that declares a property unique (`f:enforceUnique`) stages again when it commits, and is checked against the declaration.

A transaction that writes only the config graph is no longer validated against SHACL shapes or uniqueness constraints, and no longer needs a shapes, schema or constraints source to be resolvable, so a config repair is never blocked by the source it repairs (a policy source still applies to config writes). Shapes that target nodes in the config graph are no longer checked. Where SHACL or uniqueness is enabled and its source cannot be resolved, data writes fail with an error naming it, and a config read failure now fails a write instead of letting it through without uniqueness checks. A failure to read the ledger config answers HTTP 500 with `err:storage/ReadFailure` on the write lanes, branch operations, push and queries (a transaction, a multi-operation update, a branch operation, push, the transaction policy context, a query); it was a 400 `Parse error` (a 422 on push, and `err:system/ConfigError` for the policy context and queries). Validation (`fluree validate` and `/validate`) fails the same way; it used to validate as if the ledger had no config.

#### JSON-LD nested nodes are written to their enclosing node's graph

Since 4.2.4, a node object nested under a node with an `@graph` selector is written to that graph, as JSON-LD nesting implies (in 4.2.3 and earlier it landed in the default graph). The rule now covers every node shape and every JSON-LD reader: `@list` items follow their enclosing node's graph too, as does `@reverse`, `@included` and `@nest` content, now supported. A nested node's own `@graph` wins for its subtree; give it `"@graph": "default"` to keep it in the default graph. JSON-LD named graph objects (`{"@id": "<graph>", "@graph": [...]}`), whose content used to be silently dropped, are now stored. A config that a release before 4.2.4 wrote with nested setting groups (#1979) still reads as empty: [Repairing a config split across graphs](../ledger-config/writing-config.md#repairing-a-config-split-across-graphs) moves the fields it stranded.

A term defined in a scoped (property- or type-scoped) `@context` whose `@id` is a compact IRI over a prefix only the outer context defines (`"a": {"@id": "ex:a", "@context": {"b": {"@id": "ex:b"}}}`) now expands to the full IRI. It used to stay compact, so the key was written as the string `ex:b`, an IRI with the scheme `ex`. Data already written that way stays as it is.

Related JSON-LD changes: graph names must be absolute IRIs (a relative one is resolved against `@base` and refused without one, and a graph name no longer expands through `@vocab`); `"config"` names the ledger's config graph; a graph variable in an update template writes to the graph the WHERE clause binds; a node-level `@graph` in a `where` clause is a `GRAPH` pattern, its graph name resolved as in insert and delete templates, and in a CONSTRUCT template, the `"construct": true` shorthand included, it names the graph the node's triples are written to (it was read as a property named `@graph`, and the triples went to the default graph); `@reverse`, `@included` and `@nest` are supported and other unknown `@`-keywords on a node are refused; blank node labels are scoped to the whole document; a single object with a string `@graph` has no transaction metadata; an update's `fromNamed` list that gives one name to two graphs is refused (an alias spelled `urn:default` that names another graph among them, since that name means the default graph); `"default"` in an update's `from` list reads the default graph beside the other graphs listed (it was dropped); in an update's `delete` and `insert`, a value that starts with `?` is a variable only when the `where` or `values` mentions it, and otherwise the string (it was a variable nothing bound, so the triple was silently not written), and a node, property, type or graph variable they never mention is refused; and `opts.unionDefaultGraph` is refused on an update, as a SPARQL update refuses the `union-default-graph` pragma. Bulk JSON-LD import reads all of this as a transaction does (see below).

A JSON-LD update with an unknown top-level key now returns HTTP 400. Earlier
versions ignored extra keys, so a top-level `"limit": 1` could let a delete
affect every match. Move query modifiers into a subquery in `where` and send
application metadata in `txn-meta`. See [JSON-LD updates](../transactions/update-where-delete-insert.md#basic-pattern).

#### Bulk JSON-LD import writes graph-scoped data, and refuses what it cannot place

A bulk JSON-LD import (`fluree create --from`, `.jsonld` and `.jsonl`/`.ndjson`) now writes `@graph` scoping as a transaction does: a node's graph selector puts it and the nodes nested in it in that graph, and a JSON-LD named graph puts its content there, through the same graph-name table a transaction and a TriG import use. In 4.2.4 such documents imported with their graph selectors folded into the default graph and the named graphs' content dropped. A few documents that imported before now fail, naming what they cannot place: an unknown `@`-keyword on a node (it used to be dropped), and a graph name a transaction refuses as well. `"config"` and `"txn-meta"` stay refused, as in a TriG import. Each `.jsonl` line is read as a document of its own under the shared context.

#### A JSON number reads as the nearest double

A JSON number is now read as the double nearest to it, as the SPARQL and Turtle readers already did. Roughly one in ten numbers written with 16 or more significant digits (one in six at exactly 17), and some with an exponent past ±22 (`1e-30`), used to read as a neighbouring double: `0.9452706955539223` was stored as `0.9452706955539224`. This applied to every JSON reader (a transaction, a bulk import, a JSON-LD query's `where` and `values`), including an `xsd:decimal` or `@json` value written as a JSON number, and a SPARQL literal did not match a value written through JSON-LD.

An application that embeds `fluree-db-api` gets the same reading for its own `serde_json` parsing, because Cargo enables `float_roundtrip` for the whole build. Parsing JSON that is mostly floats takes about 20–43% longer, which makes an insert of embedding vectors about 7% slower end to end; a transaction-shaped document parses as fast as before.

Data already stored is not rewritten; see [Data written by an earlier release that reads differently](#data-written-by-an-earlier-release-that-reads-differently).

#### A decimal reads back without trailing zeros, and `-0.0` as `0.0`

An `xsd:decimal` in a ledger is read as its value wherever it is written or queried. So `"1.50"^^xsd:decimal` reads back as `1.5`, and `"100.00"^^xsd:decimal` as `100`. A double or float `-0.0` reads back as `0.0`. The index has always stored them this way, but a value written since the last index build was held as written. A query printed `1.50` until the ledger was indexed and `1.5` after, with no write in between.

Every write lane now reads these values the way the index does, as do a commit read back from storage and a query constant (`VALUES`, `BIND`, a pattern's object). A number an update computes, with a cast or arithmetic, is stored as its value too. So a value prints the same before and after indexing. In a query's results a computed number keeps the scale it was computed with: `xsd:decimal("1.50")` prints `1.50`, as `1.50 + 1.50` prints `3.0`. Matching is unchanged: `1.50` and `1.5` were already one value for `=`, a pattern's object, `DISTINCT` and `GROUP BY`. Commits written by an earlier release keep their text, and are read as values.

To show a decimal at a fixed scale, such as a price as `1.50`, format it when displaying it. See [A number is its value](#rdf-11).

A SHACL constraint that reads a decimal's lexical form (`sh:pattern`, `sh:minLength`, `sh:maxLength`) now sees the stored value's form when the value is written, as it already did when indexed data was validated again. So a shape that checks a decimal's scale, such as `sh:pattern "^[0-9]+\\.[0-9]{2}$"` on a price, refuses `20.00` and `19.90`, which it used to accept. Check the value's range (`sh:minInclusive`, `sh:maxInclusive`) instead, or store a formatted price as a string.

#### A float is stored at single precision (breaking)

An `xsd:float` is now stored as the single-precision value XSD defines. Earlier releases stored it at double precision, so `"0.1234567890123"^^xsd:float` printed as `1.234567890123E-1` while arithmetic used `0.12345679`, and `"3.4e39"^^xsd:float` was a finite value that the cast `xsd:float("3.4e39")` made `INF`. Now the first reads back as `1.2345679E-1` and the second as `INF`, on every write surface and for a query constant.

A float a query computes, such as `xsd:float("0.5")` or `?f + 0` for a float `?f`, is now the same term as the stored float. It matches the stored value in a pattern, in a join and in `GROUP BY`, and prints the same: `1.0E0` where it printed `1`. `xsd:string()` of a float still follows the XPath cast rule, so `xsd:string("1.0E0"^^xsd:float)` is `"1"`.

Commits written by an earlier release are read at single precision too, and a ledger's first 5.0 index build rebuilds the index from its commits, so after that build every float is stored this way. Until then, see [Data written by an earlier release that reads differently](#data-written-by-an-earlier-release-that-reads-differently).

#### JSON-LD term definitions coerce values as JSON-LD 1.1 defines

A transaction, a bulk import and a JSON-LD query now read these term definitions as JSON-LD 1.1 does. A document that uses one writes different values than it did:

- **`"@type": "@vocab"`**: a string value is an IRI (a term, a compact IRI, or relative to `@vocab`, else `@base`). It was stored as a string.
- **`"@type": "@json"`**: the whole value is one JSON literal. A number, boolean or string was stored as an `xsd` value, and an array was split into separate values, its objects becoming nodes. A string is the JSON string, so `"5"` is not the number.
- **`"@language": null`** on a term: its strings are untagged. They took the default language.
- **A default `@language` with a datatype**, from the term or the value object: the datatype wins and the value has no language. The document was refused.
- **`"@container": "@index"`**: the map's values are the property's values and the keys are dropped. The map was stored as a blank node with the keys as its properties.
- **A term defined as `null`, or with `"@id": null`**: its property is dropped, and so is a `@vocab` value or `@type` that names it. The bare `null` form failed to parse, and the `"@id": null` form wrote the key as a property relative to `@vocab`.
- **A property-valued `@index`** (`"@index": "<property>"`): an index map under such a term is refused. Its keys were dropped silently.

A JSON-LD `where` clause reads a `@vocab` and a `@json` term the same way, so a pattern written under the context of the insert matches what the insert wrote: `"status": "Active"` looks for the IRI, and `"doc": 5` for the JSON literal `5`. A variable, and a value object (`{"@value": ...}`), keep their meaning under a `@json` term. A pattern on a term defined as `null` is refused. A map in `where` stays a node pattern under an `@index` term: to match a value written through an index map, write the value itself (`"m": "x"`, not `"m": {"a": "x"}`).

On a term typed `@json`, `"doc": null` stores the JSON literal `null`, and the same `where` pattern matches it. The JSON string `"null"` is a separate value. A bare `null` on an ordinary property writes no fact. If the `@json` term also declares `"@container": "@list"`, the whole JSON document is the list's only member. For example, `"doc": []` stores a one-member list containing the JSON array `[]`.

Data already stored is not rewritten; see the next section for what that means for values these terms wrote before.

#### Data written by an earlier release that reads differently

No stored format changes. These kinds of earlier data behave differently after the upgrade:

- **A config with two values for one setting-group pointer** (for example two `f:shaclDefaults` or `f:policyDefaults` groups on the config subject, typically a split config plus a corrected one written beside it). The reader now uses the non-empty group whose IRI sorts lowest; earlier releases could pick an empty one. A SHACL or policy group that had no effect therefore takes effect, including a stored `f:defaultAllow false`. Ledger info reports this as `ambiguous-pointer`. Remove the group you do not want, in the config graph.
- **Edges written through a reverse-defined term** (a context term with `"@reverse"`). With `"childOf": {"@reverse": "ex:child"}`, the node `{"@id": "ex:kid", "childOf": {"@id": "ex:mom"}}` means `ex:mom ex:child ex:kid`. Earlier releases stored `ex:kid ex:child ex:mom`, as if the term were not reversed. The term is now read as JSON-LD defines it, so the same document no longer reaches an edge an earlier release stored: deleting with it does nothing. To repair a predicate that was written only through a reverse term, flip its edges once, for example `DELETE { ?s ex:child ?o } INSERT { ?o ex:child ?s } WHERE { ?s ex:child ?o }`. If it was also written in the forward direction, select only the edges the reverse term wrote.
- **Values written through a `@vocab`, `@json` or `@index` term** (see [JSON-LD term definitions coerce values as JSON-LD 1.1 defines](#json-ld-term-definitions-coerce-values-as-json-ld-11-defines)). They keep the shape the earlier release stored, and the same context now reads and writes the new one, so a `where` pattern, a delete or an upsert written through the term no longer reaches them. A string stored through a `@vocab` term becomes the IRI with one update, here for terms relative to `http://example.org/`: `DELETE { ?s ex:status ?old } INSERT { ?s ex:status ?new } WHERE { ?s ex:status ?old FILTER(isLiteral(?old)) BIND(IRI(CONCAT("http://example.org/", STR(?old))) AS ?new) }`. Values stored through a `@json` or an `@index` term have no general rewrite (a split array does not record which values it held together): delete them by the property's full IRI and write the documents again.
- **Properties, types and datatypes written under a `@vocab` that ends in neither `/` nor `#`** (see [A JSON-LD `@vocab` is taken as written](#a-json-ld-vocab-is-taken-as-written-breaking)). An earlier release stored them under the vocabulary with a `/` added. If the stored IRIs are the ones you meant, as under an `http(s)` vocabulary they usually are (`http://example.org/ns/name`, `https://schema.org/name`), add the `/` to the context's `@vocab` (`"@vocab": "http://example.org/ns/"`) and leave the data as it is. Otherwise, as under a `urn:` vocabulary, rename the properties once, here for `urn:ex:`: `DELETE { ?s ?p ?o } INSERT { ?s ?q ?o } WHERE { ?s ?p ?o FILTER(STRSTARTS(STR(?p), "urn:ex:/")) BIND(IRI(CONCAT("urn:ex:", STRAFTER(STR(?p), "urn:ex:/"))) AS ?q) }`. Then the types and other values written through the vocabulary (`@type`, and a `@type: @vocab` term): `DELETE { ?s ?p ?o } INSERT { ?s ?p ?n } WHERE { ?s ?p ?o FILTER(isIRI(?o) && STRSTARTS(STR(?o), "urn:ex:/")) BIND(IRI(CONCAT("urn:ex:", STRAFTER(STR(?o), "urn:ex:/"))) AS ?n) }`. The second also rewrites a reference to a node whose `@id` was written under `urn:ex:/`, while the node itself keeps its id, so run it only if no ids were written that way. Then the datatypes written through the vocabulary (a value object's `@type`): `DELETE { ?s ?p ?o } INSERT { ?s ?p ?n } WHERE { ?s ?p ?o FILTER(isLiteral(?o) && STRSTARTS(STR(DATATYPE(?o)), "urn:ex:/")) BIND(STRDT(STR(?o), IRI(CONCAT("urn:ex:", STRAFTER(STR(DATATYPE(?o)), "urn:ex:/")))) AS ?n) }`. A list on a renamed property comes back as its members without their order; write such lists again.
- **Properties and datatypes written through a scoped context's term** (see [A JSON-LD scoped context's term takes the vocabulary in effect](#a-json-ld-scoped-contexts-term-takes-the-vocabulary-in-effect-breaking)). An earlier release stored each as the plain name. Rename it once, with an update that has no `@context`, so the key reads as the stored plain name; here for `bar` under the vocabulary `http://example.org/`: `{"where": {"@id": "?n", "bar": "?o"}, "delete": {"@id": "?n", "bar": "?o"}, "insert": {"@id": "?n", "http://example.org/bar": "?o"}}`. A property named by the term's `@id` or `@reverse` renames by the same update, with its stored name in place of `bar`. A datatype it wrote was stored as the plain name too; retype its values once, here for `myType`: `DELETE { ?s ?p ?o } INSERT { ?s ?p ?n } WHERE { ?s ?p ?o FILTER(isLiteral(?o) && STR(DATATYPE(?o)) = "myType") BIND(STRDT(STR(?o), <http://example.org/myType>) AS ?n) }`.
- **Nodes stored under a keyword-form IRI such as `@alice`** (see [A JSON-LD scoped context's term takes the vocabulary in effect](#a-json-ld-scoped-contexts-term-takes-the-vocabulary-in-effect-breaking)). A JSON-LD write can no longer name them, so match them by a filter. This update moves a node's statements to `ex:alice`: `{"@context": {"ex": "http://example.org/"}, "where": [{"@id": "?s", "?p": "?o"}, ["filter", "(= (str ?s) \"@alice\")"]], "delete": {"@id": "?s", "?p": "?o"}, "insert": {"@id": "ex:alice", "?p": "?o"}}`. This one moves the references to it: `{"@context": {"ex": "http://example.org/"}, "where": [{"@id": "?x", "?p": "?s"}, ["filter", "(= (str ?s) \"@alice\")"]], "delete": {"@id": "?x", "?p": "?s"}, "insert": {"@id": "?x", "?p": {"@id": "ex:alice"}}}`.
- **A JSON number an earlier release read as a neighbouring double** (see [A JSON number reads as the nearest double](#a-json-number-reads-as-the-nearest-double)). It keeps the double it was stored as, and an `xsd:decimal` its changed digit, so a JSON-LD pattern or delete that names the number no longer reaches it, inserting the same document again adds a second value beside it, and an upsert replaces it with the nearest double. Fluree cannot tell such a value from one sent as written: upsert the source documents again to repair a property, or match within a tolerance, for example `FILTER(ABS(?v - 0.9452706955539223e0) < 1e-15)`.
- **Facts an update stored under a fallback namespace code.** A `where` constant in a namespace the ledger had not seen yet was stored under a fallback code, so once the namespace got its own code, a lookup by the IRI missed those facts. Every IRI an update writes is now stored under its canonical code. Facts already stored the fallback way stay split from the IRI's other facts; there is no migration.
- **Whole doubles written by a client that keeps the `.0`** (see [A JSON-LD number is typed by its value](#a-json-ld-number-is-typed-by-its-value-breaking)). The same client now writes integers for those values, so the property holds both. To make the stored values integers as well, convert them once, here for `ex:price`: `DELETE { ?s ex:price ?old } INSERT { ?s ex:price ?new } WHERE { ?s ex:price ?old FILTER(DATATYPE(?old) = xsd:double && ?old = FLOOR(?old) && ABS(?old) < 1e21) BIND(xsd:integer(?old) AS ?new) }`. A whole double becomes the integer (merging with an equal integer already stored), and `2.5` stays a double. To keep the property's values doubles instead, type them `xsd:double` in the client's context.
- **Values written as value objects under a default `@language` or a typed term** (see [A JSON-LD value object is taken as written](#a-json-ld-value-object-is-taken-as-written-breaking)). They hold the language or datatype the earlier release gave them, which the same document no longer writes. A stored value does not record whether it came from a value object or a bare value, so there is no general rewrite: convert a property only where every value it holds in that language or datatype was written as a value object with a string `@value`. Here for `ex:t`, written under `"@language": "en"`: `DELETE { ?s ex:t ?old } INSERT { ?s ex:t ?new } WHERE { ?s ex:t ?old FILTER(LANG(?old) = "en") BIND(STR(?old) AS ?new) }`. For `ex:n`, written as `{"@value": "5"}` under a term typed `xsd:integer`, the same update on `ex:n` with `FILTER(DATATYPE(?old) = xsd:integer)` in place of the `LANG` test. `STR` gives the stored value's canonical form, so a value written `{"@value": "05"}` becomes `"5"`, which the document still does not write. A number or boolean `@value` is typed by its value now, not by its term: an integer `@value` under an `xsd:integer` term is unchanged, and `{"@value": 5}` under a term typed `xsd:decimal` was a decimal and is now an integer (`{"@value": 1.5}`, a double). To keep the stored values instead, give the value objects their language or datatype.
- **A float with more digits than single precision holds, in an index an earlier release built** (see [A float is stored at single precision](#a-float-is-stored-at-single-precision-breaking)). Until the ledger's first 5.0 index build, such a value prints as the earlier release stored it, a pattern or delete that names the value does not reach it, and a delete of it takes effect once the index is rebuilt. Run `fluree reindex <ledger>` to rebuild sooner, on each branch. A float such as `0.5` or `3.14`, written as the shortest form of a single-precision value, is stored as before; only a value single precision cannot hold changes.
- **Vectors of more than one length on one property.** An earlier release could store vectors of several lengths on one property in one graph. Writes to such a property refuse any further length (see [A property keeps one vector length per graph](#a-property-keeps-one-vector-length-per-graph)). To fix it, export the ledger and import it into a new one, keeping one length per property or moving the others to another property.

`@annotation` on a value of a reverse property (inside `@reverse`, or under a reverse-defined term) now annotates the edge in the direction it is stored.

#### A JSON-LD array or map `@value` needs a `@json` or `@vector` type

A value object whose `@value` is an array or a map is refused unless its own `@type` is `@json` (or `@vector`, for an array): `{"@value": [0.5, 0.25]}` under an untyped term has no literal to stand for. A transaction refused it already, with a message that named no fix, and a bulk import and inline shapes dropped the value without an error, as a bulk import did a map typed `@vector`. Each now refuses it with a message that names the `@type` to add. A ledger built by an earlier bulk import holds nothing for such a value, and nothing records that it was dropped: to restore one, write it again with the `@type` it needs.

#### Graph-source requests are checked strictly (breaking)

Every Iceberg route, `sql/map` and every Delta route now reads its connection, auth and storage identity through one codec, and refuses with `400` (`err:api/InvalidGraphSourceConfig`, the message naming the field, never its value) requests an earlier release accepted:

- **An unknown field**, at the top level or inside a structured `catalog`, `io`, `auth` or `unity`. An earlier release ignored it, so a misspelled field (`warehose`, `auth_bearer_tokn`) did nothing and the source was registered without it. A route still ignores a field that another route of the same kind takes (`depth`, `table`, `name`, `r2rml`, …), so one body can go to browse, preview and map in turn: see [Iceberg connection](../api/endpoints.md#iceberg-connection) and [Delta catalog routes](../api/endpoints.md#post-api_base_urldeltacatalog-and-deltar2rml).
- **Auth given two ways, or only partly.** On `sql/map`, OAuth2 used to win silently over a bearer token, and an OAuth2 token URL without its secret registered the source with no auth.
- **An environment variable the operator does not list** in [`FLUREE_GRAPH_SOURCE_SECRET_ENV_VARS`](../operations/configuration.md#iceberg--r2rml-graph-source-tuning), for every `_env` field and `{"env_var": …}` on every route. `azure_client_secret_env` on the Delta routes skipped the list before.
- **A catalog that states its `type` and is not that type**, such as `{"type": "direct", "uri": …}` with no `table_location`, which was read as a REST catalog.

Registration also refuses what every query of the source would refuse, where it used to register a source that could not be read: a mapped Direct location that names no namespace and table, and a source whose storage the operator's host-identity policy refuses (`403`, `err:auth/HostIdentityRefused`; the policy allows every host identity unless [`FLUREE_GRAPH_SOURCE_HOST_IDENTITIES`](../operations/configuration.md#iceberg--r2rml-graph-source-tuning) or `FLUREE_GRAPH_SOURCE_AMBIENT_BUCKETS` is set).

Google identity failures have their own codes where they were `500` (`err:system/InternalError`) on a query and `400` (`err:system/ConfigError`) on a preview: `err:auth/GoogleTokenExchange` (`401`, `403` or `502`), `err:auth/GoogleCredentialsInvalid` (`400`), `err:auth/HostIdentityRefused` (`403`) and `err:catalog/QuotaProjectRequired` (`403`). See [Errors](../api/errors.md).

A `fluree sql map --remote` from this release sends a bearer token or OAuth2 client credentials as the flat fields, which an earlier server reads; a Google identity or an `_env` secret it sends is not read by an earlier server, which registers the source with no auth. A `fluree iceberg map --remote` from this release sends the structured `catalog` and `io`, which an earlier server does not read: it refuses the request with `400` (no `catalog_uri`). Use a CLI of the server's release against an earlier server.

#### Lists in SPARQL updates and RDF text are stored as lists

A `( … )` in a SPARQL update, and a list spelled out as `rdf:first`/`rdf:rest` triples over the document's own blank nodes in a Turtle, TriG or N-Triples insert or upsert or in a SPARQL update, used to be stored as those triples. They are now stored as a list, as a JSON-LD `@list` is, so `ex:s ex:items ?o` binds the members and `rdf:rest*/rdf:first` finds nothing for them. Lists already stored as triples stay triples, and read as them; [converting them](../operations/upgrading-from-4.2.md#lists-stored-as-triples) stores them as lists. A bulk import (`fluree create --from`) now stores a spelled-out list as a list too, so importing the same file again binds `ex:s ex:items ?o` to the list's members rather than its head node. Ledgers imported earlier keep their triples; [converting them](../operations/upgrading-from-4.2.md#lists-stored-as-triples) stores them as lists. See [Lists](../query/sparql.md#lists).

- A second, different list on one subject and property used to merge into the first. It is now stored beside the first, as its triples. Inserting the same members in the same order restates the stored list, and an upsert replaces it.
- A CONSTRUCT whose template repeats the WHERE triple that read a list, and DESCRIBE, write the list as `( … )` or `{"@list": [...]}`, in order and with repeats; they wrote its members as repeated values. `fluree export` writes lists the same way, in list order; it wrote them as repeated values in index order.
- OWL 2 RL reasoning reads list axioms written as a Turtle `( … )` or a JSON-LD `@list`. It used to read only lists stored as triples, so such axioms were ignored.

#### A second list on a property is stored as a list

A second, different list on one subject and property used to be stored beside the first as its triples. It is now stored as a list of its own, as the first is: `ex:s ex:items ?o` binds its members, and it is written whole and in order wherever the first is. A second list already stored as its triples stays so, and reads as those triples. See [Writing lists](../query/sparql.md#writing-lists).

#### Deleting a value a list repeats deletes every entry holding it

A delete naming a value, without a list position, used to delete the first entry of a list holding it, unless its WHERE clause handed each stored entry over (`DELETE { ex:s ex:items ?o } WHERE { ex:s ex:items ?o FILTER(?o = 1) }`), which deleted every one. It now deletes every entry of a list that holds the value, and the value where it is also stored beside the list, however it is written: SPARQL `DELETE DATA`, `DELETE WHERE`, a WHERE with `VALUES`, and a JSON-LD `delete`. A value that is no list entry is deleted as before. To remove one entry of a list that repeats a value, upsert the list.

#### A list in a delete names the whole list

A `@list` in a JSON-LD `delete` used to delete, at each of its positions, the entry of the property's list holding that member there: `{"@list": ["a"]}` deleted the first entry of `("a" "b" "a")`. It now names a list as a delete names a value: it deletes the property's lists that are it, the same members in the same order and no more, each whole, and nothing else. In an update with a `where`, each solution's list is matched on its own. A `( … )` in a SPARQL `DELETE WHERE` used to match only a list stored as its triples. It now matches every list that is it, and deletes each whole; its members may be variables. To remove one entry of a list, upsert the list. See [Lists](../transactions/retractions.md#lists) and [Writing lists](../query/sparql.md#writing-lists).

#### An update keeps a stored triple it both deletes and inserts

An update's templates are instantiated once per `WHERE` solution. A stored triple deleted on more solutions than it was inserted on used to be retracted; it now stays, as SPARQL 1.1 Update's `(DS − D) ∪ I` defines. A stored triple an update deletes and re-inserts as it is no longer commits anything. A ledger that already ran the first shape keeps that retraction as an ordinary commit: the fact stays gone until it is inserted again. See [Idempotent](../transactions/retractions.md#idempotent).

#### A retraction and an assertion of one fact at one `t` read as the assertion

A commit can hold a fact retracted and asserted at the same `t` (one pulled from elsewhere, or one an earlier release wrote). Such a pair used to read as absent on some paths, such as live reads and incremental index builds, and present after a full rebuild. It now reads as present everywhere: in queries, time travel, stats and class-based policy. Nothing on disk changes. A value an earlier incremental build already dropped this way comes back at the next full rebuild (`fluree reindex`, see [Reindex](../indexing-and-search/reindex.md)). Rebase replays such a commit as its assertion, and revert restores what held before the commit. Local writes never produce such a pair; one that would is refused with an internal error (HTTP 500).

#### Writes name facts as storage keeps them

- A `DELETE DATA` or a JSON-LD `delete` that names a stored ill-typed literal (such as `"2024-02-30"^^xsd:date`) by its text used to delete it. It is now refused, as an insert of it is. Bind it through a variable instead, or replace the property's values ([Text That Is Not a Value of Its Datatype](../concepts/datatypes.md#text-that-is-not-a-value-of-its-datatype)).
- A `dateTime` or `time` written past the microsecond used to keep every digit until the ledger was reloaded or indexed, and six after. It now keeps six fractional digits from the moment it is read, on every write path and in query constants, as the SPARQL 1.1 Query deviation above describes. A `DELETE DATA` naming such a value as it was written now finds it after a restart.
- An integer too large for 64 bits keeps the XSD subtype it was written with, in the index as in novelty: `"18446744073709551615"^^xsd:unsignedLong` and the same value as `xsd:integer` are two terms. It used to read back from the index as `xsd:integer`, and two subtypes of one value were one fact. Deleting and re-inserting one, or an identical re-upsert, commits nothing and keeps it. A `DELETE DATA` naming it under another subtype deletes nothing, and a `BIND(?o AS ?v)` of it keeps its subtype. See [Integers too large for 64 bits](#integers-too-large-for-64-bits-keep-their-subtype).
- A Turtle or TriG upsert with blank nodes whose spelling differs from what is stored (`1` against `"1"^^xsd:integer`, tag case, a statement written twice) mints its blank nodes once more on the first upsert after the upgrade. Later upserts of the same document commit nothing. The orphan query in [How RDF Text Is Read](../transactions/turtle.md#how-rdf-text-is-read) lists the earlier nodes.

#### A ledger's own address names its default graph in every graph position

Graph and dataset references now resolve through one table ([The ledger's own address in a graph position](../concepts/datasets-and-named-graphs.md#the-ledgers-own-address-in-a-graph-position)). What changes on a ledger `mydb:main`:

- A write to `GRAPH <mydb:main>`, in any spelling (a template, a data quad, a TriG block, a bulk-import block), used to write a graph named by that text. It now writes the default graph, and `GRAPH <mydb:main#http://ex.org/g>` writes the graph `http://ex.org/g`. A write to the address with a time (`mydb:main@t:1`) is refused (400). `COPY`, `MOVE` or `ADD … TO <mydb:main>` with no graph registered there is refused (400): name the default graph `DEFAULT`.
- `GRAPH <urn:fluree:mydb:main>` or `GRAPH <mydb>` in a query, and `GRAPH <mydb:main>` in an update's `WHERE`, read the default graph. They used to read a graph registered under that text.
- A `USING` graph the ledger does not have contributes nothing, so `DELETE … USING <typo> WHERE …` deletes nothing. It used to read the default graph.
- Under a SPARQL `BASE`, a bare ledger name in `FROM <mydb>` is a relative IRI and resolves against the base; name the branch (`mydb:main`).
- Statuses: an unknown graph in a dataset clause is 404 `err:db/GraphNotFound` (it was 500). A malformed address, an empty `from`, a pinned `FROM` on a view, and a JSON-LD dataset on a view that names anything but the view's own ledger are 400 (the last used to be ignored). `SERVICE` to a ledger outside the dataset is 400, with no rows under `SILENT`; it used to answer from the current dataset. A nameservice lookup that fails inside a query is 500 `err:system/NameServiceError`.
- `fluree query --remote … --at` posts the query as written to the pinned path: a SPARQL query with its own `FROM` is accepted (it was refused), and a JSON-LD `from` naming a graph is kept (it was overwritten). See [fluree query](../cli/query.md).

Earlier data:

- A branch whose name begins with `/`, which v4.0.0 through v4.2.1 could create, can no longer be addressed. Its data is intact; export it (`fluree export L:/branch`) with the release you run before upgrading. The branch stays part of its ledger: dropping the ledger drops it with the rest, and restoring the ledger brings it back.
- A graph an earlier version registered under the ledger's address (for instance by a TriG block `GRAPH <mydb:main> { … }`) keeps its data and is reached as `<mydb:main#mydb:main>`: the address, `#`, and the IRI it is registered under. One registered under the address with a keyword is reached the same way, as `<mydb:main#mydb:main#config>`. `GRAPH ?g` lists it under that name, in queries and updates alike, so a `?g` binding reads it back. The graph-management verbs (`CLEAR`, `DROP`, `ADD`, `COPY`, `MOVE`) read `mydb:main#<g>` as the graph `<g>` too, so `DROP GRAPH <mydb:main#mydb:main#config>` acts on such a graph. The address alone keeps naming the graph registered under it, never the default graph, so they also reach that graph by the address itself. To move its data into the default graph:

  ```sparql
  ADD GRAPH <mydb:main> TO DEFAULT ;
  DROP GRAPH <mydb:main>
  ```

  `DROP` takes the old graph's history with it and needs an identity without a restricting policy. `CLEAR GRAPH <mydb:main>` in its place keeps the history, and works under policy.

#### Every spelling of a dataset member's address names it (breaking)

A `GRAPH <name>` (JSON-LD `["graph", name, …]`) used to read a `FROM NAMED` / `fromNamed` member only when it spelled the member's address exactly as the dataset did; any other spelling matched nothing, with no error. It now reads the member whose name spells the same address: `GRAPH <mydb:main@t:5>` reads `FROM NAMED <mydb@t:5>`, and so do `urn:fluree:mydb:main@t:5`, and `mydb:main#http://ex.org/g` for `mydb#http://ex.org/g`. `mydb` and `mydb:main`, `#default` or none, and `@iso:` or `@time:` are spellings of one address. A `?g` bound before `GRAPH ?g` is read the same way. A member keeps its name as written, and `GRAPH ?g` lists it once, under that name.

- A view's SPARQL `FROM NAMED` and an update's `USING NAMED` / `fromNamed` name graphs of one ledger, and each is now read by any name a graph position gives its graph: `mydb:main#http://ex.org/g` and `http://ex.org/g` are one graph, and `mydb`, `mydb:main` (and, on a view, `urn:default`) the default graph.
- Members that read one address at one time under one per-source policy are one member, however each is spelled: `FROM NAMED <mydb@t:5> FROM NAMED <mydb:main@t:5>` (or JSON-LD `{"@id": "mydb", "t": 5}` beside `"mydb:main@t:5"`) holds one member, named as the first is written, so `GRAPH ?g` binds each solution once, as `FROM NAMED <mydb@t:5>` written twice already did. They used to be two members, so `GRAPH ?g` bound each solution twice. A view's `FROM NAMED` and an update's `USING NAMED` / `fromNamed` that list one graph by two of its names (`<http://ex.org/g>` and `<mydb:main#http://ex.org/g>`) hold it once too.
- A pinned member still answers to its address with no time (`GRAPH <mydb>` over `FROM NAMED <mydb@t:5>`), now in any spelling, while no member's name spells that address outright. A `GRAPH` name that could mean two or more members is now refused with a 400 naming them (`GRAPH <mydb> could mean <mydb@t:5> or <mydb@t:7>; name one as the dataset clause wrote it`), instead of reading an empty graph. A name that reaches no member still reads an empty graph, and a `?g` that a row binds to a contested name still matches nothing. What changes, always in a dataset that names one ledger more than once:
  - With `FROM NAMED <mydb@t:5>` and `FROM NAMED <mydb@t:7>`, `GRAPH <mydb>` read nothing, with a 200, since pinned members were named as written ([#2007](https://github.com/fluree/db/pull/2007)). It is now a 400.
  - With `FROM NAMED <mydb@t:5>` and `FROM NAMED <mydb:main@t:7>`, `GRAPH <mydb>` used to read the first and `GRAPH <mydb:main>` the second, as two texts. Both are now a 400. Name each member by its pin (`GRAPH <mydb@t:5>`).
  - With `FROM NAMED <mydb:main@t:5>` and `FROM NAMED <mydb>`, `GRAPH <mydb:main>` used to read the pinned member, by its text minus the pin. It now reads the member named `mydb`, whose address it spells.
  - JSON-LD members whose `@id`s spell one address with different times or per-source policies (`{"@id": "mydb", "t": 5}` beside `{"@id": "mydb:main", "t": 7}`) are each read by their own `@id`; another spelling that could mean either is now a 400 rather than an empty graph.
- A JSON-LD member's `graph` and `t` / `at` keys are part of the address it answers to, as a graph or pin written into its `@id` is: `{"@id": "mydb", "graph": "http://ex.org/g"}` answers to `GRAPH <mydb#http://ex.org/g>`, and `{"@id": "mydb", "t": 5}` to `GRAPH <mydb@t:5>`. Its `@id` as written stays its name.
- A JSON-LD `fromNamed` alias that spells an address another member answers to is refused with a 400, however it spells it: `"mydb"` or `"urn:fluree:mydb:main"` beside a `mydb:main` member, or `"mydb"` beside `mydb@t:5`. Only an alias written exactly as a member's `@id` was refused before; the others made two spellings of one address read two members. The members that answer to another spelling are the `fromNamed` members without an alias, and a graph source in the default graph. An alias may still spell the address of its own member, of an aliased member, or of a `from` ledger. An update's `fromNamed` alias that a graph position reads as another listed graph (`mydb:main#http://ex.org/g2` beside `http://ex.org/g2`) is refused likewise.

#### Datalog rules derive into named graphs and read the commit time

- A stored JSON-LD rule whose insert names a graph (`{"@id": "ex:g", "@graph": [ … ]}`, or `"@graph": "ex:g"` on an insert node) used to derive into the default graph. It now derives into `ex:g`, and if the ledger has no graph `ex:g`, every datalog query on the ledger fails with an error naming it. Create the graph, or remove the graph name from the rule. See [Named graphs](../query/datalog-rules.md#named-graphs).
- `NOW()` and `TODAY()` in a rule body return the commit time (or the query's `reasoningTime`) instead of the wall clock. On a snapshot with no commit time, a program that calls them needs `reasoningTime`. See [Fixpoint evaluation](../query/datalog-rules.md#fixpoint-evaluation).
- A run whose budget leaves a negating or aggregating rule unfinished fails with an error naming the rule; it used to answer from partial input. Positive programs still answer capped.
- Under `rdfs` or `owl2ql` without `owl2rl`, a program with a rule that negates or aggregates is refused with an error naming the rule, also when the modes come from `f:reasoningDefaults`. Add `owl2rl`, or drop the negation or aggregate.
- Reasoning keys are read one by one, each from the top level when it is there, else from `opts`. A top-level `reasoningBudget` or `reasoningTime` beside `opts.reasoning` used to make the top level the only source and drop the mode without a word.

#### A datalog rule body reads only its own ledger's graphs (breaking)

A `GRAPH <iri>` in a rule body naming a graph the ledger has never had (a typo'd IRI, or a graph not yet written) or has dropped by the query's `t`, another ledger, a graph source or a system graph used to match nothing, so a `NOT EXISTS` over it held for every subject. The query now fails with a 400 naming the rule and the graph. A query whose default graph merges several graphs (two ledgers in `from`, two graphs of one, or a [union default graph](../concepts/datasets-and-named-graphs.md#union-default-graph)) and has rules to run fails the same way, instead of running them over the first graph only, and so does a query with no default graph and several named graphs (only `fromNamed`), instead of running them over the first named graph's ledger. That includes rules the ledger's config runs (`f:reasoningDefaults` with datalog) for a query that asked for no reasoning: a multi-ledger query on such a ledger now fails until it reads the other ledgers through `fromNamed`, or sends `"reasoning": "none"` where the ledger's `f:overrideControl` allows it. On a ledger whose config also turns on `f:unionDefaultGraph`, and which has a named graph, every query with rules to run fails until it sends `"opts": {"unionDefaultGraph": false}` (a query can always do this) or `"reasoning": "none"`. A rule set that reads a graph before the graph has data fails until the graph exists. See [What a body can read](../query/datalog-rules.md#what-a-body-can-read).

#### Materialization and property paths are charged fuel

A query that materializes (OWL 2 RL or datalog) now pays fuel for it; a query served from the reasoning cache doesn't. A query with a fuel limit can therefore fail while materializing, and a cancelled or out-of-fuel run caches nothing. Every property-path query pays fuel for the edges it reads and the rows it emits. A client disconnect or a query timeout now fails a query that is still materializing. Raise the fuel limit of queries that start failing. See [What Is Fuel?](../query/tracking-and-fuel.md#what-is-fuel).

#### Compact graph names in JSON-LD expand against the context

A compact graph name in a JSON-LD `where` (`["graph", "ex:g", …]`) now names the expanded IRI when the query's `@context` defines `ex`. It used to be matched as written. A name that is not an IRI, such as a `fromNamed` alias or a ledger or graph-source name, is kept as written. Two consequences to check before upgrading:

- A stored JSON-LD `f:query` policy that named its graph compactly evaluated against no graph and denied. It now reads the graph, and may grant.
- An update whose `where` named its graph compactly committed nothing. It now writes.

#### A property keeps one vector length per graph

In each graph, every vector a property holds has the length of the first vector it received there, and retracting vectors does not reset it. A write of another length is refused with `Invalid vector` (HTTP 422, `err:db/InvalidTransaction`), and a bulk import stops with it. To keep embeddings of two lengths, such as two models', put them on two properties or in two graphs. See [Length](../indexing-and-search/vector-search.md#length). For a ledger that already holds two lengths, see [Data written by an earlier release](#data-written-by-an-earlier-release-that-reads-differently).

#### A ledger whose index store fails to load answers with the failure

A ledger whose binary index store failed to load used to be cached without the store until a restart. Writes that read nothing from the index committed without the checks that need it. The load now fails with its own error (HTTP 500). Requests within a short window get that error without loading again, and the next request after it loads again, so the ledger heals without a restart. A write on a state whose index is older than the ledger's is refused with HTTP 503 `err:db/IndexNotLoaded`, which can be retried; it used to be refused only for a vector write. See [Errors](../api/errors.md).

#### A server or Python process locks its file storage directory

A transaction server (`fluree server run` or `start`) and Python's `connect()` now take an exclusive lock on `<root>/.fluree-lock` for as long as they hold the directory. A second server or Python process on the same directory is refused, with `err:system/StorageInUse` (HTTP 423) or `fluree.DatabaseInUseError`; it used to open the directory beside the first, uncoordinated. A filesystem that cannot lock (some network and FUSE mounts) now fails to open; set `FLUREE_STORAGE_ALLOW_UNLOCKED=true` to open it without that protection. Peers on shared storage and Raft nodes don't take the lock, and one-shot CLI commands don't either. Rust embedders opt in with `FlureeBuilder::with_storage_lock()`. See [One process per directory](../operations/storage.md#one-process-per-directory).

#### Subject dictionary leaves are front-coded (breaking for earlier 5.0 alphas)

An index this release writes stores its subject dictionary's reverse leaves front-coded (`DLR2`): each key stores only the bytes it does not share with the key before it. The subject dictionary is several times smaller, and a cold lookup of a constant IRI reads less. This release reads indexes earlier releases wrote, and an incremental build writes front-coded leaves beside the ones it finds.

The change is one-way within the 5.0 alphas. `v5.0.0-alpha.2` and `alpha.3` open an index this release wrote and fail at its first subject lookup, a query or a write, with `reverse leaf: invalid magic`. To go back to one of them, run a full reindex there ([`fluree reindex`](../cli/reindex.md)), which rebuilds the index from the commits.

Warm queries that name subjects the index holds run about as fast as before. Lookups of subjects it doesn't hold cost more: a write of new subjects takes a few percent longer, and a query naming many absent IRIs up to about 10% longer.

For Rust embedders: `ReverseLeaf::iter`, `scan_range`, `first_key` and `last_key` return `Cow<[u8]>` keys, owned for a front-coded leaf, and `ReverseLeaf::fences` returns `Option<Fences>`, `None` for a leaf a fenced scan can't read.

#### Long strings are keyed by prefix and hash (breaking for earlier 5.0 alphas)

A full build now writes the string dictionary's reverse tree with short keys for long strings: a string longer than 81 bytes is keyed by its first 48 bytes and its SHA-256, so the tree no longer holds a second copy of every long literal. Where more than 32 long strings share their first 48 bytes, the tree keys them by value instead, so a prefix search stays exact. Queries answer as before, including `STRSTARTS` and other prefix matches. A ledger whose strings are long, such as descriptions and review text, takes noticeably less storage. Looking a long string up by value hashes it, so those lookups cost a little more.

A string tree an earlier release wrote keeps its keys through incremental builds and imports, and is rekeyed at the next full rebuild ([`fluree reindex`](../cli/reindex.md)).

As with front-coded subject leaves, the change is one-way within the 5.0 alphas: `v5.0.0-alpha.2` and `alpha.3` refuse an index this release wrote when they load it, and going back to one of them means a full reindex there.

For Rust embedders: `LeafFormat::for_dict(dict)` is now `LeafFormat::for_tree(dict, scheme)`. `DictTreeReader::reverse_lookup`, `reverse_lookup_many` and `touched_leaf_addresses` take values and key them by the tree's own scheme; `reverse_range_scan` still takes and returns keys. `BinaryIndexStore::find_strings_by_prefix` returns ids in no particular order. `DictBranch` has `key_scheme` and `raw_groups` fields, so a struct literal needs `..Default::default()`.

#### Integer arithmetic past 64 bits stays exact

`xsd:integer` is unbounded, but integer `+`, `-` and `*` whose result did not fit 64 bits used to fail, which left the row unbound: `SUM(?a + ?b)` could come back short, with no error. A `SUM` answered by the fused scan stopped at 9223372036854775807 (`i64::MAX`). Negating or taking `ABS` of the smallest 64-bit integer wrapped around. Each now returns the exact `xsd:integer`, so a total that used to come back short or clipped counts every row. A client comparing answers with an earlier release can see larger totals for the same data.

#### Old index versions are kept by age, with a ceiling of 10

Garbage collection used to keep at least 5 old index versions whatever their age, and with no upper bound every version superseded within the last 15 minutes. The floor is now 0 and a ceiling of 10 applies. A ledger that publishes slowly keeps no old version once its last one has been superseded for 15 minutes. One that publishes fast keeps at most 10 old versions, so a query still reading an older version can lose its files. Time travel does not depend on old versions. To keep a floor, set `--gc-max-old-indexes` (`FLUREE_GC_MAX_OLD_INDEXES`, `gc_max_old_indexes`). For ledgers that publish fast and serve long queries, raise `--gc-hard-max-old-indexes`. See [Index Retention](../indexing-and-search/background-indexing.md#index-retention).

The `Garbage collection complete` log line's `retained_count` is replaced by `retained`, `retention_target`, `past_target` and, when the walk stopped early, `stopped_by`. A pass that releases nothing while versions are past the target logs `Garbage collection released nothing` at `INFO`. Update alerts that read `retained_count`.

`fluree branch list`, the server's branch route and the Python binding now return an error naming a branch record they cannot read. They used to return a list that left that branch out.

#### `fluree doc` ledgers move to a new graph on the next ingest

The first `fluree doc ingest` after the upgrade re-parses and re-ingests every document once, and the ledger moves to the new graph shape: `doco:Document` becomes `foaf:Document`, `doco:ListItem` goes away, and every chunk, mention, relation and structure-node IRI moves. The previous extraction is retracted in full. A triple you added to a chunk or relation node stays on that node's old IRI. Triples on the document node are unaffected, since its IRI doesn't move. An embedding model whose width differs from the one the ledger holds is refused ([Mixing models](../unstructured/concepts/vector-search.md#mixing-models)). See [What gets built](../unstructured/concepts/what-gets-built.md).

#### macOS builds need macOS 14 or later

The CLI binary and the Python wheel for Apple silicon are built for macOS 14 (Sonoma) and later; earlier releases ran on macOS 11. On an older macOS the CLI does not start, and Homebrew refuses to install or upgrade it, leaving the installed version in place. `pip install fluree` installs the last release built for macOS 11 instead; asking for a later version by number finds no wheel.

#### `fluree-track-policy` is now parsed by the server

Previously the server recognised `fluree-track-meta`, `fluree-track-fuel`, and
`fluree-track-time` but not `fluree-track-policy` — a request carrying only
that header was not treated as tracked, and the server returned the plain
untracked body. It is now parsed like its siblings, so **a request sending only
`fluree-track-policy` receives the tracked envelope** (`{"status", "result",
"policy", ...}`) where it previously received a bare result array.

Nobody could have depended on the *tracked* shape for this header, since it was
never honored. The affected case is a client that sends the header and parses a
bare array — including any `fluree` CLI older than this release talking to a
newer server, where `--track-policy` was a silent no-op. Two ways to adapt:

- Read `result` when the body is an object and the body itself when it is an
  array. This is what the CLI does, and it works against either server.
- Or stop sending the header if you do not want the tally.

`fluree-track-meta` behavior is unchanged; it has always implied policy
tracking. See [Tracking and Fuel](../query/tracking-and-fuel.md).

#### Tracked responses carry `policy_enforcement`

Tracked responses gained an optional `policy_enforcement` sibling (and an
`x-fdb-policy-enforcement` response header; on the NDJSON streaming endpoint,
an optional field on the terminal `end` record). It is additive and present
only when a non-root policy context governed the request, so clients that
ignore unknown fields are unaffected. See
[Detecting that policy was applied](../security/policy-in-queries.md#detecting-that-policy-was-applied).

#### `f:ttl` and `f:expiresAt` are lifetimes, and are refused where they are not (breaking)

`f:ttl` and `f:expiresAt` now set a value's [lifetime](../transactions/ttl.md). On an annotation of exactly one triple they are an instruction to retract that value when it comes due, and in a transaction's metadata they are a default for every value it writes. Written anywhere else, such as on an ordinary node, they are refused, as are two lifetimes for one value in one transaction. Bulk import refuses data holding them, in an annotation or a TriG `#txn-meta` block: write the values that expire with a transaction. Annotations committed before a ledger's first lifetime-aware write keep their meaning and are never treated as instructions.

#### After a removal, a ledger's raw storage needs audit access

Once a ledger's journal records a [targeted removal](../transactions/history-retention.md#targeted-removal) or a [permanent erasure](../transactions/permanent-erasure.md), its raw content is audit data: commit show, commit export, pack, and storage-proxy reads of everything but its config answer `403` without the `fluree.ledger.audit.all` or `fluree.ledger.audit.ledgers` claim. That includes the storage-proxy reads of a query peer serving the ledger. Give each such peer a token with audit access for the ledger before making a removal there, or the peer stops serving it. See [Audit access](../transactions/history-retention.md#audit-access). Ledgers without a removal are unaffected.

#### On a cluster, a removal reaches each node through replication

A removal or erasure travels to a cluster's members by the normal nameservice replication. Each node serves the journal it has learned, with no leader round trip, so a lagging or partitioned node can serve history removed elsewhere until the change arrives. A removal's receipt lists any replica that had not applied it within 10 seconds (`unacknowledgedReplicas`). A node that has applied an erasure but not yet installed it answers affected reads with a retryable `503` `err:db/ReplicaNotCurrent`. See [History retention on clusters](../transactions/history-retention.md#clusters).

#### Nameservice backends: writes present a `WriteBasis` (Rust)

For implementers of the nameservice traits. The fenced write methods (`publish_commit_fenced`, `publish_index_fenced`, `publish_index_allow_equal_fenced`, `fast_forward_commit_fenced`, `reset_head_fenced` and `compare_and_set_ref_fenced`) now take `basis: WriteBasis`. `WriteBasis` carries the fence, the erasure generation of the view the write was made from, and the source branch's view for a merge or rebase. A backend that keeps no erasure generations, which is every backend but the Raft one, checks `basis.fence` as it checked `fence` and ignores the rest. `NsRecord::write_basis()` builds one from a loaded record.

- `GraphSourcePublisher::publish_graph_source_index` takes a new `sources: &[(String, u64)]` argument, the erasure generation of each source ledger view the index was built from. Backends without generations ignore it.
- `BranchRecordStore::thaw_record` is new and required: it undoes the freeze of a soft drop whose snapshot could not be recorded.
- `AdminPublisher::clear_frozen_index` and `GraphSourcePublisher::publish_graph_source_index_allow_equal` are new, with defaults that refuse; implement them to support a purge on that backend.
- `NsRecord` gains `erasure_generation` (0 outside a cluster).

#### `Fluree::set_index_head` returns whether it set the index (Rust)

`set_index_head`, which points a ledger at an index received by pull or clone, now returns `Result<bool>`. It returns `false`, leaving the index head alone, when this storage holds an erasure of a commit in the ledger's history: the sender may have built its index from the original commit, so the ledger builds its own from the replacements.

#### Every transaction refuses an ill-typed literal (breaking)

A typed literal whose lexical form is not in its datatype's lexical space, such as `"landed"^^xsd:integer` or `"300"^^xsd:byte`, is now refused by every transaction with the error `INSERT DATA` and the JSON-LD insert already gave ("Cannot parse 'landed' as integer"), and nothing is committed. These used to store it as text under its datatype:

- an update that builds one at run time (`STRDT`, `STRDT(CONCAT(..))`, JSON-LD `str-dt`), and an `INSERT … WHERE` that copies one a ledger holds;
- Turtle, TriG and N-Triples insert and upsert, the TriG insert fallback, graph insert and graph sync;
- a JSON-LD value object typed `@json` (or `rdf:JSON`) whose string `@value` is not JSON.

Bulk import (`fluree create --from`, `fluree graph import`) still keeps such a literal as text under its datatype, so data that carries one can be loaded as written that way. A ledger that holds an ill-typed literal keeps it, reads it back with its datatype, and can delete it through a variable ([Text That Is Not a Value of Its Datatype](../concepts/datatypes.md#text-that-is-not-a-value-of-its-datatype)).

JSON-LD results (a select and a graph crawl) print such a stored literal with its `@type`: `{"@value": "landed", "@type": "xsd:integer"}`. Under a datatype JSON-LD infers from a JSON number or boolean (`xsd:integer`, `xsd:double`, `xsd:boolean`, …) it used to print as a bare string, which reads back as an `xsd:string`. An `rdf:JSON` literal whose text is not JSON prints the same way, `{"@value": "not json", "@type": "http://www.w3.org/1999/02/22-rdf-syntax-ns#JSON"}`, in JSON-LD, typed JSON and agent JSON results; a query returning one used to fail with "Invalid JSON in @json value". A valid JSON literal prints as before.

#### Bulk import stored wrong `rdf:JSON` and `xsd:duration` values (data integrity)

Every release since 4.0.0 indexed the `rdf:JSON` and `xsd:duration` values of a bulk import (`fluree create --from`, and `fluree graph import` since it was added) under the wrong dictionary entry. A query read back some other text the ledger held instead of the value: a string from another statement, a file name, a hash, different from one import to the next. A JSON-LD or SPARQL result that included such a JSON value could fail with "Invalid JSON in @json value". Ledgers built by transactions were not affected. Imports now store these values as written.

A ledger built or extended by an import in an earlier release, with `rdf:JSON` or `xsd:duration` values, still holds the wrong entries in its index. The ledger's commits hold the values as written, so [`fluree reindex`](../cli/reindex.md), which rebuilds the index from the commits, repairs it; a re-import is not needed. Reindex even if the ledger has been written to since the import. A value an update copied out of such a ledger before the repair (an `INSERT … WHERE` that bound it) was written with the wrong text, and a reindex does not change it.

#### Bulk import keeps an out-of-range bounded integer as text

A bulk import stored an out-of-range value of a bounded integer type, such as `"300"^^xsd:byte`, as the number 300 under `xsd:byte`. It now keeps it as text under its datatype, as it keeps every other literal that is not a value of its datatype (see [Text That Is Not a Value of Its Datatype](../concepts/datatypes.md#text-that-is-not-a-value-of-its-datatype)), so it no longer compares equal to a number. A transaction refuses it ("Value 300 is out of range for byte").

#### Raft cluster members index the branches they own

The leader used to build every index in a cluster, after every commit. Each member now builds the branches it owns, once a commit brings a branch's novelty to `--reindex-min-bytes`, so every member needs the memory and temporary disk space an index build takes, not only the leader. A member configured with `--indexing-enabled=false` now refuses to start, since no process outside the cluster can publish its indexes; on earlier releases that flag did nothing on a cluster member. Remove it before upgrading. See [Indexing](../operations/raft-clusters.md#indexing).

#### A write cut off by a Raft leadership change answers `err:db/LeaderChanged`

A transaction forwarded to a node that had just stopped leading, or whose wait was cut off when a new leader's snapshot replaced the node's state, was answered `503` with `"@type": "err:system/InternalError"`. It is now `503` with `err:db/LeaderChanged` and a `Retry-After` header. Retry it with the same `Idempotency-Key`: the write may have committed. Clients that matched these by `err:system/InternalError` need the new type. See [Errors](../api/errors.md).

#### A `[]` inside a SPARQL `EXISTS` is a node of its own (data integrity)

An unlabeled blank node (`[]` or `[ … ]`) inside `EXISTS` or `NOT EXISTS` was read as the same node as the first one written outside it. In a query's `WHERE` such a query was refused. Elsewhere it ran and matched as if the two were one node: in a `SELECT` expression, `HAVING` or `ORDER BY`, and in an update's `WHERE`. So `INSERT { ?p ex:flag "works nowhere" } WHERE { ?p ex:knows [] FILTER NOT EXISTS { ?p ex:worksFor [] } }` flagged everyone who did not work for the node they knew, including people who work somewhere. Each `[]` is now a node of its own, as SPARQL defines.

An update of that shape run on an earlier release may have written or deleted the wrong triples. To check one, run its `WHERE` as a `SELECT` on this release: the rows it returns are the ones the update should have matched.

#### A JSON-LD `construct` template node without an `@id` is a fresh blank node (data integrity)

A node in an explicit JSON-LD `construct` template with no `@id`, such as the `{"ex:name": "?friend"}` in `{"@id": "?p", "ex:knows": {"ex:name": "?friend"}}`, could take the value of a `where` node that also had no `@id`, and then wrote triples the data does not hold. With `where: [{"@id": "?p", "ex:worksFor": {"ex:name": "?co"}}, {"@id": "?p", "ex:knows": {"ex:name": "?friend"}}]`, that template wrote `ex:alice ex:knows ex:acme` and `ex:acme ex:name "Bob"`. When no `where` node matched it up, the template node wrote nothing. Such a node is now a fresh blank node for each solution, as a `[ … ]` node in a SPARQL `CONSTRUCT` template is. A template that restated the `where` shape node for node got the `where`'s node by coincidence and now gets a blank node. To keep the `where`'s node, name it with `"@id": "?var"` in both places. `"construct": true` is unchanged. See [Solution multiplicity](../query/construct.md#solution-multiplicity-blank-nodes-and-limit).

#### `fluree doc` re-ingests every document once after upgrading

This release moves the document parser to a newer revision. The ingest skips a document only when the parser revision it was read with is the current one, so the first `fluree doc ingest` after the upgrade re-parses every document, re-embeds every chunk and re-extracts the chunks whose text changed (the extraction cache answers the rest). With a hosted embedding or extraction model, that run is billed like a first ingest. Ledgers nobody re-ingests are unchanged. The structure graph changes too: a PDF's title is a `doco:Title`, a deck's speaker notes are read, and a paragraph a page break cut is linked across it (`doc:continues`). Images in a PDF that failed to decode are listed (`doc:parseWarnings`), and a PDF is read within the parser's limits (10,000 pages, plus a memory and a work budget): past them it is read to the last page that fits, and the rest is listed in `doc:unreadPages`. 5.0.1 had no such limit, so the re-ingest can shorten a very large document. A document in any other format past the budget fails on its own, and the ingest goes on to the next. Element IRIs may shift, as on any re-extraction. See [What gets built](../unstructured/concepts/what-gets-built.md).

#### Reasoning a request cannot have is refused, not dropped (breaking)

A query that asked for reasoning it could not have used to be answered without it, and without a word: a mode it named, or rules it brought, came back as if they had derived nothing, and `"none"` came back with derived facts. Such a query is now refused with a 400 that names what it asked for and why: `err:query/ReasoningRefused`, except same-IRI rules (`err:db/InvalidQuery`). These gates refuse:

- **Reasoning overrides.** Where the ledger's config decides a request's reasoning (`f:reasoningDefaults` under an `f:overrideControl` that does not allow the request, or `f:datalogDefaults` with `f:datalogEnabled false` under one): a mode the configured modes leave out (`"reasoning"`, `opts.reasoning`, `# PRAGMA reasoning:`), `"none"` where they turn reasoning on, and datalog, by name or by `rules` or a `rulesFrom`, where `f:datalogEnabled false` applies. A query that asks for nothing, or only for modes the config runs anyway, runs as before, and datalog a config default turns on is still switched off without a word. See [Reasoning](../query/reasoning.md#configured-reasoning-a-query-may-not-change).
- **Query-time rules.** `rules` under a non-root view policy, where the ledger's config denies query-time rules to the request (`f:allowQueryTimeRules false` under an override control that does not allow the caller), and under modes the config forces on the request. The refusal under a view policy does not offer stored rules as the way around it: stored rules are administrator-controlled, and their bodies read all of the ledger's data whatever a caller's policy hides, so only administrators should write `f:rule` values. See [Policy in queries](../security/policy-in-queries.md).
- **`rulesFrom`**, new in this release, wherever query-time `rules` are refused (see [below](#a-query-can-name-the-stored-rules-it-reasons-with-pinned-rulesfrom)).
- **An inline `ontology` under a view policy.** A query's `ontology` (top level or in `opts`) under a non-root view policy, with the query's own modes or a default's: its axioms are the caller's, and under OWL2-RL they could re-express a hidden value under a visible predicate (`ex:ssn rdfs:subPropertyOf ex:identifier`). It used to run.
- **A `reasoningTime` or `reasoningBudget` under a view policy.** `reasoningTime` (`# PRAGMA reasoning-time:`) and `reasoningBudget` (`# PRAGMA reasoning-max-facts:` and its companions) under a non-root view policy. The ledger's rules read `NOW()` and `TODAY()`, and a class or `f:query` policy reads what they derive, so a restricted caller choosing the time chose what it could see (an expired grant could be read as of a time it held), and a budget low enough stopped the rules before they derived what a policy denies. Both used to be honored. For the same reason, under a non-root view policy a closure the ledger's own budget caps now fails the query with a 400 naming the cap, instead of answering from the partial closure with `capped: true`; an unrestricted caller is still answered from it.
- **An inline `ontology` or a `reasoningTime` under `Force`.** Under modes the config forces on the request, and under a `Force` reasoning wrapper the caller attaches in the Rust API (`GraphDb::with_reasoning_precedence`, `Fluree::wrap_reasoning_with_precedence`). A `reasoningTime` (`# PRAGMA reasoning-time:`) sets what `NOW()` and `TODAY()` return in the forced rules, so a caller that may not change the forced reasoning may not set it either; it used to be dropped without a word with the query's modes, and the forced rules read the commit time. That wrapper also refuses query-time `rules` and a `rulesFrom`, saying the application serving the request fixed its reasoning; it still overrides the query's modes without a word, as it documents. Rules the wrapper's own modes carry run, and the view-policy and `f:allowQueryTimeRules` gates judge only the rules the query brings.
- **Same-IRI rules.** One IRI names one rule. A rule the data ledger stores on an IRI that a rule its cross-ledger `f:rulesSource` reads also has, or a query-time rule whose `@id` is a stored rule's IRI (a compact `@id` is the IRI its context expands it to), is refused naming the rule and where each lives, whether or not the texts agree. Both rules used to run, and the tracked `rules` listed the IRI twice while `rules_fired` summed them. Errors, the tracked block and explanations name a query-time rule by that IRI too (`http://example.org/r` for an `@id` of `ex:r`; they used the `@id` as written).

Under a view policy, a query also fails when an OWL 2 RL pass fails and reasoning goes on without it, as it does when a budget caps the closure. An unrestricted caller is still answered from what the rules derive.

Where a query may override the ledger's default modes and names none, the defaults now run with what the query did send (only there; where the modes are forced, both are refused): its `reasoningTime` (`NOW()` and `TODAY()` in a rule body used to return the commit time) and its inline `ontology` (its axioms used to be dropped, so a query reading what they entail came back empty unless it also named a mode). Under a reasoning wrapper in the Rust API, that ontology replaces the one the wrapper's modes carry rather than merging with it. An explanation of a derived fact (`explain`) is gated on the request's verified identity, as a query is; it was gated as an anonymous request.

#### Rules read from another ledger run as they do in their own (breaking)

An `f:sparql` rule in the graph a cross-ledger `f:rulesSource` reads used to be skipped without a word; it now runs, as it does stored in the data ledger, so a query reasoning with those rules derives what it says. An `f:rule` value there that is neither `@json` nor `f:sparql` fails the request naming the rule (it used to be skipped too). Rules read from another ledger are checked as stored rules rather than query-time ones, and errors name them by their IRI and ledger (they ran as `_:query_rule_N`).

The tracked `reasoning` block (body, `x-fdb-reasoning` header, Python `QueryProfile.reasoning`) gains `rule_set` (a SHA-256 of the rule set), `rules` (each rule's name and the SHA-256 of its text), `rules_source` (where the stored rules were read: ledger, graph, with the `f:defaultGraph` IRI for a default graph, `t`, and for another ledger its `commit_id`) and `data` (what the run reasoned over: the queried ledger, its `t`, and the `commit_id` that produced that `t`). `rules_fired`, which the documentation described, is now reported in the body. The header leaves out the per-rule lists. An answer read from a reasoning index carries them too, beside `index`: the rules the index was computed with, and as `data` its basis. Under a non-root view policy, the block (body and header) holds only `capped`, `duration_ms`, `rule_set`, `data` and, when a reasoning index answered, `index` with its basis alone (`basisT`, `basisCommit`; not `indexId` or `generation`, which name the administrator's index): the rest names the administrator's rules or says what they do (`rules`, `rules_fired`, `rules_source`, `capped_rules`, `pending_rules`, `evaluation_time`, `capped_reason`) or counts the closure over data the policy hides (`derived_facts`, `iterations`). An explanation's `rule_set` is the same SHA-256 (it was a 16-hex-digit hash). See [Reasoning](../query/reasoning.md).

Rust API: `RulesArtifactWire::rules` carries each rule's IRI, language and source (`ImportedRule`), `parsed_rules` became `imported_rules`, and `compute_derived_facts`, `explain_derived_facts` and `load_rule_set` take the query's `ReasoningConfig` (or its imported rules) rather than its modes and rules graph. `TrackingTally::reasoning` is `Option<Box<ReasoningTally>>` (the JSON is unchanged); `TrackedQueryResponse::reasoning` is still `Option<ReasoningTally>`. `ReasoningTally::derived_facts` and `iterations` are `Option<u64>` (`None` in the tally of a request under a non-root view policy, in JSON the fields are absent); `ReasoningTally::for_restricted_view` gives that form. `ReasoningIndexTally::index_id` and `generation` are `Option` (`None` there too). `PreparedExecution` is exported from `fluree_db_query::execute` and carries `data_commit_id`, which a host that reports the tally sets between preparing and executing.

#### A query can name the stored rules it reasons with, pinned (`rulesFrom`)

`"rulesFrom": "<ledger>[@<pin>][#<graph IRI>]"` (top level or in `opts`) and SPARQL `# PRAGMA rules-from:` name the graph whose stored rules a query reasons with, at a pin (`@commit:`, `@t:`, `@time:`, `@recorded:`; the head without one). Those rules replace the queried ledger's configured stored rules for the query (its own `f:rule` values and a local or cross-ledger `f:rulesSource`); query-time `rules` still run beside them. Without a pin, the rules ledger is read at the version the rest of the request reads it at, as a configured cross-ledger `f:rulesSource` is. The tracked `rules_source` names the ledger, graph, the `t` the pin resolved to and the `commit_id` at that `t`. See [Datalog rules](../query/datalog-rules.md#3-stored-rules-named-per-query-rulesfrom).

Like query-time `rules`, a `rulesFrom` turns datalog on and is admin-only: it is refused with a 400 under a non-root view policy, on the queried ledger or on the ledger it names (the request's policy applies there as on the queried ledger: that ledger's `f:policyDefaults`, or what the request's identity or policy selects there), where the ledger's config denies query-time rules to the request, where the config sets the request's reasoning, and where it turns datalog off. A history query refuses it, and so does a write, as it refuses every reasoning key (`rulesFrom` at the top level of an update or in a write's `opts`, the pragma on a SPARQL update). A ledger or graph it names that is not there is reported as the same mistake in the query's own `from` is (404, `err:db/LedgerNotFound` / `err:db/GraphNotFound`); a configured cross-ledger `f:rulesSource` keeps its 502 for a missing upstream. A pin before the rules ledger's head is a read of its history: it is refused with a 410 (`err:db/HistoryUnavailable`) when it needs a rule a [targeted removal](../transactions/history-retention.md#targeted-removal) took out, and answers 404 when the graph it names has been dropped since, as any read as of then does. A pin resolves against the ledger the name holds now, not a copy cached here of one dropped before it. An earlier release did not read `rulesFrom`: a query carrying it ran with the ledger's configured rules (or, without a reasoning mode, none), and the `rules-from` pragma was refused as unknown.

The server authorizes the ledger a `rulesFrom` names as it authorizes a ledger in the query's `from`: a bearer token whose read scope leaves it out gets the 404 an out-of-scope `from` ledger gets, whether or not the ledger exists, on the connection and ledger-scoped query, stream and explain routes, in multi-query aliases, and on the MCP `sparql_query` tool (`# PRAGMA rules-from:` included). A `rulesFrom` that does not parse in a multi-query alias refuses the envelope, as a dataset that does not parse does.

Rust API: `ReasoningModes` gains `rules_from: Option<RulesFrom>`, and `ImportedRules` gains `origin: ImportOrigin` (`RulesSource`, beside the ledger's own stored rules, or `RulesFrom`, in place of them); `load_rule_set` reads no stored rules of the queried ledger for the latter. `fluree_db_query::parse::options::REASONING_KEYS` includes `rulesFrom`. `fluree_db_api::jsonld_read_ledgers`, `sparql_read_ledgers` and `parsed_sparql_read_ledgers` return every ledger a request reads (its dataset's and the `rulesFrom` ledger), and the `*_ledgers_beyond_dataset` functions those outside its dataset, for a host that authorizes them before running it; `EnvelopeLedgers` gains `beyond_datasets` and `read()`. `fluree_db_query::parse::options::parse_rules_from` and `fluree_db_sparql::pragma_rules_from` read a request's `rulesFrom` as the query does.

#### Buffered JSON answers are written as text

Query answers in JSON are written as text as they are formatted instead of being built as a JSON value and then serialized, wherever the two produce the same bytes: non-pretty `SELECT` answers in JSON-LD, SPARQL Results JSON, typed JSON and agent JSON, on every query route, tracked or not, and each sub-query of a [multi-query](../api/multi-query.md). Ask, `CONSTRUCT` / `DESCRIBE`, `selectOne`, hydration and Cypher JSON answers are still built as a value first. Response bodies are byte-identical, but:

- A tracked response and a multi-query envelope are sent in several pieces, with the same `Content-Length` as before.
- The server's success log lines for JSON-LD, SPARQL, history and dataset queries report `response_bytes`, the size of the body, where they reported `result_count`. Log pipelines that read that field need the new one. TSV and CSV lines keep `row_count`.

#### A response-size limit for buffered answers (off by default)

`--max-response-bytes` (`FLUREE_MAX_RESPONSE_BYTES`) refuses a buffered query answer as soon as its text passes the limit while it is written: `400` with `"@type": "err:db/ResponseTooLarge"`, and the advice to page or to use the streaming endpoint. It is unset by default, so nothing changes until it is set. Rust embedders set the same limit with `QueryExecutionOptions::with_max_response_bytes`, where `0` is no limit, as it is on the server. Terminals that write bytes or text honour it; `execute_formatted` and `execute_tracked` return a value, write no text, and do not. `FormatError` has the new variant `ResponseTooLarge`, which an exhaustive match must handle. See [Response Size Limit](../operations/configuration.md#response-size-limit) and [Errors](../api/errors.md).

#### A multi-query envelope past its size limit answers 400

A multi-query response larger than its 64 MiB limit was answered `500`. It is now `400` with `"@type": "err:db/ResponseTooLarge"`, the same code and status as a single answer past the response-size limit. The limit is configurable with `--multi-query-max-response-bytes`, and is held exactly, against the response as it is written; it was approximate, and did not count the `tracking` and `meta` members. A sub-query whose own result is past the limit is still reported in `errors` with the code `response_too_large`, with a message that names the limit. Once the finished results pass the limit, the sub-queries still running are stopped rather than run to completion. Rust: `ResponseAssemblyError` has the new variant `Json`.

#### `execute_formatted_string` writes the W3C result profile (fix)

The string terminal (and the server's ledger-scoped SPARQL Results XML responses, which use it) wrote two things the value path does not: in SPARQL Results JSON it wrote the query's compact IRIs (`ex:a`) where the format calls for absolute ones, and in SPARQL Results XML it omitted the datatype of integers, decimals, doubles, booleans and other inferable values, so `42` came back as `<literal>42</literal>`, which reads as a plain string. Both now match the value path and the synchronous formatter: absolute IRIs, and `datatype` on every literal but `xsd:string` (`with_compact_iris` still opts the JSON format back into compaction). Every string form is also written from the state the query read, as the value path is, whichever view the caller passes. Clients of `Accept: application/sparql-results+xml` see the added `datatype` attributes.

#### A tracked request for a text format answers 200, with the tally in headers

A tracked query (`fluree-track-*` or `fluree-max-fuel` headers, a `# PRAGMA meta` or `max-fuel`, or a JSON-LD query's `opts.meta` or `opts.max-fuel`) that asked for CSV, TSV, SPARQL Results XML, Turtle, N-Triples, RDF/XML, TriG or N-Quads was refused with `406` ("… is not supported for tracked queries"), so a reasoning answer its budget capped could not be told from a complete one in those formats. It is now answered `200` with the body the untracked request gets, byte for byte, and the tally in the `x-fdb-time`, `x-fdb-fuel`, `x-fdb-policy`, `x-fdb-policy-enforcement` and `x-fdb-reasoning` headers. This holds on the ledger-scoped query route (SPARQL, its `FROM` and identity-scoped lanes, and JSON-LD), for JSON-LD on the connection route, for the SPARQL protocol `GET` and for the Graph Store `GET`. Formats a route does not serve untracked are refused as before, with the same `406` tracked or not. A client that relied on the `406` to retry untracked now gets the answer on the first request. See [Tracking and Fuel Limits](../query/tracking-and-fuel.md#text-formats).

Four tracked requests that answered wrongly are fixed with it:

- The ledger route's graph-source lane (a ledger-route alias that names a mapped Iceberg, Delta or SQL source) answered a tracked SPARQL request untracked: the bare result, and no `x-fdb-*` headers. It now gets the tracked response and the headers, as the JSON-LD request already did.
- The identity-scoped SPARQL lane of the ledger route (a policy selected by `fluree-identity`, `fluree-policy`, `fluree-policy-class` or `fluree-default-allow: false`, with no `FROM` clause and no time pin) ignored tracking: a tracked request got the untracked answer and no `x-fdb-*` headers. It now gets the tracked response, as every other lane does: a JSON answer comes in the tracked response body (`status`, `result`, `fuel`, …) and a graph text format with the tally in the headers. A client that sent tracking headers on this lane and read the bare result must read `result`.
- A Graph Store `GET` of a named graph with tracking headers answered `500`: its existence probe carries the caller's headers, and its tracked answer was read as a missing boolean. It now answers.
- A tracked SPARQL `SELECT` or `ASK` sent with `Accept: application/ld+json` got SPARQL-results JSON in the tracked response's `result`, where the untracked request gets JSON-LD: tracking dropped the negotiated JSON form, on the connection route and on the ledger route's lanes. The `result` is now the body the untracked request gets, in the form `Accept` chose. A client that sent that `Accept` with tracking and read SPARQL-results JSON from `result` reads JSON-LD now.

Rust: `ViewQueryBuilder`, `DatasetQueryBuilder` and `FromQueryBuilder` have `execute_tracked_string()`, which returns `TrackedText`: the text `execute_formatted_string()` writes, with the `TrackingTally` beside it. `GraphQueryBuilder` (`fluree.graph(id).query()`) has `execute_tracked_json()`. `execute_tracked()` and `execute_tracked_json()` are unchanged, a `CONSTRUCT` / `DESCRIBE` included (still written as JSON-LD).

#### The streaming `end` record carries the reasoning outcome

A streamed answer whose reasoning budget capped the run carried no sign of it. The `end` record of `/stream/query` now has a `reasoning` block whenever a reasoning mode ran, the block a tracked `/query` response carries: `"capped": true` means the rows streamed may be missing entailments, and a caller under a non-root view policy gets the trimmed block. The field is new; clients that ignore unknown fields are unaffected. When a persisted reasoning index answered the streamed query, the block names it (`reasoning.index`: `indexId`, `generation`, `basisT`, `basisCommit`) as the tracked `/query` response does. Rust: `fluree_db_api::format::ndjson_stream::end_record` takes the reasoning tally as a new last argument. See [Streaming query](../api/streaming-query.md).

#### The CLI tracks CSV and TSV output

`fluree query --track` (and `--track-fuel`, `--track-time`, `--track-policy`, `--max-fuel`) with `--format csv` or `tsv` was refused as incompatible. It now writes the CSV or TSV the untracked query writes and prints the tally on the stderr footer, locally and against a server (which it asks with the tracking headers and the text `Accept`, and whose `x-fdb-*` headers it reads). Every tracked footer, and the NDJSON stream footer, ends with `reasoning capped (<reason>): results may be incomplete` when a reasoning budget cut the run short. Against a server that answers a tracked text request `406`, the command fails with that error. See [CLI query](../cli/query.md).

Against a server, `--format csv` and `tsv` were refused for a JSON-LD query as SPARQL-only. The CLI now asks the ledger route for the text, tracked or not, as it does for SPARQL. A query with `--at` is refused before a request is sent, in either language, since the server answers no query pinned to a time in CSV or TSV (a SPARQL one used to be sent, and failed with the server's `406`).

## Supported Data Formats

### JSON-LD

Supported JSON-LD versions:
- JSON-LD 1.0: Yes
- JSON-LD 1.1: Yes

### SPARQL

Supported SPARQL versions:
- SPARQL 1.0: Yes
- SPARQL 1.1: Yes

### RDF Formats

| Format | Read | Write |
|--------|------|-------|
| JSON-LD | Yes | Yes |
| Turtle | Yes | Yes (export, CONSTRUCT/DESCRIBE results, Graph Store `GET`) |
| N-Triples | Yes | Yes (export, CONSTRUCT/DESCRIBE results, Graph Store `GET`) |
| N-Quads | Yes | Yes (export, CONSTRUCT/DESCRIBE results) |
| TriG | Yes | Yes (export, CONSTRUCT/DESCRIBE results) |
| RDF/XML | `fluree_db_api::rdf` and Python `fluree.parse` only | Yes (CONSTRUCT/DESCRIBE results, Graph Store `GET`) |

Import accepts `.ttl`, `.nt`, `.nq`, `.trig`, and `.jsonld`/`.jsonl` files, each
with transparent `.gz` / `.zst` decompression.

Without a ledger, `fluree.parse` / `fluree.serialize` (Python) and
`fluree_db_api::rdf` (Rust) read and write Turtle, TriG, N-Triples, N-Quads,
JSON-LD and RDF/XML; see [RDF documents](rdf-documents.md).

## Protocol Support

### HTTP and TLS

The server speaks HTTP/1.1 over plain TCP. It does not terminate TLS or serve
HTTP/2 itself: put it behind a reverse proxy or load balancer for HTTPS and
HTTP/2.

## Client Support

Fluree works with:

**HTTP Clients:**
- curl
- Postman
- Insomnia
- Any HTTP client library

**RDF Libraries:**
- Apache Jena (Java)
- RDF4J (Java)
- rdflib (Python)
- N3.js (JavaScript)

**SPARQL Clients:**
- Apache Jena ARQ
- RDF4J SPARQLRepository
- Any SPARQL 1.1 client

## Platform Support

### Operating Systems

**Server:**
- Linux (x86_64, aarch64)
- macOS 14 or later (Apple silicon)
- Windows (x86_64)

**Clients:**
- Any OS with HTTP support

### Cloud Platforms

- AWS (native support)
- Google Cloud Platform (via file storage)
- Azure (via file storage)
- Self-hosted / on-premises

### Container Support

- Docker: Full support
- Kubernetes: Full support
- Podman: Supported
- Docker Compose: Full support

## Database Support

### Import Sources

Fluree can import from:

**RDF Databases:**
- Apache Jena TDB
- Virtuoso
- Stardog
- GraphDB
- Any RDF export

**Graph Databases:**
- Neo4j (via RDF export)
- Amazon Neptune (via RDF export)

**Relational Databases:**
- Via R2RML mapping
- Direct SQL query

### Export Formats

Export Fluree data to:
- Turtle, N-Triples, N-Quads, TriG or JSON-LD, with `fluree export` or the export endpoint
- SPARQL CONSTRUCT / DESCRIBE results as JSON-LD, Turtle, N-Triples, RDF/XML, TriG or N-Quads
- One graph at a time through the Graph Store Protocol

## Feature Roadmap

### Planned Features

**Query:**
- SPARQL property paths: nested transitive steps inside a composite repeated unit (`(a+/b)+`); `{n,m}` depth ranges
- SPARQL 1.1 Federation: remote `SERVICE` endpoints (local-ledger `SERVICE` is supported)
- Remote `LOAD` in SPARQL UPDATE
- GeoSPARQL: remaining OGC functions (only `geof:distance` is implemented today)
- RDF 1.2 / SPARQL 1.2: annotation-of-annotation

**Storage:**
- Additional cloud providers (GCP, Azure)
- Hybrid storage modes

**Security:**
- OAuth 2.0 integration
- SAML support
- Additional DID methods

**Graph Sources:**
- BigQuery integration
- Snowflake integration
- Elasticsearch integration

### Feature Discovery

Feature availability is documented in this compatibility matrix and by
crate feature flags; the standalone server does not expose a `/features`
HTTP endpoint.

## Browser Support

For web applications using Fluree API:

**Supported Browsers:**
- Chrome/Edge 90+
- Firefox 88+
- Safari 14+

**Requirements:**
- Fetch API support
- CORS support
- WebSocket support (for future streaming)

## Tool Support

### RDF Tools

Compatible with standard RDF tools:
- Protégé (ontology editor)
- TopBraid Composer
- RDF validators
- SPARQL editors

### Data Tools

Works with data engineering tools:
- Apache Airflow (via HTTP operators)
- dbt (via SQL proxy with R2RML)
- Apache Spark (via Iceberg)
- Pandas (via query API)

## Version Requirements

### Rust Version

Building from source uses the Rust toolchain pinned in `rust-toolchain.toml`
(currently 1.97.0), which `rustup` installs automatically.

### Dependencies

Runtime dependencies:
- None (statically linked binary)

Optional dependencies:
- AWS SDK (for AWS storage)

## Related Documentation

- [Glossary](glossary.md) - Term definitions
- [Crate Map](crate-map.md) - Code architecture
- [Getting Started](../getting-started/README.md) - Installation
