# Cookbook: SHACL Validation

SHACL (Shapes Constraint Language) is a W3C standard for defining constraints on graph data. In Fluree, SHACL shapes are evaluated **at transaction time** — invalid data is rejected before it's committed (or logged as a warning, depending on your config).

This guide covers:

- [When SHACL runs](#when-shacl-runs) — only where the ledger config enables it
- [Enabling SHACL via the config graph](#enabling-shacl-via-the-config-graph)
- [Defining shapes](#defining-shapes) — node shapes, property shapes, targets
- [Constraint patterns](#constraint-patterns) — cardinality, datatype, ranges, patterns, values, class, pair, logical
- [Subclass reasoning](#rdfs-subclass-reasoning-for-shclass) for `sh:class`
- [Predicate-target shapes](#predicate-target-shapes) — `sh:targetSubjectsOf` / `sh:targetObjectsOf`
- [Per-graph enable/disable and warn vs reject](#per-graph-configuration) modes
- [Storing shapes in a named graph](#storing-shapes-in-a-named-graph) with `f:shapesSource`
- [Validation reports](#validation-reports-fluree-validate) — `fluree validate` over a ledger or file
- [What isn't enforced yet](#not-yet-supported)

## When SHACL runs

SHACL runs only where the ledger config enables it: a graph the transaction writes is validated when its effective `f:shaclDefaults` group (ledger-wide, or the graph's override) sets `f:shaclEnabled true`, in that group's `f:validationMode`. Shapes on their own never enable validation, and a ledger with no SHACL config validates nothing (at no cost). So the first step is always to [enable SHACL](#enabling-shacl-via-the-config-graph); then transact shapes, and they are enforced from the next transaction on.

A ledger that holds shapes but enables SHACL nowhere reports `shapes present; SHACL enforcement not configured` in ledger info, and `fluree info` prints it.

The config graph itself is never validated, so a configuration change (including turning SHACL off, or pointing `f:shapesSource` somewhere else) is never blocked by the shapes it configures.

**Bulk import is deliberately exempt.** The bulk-import pipeline never runs
SHACL — it is a trusted, high-throughput load path. If your source data must
conform, validate it *before* importing — `fluree validate source.ttl
--shacl shapes.ttl` produces a full report (see
[Validation reports](#validation-reports-fluree-validate)) — so the ledger
starts clean; transaction-time validation keeps it clean from there.

The `shacl` feature must be enabled at build time (it's on by default for the server and CLI binaries). See [Standards and feature flags](../reference/compatibility.md).

## Enabling SHACL via the config graph

Writing ledger config is done via transactions into the **config graph**, whose IRI is always `urn:fluree:{ledger_id}#config`. See [Writing config data](../ledger-config/writing-config.md) for the full pattern.

### Minimal config: enable SHACL, shapes in the default graph

```trig
@prefix f: <https://ns.flur.ee/db#> .

GRAPH <urn:fluree:mydb:main#config> {
  <urn:config:main> a f:LedgerConfig ;
    f:shaclDefaults [
      f:shaclEnabled true ;
      f:validationMode f:ValidationReject
    ] .
}
```

The same settings as JSON-LD, with `"@graph": "config"` naming the ledger's config graph:

```json
{
  "@context": { "f": "https://ns.flur.ee/db#" },
  "@id": "urn:fluree:mydb:main:config:ledger",
  "@type": "f:LedgerConfig",
  "@graph": "config",
  "f:shaclDefaults": {
    "f:shaclEnabled": true,
    "f:validationMode": { "@id": "f:ValidationReject" }
  }
}
```

If the ledger already has a config subject, attach the group to it instead of writing a second `f:LedgerConfig` (which is refused); [Enabling SHACL](../ledger-config/writing-config.md#enabling-shacl) has a recipe that does either.

Notes:
- `f:shaclEnabled` defaults to `false` when a `f:shaclDefaults` section exists without it — make the enable decision explicit.
- `f:validationMode` defaults to `f:ValidationReject`. Use `f:ValidationWarn` to log violations without failing the transaction.
- With no explicit `f:shapesSource`, shapes are compiled from the **default graph** (`f:defaultGraph`, g_id=0). See [Storing shapes in a named graph](#storing-shapes-in-a-named-graph) to load from elsewhere.

## Defining shapes

Shapes are ordinary RDF — transact them like any other data. They can be written in Turtle, TriG, or JSON-LD.

### Node shape with property constraints

```turtle
@prefix sh:     <http://www.w3.org/ns/shacl#> .
@prefix schema: <http://schema.org/> .
@prefix ex:     <http://example.org/> .
@prefix xsd:    <http://www.w3.org/2001/XMLSchema#> .

ex:PersonShape a sh:NodeShape ;
  sh:targetClass schema:Person ;
  sh:property [
    sh:path schema:name ;
    sh:datatype xsd:string ;
    sh:minCount 1 ;
    sh:maxCount 1 ;
    sh:message "Every person must have exactly one name"
  ] ;
  sh:property [
    sh:path schema:email ;
    sh:datatype xsd:string ;
    sh:pattern "^[^@]+@[^@]+\\.[^@]+$" ;
    sh:message "Email must be a valid email address"
  ] ;
  sh:property [
    sh:path ex:age ;
    sh:datatype xsd:integer ;
    sh:minInclusive 0 ;
    sh:maxInclusive 200
  ] .
```

### Target types

| Target | Effect |
|--------|--------|
| `sh:targetClass <C>` | Every subject with `rdf:type <C>` (including RDFS subclasses of `<C>` when the hierarchy is available) |
| `sh:targetNode <N>` | The specific subject `<N>` |
| `sh:targetSubjectsOf <P>` | Every subject that currently has predicate `<P>` |
| `sh:targetObjectsOf <P>` | Every node that currently appears as the object of `<P>` |
| implicit (shape `a rdfs:Class`) | A shape that is also a class targets its own instances — no explicit target needed |

See [Predicate-target shapes](#predicate-target-shapes) for notes on how the staged-path validator discovers focus nodes for `sh:targetSubjectsOf` / `sh:targetObjectsOf`.

## Property paths

`sh:path` is usually a single predicate, but it can also be a **property path expression**. The path is evaluated against the focus node to produce the set of *value nodes* the constraints then apply to — so `sh:minCount`, `sh:datatype`, `sh:class`, etc. all work over a path exactly as they do over a plain predicate.

| Path form | Turtle syntax | Reaches |
|-----------|---------------|---------|
| Predicate | `sh:path ex:knows` | objects of `ex:knows` |
| Inverse | `sh:path [ sh:inversePath ex:parent ]` | subjects that point at the focus via `ex:parent` (works over any path: `[ sh:inversePath ( ex:a ex:b ) ]` reaches nodes two hops upstream) |
| Sequence | `sh:path ( ex:knows schema:name )` | names of the people the focus knows |
| Alternative | `sh:path [ sh:alternativePath ( ex:email ex:altEmail ) ]` | values via **either** predicate |
| Zero-or-more | `sh:path [ sh:zeroOrMorePath ex:parent ]` | the focus **and** all transitive `ex:parent` ancestors |
| One-or-more | `sh:path [ sh:oneOrMorePath ex:parent ]` | all transitive `ex:parent` ancestors (excludes the focus) |
| Zero-or-one | `sh:path [ sh:zeroOrOnePath ex:parent ]` | the focus and its direct parents |

These nest: `sh:path ( [ sh:inversePath ex:parent ] schema:name )` reaches the names of the focus's children.

```turtle
# Every Parent must have at least one child (something points at it via ex:parent),
# and each place a Person knows-of must be named.
ex:ParentShape a sh:NodeShape ;
  sh:targetClass ex:Parent ;
  sh:property [
    sh:path [ sh:inversePath ex:parent ] ;
    sh:minCount 1 ;
    sh:message "A Parent must have at least one child"
  ] .

ex:SocialiteShape a sh:NodeShape ;
  sh:targetClass ex:Socialite ;
  sh:property [
    sh:path ( ex:knows schema:name ) ;
    sh:datatype xsd:string ;
    sh:minCount 1
  ] .
```

In **JSON-LD**, a sequence path is written with `@list`, and the blank-node forms are written as nested objects:

```json
{
  "@id": "ex:SocialiteShape",
  "@type": "sh:NodeShape",
  "sh:targetClass": { "@id": "ex:Socialite" },
  "sh:property": [{
    "sh:path": { "@list": [ { "@id": "ex:knows" }, { "@id": "schema:name" } ] },
    "sh:datatype": { "@id": "xsd:string" },
    "sh:minCount": 1
  }, {
    "sh:path": { "sh:inversePath": { "@id": "ex:parent" } },
    "sh:minCount": 1
  }]
}
```

**Not supported:** the inverse of a composite path (e.g. `[ sh:inversePath ( ex:a ex:b ) ]`). `sh:inversePath` may only wrap a single predicate. An unsupported or unresolvable path doesn't silently pass — it produces a violation whenever the owning shape validates a focus node, so any transaction touching data that shape targets is rejected with a clear message. A broken path only affects the shape's own targets, not unrelated writes.

## Constraint patterns

### Cardinality — required and multi-valued

```turtle
ex:ArticleShape a sh:NodeShape ;
  sh:targetClass ex:Article ;
  sh:property [ sh:path ex:title ; sh:minCount 1 ; sh:maxCount 1 ] ;
  sh:property [ sh:path ex:tag   ; sh:minCount 1 ] .
```

### Datatype

```turtle
ex:ProductShape a sh:NodeShape ;
  sh:targetClass ex:Product ;
  sh:property [ sh:path ex:price   ; sh:datatype xsd:decimal ] ;
  sh:property [ sh:path ex:inStock ; sh:datatype xsd:boolean ] .
```

### Numeric ranges

```turtle
ex:OrderShape a sh:NodeShape ;
  sh:targetClass ex:Order ;
  sh:property [
    sh:path ex:quantity ;
    sh:datatype xsd:integer ;
    sh:minInclusive 1 ;
    sh:maxInclusive 10000
  ] .
```

Available: `sh:minInclusive`, `sh:maxInclusive`, `sh:minExclusive`, `sh:maxExclusive`.

### String patterns and length

```turtle
ex:UserShape a sh:NodeShape ;
  sh:targetClass ex:User ;
  sh:property [
    sh:path ex:username ;
    sh:datatype xsd:string ;
    sh:minLength 3 ;
    sh:maxLength 32 ;
    sh:pattern "^[a-zA-Z0-9_]+$"
  ] .
```

`sh:pattern` accepts an optional `sh:flags` string (e.g. `"i"` for case-insensitive).

### Language constraints

`sh:languageIn` restricts values to language-tagged literals whose tag matches
one of the given basic language ranges (`"en"` also matches `"en-US"`, per
SPARQL `langMatches`); untagged values violate. `sh:uniqueLang true` forbids
two values of the property from sharing a language tag.

```turtle
ex:LabelShape a sh:NodeShape ;
  sh:targetClass ex:Labeled ;
  sh:property [
    sh:path ex:label ;
    sh:languageIn ( "en" "fr" ) ;
    sh:uniqueLang true
  ] .
```

### Node kind

```turtle
ex:RefShape sh:property [
  sh:path ex:owner ;
  sh:nodeKind sh:IRI
] .
```

Values: `sh:IRI`, `sh:BlankNode`, `sh:Literal`, `sh:BlankNodeOrIRI`, `sh:BlankNodeOrLiteral`, `sh:IRIOrLiteral`.

### Enumerated values

```turtle
ex:TaskShape a sh:NodeShape ;
  sh:targetClass ex:Task ;
  sh:property [
    sh:path ex:status ;
    sh:in ( "todo" "in-progress" "review" "done" )
  ] .
```

`sh:hasValue` requires a specific value to be present.

### Class constraint (with RDFS subclass reasoning)

```turtle
ex:OrderShape a sh:NodeShape ;
  sh:targetClass ex:Order ;
  sh:property [
    sh:path ex:customer ;
    sh:class schema:Person ;
    sh:minCount 1
  ] .
```

Each value of `ex:customer` must have `rdf:type schema:Person` — or `rdf:type` of any class that is `rdfs:subClassOf* schema:Person`. See [RDFS subclass reasoning for sh:class](#rdfs-subclass-reasoning-for-shclass).

### Pair constraints — comparing two properties

```turtle
ex:EventShape a sh:NodeShape ;
  sh:targetClass ex:Event ;
  sh:property [
    sh:path ex:startYear ;
    sh:lessThan ex:endYear
  ] ;
  sh:property [
    sh:path ex:primaryEmail ;
    sh:disjoint ex:secondaryEmail
  ] .
```

| Constraint | Semantic |
|-----------|----------|
| `sh:equals <P>` | Value sets for this path and `<P>` must be identical |
| `sh:disjoint <P>` | Value sets must not overlap |
| `sh:lessThan <P>` | Every value on this path must be strictly less than every value of `<P>` |
| `sh:lessThanOrEquals <P>` | Every value on this path must be ≤ every value of `<P>` |

### Logical constraints

```turtle
ex:ContactShape a sh:NodeShape ;
  sh:targetClass ex:Contact ;
  sh:or (
    [ sh:property [ sh:path schema:email     ; sh:minCount 1 ] ]
    [ sh:property [ sh:path schema:telephone ; sh:minCount 1 ] ]
  ) .
```

Available: `sh:not`, `sh:and`, `sh:or`, `sh:xone`.

A shape can hold more than one list on `sh:and`, `sh:or` or `sh:xone`, and
each list is a constraint of its own: `sh:or (ex:A ex:B), (ex:C ex:D)` needs
one of A or B, and one of C or D.

### Shape-based constraints (`sh:node`)

`sh:node` validates a node against another node shape. On a property shape it
applies to each value; directly on a node shape it applies to the focus node
itself. The referenced shape is usually targetless — it fires only where it is
referenced.

```turtle
ex:AddressShape a sh:NodeShape ;
  sh:property [ sh:path ex:postalCode ; sh:minCount 1 ] .

ex:PersonShape a sh:NodeShape ;
  sh:targetClass ex:Person ;
  sh:property [
    sh:path ex:address ;
    sh:node ex:AddressShape
  ] .
```

A node conforms to a referenced shape only when validating it there reports
nothing, whatever the severity of what it reports (SHACL §3.5). This holds for
`sh:node`, `sh:not`, `sh:and`, `sh:or`, `sh:xone` and `sh:qualifiedValueShape`
alike. So a Warning shape referenced through `sh:node` still makes a node fail
`sh:node`, and its result is reported under the referencing shape, at that
shape's severity: a Violation outer shape rejects the write, and a Warning one
logs it. A constraint that cannot run is reported at the outermost referencing
shape's severity too.

Recursive references are safe: a shape may reference itself (directly or via a
chain), and validation over cyclic data (e.g. a mutual `ex:knows` graph)
terminates — a node already being validated against a shape higher in the
evaluation is assumed conforming, matching common SHACL engine behavior.

### Qualified value shapes

`sh:qualifiedValueShape` counts how many values conform to a shape and checks
the count against `sh:qualifiedMinCount` / `sh:qualifiedMaxCount` — unlike
`sh:node`, values that don't conform are fine as long as enough do.

```turtle
ex:TeamShape a sh:NodeShape ;
  sh:targetClass ex:Team ;
  sh:property [
    sh:path ex:member ;
    sh:qualifiedValueShape ex:BadgedMemberShape ;
    sh:qualifiedMinCount 1
  ] .
```

`sh:qualifiedValueShapesDisjoint true` additionally excludes values that
conform to a *sibling* qualified shape — e.g. a crew needing one pilot and one
navigator as distinct members rejects a single member holding both roles.

### Constraints on the node itself

Value constraints declared directly on a node shape (without `sh:path`) apply
to the focus node. Combined with a predicate target this restricts which nodes
may appear in a position:

```turtle
# Only ex:active / ex:inactive may be used as an ex:status value.
ex:StatusShape a sh:NodeShape ;
  sh:targetObjectsOf ex:status ;
  sh:in ( ex:active ex:inactive ) .
```

### Deactivating a shape

`sh:deactivated true` turns a shape off without deleting it — it stops firing
for its targets and is treated as conforming when referenced via `sh:node` or
logical constraints.

### Closed shapes

```turtle
ex:StrictPersonShape a sh:NodeShape ;
  sh:targetClass ex:StrictPerson ;
  sh:closed true ;
  sh:ignoredProperties ( rdf:type ) ;
  sh:property [ sh:path schema:name ; sh:minCount 1 ] .
```

A closed shape forbids any property not explicitly declared (or listed in `sh:ignoredProperties`). Per the SHACL spec, `rdf:type` is **not** implicitly ignored — a closed shape with `sh:targetClass` (whose instances necessarily carry `rdf:type`) must list it in `sh:ignoredProperties`, as above.

### SPARQL-based constraints (`sh:sparql`)

When no core constraint expresses a rule, attach a SPARQL SELECT query. The
query runs once per focus node with `$this` pre-bound; **every solution row
is a violation**:

```turtle
# A user's personal and work email must differ.
ex:UserShape a sh:NodeShape ;
  sh:targetClass ex:User ;
  sh:sparql [
    sh:message "personal and work email must differ" ;
    sh:select """
      SELECT $this ?value
      WHERE {
        $this ex:personalEmail ?value .
        $this ex:workEmail ?value .
      }""" ;
  ] .
```

Result mapping follows the spec: `sh:focusNode` is `$this`; `sh:value` is the
`?value` binding (defaulting to the focus node); `sh:resultPath` is the
`?path` binding when it is an IRI, else the owning property shape's path;
`sh:resultMessage` is the `?message` binding, else the constraint's
`sh:message` with `{?var}` / `{$var}` templates substituted from the
solution. `sh:sourceConstraintComponent` is `sh:SPARQLConstraintComponent`.

On a **property shape**, `$PATH` stands for the shape's predicate path
(plain predicate paths only):

```turtle
ex:GermanLabelShape a sh:PropertyShape ;
  sh:targetClass ex:Country ;
  sh:path ex:germanLabel ;
  sh:sparql [
    sh:message "Values must be literals with a German language tag" ;
    sh:select """
      SELECT $this ?value
      WHERE {
        $this $PATH ?value .
        FILTER (!isLiteral(?value) || !langMatches(lang(?value), "de"))
      }""" ;
  ] .
```

Prefixes for the query come from `sh:prefixes`, which points at an ontology
carrying `sh:declare [ sh:prefix "ex" ; sh:namespace "…"^^xsd:anyURI ]`
entries (followed through `owl:imports`) — or simply write full IRIs.

The spec's **pre-binding restrictions** are enforced: the query must be a
SELECT and must not use `MINUS`, `SERVICE`, `VALUES`, reassign `$this`
(`BIND (… AS $this)`), or use a sub-`SELECT` that fails to project `$this`
(including `SELECT *`). A query that breaks these, does not parse, or
cannot be planned (for example, it projects a variable that is neither a
`GROUP BY` key nor an aggregate) is a validation *failure*, reported with
the reason and scoped to that shape rather than wedging the ledger. It
follows the shape's `sh:severity` and the graph's validation mode, as a
result does: on a Violation shape in a reject-mode graph, transactions on
focus nodes the shape targets are rejected; on a Warning or Info shape, or
in a warn-mode graph, the failure is logged and the transaction commits.
That is a transaction's rule only: a [validation report](#validation-reports-fluree-validate)
returns the failure as an error, whatever the shape's severity.
`$shapesGraph` / `$currentShape` (optional per spec) are not supported.

Like every other constraint, `sh:sparql` runs at transaction staging time
against the staged view — the query sees the transaction's writes exactly as
they would commit.

`sh:sparql` constraints also work when the shapes live in another ledger
(cross-ledger `f:shapesSource`) — the query text and its prefix declarations
travel with the shapes. At write time the query lowers against the *staged*
namespace registry, so a constraint matches data from the very transaction
that first introduces its namespace. A constraint over vocabulary the data
ledger has never seen anywhere is silently inert — it lowers to terms that
match no data and yields no rows, never an error — so shapes can ship rules
for classes and predicates the data doesn't use yet.

## RDFS entailment in enforcement

SHACL enforcement applies RDFS subclass and subproperty inference
**always** — no configuration needed:

- **Targets**: `sh:targetClass ex:Employee` also fires for instances of any
  `rdfs:subClassOf* ex:Employee` class; `sh:targetSubjectsOf` /
  `sh:targetObjectsOf ex:phone` also match subjects/objects of any
  `rdfs:subPropertyOf* ex:phone` property.
- **Paths**: a constraint on `sh:path schema:name` also governs values
  asserted via any subproperty of `schema:name` (including through
  sequence/inverse/alternative path steps and pair constraints).

The hierarchy used is the **committed** state, kept current automatically:
commits that assert or retract `rdfs:subClassOf` / `rdfs:subPropertyOf`
invalidate a shared cache that rebuilds lazily; all other commits pay
nothing. One consequence worth knowing: schema asserted in the *same*
transaction as data does not entail for that transaction — commit the
schema first, then the data (two transactions).

Policy enforcement applies the same inference: `f:onClass` policies govern
subclass instances and `f:onProperty` policies govern subproperties — see
[the policy cookbook](cookbook-policies.md).

## RDFS subclass reasoning for `sh:class`

`sh:class` honors `rdfs:subClassOf`. Example:

```turtle
ex:Novelist rdfs:subClassOf schema:Person .
ex:pratchett rdf:type ex:Novelist .

ex:BookShape sh:property [
  sh:path ex:author ;
  sh:class schema:Person
] .
```

A book whose `ex:author` is `ex:pratchett` conforms — `ex:pratchett` is a `schema:Person` via `rdfs:subClassOf`.

Fluree resolves this in two tiers:

1. **Fast path**: the ledger's current schema hierarchy (`SchemaHierarchy`), built from the default graph's committed and unindexed state. Expanded at engine build time so same-class and descendant-class matches are O(1) hashmap hits.
2. **Live fallback**: when the subclass relation was asserted in the current transaction, or lives in a graph other than the default graph, the fast path misses. The engine then walks `rdfs:subClassOf` via a BFS on the database's SPOT index. This walk reads the **default graph**, matching how `SchemaHierarchy` is built, plus the `f:shapesSource` graphs and any [`f:additionalDataSource`](#validating-against-other-graphs) graphs, so a value-set or catalog can carry its own class hierarchy. The record's own named graph is not read automatically: its subclass edges count only when it is itself listed as an `f:additionalDataSource`, as a catalog listed ledger-wide is when a record is written to the catalog.

## Predicate-target shapes

`sh:targetSubjectsOf(P)` and `sh:targetObjectsOf(P)` depend on the current state of the database — a subject is a focus node iff it actually has (or is referenced by) predicate `P` in the **post-transaction** view.

Fluree does not precompute target hints from staged flakes. Instead, for each focus node being validated, the engine does a bounded existence check against the post-state:

- `sh:targetSubjectsOf(P)` → SPOT range query `(focus, P, _)`. Non-empty → shape applies.
- `sh:targetObjectsOf(P)` → OPST range query `(_, P, focus)`. Non-empty → shape applies.

This means:
- A **base-state** `(alice, ex:ssn, "123")` makes `sh:targetSubjectsOf(ex:ssn)` fire on alice even when this transaction only retracts `ex:name`.
- A **retraction-only** transaction that removes the last matching edge means the shape no longer applies — the post-state check returns empty.
- The check is **bounded** by the number of predicate-targeted shapes in the cache, not the data size.

Ref-objects of asserted flakes are pulled into the focus set for their graph, so newly-introduced inbound edges trigger validation of the referenced node.

## Per-graph configuration

Each named graph can have its own `f:shaclEnabled` and `f:validationMode` via `f:graphOverrides`:

```trig
@prefix f: <https://ns.flur.ee/db#> .
@prefix ex: <http://example.org/> .

GRAPH <urn:fluree:mydb:main#config> {
  <urn:config:main> a f:LedgerConfig ;
    # Ledger-wide: SHACL on, reject on violation.
    f:shaclDefaults [
      f:shaclEnabled true ;
      f:validationMode f:ValidationReject ;
      f:overrideControl f:OverrideAll
    ] ;
    # Per-graph: ex:scratch has SHACL off; ex:audit uses warn mode.
    f:graphOverrides
      [ a f:GraphConfig ;
        f:targetGraph ex:scratch ;
        f:shaclDefaults [ f:shaclEnabled false ]
      ],
      [ a f:GraphConfig ;
        f:targetGraph ex:audit ;
        f:shaclDefaults [ f:validationMode f:ValidationWarn ]
      ] .
}
```

With this config:

- A violating write to the **default graph** is **rejected** (ledger-wide `Reject`).
- A violating write to `ex:scratch` **passes** without validation (graph disabled).
- A violating write to `ex:audit` **passes** but emits a `tracing::warn!` (`Warn` mode).
- A single multi-graph transaction can mix modes: reject-bucket violations fail the txn; warn-bucket violations get logged.

### Monotonicity

Per-graph configs can only **tighten** the ledger-wide posture:

| Ledger-wide | Per-graph | Effective |
|-------------|-----------|-----------|
| `enabled: false`, `OverrideNone` | `enabled: true` | **disabled** (OverrideNone blocks per-graph) |
| `enabled: true`, `OverrideAll` | `enabled: false` | **disabled** for that graph |
| `mode: warn`, `OverrideAll` | `mode: reject` | **reject** for that graph |

See [Override control](../ledger-config/override-control.md) for the full ruleset.

## Storing shapes in a named graph

`f:shapesSource` points the shape compiler at a specific graph. Useful when you want schema / shapes isolated from data — even the config graph itself can be used as a shape source.

```trig
@prefix f: <https://ns.flur.ee/db#> .

GRAPH <urn:fluree:mydb:main#config> {
  <urn:config:main> a f:LedgerConfig ;
    f:shaclDefaults [
      f:shaclEnabled true ;
      f:shapesSource [
        a f:GraphRef ;
        f:graphSource [ f:graphSelector <http://example.org/shapes> ]
      ]
    ] .
}
```

Semantics:

- `f:shapesSource` is **authoritative, not additive**: when set, shapes come exclusively from the configured graph. Shapes in the default graph are ignored.
- `f:shapesSource` is **non-overridable** — it can only be set in the config graph, not via transaction/query-time options.
- Use `f:graphSelector f:defaultGraph` to explicitly point at the default graph (same as omitting `f:shapesSource`).
- `f:shapesSource` also supports **cross-ledger references** — set `f:ledger` on the inner `f:graphSource` to compile shapes from a different ledger at validation time. See [Cross-ledger governance — Cross-ledger SHACL shapes](../security/cross-ledger-policy.md#cross-ledger-shacl-shapes) for the end-to-end pattern.

## Shared value-sets with `sh:class`

`sh:class` is the natural way to model a **controlled value-set** — e.g. a fixed list of US states — as an *extensible* enumeration: each allowed value is an instance of a class, and adding a new value means inserting one triple rather than editing the shape (contrast [`sh:in`](#enumerated-values), which bakes the list into the shape). Put the value-set vocabulary **in the same graph as the shapes** (`f:shapesSource`), and it is honoured even when the referencing records live in a different graph:

```trig
@prefix f:   <https://ns.flur.ee/db#> .
@prefix sh:  <http://www.w3.org/ns/shacl#> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix ex:  <http://example.org/> .

GRAPH <http://example.org/shapes> {
  ex:PersonShape a sh:NodeShape ;
    sh:targetClass ex:Person ;
    sh:property [ sh:path ex:homeState ; sh:class ex:USState ] .

  # The value-set vocabulary lives alongside the shapes.
  ex:illinois a ex:USState .
  ex:iowa     a ex:USState .
}
```

With `f:shapesSource` pointing at `<http://example.org/shapes>`, a record written to any graph passes validation when its `ex:homeState` is one of the declared states, and is rejected otherwise. Adding a state later (`ex:ohio a ex:USState`) requires no shape change.

Semantics and limits:

- **Membership graph = focus data graph ∪ the `f:shapesSource` graph.** A value is an instance of the class if it is typed so in either the record's own graph or the vocabulary graph. When shapes live in the default graph, this is just an ordinary local lookup. To read a value-set kept in a graph of its own, see [Validating against other graphs](#validating-against-other-graphs).
- **Per-transaction caching.** Repeated references to the same value within one transaction are memoized — bulk-inserting many records that share a state pays the membership lookup once.
- **Cross-ledger too.** When `f:shapesSource` is cross-ledger (`f:ledger`), the controlled vocabulary lives in the model ledger alongside the shapes, and membership is resolved by querying that model ledger live (pinned at its latest committed state at transaction time). So a shared governance model can hold shapes *and* the value-sets they reference, and many data ledgers can point at it. Only `sh:class` membership reads the model ledger: every other constraint, including an `sh:node` check on the value itself (its `skos:inScheme`, say), reads the data ledger. To restrict values to a vocabulary kept in the model, use `sh:class`, or list its members with [`sh:in`](#enumerated-values).

## Validating against other graphs

By default a record is checked against the graph it is written to. When the data a shape reads lives elsewhere (a shared catalog, a price list), list those graphs with `f:additionalDataSource` on `f:shaclDefaults`. Each value is an `f:GraphRef`, and the setting is repeatable ([SHACL across named graphs](cookbook-shacl-across-graphs.md) walks through it end to end):

```trig
GRAPH <urn:fluree:mydb:main#config> {
  <urn:fluree:mydb:main:config:ledger> a f:LedgerConfig ;
    f:shaclDefaults [
      f:shaclEnabled true ;
      f:shapesSource [ a f:GraphRef ; f:graphSource [ f:graphSelector <http://example.org/shapes> ] ] ;
      f:additionalDataSource [ a f:GraphRef ; f:graphSource [ f:graphSelector <http://example.org/catalog> ] ]
    ] .
}
```

A write to `<http://example.org/org-a>` is then checked against `<org-a>` and `<catalog>` read as one graph. Every constraint reads it: `sh:class` finds a commodity typed in the catalog, a path such as `( ex:product ex:price )` steps from an order in `<org-a>` to a price in the catalog, `sh:node` checks the referenced product's own properties there, and an `sh:sparql` query runs with the two as its default graph. Validating a graph through the API reads the same graphs.

Semantics and limits:

- **Added, not substituted.** The graph being written is always read, and the listed graphs are read with it. Shapes still come only from `f:shapesSource`.
- **Which records are checked does not change.** A transaction checks the records it writes, and which shapes apply to a record is decided from the graph being written: a type, or a `sh:targetSubjectsOf` / `sh:targetObjectsOf` edge, that only a listed graph gives a record does not make a shape apply to it. Nodes in a listed graph are not validated because another graph reads them.
- **One graph, so a fact counts once.** A triple stored in both graphs is one value. A fact only a listed graph holds counts too, so a listed graph can make a record fail as well as pass: `sh:maxCount` sees its values and `sh:closed` sees its properties.
- **Checked when written.** Removing an entry from the catalog does not re-check the records that reference it; a record is checked again the next time it is written.
- **The transaction's own changes count.** A transaction that adds a catalog entry and a record referencing it passes; one that removes an entry and writes a record using it fails. A transaction may create a listed graph.
- **Per graph.** An entry in `f:graphOverrides` can give a graph its own list, which replaces the ledger-wide list for that graph. List the ledger-wide graphs again if that graph should read them too. A per-graph group that sets no list inherits the ledger-wide one, so to have a graph read no other graph, list the graph itself: it is read anyway, and only its own subclass edges are added.
- **Full reads.** Checks read the listed graphs whatever the writer's policy lets them read, so a violation can show a writer a value from a graph their policy hides.
- **Errors, not skips.** A graph the ledger does not know, and the transaction is not creating, fails the write: a mistyped graph would otherwise hide data a shape should see. The config and txn-meta graphs cannot be listed. Only this ledger's graphs can be listed for now, so `f:ledger`, `f:atT`, `f:trustPolicy` and `f:rollbackGuard` are refused. A cross-ledger `f:shapesSource` works with it.
- **Config only.** No request can change the list.

## Inline shapes per transaction

In addition to shapes stored in a ledger, a transaction can supply
**inline shapes** via the `opts.shapes` field. The shapes are
enforced only for that one transaction and never written into the
ledger. The field is read wherever the transaction is sent: over HTTP,
through the embedded API, and by the CLI in local mode. It must be a
JSON-LD object or an array of them; anything else is refused.

```json
{
  "@context": {"ex": "http://example.org/ns/"},
  "@id":   "ex:alice",
  "@type": "ex:Person",
  "opts": {
    "shapes": {
      "@context": {
        "ex":  "http://example.org/ns/",
        "sh":  "http://www.w3.org/ns/shacl#",
        "xsd": "http://www.w3.org/2001/XMLSchema#"
      },
      "@graph": [
        {
          "@id":            "ex:PersonShape",
          "@type":          "sh:NodeShape",
          "sh:targetClass": {"@id": "ex:Person"},
          "sh:property":    {"@id": "ex:pshape_name"}
        },
        {
          "@id":         "ex:pshape_name",
          "sh:path":     {"@id": "ex:name"},
          "sh:minCount": 1,
          "sh:datatype": {"@id": "xsd:string"}
        }
      ]
    }
  }
}
```

Semantics:

- **A request setting, applied on their own.** Inline shapes validate
  every graph the transaction writes (except the config and
  `#txn-meta` graphs), in the request's `opts.validationMode`
  (default reject), in a pass of their own. They apply on a ledger
  with no config, and alongside whatever stored shapes the ledger's
  config enables; they never switch stored shapes on for a graph
  where config leaves SHACL off. A subject must satisfy every shape
  that applies to it.
- **Gated by override control, not by `f:shaclEnabled`.** Inline
  shapes apply on a ledger with no config, and on any graph whose
  effective `f:overrideControl` permits request overrides or that
  names none, even when `f:shaclEnabled false`. Under
  `f:OverrideNone`, or `f:IdentityRestricted` without a matching
  verified identity, the transaction is refused (HTTP 400) with an
  error naming the graph and the control, and nothing commits.
- **Not supported in a policy-scoped request.** A transaction that
  carries inline shapes is refused (HTTP 400, `inline request shapes
  are not supported in a policy-scoped request`) when it runs under
  a policy context: an identity or policy inputs on the request, or
  policy defaults anywhere in the ledger config (ledger-wide or for a
  graph) other than an unrestricted `f:defaultAllow true`. Support for
  inline shapes in policy-scoped requests is a follow-up.
- **Transient.** The shapes never appear in the ledger's data and
  vanish after the transaction completes. The next transaction
  without `opts.shapes` runs without them.
- **No audit trail.** Because inline shapes don't persist, it
  isn't possible to reconstruct "which shapes validated which
  commit" from ledger history. If auditability matters, store
  shapes in a `f:shapesSource` graph instead.

Use cases that fit well: ad-hoc shape testing before committing
to `f:shapesSource`, per-tenant validation layers in an
application server, request-scoped governance that should not
become part of permanent ledger state.

## Validation modes

- **`f:ValidationReject`** (default): on any violation, the transaction fails with `ShaclViolation(report)`. The formatted report lists each violation's focus node, property path, failed constraint component, and message:

  ```
  SHACL validation failed with 1 violation(s):
    1. Expected at least 1 value(s) but found 0
       Focus node: ex:alex
       Path: schema:name
       Constraint: sh:MinCountConstraintComponent
  ```

  The constraint component matters when one `sh:message` covers several constraints on the same property — it is what distinguishes a value that was absent from one that was repeated or the wrong datatype.

  Identifiers are compacted against the transaction's own `@context`, using its explicit prefixes and `@base` (never `@vocab`), so a violation names the terms you wrote. Where there is no context to compact against — a Turtle insert, or commit replay — the same fields report full IRIs instead.
- **`f:ValidationWarn`**: violations are logged via `tracing::warn!` and the transaction proceeds. Any **non-violation** error from the SHACL pipeline (compile failure, range-scan failure) still propagates — Warn mode never silently admits a broken validation pipeline.

### Per-transaction mode override

A transaction can request a mode for itself with `opts.validationMode`
(`"warn"` or `"reject"`):

```json
{
  "@context": {"ex": "http://example.org/"},
  "insert": {"@id": "ex:duplicate-candidate", "...": "..."},
  "opts": {"validationMode": "warn"}
}
```

Strengthening (`warn` → `reject`) is always honored. Softening (`reject` →
`warn`) is granted only when the SHACL group names an `f:overrideControl`
that permits it for the request's verified identity — `f:OverrideAll`
permits everyone, `f:OverrideNone` pins the configured posture, and an
identity-restricted list limits softening to named identities. A group that
names none denies it. A denied request keeps the configured mode; it does
not fail the transaction. The request never toggles `f:shaclEnabled`.

This is the tool for surgical exceptions — e.g. a remediation agent whose
merge writes transiently violate uniqueness shapes softens its own writes
instead of flipping the graph's standing posture for every writer. To limit
softening to that agent alone:

```trig
<urn:config:shacl> f:overrideControl [
  f:controlMode f:IdentityRestricted ;
  f:allowedIdentities ( <did:key:remediation-agent> )
] .
```

See [Override control](../ledger-config/override-control.md#shacl-fshacldefaults).

## Working with shapes across write surfaces

SHACL validation runs consistently on every write surface:

- JSON-LD / SPARQL transactions (`fluree insert`, `fluree upsert`, `fluree update`)
- Turtle / TriG ingest (`fluree insert-turtle`, `stage_turtle_insert`)
- Commit replay (`push_commits_with_handle`, followers applying upstream commits)
- Branch operations (`fluree branch merge`, `rebase`, `revert`): the merged, replayed, or inverted state is validated against the target branch's shapes before anything is written, and `fluree branch diff` reports the same outcome ahead of time. A fast-forward merge is validated too when the target's config enables SHACL: the target checks the change it adopts as it would a transaction's

All of these routes go through the same post-stage helper, so the ledger's configured SHACL posture (enable/disable, mode, per-graph, shapes source) applies uniformly, and none of them validates where config leaves SHACL off. A shapes source (including one in another ledger) is resolved only when a graph the write touches has SHACL enabled. A `take-both` merge whose "both values coexist" resolution would breach a `sh:maxCount`, or a revert that removes a value a `sh:minCount` requires, is rejected with the same report a transaction gets.

## Validation reports (`fluree validate`)

Transaction-time enforcement rejects (or warns about) *new* writes.
`fluree validate` answers the complementary questions: *is my existing data
clean?* and *is this source file clean before I import it?* It produces a
W3C-shaped `sh:ValidationReport` instead of an error:

```bash
fluree validate mydb                            # ledger vs its attached shapes
fluree validate mydb --shacl proposed.ttl       # trial stricter shapes (replaces attached)
fluree validate data.ttl --shacl shapes.ttl     # standalone file, ephemeral in-memory ledger
fluree validate data.ttl --format turtle        # W3C report as Turtle (also: jsonld)
```

Ad-hoc shapes (`--shacl`) **replace** the attached shapes by default so
"does this data conform to these rules?" is answered exactly;
`--include-attached` unions both sets. Exit codes make it CI-friendly:
0 = conforms, 1 = findings at/above `--fail-on` (default `violation`).
See the [`fluree validate` reference](../cli/validate.md).

The same core is served over HTTP as
[`GET|POST /validate/{ledger}`](../api/endpoints.md#getpost-validateledger)
(JSON summary by default; `Accept: application/ld+json` or `text/turtle`
for the W3C report), and exposed in Rust as `fluree_db_api::validate` —
`Fluree::validate_ledger(alias, &ValidateOptions)` returns a `ValidateReport`
with per-result constraint-component IRIs, severities, and messages, plus
`to_jsonld()` / `to_turtle()` serializers.

## Annotation properties

Three SHACL properties describe a shape without constraining anything.
Validation never reads them; they exist for tools that render or generate from
your shapes — notably [GraphQL](../query/graphql.md), whose schema takes its
field names, documentation and field order from them.

| Property | On | Effect |
|----------|----|--------|
| `sh:name` | node or property shape | A human-readable name |
| `sh:description` | node or property shape | Human-readable documentation |
| `sh:order` | property shape | Where the property sorts among its siblings, ascending |
| `sh:defaultValue` | property shape | A value a consumer *may* present when none is stored |

```json
{
  "@id": "ex:PersonShape",
  "@type": "sh:NodeShape",
  "sh:targetClass": { "@id": "ex:Person" },
  "sh:description": "A person we know about.",
  "sh:property": [{
    "sh:path": { "@id": "ex:name" },
    "sh:datatype": { "@id": "xsd:string" },
    "sh:name": "full name",
    "sh:description": "The person's full name.",
    "sh:order": 1
  }]
}
```

**`sh:defaultValue` is never materialized.** Fluree carries it for consumers to
read, but does not write the triple, and validation does not treat the property
as present because a default exists. A default is a statement about
presentation, not about what the graph holds — inventing the fact would make
`sh:minCount 1` self-satisfying and put data in your ledger nobody asserted.

## Not yet supported

- SPARQL-based constraint *components* (`sh:ConstraintComponent`,
  `sh:validator`, `sh:parameter`) — reusable parameterized components are
  ignored; use `sh:sparql` directly instead.
- `$shapesGraph` / `$currentShape` in `sh:sparql` queries (optional per
  spec; queries using them fail closed).

These are tracked in the SHACL compliance effort.

## Shapes are data

Because shapes live as regular RDF in your ledger:

- **Time-travelable** — `@atT` query any shape's history to see what validation was in effect at a given commit.
- **Versionable** — `delete`/`insert` constraints through ordinary transactions.
- **Queryable** — `SELECT ?shape ?target WHERE { ?shape sh:targetClass ?target }`.
- **Branchable** — test new constraints on a branch; merge when verified.

## Best practices

1. **Start with `sh:minCount`** — missing-value bugs are the most common data quality issue.
2. **Incremental rollout** — deploy shapes in `f:ValidationWarn` mode first. Watch the logs for a sprint, then flip to `f:ValidationReject`.
3. **Per-graph scratch zones** — for experimentation, disable SHACL on a named graph so exploratory transactions don't fail your CI.
4. **`sh:message` everywhere** — custom messages are what end users see when a transaction is rejected. Invest in them early.
5. **`f:shapesSource` for schema hygiene** — keep shapes out of user data graphs so deletes / retractions on user data can't accidentally touch your schema.

## Related documentation

- [SHACL across named graphs](cookbook-shacl-across-graphs.md) — Walkthrough: validating records against a shared catalog in another graph
- [Setting Groups — SHACL](../ledger-config/setting-groups.md#shacl-defaults) — Configuration reference for `f:shaclDefaults`
- [Override Control](../ledger-config/override-control.md) — Per-graph / query-time override rules
- [Writing Config Data](../ledger-config/writing-config.md) — How to transact into the config graph
- [GraphQL](../query/graphql.md) — shapes drive the derived GraphQL schema
