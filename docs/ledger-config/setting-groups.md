# Setting Groups

Each setting group configures a different subsystem. Groups are resolved independently — locking down one group does not affect others.

All setting groups can appear on both `f:LedgerConfig` (ledger-wide defaults) and `f:GraphConfig` (per-graph overrides), except where noted.

## System defaults

When no config graph is present (or a setting group is absent), the system defaults apply:

| Setting group | System default |
|---------------|----------------|
| Policy | Enforcement off for requests carrying no policy inputs; **fail-closed** for requests that do (see below) |
| SHACL | Disabled — no shape validation, even when the ledger holds shapes |
| Reasoning | Disabled — no OWL/RDFS inference |
| Datalog | Disabled — no rule evaluation |
| Transact constraints | Disabled — no uniqueness enforcement |
| Retention | No property lifetimes — values expire only by their own or their transaction's TTL |
| Query defaults | The default graph holds only its own triples (no union default graph) |
| Indexing defaults | Named graphs placed automatically |
| Live defaults | No API source attached: every value is a stored one |
| Override control | None named: requests may override reasoning and datalog settings; configured policy holds and SHACL `reject` cannot be softened ([details](override-control.md#when-a-group-names-no-override-control)) |

An unconfigured ledger applies no validation and no reasoning. Policy is the one group where "unconfigured" is not the same as "open", because policy enforcement is switched on by the ledger's configuration *or* by the request:

- A request that carries **no policy inputs** — no identity, no `policy-class`, no inline `policy` — is governed by the ledger's [policy defaults](#policy-defaults) when the ledger configures any; `f:defaultAllow false`, for example, denies it. On a ledger with no policy configuration it reads everything. This is the case that makes a fresh ledger feel fully open.
- A request that carries **any** of those inputs is enforced. If the identity has no policies granting it anything and nothing sets `f:defaultAllow true`, it reads no data — authenticating *reduces* what a caller sees on an unpoliced ledger. Setting `f:defaultAllow true` on the ledger is what opens an unpoliced ledger to identity-carrying requests.

Schema flakes (`rdf:type` with a schema-class object, `rdfs:subClassOf`, `rdfs:subPropertyOf`, `rdfs:domain`, `rdfs:range`) bypass view policy, so even a fully denied identity can read the ontology. Writing them is checked by modify policy like any other triple.

To find out whether a given request was enforced, ask for policy tracking — see [Detecting that policy was applied](../security/policy-in-queries.md#detecting-that-policy-was-applied).

---

## Policy defaults

**Group predicate**: `f:policyDefaults`

Controls default policy enforcement behavior.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `f:defaultAllow` | boolean | `false` when unset | Allow (`true`) or deny (`false`) when no policy rule matches. Applies to requests with and without policy inputs |
| `f:policySource` | `f:GraphRef` | (none) | Graph containing policy rules (`f:Allow`, `f:Modify`, etc.) |
| `f:policyClass` | IRI or list | (none) | Default policy classes to apply |
| `f:overrideControl` | IRI or object | (none) | Override gating. With none named, the configured policy holds and a request option that would change it is refused (see [Override control](override-control.md#policy-fpolicydefaults)) |

`f:policySource` is non-overridable — it can only be changed by writing to the config graph, not at query time. `f:defaultAllow` and `f:policyClass` are overridable (subject to override control).

When `f:policySource` is set, the policy loader scans the specified graph for policy rules instead of the default graph. This keeps policy rules separate from end-user data. If `f:policySource` is not set, policies are loaded from the default graph (backward compatible).

`f:policySource` and the policy defaults are honored on **both reads and writes**: queries load view rules from the configured graph, and transactions load `f:modify` rules from the same graph before staging. Config-declared `f:policyClass` / `f:defaultAllow` defaults apply to transactions even when the request itself carries no policy inputs — an operator who relocates policy into a named graph (or a model ledger) gets the same enforcement on writes as on reads.

**Cross-ledger references are supported on `f:policySource`.** The graph source can name another ledger via `f:ledger`, so a single model ledger can hold policy rules that govern many data ledgers. See [Cross-ledger policy](../security/cross-ledger-policy.md) for the configuration pattern and the contract on `f:policyClass` filtering, baseline `f:AccessPolicy` semantics, and the failure modes.

**Not yet honored on `f:policySource`** (parsed by the config layer but rejected at request time with a clear error): `f:atT` temporal pinning, `f:trustPolicy` verification, `f:rollbackGuard` freshness constraints. Cross-ledger references are also supported on `f:constraintsSource`, `f:schemaSource` (single graph only — transitive `owl:imports` recursion across ledgers is not yet supported), `f:shapesSource`, and `f:rulesSource`. See [Cross-ledger policy](../security/cross-ledger-policy.md) for the end-to-end configuration patterns and failure modes shared by all five subsystems.

### Example: policies in the default graph

```trig
@prefix f: <https://ns.flur.ee/db#> .

GRAPH <urn:fluree:mydb:main#config> {
  <urn:fluree:mydb:main:config:ledger> a f:LedgerConfig ;
    f:policyDefaults [
      f:defaultAllow false ;
      f:policySource [
        a f:GraphRef ;
        f:graphSource [ f:graphSelector f:defaultGraph ]
      ] ;
      f:overrideControl f:OverrideAll
    ] .
}
```

### Example: policies in a named graph

Storing policy rules in a dedicated named graph keeps them out of the default data graph. The identity's `f:policyClass` triples must also be in the policy graph.

```trig
@prefix f: <https://ns.flur.ee/db#> .

GRAPH <urn:fluree:mydb:main#config> {
  <urn:fluree:mydb:main:config:ledger> a f:LedgerConfig ;
    f:policyDefaults [
      f:defaultAllow false ;
      f:policySource [
        a f:GraphRef ;
        f:graphSource [ f:graphSelector <urn:fluree:mydb:main/policy> ]
      ]
    ] .
}
```

---

## SHACL defaults

**Group predicate**: `f:shaclDefaults`

Controls SHACL shape validation at transaction time.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `f:shaclEnabled` | boolean | `false` | Enable or disable SHACL validation |
| `f:shapesSource` | `f:GraphRef` | (none) | Graph containing SHACL shapes |
| `f:additionalDataSource` | `f:GraphRef` (repeatable) | (none) | Graph read with the graph being validated, as one graph, when its nodes are checked; see [Validating against other graphs](../guides/cookbook-shacl.md#validating-against-other-graphs) |
| `f:validationMode` | IRI | `f:ValidationReject` | `f:ValidationReject` (reject invalid data) or `f:ValidationWarn` (log warning, allow) |
| `f:overrideControl` | IRI or object | (none) | Override gating. With none named, no request may soften `reject` |

`f:shapesSource` and `f:additionalDataSource` are non-overridable: no request can change them. `f:shaclEnabled` and `f:validationMode` are overridable per graph. A per-graph `f:additionalDataSource` list replaces the ledger-wide list for that graph.

Shapes alone never enable SHACL: a graph is validated only when its effective SHACL group (the ledger-wide group merged with the graph's override) sets `f:shaclEnabled true`.

| Effective SHACL group for a graph | Validation |
|---|---|
| None: no config, a config without a SHACL group, or an empty group | Off, whatever shapes the ledger holds |
| `f:shaclEnabled true` | On, in `f:validationMode` (default `f:ValidationReject`) |
| `f:shaclEnabled false` or unset | Off |

A ledger that holds shapes with no graph enabling them reports `shapes present; SHACL enforcement not configured` in ledger info. To enable SHACL, see [Enabling SHACL](writing-config.md#enabling-shacl). The config graph and the `#txn-meta` graph are never validated.

`f:validationMode` can additionally be overridden per **transaction** via
`opts.validationMode` (`"warn"` / `"reject"`): strengthening is always
honored, softening only when the group names an `f:overrideControl` that
permits it for the request's verified identity; otherwise the transaction is
refused with a 400. See
[Override control](override-control.md#shacl-fshacldefaults).

Inline shapes sent with a transaction (`opts.shapes`) are a request setting governed by `f:overrideControl`, not by `f:shaclEnabled`; a group that names none admits them, since they only add constraints. See [Inline shapes](../guides/cookbook-shacl.md#inline-shapes-per-transaction).

### Example

```trig
@prefix f: <https://ns.flur.ee/db#> .

GRAPH <urn:fluree:mydb:main#config> {
  <urn:fluree:mydb:main:config:ledger> a f:LedgerConfig ;
    f:shaclDefaults [
      f:shaclEnabled true ;
      f:shapesSource [
        a f:GraphRef ;
        f:graphSource [ f:graphSelector f:defaultGraph ]
      ] ;
      f:validationMode f:ValidationReject ;
      f:overrideControl f:OverrideNone
    ] .
}
```

---

## Reasoning defaults

**Group predicate**: `f:reasoningDefaults`

Controls OWL/RDFS reasoning applied at query time.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `f:reasoningModes` | IRI, string, or list | (none) | Reasoning modes: `f:RDFS`, `f:OWL2QL`, `f:OWL2RL`, `f:Datalog`. Accepts repeated IRI objects (`f:reasoningModes f:rdfs, f:datalog`), string literals (`"rdfs"`), or an RDF collection of either (`( "rdfs" "datalog" )`); mode names are case-insensitive |
| `f:schemaSource` | `f:GraphRef` | (none) | Graph containing schema triples (`rdfs:subClassOf`, etc.) |
| `f:reasoningMaxFacts` | integer | 1,000,000 | OWL2-RL materialization budget: max derived facts before the closure is capped |
| `f:reasoningMaxSeconds` | integer | 30 | OWL2-RL materialization budget: max wall-clock seconds before the closure is capped |
| `f:reasoningMaxMemoryMb` | integer | derived from `f:reasoningMaxFacts` | Materialization budget: max megabytes of derived facts before the closure is capped |
| `f:overrideControl` | IRI or object | `f:OverrideAll` | Override gating |

`f:schemaSource` is non-overridable. `f:reasoningModes` and the budget fields
are overridable, except that a query under a non-root view policy may not set
a budget (refused with a 400), and under one a closure these budget fields
cap fails the query rather than answering from incomplete reasoning.

Where `f:overrideControl` does not allow a request to override them, the
configured modes are the reasoning that request gets, and a query that asks
for other reasoning is refused with a 400 naming what it asked for: a mode the
configured modes leave out (`"reasoning": "datalog"` under `f:reasoningModes
f:rdfs`), `"none"` where they turn reasoning on, or query-time `rules` or an
inline `ontology`, which the configured modes would replace. A query that asks
for nothing, or only for modes the config runs anyway, runs with the
configured modes.

The budget fields are a **correctness control**: a capped materialization is
an incomplete closure, so reasoning queries may silently miss entailments.
A capped run surfaces in tracked query responses as a `reasoning` block with
`"capped": true` (and in the `x-fdb-reasoning` response header). The budget
can be configured without `f:reasoningModes` — it then governs queries that
request reasoning themselves. Queries may supply their own budget via the
`"reasoningBudget"` key (JSON-LD) or `# PRAGMA reasoning-max-facts:` /
`# PRAGMA reasoning-max-seconds:` (SPARQL), subject to `f:overrideControl`.
Server-wide defaults come from `FLUREE_REASONING_MAX_FACTS` /
`FLUREE_REASONING_MAX_SECONDS` (lowest precedence above the built-ins).

### Example

```trig
@prefix f: <https://ns.flur.ee/db#> .

GRAPH <urn:fluree:mydb:main#config> {
  <urn:fluree:mydb:main:config:ledger> a f:LedgerConfig ;
    f:reasoningDefaults [
      f:reasoningModes f:RDFS ;
      f:schemaSource [
        a f:GraphRef ;
        f:graphSource [ f:graphSelector f:defaultGraph ]
      ] ;
      f:overrideControl f:OverrideAll
    ] .
}
```

---

## Datalog defaults

**Group predicate**: `f:datalogDefaults`

Controls Fluree's stored datalog rules (`f:rule`).

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `f:datalogEnabled` | boolean | `true` | Enable or disable datalog rule evaluation (a query that turns datalog on when a request may not override this is refused with a 400) |
| `f:rulesSource` | `f:GraphRef` | (none) | Graph containing `f:rule` definitions |
| `f:allowQueryTimeRules` | boolean | `true` | Allow queries to supply ad-hoc rules, or to name the stored rules they reason with (`rulesFrom`); a query that does either when it is not allowed is refused with a 400 |
| `f:overrideControl` | IRI or object | `f:OverrideAll` | Override gating |

`f:rulesSource` is non-overridable. `f:datalogEnabled` and `f:allowQueryTimeRules` are overridable.

Without `f:datalogEnabled` (or without `f:datalogDefaults` at all), datalog is
enabled. Reasoning is still opt-in: stored rules run only when a query asks for
datalog or `f:reasoningDefaults` turns it on.

Where `f:overrideControl` does not allow a request to override them and
`f:datalogEnabled` is `false`, a query that asks for datalog, by name or by
supplying `rules` or a `rulesFrom` (which turn it on), is refused with a 400. Datalog that
`f:reasoningDefaults` turns on for a query that did not ask for it is switched
off without an error.

### Example

```trig
@prefix f: <https://ns.flur.ee/db#> .

GRAPH <urn:fluree:mydb:main#config> {
  <urn:fluree:mydb:main:config:ledger> a f:LedgerConfig ;
    f:datalogDefaults [
      f:datalogEnabled true ;
      f:rulesSource [
        a f:GraphRef ;
        f:graphSource [ f:graphSelector f:defaultGraph ]
      ] ;
      f:allowQueryTimeRules false ;
      f:overrideControl f:OverrideNone
    ] .
}
```

---

## Transact defaults

**Group predicate**: `f:transactDefaults`

Controls transaction-time constraint enforcement, such as property value uniqueness.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `f:uniqueEnabled` | boolean | `false` | Enable unique constraint enforcement |
| `f:constraintsSource` | `f:GraphRef` or list | default graph | Graph(s) containing constraint annotations (e.g., `f:enforceUnique`) |
| `f:overrideControl` | IRI or object | `f:OverrideAll` | Override gating |

When `f:uniqueEnabled` is `true` and `f:constraintsSource` is omitted, the default graph is used as the constraint source.

### Additive merge semantics

Unlike other setting groups where per-graph values **replace** ledger-wide values field-by-field, transact defaults use **additive** merge semantics:

- **`f:uniqueEnabled`**: Once enabled at the ledger level, it stays enabled for all graphs. Per-graph configs cannot disable it.
- **`f:constraintsSource`**: Per-graph sources are **added to** ledger-wide sources, not substituted. A graph checks annotations from all sources (ledger-wide + graph-specific).

This prevents a per-graph override from accidentally disabling enforcement or dropping constraint sources.

Note: additive merge is still subject to override control. If the ledger-wide `f:overrideControl` for `f:transactDefaults` is `f:OverrideNone`, per-graph additions are blocked entirely — the ledger-wide settings are final.

### Example

```trig
@prefix f: <https://ns.flur.ee/db#> .
@prefix ex: <http://example.org/ns/> .

# Define constraint annotations in the default graph
ex:email f:enforceUnique true .
ex:ssn   f:enforceUnique true .

# Enable enforcement via config
GRAPH <urn:fluree:mydb:main#config> {
  <urn:fluree:mydb:main:config:ledger> a f:LedgerConfig ;
    f:transactDefaults [
      f:uniqueEnabled true ;
      f:constraintsSource [
        a f:GraphRef ;
        f:graphSource [ f:graphSelector f:defaultGraph ]
      ]
    ] .
}
```

See [Unique constraints](unique-constraints.md) for full details on `f:enforceUnique`.

---

## Full-text defaults

**Group predicate**: `f:fullTextDefaults`

Declares properties whose string values should be indexed for BM25 full-text
scoring without requiring the `@fulltext` datatype per value, and sets the
default analyzer language for untagged plain strings.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `f:defaultLanguage` | BCP-47 string | `"en"` | Analyzer language for plain (`xsd:string`) values on configured properties |
| `f:property` | `f:FullTextProperty` list | empty | One node per property to full-text index |
| `f:overrideControl` | IRI or object | `f:OverrideAll` | Override gating |

Each `f:property` entry is an `f:FullTextProperty` node carrying `f:target` —
the IRI of the property being indexed. Additional optional knobs (per-property
language, tokenizer, etc.) can be added to `f:FullTextProperty` in the future
without breaking the schema.

The `@fulltext` datatype retains its zero-config shortcut semantics: any value
tagged `@fulltext` always indexes as English, regardless of what
`f:fullTextDefaults` declares. Configured plain-string paths and
`@fulltext`-datatype English content share the same per-property English
arena — no duplication.

`rdf:langString` values auto-route to per-language arenas by their tag. An
unrecognized BCP-47 tag tokenizes + lowercases only (no stopwords, no
stemming) — consistent on both indexing and query sides.

### Additive merge semantics

Like `f:transactDefaults`, `f:fullTextDefaults` uses additive merge. Per-graph
`f:property` entries are appended to the ledger-wide list (deduping by
target IRI — per-graph wins on a collision). Per-graph `f:defaultLanguage`
shadows the ledger-wide value. Ledger-wide `f:OverrideNone` blocks per-graph
overrides entirely.

### Config changes require a manual reindex

Editing `f:fullTextDefaults` never triggers any indexing automatically. Arenas
reflect the config that was in effect at their build time; to pick up a
changed property list or default language, run a full reindex (`fluree
reindex …` or equivalent). Until then, existing arenas stay authoritative and
novelty written after the config change is scored with whatever language the
current effective config resolves to — which may produce temporarily
mismatched scoring until the reindex completes.

An in-flight reindex operates on a point-in-time snapshot and will not see a
config change committed during its run. Wait for the reindex to finish, then
trigger a new one against the post-change state.

### Example

```trig
@prefix f: <https://ns.flur.ee/db#> .
@prefix ex: <http://example.org/ns/> .

GRAPH <urn:fluree:mydb:main#config> {
  <urn:fluree:mydb:main:config:ledger> a f:LedgerConfig ;
    f:fullTextDefaults [
      a f:FullTextDefaults ;
      f:defaultLanguage "en" ;
      f:property [ a f:FullTextProperty ; f:target ex:title ] ,
                 [ a f:FullTextProperty ; f:target ex:body ]
    ] .
}
```

### Per-graph override example

```trig
GRAPH <urn:fluree:mydb:main#config> {
  <urn:fluree:mydb:main:config:ledger> a f:LedgerConfig ;
    f:fullTextDefaults [
      a f:FullTextDefaults ;
      f:defaultLanguage "en" ;
      f:property [ a f:FullTextProperty ; f:target ex:title ]
    ] ;
    f:graphOverrides [
      a f:GraphConfig ;
      f:targetGraph <urn:example:productCatalog> ;
      f:fullTextDefaults [
        a f:FullTextDefaults ;
        f:defaultLanguage "es" ;
        f:property [ a f:FullTextProperty ; f:target ex:productName ]
      ]
    ] .
}
```

Under this config, queries touching the `productCatalog` graph analyze
untagged plain strings as Spanish (`"es"`); other graphs keep English.
`ex:title` is full-text indexed everywhere (ledger-wide); `ex:productName`
is indexed only in the `productCatalog` graph.

See [Inline fulltext search](../indexing-and-search/fulltext.md) for the
end-user guide — when to pick this path over the `@fulltext` datatype,
supported languages, per-graph multilingual setups, the reindex workflow,
and how configured properties interact with `@fulltext`-datatype values.

---

## Retention defaults

**Group predicate**: `f:retentionDefaults`

Gives predicates a default lifetime: every value of the predicate asserted after the config commit is retracted by the background retention worker once its lifetime ends. See [Time to live (TTL)](../transactions/ttl.md) for per-value lifetimes, renewal and how expiration runs. `f:noHistory` keeps a predicate's superseded values out of the index; see [History retention](../transactions/history-retention.md).

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `f:property` | `f:RetentionProperty` nodes (0..n) | none | One entry per governed predicate |

Each `f:RetentionProperty` entry:

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `f:target` | IRI (exactly one) | required | The predicate the entry governs |
| `f:ttl` | whole seconds, or a duration such as `"P1D"^^xsd:dayTimeDuration` | inherit | Lifetime from the commit time of each new assertion. `0` turns an inherited duration off for future assertions |
| `f:noHistory` | boolean | inherit; system default `false` | `true` keeps the predicate's superseded values out of the index; reads as of an earlier point see a current value from the transaction that asserted it. See [History retention](../transactions/history-retention.md) |

```json
{
  "@context": { "f": "https://ns.flur.ee/db#", "ex": "https://example.org/" },
  "@id": "urn:fluree:mydb:main:config:ledger",
  "@type": "f:LedgerConfig",
  "@graph": "config",
  "f:retentionDefaults": {
    "@id": "urn:fluree:mydb:main:config:retention",
    "@type": "f:RetentionDefaults",
    "f:property": [
      {
        "@id": "urn:fluree:mydb:main:config:retention:counter",
        "@type": "f:RetentionProperty",
        "f:target": { "@id": "ex:reading" },
        "f:ttl": 86400
      }
    ]
  }
}
```

If the ledger already has a config subject, attach the group to it rather than creating a second `f:LedgerConfig`. Stable `@id`s on the group and its entries make later updates straightforward.

**Scope.** A ledger-wide entry governs its predicate in the default graph and every named graph, never in the reserved `#config` and `#txn-meta` graphs.

**Graph overrides.** An `f:GraphConfig` with its own `f:retentionDefaults` adjusts the entries for its `f:targetGraph` (`f:defaultGraph` for the default graph):

```trig
@prefix f: <https://ns.flur.ee/db#> .
@prefix ex: <https://example.org/> .

GRAPH <urn:fluree:mydb:main#config> {
  <urn:fluree:mydb:main:config:ledger> f:graphOverrides [
    a f:GraphConfig ;
    f:targetGraph ex:auditedMetrics ;
    f:retentionDefaults [
      f:property [ a f:RetentionProperty ; f:target ex:reading ; f:ttl 0 ]
    ]
  ] .
}
```

Entries merge by `f:target`, and each field merges on its own: an absent field inherits the ledger-wide value, while an explicit `0` (or `false`) overrides it. An empty `f:property` list clears nothing. Retention cannot target a reserved graph.

**No override control.** Retention is durable state policy. No query or transaction option overrides it, and `f:overrideControl` on the group is refused. A per-value or per-transaction lifetime is an input for that value, not an override of the property's policy.

**Validation.** A config write is refused if it would leave the retention config ambiguous or malformed: an entry without exactly one IRI `f:target`, two entries for the same target in one group, a field with the wrong type or a negative duration, a field that belongs on an entry written on the group, a target in Fluree's own vocabulary, or two graph overrides setting retention for the same graph. Config that reaches a ledger some other way (bulk import, say) and is invalid is not treated as "no retention": the worker stops expiring values for the ledger and reports the problem in its status.

---

## Indexing defaults

**Group predicate**: `f:indexingDefaults`

Controls how the indexer lays out named graphs. It changes storage layout and
performance, never query results, except how soon a read as of an earlier point
stops seeing an [`f:noHistory`](../transactions/history-retention.md#the-index)
predicate's superseded values.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `f:graphPlacement` | IRI | `f:PlacementAuto` | `f:PlacementAuto` lets the indexer decide. `f:PlacementDedicated` gives a graph its own index trees whatever its size |

Under `f:PlacementAuto`, small named graphs share one set of index trees,
which keeps the index compact and makes queries across many graphs fast. A
graph that grows past 4,096 live rows, or past 16,384 history entries, moves
to trees of its own at the next index build. The `FLUREE_POOL_MAX_GRAPH_ROWS`
and `FLUREE_POOL_MAX_GRAPH_HISTORY` environment variables change those
bounds (see [Configuration](../operations/configuration.md)).

Writes to shared graphs keep one of those trees current at every build; the
others take the build's changes as a small delta and fold it in periodically,
which keeps a build's writes small. A server folds an idle ledger's delta on
its periodic indexer tick, and `POST /index` or `fluree index` does it on
demand (see [Background Indexing](../indexing-and-search/background-indexing.md#index-maintenance-without-a-long-running-indexer)).

On `f:LedgerConfig`, `f:graphPlacement` is the default for every user named
graph; an `f:GraphConfig` override sets it for one graph. The default graph
and the system graphs always have trees of their own, and overrides naming
them are ignored. Override control does not apply: requests never choose the
index layout.

### When a change takes effect

The next index build applies a placement change. A graph newly set to
`f:PlacementDedicated` moves to trees of its own then, with its full history.
A graph set back to `f:PlacementAuto` can share trees again, but moves only
at the next full reindex. Until a build applies a change, queries read each
graph wherever the current index holds it.

### Example

```trig
@prefix f: <https://ns.flur.ee/db#> .

GRAPH <urn:fluree:mydb:main#config> {
  <urn:fluree:mydb:main:config:ledger> a f:LedgerConfig ;
    f:graphOverrides [
      a f:GraphConfig ;
      f:targetGraph <urn:example:catalog> ;
      f:indexingDefaults [ f:graphPlacement f:PlacementDedicated ]
    ] .
}
```

Every other named graph is placed automatically; `urn:example:catalog`, a
graph mostly queried on its own, keeps its own trees.

---

## Live defaults

**Group predicate**: `f:liveDefaults`

Attaches [API sources](../graph-sources/api.md) to a graph. Queries of the graph then
read what they supply as properties of the graph itself, with no `GRAPH` block. See
[Attaching a source to a graph](../graph-sources/api.md#attaching-a-source-to-a-graph)
for what is live and how it is read.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `f:liveSource` | node or list | (none) | A source to attach |
| `f:liveEnabled` | boolean | `true` | `false` attaches none of them, and shows the stored values |

Each `f:liveSource` has:

| Field | Type | Description |
|-------|------|-------------|
| `f:apiSource` | IRI | The graph source, by the name it was registered under: `<payee-api:main>` |
| `f:keepStored` | IRI or list | Properties the source supplies, whose stored values are shown all the same |

On `f:LedgerConfig`, they are attached to the default graph and to every named graph.
A `f:GraphConfig` that has `f:liveSource` replaces the list for its graph, and one
with `f:liveEnabled` turns that graph's on or off. Override control does not apply: a
request cannot choose where a value comes from.

### Example: one graph of a ledger

```trig
@prefix f: <https://ns.flur.ee/db#> .

GRAPH <urn:fluree:mydb:main#config> {
  <urn:fluree:mydb:main:config:ledger> a f:LedgerConfig ;
    f:graphOverrides [
      a f:GraphConfig ;
      f:targetGraph <urn:example:payees> ;
      f:liveDefaults [ f:liveSource [ f:apiSource <payee-api:main> ] ]
    ] .
}
```

---

## Ledger-scoped settings

Some settings are structurally tied to the ledger as a whole and are **not meaningful per-graph**. They live exclusively on `f:LedgerConfig` and are ignored if present on `f:GraphConfig`.

Override control does not apply to ledger-scoped settings. `f:servingDefaults` changes only by writing to the config graph; `f:queryDefaults` sets what a query reads when the query does not say, and any request may say; `f:dataModel` is set when the ledger is created and never changes.

### `f:queryDefaults` — query defaults

| Field | Type | Meaning |
|---|---|---|
| `f:unionDefaultGraph` | boolean | A query that does not choose its own default graph reads the **union** of the ledger's default graph and all its named graphs (default `false`) |

```trig
GRAPH <urn:fluree:mydb:main#config> {
    <urn:cfg:main>  a f:LedgerConfig ;
                    f:queryDefaults <urn:cfg:query> .
    <urn:cfg:query> f:unionDefaultGraph true .
}
```

With the setting on, a query with no `FROM` — or one whose `FROM` names only the ledger itself — matches its default-graph patterns against every graph of the ledger, as one graph: a triple stored in two graphs is one triple, and a property path follows edges from graph to graph. The reserved `#txn-meta` and `#config` graphs are never part of the union. `GRAPH` patterns address the named graphs exactly as before, and a `FROM` naming a graph reads just that graph.

A query can decide for itself either way, with `# PRAGMA union-default-graph: true | false` in SPARQL or `"opts": {"unionDefaultGraph": true | false}` in JSON-LD. The union changes what a query reads, not what it may read: each graph is read under the same policy a `GRAPH` pattern reading it would be.

The setting applies to reads only. Transactions write to the graphs they name, and the `WHERE` of an update — including the reads inside a Cypher write statement — matches the default graph alone. History queries (`FROM … TO …`) also read the default graph alone.

See [Union default graph](../concepts/datasets-and-named-graphs.md#union-default-graph).

### `f:servingDefaults` — serving posture

Declares which serving tiers the ledger's **origin server** offers to callers. Fields (all optional; absent means allowed):

| Field | Type | Meaning |
|---|---|---|
| `f:serveQuery` | boolean | Origin executes queries for this ledger (`false` → query endpoints return 403 with a stable message) |
| `f:serveBlocks` | boolean | Origin serves raw replication content — storage-proxy blocks/objects, commit blobs, pack streams (`false` → those endpoints return 404) |
| `f:publicVisibility` | boolean | Ledger is discoverable/readable without a token (default `false`; reserved for the anonymous access tier) |

```trig
GRAPH <urn:fluree:mydb:main#config> {
    <urn:cfg:main>    a f:LedgerConfig ;
                      f:servingDefaults <urn:cfg:serving> .
    <urn:cfg:serving> f:serveQuery  false ;
                      f:serveBlocks true .
}
```

The example above is the "bring your own compute" posture: consumers fetch index blocks and execute queries client-side (peer mode); the origin refuses to spend query compute.

Serving gates bind **only the origin's serving surface** (transaction-role servers). A read-only peer or a consumer that mounts the ledger's blocks always queries its own copy freely — the posture travels with the config graph but is deliberately not enforced on replicas, since restricting what a holder of the full blocks does locally is not enforceable anyway. Peers negotiate the mode via the `serving` field on nameservice record responses (see [Query peers](../operations/query-peers.md)).

### `f:dataModel` — data model

How the ledger stores its data. Set by the ledger's first transaction and fixed for the life of the ledger and its branches.

| Field | Values | Meaning |
|---|---|---|
| `f:listStorage` | `f:CompactLists` (default), `f:RdfLists` | How lists are stored: compactly, as values of the property holding them ([How a list is stored](../concepts/lists.md#how-a-list-is-stored)), or as the `rdf:first` / `rdf:rest` triples RDF defines ([Ledgers of RDF lists](../concepts/lists.md#ledgers-of-rdf-lists)) |

It is usually set when the ledger is created, with `fluree create mydb --lists rdf` or `{"lists": "rdf"}` on `POST /create`, which commit:

```trig
GRAPH <urn:fluree:mydb:main#config> {
    <urn:fluree:mydb:main:config:ledger>    a f:LedgerConfig ;
                                            f:dataModel <urn:fluree:mydb:main:config:dataModel> .
    <urn:fluree:mydb:main:config:dataModel> f:listStorage f:RdfLists .
}
```

- Only the ledger's first transaction sets it, and only when that transaction writes nothing but config. After that, a write that would change it is refused: setting it, retracting it, retracting the `f:LedgerConfig` that holds it, or a merge, rebase, revert, push, targeted removal or erasure that would do any of these. Restating it is accepted.
- It belongs on the `f:LedgerConfig`, and takes no `f:overrideControl`. On an `f:GraphConfig` it is refused.
- A field or value this release does not know, a second `f:listStorage` value, or an `f:dataModel` that is not a node is refused when written. A ledger that already holds one (a later release wrote it) can be read but not written: transactions, merges, rebases, reverts, pushes, imports and erasures are refused.

Ledger info reports it as `dataModel.listStorage`: `compact`, `rdf`, or `unknown`. `fluree info` prints it as `Lists:`.

> **Note:** `f:authzSource` (an identity/relationship graph used by policy evaluation) is planned as a ledger-scoped setting but is not yet implemented. When available, it will let the config graph specify which graph contains identity data (e.g., DID→role mappings) for policy resolution.

---

## `f:GraphRef`: referencing source graphs

Several fields (`f:policySource`, `f:shapesSource`, `f:schemaSource`, `f:rulesSource`, `f:constraintsSource`) use `f:GraphRef` to point at graphs containing rules, shapes, schema, or constraints.

A `f:GraphRef` has two levels: the outer node carries the type and optional trust/rollback settings, and a nested `f:graphSource` object carries the source coordinates:

| Field | Level | Type | Description |
|-------|-------|------|-------------|
| `f:graphSource` | `f:GraphRef` | object | Nested source coordinates (required) |
| `f:trustPolicy` | `f:GraphRef` | object | How to verify the referenced graph (future) |
| `f:rollbackGuard` | `f:GraphRef` | object | Freshness constraints (future) |
| `f:graphSelector` | `f:graphSource` | IRI | Target graph: `f:defaultGraph`, `f:txnMetaGraph`, or a named graph IRI |
| `f:ledger` | `f:graphSource` | IRI | Ledger identifier. Supported on `f:policySource`, `f:constraintsSource`, `f:schemaSource` (single graph only), `f:shapesSource`, and `f:rulesSource`. See [Cross-ledger policy](../security/cross-ledger-policy.md) for the shared resolver contract and failure modes. |
| `f:atT` | `f:graphSource` | integer | Pin to a specific transaction time (optional) |

For the common case of referencing a graph within the same ledger, only `f:graphSelector` is needed inside `f:graphSource`:

```trig
f:shapesSource [
  a f:GraphRef ;
  f:graphSource [ f:graphSelector f:defaultGraph ]
] .
```

For referencing the config graph itself (co-resident rules/shapes):

```trig
f:policySource [
  a f:GraphRef ;
  f:graphSource [ f:graphSelector <urn:fluree:mydb:main#config> ]
] .
```

Cross-ledger `f:GraphRef` (using `f:ledger` to reference another ledger) is honored by all five governance source predicates: `f:policySource`, `f:constraintsSource`, `f:schemaSource` (single graph only — transitive `owl:imports` recursion across ledgers is not yet supported on schema), `f:shapesSource`, and `f:rulesSource`. See [Cross-ledger policy](../security/cross-ledger-policy.md) for end-to-end patterns.
