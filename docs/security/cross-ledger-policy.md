# Cross-ledger governance

A single **model ledger** can hold governance artifacts —
policy rules, uniqueness constraints, ontology/schema axioms,
SHACL shapes, and datalog rules — that govern many **data
ledgers** that reference it. Update the model once and every
governed data ledger sees the new artifacts on its next
request, with no per-dataset duplication.

All five `f:GraphRef`-shaped governance predicates support
cross-ledger references today:

- **Cross-ledger policy** (`f:policySource` with `f:ledger`) —
  M's policy rule set is applied to queries (`f:view`) and
  transactions (`f:modify`) against D.
- **Cross-ledger constraints** (`f:constraintsSource` with
  `f:ledger`) — M's `f:enforceUnique` annotations are applied
  to transactions against D.
- **Cross-ledger schema** (`f:schemaSource` with `f:ledger`) —
  M's RDFS/OWL axioms (class hierarchy, property hierarchy,
  domain/range, equivalences, owl:imports declarations) feed
  D's reasoner. Single-graph only today; transitive
  `owl:imports` recursion across multiple model ledgers is
  reserved.
- **Cross-ledger SHACL shapes** (`f:shapesSource` with
  `f:ledger`) — M's shape definitions are compiled against D's
  staged namespace at validation time and rejected/accepted
  transactions on D accordingly.
- **Cross-ledger datalog rules** (`f:rulesSource` with
  `f:ledger`) — M's `f:rule` values (JSON-LD or SPARQL) feed D's
  query-time datalog evaluator alongside any rules D stores
  locally. A query can also name a rules graph, at a pin, itself
  (`rulesFrom`).

This page covers configuration for all five. For the
underlying design (resolver contract, term-space translation,
cache shape, failure taxonomy) see
[Cross-ledger model enforcement](../design/cross-ledger-model-enforcement.md).

## When to use it

Cross-ledger policy is the right tool when:

- Multiple data ledgers share a common access-control model
  (e.g., every customer dataset enforces the same baseline
  policy on `Document` / `User` classes).
- Policy authoring needs to be decoupled from data authoring
  (a security team owns the model ledger; product teams own the
  data ledgers).
- Updates to policy rules must propagate atomically across all
  governed datasets — no per-dataset re-sync window.

If your policy lives entirely inside one ledger, stick with the
local pattern in
[Policy model and inputs](policy-model.md) — it's simpler.

## The two-ledger pattern

| Term            | Meaning |
|-----------------|---------|
| **Model ledger** (M) | The ledger holding the policy rule set. Identified by its canonical id (e.g., `org/governance:main`). |
| **Data ledger** (D) | The application ledger holding the data being protected. References M in its `#config`. |

Both ledgers must live on the same Fluree instance (same
nameservice, same storage namespace). Cross-instance federation is
out of scope.

## Setting up the model ledger

The model ledger holds policy resources just like a same-ledger
configuration would — there is nothing special about them on M's
side. The convention is to put them in a named graph so they
don't mix with any data that happens to live on M:

```trig
@prefix f:    <https://ns.flur.ee/db#> .
@prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix ex:   <http://example.org/ns/> .

GRAPH <http://example.org/governance/policies> {
    ex:denyUsers
        rdf:type    f:AccessPolicy ;
        f:action    f:view ;
        f:onClass   ex:User ;
        f:allow     false .
}
```

That graph IRI (`http://example.org/governance/policies` above) is
what the data ledger's config will name. Any number of policies
can live in the same graph; they're all loaded together on
resolution.

## Configuring the data ledger

D's `#config` declares an `f:policySource` whose `f:graphSource`
carries an explicit `f:ledger` field pointing at M:

```trig
@prefix f:   <https://ns.flur.ee/db#> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

GRAPH <urn:fluree:mydb:main#config> {
    <urn:cfg:main> rdf:type f:LedgerConfig ;
        f:policyDefaults <urn:cfg:policy> .

    <urn:cfg:policy>
        f:defaultAllow false ;
        f:policyClass  f:AccessPolicy ;
        f:policySource <urn:cfg:policy-ref> .

    <urn:cfg:policy-ref> rdf:type f:GraphRef ;
        f:graphSource <urn:cfg:policy-src> .

    <urn:cfg:policy-src>
        f:ledger        <org/governance:main> ;
        f:graphSelector <http://example.org/governance/policies> .
}
```

Three things to notice:

1. **`f:ledger`** carries the canonical id of the model ledger
   (`org/governance:main`). Use `nameservice.lookup()` if you
   need to confirm the canonical form — aliases are resolved
   into the canonical id before the resolver runs.
2. **`f:graphSelector`** names the graph IRI within M that
   holds the policies. It must match exactly what M used in
   its `GRAPH <...>` block — there's no fuzzy matching.
3. **`f:policyClass`** is what determines which rules from M
   actually apply. See below.

## How `f:policyClass` filtering works

When D's request reaches the resolver, every rule materialized
from M's policy graph is filtered against the data ledger's
configured `f:policyClass` set by exact IRI intersection. A rule
passes the filter if any of its `rdf:type` IRIs appears in D's
`f:policyClass` list.

| D's `f:policyClass`                  | Rules from M that apply |
|--------------------------------------|--------------------------|
| not set                              | Defaults to `{f:AccessPolicy}` — all `rdf:type f:AccessPolicy` rules apply. |
| `f:AccessPolicy`                     | All `rdf:type f:AccessPolicy` rules apply. |
| `ex:OrgPolicy`                       | Only rules typed `rdf:type ex:OrgPolicy`. |
| `f:AccessPolicy`, `ex:OrgPolicy`     | Rules typed as either. |

The match is **exact-IRI only**. There is no subclass entailment:
declaring `ex:OrgPolicy rdfs:subClassOf f:AccessPolicy` doesn't
make `ex:OrgPolicy`-typed rules match a config that asks for
`f:AccessPolicy`. This mirrors the same-ledger
`load_policies_by_class` behavior.

The `{f:AccessPolicy}` default makes "set `f:policySource` and
get baseline enforcement" the no-configuration path. Custom-typed
rules are opt-in — operators name the class to enroll them.

## Engaging policy enforcement

**Transactions engage cross-ledger policy automatically.** The
transact path (JSON-LD / SPARQL UPDATE / Turtle / TriG through
the server, push replication, credentialed transactions, and the
CLI's local mode with policy flags) resolves D's config before
staging: a cross-ledger `f:policySource` always builds a policy
context, and M's `f:modify` rules are enforced on the staged
flakes even when the request carries no policy inputs at all.
Config `f:defaultAllow` / `f:policyClass` defaults merge in the
same way they do for reads.

For **queries**, there's a subtlety in how the server's JSON-LD
query route chooses whether to invoke policy enforcement at all.
Requests without an `fluree-policy-class`, `fluree-identity`, or
inline `opts.policy` go through a no-policy fast path that
bypasses the cross-ledger dispatch. A configured `f:policySource`
in `#config` is **not** enough on its own to force enforcement at
the HTTP query layer today.

The graph-scoped read paths do not gate this way. A SPARQL query
that resolves to a mapped graph source, and the MCP `sparql_query`
tool, both read through `fluree.graph(<ledger>).query()`, which
applies a ledger's or source's configured defaults whether or not
the request carries policy inputs. A cross-ledger `f:policySource`
reached through those defaults is resolved there.

To engage cross-ledger policy on an HTTP query, send a request
with at least one of:

- `fluree-policy-class: <iri>` — the policy class header (the
  cleanest way to declare "use the configured policy"). Matching
  the class in D's config (e.g., `f:AccessPolicy`) is the
  natural choice.
- `fluree-identity: <iri>` — an identity header. Under
  cross-ledger the identity is bind-only; see
  [Identity binding](#identity-binding-under-cross-ledger-policy).
- `opts.policy` in the body — inline JSON-LD policy. This still
  merges with cross-ledger rules.

When using the in-process Rust API, calling
`fluree.db_with_policy(ledger_id, &opts)` always engages the
policy path, even with empty opts. Programmatic users don't see
this gating. The write-side equivalent is
`build_transact_policy_context` — see
[Programmatic policy API (Rust)](programmatic-policy.md).

## Identity binding under cross-ledger policy

An identity on the request (`fluree-identity` header,
`opts.identity`, or a verified credential's DID) is **bind-only**
under a cross-ledger `f:policySource`:

- The identity resolves against **D** (identities are a
  data-ledger concept — M never contributes identity records) and
  populates `?$identity` for any `f:query` rules in M's policy
  set. An owner-only rule authored in M therefore works across
  every governed data ledger, with each D binding its own
  identities.
- The identity **never selects rules**. Same-ledger identity-mode
  loads policies via the identity's `f:policyClass` triples;
  under cross-ledger those D-local triples are intentionally not
  consulted — declaring a cross-ledger `f:policySource` makes M
  the policy authority, and rule selection is exclusively the
  policy-class filter chain:

  1. the request's `policy_class` (when present),
  2. else the config's `f:policyClass`,
  3. else — for anonymous requests only — `{f:AccessPolicy}`.

- Because the identity can't select rules, an identity-carrying
  request with **no policy class anywhere** (request or config)
  fails closed: the operator must name which classes govern.
  In practice, setting `f:policyClass` in D's config (as in the
  configuration example above) makes authenticated requests work
  with no per-request changes.
- An identity IRI with no subject node in D yields an unbound
  `?$identity`: `f:query` rules referencing it match nothing, so
  `f:required` rules deny — the same contract as same-ledger
  identity-mode's unknown-identity case.
- **Identity records must live in D's default graph.** The
  subject-existence probe that decides whether to bind `?$identity`
  searches D's default graph only. An identity whose subject node
  is written into a *named* graph is treated as absent (unbound
  `?$identity`), so `f:required` rules deny even for a legitimate
  owner. Keep identity/user records in the default graph, or bind
  `?$identity` explicitly via `opts.policy_values`.

### Virtual graph sources (Iceberg / SQL)

A graph source registered with `--model <ledger>` is a data ledger D with no
data of its own: the model ledger's default graph is both its
`f:policySource` and its `f:schemaSource`, and the contract above applies
with two adjustments, because D has nowhere to hold identity records:

- An identity-carrying request with no policy class looks the identity's
  `f:policyClass` up **in M** instead of failing closed. An identity M does
  not know selects no rules, and `default-allow` governs.
- Schema axioms from M are interned even for namespaces D has never
  registered (a virtual D registers none), so `f:onClass` /
  `f:onProperty` expand through M's hierarchy. On a native D the same
  axioms are inert, since D holds no data under those namespaces.

`?$identity` stays unbound (D has no subject node for it), which only
matters for `f:query` rules — and those cannot run against a virtual source
anyway. See [Iceberg → Access policy](../graph-sources/iceberg.md#access-policy).

The source records which ledger its model was when it was registered. If
that ledger is dropped and another created under its name, queries against
the source fail with `409` (`err:db/GraphSourceSuspended`) instead of
applying the new ledger's policies.

An identity-carrying request that leaves `default-allow` unset
gets the config's `f:defaultAllow`, as on a same-ledger read. One
that sets it may always narrow with `false`; `true` is refused
with a 400 unless the config sets `f:defaultAllow true` or its
policy group names an `f:overrideControl` that lets the request
override (see [Override
control](../ledger-config/override-control.md#policy-fpolicydefaults)).

## Cross-ledger uniqueness constraints

Same two-ledger pattern, different subsystem. M holds an
`f:enforceUnique true` annotation on a property; D references
M's constraints graph in its `#config`. Every transaction
against D that would create a duplicate value on that property
is rejected.

```trig
# On model ledger M
@prefix f:  <https://ns.flur.ee/db#> .
@prefix ex: <http://example.org/ns/> .

GRAPH <http://example.org/governance/constraints> {
    ex:email f:enforceUnique true .
}
```

```trig
# On data ledger D — #config
@prefix f:   <https://ns.flur.ee/db#> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

GRAPH <urn:fluree:mydb:main#config> {
    <urn:cfg:main> rdf:type f:LedgerConfig ;
        f:transactDefaults <urn:cfg:transact> .

    <urn:cfg:transact>
        f:uniqueEnabled      true ;
        f:constraintsSource  <urn:cfg:cref> .

    <urn:cfg:cref> rdf:type f:GraphRef ;
        f:graphSource <urn:cfg:csrc> .

    <urn:cfg:csrc>
        f:ledger        <org/governance:main> ;
        f:graphSelector <http://example.org/governance/constraints> .
}
```

After this config lands on D, the next transaction that creates
a duplicate `ex:email` value is rejected with
`TransactError::UniqueConstraintViolation`. The annotation
itself never appears on D — D enforces it because its config
points at M.

A few specifics that differ from cross-ledger policy:

- Constraints are enforced at **transaction time**, not query
  time. No HTTP header gymnastics are needed to engage them —
  the staging pipeline picks them up automatically whenever the
  data ledger's config has `f:uniqueEnabled true` plus a
  cross-ledger `f:constraintsSource`.
- Failures during cross-ledger constraints resolution surface
  as `TransactError::Parse` (mapped to HTTP **400 Bad Request**
  at the API layer) rather than `ApiError::CrossLedger` (502).
  That's a staging-pipeline quirk — the error message preserves
  the underlying cross-ledger failure variant for diagnostics,
  but the HTTP status differs from the query-side policy path.
- The wire artifact for constraints is simpler than policy:
  just a list of property IRIs. There's no equivalent of
  `f:policyClass` filtering — every property M declares unique
  applies.

## Cross-ledger schema / ontology

Same two-ledger pattern, third subsystem. M holds an RDFS/OWL
schema in a named graph (class hierarchy, property hierarchy,
domain/range, equivalences); D references that graph in its
`#config` under `f:reasoningDefaults.f:schemaSource`. When D's
queries enable reasoning, M's axioms feed the reasoner exactly
as if they lived on D.

```trig
# On model ledger M — ontology in a named graph
@prefix owl:  <http://www.w3.org/2002/07/owl#> .
@prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix ex:   <http://example.org/ns/> .

GRAPH <http://example.org/ontology/core> {
    ex:Animal  rdf:type        owl:Class .
    ex:Dog     rdf:type        owl:Class ;
               rdfs:subClassOf ex:Animal .

    ex:knows   rdf:type           owl:ObjectProperty .
    ex:friend  rdf:type           owl:ObjectProperty ;
               rdfs:subPropertyOf ex:knows .
}
```

```trig
# On data ledger D — #config
@prefix f:   <https://ns.flur.ee/db#> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

GRAPH <urn:fluree:mydb:main#config> {
    <urn:cfg:main> rdf:type f:LedgerConfig ;
        f:reasoningDefaults <urn:cfg:reasoning> .

    <urn:cfg:reasoning>
        f:reasoningModes  ( "rdfs" "owl2rl" ) ;
        f:schemaSource    <urn:cfg:schema-ref> .

    <urn:cfg:schema-ref> rdf:type f:GraphRef ;
        f:graphSource <urn:cfg:schema-src> .

    <urn:cfg:schema-src>
        f:ledger        <org/ontology:main> ;
        f:graphSelector <http://example.org/ontology/core> .
}
```

With this config, a query against D for `?s rdf:type ex:Animal`
returns every `ex:Dog` instance on D (subClassOf reasoning) —
even though `ex:Dog rdfs:subClassOf ex:Animal` never appears on
D itself.

The materializer pulls a **whitelisted subset** of axioms from
M's schema graph: the predicates `rdfs:subClassOf`,
`rdfs:subPropertyOf`, `rdfs:domain`, `rdfs:range`,
`owl:inverseOf`, `owl:equivalentClass`, `owl:equivalentProperty`,
`owl:sameAs`, `owl:imports`, plus `rdf:type` declarations for
the schema class set (`owl:Class`, `owl:ObjectProperty`,
`owl:DatatypeProperty`, the property characteristic classes,
`owl:Ontology`, `rdf:Property`). Instance data in the schema
graph is filtered out; only axioms cross over.

A few specifics that differ from cross-ledger policy:

- Reasoning must be **enabled** for cross-ledger schema to take
  effect. The data ledger's config can set
  `f:reasoningModes` (e.g., `["rdfs"]` or `["owl2rl"]`), or
  the query can opt in via the `reasoning` option.
- Failures during cross-ledger schema resolution surface as
  `ApiError::OntologyImport` (with the underlying
  `CrossLedgerError` displayed in the message) rather than
  `ApiError::CrossLedger`. That preserves continuity with the
  same-ledger ontology-imports error path.
- Single graph only in this phase: `owl:imports` triples in
  M's schema graph are carried through to the wire (so a
  future reader can see them), but the resolver does NOT
  transitively follow them across ledger boundaries yet. If M's
  schema declares `owl:imports <X>` where X is on a different
  model ledger M2, that import isn't resolved.

## Cross-ledger SHACL shapes

Configure `f:shapesSource` on D's `#config` under
`f:shaclDefaults`. When the source carries `f:ledger`, the
resolver pulls M's shapes graph at transaction time, compiles
the SHACL whitelist against D's *staged* namespace registry
(post-stage, not pre-stage — so IRIs the in-flight transaction
introduced are encodable), and feeds the resulting overlay to
the same SHACL engine the same-ledger path uses.

```trig
# On model ledger M — shapes in a named graph
@prefix sh:   <http://www.w3.org/ns/shacl#> .
@prefix ex:   <http://example.org/ns/> .

GRAPH <http://example.org/governance/shapes> {
    ex:PersonShape a sh:NodeShape ;
        sh:targetClass ex:Person ;
        sh:property [
            sh:path     ex:name ;
            sh:minCount 1 ;
            sh:datatype xsd:string
        ] .
}
```

```trig
# On data ledger D — #config
@prefix f:   <https://ns.flur.ee/db#> .

GRAPH <urn:fluree:data:main#config> {
    <urn:cfg:main>      a f:LedgerConfig ;
                        f:shaclDefaults <urn:cfg:shacl> .
    <urn:cfg:shacl>     f:shaclEnabled  true ;
                        f:shapesSource  <urn:cfg:sref> .
    <urn:cfg:sref>      a f:GraphRef ;
                        f:graphSource   <urn:cfg:ssrc> .
    <urn:cfg:ssrc>      f:ledger        <model:main> ;
                        f:graphSelector <http://example.org/governance/shapes> .
}
```

Specifics:

- Shapes are **compiled against D's staged namespace registry**,
  not its pre-stage snapshot. The in-flight transaction's
  ns_registry sees the IRIs the transaction is introducing
  (e.g., `ex:Person` declared by the same tx the shape is
  validating), which the pre-stage snapshot doesn't.
- An IRI in a namespace D holds no data under — M's own
  namespace for its shapes, say — is encoded without adding to
  D's namespace table. It matches no data in D until D writes
  something under that namespace: a path with no values, a value
  no node carries, a literal in a datatype D has never written.
  A constraint naming it is still enforced, and `sh:class` still
  checks membership in M.
- Inline `opts.shapes` layers **additively** on top of the
  cross-ledger source: both shape sets enforce. See
  [Cookbook: SHACL validation — Inline shapes per
  transaction](../guides/cookbook-shacl.md#inline-shapes-per-transaction).
- **Enforced surfaces**: JSON-LD transactions (insert / upsert /
  update, including TriG upserts), direct-flake Turtle inserts,
  branch operations (merge, rebase, revert, and merge preview),
  and validation reports (`fluree validate` in ledger mode, the
  HTTP validate endpoint, `Fluree::validate_ledger`). Commit
  replay (graph-sync push) intentionally skips SHACL
  re-validation for cross-ledger sources: the origin already
  validated against M when the commit was authored, and
  re-resolving M at replay time could see a different head.
  Branch operations are authoring, not replay: the state they
  stage onto the target is a combination nobody has validated,
  so they resolve M at operation time and enforce its shapes
  like any transaction would.
- **`sh:sparql` constraints travel over the wire** — the query
  text, `sh:prefixes` declarations, and their `owl:imports`
  closure are all projected. At write time the query lowers
  against D's *staged* namespace registry, so a constraint
  matches data from the very transaction that first introduces
  its namespace; a constraint over vocabulary D has never seen
  anywhere is silently inert (no rows, never an error).
- **Steady-state cost is one nameservice lookup.** The wire is
  cached per `(model, graph, head)` and the *compiled*
  shapes (including parsed `sh:sparql` queries) are reused
  across transactions while M's head, D's shape-affecting
  epochs and D's namespace table are unchanged. A commit on M invalidates both on the
  next transaction — governance updates propagate immediately.

### Installing a shape is equivalent to root read

SHACL validation runs **unfiltered**: the constraint query's
`ContextConfig` carries `policy_enforcer: None`. That is
deliberate and pre-dates `sh:sparql` — validation has to see
every flake bearing on a constraint, and a policy-filtered view
would make it unsound, since data hidden from the validator
would silently conform.

`sh:sparql` makes that choice load-bearing in a new way. Every
other SHACL constraint can only report values reachable from the
focus node, so an unfiltered view leaks nothing the shape author
had not already named. A `sh:sparql` body can read anywhere in
the graph, and `sh:message` templates interpolate bound
variables (`{?var}` / `{$var}`) into the result. Those messages
reach a writer as the `ShaclViolation` error text and a
`/validate` caller as `sh:resultMessage`, with the bound value
also landing in `sh:value`.

So on a ledger whose data is policy-restricted, **whoever can
write to the shapes graph can read what the view policy hides**
— by installing a constraint that binds the hidden value and
echoes it through a message template. This holds for shapes
attached locally exactly as it does for shapes projected from a
model ledger.

Treat shapes-graph write as a governance permission rather than
a schema-authoring convenience, and size it to match unfiltered
read. Where data readers are restricted but shape authorship is
not, bring the two into line — either restrict writes to the
shapes graph to the principals already trusted with unfiltered
reads, or source shapes from a model ledger M whose write path
is separately controlled, which is the pattern the rest of this
page describes.

Two related bounds, both off by default:

- `sh:sparql` constraints run once per focus node with no
  structural limit on what the body reads, so `/validate`
  accepts `maxFuel` (micro-fuel ceiling for the pass) alongside
  the server's configured query timeout and per-query memory
  ceiling. Set `maxFuel` wherever untrusted parties can install
  shapes.
- A transaction-requested `opts.validationMode: "warn"` is
  honored only where an operator has written an
  `f:shaclDefaults` group whose `f:overrideControl` permits it.
  A ledger whose config does not enable SHACL validates nothing
  against its stored shapes, so there is nothing for the request
  to relax (see [SHACL](../ledger-config/setting-groups.md)).

## Cross-ledger datalog rules

Configure `f:rulesSource` on D's `#config` under
`f:datalogDefaults`. When the source carries `f:ledger`, the
resolver reads the `f:rule` values in M's rules graph at query
time, in either form D's own rules take (an `@json` rule body or
an `f:sparql`-typed `CONSTRUCT`), and D's datalog evaluator runs
them as stored rules alongside any rules D stores locally and any
rules supplied via the top-level `rules` query field.

```trig
# On model ledger M — rules in a named graph
@prefix f:   <https://ns.flur.ee/db#> .
@prefix ex:  <http://example.org/> .

GRAPH <http://example.org/governance/rules> {
    ex:grandparentRule f:rule """
        {
          \"@context\": {\"ex\": \"http://example.org/\"},
          \"where\":   {\"@id\": \"?p\", \"ex:parent\": {\"ex:parent\": \"?g\"}},
          \"insert\":  {\"@id\": \"?p\", \"ex:grandparent\": {\"@id\": \"?g\"}}
        }
    """^^rdf:JSON .
}
```

```trig
# On data ledger D — #config
@prefix f:   <https://ns.flur.ee/db#> .

GRAPH <urn:fluree:data:main#config> {
    <urn:cfg:main>     a f:LedgerConfig ;
                       f:datalogDefaults <urn:cfg:datalog> .
    <urn:cfg:datalog>  f:datalogEnabled  true ;
                       f:rulesSource     <urn:cfg:rref> .
    <urn:cfg:rref>     a f:GraphRef ;
                       f:graphSource     <urn:cfg:rsrc> .
    <urn:cfg:rsrc>     f:ledger          <model:main> ;
                       f:graphSelector   <http://example.org/governance/rules> .
}
```

Specifics:

- Rules are **inherently term-portable**: a rule's text names
  terms by IRI (a JSON-LD body with its `@context`, or a SPARQL
  `CONSTRUCT` with its `PREFIX`es), resolved at parse time
  against D's snapshot. No term translation step on the wire.
- A rule is read the same way wherever it is stored: M's rules
  and D's go through one reading of an `f:rule` value, and they
  are checked as stored rules (a check that depends on what D
  holds, such as a filter operand in a namespace D has never
  seen, warns rather than refusing). Errors and the tracked
  response name each rule by its IRI in M.
- Engaging the rules still requires datalog reasoning on the
  query: either `"reasoning": "datalog"` on the JSON-LD query
  or `PRAGMA reasoning: datalog` on SPARQL.
- **Fail-closed on malformed rules.** An `f:rule` value in M's
  rules graph that is neither an `@json` body nor an
  `f:sparql`-typed string, or a JSON body that is not JSON,
  fails the request (502, naming the rule) rather than being
  skipped, and a rule that does not parse as a rule fails it
  with a 400 naming the rule and M: cross-ledger rules are
  admin-authored, so silently weakening the configured
  reasoning model is the worst failure mode. Query-time `rules`
  fail the same way.
- **Which rules ran is reported.** The tracked `reasoning`
  block names the rule set by content (`rule_set`) and where its
  stored rules came from (`rules_source`: M's ledger id, the
  graph, and the `t` M was read at), so a run can be recorded as
  "these rules as of M's `t`, over D as of its `t`" (see
  [Reasoning](../query/reasoning.md)).
- M is read at its head for the request; pinning M to an
  earlier `t` in D's config (`f:atT`) is not yet supported (see
  Limitations).

### Naming the rules per query: `rulesFrom`

A query can name a rules graph itself, at a pin, instead of
reading the one D's config names:
`"rulesFrom": "rules:main@commit:<cid>#http://example.org/rules"`
(SPARQL: `# PRAGMA rules-from:`). It takes the same resolver and
the same reading of `f:rule` values as a configured
`f:rulesSource`, and the rules it names **replace** D's stored
rules for that query: D's own `f:rule` values and its configured
`f:rulesSource`, local or cross-ledger, do not run, and a
configured cross-ledger source is not read. Query-time `rules`
still run beside them.

- **Pinned or at the head.** `@commit:<cid>` and `@t:N` read M as
  of that commit or `t` (`@time:` and `@recorded:` work too); with
  no pin M's head is read, sharing the request's head capture for
  M with any policy D's config reads from it. A `t` past M's head
  is refused (400). `rules_source` in the tracked response names
  M, the graph, the `t` the pin resolved to and the `commit_id` at
  that `t`.
- **Admin-only.** A query that names its rules chooses them, so
  `rulesFrom` is refused (400) where query-time `rules` are: under
  a non-root view policy, where D's config denies query-time rules
  to the request (`f:allowQueryTimeRules false`), and where D's
  config sets the request's reasoning.
- **Failures.** What `rulesFrom` names is the request's, so a
  ledger that is not on this instance, or a graph it does not hold
  at that state, is reported as the same mistake in the query's own
  `from` is (404, `err:db/LedgerNotFound` / `err:db/GraphNotFound`),
  not as the 502 a configured source gets for a missing upstream.
  An `f:rule` value of another datatype fails as it does for a
  configured source (502, `TranslationFailed`); a rule that does not
  parse fails with a 400 naming it and M; naming a system graph
  (`#config`, `#txn-meta`, or either by IRI) is a 400.

See [Datalog rules](../query/datalog-rules.md#3-stored-rules-named-per-query-rulesfrom)
for the syntax and [Recording a rule run](../query/datalog-rules.md#recording-a-rule-run)
for pinning a run's rules and data together.

## Limitations

The following behaviors are **not yet implemented** and fail
closed when configured:

| Configuration                              | Outcome |
|--------------------------------------------|---------|
| `f:atT` (temporal pinning of M)            | Request fails with `UnsupportedFeature { feature: "f:atT", phase: "Phase 3" }`. For rules, a query can pin M itself with [`rulesFrom`](#naming-the-rules-per-query-rulesfrom). |
| `f:trustPolicy` (commit-signer allowlist)  | Request fails with `UnsupportedFeature`. |
| `f:rollbackGuard` (freshness constraints)  | Request fails with `UnsupportedFeature`. |
| `opts.identity` + cross-ledger `f:policySource` **with no policy class anywhere** | Request fails with a config error. The identity is bind-only under cross-ledger (see [Identity binding](#identity-binding-under-cross-ledger-policy)) and can't select rules, so a policy class must be named on the request or in D's config. With a class available, identity-carrying requests work normally. Exception: a [virtual graph source](#virtual-graph-sources-iceberg--sql) looks the identity's classes up in M. |
| `f:policySource` with `f:graphSelector` naming M's `#config` or `#txn-meta` | Request fails with `ReservedGraphSelected` before any storage read on M. Any ledger's config graph IRI (`urn:fluree:<ledger>#config`) is refused the same way. |
| Transitive `owl:imports` across model ledgers (`f:schemaSource` recursion) | Not yet honored. Imports inside M's schema graph are projected but the resolver doesn't follow them across ledger boundaries. |

The other reserved fields and source predicates may land in
later releases; the resolver's contract is shared across all of
them. See [Cross-ledger model enforcement → Scope](../design/cross-ledger-model-enforcement.md#scope).

## Failure modes

When cross-ledger resolution fails, the request returns HTTP
**502 Bad Gateway** with a structured JSON body naming the
specific failure:

```json
{
  "status": 502,
  "@type": "err:system/CrossLedgerError",
  "error": "model ledger 'org/governance:main' is not present on this instance"
}
```

The specific failure modes operators see:

| Variant                       | Trigger |
|-------------------------------|---------|
| `ModelLedgerMissing`          | The named model ledger isn't present or is retracted on this instance. |
| `GraphMissingAtT`             | The model ledger exists but the named graph IRI isn't in its graph registry. |
| `ReservedGraphSelected`       | The selector targets `#config` or `#txn-meta` on M, or any ledger's config graph IRI. |
| `TranslationFailed`           | The policy graph was read but couldn't be projected to the wire format (typically corruption or a dictionary loss in M). |
| `UnsupportedFeature`          | A reserved field (`f:atT` / `f:trustPolicy` / `f:rollbackGuard`) was set. |
| `CrossInstanceUnsupported`    | `f:ledger` names a ledger on a different instance. |
| `CycleDetected`               | A model ledger graph transitively references itself. |

The choice of 502 rather than 500 is deliberate: the data ledger
isn't broken — its upstream governance dependency is — and
operators distinguishing those two cases in their dashboards
matters. The wrapped variant is preserved in the response body so
clients can branch on the specific failure.

## Behavior on model ledger updates

There is no explicit invalidation channel. The cache key includes
the model ledger's head at the time of capture, its `t` and head
commit id, and its instance, so new commits to M, and a new ledger
created under M's name after a drop, produce new cache keys
automatically. The next request after M advances captures the
new head; older entries age out under the cache's LRU/TinyLFU
policy. This holds across servers sharing the storage and
nameservice: one whose ledger cache still holds a dropped M enforces
the M created after it.

Within a single request, every cross-ledger reference to the
same M reuses one `resolved_t` value. Policy and any future
shapes / schema lookups on the same M can never disagree about
which version they're enforcing for that request.

If M is dropped while D references it, the next request against
D that needs governance from M fails closed with
`ModelLedgerMissing`. D isn't proactively notified — the
failure surface is the next request.

`f:ledger` names a ledger, not one incarnation of it. If another
ledger is later created under M's name, its artifacts govern D
from the next request, so creating a ledger under a model
ledger's name is as privileged as writing to the model ledger.
A [virtual graph source](#virtual-graph-sources-iceberg--sql) is
the exception: it records the model ledger it was registered
with.

## Related

- [Cross-ledger model enforcement](../design/cross-ledger-model-enforcement.md) — design rationale and the shared resolver contract.
- [Policy model and inputs](policy-model.md) — policy structure (the rules themselves look the same in cross-ledger configs as in same-ledger ones).
- [Setting groups](../ledger-config/setting-groups.md#policy-defaults) — `f:policySource` and the full `f:GraphRef` shape in the config schema.
- [Programmatic policy API (Rust)](programmatic-policy.md) — how cross-ledger interacts with the in-process Rust API.
