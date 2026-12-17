# Policy in Transactions

Transaction-time enforcement uses the same [policy model](policy-model.md) as queries, switched on by `f:action: f:modify`. Where query-time enforcement *filters* flakes from results, transaction-time enforcement *rejects* the transaction when a write would touch flakes the identity isn't allowed to modify.

This page documents how write-time enforcement integrates with the transaction lifecycle, the failure shape, and the patterns that come up most often. For the policy node shape and combining algorithm, see the [policy model reference](policy-model.md). For the conceptual frame, see [Policy enforcement](../concepts/policy-enforcement.md).

## How transaction-time enforcement works

When a transaction is staged against a `PolicyContext`:

1. The engine resolves the request's policy set: identity-driven `f:policyClass` lookups + any inline `opts.policy` array, restricted to policies whose `f:action` includes `f:modify`.
2. The transaction is staged into novelty (assertions and retractions are computed from `insert` / `delete` / `where` clauses).
3. Each staged flake is checked against the matching policies. An `f:query` condition reads the ledger as it stood before the transaction unless the policy declares `f:queryState f:postState` (see [Conditions on the subject being created](#conditions-on-the-subject-being-created)).
4. If any required policy denies a flake (or any non-required allow is missing where one would be needed), the **entire transaction is rejected**. Transactions are atomic — a partial write is never persisted.
5. On rejection, the response carries the policy's `f:exMessage` (when supplied), the offending flake, and the policy's `@id`.

The result: the requester gets a clear authorization failure rather than a silently incomplete write.

## Worked example

```bash
fluree insert '{
  "@context": {"f": "https://ns.flur.ee/db#", "ex": "http://example.org/"},
  "@graph": [
    {
      "@id": "ex:email-restriction",
      "@type": ["f:AccessPolicy", "ex:CorpPolicy"],
      "f:required": true,
      "f:onProperty": [{"@id": "http://schema.org/email"}],
      "f:action": [{"@id": "f:modify"}],
      "f:exMessage": "Users can only update their own email.",
      "f:query": "{\"where\": {\"@id\": \"?$identity\", \"http://example.org/user\": {\"@id\": \"?$this\"}}}"
    },
    {
      "@id": "ex:default-rw",
      "@type": ["f:AccessPolicy", "ex:CorpPolicy"],
      "f:action": [{"@id": "f:view"}, {"@id": "f:modify"}],
      "f:allow": true
    },
    {"@id": "ex:johnIdentity",  "ex:user": {"@id": "ex:john"},  "f:policyClass": [{"@id": "ex:CorpPolicy"}]},
    {"@id": "ex:janeIdentity",  "ex:user": {"@id": "ex:jane"},  "f:policyClass": [{"@id": "ex:CorpPolicy"}]}
  ]
}'
```

Now John attempts to update his own email — succeeds:

```bash
fluree update --as ex:johnIdentity --policy-class ex:CorpPolicy '
  PREFIX ex: <http://example.org/>
  PREFIX schema: <http://schema.org/>
  WHERE  { ex:john schema:email ?email }
  DELETE { ex:john schema:email ?email }
  INSERT { ex:john schema:email "new-john@flur.ee" }
'
```

John attempts to update Jane's email — rejected:

```bash
fluree update --as ex:johnIdentity --policy-class ex:CorpPolicy '
  PREFIX ex: <http://example.org/>
  PREFIX schema: <http://schema.org/>
  WHERE  { ex:jane schema:email ?email }
  DELETE { ex:jane schema:email ?email }
  INSERT { ex:jane schema:email "hacked@flur.ee" }
'
# Error: policy denied: Users can only update their own email. (ex:email-restriction)
```

## What gets enforced

Every modification path runs the same `f:modify` policy check on its staged flakes:

| Operation | Flakes checked |
|-----------|----------------|
| **Insert** | All asserted flakes. |
| **Upsert** | Asserted flakes + retractions for any pre-existing values being replaced. |
| **Update** (WHERE/DELETE/INSERT) | Both retracted flakes (DELETE) and asserted flakes (INSERT). |
| **Retraction** (`@type: f:Retraction`) | Retracted flakes. |

Crucially, the policy is checked against the **flakes**, not the operation type. A transaction that retracts a flake the identity can't modify is rejected just like an insert that asserts one.

A write that restates a stored value as it is stages nothing: an upsert of an unchanged value, a DELETE and INSERT of the same value, or an `ADD`, `COPY` or `MOVE` of a fact the destination graph already holds. When the identity cannot view that value, the restatement is still checked against `f:modify`, so it is refused unless the identity may modify the value, whether or not the value is stored. Restating a value the identity can view commits nothing, with no modify check.

**Modify without view.** Granting `f:modify` on a value without `f:view` does not keep that value confidential from the identity: an identity that may modify a property can tell whether a given value is stored by writing it. Configure such policies with care.

Enforcement is also independent of the **wire format**: the check runs on the staged flakes, so JSON-LD, SPARQL UPDATE, and Turtle / TriG / N-Triples writes are all governed by the same `f:modify` policy. Sending data as Turtle is not a way to bypass write policy.

Class targeting on the write side is **exact**: an `f:onClass` modify policy governs *every* flake whose subject is an instance of the class — including properties the class has never carried before. (Read-side class targeting uses the committed class→property index, except in a query that materializes reasoning, which matches by the subject's reasoned classes; write-side targeting matches by the subject's classes directly, since a write may introduce class/property combinations no committed data predicts.)

### Schema writes

Schema triples — `rdfs:subClassOf`, `rdfs:subPropertyOf`, `rdfs:domain`, `rdfs:range`, and `rdf:type` declaring a class or property — are checked against `f:modify` like any other flake. A policy on a class or property also covers its subclasses or subproperties, so the hierarchy is part of what policy protects. Every identity can still read the schema; view policy lets it through.

An identity with `f:defaultAllow` needs nothing more. A restricted identity that maintains the ontology needs a grant for the schema triples it writes: the four schema properties, and `rdf:type` whose value is a class or property type.

```json
[
  {
    "@id": "ex:ontologyEdges",
    "f:action": {"@id": "f:modify"},
    "f:allow": true,
    "f:onProperty": [
      {"@id": "http://www.w3.org/2000/01/rdf-schema#subClassOf"},
      {"@id": "http://www.w3.org/2000/01/rdf-schema#subPropertyOf"},
      {"@id": "http://www.w3.org/2000/01/rdf-schema#domain"},
      {"@id": "http://www.w3.org/2000/01/rdf-schema#range"}
    ]
  },
  {
    "@id": "ex:ontologyTerms",
    "f:action": {"@id": "f:modify"},
    "f:onProperty": [{"@id": "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"}],
    "f:query": {
      "@type": "https://ns.flur.ee/db#sparql",
      "@value": "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#> PREFIX owl: <http://www.w3.org/2002/07/owl#> ASK { FILTER($value IN (rdfs:Class, owl:Class, rdf:Property, owl:ObjectProperty, owl:DatatypeProperty)) }"
    }
  }
]
```

The holder can declare a class or property, new or existing, and write its hierarchy, domain and range. It cannot give a subject any other type, or write any other property. Two grants that look close don't do this:

- `f:onProperty rdf:type` without the condition lets its holder retype any data subject.
- An `f:onClass rdfs:Class` grant covers every property of a class subject, not only its schema triples, and as bare `f:modify` it never covers a class being declared, since bare class targeting reads the subject's classes before the transaction.

A grant on `rdfs:subPropertyOf` or `rdfs:subClassOf` lets its holder put any property or class under any other, `ex:ssn rdfs:subPropertyOf ex:name` included, and so widen what a policy on the parent lets others read. Give it only to an identity trusted with what policies allow.

## Write verbs

`f:action` accepts three write verbs — `f:create`, `f:update`, `f:delete` — that refine `f:modify` by the subject's **lifecycle** within the transaction:

| subject exists pre-state | exists post-state | lifecycle |
|--------------------------|-------------------|-----------|
| no                       | yes               | `f:create` |
| yes                      | yes               | `f:update` |
| yes                      | no                | `f:delete` |

Every staged flake inherits its subject's lifecycle verb. There is no in-place mutation in RDF — changing a value stages a retract of the old value plus an assert of the new one — so the verbs are deliberately *entity-lifecycle* verbs, not flake-op verbs:

- **Changing** a value on an existing subject is entirely `f:update` (both the retract and the assert).
- **Clearing** a value while the subject persists is `f:update`.
- **Removing** the subject outright (all of its flakes retracted) is `f:delete`.
- **Inserting** a subject that didn't exist is `f:create` — all of its flakes.

This matches the SQL intuition (`UPDATE` can `SET x = NULL`; `DELETE` removes the row) and makes the common grants direct to express.

### Verb semantics vs bare `f:modify`

Verb policies get **exact** semantics on two axes where bare `f:modify` keeps its legacy behavior:

1. **Class targeting is pre ∪ post.** A verb policy with `f:onClass ex:Lead` matches flakes whose subject is a Lead before *or after* the transaction. "May create new Leads" is therefore one policy — the created subject's post-state class is visible to targeting. A deny cannot be escaped by un-typing the subject in the same transaction. (Bare `f:modify` class targeting matches pre-state classes only, so it never applies to brand-new subjects — the [immutable-records pattern](#immutable-records) below relies on this.)
2. **`rdf:type` flakes match by the class they mint or remove.** Asserting `rdf:type ex:Lead` is an operation *on `ex:Lead`* — it requires a grant whose class target covers Lead, and a grant scoped to Lead can never mint `ex:Contract`, even smuggled alongside a legitimate Lead typing. Under `default-allow: false`, class-scoped create grants are therefore also class-mint constraints, exactly like SQL's `GRANT INSERT ON lead`.

### "May create new X"

```json
{
  "@id": "ex:leadCreators",
  "@type": ["f:AccessPolicy", "ex:ApiKeyPolicy"],
  "f:onClass": [{"@id": "http://example.org/ns/Lead"}],
  "f:action": {"@id": "f:create"},
  "f:allow": true
}
```

With `default-allow: false`, the holder can insert new `ex:Lead` subjects (any of their properties — typing the new subject as `ex:Lead` in the same transaction is what brings it under the grant) and nothing else: no other class can be minted, existing Leads can't be edited or removed. Pair with a SHACL shape (`sh:closed`, required properties) to constrain *what a valid Lead looks like* — the shape is identity-invariant; the policy is who may create. Because of that, SHACL reads the written graph, the shapes graph and any [`f:additionalDataSource`](../guides/cookbook-shacl.md#validating-against-other-graphs) graph in full, whatever the writer's policy allows, so a violation can show a writer a value their policy hides. List only graphs every writer may see, or accept that.

### Conditions on the subject being created

An `f:query` condition reads **pre-transaction state** by default: the committed data as it stood before the write. A subject the transaction creates is not there yet, so a condition about the new subject itself, such as "its `ex:owner` is the requester", finds nothing and denies the create. A condition that reads only data the transaction does not write, such as the identity's role or a parent record's status, works for a create as it does for an edit.

To check the subject being created, declare `f:queryState f:postState`. The condition then reads the committed data plus the flakes this transaction stages, so it sees the values the create asserts:

```json
{
  "@id": "ex:create-own-records",
  "@type": ["f:AccessPolicy", "ex:CorpPolicy"],
  "f:required": true,
  "f:action": {"@id": "f:create"},
  "f:queryState": {"@id": "f:postState"},
  "f:query": {
    "@type": "f:sparql",
    "@value": "ASK { $identity <http://example.org/user> ?user . $this <http://example.org/owner> ?user }"
  }
}
```

A post-state condition is satisfied by anything the transaction writes, including facts written only to pass it. The policy above trusts the identity's `ex:user` link: a writer who could change that link in the same transaction could point it at another user and create records in that user's name. Write-protect every fact a post-state condition relies on. Keep conditions on edits and deletes in pre-state, where a writer cannot pass an owner check by rewriting the record's `ex:owner` in the same transaction. [Owner-only edits](#owner-only-edits) puts these pieces together.

### Lifecycle edge cases

- A subject can be hollowed out by an `f:update` holder — values removed one by one — but never fully removed: retracting its last flakes classifies as `f:delete`. Use SHACL `sh:minCount` on required properties to prevent degrading below the shape's minimum.
- Retract-only writes against a nonexistent subject net to nothing and classify as `f:update` (no create/delete grant is consumed by a no-op).
- Property-level append-only policies ("may add tags but never remove them") are below the verbs' resolution; express them as a condition on `?$op`: a required `f:onProperty` policy with `ASK { FILTER($op = "assert") }`.

## Config-driven write enforcement

The ledger's `#config` graph governs writes the same way it governs reads:

- **Policy defaults apply without request inputs.** When `f:policyDefaults` declares `f:policyClass` (and optionally `f:defaultAllow`), transactions build a policy context from those defaults even when the request carries no `fluree-identity` / `fluree-policy-class` headers or inline `opts.policy`. A ledger configured with a modify-deny rule rejects violating writes from anonymous requests, matching read-side behavior.
- **`f:policySource` redirects the rule lookup.** Policy rules relocated into a named graph (or a cross-ledger model ledger via `f:ledger`) are loaded from the configured source at transaction time — never silently from the default graph. Unknown graph selectors fail closed.
- **Cross-ledger sources always engage.** A cross-ledger `f:policySource` builds a policy context unconditionally (mirroring the read path): the model ledger's `f:modify` rules apply to every transaction against the data ledger. See [Cross-ledger policy](cross-ledger-policy.md).
- **Identities are bind-only under cross-ledger.** A request identity (header, `opts.identity`, or a verified credential's DID) resolves against the data ledger and populates `?$identity` for the model ledger's `f:query` rules — it never selects rules the way same-ledger identity-mode does. Rule selection is the policy-class chain (request `policy_class` → config `f:policyClass` → `{f:AccessPolicy}` for anonymous requests). An identity-carrying request with no policy class anywhere fails closed; declaring `f:policyClass` in the config makes authenticated writes work with no per-request changes. See [Cross-ledger policy → Identity binding](cross-ledger-policy.md#identity-binding-under-cross-ledger-policy).
- **Override control gates request-time overrides.** A request that supplies its own policy inputs replaces the config defaults only when the config's policy group names an `f:overrideControl` that lets it. Otherwise the configured policy holds, and a write that would change it (a different `policy-class`, inline `policy`, `policy-values`, or `default-allow: true` over a configured deny) is refused with a 400 naming the option — see [Override control](../ledger-config/override-control.md#policy-fpolicydefaults).

This applies uniformly across the server transact routes (local and Raft consensus), push replication, credentialed transactions, and the CLI's local mode with policy flags.

> **Trusted-admin exception.** Config-driven write enforcement is applied at the consensus commit boundary. Direct in-process library writes — the embedded `Fluree::insert_turtle` / `insert_turtle_with_opts` methods, and `fluree insert`/`upsert`/`update` in local mode invoked without policy flags — are a **trusted-admin path**: they stage under root and do **not** resolve config-declared `f:policySource` / `f:modify` defaults. An embedded integrator that needs config policy enforced on writes must go through the server transact routes (or supply an explicit `PolicyContext`). This is deliberate: a process with direct storage access is already inside the trust boundary.

## Targeting patterns

### Whitelist a property to a role

```json
{
  "@id": "ex:salary-write",
  "@type": ["f:AccessPolicy", "ex:CorpPolicy"],
  "f:required": true,
  "f:onProperty": [{"@id": "http://example.org/salary"}],
  "f:action": [{"@id": "f:modify"}],
  "f:exMessage": "Only HR may write salary.",
  "f:query": "{\"where\": {\"@id\": \"?$identity\", \"http://example.org/role\": \"hr\"}}"
}
```

Combined with `default-allow: true` (or a permissive default `f:modify` policy), every other property remains writable.

### Owner-only edits

```json
[
  {
    "@id": "ex:owner-edit",
    "@type": ["f:AccessPolicy", "ex:CorpPolicy"],
    "f:required": true,
    "f:action": [{"@id": "f:update"}, {"@id": "f:delete"}],
    "f:exMessage": "Only the owner may change or remove a record.",
    "f:query": "{\"where\": [{\"@id\": \"?$identity\", \"http://example.org/user\": {\"@id\": \"?user\"}}, {\"@id\": \"?$this\", \"http://example.org/owner\": {\"@id\": \"?user\"}}]}"
  },
  {
    "@id": "ex:owner-create",
    "@type": ["f:AccessPolicy", "ex:CorpPolicy"],
    "f:required": true,
    "f:action": [{"@id": "f:create"}],
    "f:queryState": {"@id": "f:postState"},
    "f:exMessage": "New records must name their creator as owner.",
    "f:query": "{\"where\": [{\"@id\": \"?$identity\", \"http://example.org/user\": {\"@id\": \"?user\"}}, {\"@id\": \"?$this\", \"http://example.org/owner\": {\"@id\": \"?user\"}}]}"
  },
  {
    "@id": "ex:user-link-locked",
    "@type": ["f:AccessPolicy", "ex:CorpPolicy"],
    "f:required": true,
    "f:onProperty": [{"@id": "http://example.org/user"}],
    "f:action": [{"@id": "f:modify"}],
    "f:exMessage": "Identity links are managed by administrators.",
    "f:allow": false
  }
]
```

Each `f:query` resolves the identity's user and checks that `?$this`, the subject being written, has that user as its owner.

- `ex:owner-edit` checks edits and deletes against the owner the record has before the transaction, so a writer cannot take over someone else's record by rewriting its `ex:owner` in the same write.
- `ex:owner-create` checks creates against the state after the transaction, because a new record's `ex:owner` is asserted in that same write. A create that names the writer's user as owner is allowed; one that names another user, or no owner, is denied. A single `f:modify` policy with this condition denies every create, since in pre-state the new subject has no owner.
- `ex:user-link-locked` keeps holders of the class from writing `ex:user` at all, even on an identity record they own. Both conditions trust that link, and `ex:owner-create` would accept a link written in the same transaction. Manage identity links under a different policy class.

### Status-based gates

Prevent edits to records past a workflow gate:

```json
{
  "@id": "ex:no-edit-after-approval",
  "@type": ["f:AccessPolicy", "ex:CorpPolicy"],
  "f:required": true,
  "f:onClass": [{"@id": "http://example.org/Order"}],
  "f:action": [{"@id": "f:modify"}],
  "f:exMessage": "Approved orders cannot be modified.",
  "f:query": "{\"where\": [{\"@id\": \"?$this\", \"http://example.org/status\": \"?status\"}, [\"filter\", \"(!= ?status \\\"approved\\\")\"]]}"
}
```

Approved orders fail the gate — their flakes can't be retracted or modified.

### Workflow service exception

Combine targeting + identity-typed checks to limit a write to a single service:

```json
{
  "@id": "ex:approved-by-workflow-only",
  "@type": ["f:AccessPolicy", "ex:CorpPolicy"],
  "f:required": true,
  "f:onProperty": [{"@id": "http://example.org/approved"}],
  "f:action": [{"@id": "f:modify"}],
  "f:exMessage": "ex:approved is set by the workflow service only.",
  "f:query": "{\"where\": {\"@id\": \"?$identity\", \"@type\": \"http://example.org/WorkflowService\"}}"
}
```

End-user identities can read `ex:approved`, but only the workflow service can write it.

### Immutable records

The verb form states the intent directly — insertable, never editable or removable:

```json
{
  "@id": "ex:audit-log-immutable",
  "@type": ["f:AccessPolicy", "ex:CorpPolicy"],
  "f:onClass": [{"@id": "http://example.org/AuditEvent"}],
  "f:action": [{"@id": "f:update"}, {"@id": "f:delete"}],
  "f:exMessage": "Audit events are immutable.",
  "f:allow": false
}
```

Notice the absence of `f:query` — `f:allow: false` is a flat deny, applied to every update or delete of `ex:AuditEvent` instances. New events insert freely (pair with a create grant under `default-allow: false`). Because verb-policy `rdf:type` targeting matches the class being retracted, the deny also blocks *un-typing* an audit event — the type flake can't be stripped to escape the class.

The legacy spelling — `f:action: [{"@id": "f:modify"}]` — still works: bare `f:modify` class targeting matches pre-state classes only, so a fresh `@type: ex:AuditEvent` insertion creates a new subject the targeting doesn't match. Prefer the verb form for new policies; it says what it means and closes the un-typing edge.

## Failure shape

When a transaction is rejected, the API returns:

```json
{
  "error": "policy_denied",
  "message": "Users can only update their own email.",
  "policy": "http://example.org/email-restriction",
  "subject": "http://example.org/jane",
  "property": "http://schema.org/email"
}
```

`f:exMessage` is the user-visible string. The policy `@id`, the offending subject, and the property are reported for diagnostics.

When no `f:exMessage` is set, a generic message is returned (`"policy denied"`); the structured fields are still present so a client can surface the right error to a user.

## WHERE/DELETE/INSERT semantics with policy

A WHERE/DELETE/INSERT transaction proceeds in three phases — match → retract → assert. The two policy actions apply at different phases:

- **`f:view` filters the match phase.** The WHERE clause is a *read*, so it binds only the flakes the requesting identity may view — exactly as the same patterns would in a query. An identity therefore cannot conditionally match on data it can't see: `INSERT { ?s ex:flag true } WHERE { ?s ex:salary ?v . FILTER(?v > 100000) }` binds nothing when `ex:salary` isn't viewable, so a conditional write can't be used to probe hidden values.
- **`f:modify` rejects the write.** Enforcement runs on the staged flakes from the retract/assert phases; any flake the identity can't modify rejects the whole transaction.

```sparql
PREFIX ex:     <http://example.org/>
PREFIX schema: <http://schema.org/>

WHERE  { ?u schema:email ?old . FILTER(?u = ex:jane) }
DELETE { ?u schema:email ?old }
INSERT { ?u schema:email "new@flur.ee" }
```

Run by an identity that **can view** Jane's email but lacks **modify** rights on it:

- The WHERE binds Jane's email (it is viewable), so the DELETE/INSERT are staged.
- The DELETE retraction stages a flake the identity can't modify — **rejected**.

Run by an identity that **cannot view** Jane's email:

- The WHERE binds nothing — the hidden value is never read, so it can't be inferred from whether the write succeeded. A WHERE/DELETE/INSERT that matches no rows produces no flakes and is reported as an empty transaction.

So pairing an `f:modify` policy with a same-shape `f:view` policy turns a would-be modify *rejection* into a clean no-op: the WHERE stops matching the protected rows, so nothing is staged to reject.

## Signed transactions and impersonation

When a transaction is signed (JWS or VC-wrapped), the signing key's identity replaces the bearer identity for policy purposes. The signed credential becomes the source of truth: the server verifies the signature, resolves the signer's identity entity, and applies that identity's `f:policyClass` policies.

For the impersonation rules — when `--as <iri>` is honored vs force-overridden — see [Policy in queries → Remote impersonation](policy-in-queries.md#remote-impersonation-how-its-authorized). The same gate applies to transactions.

See [Signed / credentialed transactions](../transactions/signed-transactions.md) for the wire format.

## Provenance

Every committed transaction carries the asserting identity in its commit metadata. Combined with policy enforcement, this gives a clean audit trail:

- The identity is recorded on the commit.
- The policies in effect at commit time are themselves time-travelable.
- Replay-from-commit produces the same policy decisions.

## Performance considerations

- **Stage cost dominates.** Most of the work is staging the transaction (computing assertions/retractions, building the novelty layer). Policy checks add a small per-flake cost on top.
- **Required policies short-circuit.** A failure rejects the transaction immediately without checking remaining flakes.
- **Batch transactions amortize loading.** Loading the policy set is per-transaction, not per-flake — large batched transactions pay the load cost once.
- **Cache identity properties.** The identity's `@type`, `f:policyClass`, and any role tags used in `f:query` are loaded once per transaction.
- **Config resolution is memoized.** Learning whether a ledger declares policy requires reading its `#config` graph, which the write path now does on every transaction. That read is cached per-ledger and invalidated only when a commit actually writes the config graph, so a configured-but-static ledger under sustained writes resolves its config once per config change — not once per write (nor once per stage/commit retry). Unconfigured ledgers short-circuit before any scan. The cache is a fail-safe fast path: it is consulted only at head with a live handle, and any miss or ambiguity resolves fresh, so it can never serve stale (fail-open) policy.

## Testing policies from the CLI

The same `--as`, `--policy-class`, and `--default-allow` flags used on `fluree query` are available on `fluree insert`, `fluree upsert`, and `fluree update` so you can verify write-time enforcement without any client code:

```bash
# Attempt a write as an identity that lacks the f:modify policy — expect failure
fluree insert --as ex:readOnlyIdentity --policy-class ex:CorpPolicy -f new-data.ttl

# Same write as an authorized identity — expect success
fluree insert --as ex:writerIdentity --policy-class ex:CorpPolicy -f new-data.ttl
```

The CLI transports these options locally or through HTTP headers/body opts. Authenticated servers bind them to verified policy selection. Application-selected policies require explicit [trusted authorization](policy-authorization.md); policy-free identities do not confer impersonation privileges.

### Transaction enforcement is end-to-end

JSON-LD transaction options are bound after header merging, then carried into consensus as governance. SPARQL UPDATE, Cypher, Turtle/TriG, and push ingestion use the same verified selection. Malformed JSON policy options are rejected rather than falling back to unrestricted governance. The resulting policy context enforces modify restrictions while staging the transaction.

## Related documentation

- [Policy model and inputs](policy-model.md) — node shape, combining algorithm, request-time options
- [Policy enforcement (concepts)](../concepts/policy-enforcement.md) — model overview
- [Policy in queries](policy-in-queries.md) — read-time enforcement
- [Cross-ledger policy](cross-ledger-policy.md) — transaction-time enforcement under cross-ledger `f:policySource`
- [Cookbook: Access control policies](../guides/cookbook-policies.md) — worked patterns
- [Programmatic policy API (Rust)](programmatic-policy.md) — building `PolicyContext` and using `transact_tracked_with_policy`
- [Signed / credentialed transactions](../transactions/signed-transactions.md) — JWS / VC transaction wrapping
- [Transaction overview](../transactions/overview.md) — transaction lifecycle
