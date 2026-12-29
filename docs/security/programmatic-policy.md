# Programmatic Policy API (Rust)

This guide covers how to use Fluree's policy system programmatically in Rust applications.

## Overview

There are two main approaches to applying policies programmatically:

1. **Identity-based policies** (`wrap_identity_policy_view`): Policies stored in the database and loaded via `f:policyClass` on an identity subject
2. **Inline policies** (`wrap_policy_view` with `opts.policy`): Policies provided directly in the query/transaction options

## Identity-Based Policy Lookup

The recommended approach for production systems. Policies are stored in the ledger and loaded dynamically based on the identity's `f:policyClass` property.

### Storing Policies in the Database

First, insert policies with types that will be referenced by identities:

```rust
let policies = json!({
    "@context": {
        "f": "https://ns.flur.ee/db#",
        "ex": "http://example.org/ns/",
        "schema": "http://schema.org/"
    },
    "@graph": [
        // Identity with policy class assignment
        {
            "@id": "http://example.org/identity/alice",
            "f:policyClass": [{"@id": "ex:EmployeePolicy"}],
            "ex:user": {"@id": "ex:alice"}
        },

        // SSN restriction policy - only see your own SSN
        {
            "@id": "ex:ssnRestriction",
            "@type": ["f:AccessPolicy", "ex:EmployeePolicy"],
            "f:required": true,
            "f:onProperty": [{"@id": "schema:ssn"}],
            "f:action": {"@id": "f:view"},
            "f:query": serde_json::to_string(&json!({
                "where": {
                    "@id": "?$identity",
                    "http://example.org/ns/user": {"@id": "?$this"}
                }
            })).unwrap()
        },

        // Default allow policy for other properties
        {
            "@id": "ex:defaultAllowView",
            "@type": ["f:AccessPolicy", "ex:EmployeePolicy"],
            "f:action": {"@id": "f:view"},
            "f:allow": true
        }
    ]
});

// Prefer the lazy Graph API for transactions
fluree.graph("mydb:main")
    .transact()
    .insert(&policies)
    .commit()
    .await?;
```

### Using wrap_identity_policy_view

Create a policy-wrapped view using an identity IRI:

```rust
use fluree_db_api::{wrap_identity_policy_view, FlureeBuilder, GraphDb};

let fluree = FlureeBuilder::memory().build_memory();
let ledger = fluree.ledger("mydb:main").await?;

// Wrap the ledger with identity-based policy
let wrapped = wrap_identity_policy_view(
    &ledger,
    "http://example.org/identity/alice",  // identity IRI
    true  // default_allow: allow access when no policy matches
).await?;

// Check policy properties
assert!(!wrapped.is_root(), "Should not be root/unrestricted");

// Create a view with the policy applied, then query using the builder
let view = GraphDb::from_ledger_state(&ledger)
    .with_policy(std::sync::Arc::new(wrapped.policy().clone()));

let query = json!({
    "select": ["?s", "?ssn"],
    "where": {
        "@id": "?s",
        "@type": "ex:User",
        "schema:ssn": "?ssn"
    }
});

let result = view.query(&fluree)
    .jsonld(&query)
    .execute()
    .await?;
```

### How Identity Lookup Works

When you call `wrap_identity_policy_view`:

1. Fluree queries for policies via the identity's `f:policyClass`:
   ```sparql
   SELECT ?policy WHERE {
       <identity-iri> f:policyClass ?class .
       ?policy a ?class .
       ?policy a f:AccessPolicy .
   }
   ```

2. Each matching policy's properties are loaded (`f:action`, `f:allow`, `f:query`, `f:onProperty`, etc.)

3. The `?$identity` variable is automatically bound to the identity IRI for use in `f:query` policies

## Inline Policies with policy-values

For cases where policies should not be stored in the database, use inline policies with explicit `?$identity` binding.

### GovernanceOptions Pattern

```rust
use fluree_db_api::{GovernanceOptions, wrap_policy_view};
use std::collections::HashMap;

let policy = json!([{
    "@id": "ex:inlineSsnPolicy",
    "f:required": true,
    "f:onProperty": [{"@id": "http://schema.org/ssn"}],
    "f:action": "f:view",
    "f:query": serde_json::to_string(&json!({
        "where": {
            "@id": "?$identity",
            "http://example.org/ns/user": {"@id": "?$this"}
        }
    })).unwrap()
}]);

let opts = GovernanceOptions {
    policy: Some(policy),
    policy_values: Some(HashMap::from([(
        "?$identity".to_string(),
        json!({"@id": "http://example.org/identity/alice"}),
    )])),
    default_allow: Some(true),
    ..Default::default()
};

let wrapped = wrap_policy_view(&ledger, &opts).await?;
```

### Using query_from with Inline Policy

For FROM-driven queries where policy options are embedded in the query body, use `query_from()`:

```rust
let query = json!({
    "@context": {
        "ex": "http://example.org/ns/",
        "schema": "http://schema.org/"
    },
    "from": "mydb:main",
    "opts": {
        "default-allow": true,
        "policy": [{
            "@id": "inline-ssn-policy",
            "f:required": true,
            "f:onProperty": [{"@id": "http://schema.org/ssn"}],
            "f:action": "f:view",
            "f:query": serde_json::to_string(&json!({
                "where": {
                    "@id": "?$identity",
                    "http://example.org/ns/user": {"@id": "?$this"}
                }
            })).unwrap()
        }],
        "policy-values": {
            "?$identity": {"@id": "http://example.org/identity/alice"}
        }
    },
    "select": ["?s", "?ssn"],
    "where": {
        "@id": "?s",
        "@type": "ex:User",
        "schema:ssn": "?ssn"
    }
});

let result = fluree.query_from()
    .jsonld(&query)
    .execute()
    .await?;
```

### Body Options Through the Graph-Scoped Builder

`fluree.graph(<ledger>).query()` honors the same body `opts` as `query_from()`,
and a ledger's configured `f:policyDefaults` govern a bare read through either.
Use it when the target may be a mapped graph source as well as a native ledger.

A SPARQL request carries the same selection in its
[`# PRAGMA` comments](../query/sparql.md#request-options--pragma) (`identity`,
`policy-class`, `policy-values`, `default-allow`; the inline policy document has
no pragma), and both builders honor them. One limit is worth knowing: a snapshot
materialized with `graph(<ledger>).load()` carries configured defaults but not a
query's own `opts` or pragmas, because it is loaded before any query is attached
and then serves many of them.

To choose the selection in code instead, for a request (such as SPARQL) with no
`opts` to carry it, pass `GovernanceOptions` to `.policy_options(...)` on the
graph-scoped builder, or to `.connection_opts(...)` on `query_from()`. The two
differ on JSON-LD:

- `.policy_options(...)` replaces what the request would select for itself,
  whether a JSON-LD body's `opts` or a SPARQL request's pragmas.
- `.connection_opts(...)` replaces only a SPARQL request's pragmas. On a JSON-LD
  request it does nothing, and the body's `opts` select; put the options in
  `opts` instead.

Either way, reconcile the two first if both should count.

```rust
let opts = GovernanceOptions {
    identity: Some("http://example.org/aliceIdentity".into()),
    ..Default::default()
};
let result = fluree.graph("mydb:main")
    .query()
    .sparql("SELECT ?s WHERE { ?s <http://example.org/ssn> ?v }")
    .policy_options(opts)
    .execute_formatted()
    .await?;
```

## Policy Options Precedence

When multiple policy options are provided, they follow this precedence:

| Priority | Option | Behavior |
|----------|--------|----------|
| 1 (highest) | `opts.identity` | Query `f:policyClass` policies, auto-bind `?$identity` |
| 2 | `opts.policy_class` | Query policies of specified types |
| 3 (lowest) | `opts.policy` | Use inline policy JSON directly |

**Important:** If `opts.identity` is set, inline `opts.policy` is ignored.

## Policy Structure Reference

### f:allow (Static Allow/Deny)

```json
{
    "@id": "ex:allowAll",
    "@type": ["f:AccessPolicy", "ex:MyPolicyClass"],
    "f:action": {"@id": "f:view"},
    "f:allow": true
}
```

### f:query (Dynamic Evaluation)

```json
{
    "@id": "ex:ownerOnly",
    "@type": ["f:AccessPolicy", "ex:MyPolicyClass"],
    "f:action": {"@id": "f:view"},
    "f:onProperty": [{"@id": "schema:ssn"}],
    "f:required": true,
    "f:query": "{\"where\": {\"@id\": \"?$identity\", \"ex:user\": {\"@id\": \"?$this\"}}}"
}
```

### Policy Properties

| Property | Type | Description |
|----------|------|-------------|
| `f:action` | `f:view` / `f:modify` | What action this policy applies to |
| `f:allow` | boolean | Static allow (true) or deny (false) |
| `f:query` | string (JSON) | Query that must return results for access to be granted |
| `f:onProperty` | IRI(s) | Restrict policy to specific properties |
| `f:onSubject` | IRI(s) | Restrict policy to specific subjects |
| `f:onClass` | IRI(s) | Restrict policy to instances of specific classes |
| `f:required` | boolean | If true, this policy MUST allow for access to be granted |
| `f:exMessage` | string | Custom error message when policy denies access |

A policy naming more than one of `f:onProperty`, `f:onSubject` and `f:onClass` applies only where all of them match.

### Special Variables

| Variable | Binding |
|----------|---------|
| `?$identity` | The identity IRI (from `opts.identity` or `policy_values["?$identity"]`) |
| `?$this` | The subject being accessed (for property-level policies) |

## Policy Combining Algorithm

When multiple policies match a flake, they are combined using **Deny Overrides**:

1. If **any** matching policy explicitly denies (`f:allow: false`), access is **denied**
2. If any targeted policy allows (`f:allow: true` or `f:query` returns true), access is **granted** — every targeted policy is evaluated, regardless of order
3. If a targeted policy's `f:query` returns false and no other targeted policy allows, access is **denied** (doesn't fall through to Default policies)
4. If no policies match and `default_allow` is `true` → access is **granted**
5. Otherwise, access is **denied**

> **Identity selects, and always binds:** in identity mode the identity's `f:policyClass` triples select its stored policies. An identity with none, or with no facts in the ledger at all, selects no stored policies, and `default_allow` governs: an unknown identity with `default_allow: true` is granted access. That is the intended behavior for deployments where an application layer handles authorization and Fluree records signed transactions for provenance. Set `default_allow: false` for fail-closed behavior. Either way, `?$identity` binds to the identity the request names, whether or not the ledger holds facts about it, so inline and class-selected `f:query` conditions evaluate against that identity.

**Important:** Inline policies must use full IRIs (e.g., `"http://schema.org/ssn"`), not compact IRIs (e.g., `"schema:ssn"`). Compact IRIs in inline policies are not expanded.

## Transactions with Policy

Policies can also be applied to transactions using the builder API. The
recommended entry point is `build_transact_policy_context`, which honors
the ledger's `#config` graph the same way the server transact path does:
it merges config policy defaults (`f:policyClass`, `f:defaultAllow`) into
the supplied options and resolves `f:policySource` — same-ledger named
graphs and cross-ledger model references — before building the context.
It returns `None` when neither the request nor the config supplies any
policy input (run as root):

```rust
let policy_ctx = fluree_db_api::build_transact_policy_context(
    &fluree,
    &ledger.snapshot,
    ledger.novelty.as_ref(),
    Some(ledger.novelty.as_ref()),
    ledger.t(),
    &qc_opts,
).await?; // -> Option<PolicyContext>
```

The lower-level `build_policy_context_from_opts` remains available when
you want to control the policy graphs yourself (it does no config
resolution and no defaults merge):

```rust
use fluree_db_api::policy_builder;

let policy_ctx = policy_builder::build_policy_context_from_opts(
    &ledger.snapshot,
    ledger.novelty.as_ref(),
    Some(ledger.novelty.as_ref()),
    ledger.t(),
    &qc_opts,
    &[0], // default graph; use resolve_policy_source_g_ids() for config-driven graphs
).await?;

let txn = json!({
    "@context": {"ex": "http://example.org/ns/"},
    "insert": [
        {"@id": "ex:alice", "ex:data": "secret"}
    ]
});

// Use the transaction builder with policy
let result = fluree.graph("mydb:main")
    .transact()
    .update(&txn)
    .policy(policy_ctx)
    .commit()
    .await;

match result {
    Ok(txn_result) => println!("Transaction succeeded at t={}", txn_result.ledger.t()),
    Err(e) => println!("Policy denied: {}", e),
}
```

## Historical Views with Policy

For time-travel queries with policy, load a historical graph and apply policy as a view overlay:

```rust
use fluree_db_api::{GovernanceOptions, GraphDb};

// Load a historical view
let graph = fluree.view_at_t("mydb:main", 100).await?;

// Apply policy to create a view
let policy_ctx = policy_builder::build_policy_context_from_opts(
    &ledger.snapshot,
    ledger.novelty.as_ref(),
    Some(ledger.novelty.as_ref()),
    ledger.t(),
    &opts,
    &[0],
).await?;

let view = graph.with_policy(std::sync::Arc::new(policy_ctx));

// Query the historical view with policy applied
let result = view.query(&fluree)
    .jsonld(&query)
    .execute()
    .await?;
```

## API Reference

### wrap_identity_policy_view

```rust
pub async fn wrap_identity_policy_view<'a>(
    ledger: &'a LedgerState,
    identity_iri: &str,
    default_allow: bool,
) -> Result<PolicyWrappedView<'a>>
```

Creates a policy-wrapped view using identity-based `f:policyClass` lookup.

**Parameters:**
- `ledger`: The ledger state to wrap
- `identity_iri`: IRI of the identity subject (will query `f:policyClass`)
- `default_allow`: Whether to allow access when no policies match (combining algorithm steps 4–5). It applies as given, including for an identity with no `f:policyClass` or no facts in the ledger

### wrap_policy_view

```rust
pub async fn wrap_policy_view<'a>(
    ledger: &'a LedgerState,
    opts: &GovernanceOptions,
) -> Result<PolicyWrappedView<'a>>
```

Creates a policy-wrapped view from governance options.

**GovernanceOptions fields:**
- `identity`: Identity IRI for `f:policyClass` lookup
- `policy`: Inline policy JSON
- `policy_class`: Policy class IRIs to query
- `policy_values`: Variable bindings for policy queries
- `default_allow`: Default access when no policies match. Tri-state: `None` lets the ledger's configured `f:defaultAllow` fill it in, `Some(v)` is an explicit request value. Unset on both sides is fail-closed.
- `server_identity`: The auth-layer-verified caller identity, and the only thing `f:overrideControl` gates on. Never parsed from a request body or header. An application embedding this API is the auth layer for its deployment and sets it from the identity it verified; left unset, `f:IdentityRestricted` denies the override. See [Override control](../ledger-config/override-control.md#identity-verification).

### PolicyWrappedView

```rust
impl PolicyWrappedView {
    /// Check if this is a root/unrestricted policy
    pub fn is_root(&self) -> bool;

    /// Get the underlying policy context
    pub fn policy(&self) -> &PolicyContext;

    /// Get the policy enforcer for query execution
    pub fn enforcer(&self) -> &Arc<QueryPolicyEnforcer>;
}
```

## Best Practices

### 1. Prefer Identity-Based Policies

Store policies in the database for:
- Version control with data
- Audit trail of policy changes
- Dynamic policy updates without code changes
- Time-travel to historical policy states

### 2. Use HTTP IRIs for Identities

HTTP IRIs are more portable than DIDs for identity subjects:

```rust
// Recommended
let identity = "http://example.org/identity/alice";

// Also works but may have encoding issues
let identity = "did:key:z6MkhaXgBZDvotDkL5257faiztiGiC2QtKLGpbnnEGta2doK";
```

### 3. Always Set default_allow Explicitly

```rust
// Be explicit about default behavior
let wrapped = wrap_identity_policy_view(&ledger, identity, false).await?;
//                                                          ^^^^^ explicit deny
```

### 4. Handle Policy Errors

```rust
let graph = GraphDb::from_ledger_state(&ledger)
    .with_policy(std::sync::Arc::new(policy_ctx));

match graph.query(&fluree).jsonld(&query).execute().await {
    Ok(result) => process_results(result),
    Err(ApiError::PolicyDenied { message, policy_id }) => {
        log::warn!("Access denied by {}: {}", policy_id, message);
        // Return empty or error to user
    }
    Err(e) => return Err(e),
}
```

## Related Documentation

- [Policy Model](policy-model.md) - Policy structure and evaluation
- [Policy in Queries](policy-in-queries.md) - Query-time enforcement
- [Policy in Transactions](policy-in-transactions.md) - Transaction-time enforcement
- [Cross-ledger policy](cross-ledger-policy.md) - Govern many data ledgers from one model ledger via `f:policySource` with `f:ledger`; `db_with_policy` dispatches automatically when the data ledger's `#config` is cross-ledger.
- [Rust API](../getting-started/rust-api.md) - General Rust API usage
