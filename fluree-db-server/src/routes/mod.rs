//! HTTP route handlers and router configuration

mod admin;
pub(crate) mod admin_auth;
mod audit;
mod bm25;
mod commits;
mod context;
#[cfg(feature = "delta")]
mod delta;
mod encryption;
mod events;
pub(crate) use encryption::rotation_holder;
#[cfg(feature = "http")]
mod api_source;
mod export;
mod graph_store;
#[cfg(feature = "graphql")]
pub mod graphql;
#[cfg(feature = "iceberg")]
mod iceberg;
#[cfg(feature = "iceberg")]
mod iceberg_ssrf;
mod import;
mod ledger;
mod log;
mod nameservice_refs;
mod pack;
mod policy_auth;
mod push;
pub(crate) mod query;
mod reasoning_indexes;
pub(crate) mod serving;
mod show;
mod sparql_protocol;
#[cfg(feature = "sql")]
mod sql;
mod storage_proxy;
mod stream_query;
mod stubs;
mod submissions;
pub(crate) mod transact;
#[cfg(feature = "shacl")]
mod validate;

use crate::state::AppState;
use axum::{
    middleware,
    routing::{get, post, put, MethodRouter},
    Router,
};
use std::sync::Arc;
use tower_http::cors::{Any, CorsLayer};

/// On a query peer, send the request to the transaction server, as the
/// transaction routes do; elsewhere, serve it here. For routes whose handlers
/// read the request through typed extractors, so cannot forward it
/// themselves.
async fn forward_on_peer(
    axum::extract::State(state): axum::extract::State<Arc<AppState>>,
    request: axum::extract::Request,
    next: middleware::Next,
) -> axum::response::Response {
    if state.config.server_role == crate::config::ServerRole::Peer {
        return transact::forward_write_request(&state, request).await;
    }
    next.run(request).await
}

/// [`forward_on_peer`] for one route's method router.
fn forwarded_on_peer<S>(methods: MethodRouter<S>, state: &Arc<AppState>) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    methods.layer(middleware::from_fn_with_state(
        Arc::clone(state),
        forward_on_peer,
    ))
}

/// Apply the Raft follower-forward middleware to a leader-only
/// subrouter when the server was constructed with a Raft handle.
/// Single-node and peer-mode deployments pass through unchanged.
///
/// Generic over the router's state type so it composes both before
/// and after a downstream `.with_state(...)` call.
#[cfg(feature = "raft")]
fn apply_leader_forward<S>(router: Router<S>, state: &Arc<AppState>) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    if let Some(integration) = &state.raft {
        router.layer(middleware::from_fn_with_state(
            Arc::clone(&integration.forwarder),
            fluree_db_consensus::raft::forward::forward_to_leader,
        ))
    } else {
        router
    }
}

/// [`apply_leader_forward`] for one route's method router.
#[cfg(feature = "raft")]
fn apply_leader_forward_methods<S>(
    methods: MethodRouter<S>,
    state: &Arc<AppState>,
) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    if let Some(integration) = &state.raft {
        methods.layer(middleware::from_fn_with_state(
            Arc::clone(&integration.forwarder),
            fluree_db_consensus::raft::forward::forward_to_leader,
        ))
    } else {
        methods
    }
}

#[cfg(not(feature = "raft"))]
fn apply_leader_forward_methods<S>(
    methods: MethodRouter<S>,
    _state: &Arc<AppState>,
) -> MethodRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    methods
}

#[cfg(not(feature = "raft"))]
fn apply_leader_forward<S>(router: Router<S>, _state: &Arc<AppState>) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router
}

/// Build the main application router
pub fn build_router(state: Arc<AppState>) -> Router {
    // v1 API (versioned base path).
    //
    // Ledger names may contain `/`, so ledger-scoped routes use `*ledger`
    // (greedy tail) with the operation first (e.g. `/v1/fluree/query/<ledger...>`).

    // Admin-protected leader-coordinated writes — need to run on the
    // current Raft leader so the state-machine proposal originates
    // there. Followers transparently HTTP-forward via the layer
    // applied below.
    let v1_admin_protected_writes = Router::new()
        .route("/create", post(ledger::create))
        .route("/drop", post(ledger::drop))
        // Dropped ledgers stay in a registry until restored or purged.
        .route("/dropped/restore", post(ledger::restore_dropped))
        .route("/dropped/purge", post(ledger::purge_dropped))
        // Deletes instance folders nothing references: storage-wide.
        .route("/dropped/sweep", post(ledger::sweep_orphans))
        .route("/reindex", post(ledger::reindex))
        // Targeted query removal: retracts current occurrences through the
        // ordered write path and publishes the removal journal, both
        // leader-coordinated.
        .route("/remove/*ledger", post(ledger::remove_occurrences_tail))
        // Permanent erasure: the removal on every branch holding the
        // occurrences, then proofs in the background.
        .route("/erase/*ledger", post(ledger::erase_occurrences_tail))
        // Indexes pending commits and compacts the pooled delta, for
        // deployments without a long-running indexer.
        .route("/index", post(ledger::index))
        // Reclaims index artifacts no index chain references. Deletes storage
        // and holds the ledger against indexing, so it is admin-gated and
        // runs where the indexer does.
        .route("/sweep", post(ledger::sweep))
        .route("/sweep/plan", post(ledger::sweep_plan))
        // Encryption key rotation: rewrites storage and holds the sweep on
        // one node, so it is admin-gated and runs where the indexer does.
        .route("/encryption/rotate", post(encryption::rotate))
        .route("/encryption/rotate/pause", post(encryption::rotate_pause))
        .route("/encryption/rotate/cancel", post(encryption::rotate_cancel))
        .route("/encryption/rotate/verify", post(encryption::rotate_verify))
        .route("/branch", post(ledger::create_branch))
        .route("/drop-branch", post(ledger::drop_branch))
        .route("/drop-graph", post(ledger::drop_named_graph))
        .route("/rebase", post(ledger::rebase))
        .route("/merge", post(ledger::merge))
        .route("/revert", post(ledger::revert))
        // BM25 full-text index creation and sync. Both publish through
        // `GraphSourcePublisher`, which under Raft proposes
        // `PublishGraphSource` / `PublishGraphSourceIndex` — so they have to
        // originate on the leader. Listing, inspection, and drop reuse the
        // graph-source fallbacks in `/ledgers`, `/info`, and `/drop`.
        // Reasoning indexes publish their registrations and generations
        // through the nameservice, so they originate on the leader.
        .route(
            "/reasoning-indexes/register",
            post(reasoning_indexes::register),
        )
        .route("/reasoning-indexes/list", post(reasoning_indexes::list))
        .route("/reasoning-indexes/retire", post(reasoning_indexes::retire))
        .route(
            "/reasoning-indexes/refresh",
            post(reasoning_indexes::refresh),
        )
        .route("/bm25/create", post(bm25::bm25_create))
        .route("/bm25/sync", post(bm25::bm25_sync))
        // Wholesale .flpack restore: creates a new ledger from a trusted
        // archive. Writes prebuilt index artifacts, so admin-gated.
        .route("/import/*ledger", post(import::import_ledger_tail))
        // Negotiated upload flow for size-capped clients (mint/complete
        // are admin-gated; the blob PUT below is token-authorized;
        // status is read-only and sits in the reads block).
        .route("/import-upload", post(import::mint_upload))
        .route(
            "/import-upload/:import_id/complete",
            post(import::complete_upload),
        );

    #[cfg(feature = "iceberg")]
    let v1_admin_protected_writes = v1_admin_protected_writes
        .route("/iceberg/map", post(iceberg::iceberg_map))
        .route("/iceberg/materialize", post(iceberg::iceberg_materialize))
        .route("/iceberg/track", post(iceberg::iceberg_track))
        .route("/iceberg/untrack", post(iceberg::iceberg_untrack));

    #[cfg(feature = "sql")]
    let v1_admin_protected_writes = v1_admin_protected_writes.route("/sql/map", post(sql::sql_map));
    #[cfg(feature = "delta")]
    let v1_admin_protected_writes =
        v1_admin_protected_writes.route("/delta/map", post(delta::delta_map));
    #[cfg(feature = "http")]
    let v1_admin_protected_writes =
        v1_admin_protected_writes.route("/api/map", post(api_source::api_map));

    // Admin auth runs BEFORE leader-forward. Axum runs the
    // last-applied layer outermost, so `require_admin_token`
    // (applied after `apply_leader_forward`) is the outer layer and
    // gates the request first: an unauthenticated write is rejected
    // locally with 401 rather than relayed across the cluster —
    // forwarding an unauthenticated request would be a DoS
    // amplifier. The trade-off is that a follower whose JWKS cache
    // is stale during a key rotation 401s a request the leader
    // would accept, instead of forwarding it; that's the safe
    // direction to fail. The gate is pinned by
    // `tests/admin_auth_layering.rs`.
    let v1_admin_protected_writes = apply_leader_forward(v1_admin_protected_writes, &state);

    let v1_admin_protected_writes = v1_admin_protected_writes
        .layer(middleware::from_fn_with_state(
            state.clone(),
            admin_auth::require_admin_token,
        ))
        .with_state(state.clone());

    // Admin-protected reads — same admin-token bracket but no
    // leader-forward. These either read ledger data (any node has it
    // via replicated commit log + storage) or per-node ephemeral
    // state. Leader-forwarding them would either burn an extra hop
    // for no functional gain (export) or actively misroute the
    // request away from the node that owns the state (import status,
    // which lives in this node's `import_jobs` map).
    let v1_admin_protected_reads = Router::new()
        // RDF export — pure read; bypasses per-flake policy filtering
        // today, hence admin-gated.
        .route("/export/*ledger", post(export::export_ledger_tail))
        // Status of a negotiated upload — reads this node's
        // `state.import_jobs` map (each node owns the jobs it minted).
        .route("/import-upload/:import_id", get(import::import_status))
        // Held encryption key ids and the rotation record; the record is
        // storage-resident, so any node answers.
        .route("/encryption", get(encryption::encryption))
        .route("/encryption/rotate/status", get(encryption::rotate_status))
        // The dropped-ledger registry, restorable or purgeable by instance.
        .route("/dropped", get(ledger::list_dropped));

    // Read-only Iceberg catalog browse / metadata preview. POSTs (the inline
    // connection carries a secret in the body) but they mutate nothing and
    // create no graph source, so they sit in the reads block (no leader-forward).
    #[cfg(feature = "iceberg")]
    let v1_admin_protected_reads = v1_admin_protected_reads
        .route(
            "/iceberg/catalog/browse",
            post(iceberg::iceberg_catalog_browse),
        )
        .route(
            "/iceberg/catalog/preview",
            post(iceberg::iceberg_catalog_preview),
        )
        .route(
            "/iceberg/catalog/verify",
            post(iceberg::iceberg_catalog_verify),
        )
        .route(
            "/iceberg/r2rml/generate",
            post(iceberg::iceberg_r2rml_generate),
        )
        .route(
            "/iceberg/r2rml/validate",
            post(iceberg::iceberg_r2rml_validate),
        );
    // The same for a Delta source on Unity Catalog.
    #[cfg(feature = "delta")]
    let v1_admin_protected_reads = v1_admin_protected_reads
        .route("/delta/catalog/browse", post(delta::delta_catalog_browse))
        .route("/delta/catalog/preview", post(delta::delta_catalog_preview))
        .route("/delta/catalog/verify", post(delta::delta_catalog_verify))
        .route("/delta/r2rml/generate", post(delta::delta_r2rml_generate))
        .route("/delta/r2rml/validate", post(delta::delta_r2rml_validate));
    // Materialization tracking-worker status — reads this node's worker state.
    #[cfg(feature = "iceberg")]
    let v1_admin_protected_reads =
        v1_admin_protected_reads.route("/iceberg/tracking", get(iceberg::iceberg_tracking_status));

    let v1_admin_protected_reads = v1_admin_protected_reads
        .layer(middleware::from_fn_with_state(
            state.clone(),
            admin_auth::require_admin_token,
        ))
        .with_state(state.clone());

    // Leader-only writes outside the admin-token bracket: transactions,
    // precomputed-commit push, and nameservice ref advances. Under
    // Raft these all propose state-machine commands and must run on
    // the current leader; followers transparently HTTP-forward via
    // the layer below.
    let v1_leader_only_routes = Router::new()
        // Transaction endpoints
        .route("/update", post(transact::update))
        .route("/update/*ledger", post(transact::update_ledger_tail))
        .route("/insert", post(transact::insert))
        .route("/insert/*ledger", post(transact::insert_ledger_tail))
        .route("/upsert", post(transact::upsert))
        .route("/sync", post(transact::sync))
        .route("/upsert/*ledger", post(transact::upsert_ledger_tail))
        .route("/sync/*ledger", post(transact::sync_ledger))
        // Commit-push endpoints (precomputed commits). The second takes a
        // push whose commits include a merge; see `routes::push`.
        .route("/push/*ledger", post(push::push_ledger_tail))
        .route("/push-merges/*ledger", post(push::push_merges_ledger_tail))
        // Nameservice ref endpoints (for remote sync). A peer sends them to
        // the transaction server, whose nameservice they advance.
        .route(
            "/nameservice/refs/:alias/commit",
            forwarded_on_peer(post(nameservice_refs::push_commit_head), &state),
        )
        .route(
            "/nameservice/refs/:alias/index",
            forwarded_on_peer(post(nameservice_refs::push_index_head), &state),
        )
        .route(
            "/nameservice/refs/:alias/init",
            forwarded_on_peer(post(nameservice_refs::init_ledger), &state),
        );
    let v1_leader_only_routes = apply_leader_forward(v1_leader_only_routes, &state);

    // Graph Store Protocol: reads run locally like `/query`; writes are
    // leader-only like `/sync`. One path, so one method router (axum refuses
    // a path registered in two merged routers).
    let graph_store_writes = put(graph_store::put)
        .post(graph_store::post)
        .delete(graph_store::delete);
    let graph_store =
        get(graph_store::get).merge(apply_leader_forward_methods(graph_store_writes, &state));

    // Read-only routes that nonetheless need leader-forward because
    // their backing state lives in the leader's per-process caches.
    // Today: submission status, which reads from the
    // [`CachingCommitter`]'s in-process idempotency cache. A follower
    // serving this locally returns `Unknown` for a key the leader
    // accepted (the cache is per-process) — leader-forward closes
    // that hole. Note that this still has a known gap across leader
    // transitions: the new leader's cache won't carry entries the
    // old leader served; clients hitting that gap need to re-issue
    // (idempotency dedups the actual write) or verify via the commit
    // log endpoint. Serving from replicated idempotency state would
    // close the gap entirely but requires adding op-type metadata to
    // the persisted `ApplyRecord` — tracked as a follow-up.
    let v1_leader_forwarded_reads = Router::new().route(
        "/submissions/:key/*ledger",
        get(submissions::submission_status),
    );
    let v1_leader_forwarded_reads = apply_leader_forward(v1_leader_forwarded_reads, &state);

    let v1 = Router::new()
        // Admin endpoints (stats and whoami are read-only, no auth required)
        .route("/stats", get(admin::stats))
        .route("/whoami", get(admin::whoami))
        // Ledger management (read-only)
        .route("/ledgers", get(ledger::list_ledgers))
        .route("/info/*ledger", get(ledger::info_ledger_tail))
        .route("/retention/*ledger", get(ledger::retention_status_tail))
        .route("/exists/*ledger", get(ledger::exists_ledger_tail))
        .route("/branch/*ledger", get(ledger::list_branches))
        .route("/merge-preview/*ledger", get(ledger::merge_preview))
        .route("/revert-preview/*ledger", get(ledger::revert_preview))
        // Merge admin-protected leader-coordinated writes
        .merge(v1_admin_protected_writes)
        // Merge admin-protected local reads
        .merge(v1_admin_protected_reads)
        // Merge leader-only routes (Raft-forwarded when applicable)
        .merge(v1_leader_only_routes)
        // Query endpoints
        .route("/query", get(query::query_get).post(query::query))
        .route(
            "/query/*ledger",
            get(query::query_ledger_get).post(query::query_ledger_tail),
        )
        .route("/multi-query", post(query::multi_query))
        .route("/data/*ledger", graph_store)
        // Streaming SELECT results as NDJSON. Separate route family so the
        // standard /query path is untouched. Connection-scoped (no path ledger)
        // and ledger-scoped (greedy tail) forms.
        .route("/stream/query", post(stream_query::stream_query_connection))
        .route(
            "/stream/query/*ledger",
            post(stream_query::stream_query_ledger_tail),
        )
        .route("/explain", get(query::explain).post(query::explain))
        .route(
            "/explain/*ledger",
            get(query::explain_ledger_tail).post(query::explain_ledger_tail),
        )
        // Submission status lookup (by idempotency key). Mounted as
        // a leader-forwarded sub-router above so a follower doesn't
        // answer from its empty per-process cache.
        .merge(v1_leader_forwarded_reads)
        // Default context management
        .route(
            "/context/*ledger",
            get(context::get_context).put(context::set_context),
        )
        // Commit show endpoint (decoded commit with resolved IRIs)
        .route("/show/*ledger", get(show::show_ledger_tail))
        // Commit log endpoint (lightweight per-commit summaries)
        .route("/log/*ledger", get(log::log_ledger_tail))
        // Commit export endpoint (paginated, replication-grade auth)
        .route("/commits/*ledger", get(commits::commits_ledger_tail))
        // Binary pack stream endpoint (efficient clone/pull)
        .route("/pack/*ledger", post(pack::pack_ledger_tail))
        // Negotiated-upload blob sink (token-authorized via the minted URL, so
        // it sits outside the admin bracket — the URL is the capability).
        .route(
            "/import-upload/:import_id/blob",
            axum::routing::put(import::put_blob),
        )
        // Negotiated-upload multipart part sink (also token-authorized via the
        // minted URL, so it sits outside the admin bracket).
        .route(
            "/import-upload/:import_id/part/:part_number",
            axum::routing::put(import::put_part),
        )
        // SSE event streaming
        .route("/events", get(events::events))
        // Storage proxy endpoints (for peer mode)
        .route("/storage/ns/:alias", get(storage_proxy::get_ns_record))
        .route(
            "/storage/config/:alias",
            get(storage_proxy::get_config_record),
        )
        .route("/storage/block", post(storage_proxy::get_block))
        .route(
            "/storage/objects/:cid",
            get(storage_proxy::get_object_by_cid),
        )
        .route(
            "/nameservice/snapshot",
            forwarded_on_peer(get(nameservice_refs::snapshot), &state),
        )
        // Stub endpoints (not yet implemented)
        .route("/subscribe", get(stubs::subscribe))
        .route("/remote/:path", get(stubs::remote).post(stubs::remote));

    // Vended S3 credentials (absent without the aws feature → 404)
    #[cfg(feature = "aws")]
    let v1 = v1.route(
        "/storage/credentials",
        get(storage_proxy::get_vended_credentials),
    );

    // SHACL validation report (read endpoint; see routes/validate.rs)
    #[cfg(feature = "shacl")]
    let v1 = v1.route(
        "/validate/*ledger",
        get(validate::validate_ledger_tail).post(validate::validate_ledger_tail),
    );

    // GraphQL over the schema derived from the ledger's own data. The SDL sits
    // on its own path rather than a `/schema` suffix: the ledger tail is greedy
    // and ledger names may contain `/`.
    #[cfg(feature = "graphql")]
    let v1 = v1
        .route(
            "/graphql/*ledger",
            get(graphql::graphql_ledger_tail).post(graphql::graphql_ledger_tail),
        )
        .route(
            "/graphql-schema/*ledger",
            get(graphql::graphql_schema_ledger_tail),
        );

    let mut router = Router::new()
        // Health check
        .route("/health", get(admin::health))
        // Auth discovery (CLI auto-configuration)
        .route("/.well-known/fluree.json", get(admin::discovery))
        // Versioned API
        .nest("/v1/fluree", v1)
        // OpenAPI spec
        .route("/swagger.json", get(admin::openapi_spec));

    // Add MCP router if enabled
    if state.config.mcp_enabled {
        let mcp_router = crate::mcp::build_mcp_router(state.clone());
        router = router.nest("/mcp", mcp_router);
    }

    // Add state
    let mut router = router.with_state(state.clone());

    // Enforce the configured request-body cap on every public
    // route. Without this layer, body-consuming extractors fall
    // back to axum's 2 MiB default and `--body-limit` is a no-op.
    router = router.layer(axum::extract::DefaultBodyLimit::max(
        state.config.body_limit,
    ));

    // Add CORS if enabled
    if state.config.cors_enabled {
        router = router.layer(cors_layer());
    }

    router
}

/// CORS layer for browser clients.
///
/// Allowed request headers mirror the preflight's
/// `Access-Control-Request-Headers`. The Fetch spec excludes
/// `Authorization` from the `*` wildcard (it is a "CORS non-wildcard
/// request-header name"), so `allow_headers(Any)` — which emits the literal
/// `*` — broke bearer-token requests from browsers that enforce the rule.
/// Mirroring covers `authorization` and every other header the API reads
/// (the `fluree-*` policy/tracking headers, `idempotency-key`, trace ids,
/// `range`, `if-none-match`, `last-event-id`, …) without a list to keep in
/// sync.
///
/// This is **strictly more permissive** than the `*` it replaces, and
/// deliberately so — the difference is the point of the change, not a side
/// effect of it. Because `*` excludes `Authorization`, cross-origin
/// *authenticated* requests were impossible before and are possible now. The
/// consequence is real for an internal deployment: a page the user visits can
/// reach an internal Fluree server with an `Authorization` header and read the
/// response. That is not CSRF — there are no ambient credentials, so the page
/// must already hold a token — but it does widen the browser-as-pivot surface,
/// and it is the reason browser clients being first-class now makes an origin
/// allow-list worth having (`cors_enabled` is currently a bool with
/// `allow_origin(Any)` hardcoded).
///
/// The expose list makes response metadata — the
/// Range/CAS headers and the `x-fdb-*` tracking headers — readable by
/// browser JavaScript, which otherwise sees only the CORS-safelisted
/// response headers.
fn cors_layer() -> CorsLayer {
    use axum::http::{header, HeaderName};
    use tower_http::cors::AllowHeaders;
    CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(AllowHeaders::mirror_request())
        .expose_headers([
            header::CONTENT_RANGE,
            header::ETAG,
            HeaderName::from_static("x-fluree-content-kind"),
            HeaderName::from_static("x-fluree-block-type"),
            HeaderName::from_static("x-fluree-policy-applied"),
            HeaderName::from_static("x-fdb-time"),
            HeaderName::from_static("x-fdb-fuel"),
            HeaderName::from_static("x-fdb-policy"),
            HeaderName::from_static("x-fdb-policy-enforcement"),
            HeaderName::from_static("x-fdb-reasoning"),
            HeaderName::from_static("x-fdb-warning"),
            HeaderName::from_static("x-fdb-cache"),
        ])
        .max_age(std::time::Duration::from_secs(86400))
}
