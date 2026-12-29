#[path = "admin_auth_layering.rs"]
mod admin_auth_layering;
#[path = "api_source_http_integration.rs"]
mod api_source_http_integration;
#[path = "cross_ledger_http_integration.rs"]
mod cross_ledger_http_integration;
#[path = "encryption_rotation_http.rs"]
mod encryption_rotation_http;
#[path = "export_omission_headers.rs"]
mod export_omission_headers;
// Reads the local Iceberg fixture: no other module here may read a local table,
// because the first read fixes the allowed roots for the whole binary.
#[path = "graph_source_fixture_routes.rs"]
mod graph_source_fixture_routes;
#[path = "graph_store_http.rs"]
mod graph_store_http;
#[path = "reasoning_indexes_routes.rs"]
mod reasoning_indexes_routes;
// GraphQL is behind a feature flag (async-graphql is a heavy dependency), so
// this module only compiles when it is on.
#[cfg(feature = "graphql")]
#[path = "graphql_http_integration.rs"]
mod graphql_http_integration;
#[path = "iceberg_connection_http.rs"]
mod iceberg_connection_http;
#[path = "iceberg_track_durability.rs"]
mod iceberg_track_durability;
#[path = "index_maintenance_http.rs"]
mod index_maintenance_http;
#[path = "integration.rs"]
mod integration;
#[path = "mcp_agent_json.rs"]
mod mcp_agent_json;
#[path = "oidc_auth_integration.rs"]
mod oidc_auth_integration;
#[path = "validate_http_integration.rs"]
mod validate_http_integration;
