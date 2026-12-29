//! API graph source endpoints: POST /v1/fluree/api/map

use crate::config::ServerRole;
use crate::error::{Result, ServerError};
use crate::extract::FlureeHeaders;
use crate::state::AppState;
use crate::telemetry::{create_request_span, extract_request_id, extract_trace_id};
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use fluree_db_api::{ApiMapRequest, SecretRules};
use std::sync::Arc;
use tracing::Instrument;

use super::ledger::forward_write_request;

/// Map a JSON API as a graph source
///
/// POST /v1/fluree/api/map
pub async fn api_map(State(state): State<Arc<AppState>>, request: Request) -> Response {
    if state.config.server_role == ServerRole::Peer {
        return forward_write_request(&state, request).await;
    }
    api_map_local(state, request).await.into_response()
}

async fn api_map_local(state: Arc<AppState>, request: Request) -> Result<impl IntoResponse> {
    let headers = FlureeHeaders::from_headers(request.headers())?;
    let body = axum::body::to_bytes(request.into_body(), 50 * 1024 * 1024)
        .await
        .map_err(|e| ServerError::bad_request(format!("Failed to read body: {e}")))?;
    let request: ApiMapRequest = serde_json::from_slice(&body)
        .map_err(|e| ServerError::bad_request(format!("Invalid JSON: {e}")))?;
    let request_id = extract_request_id(&headers.raw, &state.telemetry_config);
    let trace_id = extract_trace_id(&headers.raw);
    let span = create_request_span(
        "api:map",
        request_id.as_deref(),
        trace_id.as_deref(),
        Some(&request.name),
        None,
        None,
    );
    async move {
        tracing::info!(status = "start", name = %request.name, "api map requested");
        let config = request
            .into_config(&SecretRules::server(&state.fluree))
            .map_err(ServerError::Api)?;
        // The token URL reaches an outbound HTTP client. (The base URL is
        // checked at registration: loopback and private hosts are legitimate.)
        if let Some(url) = super::iceberg_ssrf::token_url(&config.auth) {
            super::iceberg_ssrf::guard_connection_urls(None, Some(url), None)?;
        }
        let created = state
            .fluree
            .create_api_graph_source(config)
            .await
            .map_err(ServerError::Api)?;
        tracing::info!(
            status = "success",
            graph_source_id = %created.graph_source_id,
            "api graph source mapped"
        );
        Ok((StatusCode::CREATED, Json(created)))
    }
    .instrument(span)
    .await
}
