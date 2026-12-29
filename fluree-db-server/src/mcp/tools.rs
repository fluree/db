//! MCP tool service implementation
//!
//! Provides the `FlureeToolService` struct that implements the rmcp `ServerHandler`
//! trait with tools for SPARQL query execution and data model retrieval.

use crate::mcp::auth::McpPrincipal;
use crate::query_control::{run_query_task, QueryCaller};
use crate::state::AppState;
use fluree_db_api::{LedgerId, LedgerRef};
use fluree_db_core::VerifiedIdentity;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::*;
use rmcp::{tool, tool_handler, tool_router, RoleServer, ServerHandler};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::Arc;

use super::format::format_data_model_markdown;

/// Extract McpPrincipal from the MCP request context.
///
/// The auth middleware stores the principal in HTTP request extensions,
/// which are forwarded to the MCP context via `http::request::Parts`.
fn extract_principal(context: &rmcp::service::RequestContext<RoleServer>) -> Option<McpPrincipal> {
    context
        .extensions
        .get::<http::request::Parts>()
        .and_then(|parts| parts.extensions.get::<McpPrincipal>())
        .cloned()
}

/// The principal, if its ledger claims cover `ledger`.
fn authorize(
    context: &rmcp::service::RequestContext<RoleServer>,
    ledger: &LedgerId,
) -> Option<McpPrincipal> {
    extract_principal(context).filter(|p| p.can_read(ledger))
}

/// Whether `principal` may read every ledger a query reads beyond the
/// tool's `ledger` (the ledger a `# PRAGMA rules-from:` names, whose stored
/// rules the query reasons with), from the query's parse (`None` when it does
/// not parse). A query that does not parse, or whose pragma does not, reads no
/// other ledger: it fails where it runs.
fn reads_beyond_ledger_in_scope(
    principal: &McpPrincipal,
    ast: Option<&fluree_db_sparql::SparqlAst>,
) -> bool {
    let Some(ast) = ast else {
        return true;
    };
    fluree_db_api::sparql_ledgers_beyond_dataset(ast).map_or(true, |ledgers| {
        ledgers.iter().all(|id| principal.can_read(id))
    })
}

/// The queries `sparql_query` refuses up front, from the query's parse
/// (`None` when it does not parse).
///
/// The Agent JSON envelope (and its byte budget) assume a SELECT solution
/// table. ASK returns a bare boolean, and CONSTRUCT/DESCRIBE return a JSON-LD
/// graph that bypasses `max_bytes` entirely — both contradict the advertised
/// contract, so non-SELECT is refused. A genuine parse error falls through to
/// execution, which surfaces it as a normal query error.
fn screen_agent_sparql(
    ast: Option<&fluree_db_sparql::SparqlAst>,
) -> Result<(), fluree_db_api::ApiError> {
    let Some(ast) = ast else {
        return Ok(());
    };
    if !matches!(ast.body, fluree_db_sparql::ast::QueryBody::Select(_)) {
        return Err(fluree_db_api::ApiError::http(
            400,
            "sparql_query supports SELECT queries only; ASK, CONSTRUCT, DESCRIBE, and \
             UPDATE are not supported by this tool",
        ));
    }
    // Refused rather than ignored: either would change which data the
    // query sees.
    if ast.pragmas.has_policy_selection() || ast.pragmas.min_t.is_some() {
        return Err(fluree_db_api::ApiError::http(
            400,
            "sparql_query does not take policy or min-t pragmas: the connection's \
             identity selects policy, and the `t` argument pins the snapshot",
        ));
    }
    Ok(())
}

/// Parse a tool's `ledger` argument once, so the scope check and the load
/// see the same ledger. A `@` time suffix is refused rather than stripped:
/// the loaders refuse it too, and `sparql_query` takes `t` instead. The error
/// is the reason [`invalid_ledger`] reports.
fn parse_ledger(raw: &str) -> Result<LedgerRef, String> {
    let address = LedgerRef::parse(raw).map_err(|e| e.to_string())?;
    if address.at().is_some() {
        return Err(
            "a ledger here takes no `@` time suffix; sparql_query takes `t` instead".to_string(),
        );
    }
    Ok(address)
}

/// What a malformed `ledger` argument gets, whether or not the ledger exists.
fn invalid_ledger(raw: &str, why: &str) -> CallToolResult {
    CallToolResult::error(vec![Content::text(format!(
        "Invalid ledger '{raw}': {why}"
    ))])
}

/// The address the loader resolves: the parsed id and any graph selector.
fn load_address(address: &LedgerRef) -> String {
    if address.graph().is_default() {
        address.id().to_string()
    } else {
        format!("{}#{}", address.id(), address.graph())
    }
}

/// What an unauthorized ledger gets: the same answer as one that does not exist.
fn ledger_not_found() -> CallToolResult {
    CallToolResult::error(vec![Content::text("Ledger not found")])
}

/// Request parameters for SPARQL query tool
#[derive(Debug, Deserialize, Serialize, JsonSchema)]
pub struct SparqlQueryRequest {
    /// The ledger alias to query (e.g., "mydb" or "mydb:main")
    #[schemars(description = "The ledger alias to query (e.g., 'mydb' or 'mydb:main')")]
    pub ledger: String,

    /// The SPARQL query to execute
    #[schemars(description = "The SPARQL query to execute. Must be a valid SPARQL SELECT query.")]
    pub query: String,

    /// Optional transaction time (`t`) to pin the query to a specific snapshot.
    #[serde(default)]
    #[schemars(
        description = "Optional transaction time `t` to pin the query to a specific historical \
        snapshot. Pass the `t` value returned in a previous result's envelope to paginate \
        deterministically across calls: re-run with the same `t`, an ORDER BY clause, and OFFSET \
        advanced by the previous result's `rowCount`. Omit to query the latest snapshot."
    )]
    pub t: Option<i64>,
}

/// Request parameters for get_data_model tool
#[derive(Debug, Deserialize, Serialize, JsonSchema)]
pub struct GetDataModelRequest {
    /// The ledger alias to get the data model for
    #[schemars(
        description = "The ledger alias to get the data model for (e.g., 'mydb' or 'mydb:main')"
    )]
    pub ledger: String,
}

/// MCP tool service for Fluree DB
///
/// Provides tools for:
/// - `sparql_query`: Execute SPARQL queries against a ledger
/// - `get_data_model`: Get the data model (classes, properties, statistics) as markdown
#[derive(Clone)]
pub struct FlureeToolService {
    state: Arc<AppState>,
    tool_router: ToolRouter<FlureeToolService>,
}

#[tool_router]
impl FlureeToolService {
    /// Create a new FlureeToolService with access to server state
    pub fn new(state: Arc<AppState>) -> Self {
        Self {
            state,
            tool_router: Self::tool_router(),
        }
    }

    /// Execute a SPARQL query against a Fluree ledger
    #[tool(
        description = "Execute a SPARQL SELECT query against a Fluree ledger (the ledger is set by \
        the `ledger` parameter, not a FROM clause; only SELECT is supported). Returns a compact \
        Agent JSON envelope: `schema` (per-variable datatypes inferred from the rows on this page), \
        `rows` (objects with native JSON values), `rowCount`, `t` (the snapshot's transaction \
        time), and `hasMore`. When `hasMore` is true the result was truncated to a byte budget — \
        fetch the next page by re-running this tool with the SAME `t` (to stay on one snapshot), \
        keeping your ORDER BY (for stable page boundaries), and advancing OFFSET by the returned \
        `rowCount` (the byte budget can return fewer rows than `LIMIT`). Use get_data_model first \
        to understand the schema before querying."
    )]
    async fn sparql_query(
        &self,
        Parameters(req): Parameters<SparqlQueryRequest>,
        context: rmcp::service::RequestContext<RoleServer>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let start = std::time::Instant::now();

        let address = match parse_ledger(&req.ledger) {
            Ok(address) => address,
            Err(why) => return Ok(invalid_ledger(&req.ledger, &why)),
        };
        let Some(principal) = authorize(&context, address.id()) else {
            return Ok(ledger_not_found());
        };
        // One parse for the scope check and the tool's own refusals.
        let screened = {
            let ast = fluree_db_sparql::parse_sparql(&req.query).ast;
            // The same answer for a ledger the query reads beyond `ledger`.
            if !reads_beyond_ledger_in_scope(&principal, ast.as_ref()) {
                return Ok(ledger_not_found());
            }
            screen_agent_sparql(ast.as_ref())
        };
        // The principal's identity drives policy enforcement.
        let identity = principal.identity.as_deref();

        tracing::info!(
            ledger = %req.ledger,
            query_len = req.query.len(),
            identity = ?identity,
            t = ?req.t,
            "MCP sparql_query tool invoked"
        );

        let max_bytes = self.state.config.mcp_agent_json_max_bytes;
        let result = match screened {
            Ok(()) => {
                self.run_sparql_agent_json(
                    &load_address(&address),
                    &req.query,
                    identity,
                    principal.readable_ledgers(),
                    req.t,
                    max_bytes,
                )
                .await
            }
            Err(e) => Err(e),
        };

        match result {
            Ok(envelope) => {
                let elapsed = start.elapsed();
                tracing::info!(
                    ledger = %req.ledger,
                    elapsed_ms = elapsed.as_millis(),
                    "MCP sparql_query succeeded"
                );

                // Compact serialization — the formatter already applied the byte budget,
                // so pretty-printing here would only inflate the token cost.
                let text =
                    serde_json::to_string(&envelope).unwrap_or_else(|_| envelope.to_string());
                Ok(CallToolResult::success(vec![Content::text(text)]))
            }
            Err(e) => {
                let elapsed = start.elapsed();
                tracing::warn!(
                    ledger = %req.ledger,
                    elapsed_ms = elapsed.as_millis(),
                    error = %e,
                    "MCP sparql_query failed"
                );

                // Return error as tool error content (learnable by LLM)
                Ok(CallToolResult::error(vec![Content::text(format!(
                    "SPARQL query error: {e}"
                ))]))
            }
        }
    }

    /// Execute a SPARQL query and format the result as an Agent JSON envelope.
    ///
    /// Extracted from [`sparql_query`](Self::sparql_query) so it can be exercised in tests
    /// without an rmcp `RequestContext`.
    ///
    /// - `identity` — when `Some`, the query runs under that identity's policy.
    /// - `t` — when `Some`, the query runs against that historical snapshot, which is how
    ///   callers paginate deterministically (re-run with the previous result's `t`).
    /// - `max_bytes` — byte budget; rows beyond it are dropped and the envelope reports
    ///   `hasMore: true`.
    pub async fn execute_sparql_agent_json(
        &self,
        ledger: &str,
        query: &str,
        identity: Option<&str>,
        t: Option<i64>,
        max_bytes: usize,
    ) -> Result<serde_json::Value, fluree_db_api::ApiError> {
        screen_agent_sparql(fluree_db_sparql::parse_sparql(query).ast.as_ref())?;
        self.run_sparql_agent_json(ledger, query, identity, None, t, max_bytes)
            .await
    }

    /// [`Self::execute_sparql_agent_json`] for a query already screened
    /// ([`screen_agent_sparql`]), reading among `readable_ledgers` when the
    /// principal is limited to some.
    async fn run_sparql_agent_json(
        &self,
        ledger: &str,
        query: &str,
        identity: Option<&str>,
        readable_ledgers: Option<Arc<HashSet<LedgerId>>>,
        t: Option<i64>,
        max_bytes: usize,
    ) -> Result<serde_json::Value, fluree_db_api::ApiError> {
        // No AgentJsonContext: the ledger (and optional `t`) fully scope a single-ledger query,
        // so `t` is always included and the formatter's FROM-based resume / multi-ledger advice
        // — which target the connection-scoped path and don't round-trip through this
        // ledger-scoped tool — never apply. Pagination guidance is added by `annotate_pagination`.
        let config = fluree_db_api::FormatterConfig::agent_json().with_max_bytes(max_bytes);
        let state = self.state.clone();
        let ledger = ledger.to_string();
        let query = query.to_string();
        let identity = identity.map(str::to_string);
        let timeout_ms = state.config.mcp_query_timeout_ms;

        // The identity comes from the authenticated MCP principal, so it is
        // auth-layer verified: it gates `f:overrideControl` as well as policy.
        let caller = QueryCaller {
            identity: identity.clone().map(VerifiedIdentity::new),
            readable_ledgers,
        };
        let mut envelope = run_query_task(timeout_ms, caller, move || async move {
            let view = match identity.as_deref() {
                Some(id) => {
                    let opts = fluree_db_api::GovernanceOptions {
                        identity: Some(id.to_string()),
                        server_identity: Some(VerifiedIdentity::new(id)),
                        ..Default::default()
                    };
                    match t {
                        Some(t) => state.fluree.db_at_t_with_policy(&ledger, t, &opts).await?,
                        None => state.fluree.db_with_policy(&ledger, &opts).await?,
                    }
                }
                // No identity is an anonymous read: the ledger's configured
                // policy defaults govern it, as on `/query`.
                None => {
                    // The id may name a graph source, as on `/query`.
                    let spec = t.map_or(
                        fluree_db_api::TimeSpec::Latest,
                        fluree_db_api::TimeSpec::AtT,
                    );
                    let view = state.fluree.db_or_graph_source_at(&ledger, spec).await?;
                    state.fluree.wrap_policy_defaults(view).await?
                }
            };
            let envelope = view
                .query(state.fluree.as_ref())
                .sparql(&query)
                .format(config)
                .execution_options(crate::query_control::current_query_execution_options(
                    timeout_ms,
                ))
                .execute_formatted()
                .await?;
            Ok(envelope)
        })
        .await
        .map_err(|e| match e {
            crate::error::ServerError::Api(api) => api,
            other => fluree_db_api::ApiError::Internal(other.to_string()),
        })?;

        Self::annotate_pagination(&mut envelope);
        Ok(envelope)
    }

    /// When the envelope was truncated, append this tool's pagination protocol to its `message`.
    ///
    /// The shared formatter only emits a generic "truncated to N bytes" notice; the
    /// `t` + `ORDER BY` + `OFFSET` protocol is specific to this ledger-scoped tool, so without
    /// this it would live only in the tool description and not in the result itself — exactly
    /// where an agent looks when it sees `hasMore`.
    fn annotate_pagination(envelope: &mut serde_json::Value) {
        if envelope.get("hasMore").and_then(serde_json::Value::as_bool) != Some(true) {
            return;
        }
        // Read `t` / `rowCount` before taking the mutable borrow below.
        let pin = match envelope.get("t").and_then(serde_json::Value::as_i64) {
            Some(t) => format!("t={t}"),
            None => "the same `t`".to_string(),
        };
        // Advance by the returned rowCount, not by LIMIT: the byte budget can trip before the
        // query's LIMIT, leaving rowCount < LIMIT, so advancing by LIMIT would skip dropped rows.
        let advance = match envelope.get("rowCount").and_then(serde_json::Value::as_u64) {
            Some(n) => format!("the {n} rows returned here"),
            None => "the rows returned here".to_string(),
        };
        let guidance = format!(
            " To page through the remaining rows deterministically, re-run sparql_query with \
             {pin} and the same ORDER BY (for stable page boundaries), then add {advance} to your \
             current OFFSET (advance OFFSET by rowCount, not by LIMIT, since the byte budget can \
             return fewer rows than requested)."
        );
        let Some(obj) = envelope.as_object_mut() else {
            return;
        };
        let message = match obj.get("message").and_then(serde_json::Value::as_str) {
            Some(existing) => format!("{existing}{guidance}"),
            None => guidance.trim_start().to_string(),
        };
        obj.insert("message".to_string(), serde_json::Value::String(message));
    }

    /// Get the data model (schema) for a Fluree ledger
    #[tool(
        description = "Get the data model (schema) of a Fluree ledger as markdown. Returns classes, properties, instance counts, and statistics. CRITICAL: Use this before sparql_query to understand what data exists."
    )]
    async fn get_data_model(
        &self,
        Parameters(req): Parameters<GetDataModelRequest>,
        context: rmcp::service::RequestContext<RoleServer>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let start = std::time::Instant::now();
        let address = match parse_ledger(&req.ledger) {
            Ok(address) if address.graph().is_default() => address,
            Ok(_) => {
                return Ok(invalid_ledger(
                    &req.ledger,
                    "the data model covers the whole ledger; drop the `#` graph selector",
                ))
            }
            Err(why) => return Ok(invalid_ledger(&req.ledger, &why)),
        };
        if authorize(&context, address.id()).is_none() {
            return Ok(ledger_not_found());
        }

        tracing::info!(
            ledger = %req.ledger,
            "MCP get_data_model tool invoked"
        );

        // Build comprehensive ledger info (works with both file and proxy storage)
        let info = self
            .state
            .fluree
            .ledger_info(address.id())
            .execute()
            .await
            .map_err(|e| {
                tracing::warn!(error = %e, "Failed to build ledger info");
                rmcp::ErrorData::internal_error(format!("Failed to load ledger: {e}"), None)
            })?;

        // Format as markdown for LLM consumption
        let markdown = format_data_model_markdown(&req.ledger, &info);

        let elapsed = start.elapsed();
        tracing::info!(
            ledger = %req.ledger,
            elapsed_ms = elapsed.as_millis(),
            markdown_len = markdown.len(),
            "MCP get_data_model succeeded"
        );

        Ok(CallToolResult::success(vec![Content::text(markdown)]))
    }
}

#[tool_handler]
impl ServerHandler for FlureeToolService {
    fn get_info(&self) -> ServerInfo {
        ServerInfo {
            protocol_version: ProtocolVersion::V_2024_11_05,
            capabilities: ServerCapabilities::builder().enable_tools().build(),
            server_info: Implementation {
                name: "fluree-db".to_string(),
                version: env!("CARGO_PKG_VERSION").to_string(),
                title: Some("Fluree DB".to_string()),
                icons: None,
                website_url: Some("https://flur.ee".to_string()),
            },
            instructions: Some(
                "Fluree DB MCP server. Available tools:\n\
                 - get_data_model: Get the schema (classes, properties, counts) for a ledger. \
                   Use this FIRST to understand what data exists.\n\
                 - sparql_query: Execute a SPARQL SELECT query against a ledger. Returns a \
                   compact Agent JSON envelope (schema, rows, rowCount, t, hasMore). When hasMore \
                   is true, paginate by re-running with the same `t`, an ORDER BY, and OFFSET \
                   advanced by the returned rowCount."
                    .to_string(),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ledger_argument_is_parsed_once_for_scope_and_load() {
        let address = parse_ledger("urn:fluree:open#txn-meta").unwrap();
        assert_eq!(address.id().as_str(), "open:main");
        assert_eq!(load_address(&address), "open:main#txn-meta");
        assert_eq!(load_address(&parse_ledger("open").unwrap()), "open:main");

        // Refused before the scope check, the same way whether or not the
        // ledger exists, rather than authorized and then refused by the loader.
        let pinned = parse_ledger("open@t:1").unwrap_err();
        assert!(pinned.contains("`t`"), "{pinned}");
        assert!(parse_ledger("").is_err());
    }
}
