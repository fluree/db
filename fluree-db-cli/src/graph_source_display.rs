//! Shared rendering of graph-source records for CLI commands.
//!
//! Every path that prints a graph-source config must go through this module:
//! stored configs can carry literal auth secrets (OAuth2 client secrets,
//! bearer tokens), so the config JSON is redacted before printing. Local
//! records are converted through [`build_generic_graph_source_info`] — the
//! same redacted view the server's `/info` route emits — so local and remote
//! sources render identically through one renderer.

use std::fmt::Write;

use fluree_db_api::ledger_info::{build_generic_graph_source_info, redact_json_secrets};

/// Print graph source info from a JSON response (remote/server mode).
pub(crate) fn print_remote_graph_source(info: &serde_json::Value) {
    let view = graph_source_view(info);
    print!("{}", render_graph_source(view.as_ref().unwrap_or(info)));
}

/// A server `/info` response as the graph-source view the renderer reads
/// (`name`, `branch`, `type`, `graph_source_id`, `config`), or `None` for a
/// ledger's. A mapped source (Iceberg, R2RML, SQL, Delta) answers `/info` in a
/// ledger's shape, marked by a virtual `source` block, with its record (config
/// redacted by the server) under `nameservice`; any other source answers with
/// the view itself.
pub(crate) fn graph_source_view(info: &serde_json::Value) -> Option<serde_json::Value> {
    if info.get("graph_source_id").is_some() {
        return Some(info.clone());
    }
    let source = info.get("source")?;
    if source.get("virtual").and_then(serde_json::Value::as_bool) != Some(true) {
        return None;
    }
    let record = info.get("nameservice");
    let field = |key: &str| record.and_then(|r| r.get(key)).cloned();
    let mut view = serde_json::json!({
        "name": field("f:name"),
        "branch": field("f:branch"),
        "type": source.get("type"),
        "graph_source_id": info.get("ledger_id"),
        "retracted": field("f:status").map(|s| s == "retracted"),
    });
    let config = record
        .and_then(|r| r.pointer("/f:graphSourceConfig/@value"))
        .and_then(serde_json::Value::as_str)
        .and_then(|c| serde_json::from_str::<serde_json::Value>(c).ok())
        .filter(|c| !c.as_object().is_some_and(serde_json::Map::is_empty));
    if let Some(config) = config {
        view["config"] = config;
    }
    Some(view)
}

/// Print graph source info from a locally-read nameservice record.
pub(crate) fn print_local_graph_source(gs: &fluree_db_nameservice::GraphSourceRecord) {
    print!("{}", render_local_graph_source(gs));
}

fn render_local_graph_source(gs: &fluree_db_nameservice::GraphSourceRecord) -> String {
    render_graph_source(&build_generic_graph_source_info(gs))
}

/// Render graph-source info from its redacted JSON view (a server `/info`
/// response, or [`build_generic_graph_source_info`] output for local records).
fn render_graph_source(info: &serde_json::Value) -> String {
    let name = info.get("name").and_then(|v| v.as_str()).unwrap_or("?");
    let branch = info.get("branch").and_then(|v| v.as_str()).unwrap_or("?");
    let gs_type = info.get("type").and_then(|v| v.as_str()).unwrap_or("?");
    let gs_id = info
        .get("graph_source_id")
        .and_then(|v| v.as_str())
        .unwrap_or("?");

    let mut out = String::new();
    let _ = writeln!(out, "Name:           {name}");
    let _ = writeln!(out, "Branch:         {branch}");
    let _ = writeln!(out, "Type:           {gs_type}");
    let _ = writeln!(out, "ID:             {gs_id}");

    if let Some(retracted) = info.get("retracted").and_then(serde_json::Value::as_bool) {
        let _ = writeln!(out, "Retracted:      {retracted}");
    }
    if let Some(t) = info.get("index_t").and_then(serde_json::Value::as_i64) {
        let _ = writeln!(out, "Index t:        {t}");
    }
    let index_id = info.get("index_id").and_then(|v| v.as_str());
    let _ = writeln!(out, "Index ID:       {}", index_id.unwrap_or("(none)"));

    if let Some(deps) = info.get("dependencies").and_then(|v| v.as_array()) {
        let dep_strs: Vec<&str> = deps.iter().filter_map(|v| v.as_str()).collect();
        if !dep_strs.is_empty() {
            let _ = writeln!(out, "Dependencies:   {}", dep_strs.join(", "));
        }
    }
    if let Some(config) = info.get("config") {
        write_config_section(&mut out, config);
    }
    out
}

fn write_config_section(out: &mut String, config: &serde_json::Value) {
    let _ = writeln!(out);
    let _ = writeln!(out, "Configuration:");
    let _ = writeln!(out, "{}", redacted_config_pretty(config));
}

fn redacted_config_pretty(config: &serde_json::Value) -> String {
    let mut redacted = config.clone();
    redact_json_secrets(&mut redacted);
    serde_json::to_string_pretty(&redacted).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_nameservice::{GraphSourceRecord, GraphSourceType};
    use serde_json::json;

    fn secret_bearing_config() -> serde_json::Value {
        json!({
            "catalog": {
                "type": "rest",
                "uri": "https://acct.snowflakecomputing.com/polaris/api/catalog",
                "auth": {
                    "type": "oauth2_client_credentials",
                    "token_url": "https://acct.snowflakecomputing.com/oauth/token",
                    "client_id": "my-client",
                    "client_secret": "super-secret-pat",
                    "scope": "session:role:ICEBERG_READER"
                }
            },
            "table": "ns.t",
            // Not a field of the config: masked, since nothing classifies it.
            "bearer": { "token": "live-bearer-token" }
        })
    }

    #[test]
    fn local_render_masks_config_secrets() {
        let gs = GraphSourceRecord::new(
            "my-gs",
            "main",
            GraphSourceType::Iceberg,
            secret_bearing_config().to_string(),
            vec![],
        );

        let rendered = render_local_graph_source(&gs);
        assert!(rendered.contains("Name:           my-gs"));
        assert!(rendered.contains("Type:           Iceberg"));
        assert!(rendered.contains("Retracted:      false"));
        assert!(rendered.contains("Index ID:       (none)"));
        assert!(rendered.contains("Configuration:"));
        assert!(!rendered.contains("super-secret-pat"));
        assert!(!rendered.contains("live-bearer-token"));
        assert!(rendered.contains("[redacted]"));
        // Non-secret identifying fields survive.
        assert!(rendered.contains("my-client"));
        assert!(rendered.contains("session:role:ICEBERG_READER"));
    }

    #[test]
    fn remote_render_masks_config_secrets() {
        let info = json!({
            "name": "my-gs",
            "branch": "main",
            "type": "Iceberg",
            "graph_source_id": "my-gs:main",
            "index_t": 0,
            "config": secret_bearing_config()
        });

        let rendered = render_graph_source(&info);
        assert!(rendered.contains("Name:           my-gs"));
        assert!(rendered.contains("Configuration:"));
        assert!(!rendered.contains("super-secret-pat"));
        assert!(!rendered.contains("live-bearer-token"));
        assert!(rendered.contains("[redacted]"));
    }

    /// A mapped source's `/info` is ledger-shaped; it renders as the source
    /// it is, and a ledger's `/info` is no graph source at all.
    #[test]
    fn a_virtual_info_renders_as_its_graph_source() {
        let config = json!({ "root": "abfss://fs@acct.dfs.core.windows.net/wh" });
        let info = json!({
            "ledger_id": "lake:main",
            "t": null,
            "ledger": { "alias": "lake:main", "t": null },
            "nameservice": {
                "f:name": "lake",
                "f:branch": "main",
                "f:status": "ready",
                "f:graphSourceConfig": { "@value": config.to_string() }
            },
            "source": { "virtual": true, "type": "Delta", "tables": ["t"] }
        });
        let view = graph_source_view(&info).expect("a graph source");
        let rendered = render_graph_source(&view);
        assert!(rendered.contains("Name:           lake"), "{rendered}");
        assert!(rendered.contains("Branch:         main"), "{rendered}");
        assert!(rendered.contains("Type:           Delta"), "{rendered}");
        assert!(rendered.contains("ID:             lake:main"), "{rendered}");
        assert!(rendered.contains("Retracted:      false"), "{rendered}");
        assert!(rendered.contains("abfss://fs@acct.dfs.core.windows.net/wh"));

        let ledger = json!({ "ledger_id": "books:main", "t": 3, "ledger": { "t": 3 } });
        assert!(graph_source_view(&ledger).is_none());
    }

    #[test]
    fn local_render_fails_closed_on_unparseable_config() {
        let gs = GraphSourceRecord::new(
            "my-gs",
            "main",
            GraphSourceType::Iceberg,
            "client_secret=oops-not-json",
            vec![],
        );

        let rendered = render_local_graph_source(&gs);
        assert!(rendered.contains("Configuration:"));
        assert!(rendered.contains("[redacted:unparseable]"));
        assert!(!rendered.contains("oops-not-json"));
    }

    #[test]
    fn local_render_keeps_env_var_name_but_masks_inline_default() {
        let config = json!({
            "catalog": {
                "type": "rest",
                "uri": "https://catalog.example.com",
                "auth": {
                    "type": "oauth2_client_credentials",
                    "token_url": "https://catalog.example.com/token",
                    "client_id": "app",
                    "client_secret": { "env_var": "FLUREE_CLIENT_SECRET", "default_val": "fallback-secret" }
                }
            },
            "table": "ns.t"
        });
        let gs = GraphSourceRecord::new(
            "my-gs",
            "main",
            GraphSourceType::Iceberg,
            config.to_string(),
            vec![],
        );

        let rendered = render_local_graph_source(&gs);
        assert!(rendered.contains("FLUREE_CLIENT_SECRET"));
        assert!(!rendered.contains("fallback-secret"));
    }

    #[test]
    fn local_render_shows_non_secret_config_in_full() {
        let config = json!({ "index": "bm25", "k1": 1.2, "b": 0.75 });
        let gs = GraphSourceRecord::new(
            "my-search",
            "main",
            GraphSourceType::Bm25,
            config.to_string(),
            vec![],
        );

        let rendered = render_local_graph_source(&gs);
        assert!(rendered.contains("Type:           BM25"));
        assert!(rendered.contains("\"k1\": 1.2"));
        assert!(rendered.contains("\"b\": 0.75"));
        assert!(!rendered.contains("[redacted]"));
    }
}
