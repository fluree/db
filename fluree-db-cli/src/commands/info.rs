use crate::context::{self, LedgerMode};
use crate::error::{CliError, CliResult};
use crate::graph_source_display::{print_local_graph_source, print_remote_graph_source};
use fluree_db_api::server_defaults::FlureeDir;

pub async fn run(
    ledger: Option<&str>,
    dirs: &FlureeDir,
    remote_flag: Option<&str>,
    graph: Option<&str>,
) -> CliResult<()> {
    // Reject ledger#fragment syntax — use --graph instead
    if let Some(l) = ledger {
        if l.contains('#') {
            return Err(CliError::Usage(
                "info does not support 'ledger#fragment' syntax; use --graph <name|IRI> to scope stats to a named graph"
                    .to_string(),
            ));
        }
    }

    // Resolve ledger mode: --remote flag, local, tracked, or auto-route to local server.
    // If resolution fails (not found), try graph source lookup before giving up.
    let mode = if let Some(remote_name) = remote_flag {
        let alias = context::resolve_ledger(ledger, dirs)?;
        Ok(context::build_remote_mode(remote_name, &alias, dirs).await?)
    } else {
        let mode = context::resolve_ledger_mode(ledger, dirs).await;
        match mode {
            Ok(m) => Ok(m),
            Err(CliError::NotFound(_)) => {
                // Ledger not found — try graph source lookup
                let alias = context::resolve_ledger(ledger, dirs)?;
                let fluree = context::build_fluree(dirs).await?;
                let gs_id = context::to_ledger_id(&alias)?;
                if let Some(gs) = fluree.nameservice().lookup_graph_source(&gs_id).await? {
                    if graph.is_some() {
                        return Err(CliError::Usage(
                            "--graph is not applicable to graph sources".to_string(),
                        ));
                    }
                    print_local_graph_source(&gs);
                    return Ok(());
                }
                // Neither ledger nor graph source
                return Err(CliError::NotFound(format!(
                    "'{alias}' not found as a ledger or graph source"
                )));
            }
            Err(e) => Err(e),
        }
    }?;

    match mode {
        LedgerMode::Tracked {
            client,
            remote_alias,
            local_alias,
            remote_name,
        } => {
            let info = client.ledger_info(&remote_alias, graph).await?;

            context::persist_refreshed_tokens(&client, &remote_name, dirs).await;

            // Detect graph source response (has graph_source_id but no ledger_id)
            if info.get("graph_source_id").is_some() {
                if graph.is_some() {
                    return Err(CliError::Usage(
                        "--graph is not applicable to graph sources".to_string(),
                    ));
                }
                print_remote_graph_source(&info);
            } else {
                println!(
                    "Ledger:         {} (tracked)",
                    info.get("ledger")
                        .and_then(|v| v.as_str())
                        .unwrap_or(&local_alias)
                );
                if let Some(t) = info.get("t").and_then(serde_json::Value::as_i64) {
                    println!("t:              {t}");
                }
                if let Some(commit) = info
                    .get("commitId")
                    .and_then(|v| v.as_str())
                    .or_else(|| info.get("commit_head_id").and_then(|v| v.as_str()))
                {
                    println!("Commit ID:      {commit}");
                }
                if let Some(index) = info
                    .get("indexId")
                    .and_then(|v| v.as_str())
                    .or_else(|| info.get("index_head_id").and_then(|v| v.as_str()))
                {
                    println!("Index ID:       {index}");
                }
                if info
                    .pointer("/ledger/needs-link-reindex")
                    .and_then(serde_json::Value::as_bool)
                    == Some(true)
                {
                    print_link_reindex_warning(&remote_alias);
                }
                if let Some(lists) = info
                    .pointer("/dataModel/listStorage")
                    .and_then(|v| v.as_str())
                {
                    println!("Lists:          {lists}");
                }
                print_config_diagnostics(&info);

                // Print full JSON if there are stats
                if info.get("stats").is_some() {
                    println!();
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&info).unwrap_or_default()
                    );
                }
            }
        }
        LedgerMode::Local { fluree, alias } => {
            let ledger_id = context::to_ledger_id(&alias)?;

            // Try ledger first, then graph source
            if let Some(record) = fluree.nameservice().lookup(&ledger_id).await? {
                if let Some(g) = graph {
                    let info = fluree
                        .ledger_info(&ledger_id)
                        .for_graph(g)
                        .execute()
                        .await?;
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&info).unwrap_or_default()
                    );
                    return Ok(());
                }
                println!("Ledger:         {}", record.name);
                println!("Branch:         {}", record.branch);
                println!("Type:           Ledger");
                println!("Ledger ID:      {}", record.ledger_id);
                println!("Commit t:       {}", record.commit_t);
                match &record.commit_head_id {
                    Some(id) => println!("Commit ID:      {id}"),
                    None => println!("Commit ID:      (none)"),
                }
                println!("Index t:        {}", record.index_t);
                match &record.index_head_id {
                    Some(id) => {
                        println!("Index ID:       {id}");
                        let root = fluree
                            .content_store(&record.storage_namespace())
                            .get(id)
                            .await?;
                        let snapshot = fluree_db_core::LedgerSnapshot::from_root_bytes(&root)?;
                        if snapshot.needs_link_reindex {
                            print_link_reindex_warning(&record.ledger_id);
                        }
                    }
                    None => println!("Index ID:       (none)"),
                }
                print_erasures(&fluree, &ledger_id).await;
                // Only the list storage and config diagnostics, not the full
                // ledger-info stats: the ledger is loaded, and its config
                // graph read.
                let diagnostics = match fluree.ledger(&ledger_id).await {
                    Ok(ledger) => {
                        print_list_storage(&ledger).await;
                        fluree_db_api::config_resolver::diagnose(
                            &ledger.snapshot,
                            ledger.novelty.as_ref(),
                            ledger.t(),
                        )
                        .await
                        .map_err(|e| e.to_string())
                    }
                    Err(e) => Err(e.to_string()),
                };
                match diagnostics {
                    Ok(diagnostics) => print_config_diagnostics(
                        &serde_json::json!({ "configDiagnostics": diagnostics }),
                    ),
                    Err(e) => eprintln!("warning: config diagnostics unavailable: {e}"),
                }
            } else if let Some(gs) = fluree.nameservice().lookup_graph_source(&ledger_id).await? {
                if graph.is_some() {
                    return Err(CliError::Usage(
                        "--graph is not applicable to graph sources".to_string(),
                    ));
                }
                print_local_graph_source(&gs);
            } else {
                return Err(CliError::NotFound(format!(
                    "'{alias}' not found as a ledger or graph source"
                )));
            }
        }
    }

    Ok(())
}

/// How the ledger stores lists (`f:listStorage`).
async fn print_list_storage(ledger: &fluree_db_api::LedgerState) {
    use fluree_db_api::ListStorage;
    let model = fluree_db_api::config_resolver::resolve_data_model(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        ledger.t(),
    )
    .await;
    match model {
        Ok(model) => {
            let lists = match model.map_or(Ok(ListStorage::Compact), |m| {
                m.list_storage().map_err(<[String]>::to_vec)
            }) {
                Ok(ListStorage::Compact) => "compact".to_string(),
                Ok(ListStorage::Rdf) => "rdf".to_string(),
                Err(unknown) => format!("unknown ({})", unknown.join(", ")),
            };
            println!("Lists:          {lists}");
        }
        Err(e) => eprintln!("warning: list storage unavailable: {e}"),
    }
}

/// The branch's permanent erasures, and those whose files this storage
/// still holds.
async fn print_erasures(fluree: &fluree_db_api::Fluree, ledger_id: &str) {
    use fluree_db_api::retention::erasure::ErasureStage;
    let Ok(status) = fluree.retention_status(ledger_id).await else {
        return;
    };
    let jobs = status.registration.map(|r| r.erasures).unwrap_or_default();
    if jobs.is_empty() {
        return;
    }
    let purged = jobs
        .iter()
        .filter(|j| j.stage == ErasureStage::Purged)
        .count();
    println!(
        "Erasures:       {} ({purged} with their files deleted)",
        jobs.len()
    );
    for job in jobs.iter().filter(|j| j.stage != ErasureStage::Purged) {
        let blocked = job.purge.as_ref().and_then(|p| p.blocked.as_deref());
        let state = match (&job.stage, blocked) {
            (ErasureStage::Failed, _) => format!(
                "failed: {}",
                job.last_error.as_deref().unwrap_or("no reason recorded")
            ),
            (_, Some(why)) => format!("files not yet deleted: {why}"),
            _ if job.purge_pending() => "files not yet deleted".to_string(),
            _ => "not yet published".to_string(),
        };
        println!("  {}: {state}", job.request_id);
    }
}

/// The ledger's index predates triple-term links, so its annotations cannot be
/// read until a full reindex.
fn print_link_reindex_warning(ledger: &str) {
    println!(
        "Warning:        index predates RDF 1.2 triple-term links; annotations cannot be \
         read until `fluree reindex {ledger}`"
    );
}

/// Degenerate config-graph state (ledger info's `configDiagnostics`),
/// printed only when there is some: for a local ledger, and for a tracked
/// one from the server's ledger info.
fn print_config_diagnostics(info: &serde_json::Value) {
    let Some(diagnostics) = info
        .get("configDiagnostics")
        .and_then(serde_json::Value::as_array)
        .filter(|d| !d.is_empty())
    else {
        return;
    };
    println!();
    println!("Config diagnostics:");
    for diagnostic in diagnostics {
        println!(
            "  - {}",
            diagnostic
                .get("message")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
        );
    }
}
