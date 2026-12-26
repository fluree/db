//! `fluree api` — mappings from JSON APIs to RDF, and the graph sources over
//! them.
//!
//! `test` and `schema` read files only: no project, no ledger, and no call is
//! made. `list`, `info` and `drop` share the mapped-source implementations in
//! [`super::iceberg`].

use std::fmt::Write;
use std::path::Path;

use fluree_db_http::{
    ApiMapping, HttpSourceError, InputSource, Json, Skipped, SubjectRule, Values, MAPPING_SCHEMA,
};

use crate::cli::{ApiAction, ApiMapArgs, ApiTestArgs};
use crate::error::{CliError, CliResult};
use fluree_db_api::server_defaults::FlureeDir;

pub async fn run(action: ApiAction, config_path: Option<&Path>) -> CliResult<()> {
    let dirs = || crate::config::require_fluree_dir(config_path);
    match action {
        ApiAction::Test(args) => print!("{}", test(&args)?),
        ApiAction::Schema => print!("{MAPPING_SCHEMA}"),
        ApiAction::Map(args) => map(&args, &dirs()?).await?,
        ApiAction::List { remote } => {
            super::iceberg::run_iceberg_list(&dirs()?, remote.as_deref()).await?;
        }
        ApiAction::Info { name, remote } => {
            super::iceberg::run_iceberg_info(&name, &dirs()?, remote.as_deref()).await?;
        }
        ApiAction::Drop {
            name,
            force,
            remote,
        } => {
            super::iceberg::run_iceberg_drop(&name, force, &dirs()?, remote.as_deref()).await?;
        }
    }
    Ok(())
}

async fn map(args: &ApiMapArgs, dirs: &FlureeDir) -> CliResult<()> {
    let body = map_request(args)?;
    let created = if let Some(remote) = args.remote.as_deref() {
        let client = crate::context::build_remote_client(remote, dirs).await?;
        let result = client.api_map(&body).await;
        crate::context::persist_refreshed_tokens(&client, remote, dirs).await;
        result.map_err(|e| {
            CliError::from(e).context(format!("failed to map API graph source on '{remote}'"))
        })?
    } else if let Some(client) = crate::context::local_server_client(dirs) {
        client
            .api_map(&body)
            .await
            .map_err(|e| CliError::from(e).context("failed to map API graph source"))?
    } else {
        map_here(&body, dirs).await?
    };
    let text = |key: &str| created[key].as_str().unwrap_or("-").to_owned();
    println!("Mapped API as graph source '{}'", text("graph_source_id"));
    println!("  Base URL:    {}", text("base_url"));
    for mapping in created["mappings"].as_array().into_iter().flatten() {
        println!(
            "  Mapping:     {} ({})",
            mapping["name"].as_str().unwrap_or("-"),
            mapping["source"].as_str().unwrap_or("-")
        );
    }
    if created["ledger"].is_string() {
        println!("  Ledger:      {}", text("ledger"));
    }
    super::iceberg::print_model_warnings(&super::iceberg::model_warnings_of(&created));
    Ok(())
}

/// The `api/map` body, for a server or for this process.
#[cfg(feature = "http")]
fn map_request(args: &ApiMapArgs) -> CliResult<serde_json::Value> {
    use super::source_auth::usage;
    use fluree_db_api::IcebergAuthConfig;

    let mut mappings = serde_json::Map::new();
    for path in &args.mapping {
        let name = path.file_stem().map(|s| s.to_string_lossy().into_owned());
        let name = name.unwrap_or_default();
        if mappings.contains_key(&name) {
            return Err(CliError::Usage(format!(
                "two --mapping files are named '{name}'; rename one"
            )));
        }
        mappings.insert(name, read(path)?.into());
    }
    let mut headers = serde_json::Map::new();
    let mut session_headers = serde_json::Map::new();
    for given in &args.session_header {
        let (name, text) = given.split_once('=').ok_or_else(|| {
            CliError::Usage(format!("--session-header expects NAME=…, got '{given}'"))
        })?;
        session_headers.insert(name.trim().to_owned(), text.into());
    }
    let mut add = |flag: &str, given: &str, value: &dyn Fn(&str) -> serde_json::Value| {
        let (name, rest) = given
            .split_once('=')
            .ok_or_else(|| CliError::Usage(format!("{flag} expects NAME=…, got '{given}'")))?;
        match headers.insert(name.trim().to_owned(), value(rest)) {
            None => Ok(()),
            Some(_) => Err(CliError::Usage(format!(
                "the header '{name}' is given twice"
            ))),
        }
    };
    for given in &args.header {
        add("--header", given, &|value| value.into())?;
    }
    for given in &args.header_env {
        add(
            "--header-env",
            given,
            &|var| serde_json::json!({ "env_var": var }),
        )?;
    }
    let mut limits = serde_json::Map::new();
    for given in &args.limit {
        let limit = given.split_once('=');
        let limit = limit.and_then(|(name, n)| Some((name, n.parse::<u64>().ok()?)));
        let (name, n) = limit.ok_or_else(|| {
            CliError::Usage(format!("--limit expects NAME=NUMBER, got '{given}'"))
        })?;
        let known = serde_json::to_value(fluree_db_http::Limits::default());
        if known.is_ok_and(|known| known.get(name).is_none()) {
            return Err(CliError::Usage(format!("there is no limit named '{name}'")));
        }
        limits.insert(name.to_owned(), n.into());
    }
    let auth = args
        .auth
        .fields(None)?
        .into_auth(fluree_db_api::AuthProfile::Catalog)
        .map_err(usage)?;

    let mut body = serde_json::json!({
        "name": args.name,
        "base_url": args.base_url,
        "mappings": mappings,
        "headers": headers,
        "limits": limits,
    });
    if !session_headers.is_empty() {
        body["session_headers"] = session_headers.into();
    }
    if auth != IcebergAuthConfig::None {
        body["auth"] = serde_json::to_value(auth).map_err(|e| CliError::Input(e.to_string()))?;
    }
    for (key, value) in [
        ("branch", &args.branch),
        ("ledger", &args.ledger),
        ("model", &args.model),
    ] {
        if let Some(value) = value {
            body[key] = value.clone().into();
        }
    }
    if let Some(allow) = args.default_allow {
        body["default_allow"] = allow.into();
    }
    if args.ledger_policy {
        body["ledger_policy"] = true.into();
    }
    Ok(body)
}

#[cfg(feature = "http")]
async fn map_here(body: &serde_json::Value, dirs: &FlureeDir) -> CliResult<serde_json::Value> {
    let request: fluree_db_api::ApiMapRequest =
        serde_json::from_str(&body.to_string()).map_err(|e| CliError::Input(e.to_string()))?;
    // The CLI names variables of its own process; it has no secret resolver.
    let config = request.into_config(&fluree_db_api::SecretRules::local(false))?;
    let fluree = crate::context::build_fluree(dirs).await?;
    let created = fluree.create_api_graph_source(config).await?;
    serde_json::to_value(created).map_err(|e| CliError::Input(e.to_string()))
}

#[cfg(not(feature = "http"))]
fn map_request(_args: &ApiMapArgs) -> CliResult<serde_json::Value> {
    Err(CliError::Usage(
        "API graph source support not compiled. Rebuild with `--features http`.".into(),
    ))
}

#[cfg(not(feature = "http"))]
async fn map_here(_body: &serde_json::Value, _dirs: &FlureeDir) -> CliResult<serde_json::Value> {
    unreachable!("map_request refused first")
}

fn read(path: &Path) -> CliResult<String> {
    std::fs::read_to_string(path)
        .map_err(|e| CliError::Input(format!("cannot read '{}': {e}", path.display())))
}

fn test(args: &ApiTestArgs) -> CliResult<String> {
    let in_file = |path: &Path, e: &dyn std::fmt::Display| {
        CliError::Input(format!("{}: {e}", path.display()))
    };
    let name = args
        .mapping
        .file_stem()
        .map_or_else(|| "mapping".into(), |stem| stem.to_string_lossy());
    let mapping = ApiMapping::compile(&name, &read(&args.mapping)?)
        .map_err(|e| in_file(&args.mapping, &e))?;
    let mut out = describe(&mapping);

    let mut values = given_values(&mapping, &args.input)?;
    for (name, value) in Values::generated() {
        if !values.contains(name) {
            values.insert(name, value);
        }
    }
    let missing: Vec<String> = mapping
        .inputs()
        .iter()
        .filter(|input| !values.contains(&input.name))
        .map(|input| format!("--input {}=…", input.name))
        .collect();
    if !missing.is_empty() {
        if args.input.is_empty() && args.response.is_none() {
            let _ = writeln!(
                out,
                "\nThe mapping is valid. To see its request, add {}",
                missing.join(" ")
            );
            return Ok(out);
        }
        return Err(CliError::Usage(format!(
            "the request needs more values: add {}",
            missing.join(" ")
        )));
    }

    let request = mapping
        .render_request(&values)
        .map_err(|e| CliError::Input(e.to_string()))?;
    let _ = writeln!(out, "\nRequest\n  {} {}", request.method, request.target);
    for (name, value) in &request.headers {
        let _ = writeln!(out, "  {name}: {value}");
    }
    if let Some(body) = &request.body {
        let _ = writeln!(out, "\n  {body}");
    }

    let Some(path) = &args.response else {
        out.push_str("\nTo see its triples, add --response with a saved response\n");
        return Ok(out);
    };
    let response = Json::parse(&read(path)?).map_err(|e| in_file(path, &e))?;
    let (tables, triples) = mapping
        .read_response(&response, &values)
        .and_then(|tables| {
            let triples = mapping.triples(&tables)?;
            Ok((tables, triples))
        })
        .map_err(|e| match &e {
            // The author has to know which code to add.
            HttpSourceError::UnknownCode { code, .. } => {
                in_file(path, &format!("{e}: `{}`", code.0))
            }
            HttpSourceError::Failed { report, .. } => in_file(path, &format!("{e}: {}", report.0)),
            e => in_file(path, e),
        })?;
    let _ = writeln!(out, "\nTriples ({})", triples.len());
    for triple in triples {
        let _ = writeln!(out, "  {triple}");
    }
    let skipped: Vec<_> = tables.iter().flat_map(|table| &table.skipped).collect();
    if !skipped.is_empty() {
        out.push_str("\nSkipped\n");
    }
    for Skipped { at, path, nodes } in skipped {
        let plural = if *nodes == 1 { "node" } else { "nodes" };
        let _ = writeln!(
            out,
            "  {nodes} {plural}: no value at `{path}` for `{at} > @id`"
        );
    }
    Ok(out)
}

fn describe(mapping: &ApiMapping) -> String {
    let mut out = String::from("Subjects\n  ");
    out.push_str(match mapping.subject() {
        SubjectRule::Any => "any IRI that fits the node's @id",
        SubjectRule::Shape(_) => {
            "those that match `subject` in the connection's ledger, as the caller sees it"
        }
    });
    out.push_str("\n\nInputs\n");
    let width = mapping.inputs().iter().map(|i| i.name.len()).max();
    for input in mapping.inputs() {
        let from = match input.source {
            InputSource::SubjectIri => "the subject's IRI",
            InputSource::SubjectShape => "a property of the subject, in the ledger",
            InputSource::Session => "the caller's session",
            InputSource::Generated => "made for each call",
        };
        let _ = writeln!(out, "  {:1$}  {from}", input.name, width.unwrap_or(0));
    }
    if mapping.inputs().is_empty() {
        out.push_str("  none: every call is the same\n");
    }
    out
}

/// The `--input NAME=VALUE` pairs, each of which must be one of the mapping's.
fn given_values(mapping: &ApiMapping, inputs: &[String]) -> CliResult<Values> {
    let mut values = Values::default();
    for input in inputs {
        let Some((name, value)) = input.split_once('=') else {
            return Err(CliError::Usage(format!(
                "--input expects NAME=VALUE, got '{input}'"
            )));
        };
        if !mapping.inputs().iter().any(|i| i.name == name) {
            let names: Vec<&str> = mapping.inputs().iter().map(|i| i.name.as_str()).collect();
            return Err(CliError::Usage(format!(
                "the mapping has no input '{name}'; it has: {}",
                names.join(", ")
            )));
        }
        values.insert(name, value);
    }
    Ok(values)
}
