//! `fluree api` — check mappings from JSON APIs to RDF.
//!
//! These read files only: no project, no ledger, and no call is made.

use std::fmt::Write;
use std::path::Path;

use fluree_db_http::{
    ApiMapping, HttpSourceError, InputSource, Json, Skipped, SubjectRule, Values, MAPPING_SCHEMA,
};

use crate::cli::{ApiAction, ApiTestArgs};
use crate::error::{CliError, CliResult};

pub fn run(action: ApiAction) -> CliResult<()> {
    match action {
        ApiAction::Test(args) => print!("{}", test(&args)?),
        ApiAction::Schema => print!("{MAPPING_SCHEMA}"),
    }
    Ok(())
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
    for (name, value) in [
        ("new.uuid", uuid::Uuid::new_v4().to_string()),
        (
            "new.now",
            chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        ),
    ] {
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
