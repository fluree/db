use crate::cli::RequestPolicy;
use crate::context::{self, LedgerMode};
use crate::detect::{self, WriteBody};
use crate::error::{CliError, CliResult};
use crate::input;
use crate::remote_client::{RemoteLedgerClient, RemoteLedgerError};
use fluree_db_api::rdf::RdfFormat;
use fluree_db_api::server_defaults::FlureeDir;
use fluree_db_api::{CommitOpts, RdfInput, RdfSyntax};
use std::path::{Path, PathBuf};

/// Resolve positional args for insert/query/upsert/update commands.
///
/// Returns `(ledger_name, inline_input, file_path)`:
/// - 0 args: active ledger, no inline or file
/// - 1 arg: auto-detected as inline input (if it looks like a query/data),
///   file path (if the path exists), inline input again if it holds
///   whitespace (no ledger name does), or ledger name (otherwise)
/// - 2 args: first is ledger name, second is inline input
pub fn resolve_positional_args(
    args: &[String],
) -> CliResult<(Option<&str>, Option<&str>, Option<PathBuf>)> {
    match args.len() {
        0 => Ok((None, None, None)),
        1 => {
            if looks_like_query(&args[0]) {
                // Inline query/data with active ledger
                Ok((None, Some(&args[0]), None))
            } else {
                let p = Path::new(&args[0]);
                if p.is_file() {
                    // Backwards compat: existing file path as positional arg
                    Ok((None, None, Some(p.to_path_buf())))
                } else if args[0].trim().contains(char::is_whitespace) {
                    // Data the sniff above doesn't know, such as Turtle that
                    // opens with a prefixed name (`ex:alice a ex:Person .`).
                    // Read as a ledger name it was either "not found" or,
                    // worse, a ledger that then waited on stdin for data.
                    Ok((None, Some(&args[0]), None))
                } else {
                    // Ledger name
                    Ok((Some(&args[0]), None, None))
                }
            }
        }
        _ => {
            // 2 args: first = ledger, second = inline input
            Ok((Some(&args[0]), Some(&args[1]), None))
        }
    }
}

/// Resolve the ledger plus input source for insert/query/upsert/update,
/// honoring an explicit `--ledger`/`-l` flag.
///
/// When `--ledger` is given it takes precedence and removes all ambiguity:
/// the positional args carry only inline data/query or a file path — never a
/// ledger name — so the `looks_like_query` heuristic is bypassed for ledger
/// disambiguation. When `--ledger` is absent, falls back to the positional
/// heuristic in [`resolve_positional_args`].
///
/// Returns `(ledger_name, inline_input, file_path)`.
pub fn resolve_inputs<'a>(
    ledger_flag: Option<&'a str>,
    args: &'a [String],
) -> CliResult<(Option<&'a str>, Option<&'a str>, Option<PathBuf>)> {
    let Some(ledger) = ledger_flag else {
        return resolve_positional_args(args);
    };

    match args.len() {
        0 => Ok((Some(ledger), None, None)),
        1 => {
            let p = Path::new(&args[0]);
            if !looks_like_query(&args[0]) && p.is_file() {
                Ok((Some(ledger), None, Some(p.to_path_buf())))
            } else if !looks_like_query(&args[0]) && looks_like_path(&args[0]) {
                // Path-shaped but no such file: almost always a typo'd file
                // path rather than inline data. Feeding it to the input reader
                // would surface a confusing parse error, so reject clearly.
                Err(CliError::Usage(format!(
                    "no such file: '{}' — with --ledger, the positional argument \
                     must be inline data/query or an existing file path",
                    args[0]
                )))
            } else {
                // Inline data/query (or a path the input reader will reject).
                Ok((Some(ledger), Some(&args[0]), None))
            }
        }
        _ => Err(CliError::Usage(
            "--ledger was given, so provide at most one positional argument \
             (the inline query/data); the ledger comes from --ledger"
                .into(),
        )),
    }
}

/// Heuristic: does this string look like an intended file path (so a missing
/// file is a typo worth flagging) rather than inline data? Single-token, no
/// whitespace, and either contains a path separator or ends in a known
/// data-file extension.
fn looks_like_path(s: &str) -> bool {
    let t = s.trim();
    if t.is_empty() || t.contains(char::is_whitespace) {
        return false;
    }
    if t.contains('/') || t.contains('\\') {
        return true;
    }
    let lower = t.to_ascii_lowercase();
    detect::has_data_file_extension(&lower) || lower.ends_with(".rq") || lower.ends_with(".sparql")
}

/// Heuristic: does this string look like a query or data literal rather than a
/// ledger name or file path?
fn looks_like_query(s: &str) -> bool {
    let trimmed = s.trim();
    // JSON-LD object or array
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        return true;
    }
    // Turtle directives
    if trimmed.starts_with("@prefix") || trimmed.starts_with("@base") {
        return true;
    }
    // IRI-based Turtle triples (e.g., "<http://...> a <http://...> .")
    if trimmed.starts_with('<') {
        return true;
    }
    // SPARQL query and Update lead keywords (case-insensitive). The Update set
    // (WITH / CLEAR / DROP / LOAD / CREATE, alongside INSERT / DELETE) lets a
    // bare `WITH <g> DELETE …`, `CLEAR GRAPH …`, `DROP GRAPH …`, `LOAD <url>`,
    // or `CREATE GRAPH …` be recognized as an operation rather than a ledger name.
    let first_word = trimmed.split_whitespace().next().unwrap_or("");
    matches!(
        first_word.to_ascii_uppercase().as_str(),
        "SELECT"
            | "ASK"
            | "CONSTRUCT"
            | "DESCRIBE"
            | "INSERT"
            | "DELETE"
            | "WITH"
            | "CLEAR"
            | "DROP"
            | "LOAD"
            | "CREATE"
            | "PREFIX"
            | "BASE"
    )
}

/// The write `insert` and `upsert` make; everything else about the two
/// commands is the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteOp {
    Insert,
    Upsert,
}

#[allow(clippy::too_many_arguments)]
pub async fn run(
    args: &[String],
    ledger_flag: Option<&str>,
    expr: Option<&str>,
    file_flag: Option<&Path>,
    format_flag: Option<&str>,
    dirs: &FlureeDir,
    remote_flag: Option<&str>,
    policy: &RequestPolicy,
) -> CliResult<()> {
    run_write(
        WriteOp::Insert,
        args,
        ledger_flag,
        expr,
        file_flag,
        format_flag,
        dirs,
        remote_flag,
        policy,
    )
    .await
}

/// `fluree insert` or `fluree upsert`.
#[allow(clippy::too_many_arguments)]
pub async fn run_write(
    op: WriteOp,
    args: &[String],
    ledger_flag: Option<&str>,
    expr: Option<&str>,
    file_flag: Option<&Path>,
    format_flag: Option<&str>,
    dirs: &FlureeDir,
    remote_flag: Option<&str>,
    policy: &RequestPolicy,
) -> CliResult<()> {
    let (explicit_ledger, positional_inline, positional_file) = resolve_inputs(ledger_flag, args)?;

    // Resolve input: -e > positional inline > -f > positional file > stdin
    let source = input::resolve_input(
        expr,
        positional_inline,
        file_flag,
        positional_file.as_deref(),
    )?;
    let content = input::read_input(&source)?;

    // For format detection, prefer the -f path, then positional file
    let detect_path = file_flag.or(positional_file.as_deref());
    let data_format = detect::detect_data_format(detect_path, &content, format_flag)?;
    let body = WriteBody::read(data_format, content)?;
    let write_policy = body.policy(policy)?;

    // Resolve ledger mode: --remote flag, local, tracked, or auto-route to local server
    let mode = if let Some(remote_name) = remote_flag {
        let alias = context::resolve_ledger(explicit_ledger, dirs)?;
        context::build_remote_mode(remote_name, &alias, dirs).await?
    } else {
        let mode = context::resolve_ledger_mode(explicit_ledger, dirs).await?;
        mode
    };

    match mode {
        LedgerMode::Tracked {
            client,
            remote_alias,
            remote_name,
            ..
        } => {
            let client = client.with_policy(policy.clone());
            let result = write_remote(&client, op, &remote_alias, &body).await?;

            context::persist_refreshed_tokens(&client, &remote_name, dirs).await;

            // Display server response fields
            print_txn_result(&result);
        }
        LedgerMode::Local { fluree, alias } => {
            let policy_ctx = build_policy_ctx(&fluree, &alias, &write_policy).await?;
            let graph = fluree.graph(&alias);
            let txn = graph.transact();
            let mut b = match (op, &body) {
                (WriteOp::Insert, WriteBody::JsonLd(json)) => txn.insert(json),
                (WriteOp::Upsert, WriteBody::JsonLd(json)) => txn.upsert(json),
                (WriteOp::Insert, WriteBody::Rdf { text, syntax }) => txn.insert_rdf(RdfInput {
                    text,
                    syntax: *syntax,
                }),
                (WriteOp::Upsert, WriteBody::Rdf { text, syntax }) => txn.upsert_rdf(RdfInput {
                    text,
                    syntax: *syntax,
                }),
            }
            .commit_opts(CommitOpts::default());
            if let Some(ctx) = policy_ctx {
                b = b.policy(ctx);
            }
            let result = b.commit().await?;

            println!(
                "Committed t={}, {} flakes",
                result.receipt.t, result.receipt.flake_count
            );
            warn_novelty_if_needed(&result.indexing);
        }
    }

    Ok(())
}

/// Send `body` to a remote insert or upsert under its media type. A server
/// that cannot read RDF/XML refuses it before staging anything (see
/// [`detect::server_cannot_read_rdf_xml`]); for that one the RDF/XML is
/// converted to Turtle, which holds the same graph, and sent again.
async fn write_remote(
    client: &RemoteLedgerClient,
    op: WriteOp,
    ledger: &str,
    body: &WriteBody,
) -> CliResult<serde_json::Value> {
    match body {
        WriteBody::JsonLd(json) => Ok(match op {
            WriteOp::Insert => client.insert_jsonld(ledger, json).await?,
            WriteOp::Upsert => client.upsert_jsonld(ledger, json).await?,
        }),
        WriteBody::Rdf { text, syntax } => {
            match send_rdf(client, op, ledger, text, detect::rdf_media_type(*syntax)).await {
                Err(e)
                    if *syntax == RdfSyntax::RdfXml && detect::server_cannot_read_rdf_xml(&e) =>
                {
                    let turtle = detect::rdf_xml_as_turtle(text)?;
                    detect::note_rdf_xml_sent_as_turtle();
                    let media_type = RdfFormat::Turtle.media_type();
                    Ok(send_rdf(client, op, ledger, &turtle, media_type).await?)
                }
                other => Ok(other?),
            }
        }
    }
}

async fn send_rdf(
    client: &RemoteLedgerClient,
    op: WriteOp,
    ledger: &str,
    text: &str,
    media_type: &str,
) -> Result<serde_json::Value, RemoteLedgerError> {
    match op {
        WriteOp::Insert => client.insert_rdf(ledger, text, media_type).await,
        WriteOp::Upsert => client.upsert_rdf(ledger, text, media_type).await,
    }
}

/// Build a `PolicyContext` from a write's policy options against a
/// freshly-loaded ledger state.
///
/// The CLI has no auth layer, so the transact builders that take this context
/// never get a `server_identity`: an `f:IdentityRestricted` override control
/// (policy defaults, SHACL `validationMode`) denies CLI writes by design.
///
/// Returns `None` when the options engage no policy, on the test a server's
/// write routes apply (`has_any_policy_inputs`).
pub async fn build_policy_ctx(
    fluree: &fluree_db_api::Fluree,
    alias: &str,
    opts: &fluree_db_api::GovernanceOptions,
) -> CliResult<Option<fluree_db_api::PolicyContext>> {
    if !opts.has_any_policy_inputs() {
        return Ok(None);
    }
    let ledger = fluree.ledger(alias).await?;
    // Config-aware: honors f:policySource (same-ledger named graphs and
    // cross-ledger model references) and merges config policy defaults,
    // matching server-side transact enforcement.
    let ctx = fluree_db_api::build_transact_policy_context(
        fluree,
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        Some(ledger.novelty.as_ref()),
        ledger.t(),
        opts,
    )
    .await?;
    Ok(ctx)
}

/// Print transaction result from remote server JSON response.
pub fn print_txn_result(result: &serde_json::Value) {
    // Print the full server response as pretty JSON
    println!(
        "{}",
        serde_json::to_string_pretty(result).unwrap_or_else(|_| result.to_string())
    );
}

/// Print a novelty warning to stderr if indexing is recommended.
///
/// Called after local commits to let users know when they should run
/// `fluree index` to clear novelty and maintain query performance.
pub fn warn_novelty_if_needed(indexing: &fluree_db_api::IndexingStatus) {
    if !indexing.needed {
        return;
    }

    let size_kb = indexing.novelty_size / 1024;
    let gap = indexing.commit_t - indexing.index_t;

    if indexing.enabled {
        // Background indexing is enabled but hasn't caught up yet
        eprintln!(
            "  {} novelty is {}KB ({} commits ahead of index); background indexing will catch up",
            colored::Colorize::bold(colored::Colorize::yellow("notice:")),
            size_kb,
            gap,
        );
    } else {
        eprintln!(
            "  {} novelty is {}KB ({} commits ahead of index); run `fluree index` to rebuild",
            colored::Colorize::bold(colored::Colorize::yellow("warning:")),
            size_kb,
            gap,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::graph_sync::tests::{stub, stub_replying};
    use crate::detect::tests::OWL_UNION;

    /// A remote insert or upsert sends RDF/XML as `application/rdf+xml` and
    /// the Turtle family as `text/turtle`; a server that cannot read RDF/XML
    /// (a 415, or a 400 from reading the body as JSON) gets it again as
    /// Turtle.
    #[tokio::test]
    async fn a_remote_write_sends_rdf_xml_and_falls_back_to_turtle() {
        let rdf_xml = WriteBody::read(RdfFormat::RdfXml, OWL_UNION.to_string()).unwrap();
        let turtle = WriteBody::read(RdfFormat::Turtle, "<urn:s> <urn:p> 1 .".to_string()).unwrap();
        for op in [WriteOp::Insert, WriteOp::Upsert] {
            let (client, seen) = stub(vec![200]).await;
            write_remote(&client, op, "db:main", &rdf_xml)
                .await
                .unwrap();
            assert_eq!(*seen.lock().unwrap(), ["application/rdf+xml"], "{op:?}");

            let (client, seen) = stub(vec![200]).await;
            write_remote(&client, op, "db:main", &turtle).await.unwrap();
            assert_eq!(*seen.lock().unwrap(), ["text/turtle"], "{op:?}");

            let (client, seen) = stub(vec![415, 200]).await;
            write_remote(&client, op, "db:main", &rdf_xml)
                .await
                .unwrap();
            assert_eq!(
                *seen.lock().unwrap(),
                ["application/rdf+xml", "text/turtle"],
                "{op:?}"
            );

            let (client, seen) = stub_replying(vec![
                (
                    400,
                    r#"{"error":"Invalid JSON: expected value at line 1 column 1","status":400,"@type":"err:parse/JsonParse"}"#,
                ),
                (200, r#"{"ledger":"db:main","t":2}"#),
            ])
            .await;
            write_remote(&client, op, "db:main", &rdf_xml)
                .await
                .unwrap();
            assert_eq!(
                *seen.lock().unwrap(),
                ["application/rdf+xml", "text/turtle"],
                "{op:?}"
            );
        }
    }

    /// A refusal that is a verdict on the data stands: the RDF/XML reader's
    /// own error, and any refusal of Turtle.
    #[tokio::test]
    async fn a_verdict_on_the_data_is_not_retried() {
        let rdf_xml = WriteBody::read(RdfFormat::RdfXml, OWL_UNION.to_string()).unwrap();
        let (client, seen) = stub_replying(vec![(
            400,
            r#"{"error":"RDF/XML parse error: line 3, column 5: unexpected end","status":400,"@type":"err:parse/RdfXmlParse"}"#,
        )])
        .await;
        let err = write_remote(&client, WriteOp::Insert, "db:main", &rdf_xml)
            .await
            .expect_err("stands");
        assert!(err.to_string().contains("line 3"), "{err}");
        assert_eq!(*seen.lock().unwrap(), ["application/rdf+xml"]);

        let turtle = WriteBody::read(RdfFormat::Turtle, "<urn:s> <urn:p> 1 .".to_string()).unwrap();
        let (client, seen) = stub(vec![415]).await;
        write_remote(&client, WriteOp::Insert, "db:main", &turtle)
            .await
            .expect_err("Turtle has nothing to fall back to");
        assert_eq!(*seen.lock().unwrap(), ["text/turtle"]);
    }

    /// One argument: data if it looks like data or holds whitespace, a file
    /// if it names one, a ledger otherwise (#1573).
    #[test]
    fn one_positional_argument_is_data_a_file_or_a_ledger() {
        let args = |a: &str| vec![a.to_string()];
        for data in [
            "ex:alice a ex:Person .",
            "_:b <http://example.org/p> 1 .",
            "MATCH (n) RETURN n",
            "<?xml version=\"1.0\"?><rdf:RDF/>",
        ] {
            let a = args(data);
            let (ledger, inline, file) = resolve_positional_args(&a).unwrap();
            assert_eq!((ledger, inline, file), (None, Some(data), None), "{data}");
        }
        for ledger in ["mydb", "mydb:main", "org/mydb:dev"] {
            let a = args(ledger);
            let (l, inline, file) = resolve_positional_args(&a).unwrap();
            assert_eq!((l, inline, file), (Some(ledger), None, None), "{ledger}");
        }
        assert!(looks_like_path("onto.owl"));
        assert!(looks_like_path("data.rdf.gz"));
        assert!(looks_like_path("q.rq"));
        assert!(!looks_like_path("mydb:main"));
    }
}
