use crate::cli::RequestPolicy;
use crate::context::{self, LedgerMode};
use crate::detect;
use crate::error::{CliError, CliResult};
use crate::input;
use fluree_db_api::server_defaults::FlureeDir;
use fluree_db_api::CommitOpts;
use std::path::{Path, PathBuf};

/// Resolve positional args for insert/query/upsert/update commands.
///
/// Returns `(ledger_name, inline_input, file_path)`:
/// - 0 args: active ledger, no inline or file
/// - 1 arg: auto-detected as inline input (if it looks like a query/data),
///   file path (if the path exists), or ledger name (otherwise)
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
    [
        ".json", ".jsonld", ".ttl", ".nt", ".nq", ".trig", ".rq", ".sparql",
    ]
    .iter()
    .any(|ext| lower.ends_with(ext))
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
            let result = match &body {
                WriteBody::Rdf(text) => client.insert_turtle(&remote_alias, text).await?,
                WriteBody::JsonLd(json) => client.insert_jsonld(&remote_alias, json).await?,
            };

            context::persist_refreshed_tokens(&client, &remote_name, dirs).await;

            // Display server response fields
            print_txn_result(&result);
        }
        LedgerMode::Local { fluree, alias } => {
            let commit_opts = CommitOpts::default();

            let policy_ctx = build_policy_ctx(&fluree, &alias, &write_policy).await?;
            let graph = fluree.graph(&alias);

            let result = match &body {
                WriteBody::Rdf(text) => {
                    let mut b = graph
                        .transact()
                        .insert_turtle(text)
                        .commit_opts(commit_opts);
                    if let Some(ctx) = policy_ctx {
                        b = b.policy(ctx);
                    }
                    b.commit().await?
                }
                WriteBody::JsonLd(json) => {
                    let mut b = graph.transact().insert(json).commit_opts(commit_opts);
                    if let Some(ctx) = policy_ctx {
                        b = b.policy(ctx);
                    }
                    b.commit().await?
                }
            };

            println!(
                "Committed t={}, {} flakes",
                result.receipt.t, result.receipt.flake_count
            );
            warn_novelty_if_needed(&result.indexing);
        }
    }

    Ok(())
}

/// An RDF write's body, read once. A JSON-LD document is parsed here, settles
/// the write's policy ([`Self::policy`]) and is then sent or committed as it
/// is; its text is not kept. Turtle and TriG stay text, which the write's own
/// entry points parse.
pub(crate) enum WriteBody {
    JsonLd(serde_json::Value),
    Rdf(String),
}

impl WriteBody {
    pub(crate) fn read(format: detect::DataFormat, content: String) -> CliResult<Self> {
        Ok(match format {
            detect::DataFormat::JsonLd => Self::JsonLd(serde_json::from_str(&content)?),
            detect::DataFormat::Turtle | detect::DataFormat::Trig => Self::Rdf(content),
        })
    }

    /// The policy the write runs under, settled before any route is chosen: the
    /// flags reconciled with what a JSON-LD body names in its own `opts`. A flag
    /// that disagrees with the body is refused, locally and remotely alike, and
    /// a body's own options apply locally as the server applies them. Turtle
    /// and TriG name no options of their own.
    pub(crate) fn policy(
        &self,
        policy: &RequestPolicy,
    ) -> CliResult<fluree_db_api::GovernanceOptions> {
        match self {
            Self::JsonLd(json) => policy
                .reconcile_jsonld(json, "the transaction")
                .map_err(CliError::Usage),
            Self::Rdf(_) => Ok(policy.to_options()),
        }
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
