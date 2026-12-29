use crate::cli::{PolicyOrigin, RequestPolicy};
use crate::commands::insert::resolve_inputs;
use crate::commands::query_stream::{self, NdjsonConsumer};
use crate::context::{self, LedgerMode};
use crate::detect::{self, RdfFormat};
use crate::error::{CliError, CliResult};
use crate::input;
use crate::output::{self, OutputFormatKind};
use fluree_db_api::server_defaults::FlureeDir;
use fluree_db_api::{
    GraphDb, GraphSnapshotQueryBuilder, OwnedStreamQuery, QueryExecutionOptions, Tracker,
    TrackingOptions,
};
use std::io::BufWriter;
use std::path::Path;
use std::time::Instant;
use tokio::sync::mpsc;

/// CLI tracking flags (mirrors the granular `fluree-track-*` HTTP headers
/// and the `fluree-max-fuel` cap). `--track` is shorthand for fuel + time +
/// policy; `--max-fuel` implies `--track-fuel`.
#[derive(Clone, Copy, Default)]
pub struct TrackingFlags {
    pub track: bool,
    pub track_fuel: bool,
    pub track_time: bool,
    pub track_policy: bool,
    pub max_fuel: Option<f64>,
}

impl TrackingFlags {
    /// Whether any tracking output was requested by the user.
    fn any(&self) -> bool {
        self.track
            || self.track_fuel
            || self.track_time
            || self.track_policy
            || self.max_fuel.is_some()
    }

    /// Resolve which individual metrics should be enabled, after applying
    /// shorthand semantics: `--track` enables all three; `--max-fuel`
    /// enables `track_fuel`.
    fn effective(&self) -> (bool, bool, bool) {
        let fuel = self.track || self.track_fuel || self.max_fuel.is_some();
        let time = self.track || self.track_time;
        let policy = self.track || self.track_policy;
        (fuel, time, policy)
    }

    /// Build SDK TrackingOptions from the flag set, or None when no metrics
    /// are requested.
    fn as_options(&self) -> Option<TrackingOptions> {
        if !self.any() {
            return None;
        }
        let (fuel, time, policy) = self.effective();
        let max_fuel_micro = self
            .max_fuel
            .filter(|f| *f > 0.0)
            .map(|f| (f * 1000.0).round().max(0.0) as u64);
        Some(TrackingOptions {
            track_time: time,
            track_fuel: fuel,
            track_policy: policy,
            max_fuel: max_fuel_micro,
        })
    }

    /// Build the HTTP request headers that map 1:1 to the flag set.
    /// Empty when no tracking was requested.
    ///
    /// Public so the seam against the server's `fluree-*` header parser can be
    /// tested from one place — this producer and that consumer drifted apart
    /// once already (`fluree-track-policy` went unparsed).
    pub fn as_request_headers(&self) -> Vec<(&'static str, String)> {
        let mut out = Vec::new();
        if !self.any() {
            return out;
        }
        let (fuel, time, policy) = self.effective();
        // `--track` collapses to the meta omnibus header for cleaner wire format.
        if self.track {
            out.push(("fluree-track-meta", "true".to_string()));
        } else {
            if fuel {
                out.push(("fluree-track-fuel", "true".to_string()));
            }
            if time {
                out.push(("fluree-track-time", "true".to_string()));
            }
            if policy {
                out.push(("fluree-track-policy", "true".to_string()));
            }
        }
        if let Some(limit) = self.max_fuel.filter(|f| *f > 0.0) {
            out.push(("fluree-max-fuel", format!("{limit}")));
        }
        out
    }
}

/// Append fuel/time/policy fields from a tracked response to the existing
/// row/time footer. `metrics` is `(track_fuel, track_time, track_policy)` —
/// only requested fields are shown, even if the server returned more.
///
/// `enforcement` covers the case per-policy counts cannot: a request that ran
/// under a policy context where nothing executed. Without it, `--track-policy`
/// prints nothing at all for the fail-closed case.
fn format_tally_suffix(
    fuel: Option<f64>,
    time: Option<&str>,
    policy: Option<&std::collections::HashMap<String, fluree_db_api::PolicyStats>>,
    enforcement: Option<&fluree_db_api::PolicyEnforcement>,
    metrics: (bool, bool, bool),
) -> String {
    let (want_fuel, want_time, want_policy) = metrics;
    let mut parts: Vec<String> = Vec::new();
    if want_time {
        if let Some(t) = time {
            parts.push(format!("time {t}"));
        }
    }
    if want_fuel {
        if let Some(f) = fuel {
            parts.push(format!("fuel {f}"));
        }
    }
    if want_policy {
        match policy.filter(|p| !p.is_empty()) {
            Some(p) => {
                let total_exec: u64 = p.values().map(|s| s.executed).sum();
                let total_allowed: u64 = p.values().map(|s| s.allowed).sum();
                parts.push(format!("policy {total_allowed}/{total_exec}"));
            }
            // No policy ran. Say whether that was because none applied under an
            // active policy context, or because there was no policy at all.
            None => {
                if let Some(state) = enforcement.filter(|e| e.enforced) {
                    if state.denies_all_data {
                        parts.push("policy enforced (grants no data)".to_string());
                    } else {
                        parts.push("policy enforced (none ran)".to_string());
                    }
                }
            }
        }
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!(", {}", parts.join(", "))
    }
}

/// What a tracked query reports beside its result, whichever form it came
/// back in: the tracked response (local), its JSON envelope (remote JSON), the
/// tally beside a text answer (local TSV/CSV), or the `x-fdb-*` headers
/// (remote TSV/CSV). Its footer suffix carries the metrics asked for and, for
/// a capped reasoning run, a note that the answer may be incomplete.
#[derive(Debug, Default)]
struct Tally {
    fuel: Option<f64>,
    time: Option<String>,
    policy: Option<std::collections::HashMap<String, fluree_db_api::PolicyStats>>,
    enforcement: Option<fluree_db_api::PolicyEnforcement>,
    reasoning: Option<fluree_db_api::ReasoningTally>,
}

impl Tally {
    fn from_tally(tally: Option<&fluree_db_api::TrackingTally>) -> Self {
        let Some(tally) = tally else {
            return Self::default();
        };
        Self {
            fuel: tally.fuel,
            time: tally.time.clone(),
            policy: tally.policy.clone(),
            enforcement: tally.policy_enforcement.clone(),
            reasoning: tally.reasoning.as_deref().cloned(),
        }
    }

    /// Split an in-process tracked response into its result and tally.
    fn from_response(response: fluree_db_api::TrackedQueryResponse) -> (serde_json::Value, Self) {
        (
            response.result,
            Self {
                fuel: response.fuel,
                time: response.time,
                policy: response.policy,
                enforcement: response.policy_enforcement,
                reasoning: response.reasoning,
            },
        )
    }

    /// Split a server's tracked response envelope (`{status, result, time,
    /// fuel, policy, policy_enforcement, reasoning}`) into its result and
    /// tally.
    fn from_envelope(mut envelope: serde_json::Value) -> (serde_json::Value, Self) {
        let mut field = |name: &str| {
            envelope
                .as_object_mut()
                .and_then(|object| object.remove(name))
        };
        let result = field("result").unwrap_or(serde_json::Value::Null);
        let tally = Self {
            fuel: field("fuel").and_then(|v| v.as_f64()),
            time: field("time").and_then(|v| v.as_str().map(String::from)),
            policy: field("policy").and_then(|v| serde_json::from_value(v).ok()),
            enforcement: field("policy_enforcement").and_then(|v| serde_json::from_value(v).ok()),
            reasoning: field("reasoning").and_then(|v| serde_json::from_value(v).ok()),
        };
        (result, tally)
    }

    /// The tally a text answer's `x-fdb-*` response headers carry: fuel and
    /// time as text, policy statistics as base64 JSON, enforcement and
    /// reasoning as JSON.
    fn from_headers(headers: &reqwest::header::HeaderMap) -> Self {
        use base64::Engine as _;
        let text = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
        Self {
            fuel: text("x-fdb-fuel").and_then(|v| v.parse().ok()),
            time: text("x-fdb-time").map(String::from),
            policy: text("x-fdb-policy")
                .and_then(|v| base64::engine::general_purpose::STANDARD.decode(v).ok())
                .and_then(|json| serde_json::from_slice(&json).ok()),
            enforcement: text("x-fdb-policy-enforcement")
                .and_then(|v| serde_json::from_str(v).ok()),
            reasoning: text("x-fdb-reasoning").and_then(|v| serde_json::from_str(v).ok()),
        }
    }

    /// The footer suffix: the metrics asked for (see [`format_tally_suffix`]),
    /// and a capped reasoning run whatever was asked for, since it says the
    /// answer may be incomplete.
    fn suffix(&self, metrics: (bool, bool, bool)) -> String {
        let mut suffix = format_tally_suffix(
            self.fuel,
            self.time.as_deref(),
            self.policy.as_ref(),
            self.enforcement.as_ref(),
            metrics,
        );
        if let Some(note) = reasoning_note(self.reasoning.as_ref()) {
            suffix.push_str(", ");
            suffix.push_str(&note);
        }
        suffix
    }
}

/// A capped reasoning run, for a footer: the budget cut materialization short,
/// so the answer may be missing entailments. `None` for a complete run.
fn reasoning_note(reasoning: Option<&fluree_db_api::ReasoningTally>) -> Option<String> {
    let reasoning = reasoning.filter(|r| r.capped)?;
    Some(match reasoning.capped_reason.as_deref() {
        Some(reason) => format!("reasoning capped ({reason}): results may be incomplete"),
        None => "reasoning capped: results may be incomplete".to_string(),
    })
}

/// Parse a `--at` value into a `TimeSpec`.
///
/// The grammar lives in [`fluree_db_api::TimeSpec::parse_at`] — the same
/// canonical suffix grammar a ledger address uses (`mydb:main@t:5`) minus the
/// `@`, plus the bare integer / bare ISO-8601 / bare commit-prefix spellings
/// the CLI has always taken. This wrapper exists only to put the failure into
/// `CliError::Usage`, which renders it without the API layer's framing.
///
/// Before #1805 this was a local three-way heuristic whose catch-all arm turned
/// every tagged spelling — `t:2`, `t:latest`, `iso:…`, `recorded:…`, even
/// `commit:…` — into a commit prefix named after the tag. Do not reintroduce a
/// parser here; extend the shared one.
pub fn parse_time_spec(at: &str) -> CliResult<fluree_db_api::TimeSpec> {
    parse_time_spec_for("--at", at)
}

/// [`parse_time_spec`], but naming the option in the error. `fluree history`
/// spells the same grammar `--from` / `--to`.
pub fn parse_time_spec_for(flag: &str, value: &str) -> CliResult<fluree_db_api::TimeSpec> {
    fluree_db_api::TimeSpec::parse_at(value)
        .map_err(|e| CliError::Usage(format!("invalid {flag} value: {e}")))
}

/// Format a Duration for human display.
///
/// - >= 1s   → "1.23s"
/// - >= 1ms  → "5.2ms"
/// - < 1ms   → "523μs"
fn format_duration(d: std::time::Duration) -> String {
    let secs = d.as_secs_f64();
    if secs >= 1.0 {
        format!("{secs:.2}s")
    } else if secs >= 0.001 {
        format!("{:.1}ms", secs * 1_000.0)
    } else {
        format!("{}μs", d.as_micros())
    }
}

/// Format a usize with comma-separated thousands.
fn format_count(n: usize) -> String {
    let s = n.to_string();
    let mut result = String::with_capacity(s.len() + s.len() / 3);
    for (i, ch) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            result.push(',');
        }
        result.push(ch);
    }
    result
}

/// Render a `TimeSpec` as the `@`-suffix a ledger address carries — the form
/// the CLI puts on the wire to a remote server.
///
/// An inverse of [`parse_time_spec`]; the round trip is pinned by
/// `time_spec_suffix_round_trips_through_parse`. `AtTime` renders as `@iso:`,
/// not the canonical `@time:`: every server release accepts `@iso:`, while a
/// server older than the `@time:` alias rejects the address outright, and a
/// CLI is routinely newer than the server it talks to. Switch once `@time:` is
/// the floor of supported servers.
pub(crate) fn time_spec_to_suffix(spec: &fluree_db_api::TimeSpec) -> String {
    match spec {
        fluree_db_api::TimeSpec::Latest => "@t:latest".to_string(),
        fluree_db_api::TimeSpec::AtT(t) => format!("@t:{t}"),
        fluree_db_api::TimeSpec::AtTime(iso) => format!("@iso:{iso}"),
        fluree_db_api::TimeSpec::AtRecorded(iso) => format!("@recorded:{iso}"),
        fluree_db_api::TimeSpec::AtCommit(prefix) => format!("@commit:{prefix}"),
        fluree_db_api::TimeSpec::AtSnapshot(id) => format!("@snapshot:{id}"),
    }
}

fn attach_time_suffix_preserving_fragment(ledger: &str, suffix: &str) -> String {
    match ledger.split_once('#') {
        Some((base, frag)) => format!("{base}{suffix}#{frag}"),
        None => format!("{ledger}{suffix}"),
    }
}

/// The remote ledger path pinned to `--at` (`<ledger>@t:5`), which a server's
/// ledger routes read as the whole ledger at that time. `None` for an alias
/// that names a graph: a path pin cannot ride with a `#graph`.
fn pinned_remote_path(remote_alias: &str, at_str: &str) -> CliResult<Option<String>> {
    if remote_alias.contains('#') {
        return Ok(None);
    }
    let spec = parse_time_spec(at_str)?;
    Ok(Some(format!(
        "{remote_alias}{}",
        time_spec_to_suffix(&spec)
    )))
}

/// Whether a server refused the pinned ledger path because it predates path
/// pins (before v4.2.2): it parses the whole path, pin included, as a ledger
/// id and refuses it. v4.1 and v4.2.1 answer with a 500, "Invalid ledger ID
/// format '<path>': expected 'name' or 'name:branch'". Such a server still
/// reads the older FROM / `from` rewrite; any other error stands.
fn server_predates_path_pins(
    e: &crate::remote_client::RemoteLedgerError,
    pinned_path: &str,
) -> bool {
    use crate::remote_client::RemoteLedgerError;
    let (RemoteLedgerError::BadRequest(msg)
    | RemoteLedgerError::NotFound(msg)
    | RemoteLedgerError::ServerError(msg)) = e
    else {
        return false;
    };
    msg.to_ascii_lowercase().contains("invalid ledger id")
        && msg.contains(&format!("'{pinned_path}'"))
}

/// A response from the pinned ledger path, or `None` when the server predates
/// path pins and the caller takes the older rewrite.
fn unless_server_predates_path_pins<T>(
    response: Result<T, crate::remote_client::RemoteLedgerError>,
    pinned_path: &str,
) -> CliResult<Option<T>> {
    match response {
        Err(e) if server_predates_path_pins(&e, pinned_path) => Ok(None),
        other => Ok(Some(other?)),
    }
}

fn inject_sparql_from_before_where(sparql: &str, from_iri: &str) -> Option<String> {
    // Minimal injection strategy for CLI ergonomics:
    // - Works for the common `SELECT ... WHERE { ... }` shape.
    // - If the query already contains FROM/FROM NAMED, caller should not inject.
    let lower = sparql.to_ascii_lowercase();
    let where_idx = lower.find(" where ")?; // require standard spacing
    let insert = format!(" FROM <{from_iri}>");
    let mut out = String::with_capacity(sparql.len() + insert.len());
    out.push_str(&sparql[..where_idx]);
    out.push_str(&insert);
    out.push_str(&sparql[where_idx..]);
    Some(out)
}

#[allow(clippy::too_many_arguments)]
pub async fn run(
    args: &[String],
    ledger_flag: Option<&str>,
    expr: Option<&str>,
    file_flag: Option<&Path>,
    format_str: &str,
    envelope: bool,
    normalize_arrays: bool,
    bench: bool,
    explain: bool,
    sparql_flag: bool,
    fql_flag: bool,
    cypher_flag: bool,
    at: Option<&str>,
    dirs: &FlureeDir,
    remote_flag: Option<&str>,
    connection: Option<&str>,
    tracking: TrackingFlags,
    policy: &RequestPolicy,
) -> CliResult<()> {
    const BENCH_ROWS: usize = 5;
    const DEFAULT_TABLE_PREVIEW_ROWS: usize = 200;
    let limit = if bench { Some(BENCH_ROWS) } else { None };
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
    // Cypher is dispatched out-of-band (separate API method + result shape);
    // the placeholder format is never used because that path returns early.
    let is_cypher = detect::detect_is_cypher(detect_path, &content, cypher_flag);
    let query_format = if is_cypher {
        detect::QueryFormat::JsonLd
    } else {
        detect::detect_query_format(detect_path, &content, sparql_flag, fql_flag)?
    };

    // Parse output format
    let output_format = match format_str.to_lowercase().as_str() {
        "json" | "jsonld" | "json-ld" => OutputFormatKind::Json,
        "typed-json" | "typed_json" | "typedjson" => OutputFormatKind::TypedJson,
        "cypher-json" | "cypher_json" | "cypherjson" => OutputFormatKind::CypherJson,
        "table" => OutputFormatKind::Table,
        "csv" => OutputFormatKind::Csv,
        "tsv" => OutputFormatKind::Tsv,
        "ndjson" | "nd-json" | "jsonl" => OutputFormatKind::Ndjson,
        // Every RDF syntax but JSON-LD, which the JSON names above take.
        other => match other.parse::<RdfFormat>() {
            Ok(format) if format != RdfFormat::JsonLd => OutputFormatKind::Graph(format),
            _ => {
                return Err(CliError::Usage(format!(
                    "unknown output format '{other}'; valid formats: json, jsonld, typed-json, \
                     cypher-json, table, csv, tsv, ndjson, and for CONSTRUCT and DESCRIBE \
                     turtle (ttl), ntriples (nt), rdfxml (rdf-xml), trig, nquads (nq)"
                )));
            }
        },
    };
    // A graph format needs a graph: a CONSTRUCT or DESCRIBE, rendered whole.
    if let OutputFormatKind::Graph(format) = output_format {
        if bench {
            return Err(CliError::Usage(format!(
                "--bench is not compatible with --format {format}"
            )));
        }
        let form = if is_cypher {
            Some("a Cypher query")
        } else {
            non_graph_query_form(query_format, &content)
        };
        if let Some(form) = form {
            return Err(CliError::Usage(format!(
                "--format {format} is for CONSTRUCT and DESCRIBE queries, and this is {form}; \
                 use json, table, csv or tsv"
            )));
        }
    }

    // `--envelope` only changes NDJSON output shape; it is meaningless elsewhere.
    if envelope && output_format != OutputFormatKind::Ndjson {
        return Err(CliError::Usage(
            "--envelope only applies to --format ndjson".to_string(),
        ));
    }
    // NDJSON streams incrementally; the buffered preview/timing modes don't apply.
    if output_format == OutputFormatKind::Ndjson && bench {
        return Err(CliError::Usage(
            "--bench is not compatible with --format ndjson".to_string(),
        ));
    }

    if explain {
        if bench {
            return Err(CliError::Usage(
                "--bench is not compatible with --explain".to_string(),
            ));
        }
        if normalize_arrays {
            return Err(CliError::Usage(
                "--normalize-arrays is not applicable to --explain".to_string(),
            ));
        }
        if !matches!(
            output_format,
            OutputFormatKind::Json | OutputFormatKind::TypedJson
        ) {
            return Err(CliError::Usage(
                "--explain output is JSON only; use --format json".to_string(),
            ));
        }
    }

    // --track* / --max-fuel: validate combinations and resolve metrics.
    // Tracking uses an alternate code path that emits a tally to stderr, so
    // it is incompatible with --bench and --explain. TSV/CSV are written as
    // they are untracked, with the tally on stderr.
    if tracking.any() {
        if bench {
            return Err(CliError::Usage(
                "--track* / --max-fuel are not compatible with --bench".to_string(),
            ));
        }
        if explain {
            return Err(CliError::Usage(
                "--track* / --max-fuel are not compatible with --explain".to_string(),
            ));
        }
        if let OutputFormatKind::Graph(format) = output_format {
            return Err(CliError::Usage(format!(
                "--track* / --max-fuel are not compatible with --format {format}"
            )));
        }
    }
    let tracking_opts = tracking.as_options();
    let tracking_metrics = tracking.effective();

    // The policy the query runs under, settled once before any route is
    // chosen: the flags reconciled with what the query names for itself (a
    // JSON-LD body's `opts`, a SPARQL query's `# PRAGMA` lines). A flag that
    // disagrees with the query is refused here, whichever route the query then
    // takes. Every route below consumes `query_policy`.
    let query_policy = QueryPolicy::settle(policy, is_cypher, query_format, &content)?;

    // `--connection [REMOTE]`: force the connection-scoped query path (server
    // root `/query`, dataset in the body's FROM). An explicit REMOTE targets
    // that remote's connection; an empty value (bare flag) uses the locally
    // resolved transport.
    let force_connection = connection.is_some();
    let connection_remote = connection.filter(|c| !c.is_empty());
    if force_connection && matches!(output_format, OutputFormatKind::Graph(_)) {
        // The server's connection-scoped route answers 406 for graph text.
        return Err(CliError::Usage(format!(
            "--format {output_format} is not available on the connection-scoped path; \
             query the ledger without --connection"
        )));
    }

    // Resolve the query target: --remote / --connection <remote> build a remote
    // client; otherwise probe local ledgers, then graph sources, then tracked
    // config, auto-routing to a local server unless --direct. A graph-source
    // single target executes locally and is never auto-routed.
    let target = if let Some(remote_name) = remote_flag {
        let alias = context::resolve_ledger(explicit_ledger, dirs)?;
        context::QueryTarget::Ledger(context::build_remote_mode(remote_name, &alias, dirs).await?)
    } else if let Some(conn_remote) = connection_remote {
        // The connection path carries its dataset in the query's FROM clause, so
        // no ledger alias is required; default to empty when none is given.
        let alias = context::resolve_ledger(explicit_ledger, dirs).unwrap_or_default();
        context::QueryTarget::Ledger(context::build_remote_mode(conn_remote, &alias, dirs).await?)
    } else {
        // Bare `--connection` (no remote, no ledger): a pure-federation query
        // names its sources in its own FROM clause, so the local connection path
        // needs only a `Fluree` handle — not an active ledger. When no ledger is
        // active or provided, fall back to a bare local target instead of erroring
        // with `NoActiveLedger` (symmetric with the `=REMOTE` arm above). A
        // provided or active ledger still resolves normally.
        match context::resolve_query_target(explicit_ledger, dirs).await {
            Ok(context::QueryTarget::Ledger(mode)) => context::QueryTarget::Ledger(mode),
            Ok(gs) => gs,
            // The transport still follows a running server, which owns the
            // storage, whether or not a ledger is active.
            Err(CliError::NoActiveLedger) if force_connection => {
                context::QueryTarget::Ledger(match context::local_server_client(dirs) {
                    Some(client) => LedgerMode::Tracked {
                        client: Box::new(client),
                        remote_alias: String::new(),
                        local_alias: String::new(),
                        remote_name: context::LOCAL_SERVER_REMOTE.to_string(),
                    },
                    None => LedgerMode::Local {
                        fluree: Box::new(context::build_fluree(dirs).await?),
                        alias: String::new(),
                    },
                })
            }
            Err(e) => return Err(e),
        }
    };

    if is_cypher {
        // Cypher is local-only; it has no graph-source or connection form.
        // A peer target provides a local (remote-backed) Fluree, so it runs
        // like a local ledger under its remote alias.
        let mode = match target {
            context::QueryTarget::Ledger(mode) => mode,
            context::QueryTarget::Peer {
                fluree,
                remote_alias,
                ..
            } => LedgerMode::Local {
                fluree,
                alias: remote_alias,
            },
            context::QueryTarget::GraphSource { .. } => {
                return Err(CliError::Usage(
                    "Cypher queries are not supported on graph source targets".to_string(),
                ));
            }
        };
        return run_cypher_query(
            mode,
            &content,
            output_format,
            explain,
            bench,
            &tracking,
            at,
            policy,
            dirs,
        )
        .await;
    }

    // Federation / connection-scoped routing: an explicit `--connection`, or a
    // query body that targets a source other than the endpoint via FROM/from,
    // routes to the connection-scoped path. A plain same-endpoint query is left
    // on the single-target path below.
    let endpoint_id = target_endpoint_id(&target);
    // The endpoint ledger's head, when routing loaded it: the local path then
    // reads it instead of loading the ledger again.
    let mut endpoint_head = None;
    let route = if force_connection {
        Route::Connection(None)
    } else {
        let (path, graphs) = match &target {
            context::QueryTarget::Ledger(LedgerMode::Local { fluree, alias })
                if query_names_dataset(query_format, &content) =>
            {
                (
                    EndpointPath::LocalView,
                    EndpointGraphs::of_local(fluree, alias).await,
                )
            }
            // A graph source has no named graphs.
            context::QueryTarget::GraphSource { .. } => {
                (EndpointPath::LocalView, EndpointGraphs::Empty)
            }
            // A peer runs locally over index blocks fetched from its remote.
            context::QueryTarget::Peer {
                fluree,
                remote_alias,
                ..
            } if query_names_dataset(query_format, &content) => (
                EndpointPath::LocalView,
                EndpointGraphs::of_local(fluree, remote_alias).await,
            ),
            context::QueryTarget::Ledger(LedgerMode::Local { .. })
            | context::QueryTarget::Peer { .. } => {
                (EndpointPath::LocalView, EndpointGraphs::Unknown)
            }
            context::QueryTarget::Ledger(LedgerMode::Tracked { .. }) => {
                (EndpointPath::LedgerRoute, EndpointGraphs::Unknown)
            }
        };
        let route = graphs.with_lookup(|graphs| {
            route_query(query_format, &content, &endpoint_id, path, graphs)
        })?;
        endpoint_head = graphs.into_head();
        route
    };
    if let Route::Connection(rewritten) = route {
        let content = rewritten.unwrap_or(content);
        return run_connection_query(
            target,
            query_format,
            &content,
            output_format,
            normalize_arrays,
            at,
            explain,
            limit,
            &query_policy,
            &tracking,
            dirs,
        )
        .await;
    }

    // A single graph-source target runs through the R2RML-aware local builder
    // (subject to the same restrictions the server enforces for graph sources).
    let mode = match target {
        context::QueryTarget::GraphSource { fluree, alias } => {
            reject_graph_source_unsupported(explain, output_format)?;
            return run_graph_source_query(
                &fluree,
                &alias,
                at,
                query_format,
                &content,
                output_format,
                normalize_arrays,
                limit,
                &query_policy,
                &tracking,
            )
            .await;
        }
        context::QueryTarget::Ledger(mode) => mode,
        // Peer mode: local execution over the remote-backed Fluree. From here
        // on it IS a local query — index blocks stream in over HTTP
        // (CID-verified, disk-cached) as the engine touches them.
        context::QueryTarget::Peer {
            fluree,
            remote_alias,
            ..
        } => LedgerMode::Local {
            fluree,
            alias: remote_alias,
        },
    };

    match mode {
        LedgerMode::Tracked {
            client,
            remote_alias,
            remote_name,
            ..
        } => {
            // Resolve tracking headers once; empty when no --track* / --max-fuel
            // flag was set. Sent on every non-explain query path below.
            let tracking_headers = tracking.as_request_headers();
            let is_tracked = tracking_opts.is_some();
            // Tracking is incompatible with explain (already rejected up-front
            // by the early validation block). It composes with TSV/CSV (the
            // tally comes back in the `x-fdb-*` headers) and with --at:
            // time-travel headers (FROM injection for SPARQL, body `from` for
            // JSON-LD) compose with tracking headers.
            // Attach policy flags to the remote client so headers + body opts
            // ride through on every request (see RemoteLedgerClient::with_policy).
            // The server combines them with the query's own options, which
            // `query_policy` already checked they agree with.
            let client = client.with_policy(query_policy.flags.clone());

            // NDJSON streaming fast path: stream records from the server's
            // `/stream/query/<ledger>` endpoint straight to stdout. Time travel
            // (`--at`) composes via FROM injection (SPARQL) or body `from`
            // (JSON-LD), exactly like the buffered remote paths below; policy
            // rides through `with_policy`. The server enforces the streamable
            // query-shape constraints (rejecting ASK/CONSTRUCT/history/etc.).
            if output_format == OutputFormatKind::Ndjson {
                let timer = Instant::now();
                let response = match (query_format, at) {
                    (detect::QueryFormat::Sparql, at) => {
                        let sparql = match at {
                            Some(at_str) => {
                                inject_remote_time_travel_sparql(&content, &remote_alias, at_str)?
                            }
                            None => content.clone(),
                        };
                        client
                            .stream_query_sparql(&remote_alias, &sparql, &tracking_headers)
                            .await?
                    }
                    (detect::QueryFormat::JsonLd, at) => {
                        let mut json_query: serde_json::Value = serde_json::from_str(&content)?;
                        if let Some(at_str) = at {
                            let spec = parse_time_spec(at_str)?;
                            let suffix = time_spec_to_suffix(&spec);
                            let from_id =
                                attach_time_suffix_preserving_fragment(&remote_alias, &suffix);
                            match json_query.as_object_mut() {
                                Some(obj) => {
                                    obj.insert(
                                        "from".to_string(),
                                        serde_json::Value::String(from_id),
                                    );
                                }
                                None => {
                                    return Err(CliError::Input(
                                        "JSON-LD query must be a JSON object".to_string(),
                                    ));
                                }
                            }
                        }
                        client
                            .stream_query_jsonld(&remote_alias, &json_query, &tracking_headers)
                            .await?
                    }
                };

                context::persist_refreshed_tokens(&client, &remote_name, dirs).await;

                let mut consumer = NdjsonConsumer::new(BufWriter::new(std::io::stdout()), envelope);
                query_stream::drive_response(response, &mut consumer).await?;
                let outcome = consumer.finish()?;
                print_stream_footer(&outcome, timer.elapsed());
                return Ok(());
            }

            // Graph text: ask the ledger route for it by `Accept` and print the
            // body as is. `--at` takes the pinned ledger path, or on a server
            // that predates path pins the ledger route with an injected FROM;
            // the connection route does not serve graph text.
            if let OutputFormatKind::Graph(format) = output_format {
                if query_format != detect::QueryFormat::Sparql {
                    return Err(CliError::Usage(format!(
                        "--format {format} is only supported for SPARQL queries on remote ledgers"
                    )));
                }
                let accept = format.media_type();
                let timer = Instant::now();
                let bytes = match at {
                    Some(at_str) => {
                        let pinned = match pinned_remote_path(&remote_alias, at_str)? {
                            Some(path) => {
                                let response = client
                                    .query_sparql_accept_bytes(&path, &content, accept)
                                    .await;
                                unless_server_predates_path_pins(response, &path)?
                            }
                            None => None,
                        };
                        match pinned {
                            Some(bytes) => bytes,
                            None => {
                                let injected = inject_remote_time_travel_sparql(
                                    &content,
                                    &remote_alias,
                                    at_str,
                                )?;
                                client
                                    .query_sparql_accept_bytes(&remote_alias, &injected, accept)
                                    .await?
                            }
                        }
                    }
                    None => {
                        client
                            .query_sparql_accept_bytes(&remote_alias, &content, accept)
                            .await?
                    }
                };
                let elapsed = timer.elapsed();

                context::persist_refreshed_tokens(&client, &remote_name, dirs).await;

                use std::io::Write;
                std::io::stdout().write_all(&bytes)?;
                eprintln!("({output_format}, {})", format_duration(elapsed));
                return Ok(());
            }

            // Delimited fast path: request TSV/CSV directly from the server and
            // write the raw bytes to stdout (no JSON round-trip). The ledger
            // route answers SPARQL and JSON-LD in either.
            if matches!(output_format, OutputFormatKind::Tsv | OutputFormatKind::Csv) {
                let accept = if output_format == OutputFormatKind::Tsv {
                    "text/tab-separated-values"
                } else {
                    "text/csv"
                };
                // No route answers a query pinned to a time in CSV or TSV:
                // a JSON-LD one is answered in JSON only, and a SPARQL one
                // in JSON, SPARQL Results XML or a graph format.
                if at.is_some() {
                    return Err(CliError::Usage(
                        "--format tsv/csv with --at is not supported on remote ledgers: \
                         the server answers no query pinned to a time in CSV or TSV"
                            .to_string(),
                    ));
                }
                let timer = Instant::now();
                let bytes = match query_format {
                    detect::QueryFormat::JsonLd => {
                        let json_query: serde_json::Value = serde_json::from_str(&content)?;
                        client
                            .query_jsonld_accept(
                                &remote_alias,
                                &json_query,
                                accept,
                                &tracking_headers,
                            )
                            .await?
                    }
                    detect::QueryFormat::Sparql => {
                        client
                            .query_sparql_accept(&remote_alias, &content, accept, &tracking_headers)
                            .await?
                    }
                };
                let elapsed = timer.elapsed();
                let (bytes, headers) = bytes;

                context::persist_refreshed_tokens(&client, &remote_name, dirs).await;

                use std::io::Write;
                std::io::stdout().write_all(&bytes)?;
                // A tracked answer's tally rides the `x-fdb-*` headers: the
                // body is the text an untracked request gets.
                let tally_suffix = if is_tracked {
                    Tally::from_headers(&headers).suffix(tracking_metrics)
                } else {
                    String::new()
                };
                eprintln!(
                    "({output_format}, {}{tally_suffix})",
                    format_duration(elapsed)
                );
                return Ok(());
            }

            // Execute query via remote HTTP
            let timer = Instant::now();
            let result = match (query_format, at, explain) {
                (detect::QueryFormat::Sparql, Some(at_str), true) => {
                    // The ledger path pinned to `--at`: the query goes as written,
                    // so its own FROM / `from` keeps what it names. A server that
                    // predates path pins, or an alias with a `#graph`, takes the
                    // older rewrite below.
                    let pinned = match pinned_remote_path(&remote_alias, at_str)? {
                        Some(path) => {
                            let response = client.explain_sparql(&path, &content).await;
                            unless_server_predates_path_pins(response, &path)?
                        }
                        None => None,
                    };
                    match pinned {
                        Some(result) => result,
                        None => {
                            // The older rewrite: the time as an injected FROM.
                            let injected =
                                inject_remote_time_travel_sparql(&content, &remote_alias, at_str)?;
                            client.explain_sparql(&remote_alias, &injected).await?
                        }
                    }
                }
                (detect::QueryFormat::JsonLd, Some(at_str), true) => {
                    // The ledger path pinned to `--at`: the query goes as written,
                    // so its own FROM / `from` keeps what it names. A server that
                    // predates path pins, or an alias with a `#graph`, takes the
                    // older rewrite below.
                    let pinned = match pinned_remote_path(&remote_alias, at_str)? {
                        Some(path) => {
                            let json_query: serde_json::Value = serde_json::from_str(&content)?;
                            let response = client.explain_jsonld(&path, &json_query).await;
                            unless_server_predates_path_pins(response, &path)?
                        }
                        None => None,
                    };
                    match pinned {
                        Some(result) => result,
                        None => {
                            // The older rewrite: the time in the body's `from`.
                            let json_query =
                                inject_remote_time_travel_jsonld(&content, &remote_alias, at_str)?;
                            client.explain_jsonld(&remote_alias, &json_query).await?
                        }
                    }
                }
                (detect::QueryFormat::Sparql, None, true) => {
                    client.explain_sparql(&remote_alias, &content).await?
                }
                (detect::QueryFormat::JsonLd, None, true) => {
                    let json_query: serde_json::Value = serde_json::from_str(&content)?;
                    client.explain_jsonld(&remote_alias, &json_query).await?
                }
                (detect::QueryFormat::Sparql, Some(at_str), false) => {
                    // The ledger path pinned to `--at`: the query goes as written,
                    // so its own FROM / `from` keeps what it names. A server that
                    // predates path pins, or an alias with a `#graph`, takes the
                    // older rewrite below.
                    let pinned = match pinned_remote_path(&remote_alias, at_str)? {
                        Some(path) => {
                            let response = if is_tracked {
                                client
                                    .query_sparql_with_headers(&path, &content, &tracking_headers)
                                    .await
                            } else {
                                client.query_sparql(&path, &content).await
                            };
                            unless_server_predates_path_pins(response, &path)?
                        }
                        None => None,
                    };
                    match pinned {
                        Some(result) => result,
                        None => {
                            // The older rewrite: the time as an injected FROM.
                            let injected =
                                inject_remote_time_travel_sparql(&content, &remote_alias, at_str)?;
                            if is_tracked {
                                client
                                    .query_sparql_with_headers(
                                        &remote_alias,
                                        &injected,
                                        &tracking_headers,
                                    )
                                    .await?
                            } else {
                                client.query_sparql(&remote_alias, &injected).await?
                            }
                        }
                    }
                }
                (detect::QueryFormat::JsonLd, Some(at_str), false) => {
                    // The ledger path pinned to `--at`: the query goes as written,
                    // so its own FROM / `from` keeps what it names. A server that
                    // predates path pins, or an alias with a `#graph`, takes the
                    // older rewrite below.
                    let pinned = match pinned_remote_path(&remote_alias, at_str)? {
                        Some(path) => {
                            let json_query: serde_json::Value = serde_json::from_str(&content)?;
                            let response = if is_tracked {
                                client
                                    .query_jsonld_with_headers(
                                        &path,
                                        &json_query,
                                        &tracking_headers,
                                    )
                                    .await
                            } else {
                                client.query_jsonld(&path, &json_query).await
                            };
                            unless_server_predates_path_pins(response, &path)?
                        }
                        None => None,
                    };
                    match pinned {
                        Some(result) => result,
                        None => {
                            // The older rewrite: the time in the body's `from`.
                            let json_query =
                                inject_remote_time_travel_jsonld(&content, &remote_alias, at_str)?;
                            if is_tracked {
                                client
                                    .query_jsonld_with_headers(
                                        &remote_alias,
                                        &json_query,
                                        &tracking_headers,
                                    )
                                    .await?
                            } else {
                                client.query_jsonld(&remote_alias, &json_query).await?
                            }
                        }
                    }
                }
                (detect::QueryFormat::Sparql, None, false) => {
                    if is_tracked {
                        client
                            .query_sparql_with_headers(&remote_alias, &content, &tracking_headers)
                            .await?
                    } else {
                        client.query_sparql(&remote_alias, &content).await?
                    }
                }
                (detect::QueryFormat::JsonLd, None, false) => {
                    let json_query: serde_json::Value = serde_json::from_str(&content)?;
                    if is_tracked {
                        client
                            .query_jsonld_with_headers(
                                &remote_alias,
                                &json_query,
                                &tracking_headers,
                            )
                            .await?
                    } else {
                        client.query_jsonld(&remote_alias, &json_query).await?
                    }
                }
            };
            let elapsed = timer.elapsed();

            context::persist_refreshed_tokens(&client, &remote_name, dirs).await;

            if explain {
                println!("{}", serde_json::to_string_pretty(&result)?);
                eprintln!("(explain, {})", format_duration(elapsed));
                return Ok(());
            }

            // When tracking was requested, the server returned a
            // `TrackedQueryResponse` envelope `{ status, result, time, fuel,
            // policy }`. Peel off the result for rendering and capture the
            // tally for the footer.
            let (result, tracked_tally) = if is_tracked {
                let (inner, tally) = Tally::from_envelope(result);
                (inner, Some(tally))
            } else {
                (result, None)
            };

            // Safety: rendering a `table` for millions of rows will effectively hang the CLI.
            // For table output, show a preview unless the result set is small (or --bench is used).
            let effective_limit = if !bench
                && output_format == OutputFormatKind::Table
                && query_format == detect::QueryFormat::Sparql
                && limit.is_none()
            {
                let total = result
                    .pointer("/results/bindings")
                    .and_then(|v| v.as_array())
                    .map(std::vec::Vec::len)
                    .unwrap_or(0);
                if total > DEFAULT_TABLE_PREVIEW_ROWS {
                    Some(DEFAULT_TABLE_PREVIEW_ROWS)
                } else {
                    None
                }
            } else {
                limit
            };

            // A JSON-LD SELECT result is an array of *arrays*, which the
            // JSON-LD table renderer cannot column-ise — it must be shown as
            // JSON. Every other `format_result` call site coerces through this
            // helper; this one (the untracked-remote convergence point) did
            // not, which is why `--remote ... --format table` rendered `++`/
            // `||` for JSON-LD while `--format json` and SPARQL were fine.
            let display_format = json_path_display_format(query_format, output_format);
            let output =
                output::format_result(&result, display_format, query_format, effective_limit)?;
            println!("{}", output.text);
            if let Some(tally) = tracked_tally {
                let tally_suffix = tally.suffix(tracking_metrics);
                let time_str = format_duration(elapsed);
                let total = output.total_rows;
                match effective_limit {
                    Some(n) if n < total => eprintln!(
                        "(first {} of {} rows, {time_str}{tally_suffix})",
                        format_count(n),
                        format_count(total),
                    ),
                    _ => eprintln!("({} rows, {time_str}{tally_suffix})", format_count(total),),
                }
            } else {
                print_footer(output.total_rows, effective_limit, elapsed);
            }
        }
        LedgerMode::Local { fluree, alias } => {
            // NDJSON streaming: drive the in-process streaming producer to
            // stdout. Handled before view loading since it loads its own owned
            // LedgerState for the spawned-style producer.
            if output_format == OutputFormatKind::Ndjson {
                return run_local_ndjson_stream(
                    &fluree,
                    &alias,
                    endpoint_head,
                    &content,
                    query_format,
                    at,
                    &query_policy,
                    envelope,
                    tracking,
                )
                .await;
            }

            // Load a single view (optionally time-traveled) and execute against it.
            // This avoids the redundant `fluree.ledger()` load (and duplicate BinaryIndexStore load)
            // that previously occurred before the lazy graph query loaded its own view.
            let load_started = Instant::now();
            tracing::debug!(target: "fluree::open", ledger = %alias, "CLI database view load starting");
            // The head routing loaded, if it loaded one, is the view's head.
            let view = match (at, &endpoint_head) {
                (Some(at_str), head) => {
                    let spec = parse_time_spec(at_str)?;
                    match head {
                        Some(head) => {
                            fluree
                                .db_at_with_default_context_from_handle(head, spec)
                                .await?
                        }
                        None => fluree.db_at_with_default_context(&alias, spec).await?,
                    }
                }
                (None, Some(head)) => fluree.db_with_default_context_from_handle(head).await?,
                (None, None) => fluree.db_with_default_context(&alias).await?,
            };
            tracing::debug!(
                target: "fluree::open",
                ledger = %alias,
                elapsed_us = load_started.elapsed().as_micros() as u64,
                "CLI database view ready"
            );

            // The view path reads no `opts` or `# PRAGMA` policy of its own, so
            // it is wrapped in the settled policy: the flags and the query's own
            // selection together. No auth layer here: `server_identity` stays
            // unset, so an `f:IdentityRestricted` override control denies CLI
            // requests by design.
            let view = if query_policy.engaged() {
                fluree.wrap_policy(view, &query_policy.effective).await?
            } else {
                view
            };

            if explain {
                let timer = Instant::now();
                let resp = match query_format {
                    detect::QueryFormat::Sparql => {
                        fluree.explain_sparql(&view, content.as_str()).await?
                    }
                    detect::QueryFormat::JsonLd => {
                        let json_query: serde_json::Value = serde_json::from_str(&content)?;
                        fluree.explain(&view, &json_query).await?
                    }
                };
                let elapsed = timer.elapsed();
                println!("{}", serde_json::to_string_pretty(&resp)?);
                eprintln!("(explain, {})", format_duration(elapsed));
                return Ok(());
            }

            // Tracked path: route through the tracked SDK builder so we get a
            // pre-formatted JsonValue plus fuel/time/policy tally. Mutually
            // exclusive with --bench / --explain (checked above).
            if let Some(opts) = tracking_opts.clone() {
                let json_query: Option<serde_json::Value> = match query_format {
                    detect::QueryFormat::JsonLd => Some(serde_json::from_str(&content)?),
                    detect::QueryFormat::Sparql => None,
                };
                // TSV/CSV: the text the untracked path writes, with the tally
                // beside it.
                if matches!(output_format, OutputFormatKind::Tsv | OutputFormatKind::Csv) {
                    let timer = Instant::now();
                    let builder = view
                        .query(&fluree)
                        .tracking(opts)
                        .format(cli_delimited_config(output_format));
                    let builder = match query_format {
                        detect::QueryFormat::Sparql => builder.sparql(content.as_str()),
                        detect::QueryFormat::JsonLd => {
                            builder.jsonld(json_query.as_ref().expect("parsed above"))
                        }
                    };
                    let answer = builder.execute_tracked_string().await?;
                    let elapsed = timer.elapsed();
                    use std::io::Write;
                    std::io::stdout().write_all(answer.text().as_bytes())?;
                    let tally_suffix = Tally::from_tally(answer.tally()).suffix(tracking_metrics);
                    eprintln!(
                        "({output_format}, {}{tally_suffix})",
                        format_duration(elapsed)
                    );
                    return Ok(());
                }
                let timer = Instant::now();
                let builder =
                    GraphSnapshotQueryBuilder::new_from_parts(&fluree, &view).tracking(opts);
                let builder = match query_format {
                    detect::QueryFormat::Sparql => builder.sparql(content.as_str()),
                    detect::QueryFormat::JsonLd => builder.jsonld(json_query.as_ref().unwrap()),
                };
                let response = builder
                    .execute_tracked()
                    .await
                    .map_err(|e| CliError::Api(fluree_db_api::ApiError::http(e.status, e.error)))?;
                let elapsed = timer.elapsed();

                // Render the formatted result through the existing output pipeline so
                // --format {json,typed-json,table} continues to apply.
                let display_format = json_path_display_format(query_format, output_format);
                let (result, tally) = Tally::from_response(response);
                let output = output::format_result(&result, display_format, query_format, None)?;
                println!("{}", output.text);

                let tally_suffix = tally.suffix(tracking_metrics);
                eprintln!(
                    "({} rows, {}{tally_suffix})",
                    format_count(output.total_rows),
                    format_duration(elapsed),
                );
                return Ok(());
            }

            // Benchmark mode should measure query execution only (not view loading or result formatting).
            // For JSON-LD queries, we also exclude CLI-side JSON parsing from the timed region.
            let (result, elapsed) = if bench {
                let timer = Instant::now();
                let result = match query_format {
                    detect::QueryFormat::Sparql => fluree.query(&view, content.as_str()).await?,
                    detect::QueryFormat::JsonLd => {
                        let json_query: serde_json::Value = serde_json::from_str(&content)?;
                        fluree.query(&view, &json_query).await?
                    }
                };
                (result, timer.elapsed())
            } else {
                // Default behavior: include view load + query + formatting in the reported time.
                let timer = Instant::now();
                let result = match query_format {
                    detect::QueryFormat::Sparql => fluree.query(&view, content.as_str()).await?,
                    detect::QueryFormat::JsonLd => {
                        let json_query: serde_json::Value = serde_json::from_str(&content)?;
                        fluree.query(&view, &json_query).await?
                    }
                };
                (result, timer.elapsed())
            };
            for advisory in &result.advisories {
                eprintln!("warning: {}", advisory.message());
            }

            if bench {
                // Benchmark output should be representative but cheap: show a table preview
                // without materializing full SPARQL JSON / full-result formatting.
                match query_format {
                    detect::QueryFormat::Sparql => {
                        // CONSTRUCT/DESCRIBE produce graph results (not tabular SPARQL JSON).
                        // For bench mode, avoid expensive graph materialization and just report size.
                        if result.output.construct_template().is_some() {
                            println!(
                                "(graph result: {} triples)",
                                format_count(result.row_count())
                            );
                            print_footer(result.row_count(), None, elapsed);
                            return Ok(());
                        }

                        let output = output::format_sparql_table_from_result(
                            &result,
                            &view.snapshot,
                            Some(BENCH_ROWS),
                        )?;
                        println!("{}", output.text);
                        print_footer(output.total_rows, Some(BENCH_ROWS), elapsed);
                    }
                    detect::QueryFormat::JsonLd => {
                        // JSON-LD can be nested; keep bench output in the lightweight TSV form.
                        let (text, total_rows) = result.to_delimited_limited(
                            &view.snapshot,
                            BENCH_ROWS,
                            &cli_delimited_config(OutputFormatKind::Tsv),
                        )?;
                        print!("{text}");
                        print_footer(total_rows, Some(BENCH_ROWS), elapsed);
                    }
                }
            } else if let OutputFormatKind::Graph(format) = output_format {
                let fmt_timer = Instant::now();
                let text = fluree_db_api::format::format_results_string(
                    &result,
                    &result.context,
                    &view.snapshot,
                    &graph_formatter_config(format),
                )?;
                let fmt_elapsed = fmt_timer.elapsed();
                use std::io::Write;
                std::io::stdout().write_all(text.as_bytes())?;
                eprintln!(
                    "(query: {}, {output_format}: {})",
                    format_duration(elapsed),
                    format_duration(fmt_elapsed),
                );
            } else if matches!(output_format, OutputFormatKind::Tsv | OutputFormatKind::Csv) {
                // Delimited fast path: write bytes directly to stdout (no JSON intermediate).
                let total_rows = result.row_count();
                let fmt_timer = Instant::now();
                let bytes = result
                    .to_delimited_bytes(&view.snapshot, &cli_delimited_config(output_format))?;
                let fmt_elapsed = fmt_timer.elapsed();
                use std::io::Write;
                std::io::stdout().write_all(&bytes)?;
                eprintln!(
                    "({} rows, query: {}, {output_format}: {})",
                    format_count(total_rows),
                    format_duration(elapsed),
                    format_duration(fmt_elapsed),
                );
            } else {
                // JSON-LD queries can produce nested expansion results; always render as JSON.
                let display_format = json_path_display_format(query_format, output_format);

                // Graph results (SPARQL CONSTRUCT/DESCRIBE) don't have a meaningful table view.
                let display_format = if query_format == detect::QueryFormat::Sparql
                    && result.output.construct_template().is_some()
                    && display_format == OutputFormatKind::Table
                {
                    OutputFormatKind::Json
                } else {
                    display_format
                };

                // Safety: rendering a `table` for millions of rows will effectively hang the CLI.
                // For table output, show a preview unless the result set is small.
                let effective_limit = if display_format == OutputFormatKind::Table
                    && query_format == detect::QueryFormat::Sparql
                    && limit.is_none()
                {
                    let total = result.row_count();
                    if total > DEFAULT_TABLE_PREVIEW_ROWS {
                        Some(DEFAULT_TABLE_PREVIEW_ROWS)
                    } else {
                        None
                    }
                } else {
                    limit
                };

                // Fast path: SPARQL table output (avoid materializing full SPARQL JSON).
                if query_format == detect::QueryFormat::Sparql
                    && display_format == OutputFormatKind::Table
                {
                    let render_timer = Instant::now();
                    let output = output::format_sparql_table_from_result(
                        &result,
                        &view.snapshot,
                        effective_limit,
                    )?;
                    let render_elapsed = render_timer.elapsed();
                    println!("{}", output.text);
                    if let Some(n) = effective_limit {
                        eprintln!(
                            "(first {} of {} rows, query: {}, render: {})",
                            format_count(n),
                            format_count(output.total_rows),
                            format_duration(elapsed),
                            format_duration(render_elapsed),
                        );
                    } else {
                        eprintln!(
                            "({} rows, query: {}, render: {})",
                            format_count(output.total_rows),
                            format_duration(elapsed),
                            format_duration(render_elapsed),
                        );
                    }
                    return Ok(());
                }

                // Full formatting path
                let render_timer = Instant::now();
                let formatted_json = if query_format == detect::QueryFormat::Sparql
                    && result.output.construct_template().is_some()
                {
                    // CONSTRUCT/DESCRIBE graph results: render as JSON-LD.
                    result.to_construct(&view.snapshot)?
                } else if display_format == OutputFormatKind::TypedJson {
                    let mut config = fluree_db_api::FormatterConfig::typed_json();
                    if normalize_arrays {
                        config = config.with_normalize_arrays();
                    }
                    result.format_async(view.as_graph_db_ref(), &config).await?
                } else if normalize_arrays && query_format == detect::QueryFormat::JsonLd {
                    let config = fluree_db_api::FormatterConfig::jsonld().with_normalize_arrays();
                    result.format_async(view.as_graph_db_ref(), &config).await?
                } else {
                    match query_format {
                        detect::QueryFormat::Sparql => cli_sparql_json(&result, &view.snapshot)?,
                        detect::QueryFormat::JsonLd => {
                            result.to_jsonld_async(view.as_graph_db_ref()).await?
                        }
                    }
                };
                let output = output::format_result(
                    &formatted_json,
                    display_format,
                    query_format,
                    effective_limit,
                )?;
                let render_elapsed = render_timer.elapsed();
                println!("{}", output.text);
                eprintln!(
                    "({} rows, query: {}, render: {})",
                    format_count(output.total_rows),
                    format_duration(elapsed),
                    format_duration(render_elapsed),
                );
            }
        }
    }

    Ok(())
}

/// Backpressure depth of the local producer→consumer channel (mirrors the
/// server's `STREAM_CHANNEL_DEPTH`). A full channel suspends the producer at
/// its next `send`, pausing execution until the consumer drains a batch.
const STREAM_CHANNEL_DEPTH: usize = 64;

/// Inject a time-travel `FROM <ledger@...>` into a remote SPARQL query for
/// `--at`, reusing the same single-FROM-before-WHERE strategy as the buffered
/// remote paths. Errors if the query already declares its own FROM/FROM NAMED.
fn inject_remote_time_travel_sparql(
    sparql: &str,
    remote_alias: &str,
    at_str: &str,
) -> CliResult<String> {
    if fluree_db_api::sparql_has_dataset_clause(sparql) {
        return Err(CliError::Usage(
            "SPARQL query already contains FROM/FROM NAMED; \
             for remote time travel, encode time travel in the FROM IRI \
             (e.g., FROM <ledger@t:1>) instead of using --at"
                .to_string(),
        ));
    }
    let spec = parse_time_spec(at_str)?;
    let suffix = time_spec_to_suffix(&spec);
    let from_iri = attach_time_suffix_preserving_fragment(remote_alias, &suffix);
    inject_sparql_from_before_where(sparql, &from_iri).ok_or_else(|| {
        CliError::Usage(
            "unable to inject SPARQL FROM clause for remote time travel; \
             please write the query as `SELECT ... WHERE { ... }` or include an explicit FROM"
                .to_string(),
        )
    })
}

/// The older `--remote --at` rewrite for JSON-LD: the body's `from` becomes the
/// ledger pinned to `--at`, in place of any `from` the query had.
fn inject_remote_time_travel_jsonld(
    content: &str,
    remote_alias: &str,
    at_str: &str,
) -> CliResult<serde_json::Value> {
    let spec = parse_time_spec(at_str)?;
    let suffix = time_spec_to_suffix(&spec);
    let from_id = attach_time_suffix_preserving_fragment(remote_alias, &suffix);
    let mut json_query: serde_json::Value = serde_json::from_str(content)?;
    let Some(obj) = json_query.as_object_mut() else {
        return Err(CliError::Input(
            "JSON-LD query must be a JSON object".to_string(),
        ));
    };
    obj.insert("from".to_string(), serde_json::Value::String(from_id));
    Ok(json_query)
}

/// Stream a SELECT query against a local ledger as NDJSON.
///
/// Mirrors the server's `/stream/query/<ledger>` routing: plain head-time
/// queries with no policy take the lean single-ledger producer
/// ([`Fluree::run_stream_query`]); `--at` and/or `--policy*` route through the
/// dataset producer ([`Fluree::run_stream_query_dataset`]) so time travel and
/// per-request policy enforcement run exactly like the buffered local path.
/// The producer and the stdout consumer run concurrently on this task via
/// `join!`, with the bounded channel providing backpressure.
#[allow(clippy::too_many_arguments)]
async fn run_local_ndjson_stream(
    fluree: &fluree_db_api::Fluree,
    alias: &str,
    head: Option<fluree_db_api::LedgerHandle>,
    content: &str,
    query_format: detect::QueryFormat,
    at: Option<&str>,
    policy: &QueryPolicy<'_>,
    envelope: bool,
    tracking: TrackingFlags,
) -> CliResult<()> {
    let tracker = Tracker::new(tracking.as_options().unwrap_or_default());
    let exec_opts = QueryExecutionOptions::default();
    let (tx, rx) = mpsc::channel::<bytes::Bytes>(STREAM_CHANNEL_DEPTH);
    let mut consumer = NdjsonConsumer::new(BufWriter::new(std::io::stdout()), envelope);
    let timer = Instant::now();

    if at.is_some() || policy.engaged() {
        run_local_ndjson_stream_dataset(
            fluree,
            alias,
            content,
            query_format,
            at,
            policy,
            tracker,
            exec_opts,
            tx,
            &mut consumer,
            rx,
        )
        .await?;
    } else {
        let input = match query_format {
            detect::QueryFormat::Sparql => OwnedStreamQuery::Sparql(content.to_string()),
            detect::QueryFormat::JsonLd => OwnedStreamQuery::JsonLd(serde_json::from_str(content)?),
        };

        let ledger_state = match head {
            // The head routing already loaded.
            Some(head) => head.snapshot().await.to_ledger_state(),
            None => fluree.ledger(alias).await?,
        };
        // A view carrying the ledger's default context so PREFIX/@context-less
        // queries still resolve prefixes (parity with the buffered local path's
        // db_with_default_context).
        let planning_view = GraphDb::from_ledger_state(&ledger_state)
            .with_default_context(fluree.get_default_context(alias).await?);
        let plan = fluree.plan_stream_query(&planning_view, &input).await?;

        let producer = fluree.run_stream_query(plan, tracker, exec_opts, tx);
        let driver = query_stream::drive_channel(rx, &mut consumer);
        let ((), drive_res) = tokio::join!(producer, driver);
        drive_res?;
    }

    let outcome = consumer.finish()?;
    print_stream_footer(&outcome, timer.elapsed());
    Ok(())
}

/// Dataset variant of [`run_local_ndjson_stream`]: builds a single-ledger
/// `DataSetDb` carrying the time-travel spec and policy options, then streams
/// through [`Fluree::run_stream_query_dataset`]. Same wire protocol as the
/// single-ledger path; required for `--at` (historical snapshot loading) and
/// `--policy*` (per-source policy enforcement).
#[allow(clippy::too_many_arguments)]
async fn run_local_ndjson_stream_dataset(
    fluree: &fluree_db_api::Fluree,
    alias: &str,
    content: &str,
    query_format: detect::QueryFormat,
    at: Option<&str>,
    policy: &QueryPolicy<'_>,
    tracker: Tracker,
    exec_opts: QueryExecutionOptions,
    tx: mpsc::Sender<bytes::Bytes>,
    consumer: &mut NdjsonConsumer<BufWriter<std::io::Stdout>>,
    rx: mpsc::Receiver<bytes::Bytes>,
) -> CliResult<()> {
    let qc_opts = policy.effective.clone();
    let time_spec = at.map(parse_time_spec).transpose()?;

    let (mut dataset, input) = match query_format {
        detect::QueryFormat::Sparql => {
            // Local time-travel + SPARQL via FROM is encoded directly in the
            // dataset spec (no SPARQL string rewrite needed). Reject queries
            // that already carry their own FROM/FROM NAMED — the dataset
            // spec we'd build would conflict with the in-query clauses, and
            // the remote `--at` path makes the same call.
            if at.is_some() && fluree_db_api::sparql_has_dataset_clause(content) {
                return Err(CliError::Usage(
                    "SPARQL query already contains FROM/FROM NAMED; \
                     for time travel, encode it in the FROM IRI \
                     (e.g., FROM <ledger@t:1>) instead of using --at"
                        .to_string(),
                ));
            }
            let mut source = fluree_db_api::GraphSource::parse(alias)
                .map_err(|e| CliError::Usage(e.to_string()))?;
            if let Some(spec) = time_spec {
                source = source.with_time(spec);
            }
            let mut dataset_spec = fluree_db_api::DatasetSpec::new();
            dataset_spec.default_graphs.push(source);
            let dataset = fluree
                .build_stream_dataset_from_spec(&dataset_spec, &qc_opts)
                .await?;
            (dataset, OwnedStreamQuery::Sparql(content.to_string()))
        }
        detect::QueryFormat::JsonLd => {
            let mut json_query: serde_json::Value = serde_json::from_str(content)?;
            let obj = json_query.as_object_mut().ok_or_else(|| {
                CliError::Input("JSON-LD query must be a JSON object".to_string())
            })?;

            let from_id = match time_spec {
                Some(spec) => {
                    attach_time_suffix_preserving_fragment(alias, &time_spec_to_suffix(&spec))
                }
                None => alias.to_string(),
            };
            obj.insert("from".to_string(), serde_json::Value::String(from_id));

            policy.merge_into_body(obj)?;
            let dataset = fluree.build_stream_dataset(&json_query).await?;
            (dataset, OwnedStreamQuery::JsonLd(json_query))
        }
    };

    // Parity with the lean ndjson path and the buffered local path: attach the
    // ledger's stored default context to the primary view if the dataset
    // builder didn't load it (it doesn't, today — `load_view_from_source`
    // routes through `db()` / `db_at()`, not the `_with_default_context`
    // variants). Without this, PREFIX-less SPARQL and @context-less JSON-LD
    // queries silently return empty rows on the streaming dataset path.
    if let Some(primary) = dataset.primary_mut() {
        if primary.default_context.is_none() {
            primary.default_context = fluree.get_default_context(alias).await?;
        }
    }

    let plan = fluree.plan_stream_query_dataset(&dataset, &input).await?;
    let producer = fluree.run_stream_query_dataset(dataset, plan, tracker, exec_opts, tx);
    let driver = query_stream::drive_channel(rx, consumer);
    let ((), drive_res) = tokio::join!(producer, driver);
    drive_res?;
    Ok(())
}

/// The policy a query runs under, settled once before routing ([`run`]).
///
/// `flags` is what the remote transport carries (headers, and `opts` on a
/// JSON-LD body); the server combines them with the query's own options.
/// `effective` is the flags reconciled with the query's own `opts` or
/// `# PRAGMA` selection, which the local routes apply. Settling refuses a flag
/// that disagrees with the query, so the two never say different things.
struct QueryPolicy<'a> {
    flags: &'a RequestPolicy,
    effective: fluree_db_api::GovernanceOptions,
}

impl<'a> QueryPolicy<'a> {
    /// Reconcile the flags with the query's own policy options. Cypher names
    /// none of its own; a JSON-LD body that does not parse is left to the
    /// route's own parse error.
    fn settle(
        flags: &'a RequestPolicy,
        is_cypher: bool,
        query_format: detect::QueryFormat,
        content: &str,
    ) -> CliResult<Self> {
        let effective = if is_cypher {
            flags.to_options()
        } else {
            match query_format {
                detect::QueryFormat::Sparql => flags.reconcile_sparql(content, "the query"),
                detect::QueryFormat::JsonLd => {
                    match serde_json::from_str::<serde_json::Value>(content) {
                        Ok(body) => flags.reconcile_jsonld(&body, "the query"),
                        Err(_) => Ok(flags.to_options()),
                    }
                }
            }
            .map_err(CliError::Usage)?
        };
        Ok(Self { flags, effective })
    }

    /// Whether the query runs under a request policy at all (rather than the
    /// ledger's configured defaults). The same test a server's routes and the
    /// API builders apply, so a query engages one locally exactly where it
    /// would through a server.
    fn engaged(&self) -> bool {
        self.effective.has_any_policy_inputs()
    }

    /// Merge the flags into a JSON-LD body's `opts`, for a route that reads the
    /// body's own options (the connection path, a graph source, NDJSON
    /// streaming). The body then names the settled policy.
    fn merge_into_body(
        &self,
        body: &mut serde_json::Map<String, serde_json::Value>,
    ) -> CliResult<()> {
        if !self.flags.is_set() {
            return Ok(());
        }
        let opts = body
            .entry("opts".to_string())
            .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
        let opts_obj = opts
            .as_object_mut()
            .ok_or_else(|| CliError::Input("query 'opts' must be a JSON object".to_string()))?;
        self.flags
            .merge_into_opts(opts_obj, PolicyOrigin::Opts("the query"))
            .map_err(CliError::Usage)
    }

    /// [`Self::merge_into_body`] for a body not yet known to be an object.
    fn merge_into_json(&self, body: &mut serde_json::Value) -> CliResult<()> {
        match body.as_object_mut() {
            Some(obj) => self.merge_into_body(obj),
            None => Err(CliError::Input(
                "JSON-LD query must be a JSON object".to_string(),
            )),
        }
    }
}

/// A tracked in-process query's error, as the CLI reports it.
fn tracked_error(e: fluree_db_api::TrackedErrorResponse) -> CliError {
    CliError::Api(fluree_db_api::ApiError::http(e.status, e.error))
}

/// Print the NDJSON streaming footer to stderr: row count, wall-clock time, and
/// (when fuel tracking is on) the final fuel total from the `end` record. A
/// broken downstream pipe suppresses the footer.
fn print_stream_footer(outcome: &query_stream::StreamOutcome, elapsed: std::time::Duration) {
    if outcome.broken_pipe {
        return;
    }
    let mut parts = vec![
        format!("{} rows", format_count(outcome.rows as usize)),
        format_duration(elapsed),
    ];
    if let Some(fuel) = outcome.fuel {
        parts.push(format!("fuel {fuel}"));
    }
    // Only the enforced case says anything; an unenforced stream reports
    // nothing, as before.
    if let Some(state) = outcome.policy_enforcement.as_ref().filter(|e| e.enforced) {
        parts.push(if state.denies_all_data {
            "policy enforced (grants no data)".to_string()
        } else {
            "policy enforced".to_string()
        });
    }
    if let Some(note) = reasoning_note(outcome.reasoning.as_ref()) {
        parts.push(note);
    }
    eprintln!("({})", parts.join(", "));
}

/// Execute a Cypher read query against a local ledger view or a remote server.
///
/// Cypher rides a separate API method (`query_cypher`) and renders its
/// SELECT-shaped results as cypher-json (the documented default). A local
/// ledger executes in-process; a server-routed (`Tracked`) ledger POSTs the
/// `application/cypher` envelope to the ledger-scoped `/query` endpoint. The
/// remote path emits cypher-json only — the server does not negotiate the
/// other `--format` shapes for Cypher, so those (and `--at`) require `--direct`.
#[allow(clippy::too_many_arguments)]
async fn run_cypher_query(
    mode: LedgerMode,
    content: &str,
    output_format: OutputFormatKind,
    explain: bool,
    bench: bool,
    tracking: &TrackingFlags,
    at: Option<&str>,
    policy: &RequestPolicy,
    dirs: &FlureeDir,
) -> CliResult<()> {
    if bench {
        return Err(CliError::Usage(
            "--bench is not yet supported for Cypher queries".to_string(),
        ));
    }
    if tracking.any() {
        return Err(CliError::Usage(
            "--track* / --max-fuel are not yet supported for Cypher queries".to_string(),
        ));
    }
    // Cypher results render as a single cypher-json document, not a row stream,
    // so the NDJSON path (and its `--envelope` shaping) does not apply. Reject it
    // explicitly rather than silently emitting cypher-json — which would make
    // `--envelope` look honored when it is not.
    if output_format == OutputFormatKind::Ndjson {
        return Err(CliError::Usage(
            "--format ndjson is not supported for Cypher queries; Cypher renders as \
             cypher-json (use --format json | typed-json | csv | tsv)"
                .to_string(),
        ));
    }

    let (fluree, alias) = match mode {
        LedgerMode::Local { fluree, alias } => (fluree, alias),
        LedgerMode::Tracked {
            client,
            remote_alias,
            remote_name,
            ..
        } => {
            return run_remote_cypher_query(
                *client,
                &remote_alias,
                &remote_name,
                content,
                output_format,
                explain,
                at,
                policy,
                dirs,
            )
            .await;
        }
    };

    let view = match at {
        Some(at_str) => {
            let spec = parse_time_spec(at_str)?;
            fluree.db_at_with_default_context(&alias, spec).await?
        }
        None => fluree.db_with_default_context(&alias).await?,
    };
    // No auth layer here: `to_options` leaves `server_identity` unset, so an
    // `f:IdentityRestricted` override control denies CLI requests by design.
    let view = if policy.engages() {
        fluree.wrap_policy(view, &policy.to_options()).await?
    } else {
        view
    };

    // Accept either raw Cypher or a `{"cypher": "...", "params": {...}}`
    // envelope (the latter carries parameters).
    let (cypher, params) = fluree_db_api::extract_cypher_envelope(content);

    if explain {
        let timer = Instant::now();
        let resp = fluree
            .explain_cypher(&view, &cypher, params.as_ref())
            .await?;
        let elapsed = timer.elapsed();
        println!("{}", serde_json::to_string_pretty(&resp)?);
        eprintln!("(explain, {})", format_duration(elapsed));
        return Ok(());
    }

    let timer = Instant::now();
    let result = fluree
        .query_cypher_with_params(&view, &cypher, params.as_ref())
        .await?;
    let elapsed = timer.elapsed();

    // Delimited fast path mirrors the SPARQL/JSON-LD handler.
    if matches!(output_format, OutputFormatKind::Tsv | OutputFormatKind::Csv) {
        let total_rows = result.row_count();
        let bytes =
            result.to_delimited_bytes(&view.snapshot, &cli_delimited_config(output_format))?;
        use std::io::Write;
        std::io::stdout().write_all(&bytes)?;
        eprintln!(
            "({} rows, {})",
            format_count(total_rows),
            format_duration(elapsed)
        );
        return Ok(());
    }

    // Cypher defaults to cypher-json (Neo4j-compatible, native scalars).
    // `--format json|jsonld` gives RDF JSON-LD; `--format typed-json` the typed
    // form. The default global `--format table` (and csv/tsv) → cypher-json,
    // since Cypher has no tabular renderer of its own.
    let (formatted_json, display_format) = match output_format {
        OutputFormatKind::Json => (
            result.to_jsonld_async(view.as_graph_db_ref()).await?,
            OutputFormatKind::Json,
        ),
        OutputFormatKind::TypedJson => {
            let config = fluree_db_api::FormatterConfig::typed_json();
            (
                result.format_async(view.as_graph_db_ref(), &config).await?,
                OutputFormatKind::TypedJson,
            )
        }
        _ => (
            result.to_cypher_json_async(view.as_graph_db_ref()).await?,
            OutputFormatKind::CypherJson,
        ),
    };
    let output = output::format_result(
        &formatted_json,
        display_format,
        detect::QueryFormat::JsonLd,
        None,
    )?;
    println!("{}", output.text);
    print_footer(output.total_rows, None, elapsed);
    Ok(())
}

/// Execute a Cypher read query against a remote server via the ledger-scoped
/// `/query` endpoint (`Content-Type: application/cypher`).
///
/// The server renders Cypher as cypher-json only — it does not negotiate the
/// RDF JSON-LD / typed-json / delimited shapes the local path builds
/// client-side, nor does it honor `--at` for Cypher. Those cases are rejected
/// here with a pointer to `--direct` (local execution). Policy flags ride
/// through as request headers + body opts via `with_policy`.
#[allow(clippy::too_many_arguments)]
async fn run_remote_cypher_query(
    client: crate::remote_client::RemoteLedgerClient,
    remote_alias: &str,
    remote_name: &str,
    content: &str,
    output_format: OutputFormatKind,
    explain: bool,
    at: Option<&str>,
    policy: &RequestPolicy,
    dirs: &FlureeDir,
) -> CliResult<()> {
    // The remote Cypher endpoints have no time-travel handling; local does.
    if at.is_some() {
        return Err(CliError::Usage(
            "--at is not supported for Cypher over a remote server; retry with --direct."
                .to_string(),
        ));
    }
    // Attach policy flags so headers + body opts ride through on every request,
    // the explain request included: a plan under policy can differ.
    let client = client.with_policy(policy.clone());
    if explain {
        // The body is sent verbatim (raw Cypher or a `{cypher, params}`
        // envelope); the server's /explain handler extracts it.
        let timer = Instant::now();
        let resp = client.explain_cypher(remote_alias, content).await?;
        let elapsed = timer.elapsed();
        context::persist_refreshed_tokens(&client, remote_name, dirs).await;
        println!("{}", serde_json::to_string_pretty(&resp)?);
        eprintln!("(explain, {})", format_duration(elapsed));
        return Ok(());
    }
    // Only cypher-json-producing formats have a remote equivalent: the default
    // global `--format table` and explicit `--format cypher-json`. RDF JSON-LD,
    // typed-json, and delimited (csv/tsv) are rendered client-side on the local
    // path and have no server negotiation yet.
    if !matches!(
        output_format,
        OutputFormatKind::Table | OutputFormatKind::CypherJson
    ) {
        return Err(CliError::Usage(format!(
            "--format {output_format} is not supported for Cypher over a remote server; \
             the server renders Cypher as cypher-json.\n  \
             Use --format cypher-json, or retry with --direct for local rendering."
        )));
    }
    // The body is sent verbatim (raw Cypher or a `{cypher, params}` envelope);
    // the server extracts the envelope itself.
    let timer = Instant::now();
    let result = client.query_cypher(remote_alias, content).await?;
    let elapsed = timer.elapsed();

    context::persist_refreshed_tokens(&client, remote_name, dirs).await;

    let output = output::format_result(
        &result,
        OutputFormatKind::CypherJson,
        detect::QueryFormat::JsonLd,
        None,
    )?;
    println!("{}", output.text);
    print_footer(output.total_rows, None, elapsed);
    Ok(())
}

/// Print the timing/row-count footer line to stderr.
fn print_footer(total_rows: usize, limit: Option<usize>, elapsed: std::time::Duration) {
    print_footer_with(total_rows, limit, elapsed, "");
}

/// [`print_footer`] with a tracked query's tally appended.
fn print_footer_with(
    total_rows: usize,
    limit: Option<usize>,
    elapsed: std::time::Duration,
    suffix: &str,
) {
    let time_str = format_duration(elapsed);
    match limit {
        Some(n) if n < total_rows => {
            eprintln!(
                "(first {} of {} rows, {}{suffix})",
                format_count(n),
                format_count(total_rows),
                time_str
            );
        }
        _ => {
            eprintln!("({} rows, {}{suffix})", format_count(total_rows), time_str);
        }
    }
}

// ---------------------------------------------------------------------------
// Graph-source / connection (federated) query routing
// ---------------------------------------------------------------------------

/// The endpoint ledger's graph registry, as the router can read it.
enum EndpointGraphs {
    /// A ledger the local store holds: its loaded head, and that head's graph
    /// names, where each reference is one lookup (nothing is copied). A query
    /// that stays on the endpoint reads this head, so choosing the route costs
    /// no second load ([`EndpointGraphs::into_head`]).
    Ledger(fluree_db_api::LedgerHandle, fluree_db_api::GraphNames),
    /// An endpoint with no named graphs (a graph source).
    Empty,
    /// Nothing to read here: a remote ledger, a query that names no dataset,
    /// or an endpoint the local store does not hold.
    Unknown,
}

impl EndpointGraphs {
    async fn of_local(fluree: &fluree_db_api::Fluree, alias: &str) -> Self {
        match fluree.ledger_cached(alias).await {
            Ok(handle) => {
                let names = handle.graph_names().await;
                Self::Ledger(handle, names)
            }
            Err(_) => Self::Unknown,
        }
    }

    /// The head the router loaded, for the endpoint's own path to read.
    fn into_head(self) -> Option<fluree_db_api::LedgerHandle> {
        match self {
            Self::Ledger(handle, _) => Some(handle),
            Self::Empty | Self::Unknown => None,
        }
    }

    fn with_lookup<R>(&self, f: impl FnOnce(Option<fluree_db_api::GraphLookup<'_>>) -> R) -> R {
        match self {
            Self::Ledger(_, names) => f(Some(&|iri: &str| names.assigned_graph_id(iri))),
            Self::Empty => f(Some(&|_: &str| None)),
            Self::Unknown => f(None),
        }
    }
}

/// Where the endpoint's own path would run a query.
#[derive(Clone, Copy)]
enum EndpointPath {
    /// The local view path. It reads SPARQL `FROM` / `FROM NAMED` graphs of its
    /// own ledger but no time pin, and of JSON-LD only a `from` naming the whole
    /// ledger. The registry resolves the query's references exactly.
    LocalView,
    /// A remote ledger route, which resolves a reference against its own graph
    /// registry. Only a reference that names another ledger leaves it.
    LedgerRoute,
}

/// Where the router sends a query.
#[derive(Debug, PartialEq, Eq)]
enum Route {
    /// The endpoint's own path, with the query as written.
    Endpoint,
    /// The connection path: with the query as written, or with the JSON-LD
    /// body the local endpoint's ledger resolved (its graphs named as graphs
    /// of that ledger, which the connection path reads).
    Connection(Option<String>),
}

/// Where a query runs: the endpoint's own path, or the connection path. Each
/// dataset reference resolves in the endpoint's ledger through the table every
/// surface shares ([`fluree_db_core::TargetLedger`]), a JSON-LD body through
/// [`fluree_db_api::resolve_jsonld_dataset_in_target`] as the server's ledger
/// routes read it: one that names another ledger, another branch included,
/// leaves the endpoint, and so does anything the endpoint's path would not
/// read ([`EndpointPath`]).
fn route_query(
    query_format: detect::QueryFormat,
    content: &str,
    endpoint_id: &str,
    path: EndpointPath,
    graphs: Option<fluree_db_api::GraphLookup<'_>>,
) -> CliResult<Route> {
    use fluree_db_core::{LedgerRef, MemberRef, TargetError, TargetLedger};

    let connection_if = |leaves: bool| {
        if leaves {
            Route::Connection(None)
        } else {
            Route::Endpoint
        }
    };
    let Ok(endpoint) = LedgerRef::parse(endpoint_id) else {
        // No endpoint ledger: a query that names a dataset needs the connection.
        return Ok(connection_if(query_names_dataset(query_format, content)));
    };
    let target = endpoint.id();
    let local = matches!(path, EndpointPath::LocalView);
    let registry_known = graphs.is_some();

    match query_format {
        detect::QueryFormat::Sparql => {
            let none = |_: &str| None;
            let lookup = graphs.unwrap_or(&none);
            let resolver = TargetLedger::new(target, &lookup);
            // A reference the endpoint's path cannot read. One that does not
            // parse is left to the path's own error. Text that is both a
            // graph IRI and another ledger's address (`other:main`) is a graph
            // of the endpoint only when its registry says so; with no registry
            // here (a remote endpoint), the address is the reading, as on a
            // surface with no target, and the connection path reads it.
            let leaves = |written: &str| -> bool {
                let Ok(member) = MemberRef::parse(written) else {
                    return false;
                };
                let pinned = member.address().is_some_and(|a| a.at().is_some());
                match resolver.resolve(written, &member, pinned) {
                    Ok(_) => local && pinned,
                    Err(TargetError::GraphNotFound(_)) => false,
                    Err(TargetError::CrossLedger { also_iri, .. }) => {
                        local || !also_iri || !registry_known
                    }
                    // Another branch's system graph: the connection path reads
                    // the branch the IRI names.
                    Err(TargetError::OtherLedgersSystemGraph { .. }) => true,
                }
            };
            let Some(ast) = fluree_db_api::parse_sparql(content).ast else {
                return Ok(Route::Endpoint);
            };
            let Ok(Some(clause)) = fluree_db_api::resolve_dataset_clause(&ast) else {
                return Ok(Route::Endpoint);
            };
            Ok(connection_if(
                clause.to_graph.is_some()
                    || clause
                        .default_graphs
                        .iter()
                        .chain(&clause.named_graphs)
                        .any(|iri| leaves(iri)),
            ))
        }
        detect::QueryFormat::JsonLd => {
            let Ok(mut body) = serde_json::from_str::<serde_json::Value>(content) else {
                // A body we can't parse here fails later with a clearer error.
                return Ok(Route::Endpoint);
            };
            // A history range runs on the connection path (the view's lane
            // below already says so).
            let has_to =
                body.get("to").is_some() || body.get("opts").and_then(|o| o.get("to")).is_some();
            let resolved = fluree_db_api::resolve_jsonld_dataset_in_target(
                &mut body,
                target,
                graphs,
                fluree_db_api::SingleFrom::AnyLedger,
            );
            match path {
                // The view reads only its own ledger, whole: anything else runs
                // on the connection path, as the ledger resolved it.
                EndpointPath::LocalView => Ok(match resolved?.lane {
                    fluree_db_api::JsonLdLane::View => Route::Endpoint,
                    fluree_db_api::JsonLdLane::Dataset => Route::Connection(Some(body.to_string())),
                }),
                // The ledger route resolves (and reports) the rest itself.
                EndpointPath::LedgerRoute => Ok(connection_if(
                    has_to || resolved.is_ok_and(|resolved| resolved.names_other_ledger),
                )),
            }
        }
    }
}

/// Whether a query names a dataset at all (`FROM`, `FROM NAMED`, or JSON-LD
/// `from` / `fromNamed`, where the engine's parser reads them).
fn query_names_dataset(query_format: detect::QueryFormat, content: &str) -> bool {
    match query_format {
        detect::QueryFormat::Sparql => fluree_db_api::sparql_has_dataset_clause(content),
        detect::QueryFormat::JsonLd => serde_json::from_str::<serde_json::Value>(content)
            .is_ok_and(|body| fluree_db_api::jsonld_names_dataset(&body)),
    }
}

/// The endpoint identifier a query is scoped to, used to decide whether the
/// body's `FROM`/`from` references a *foreign* source. For a graph source it's
/// the source alias; for a ledger it's the local alias (Local) or remote alias
/// (Tracked).
fn target_endpoint_id(target: &context::QueryTarget) -> String {
    match target {
        context::QueryTarget::GraphSource { alias, .. } => alias.clone(),
        context::QueryTarget::Ledger(LedgerMode::Local { alias, .. }) => alias.clone(),
        context::QueryTarget::Ledger(LedgerMode::Tracked { remote_alias, .. })
        | context::QueryTarget::Peer { remote_alias, .. } => remote_alias.clone(),
    }
}

/// Reject the flags the server also refuses for graph-source targets: explain
/// plans and the streaming / delimited output formats. `--at` is not among
/// them: the API decides which selectors a source honors (`snapshot:` and
/// `time:` on table sources) and refuses the rest with its own error.
fn reject_graph_source_unsupported(
    explain: bool,
    output_format: OutputFormatKind,
) -> CliResult<()> {
    if explain {
        return Err(CliError::Usage(
            "`--explain` is not supported for graph source targets".to_string(),
        ));
    }
    if matches!(
        output_format,
        OutputFormatKind::Ndjson
            | OutputFormatKind::Csv
            | OutputFormatKind::Tsv
            | OutputFormatKind::Graph(_)
    ) {
        return Err(CliError::Usage(format!(
            "`--format {output_format}` is not supported for graph source targets; \
             use json, typed-json, or table"
        )));
    }
    Ok(())
}

/// The SPARQL-JSON config the CLI renders with.
///
/// The CLI is a display surface: its output is read by a human in a terminal or
/// piped into a shell one-liner, and the query's own PREFIX declarations are
/// right there on screen to expand a CURIE with. So it deliberately opts out of
/// the W3C absolute-IRI profile that the HTTP/API surfaces serialize under
/// (issue #45) and keeps the abbreviated form issue #1466 established.
///
/// Every CLI call site that reaches a W3C writer goes through this (or
/// [`cli_delimited_config`]) so the deviation is a visible decision, not a
/// default it inherited.
fn cli_sparql_json_config() -> fluree_db_api::FormatterConfig {
    fluree_db_api::FormatterConfig::sparql_json().with_compact_iris()
}

/// The config a CONSTRUCT / DESCRIBE graph is written with as `format`.
fn graph_formatter_config(format: RdfFormat) -> fluree_db_api::FormatterConfig {
    match format {
        RdfFormat::NTriples => fluree_db_api::FormatterConfig::ntriples(),
        RdfFormat::RdfXml => fluree_db_api::FormatterConfig::rdf_xml(),
        RdfFormat::TriG => fluree_db_api::FormatterConfig::trig(),
        RdfFormat::NQuads => fluree_db_api::FormatterConfig::nquads(),
        RdfFormat::Turtle | RdfFormat::JsonLd => fluree_db_api::FormatterConfig::turtle(),
    }
}

/// The form of a query that has no graph to write, for the usage error a
/// graph format gets: `None` for a CONSTRUCT or DESCRIBE (and for a query
/// that does not parse, which its own error reports when it runs).
fn non_graph_query_form(query_format: detect::QueryFormat, content: &str) -> Option<&'static str> {
    use fluree_db_api::SparqlQueryBody as Body;
    match query_format {
        detect::QueryFormat::Sparql => match fluree_db_api::parse_sparql(content).ast?.body {
            Body::Select(_) => Some("a SELECT query"),
            Body::Ask(_) => Some("an ASK query"),
            Body::Update(_) => Some("an update"),
            Body::Construct(_) | Body::Describe(_) => None,
        },
        detect::QueryFormat::JsonLd => serde_json::from_str::<serde_json::Value>(content)
            .ok()?
            .as_object()
            .filter(|query| !query.contains_key("construct"))
            .map(|_| "a JSON-LD select query"),
    }
}

/// The CSV/TSV config the CLI renders with — same rationale as
/// [`cli_sparql_json_config`].
fn cli_delimited_config(output_format: OutputFormatKind) -> fluree_db_api::FormatterConfig {
    let config = if output_format == OutputFormatKind::Csv {
        fluree_db_api::FormatterConfig::csv()
    } else {
        fluree_db_api::FormatterConfig::tsv()
    };
    config.with_compact_iris()
}

/// Format a result as SPARQL JSON for CLI display (compacted; see
/// [`cli_sparql_json_config`]).
fn cli_sparql_json(
    result: &fluree_db_api::QueryResult,
    snapshot: &fluree_db_core::LedgerSnapshot,
) -> Result<serde_json::Value, CliError> {
    Ok(fluree_db_api::format::format_results(
        result,
        &result.context,
        snapshot,
        &cli_sparql_json_config(),
    )?)
}

/// Build the formatter config for the JSON-returning graph-source / connection
/// paths from the requested output format.
fn json_path_formatter_config(
    query_format: detect::QueryFormat,
    output_format: OutputFormatKind,
    normalize_arrays: bool,
) -> fluree_db_api::FormatterConfig {
    match output_format {
        OutputFormatKind::TypedJson => fluree_db_api::FormatterConfig::typed_json(),
        _ => match query_format {
            detect::QueryFormat::Sparql => cli_sparql_json_config(),
            detect::QueryFormat::JsonLd => {
                let config = fluree_db_api::FormatterConfig::jsonld();
                if normalize_arrays {
                    config.with_normalize_arrays()
                } else {
                    config
                }
            }
        },
    }
}

/// Map the requested output format to the display format for a JSON-returning
/// path (graph-source / connection). Mirrors the local ledger path: JSON-LD has
/// no table renderer, so any non-typed format falls back to JSON for JSON-LD
/// queries. (NDJSON/CSV/TSV are rejected up front by the guardrails.)
fn json_path_display_format(
    query_format: detect::QueryFormat,
    output_format: OutputFormatKind,
) -> OutputFormatKind {
    match output_format {
        OutputFormatKind::TypedJson => OutputFormatKind::TypedJson,
        _ if query_format == detect::QueryFormat::JsonLd => OutputFormatKind::Json,
        _ => output_format,
    }
}

/// Render a formatted JSON result (graph-source or connection query) through the
/// shared output pipeline and print the standard footer, with the tracked
/// query's tally when there is one.
fn render_json_path_result(
    result_json: &serde_json::Value,
    query_format: detect::QueryFormat,
    output_format: OutputFormatKind,
    limit: Option<usize>,
    elapsed: std::time::Duration,
    tally: Option<(&Tally, (bool, bool, bool))>,
) -> CliResult<()> {
    let display_format = json_path_display_format(query_format, output_format);
    let output = output::format_result(result_json, display_format, query_format, limit)?;
    println!("{}", output.text);
    let suffix = tally.map_or_else(String::new, |(tally, metrics)| tally.suffix(metrics));
    print_footer_with(output.total_rows, limit, elapsed, &suffix);
    Ok(())
}

/// Execute a single-target query against a local Iceberg/R2RML graph source via
/// the R2RML-aware `graph().query()` builder — the same path the server uses for
/// `POST /query/<graph-source>`. Requires the `iceberg` feature.
///
/// Policy: a JSON-LD body carries the flags in its `opts`, which the builder
/// reads; SPARQL has no `opts`, so the settled policy (flags and `# PRAGMA`
/// lines together) is handed to the builder directly.
#[cfg(feature = "iceberg")]
#[allow(clippy::too_many_arguments)]
async fn run_graph_source_query(
    fluree: &fluree_db_api::Fluree,
    alias: &str,
    at: Option<&str>,
    query_format: detect::QueryFormat,
    content: &str,
    output_format: OutputFormatKind,
    normalize_arrays: bool,
    limit: Option<usize>,
    policy: &QueryPolicy<'_>,
    tracking: &TrackingFlags,
) -> CliResult<()> {
    let fmt = json_path_formatter_config(query_format, output_format, normalize_arrays);
    let spec = at
        .map(parse_time_spec)
        .transpose()?
        .unwrap_or(fluree_db_api::TimeSpec::Latest);
    let json_body = match query_format {
        detect::QueryFormat::Sparql => None,
        detect::QueryFormat::JsonLd => {
            let mut json: serde_json::Value = serde_json::from_str(content)?;
            policy.merge_into_json(&mut json)?;
            Some(json)
        }
    };
    let graph = fluree.graph_at(alias, spec);
    let builder = graph.query().format(fmt);
    let builder = match &json_body {
        Some(json) => builder.jsonld(json),
        None if policy.engaged() => builder
            .sparql(content)
            .policy_options(policy.effective.clone()),
        None => builder.sparql(content),
    };
    let timer = Instant::now();
    let (result_json, tally) = match tracking.as_options() {
        Some(opts) => {
            let response = builder
                .tracking(opts)
                .execute_tracked()
                .await
                .map_err(tracked_error)?;
            let (result, tally) = Tally::from_response(response);
            (result, Some(tally))
        }
        None => (builder.execute_formatted().await?, None),
    };
    let elapsed = timer.elapsed();
    render_json_path_result(
        &result_json,
        query_format,
        output_format,
        limit,
        elapsed,
        tally.as_ref().map(|t| (t, tracking.effective())),
    )
}

/// Without the `iceberg` feature the local R2RML/Iceberg engine isn't compiled,
/// so a graph-source single-target query can't run locally. Resolution still
/// succeeds (so the message is clear), but execution points the user at the fix.
#[cfg(not(feature = "iceberg"))]
#[allow(clippy::too_many_arguments)]
async fn run_graph_source_query(
    _fluree: &fluree_db_api::Fluree,
    alias: &str,
    _at: Option<&str>,
    _query_format: detect::QueryFormat,
    _content: &str,
    _output_format: OutputFormatKind,
    _normalize_arrays: bool,
    _limit: Option<usize>,
    _policy: &QueryPolicy<'_>,
    _tracking: &TrackingFlags,
) -> CliResult<()> {
    Err(CliError::Usage(format!(
        "'{alias}' is a graph source, but this `fluree` build lacks Iceberg/R2RML support.\n  \
         Rebuild with `--features iceberg`, or query it through a server with \
         `fluree query --remote <name> {alias}`."
    )))
}

/// Execute a query through the connection-scoped path: the dataset is selected
/// by the query body's own `FROM`/`from`, not by a ledger in the request path.
/// Local targets run `fluree.query_from()`; tracked/remote targets POST to the
/// connection root (`/query`). This is how a federated query reaches an
/// Iceberg/R2RML graph source, and how a query naming another ledger runs.
///
/// The policy flags and the tracking flags apply here as on every other route:
/// remotely as request headers (and JSON-LD body `opts`), locally through the
/// connection builder.
#[allow(clippy::too_many_arguments)]
async fn run_connection_query(
    target: context::QueryTarget,
    query_format: detect::QueryFormat,
    content: &str,
    output_format: OutputFormatKind,
    normalize_arrays: bool,
    at: Option<&str>,
    explain: bool,
    limit: Option<usize>,
    policy: &QueryPolicy<'_>,
    tracking: &TrackingFlags,
    dirs: &FlureeDir,
) -> CliResult<()> {
    // The connection path returns JSON and doesn't plumb time travel or explain.
    if at.is_some() {
        return Err(CliError::Usage(
            "`--at` is not supported on the connection/federated query path; encode time travel \
             in the FROM IRI (e.g. `FROM <ledger@t:1>`)"
                .to_string(),
        ));
    }
    if explain {
        return Err(CliError::Usage(
            "`--explain` is not supported on the connection/federated query path".to_string(),
        ));
    }
    if matches!(
        output_format,
        OutputFormatKind::Ndjson
            | OutputFormatKind::Csv
            | OutputFormatKind::Tsv
            | OutputFormatKind::Graph(_)
    ) {
        return Err(CliError::Usage(format!(
            "`--format {output_format}` is not supported on the connection/federated path; \
             use json, typed-json, or table"
        )));
    }

    let timer = Instant::now();
    let (result_json, tally) = match target {
        context::QueryTarget::Ledger(LedgerMode::Tracked {
            client,
            remote_name,
            ..
        }) => {
            // Headers carry the policy flags (and, on a JSON-LD body, `opts`);
            // the tracking headers ask the server for its tally envelope.
            let client = client.with_policy(policy.flags.clone());
            let tracking_headers = tracking.as_request_headers();
            let result = match query_format {
                detect::QueryFormat::Sparql => {
                    client
                        .query_connection_sparql_with_headers(content, &tracking_headers)
                        .await?
                }
                detect::QueryFormat::JsonLd => {
                    let json: serde_json::Value = serde_json::from_str(content)?;
                    client
                        .query_connection_jsonld_with_headers(&json, &tracking_headers)
                        .await?
                }
            };
            context::persist_refreshed_tokens(&client, &remote_name, dirs).await;
            if tracking.any() {
                let (result, tally) = Tally::from_envelope(result);
                (result, Some(tally))
            } else {
                (result, None)
            }
        }
        context::QueryTarget::Ledger(LedgerMode::Local { fluree, .. })
        | context::QueryTarget::GraphSource { fluree, .. }
        // Peer: local federation over the remote-backed Fluree — FROM
        // resolves remote aliases through its proxy nameservice.
        | context::QueryTarget::Peer { fluree, .. } => {
            connection_query_local(
                &fluree,
                query_format,
                content,
                output_format,
                normalize_arrays,
                policy,
                tracking,
            )
            .await?
        }
    };
    let elapsed = timer.elapsed();
    render_json_path_result(
        &result_json,
        query_format,
        output_format,
        limit,
        elapsed,
        tally.as_ref().map(|t| (t, tracking.effective())),
    )
}

/// Local connection query via `fluree.query_from()`. Under the `iceberg`
/// feature this resolves R2RML/Iceberg graph sources referenced by `FROM`;
/// without it, it still federates across native ledgers. Returns formatted JSON,
/// with the tally when tracking was asked for.
///
/// Policy reaches the builder the way the server's connection route hands it
/// over: a JSON-LD body names it in `opts`, and SPARQL, which has no `opts`,
/// takes the settled policy (flags and `# PRAGMA` lines together) as
/// connection options.
async fn connection_query_local(
    fluree: &fluree_db_api::Fluree,
    query_format: detect::QueryFormat,
    content: &str,
    output_format: OutputFormatKind,
    normalize_arrays: bool,
    policy: &QueryPolicy<'_>,
    tracking: &TrackingFlags,
) -> CliResult<(serde_json::Value, Option<Tally>)> {
    let fmt = json_path_formatter_config(query_format, output_format, normalize_arrays);
    let json_body = match query_format {
        detect::QueryFormat::Sparql => None,
        detect::QueryFormat::JsonLd => {
            let mut json: serde_json::Value = serde_json::from_str(content)?;
            policy.merge_into_json(&mut json)?;
            Some(json)
        }
    };
    let builder = fluree.query_from().format(fmt);
    let builder = match &json_body {
        Some(json) => builder.jsonld(json),
        None if policy.engaged() => builder
            .sparql(content)
            .connection_opts(policy.effective.clone()),
        None => builder.sparql(content),
    };
    if let Some(opts) = tracking.as_options() {
        let response = builder
            .tracking(opts)
            .execute_tracked()
            .await
            .map_err(tracked_error)?;
        let (result, tally) = Tally::from_response(response);
        return Ok((result, Some(tally)));
    }
    let (result, advisories) = builder.execute_formatted_with_advisories().await?;
    for advisory in advisories {
        eprintln!("warning: {}", advisory.message());
    }
    Ok((result, None))
}

#[cfg(test)]
mod tests {
    use super::{
        attach_time_suffix_preserving_fragment, cli_delimited_config, cli_sparql_json_config,
        format_tally_suffix, inject_sparql_from_before_where, json_path_display_format,
        json_path_formatter_config, parse_time_spec, pinned_remote_path,
        reject_graph_source_unsupported, route_query, server_predates_path_pins,
        time_spec_to_suffix, EndpointPath, Route,
    };
    use crate::detect::QueryFormat;
    use crate::output::OutputFormatKind;
    use fluree_db_api::{PolicyEnforcement, PolicyStats};

    const POLICY_ONLY: (bool, bool, bool) = (false, false, true);

    // ---- #1805: `--at` time-spec parsing -----------------------------------
    //
    // `parse_time_spec` had zero tests before this. It was an infallible
    // three-way heuristic — integer, then "contains `-` and `:`", then *every
    // other string* as a commit prefix — so `--at t:2` reached the resolver as
    // the literal `"t:2"` and died on "Commit prefix must be at least 6
    // characters, got 3". The grammar now lives in
    // `fluree_db_api::TimeSpec::parse_at`; these pin the CLI boundary.

    use fluree_db_api::TimeSpec;

    /// The CLI's own output grammar must be an input it accepts.
    ///
    /// `time_spec_to_suffix` renders the `@`-suffix the CLI puts on a ledger
    /// address; `parse_time_spec` reads what the user typed. This round trip
    /// would have caught #1805 at write time: the old parser turned
    /// `time_spec_to_suffix(AtT(2))` = `"@t:2"` back into
    /// `AtCommit("t:2")` — the exact string that showed up on the wire as
    /// `@commit:t:2`.
    #[test]
    fn time_spec_suffix_round_trips_through_parse() {
        let all = [
            TimeSpec::Latest,
            TimeSpec::AtT(2),
            TimeSpec::AtT(0),
            TimeSpec::AtTime("2024-01-15T10:30:00Z".to_string()),
            TimeSpec::AtRecorded("2024-01-15T10:30:00Z".to_string()),
            TimeSpec::AtCommit("abc123def".to_string()),
            TimeSpec::AtSnapshot(5_648_190_075_564_901_028),
        ];
        for spec in all {
            let suffix = time_spec_to_suffix(&spec);
            let bare = suffix
                .strip_prefix('@')
                .unwrap_or_else(|| panic!("suffix {suffix:?} must start with '@'"));
            assert_eq!(
                parse_time_spec(bare).unwrap(),
                spec,
                "round trip failed for {spec:?} via {suffix:?}"
            );
        }
    }

    /// The wire spelling of a timestamp stays `@iso:` (see `time_spec_to_suffix`):
    /// a newer CLI must keep working against a server that predates `@time:`.
    #[test]
    fn timestamp_renders_with_the_universally_accepted_tag() {
        assert_eq!(
            time_spec_to_suffix(&TimeSpec::AtTime("2024-01-15T10:30:00Z".to_string())),
            "@iso:2024-01-15T10:30:00Z"
        );
    }

    /// Both spellings of every shared form must reach the same `TimeSpec`.
    #[test]
    fn tagged_and_bare_spellings_agree() {
        assert_eq!(
            parse_time_spec("t:2").unwrap(),
            parse_time_spec("2").unwrap()
        );
        assert_eq!(
            parse_time_spec("t:latest").unwrap(),
            parse_time_spec("latest").unwrap()
        );
        assert_eq!(
            parse_time_spec("iso:2024-01-15T10:30:00Z").unwrap(),
            parse_time_spec("2024-01-15T10:30:00Z").unwrap()
        );
        assert_eq!(
            parse_time_spec("commit:abc123def").unwrap(),
            parse_time_spec("abc123def").unwrap()
        );
    }

    /// `recorded:` is the axis the write side could already emit
    /// (`time_spec_to_suffix` renders `@recorded:`) but no CLI input could
    /// produce — `--at recorded:<ts>` hit the catch-all and became a commit
    /// prefix. Pinned separately because it is the one spelling with no
    /// pre-#1805 spelling at all.
    #[test]
    fn recorded_axis_is_reachable_from_the_cli() {
        assert_eq!(
            parse_time_spec("recorded:2024-01-15T10:30:00Z").unwrap(),
            TimeSpec::AtRecorded("2024-01-15T10:30:00Z".to_string())
        );
    }

    /// A malformed tagged spec is a usage error naming the accepted spellings,
    /// not a silent reinterpretation as a commit prefix.
    #[test]
    fn malformed_tagged_spec_is_a_usage_error_that_names_the_flag() {
        let err = parse_time_spec("t:abc").unwrap_err().to_string();
        assert!(err.contains("--at"), "error must name the flag: {err}");
        assert!(
            err.contains("Accepted: t:<N>"),
            "error must list the accepted spellings: {err}"
        );

        // `fluree history` spells the same grammar differently.
        let err = super::super::query::parse_time_spec_for("--from/--to", "t:abc")
            .unwrap_err()
            .to_string();
        assert!(err.contains("--from/--to"), "got: {err}");
    }

    #[test]
    fn policy_footer_reports_counts_when_policies_ran() {
        let stats = std::collections::HashMap::from([(
            "ex:pol".to_string(),
            PolicyStats {
                executed: 10,
                allowed: 8,
            },
        )]);
        assert_eq!(
            format_tally_suffix(None, None, Some(&stats), None, POLICY_ONLY),
            ", policy 8/10"
        );
    }

    /// The case that used to print nothing: enforcement was active but no
    /// policy executed, so the counts are empty.
    #[test]
    fn policy_footer_reports_enforcement_when_no_policy_ran() {
        let empty = std::collections::HashMap::new();
        let deny_all = PolicyEnforcement {
            enforced: true,
            denies_all_data: true,
            unevaluable_policies: Vec::new(),
            undecidable_class_maps: Vec::new(),
        };
        assert_eq!(
            format_tally_suffix(None, None, Some(&empty), Some(&deny_all), POLICY_ONLY),
            ", policy enforced (grants no data)"
        );

        let some_grants = PolicyEnforcement {
            enforced: true,
            denies_all_data: false,
            unevaluable_policies: Vec::new(),
            undecidable_class_maps: Vec::new(),
        };
        assert_eq!(
            format_tally_suffix(None, None, Some(&empty), Some(&some_grants), POLICY_ONLY),
            ", policy enforced (none ran)"
        );
    }

    /// An unenforced request has nothing to report, and must not gain a footer.
    #[test]
    fn policy_footer_silent_when_unenforced() {
        let empty = std::collections::HashMap::new();
        assert_eq!(
            format_tally_suffix(None, None, Some(&empty), None, POLICY_ONLY),
            ""
        );
    }

    /// #1466: the CLI renders SPARQL results with CURIEs, opting out of the
    /// W3C absolute-IRI profile the API/HTTP surfaces use (#45). Pinned here so
    /// the deviation cannot be lost to a default change.
    #[test]
    fn cli_display_configs_compact_iris() {
        assert!(!cli_sparql_json_config().absolute_iris);
        for fmt in [OutputFormatKind::Csv, OutputFormatKind::Tsv] {
            assert!(!cli_delimited_config(fmt).absolute_iris, "{fmt}");
        }
        // ...including the graph-source / connection path, which builds its
        // config separately.
        assert!(
            !json_path_formatter_config(QueryFormat::Sparql, OutputFormatKind::Json, false)
                .absolute_iris
        );
        // The W3C constructors themselves are unchanged (absolute).
        assert!(fluree_db_api::FormatterConfig::sparql_json().absolute_iris);
    }

    #[test]
    fn attach_time_suffix_preserves_fragment() {
        assert_eq!(
            attach_time_suffix_preserving_fragment("myledger:main#txn-meta", "@t:1"),
            "myledger:main@t:1#txn-meta"
        );
        assert_eq!(
            attach_time_suffix_preserving_fragment("myledger:main", "@t:1"),
            "myledger:main@t:1"
        );
    }

    #[test]
    fn inject_sparql_from_before_where_inserts_once() {
        let q = "SELECT * WHERE { ?s ?p ?o }";
        let out = inject_sparql_from_before_where(q, "myledger:main@t:1").unwrap();
        assert_eq!(out, "SELECT * FROM <myledger:main@t:1> WHERE { ?s ?p ?o }");
    }

    fn needs(
        format: QueryFormat,
        content: &str,
        endpoint: &str,
        path: EndpointPath,
        graphs: Option<&[&str]>,
    ) -> bool {
        route(format, content, endpoint, path, graphs).unwrap() != Route::Endpoint
    }

    fn route(
        format: QueryFormat,
        content: &str,
        endpoint: &str,
        path: EndpointPath,
        graphs: Option<&[&str]>,
    ) -> crate::error::CliResult<Route> {
        let lookup = |iri: &str| {
            graphs?
                .iter()
                .position(|g| *g == iri)
                .map(|i| fluree_db_core::GraphId::try_from(i + 3).unwrap())
        };
        let lookup: fluree_db_api::GraphLookup<'_> = &lookup;
        route_query(format, content, endpoint, path, graphs.map(|_| lookup))
    }

    /// #1972: the local router resolves the body's references in the
    /// endpoint's ledger before choosing a path. The view path keeps what it
    /// reads (its own ledger in any spelling, its graphs); another branch or
    /// ledger, a pin, and every JSON-LD source other than the whole ledger go
    /// to the connection path, which reads them.
    #[test]
    fn local_routing_resolves_the_body_in_the_endpoints_ledger() {
        let graphs: &[&str] = &["http://ex.org/g", "urn:x"];
        let local = |format, content: &str| {
            needs(
                format,
                content,
                "mydb:main",
                EndpointPath::LocalView,
                Some(graphs),
            )
        };
        for q in [
            "SELECT ?s WHERE { ?s ?p ?o }",
            "SELECT ?s FROM <mydb:main> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM <mydb> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM <urn:fluree:mydb:main#config> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM <mydb:main#config> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM <http://ex.org/g> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM NAMED <http://ex.org/g> WHERE { GRAPH ?g { ?s ?p ?o } }",
            "SELECT ?s FROM <mydb:main> FROM NAMED <urn:ex:doc:1> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM NAMED <urn:x> WHERE { GRAPH ?g { ?s ?p ?o } }",
        ] {
            assert!(!local(QueryFormat::Sparql, q), "view path: {q}");
        }
        for q in [
            "SELECT ?s FROM <mydb:feature-x> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM <warehouse-orders:main> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM <mydb:main@t:1> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM NAMED <other:main> WHERE { GRAPH ?g { ?s ?p ?o } }",
        ] {
            assert!(local(QueryFormat::Sparql, q), "connection: {q}");
        }

        for body in [
            r#"{"select":["?s"],"where":{"@id":"?s"}}"#,
            r#"{"from":"mydb","select":["?s"]}"#,
            r#"{"from":"mydb:main","select":["?s"]}"#,
            r#"{"from":"urn:fluree:mydb:main","select":["?s"]}"#,
            r#"{"from":{"@id":"mydb:main"},"select":["?s"]}"#,
        ] {
            assert!(!local(QueryFormat::JsonLd, body), "view path: {body}");
        }
        for body in [
            r#"{"from":"mydb:main#http://ex.org/g","select":["?s"]}"#,
            r#"{"from":"mydb:main#config","select":["?s"]}"#,
            r#"{"from":{"@id":"mydb:main","graph":"http://ex.org/g"},"select":["?s"]}"#,
            r#"{"from":{"@id":"nope:main"},"select":["?s"]}"#,
            r#"{"from":"mydb:feature-x","select":["?s"]}"#,
            r#"{"from":"mydb@t:1","select":["?s"]}"#,
            r#"{"from":["mydb","warehouse-orders:main"],"select":["?s"]}"#,
            r#"{"fromNamed":["http://ex.org/g"],"select":["?s"]}"#,
            r#"{"from":"mydb","to":"mydb@t:2","select":["?s"]}"#,
        ] {
            assert!(local(QueryFormat::JsonLd, body), "connection: {body}");
        }
    }

    /// The local router reads a JSON-LD body as the engine's parser does
    /// (`opts` first) and hands the connection path the body its ledger
    /// resolved, so a graph of that ledger arrives named as that ledger's
    /// graph rather than as a keyword or IRI the connection cannot place.
    #[test]
    fn local_routing_hands_the_connection_the_resolved_body() {
        let graphs: &[&str] = &["http://ex.org/g"];
        let local = |body: &str| {
            route(
                QueryFormat::JsonLd,
                body,
                "mydb:main",
                EndpointPath::LocalView,
                Some(graphs),
            )
        };
        for (body, from) in [
            (
                r#"{"from":"config","select":["?s"]}"#,
                serde_json::json!({"@id": "mydb:main", "graph": "config"}),
            ),
            (
                r#"{"from":"http://ex.org/g","select":["?s"]}"#,
                serde_json::json!({"@id": "mydb:main", "graph": "http://ex.org/g"}),
            ),
        ] {
            let Route::Connection(Some(rewritten)) = local(body).unwrap() else {
                panic!("not sent to the connection resolved: {body}");
            };
            let rewritten: serde_json::Value = serde_json::from_str(&rewritten).unwrap();
            assert_eq!(rewritten["from"], from, "{body}");
        }
        // `opts.from` is the source the parser reads: a pinned one leaves the
        // view even under a whole-ledger top-level `from`...
        assert_ne!(
            local(r#"{"from":"mydb","opts":{"from":"mydb@t:1"},"select":["?s"]}"#).unwrap(),
            Route::Endpoint
        );
        // ...and a whole-ledger one keeps it there.
        assert_eq!(
            local(r#"{"opts":{"from":"mydb"},"select":["?s"]}"#).unwrap(),
            Route::Endpoint
        );
        // A graph of the ledger cannot take a graph of its own: refused here.
        assert!(local(r#"{"from":{"@id":"config","graph":"http://ex.org/g"}}"#).is_err());
    }

    /// A remote ledger route resolves a reference against its own graph
    /// registry, so only a reference that names another ledger leaves it.
    /// The CLI holds no registry for a remote ledger, so text that reads both
    /// as a graph IRI and as another ledger's address (`other:main`,
    /// `urn:x`) is that address, as on a surface with no target, and leaves
    /// too: kept on the route, `other:main` was a 400 "Ledger mismatch". A
    /// graph with such a name stays on the route named through the ledger
    /// (`mydb:main#urn:x`).
    #[test]
    fn remote_routing_sends_only_another_ledger_to_the_connection() {
        let remote =
            |format, content: &str| needs(format, content, "mydb", EndpointPath::LedgerRoute, None);
        for q in [
            "SELECT ?s FROM <mydb:main#config> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM <mydb:main@t:1> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM <http://ex.org/g> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM NAMED <mydb:main#urn:x> WHERE { GRAPH ?g { ?s ?p ?o } }",
        ] {
            assert!(!remote(QueryFormat::Sparql, q), "ledger route: {q}");
        }
        for from in [
            "warehouse-orders",
            "other@t:1",
            "other:main",
            "other:main@t:1",
            "urn:fluree:other:main",
            "other:main#config",
            "other:main#http://ex.org/g",
            "mydb:feature-x",
            "mydb:feature-x@t:1",
            "urn:x",
        ] {
            for q in [
                format!("SELECT ?s FROM <{from}> WHERE {{ ?s ?p ?o }}"),
                format!("SELECT ?s FROM NAMED <{from}> WHERE {{ GRAPH ?g {{ ?s ?p ?o }} }}"),
            ] {
                assert!(remote(QueryFormat::Sparql, &q), "connection: {q}");
            }
            for body in [
                serde_json::json!({"from": from, "select": ["?s"]}),
                serde_json::json!({"from": {"@id": from}, "select": ["?s"]}),
                serde_json::json!({"from": ["mydb", from], "select": ["?s"]}),
                serde_json::json!({"fromNamed": [from], "select": ["?s"]}),
            ] {
                assert!(
                    remote(QueryFormat::JsonLd, &body.to_string()),
                    "connection: {body}"
                );
            }
        }
        for body in [
            r#"{"from":"mydb:main#config","select":["?s"]}"#,
            r#"{"from":"mydb","select":["?s"]}"#,
            r#"{"from":"urn:fluree:mydb:main","select":["?s"]}"#,
            r#"{"fromNamed":["mydb:main#urn:x"],"select":["?s"]}"#,
        ] {
            assert!(!remote(QueryFormat::JsonLd, body), "ledger route: {body}");
        }
    }

    /// `--remote --at` pins the ledger path, as every `--at` spelling; an
    /// alias that names a graph keeps the older rewrite (a pin cannot ride with
    /// a `#graph` in a path).
    #[test]
    fn remote_at_pins_the_ledger_path() {
        assert_eq!(
            pinned_remote_path("mydb:main", "t:5").unwrap().as_deref(),
            Some("mydb:main@t:5")
        );
        assert_eq!(
            pinned_remote_path("mydb", "5").unwrap().as_deref(),
            Some("mydb@t:5")
        );
        assert_eq!(
            pinned_remote_path("mydb:main", "2024-01-15T10:30:00Z")
                .unwrap()
                .as_deref(),
            Some("mydb:main@iso:2024-01-15T10:30:00Z")
        );
        assert!(pinned_remote_path("mydb:main#txn-meta", "t:5")
            .unwrap()
            .is_none());
        assert!(pinned_remote_path("mydb:main", "t:x").is_err());
    }

    /// Only a server that predates path pins (it refuses the pinned path as a
    /// ledger id) falls back to the older rewrite; any other error stands.
    #[test]
    fn only_a_server_without_path_pins_falls_back() {
        use crate::remote_client::RemoteLedgerError;
        let path = "mydb:main@t:5";
        // What v4.1 and v4.2.1 answer, verbatim: a 500.
        assert!(server_predates_path_pins(
            &RemoteLedgerError::ServerError(
                "Ledger error: Nameservice error: Invalid ID format: Invalid ledger ID format \
                 'mydb:main@t:5': expected 'name' or 'name:branch'"
                    .to_string()
            ),
            path
        ));
        // The ledger id parser's own wording, as a 400.
        assert!(server_predates_path_pins(
            &RemoteLedgerError::BadRequest(
                "Invalid ledger id 'mydb:main@t:5': branch cannot contain '@'".to_string()
            ),
            path
        ));
        // Anything else stands: another id, another error, another status.
        assert!(!server_predates_path_pins(
            &RemoteLedgerError::BadRequest(
                "Invalid ledger id 'other:main@t:5': branch cannot contain '@'".to_string()
            ),
            path
        ));
        assert!(!server_predates_path_pins(
            &RemoteLedgerError::BadRequest(
                "Invalid time pin in ledger path 'mydb:main@t:5': no such t".to_string()
            ),
            path
        ));
        assert!(!server_predates_path_pins(
            &RemoteLedgerError::ServerError("storage unavailable".to_string()),
            path
        ));
        assert!(!server_predates_path_pins(
            &RemoteLedgerError::Forbidden(String::new()),
            path
        ));
    }

    #[test]
    fn graph_source_guardrails_reject_unsupported_flags() {
        assert!(reject_graph_source_unsupported(true, OutputFormatKind::Table).is_err());
        assert!(reject_graph_source_unsupported(false, OutputFormatKind::Ndjson).is_err());
        assert!(reject_graph_source_unsupported(false, OutputFormatKind::Csv).is_err());
        assert!(reject_graph_source_unsupported(false, OutputFormatKind::Tsv).is_err());
        // Supported combinations pass.
        assert!(reject_graph_source_unsupported(false, OutputFormatKind::Json).is_ok());
        assert!(reject_graph_source_unsupported(false, OutputFormatKind::Table).is_ok());
        assert!(reject_graph_source_unsupported(false, OutputFormatKind::TypedJson).is_ok());
    }

    #[test]
    fn json_display_format_falls_back_for_jsonld() {
        // SPARQL keeps its requested format.
        assert_eq!(
            json_path_display_format(QueryFormat::Sparql, OutputFormatKind::Table),
            OutputFormatKind::Table
        );
        // JSON-LD has no table renderer → JSON.
        assert_eq!(
            json_path_display_format(QueryFormat::JsonLd, OutputFormatKind::Table),
            OutputFormatKind::Json
        );
        // typed-json is preserved on both.
        assert_eq!(
            json_path_display_format(QueryFormat::JsonLd, OutputFormatKind::TypedJson),
            OutputFormatKind::TypedJson
        );
    }

    /// A query engages a request policy locally exactly when a server's routes
    /// would: on `GovernanceOptions::has_any_policy_inputs`. An empty
    /// `policy-values` map and a null `policy` select nothing there, so they
    /// must not wrap the local view in a request policy either.
    #[test]
    fn a_query_engages_a_policy_as_a_server_would() {
        use crate::cli::RequestPolicy;
        let settle = |flags: &RequestPolicy, body: &str| {
            super::QueryPolicy::settle(flags, false, QueryFormat::JsonLd, body)
                .expect("settles")
                .engaged()
        };
        let none = RequestPolicy::default();
        for (body, engaged) in [
            (r#"{"select":["?s"],"where":{"@id":"?s"}}"#, false),
            (r#"{"opts":{"policy-values":{}}}"#, false),
            (r#"{"opts":{"default-allow":false}}"#, true),
            (r#"{"opts":{"policy-values":{"?$d":"x"}}}"#, true),
            (r#"{"opts":{"policy-class":[]}}"#, true),
        ] {
            assert_eq!(settle(&none, body), engaged, "{body}");
        }

        let flags = |args: &[&str]| {
            use clap::Parser;
            #[derive(Parser)]
            struct Flags {
                #[command(flatten)]
                policy: crate::cli::PolicyArgs,
            }
            Flags::try_parse_from(std::iter::once("fluree").chain(args.iter().copied()))
                .expect("parses")
                .policy
                .resolve()
                .expect("resolves")
        };
        assert!(!settle(&flags(&["--policy", "null"]), "{}"));
        assert!(!settle(&flags(&["--policy-values", "{}"]), "{}"));
        assert!(settle(&flags(&["--no-default-allow"]), "{}"));
    }
}
