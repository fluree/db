use clap::{Args, Parser, Subcommand, ValueEnum};
use std::net::SocketAddr;
use std::path::PathBuf;

/// Policy enforcement flags shared by query and transaction subcommands.
///
/// Use these to test that policies stored in the ledger behave as configured,
/// or to test ad-hoc policies (`--policy` / `--policy-file`) that haven't been
/// persisted yet. Works against local and remote ledgers — see
/// `docs/security/policy-in-queries.md` for the full reference and the
/// remote impersonation rules.
#[derive(Args, Debug, Clone, Default)]
pub struct PolicyArgs {
    /// Execute as this identity (IRI). Resolves applicable policies via
    /// `f:policyClass` on the identity subject in the ledger.
    #[arg(long = "as", value_name = "IRI")]
    pub identity: Option<String>,

    /// Apply policies of the given class IRI. Repeatable. Narrows the active
    /// policy set to the intersection of the identity's policies and these
    /// classes, or (without `--as`) applies these classes directly.
    #[arg(long = "policy-class", value_name = "IRI")]
    pub policy_class: Vec<String>,

    /// Inline JSON-LD policy document(s) to apply for this request only.
    /// Useful for testing rules before persisting them to the ledger.
    /// Mutually exclusive with `--policy-file`. Pass a JSON object or array.
    #[arg(long = "policy", value_name = "JSON", conflicts_with = "policy_file")]
    pub policy: Option<String>,

    /// Read inline JSON-LD policy from a file (alternative to `--policy`).
    /// Same semantics — applied for this request only.
    #[arg(long = "policy-file", value_name = "PATH", conflicts_with = "policy")]
    pub policy_file: Option<PathBuf>,

    /// Bind variables for parameterized policies (e.g. `?$dept`). Pass a JSON
    /// object: `--policy-values '{"?$dept":"engineering"}'`. Variable keys
    /// must start with `?$`. Mutually exclusive with `--policy-values-file`.
    #[arg(
        long = "policy-values",
        value_name = "JSON",
        conflicts_with = "policy_values_file"
    )]
    pub policy_values: Option<String>,

    /// Read policy variable bindings from a JSON file (alternative to
    /// `--policy-values`).
    #[arg(
        long = "policy-values-file",
        value_name = "PATH",
        conflicts_with = "policy_values"
    )]
    pub policy_values_file: Option<PathBuf>,

    /// Allow access when no matching policy rules exist for the requested
    /// operation. When neither this nor `--no-default-allow` is given, the
    /// ledger's configured `f:defaultAllow` governs.
    #[arg(long = "default-allow", conflicts_with = "no_default_allow")]
    pub default_allow: bool,

    /// Deny access when no matching policy rules exist, overriding any
    /// `f:defaultAllow` the ledger config sets. The explicit fail-closed
    /// counterpart to `--default-allow`.
    #[arg(long = "no-default-allow")]
    pub no_default_allow: bool,
}

impl PolicyArgs {
    /// Read and parse the flags, once.
    ///
    /// `--policy-file` and `--policy-values-file` are read, and the JSON flags
    /// parsed, here and nowhere else. A command resolves its flags before it
    /// picks a route, and every route consumes the [`RequestPolicy`] this
    /// returns, so a flag that cannot be read or parsed fails the command on
    /// every route alike. (The remote transport used to parse them per request
    /// and skip what failed, so a malformed `--policy` was dropped there.)
    pub fn resolve(&self) -> Result<RequestPolicy, String> {
        Ok(RequestPolicy {
            options: fluree_db_api::GovernanceOptions {
                identity: self.identity.clone(),
                policy_class: if self.policy_class.is_empty() {
                    None
                } else {
                    Some(self.policy_class.clone())
                },
                policy: self.resolve_policy()?,
                policy_values: self.resolve_policy_values()?,
                // The CLI has no auth layer, so there is no verified identity to
                // carry: `f:IdentityRestricted` override control always denies CLI
                // requests.
                server_identity: None,
                // Neither flag stays unset so the ledger's `f:defaultAllow` can
                // apply; `--no-default-allow` is the explicit fail-closed spelling.
                default_allow: self.default_allow_opt(),
            },
        })
    }

    /// The tri-state the two flags encode: `--default-allow` → `Some(true)`,
    /// `--no-default-allow` → `Some(false)`, neither → `None` (defer to the
    /// ledger's `f:defaultAllow`). Clap rejects both at once.
    pub fn default_allow_opt(&self) -> Option<bool> {
        match (self.default_allow, self.no_default_allow) {
            (true, _) => Some(true),
            (_, true) => Some(false),
            _ => None,
        }
    }

    /// Resolve `--policy` / `--policy-file` into a parsed JSON value, returning
    /// `None` when neither is set.
    fn resolve_policy(&self) -> Result<Option<serde_json::Value>, String> {
        if let Some(s) = &self.policy {
            return serde_json::from_str(s)
                .map(Some)
                .map_err(|e| format!("--policy is not valid JSON: {e}"));
        }
        if let Some(p) = &self.policy_file {
            let bytes = std::fs::read(p)
                .map_err(|e| format!("could not read --policy-file '{}': {e}", p.display()))?;
            return serde_json::from_slice(&bytes).map(Some).map_err(|e| {
                format!(
                    "--policy-file '{}' did not contain valid JSON: {e}",
                    p.display()
                )
            });
        }
        Ok(None)
    }

    /// Resolve `--policy-values` / `--policy-values-file` into a parsed JSON
    /// object, returning `None` when neither is set. Errors when the value is
    /// present but not a JSON object.
    fn resolve_policy_values(
        &self,
    ) -> Result<Option<std::collections::HashMap<String, serde_json::Value>>, String> {
        let raw = if let Some(s) = &self.policy_values {
            Some(
                serde_json::from_str::<serde_json::Value>(s)
                    .map_err(|e| format!("--policy-values is not valid JSON: {e}"))?,
            )
        } else if let Some(p) = &self.policy_values_file {
            let bytes = std::fs::read(p).map_err(|e| {
                format!("could not read --policy-values-file '{}': {e}", p.display())
            })?;
            Some(
                serde_json::from_slice::<serde_json::Value>(&bytes).map_err(|e| {
                    format!(
                        "--policy-values-file '{}' did not contain valid JSON: {e}",
                        p.display()
                    )
                })?,
            )
        } else {
            None
        };
        match raw {
            None => Ok(None),
            Some(serde_json::Value::Object(obj)) => Ok(Some(obj.into_iter().collect())),
            Some(_) => Err(
                "--policy-values must be a JSON object (e.g. '{\"?$dept\":\"eng\"}')".to_string(),
            ),
        }
    }
}

/// A command's policy flags, read and parsed ([`PolicyArgs::resolve`]).
///
/// This is the one value every route consumes: the local paths build the
/// engine's policy from [`Self::to_options`], and the remote transport sends
/// [`Self::headers`] and, for JSON-LD bodies, the same fields in `opts`. A
/// route that runs a query or a write with the user's flags takes one of these;
/// there is no second parse that could fail differently on another route.
#[derive(Debug, Clone, Default)]
pub struct RequestPolicy {
    options: fluree_db_api::GovernanceOptions,
}

/// A policy option a flag can set.
#[derive(Debug, Clone, Copy)]
enum PolicyOption {
    Identity,
    PolicyClass,
    Policy,
    PolicyValues,
    DefaultAllow,
}

impl PolicyOption {
    const ALL: [Self; 5] = [
        Self::Identity,
        Self::PolicyClass,
        Self::Policy,
        Self::PolicyValues,
        Self::DefaultAllow,
    ];

    /// The `opts` keys that spell this option, the one the CLI writes first
    /// (the spellings `GovernanceOptions::from_json` reads).
    fn keys(self) -> &'static [&'static str] {
        match self {
            Self::Identity => &["identity"],
            Self::PolicyClass => &["policy-class", "policy_class", "policyClass"],
            Self::Policy => &["policy"],
            Self::PolicyValues => &["policy-values", "policy_values", "policyValues"],
            Self::DefaultAllow => &["default-allow", "default_allow", "defaultAllow"],
        }
    }

    fn key(self) -> &'static str {
        self.keys()[0]
    }
}

impl RequestPolicy {
    /// These flags with a compact IRI in `--as` or `--policy-class` expanded
    /// by the prefixes `fluree prefix` stores, as other commands expand one.
    ///
    /// Before any route or comparison reads them: [`Self::reconcile`] compares
    /// IRIs, so a flag still written compactly would disagree with a request
    /// that names the same class in full.
    pub fn with_stored_prefixes(mut self, data_dir: &std::path::Path) -> Self {
        let expand = |iri: &mut String| *iri = crate::config::expand_iri(data_dir, iri);
        self.options.identity.iter_mut().for_each(expand);
        self.options
            .policy_class
            .iter_mut()
            .flatten()
            .for_each(expand);
        self
    }

    /// Whether any policy flag was given. Then the transport carries the flags
    /// and they are checked against what the request names for itself. Whether
    /// they engage a request policy is a separate question, [`Self::engages`].
    pub fn is_set(&self) -> bool {
        PolicyOption::ALL
            .into_iter()
            .any(|option| self.names(option))
    }

    /// Whether the flags engage a request policy: the test every server route
    /// and the API builders apply, so a local route and a server agree on it.
    pub fn engages(&self) -> bool {
        self.options.has_any_policy_inputs()
    }

    /// Whether a flag sets `option`.
    fn names(&self, option: PolicyOption) -> bool {
        let o = &self.options;
        match option {
            PolicyOption::Identity => o.identity.is_some(),
            PolicyOption::PolicyClass => o.policy_class.is_some(),
            PolicyOption::Policy => o.policy.is_some(),
            PolicyOption::PolicyValues => o.policy_values.is_some(),
            PolicyOption::DefaultAllow => o.default_allow.is_some(),
        }
    }

    /// The flag that sets `option`, with its value, as an error names it.
    fn flag(&self, option: PolicyOption) -> String {
        let json = |v: &serde_json::Value| v.to_string();
        match option {
            PolicyOption::Identity => {
                format!("--as {}", json(&self.identity().unwrap_or_default().into()))
            }
            PolicyOption::PolicyClass => {
                format!("--policy-class {}", json(&self.policy_class().into()))
            }
            PolicyOption::Policy => format!(
                "--policy/--policy-file {}",
                json(self.policy().unwrap_or(&serde_json::Value::Null))
            ),
            PolicyOption::PolicyValues => format!(
                "--policy-values/--policy-values-file {}",
                json(&serde_json::Value::Object(
                    self.policy_values_object().unwrap_or_default()
                ))
            ),
            PolicyOption::DefaultAllow => match self.default_allow() {
                Some(false) => "--no-default-allow".to_string(),
                _ => "--default-allow".to_string(),
            },
        }
    }

    /// [`Self::reconcile`] with the options a JSON-LD body names in its own
    /// `opts`; `what` names the body in errors ("the query").
    pub fn reconcile_jsonld(
        &self,
        body: &serde_json::Value,
        what: &str,
    ) -> Result<fluree_db_api::GovernanceOptions, String> {
        let origin = PolicyOrigin::Opts(what);
        self.refuse_nulls(body.get("opts"), origin)?;
        let own = fluree_db_api::GovernanceOptions::from_json(body)
            .map_err(|e| format!("{what}'s opts: {e}"))?;
        self.reconcile(&own, origin)
    }

    /// Refuse a request's `opts` that is null, or that is null for an option a
    /// flag sets (under any spelling): a null is a disagreement too.
    ///
    /// [`Self::reconcile`] cannot see one, because `GovernanceOptions::from_json`
    /// reads a null as unset. It is not unset where a request is layered: a
    /// multi-query's dispatcher lays a sub-query's `opts`, and then its body's,
    /// over the envelope's, key by key, and the flags are in the envelope's, so
    /// a null replaced the flag, and a null `opts` replaced every flag. A server
    /// likewise reads its headers into a body's `opts` only when that is an
    /// object, so a null `opts` dropped the flags a remote command sent.
    fn refuse_nulls(
        &self,
        opts: Option<&serde_json::Value>,
        origin: PolicyOrigin<'_>,
    ) -> Result<(), String> {
        match opts {
            Some(serde_json::Value::Null) => {
                match PolicyOption::ALL.into_iter().find(|o| self.names(*o)) {
                    Some(option) => Err(format!(
                        "{} disagrees with {}, which is null; give each policy \
                         option once, as a flag or in the request",
                        self.flag(option),
                        origin.describe_opts()
                    )),
                    None => Ok(()),
                }
            }
            Some(serde_json::Value::Object(opts)) => self.refuse_null_options(opts, origin),
            // Not an object: `from_json` refuses it.
            _ => Ok(()),
        }
    }

    /// [`Self::refuse_nulls`] for an `opts` object.
    fn refuse_null_options(
        &self,
        opts: &serde_json::Map<String, serde_json::Value>,
        origin: PolicyOrigin<'_>,
    ) -> Result<(), String> {
        for option in PolicyOption::ALL.into_iter().filter(|o| self.names(*o)) {
            let nulled = option
                .keys()
                .iter()
                .find(|key| opts.get(**key).is_some_and(serde_json::Value::is_null));
            if let Some(key) = nulled {
                return Err(format!(
                    "{} disagrees with {} null; give this option once, as a flag \
                     or in the request",
                    self.flag(option),
                    origin.describe(key)
                ));
            }
        }
        Ok(())
    }

    /// [`Self::reconcile`] with the options a SPARQL request names in its own
    /// `# PRAGMA` lines; `what` names the request in errors ("the query").
    pub fn reconcile_sparql(
        &self,
        sparql: &str,
        what: &str,
    ) -> Result<fluree_db_api::GovernanceOptions, String> {
        self.reconcile(
            &fluree_db_api::GovernanceOptions::from_sparql(sparql),
            PolicyOrigin::Pragma(what),
        )
    }

    /// The flags as the `GovernanceOptions` the fluree-db-api takes.
    pub fn to_options(&self) -> fluree_db_api::GovernanceOptions {
        self.options.clone()
    }

    /// `--as`.
    pub fn identity(&self) -> Option<&str> {
        self.options.identity.as_deref()
    }

    /// Every `--policy-class`, in the order given.
    pub fn policy_class(&self) -> &[String] {
        self.options.policy_class.as_deref().unwrap_or_default()
    }

    /// `--policy` / `--policy-file`, parsed.
    pub fn policy(&self) -> Option<&serde_json::Value> {
        self.options.policy.as_ref()
    }

    /// `--policy-values` / `--policy-values-file`, parsed, as a JSON object.
    pub fn policy_values_object(&self) -> Option<serde_json::Map<String, serde_json::Value>> {
        self.options
            .policy_values
            .as_ref()
            .map(|values| values.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
    }

    /// `--default-allow` / `--no-default-allow` as a tri-state.
    pub fn default_allow(&self) -> Option<bool> {
        self.options.default_allow
    }

    /// The HTTP headers that carry the flags to a server.
    ///
    /// Empty when no flag is set. The server accepts:
    ///
    /// - `fluree-identity` — the identity IRI to execute as
    /// - `fluree-policy-class` — repeated for each policy class IRI (the server
    ///   accumulates all instances; comma-separated values within a single
    ///   header are also accepted)
    /// - `fluree-policy` / `fluree-policy-values` — compact JSON
    /// - `fluree-default-allow` — `"true"` or `"false"`
    pub fn headers(&self) -> Vec<(&'static str, String)> {
        let mut headers = Vec::new();
        if let Some(id) = self.identity() {
            headers.push(("fluree-identity", id.to_string()));
        }
        for pc in self.policy_class() {
            headers.push(("fluree-policy-class", pc.clone()));
        }
        if let Some(p) = self.policy() {
            headers.push(("fluree-policy", p.to_string()));
        }
        if let Some(values) = self.policy_values_object() {
            headers.push((
                "fluree-policy-values",
                serde_json::Value::Object(values).to_string(),
            ));
        }
        // Explicit `false` must travel too: the header is tri-state server-side,
        // so omitting it would let the ledger's `f:defaultAllow` apply instead of
        // the fail-closed posture `--no-default-allow` asked for.
        if let Some(default_allow) = self.default_allow() {
            headers.push(("fluree-default-allow", default_allow.to_string()));
        }
        headers
    }

    /// The policy a request runs under: these flags together with the policy
    /// options the request names for itself (`own`, read from a JSON-LD body's
    /// `opts` or a SPARQL request's `# PRAGMA` lines).
    ///
    /// Where a flag and the request name the same option with different values,
    /// this refuses with an error naming both: neither may silently replace the
    /// other. Where they agree, or only one of them names an option, that value
    /// applies. Every route, local or remote, runs this before it executes, so
    /// a request means the same thing wherever it runs.
    pub fn reconcile(
        &self,
        own: &fluree_db_api::GovernanceOptions,
        origin: PolicyOrigin<'_>,
    ) -> Result<fluree_db_api::GovernanceOptions, String> {
        let flags = &self.options;
        let conflict = |option: PolicyOption, theirs: String| {
            format!(
                "{} disagrees with {} {theirs}; give this option once, \
                 as a flag or in the request",
                self.flag(option),
                origin.describe(option.key())
            )
        };
        let json = |v: &serde_json::Value| v.to_string();
        let strings = |v: &[String]| json(&serde_json::json!(v));

        let identity = match (&flags.identity, &own.identity) {
            (Some(f), Some(o)) if f != o => {
                return Err(conflict(PolicyOption::Identity, json(&o.as_str().into())))
            }
            (f, o) => f.clone().or_else(|| o.clone()),
        };
        let policy_class = match (&flags.policy_class, &own.policy_class) {
            (Some(f), Some(o)) => {
                let set = |v: &[String]| {
                    v.iter()
                        .cloned()
                        .collect::<std::collections::BTreeSet<String>>()
                };
                if set(f) != set(o) {
                    return Err(conflict(PolicyOption::PolicyClass, strings(o)));
                }
                Some(f.clone())
            }
            (f, o) => f.clone().or_else(|| o.clone()),
        };
        let policy = match (&flags.policy, &own.policy) {
            (Some(f), Some(o)) if f != o => return Err(conflict(PolicyOption::Policy, json(o))),
            (f, o) => f.clone().or_else(|| o.clone()),
        };
        let policy_values = match (&flags.policy_values, &own.policy_values) {
            (Some(f), Some(o)) if f != o => {
                let object = |m: &std::collections::HashMap<String, serde_json::Value>| {
                    json(&serde_json::Value::Object(
                        m.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                    ))
                };
                return Err(conflict(PolicyOption::PolicyValues, object(o)));
            }
            (f, o) => f.clone().or_else(|| o.clone()),
        };
        let default_allow = match (flags.default_allow, own.default_allow) {
            (Some(f), Some(o)) if f != o => {
                return Err(conflict(PolicyOption::DefaultAllow, o.to_string()));
            }
            (f, o) => f.or(o),
        };
        Ok(fluree_db_api::GovernanceOptions {
            identity,
            policy_class,
            policy,
            policy_values,
            server_identity: own.server_identity.clone(),
            default_allow,
        })
    }

    /// Merge the flags into a JSON-LD body's `opts` object, for a route that
    /// reads the body's own options (the connection path, a graph source, NDJSON
    /// streaming, a multi-query envelope).
    ///
    /// Refuses, as [`Self::reconcile`] does, a flag that disagrees with what
    /// `opts` already says, a null among them ([`Self::refuse_nulls`]);
    /// otherwise adds each flag the map does not carry (under any of its
    /// spellings), so the body names the union.
    pub fn merge_into_opts(
        &self,
        opts: &mut serde_json::Map<String, serde_json::Value>,
        origin: PolicyOrigin<'_>,
    ) -> Result<(), String> {
        if !self.is_set() {
            return Ok(());
        }
        self.refuse_null_options(opts, origin)?;
        let own = fluree_db_api::GovernanceOptions::from_json(&serde_json::json!({
            "opts": serde_json::Value::Object(opts.clone())
        }))
        .map_err(|e| format!("{}: {e}", origin.describe_opts()))?;
        self.reconcile(&own, origin)?;

        // A key `opts` already carries for a flagged option holds the flag's
        // own value: a different one, or a null, was refused above.
        let absent = |opts: &serde_json::Map<String, serde_json::Value>, option: PolicyOption| {
            option.keys().iter().all(|k| !opts.contains_key(*k))
        };
        if let Some(id) = self.identity() {
            if absent(opts, PolicyOption::Identity) {
                opts.insert("identity".into(), id.into());
            }
        }
        // policy-class is ALWAYS an array, matching the server-side
        // `FlureeHeaders.policy_class` shape.
        if !self.policy_class().is_empty() && absent(opts, PolicyOption::PolicyClass) {
            opts.insert(
                "policy-class".into(),
                serde_json::Value::Array(
                    self.policy_class()
                        .iter()
                        .cloned()
                        .map(serde_json::Value::String)
                        .collect(),
                ),
            );
        }
        if let Some(p) = self.policy() {
            if absent(opts, PolicyOption::Policy) {
                opts.insert("policy".into(), p.clone());
            }
        }
        if let Some(values) = self.policy_values_object() {
            if absent(opts, PolicyOption::PolicyValues) {
                opts.insert("policy-values".into(), serde_json::Value::Object(values));
            }
        }
        if let Some(default_allow) = self.default_allow() {
            if absent(opts, PolicyOption::DefaultAllow) {
                opts.insert("default-allow".into(), default_allow.into());
            }
        }
        Ok(())
    }
}

/// Where a request names its own policy options, so that an error about a flag
/// disagreeing with one can say where the other value came from.
#[derive(Debug, Clone, Copy)]
pub enum PolicyOrigin<'a> {
    /// A JSON-LD body's `opts`; the string names the body ("the query",
    /// "the transaction", "the multi-query envelope", ...).
    Opts(&'a str),
    /// A SPARQL request's `# PRAGMA` lines; the string names the request.
    Pragma(&'a str),
}

impl PolicyOrigin<'_> {
    fn describe(&self, key: &str) -> String {
        match self {
            PolicyOrigin::Opts(what) => format!("{what}'s opts.{key}"),
            PolicyOrigin::Pragma(what) => format!("{what}'s `# PRAGMA {key}`"),
        }
    }

    fn describe_opts(&self) -> String {
        match self {
            PolicyOrigin::Opts(what) => format!("{what}'s opts"),
            PolicyOrigin::Pragma(what) => format!("{what}'s `# PRAGMA` lines"),
        }
    }
}

#[derive(Parser)]
#[command(name = "fluree", about = "Fluree database CLI", version)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,

    /// Enable verbose output
    #[arg(long, short = 'v', global = true, conflicts_with = "quiet")]
    pub verbose: bool,

    /// Suppress non-essential output
    #[arg(long, short = 'q', global = true, conflicts_with = "verbose")]
    pub quiet: bool,

    /// Disable colored output (also respects NO_COLOR env var)
    #[arg(long, global = true)]
    pub no_color: bool,

    /// Execute directly via the CLI, bypassing auto-routing through a local server.
    /// By default, if a local server is running (started via `fluree server start`),
    /// commands like query/insert/upsert/update are automatically routed through it.
    #[arg(long, global = true)]
    pub direct: bool,

    /// Path to config file
    #[arg(long, global = true)]
    pub config: Option<PathBuf>,

    /// Memory budget in MB for bulk import (0 = auto: 80% of system RAM).
    /// Derives chunk size, concurrency limits, and run budget when not set explicitly.
    #[arg(long, global = true, default_value_t = 0)]
    pub memory_budget_mb: usize,

    /// Number of parallel parse threads for bulk import.
    /// 0 = auto (most logical cores, capped to fit the memory budget).
    /// Explicit values are honored as-is (not capped), floored at 1.
    #[arg(long, global = true, default_value_t = 0)]
    pub parallelism: usize,

    /// Timeout in seconds for remote HTTP requests.
    /// Set higher for long-running queries or transactions.
    #[arg(long, global = true, default_value_t = 300)]
    pub timeout: u64,
}

#[derive(Subcommand)]
pub enum Commands {
    /// Initialize a new Fluree project directory
    Init {
        /// Create global config instead of local .fluree/ (uses $FLUREE_HOME or platform data dir)
        #[arg(long)]
        global: bool,

        /// Config file format
        #[arg(long, value_enum, default_value_t = InitFormat::Toml)]
        format: InitFormat,
    },

    /// Create a new ledger
    Create {
        /// Ledger name
        ledger: String,

        /// Import data from a file or directory.
        /// Accepts a single .ttl, .nt, .nq, .rdf/.owl (RDF/XML), .json, .jsonld,
        /// or .jsonl/.ndjson file, or a directory of .ttl/.nt/.nq/.trig/.rdf/
        /// .owl, .jsonld, or .jsonl/.ndjson files (bulk import, bypasses
        /// novelty).
        /// Also accepts `.csv` node/relationship files (neo4j-admin header
        /// convention) and `.cypher`/`.cyp`/`.cql` scripts of CREATE /
        /// MATCH…CREATE statements — a single file or a directory of them.
        /// Any of the RDF/JSON-LD forms may carry a `.gz` or `.zst` suffix and
        /// is decoded transparently (e.g. `data.ttl.gz`, `dump.nq.zst`).
        /// Files in a directory are processed in lexicographic order.
        #[arg(long)]
        from: Option<PathBuf>,

        #[command(flatten)]
        import: ImportArgs,

        /// Import memory history from a git-tracked .fluree-memory/ directory.
        /// Each git commit becomes a Fluree transaction, enabling time-travel
        /// queries over the memory store's evolution.
        /// Defaults to the current repo if no path is given.
        #[arg(long, num_args = 0..=1, default_missing_value = ".")]
        memory: Option<PathBuf>,

        /// Exclude user-scoped memories (.local/user.ttl) from --memory import
        #[arg(long)]
        no_user: bool,

        /// Create the ledger on a remote server (by remote name, e.g., "origin").
        /// Empty, or with `--from`: a `.flpack` archive is restored on the
        /// server, and a single source file is imported there when the server
        /// offers source uploads. Incompatible with `--memory`. Use
        /// `fluree publish` if you also need to push local commits.
        #[arg(long)]
        remote: Option<String>,

        /// How the ledger stores lists, fixed for its life: `compact` stores
        /// a list's members as values of the property holding it, `rdf` the
        /// `rdf:first`/`rdf:rest` triples RDF defines
        #[arg(long, value_enum, default_value_t = ListsArg::Compact)]
        lists: ListsArg,
    },

    /// Set the active ledger
    Use {
        /// Ledger name to set as active
        ledger: String,
    },

    /// List all ledgers
    List {
        /// List ledgers on a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Show detailed information about a ledger
    Info {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Query a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,

        /// Scope stats to a specific named graph within the ledger.
        ///
        /// Accepts a well-known name (`default`, `txn-meta`) or a graph IRI.
        #[arg(long)]
        graph: Option<String>,
    },

    /// Manage branches for a ledger
    Branch {
        #[command(subcommand)]
        action: BranchAction,
    },

    /// Bootstrap and manage a Raft cluster (replicated transaction servers)
    #[cfg(feature = "server")]
    Cluster {
        #[command(subcommand)]
        action: ClusterAction,
    },

    /// Back up a Raft cluster to a repository, and restore one from it
    #[cfg(feature = "server")]
    Backup {
        #[command(subcommand)]
        action: BackupAction,
    },

    /// Drop a ledger or graph source. A dropped ledger's data is kept until
    /// purged, so it can be restored; `--hard` deletes it now.
    Drop {
        /// Ledger or graph source name to drop. The server resolves as a ledger
        /// first, then as a graph source — `fluree iceberg drop` is the
        /// explicit graph-source variant.
        name: String,

        /// Delete the data now instead of keeping it restorable (irreversible)
        #[arg(long)]
        hard: bool,

        /// Confirm permanent deletion; required with --hard
        #[arg(long)]
        force: bool,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// List, restore, or purge dropped ledgers, and sweep data none owns
    Dropped {
        #[command(subcommand)]
        action: DroppedAction,
    },

    /// Manage named graphs within a ledger
    Graph {
        #[command(subcommand)]
        action: GraphAction,
    },

    /// Create, list, sync, or drop BM25 full-text search indexes (graph sources)
    ///
    /// These commands run against a server when one is reachable — `--remote
    /// <name>` picks a configured remote, and otherwise a locally-running server
    /// is used automatically. Pass `--direct` to force in-process execution
    /// against local storage, which also works under `docker exec` against a
    /// running server's data directory. Querying the resulting index is done
    /// either through the standalone `fluree-search-httpd` service
    /// (`POST /v1/search`) or, embedded, via an FQL `f:searchText` query.
    ///
    /// Examples:
    ///   fluree bm25 create --name silver-search --ledger silver:main -f index-query.json
    ///   fluree bm25 list --stale
    ///   fluree bm25 sync --index silver-search:main
    ///   fluree bm25 drop --index silver-search:main
    #[command(verbatim_doc_comment)]
    Bm25 {
        #[command(subcommand)]
        action: Bm25Action,
    },

    /// Insert data into a ledger
    ///
    /// Examples:
    ///   fluree insert '<http://example.org/alice> a <http://example.org/Person> .'
    ///   fluree insert -f data.ttl
    ///   fluree insert mydb -f data.jsonld
    ///   cat data.ttl | fluree insert
    #[command(verbatim_doc_comment)]
    Insert {
        /// Optional ledger name and/or inline data
        ///
        /// With 0 args: uses active ledger; provide data via -e, -f, or stdin.
        /// With 1 arg: if it looks like data (JSON, Turtle or RDF/XML), uses
        ///   it as inline data with the active ledger; if it's an existing
        ///   file, reads from it; if it holds whitespace, it is inline data
        ///   too (no ledger name does); otherwise it is a ledger name.
        /// With 2 args: first is ledger name, second is inline data.
        #[arg(num_args = 0..=2)]
        #[arg(verbatim_doc_comment)]
        args: Vec<String>,

        /// Ledger name (defaults to active ledger). Explicit alternative to
        /// the positional ledger argument; when given, positional args carry
        /// only the inline data or a file path.
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Inline data expression (Turtle, JSON-LD or RDF/XML).
        #[arg(short = 'e', long = "expr")]
        expr: Option<String>,

        /// Read data from a file
        #[arg(short = 'f', long = "file")]
        file: Option<PathBuf>,

        /// Data format (turtle, ntriples, trig, jsonld or rdfxml); auto-detected
        /// from the file extension or the content if omitted
        #[arg(long)]
        format: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,

        #[command(flatten)]
        policy: PolicyArgs,
    },

    /// Update with full WHERE/DELETE/INSERT semantics
    ///
    /// Examples:
    ///   fluree update '{"where": [...], "delete": [...], "insert": [...]}'
    ///   fluree update -f update.json
    ///   fluree update -f update.ru --format sparql
    ///   cat update.json | fluree update
    #[command(verbatim_doc_comment)]
    Update {
        /// Optional ledger name and/or inline data
        ///
        /// With 0 args: uses active ledger; provide data via -e, -f, or stdin.
        /// With 1 arg: if it looks like data (JSON or SPARQL UPDATE), uses it as
        ///   inline data with the active ledger; if it's an existing file,
        ///   reads from it; otherwise treats it as a ledger name.
        /// With 2 args: first is ledger name, second is inline data.
        #[arg(num_args = 0..=2)]
        #[arg(verbatim_doc_comment)]
        args: Vec<String>,

        /// Ledger name (defaults to active ledger). Explicit alternative to
        /// the positional ledger argument; when given, positional args carry
        /// only the inline data or a file path.
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Inline data expression (JSON-LD or SPARQL UPDATE).
        #[arg(short = 'e', long = "expr")]
        expr: Option<String>,

        /// Read data from a file
        #[arg(short = 'f', long = "file")]
        file: Option<PathBuf>,

        /// Data format (jsonld or sparql); auto-detected if omitted
        #[arg(long)]
        format: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,

        #[command(flatten)]
        policy: PolicyArgs,
    },

    /// Upsert data into a ledger (insert or update existing)
    ///
    /// Examples:
    ///   fluree upsert '<http://example.org/alice> <http://example.org/name> "Alice" .'
    ///   fluree upsert mydb -f data.ttl
    ///   cat data.jsonld | fluree upsert
    #[command(verbatim_doc_comment)]
    Upsert {
        /// Optional ledger name and/or inline data
        ///
        /// With 0 args: uses active ledger; provide data via -e, -f, or stdin.
        /// With 1 arg: if it looks like data (JSON, Turtle or RDF/XML), uses
        ///   it as inline data with the active ledger; if it's an existing
        ///   file, reads from it; if it holds whitespace, it is inline data
        ///   too (no ledger name does); otherwise it is a ledger name.
        /// With 2 args: first is ledger name, second is inline data.
        #[arg(num_args = 0..=2)]
        #[arg(verbatim_doc_comment)]
        args: Vec<String>,

        /// Ledger name (defaults to active ledger). Explicit alternative to
        /// the positional ledger argument; when given, positional args carry
        /// only the inline data or a file path.
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Inline data expression (Turtle, JSON-LD or RDF/XML).
        #[arg(short = 'e', long = "expr")]
        expr: Option<String>,

        /// Read data from a file
        #[arg(short = 'f', long = "file")]
        file: Option<PathBuf>,

        /// Data format (turtle, ntriples, trig, jsonld or rdfxml); auto-detected
        /// from the file extension or the content if omitted
        #[arg(long)]
        format: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,

        #[command(flatten)]
        policy: PolicyArgs,
    },

    /// Make a graph's contents exactly the supplied data, committing only the delta
    ///
    /// Targets the default graph unless --graph names another.
    ///
    /// The target graph is the constant; the SOURCE of the desired contents
    /// is pluggable. Today the source is RDF text (Turtle, TriG, JSON-LD or
    /// RDF/XML) from a file, inline expression, or stdin; the same command
    /// shape is where mapped sources (R2RML over Iceberg / CSV / Excel) will
    /// plug in.
    ///
    /// Examples:
    ///   fluree sync mydb -f data.ttl
    ///   fluree sync mydb --graph urn:example:ontology -f ontology.ttl
    ///   fluree sync mydb --graph urn:example:ontology -f ontology.ttl --dry-run
    ///   cat export.jsonld | fluree sync --graph urn:example:ontology --remote origin
    #[command(verbatim_doc_comment)]
    Sync {
        /// Optional ledger name and/or inline data (same resolution rules
        /// as `upsert`: 0 args = active ledger + -e/-f/stdin; 1 arg = data,
        /// file, or ledger; 2 args = ledger + inline data).
        #[arg(num_args = 0..=2)]
        args: Vec<String>,

        /// Ledger name (defaults to active ledger).
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Target named graph IRI — the sync scope; the payload never widens
        /// or narrows it. Omit it to sync the default graph.
        #[arg(short = 'g', long)]
        graph: Option<String>,

        /// Inline data expression (Turtle, JSON-LD or RDF/XML).
        #[arg(short = 'e', long = "expr")]
        expr: Option<String>,

        /// Read data from a file
        #[arg(short = 'f', long = "file")]
        file: Option<PathBuf>,

        /// Data format (turtle, ntriples, trig, jsonld or rdfxml); auto-detected
        /// from the file extension or the content if omitted
        #[arg(long)]
        format: Option<String>,

        /// Compute and report the delta (asserted / retracted counts)
        /// without committing. The standard pre-flight for pipelines.
        #[arg(long)]
        dry_run: bool,

        /// Allow an empty payload, which clears the graph. Off by default so
        /// a truncated export cannot silently wipe the graph.
        #[arg(long)]
        allow_empty: bool,

        /// Emit the report as JSON (machine-readable; same shape as the
        /// server's dry-run response) instead of a sentence.
        #[arg(long)]
        json: bool,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,

        #[command(flatten)]
        policy: PolicyArgs,
    },

    /// Bulk-upsert CSV rows into a ledger via a per-row Cypher or JSON-LD template (the `LOAD CSV` analog)
    ///
    /// Reads the CSV locally and streams it to the ledger — local or remote —
    /// one batch per transaction (one commit each). All cell values are
    /// strings; cast in the template as needed. An empty cell is `null` for
    /// `--cypher` and `""` for `--jsonld`.
    ///
    /// With `--cypher`, the per-row body rides in `UNWIND $batch AS row …` and
    /// columns are read as `row.<column>`. With `--jsonld`, the batch is
    /// injected as the update's `values` clause and columns are bound to
    /// `?<column>` variables.
    ///
    /// Examples:
    ///   fluree load people --from people.csv \
    ///     --cypher 'MERGE (n:Person {id: row.id}) SET n.name = row.name'
    ///   fluree load people --from people.csv \
    ///     --jsonld '{"where":{"@id":"?s","ex:id":"?id"},"insert":{"@id":"?s","ex:name":"?name"}}'
    #[command(verbatim_doc_comment)]
    Load {
        /// Ledger name (defaults to the active ledger).
        ledger: Option<String>,

        /// CSV file to read.
        #[arg(long)]
        from: PathBuf,

        /// Per-row Cypher, using `row` (wrapped in `UNWIND $batch AS row …`).
        #[arg(long, group = "load_template")]
        cypher: Option<String>,

        /// Per-row JSON-LD update; the batch is injected as its `values`
        /// clause, binding one `?<column>` variable per CSV column.
        #[arg(long, group = "load_template")]
        jsonld: Option<String>,

        /// Rows per transaction (one commit each).
        #[arg(long, default_value_t = 1000)]
        batch_size: usize,

        /// CSV field delimiter (a single character).
        #[arg(long, default_value = ",")]
        field_terminator: String,

        /// Execute against a remote server (by remote name, e.g., "origin").
        #[arg(long)]
        remote: Option<String>,
    },

    /// Query a ledger
    ///
    /// Examples:
    ///   fluree query 'SELECT ?s ?p ?o WHERE { ?s ?p ?o }'
    ///   fluree query mydb '{"select": ["*"], "where": {"@type": "Person"}}'
    ///   fluree query -f query.sparql
    ///   cat query.rq | fluree query
    #[command(verbatim_doc_comment)]
    Query {
        /// Optional ledger name and/or inline query
        ///
        /// With 0 args: uses active ledger; provide query via -e, -f, or stdin.
        /// With 1 arg: if it looks like a query (SPARQL or JSON-LD), uses it
        ///   as inline input with the active ledger; if it's an existing file,
        ///   reads from it; otherwise treats it as a ledger name.
        /// With 2 args: first is ledger name, second is inline query.
        #[arg(num_args = 0..=2)]
        #[arg(verbatim_doc_comment)]
        args: Vec<String>,

        /// Ledger name (defaults to active ledger). Explicit alternative to
        /// the positional ledger argument; when given, positional args carry
        /// only the inline query or a file path.
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Inline query expression (SPARQL or JSON-LD query).
        #[arg(short = 'e', long = "expr")]
        expr: Option<String>,

        /// Read query from a file
        #[arg(short = 'f', long = "file")]
        file: Option<PathBuf>,

        /// Output format (json/jsonld, typed-json, cypher-json, table, csv, tsv,
        /// or ndjson; for a CONSTRUCT or DESCRIBE also turtle, ntriples,
        /// rdfxml, trig or nquads, which write the graph as that syntax).
        ///
        /// Cypher queries default to cypher-json (Neo4j-compatible, native
        /// scalars); pass `--format jsonld` for the RDF JSON-LD form.
        ///
        /// `ndjson` streams SELECT results incrementally as newline-delimited
        /// JSON (one binding object per line) instead of buffering the whole
        /// result set — use it for large result sets and unix pipelines.
        #[arg(long, default_value = "table")]
        format: String,

        /// With `--format ndjson`, emit the full streaming record protocol
        /// (head / row / heartbeat / end / error) verbatim instead of bare
        /// binding objects. Useful for debugging and detecting truncation.
        #[arg(long)]
        envelope: bool,

        /// Normalize arrays: always wrap multi-value properties in arrays (expansion only)
        #[arg(long)]
        normalize_arrays: bool,

        /// Benchmark mode: time execution only and print first 5 rows as a table (no full-result JSON formatting)
        #[arg(long)]
        bench: bool,

        /// Print an explain plan (no execution)
        #[arg(long)]
        explain: bool,

        /// Force SPARQL query format
        #[arg(long, conflicts_with = "jsonld")]
        sparql: bool,

        /// Force JSON-LD query format
        #[arg(long, conflicts_with = "sparql")]
        jsonld: bool,

        /// Force openCypher query format. Runs locally or against a remote
        /// server (`--remote`); remote emits cypher-json only and has no `--at`.
        #[arg(long, conflicts_with_all = ["sparql", "jsonld"])]
        cypher: bool,

        /// Query at a specific point in time.
        ///
        /// Accepts `t:<N>` (transaction number), `t:latest`/`latest`,
        /// `time:<ISO-8601>` (commit event time; `iso:` is an alias), `recorded:<ISO-8601>` (the
        /// wall-clock time the commit was recorded), and `commit:<prefix>`
        /// (hex digest, min 6 chars). A bare transaction number, ISO-8601
        /// timestamp, or commit prefix also works; a bare integer is read as
        /// a transaction number, so use `commit:<prefix>` to force a prefix
        /// that is all digits.
        #[arg(long)]
        at: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,

        /// Force the connection-scoped query path (server root `/query`, with the
        /// dataset carried by the query's own `FROM` clause) instead of the
        /// ledger-scoped path. Use this to query a registered Iceberg/R2RML graph
        /// source by federating into it, or to run a cross-source `FROM` query.
        ///
        /// Optionally name a remote that hosts the connection
        /// (`--connection=origin`); given with no value, the local connection (or
        /// an auto-routed local server) is used. Queries that already reference a
        /// non-endpoint source via `FROM` route here automatically.
        #[arg(
            long,
            value_name = "REMOTE",
            num_args = 0..=1,
            default_missing_value = "",
            require_equals = true
        )]
        connection: Option<String>,

        /// Report tracking tally (fuel + time + policy) to stderr after results.
        /// Shorthand for `--track-fuel --track-time --track-policy`.
        #[arg(long)]
        track: bool,

        /// Report fuel consumption to stderr after results.
        /// Implied by --max-fuel.
        #[arg(long)]
        track_fuel: bool,

        /// Report query execution time to stderr after results.
        #[arg(long)]
        track_time: bool,

        /// Report per-policy executed/allowed counts to stderr after results.
        #[arg(long)]
        track_policy: bool,

        /// Abort the query if fuel consumption exceeds this decimal limit
        /// (e.g. `--max-fuel 1000`). Implies `--track-fuel`.
        #[arg(long)]
        max_fuel: Option<f64>,

        #[command(flatten)]
        policy: PolicyArgs,
    },

    /// Execute a multi-query envelope (multiple queries against a shared snapshot)
    ///
    /// Bundles N JSON-LD and/or SPARQL queries into a single request that
    /// runs them in parallel against one resolved snapshot moment. Each
    /// sub-query declares its own `from`; envelope-level `@context` /
    /// `opts` / `asOf` lift into every sub-query as defaults.
    ///
    /// Examples:
    ///   fluree multi-query envelope.json --remote origin
    ///   cat envelope.json | fluree multi-query --remote origin
    ///   fluree multi-query -e '{"queries":{"a":{"language":"jsonld","query":{"from":"mydb","select":["?s"],"where":{"@id":"?s"}}}}}'
    ///
    /// See `docs/api/multi-query.md` for the full envelope wire format.
    #[command(name = "multi-query")]
    #[command(verbatim_doc_comment)]
    MultiQuery {
        /// Optional path to envelope JSON file. With 0 args reads from
        /// stdin (or use -e / -f).
        #[arg(num_args = 0..=1)]
        args: Vec<String>,

        /// Inline envelope JSON.
        #[arg(short = 'e', long = "expr")]
        expr: Option<String>,

        /// Read envelope from a file.
        #[arg(short = 'f', long = "file")]
        file: Option<PathBuf>,

        /// Per-alias result format (`json` or `typed-json`). Matches the
        /// same flag on `fluree query`. Applies to every alias's result
        /// inside the envelope's `results` map.
        #[arg(long, default_value = "json")]
        format: String,

        /// Normalize arrays: always wrap multi-value JSON-LD properties in
        /// arrays. Matches the same flag on `fluree query`; applies to
        /// JSON-LD aliases.
        #[arg(long)]
        normalize_arrays: bool,

        /// Envelope display format. `json` (default) prints the response
        /// envelope as-is; `pretty` indents it; `aliases` prints per-alias
        /// result sections with status/errors at the top.
        #[arg(long, default_value = "json")]
        output: String,

        /// Execute against a remote server (by remote name, e.g., "origin").
        #[arg(long)]
        remote: Option<String>,

        #[command(flatten)]
        policy: PolicyArgs,
    },

    /// Show change history for an entity
    History {
        /// Entity IRI (e.g., "ex:alice" or full IRI). Uses stored prefixes for expansion.
        entity: String,

        /// Ledger name (defaults to active ledger)
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Start of time range (default: 1).
        ///
        /// Same spellings as `query --at`: `t:<N>`, `t:latest`/`latest`,
        /// `time:<ISO-8601>` (`iso:` is an alias), `recorded:<ISO-8601>`, `commit:<prefix>`, or a
        /// bare transaction number / timestamp / commit prefix.
        #[arg(long, default_value = "1")]
        from: String,

        /// End of time range (default: latest).
        ///
        /// Same spellings as `--from`.
        #[arg(long, default_value = "latest")]
        to: String,

        /// Filter to specific predicate
        #[arg(short = 'p', long)]
        predicate: Option<String>,

        /// Output format (json, table, or csv)
        #[arg(long, default_value = "table")]
        format: String,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Manage the default JSON-LD context for a ledger
    Context {
        #[command(subcommand)]
        action: ContextAction,
    },

    /// Query a ledger through GraphQL
    ///
    /// The schema is derived from the ledger's own data — every class becomes a
    /// type and every observed property a field — so there is nothing to
    /// register. The ledger's default context decides the names.
    ///
    /// Examples:
    ///   fluree graphql --schema mydb
    ///   fluree graphql mydb '{ persons { id name } }'
    ///   fluree graphql mydb -f query.graphql --variables '{"n": 10}'
    #[cfg(feature = "graphql")]
    #[command(verbatim_doc_comment)]
    Graphql {
        /// Optional ledger name and/or inline GraphQL document.
        ///
        /// With 0 args: the active ledger; provide the document via -e, -f, or
        /// stdin. With 1 arg: a document if it looks like one, otherwise a
        /// ledger name. With 2 args: ledger name then document.
        #[arg(num_args = 0..=2)]
        args: Vec<String>,

        /// Ledger name (defaults to the active ledger)
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Inline GraphQL document
        #[arg(short = 'e', long = "expr")]
        expr: Option<String>,

        /// Read the document from a file
        #[arg(short = 'f', long = "file")]
        file: Option<PathBuf>,

        /// Query variables, as a JSON object
        #[arg(long)]
        variables: Option<String>,

        /// Operation to run, when the document defines several
        #[arg(long)]
        operation: Option<String>,

        /// Print the derived schema as SDL instead of running a query
        #[arg(long)]
        schema: bool,

        /// Print SHACL shapes derived from the schema, as a starting point for
        /// refining it. Nothing is written: edit the output, then apply it with
        /// `fluree insert`. Shapes activate SHACL validation for their class,
        /// so applying them is a decision to make deliberately.
        #[arg(long, conflicts_with = "schema")]
        bootstrap: bool,

        /// Include `extensions.explain`: the Fluree query or transaction each
        /// root field lowered to, and which tier the schema came from. Reports
        /// what ran — it is not a dry run, and a mutation still writes.
        #[arg(long)]
        explain: bool,
    },

    /// Validate data against SHACL shapes and print a validation report
    ///
    /// Ledger mode validates the current state of a local ledger against its
    /// attached shapes (or ad-hoc shapes via --shacl / --shacl-graph).
    /// File mode validates an RDF file in an ephemeral in-memory ledger —
    /// nothing persists. Exits 1 when results at or above --fail-on exist.
    ///
    /// Examples:
    ///   fluree validate mydb
    ///   fluree validate mydb --shacl proposed-shapes.ttl
    ///   fluree validate data.ttl --shacl shapes.ttl
    ///   fluree validate data.jsonld --format jsonld
    #[cfg(feature = "shacl")]
    #[command(verbatim_doc_comment)]
    Validate {
        /// Ledger name (with optional :branch) or an RDF data file
        /// (.ttl / .nt / .jsonld / .json / .rdf / .owl). Defaults to the active
        /// ledger.
        #[arg(num_args = 0..=1)]
        target: Option<String>,

        /// IRI of a named data graph to validate (defaults to the default graph)
        #[arg(long)]
        graph: Option<String>,

        /// SHACL shapes file (Turtle, JSON-LD or RDF/XML). Replaces the ledger's
        /// attached shapes unless --include-attached is also set.
        #[arg(long, value_name = "FILE")]
        shacl: Option<PathBuf>,

        /// IRI of a named graph in the target ledger holding the shapes
        #[arg(long, value_name = "IRI", conflicts_with = "shacl")]
        shacl_graph: Option<String>,

        /// Union ad-hoc shapes with the ledger's attached shapes instead of
        /// replacing them
        #[arg(long)]
        include_attached: bool,

        /// Output format: table (human), jsonld, or turtle (W3C report)
        #[arg(long, default_value = "table")]
        format: String,

        /// Exit non-zero when results at or above this severity exist:
        /// violation, warning, or info
        #[arg(long, default_value = "violation", value_name = "SEVERITY")]
        fail_on: String,
    },

    /// Export ledger data as RDF (Turtle, N-Triples, N-Quads, TriG, JSON-LD) or as a `.flpack` archive
    Export {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Output format: turtle (ttl), ntriples (nt), jsonld, trig, nquads,
        /// or ledger (`.flpack` archive — full ledger including commits and
        /// indexes, importable via `fluree create --from <file>.flpack`).
        ///
        /// Defaults to `turtle`, or to `ledger` when `-o` names a `.flpack`
        /// file. Exporting all graphs requires a dataset-capable format
        /// (`trig` or `nquads`).
        #[arg(long)]
        format: Option<String>,

        /// Write output to FILE instead of stdout. Required for --format ledger
        /// when stdout is a TTY (the archive is binary).
        #[arg(long, short = 'o', value_name = "FILE")]
        output: Option<std::path::PathBuf>,

        /// For --format ledger only: skip binary index artifacts (smaller archive,
        /// the importer will need to reindex before queries are efficient).
        #[arg(long)]
        no_indexes: bool,

        /// Export the default graph plus every named graph (dataset export).
        ///
        /// Use `--format trig` or `--format nquads` when this flag is set.
        /// The ledger's own system graphs (`#txn-meta`, `#config`) are
        /// excluded; see `--system-graphs`.
        #[arg(long)]
        all_graphs: bool,

        /// Also emit the ledger's system graphs (`#txn-meta`, `#config`)
        /// under `--all-graphs`. Diagnostic only — the result is named for
        /// this ledger and does not re-import cleanly anywhere. Use
        /// `--format ledger` to move a ledger.
        #[arg(long, requires = "all_graphs")]
        system_graphs: bool,

        /// Export a specific named graph by IRI.
        ///
        /// Mutually exclusive with `--all-graphs`.
        #[arg(long)]
        graph: Option<String>,

        /// Write each edge annotation as its stored link,
        /// `r rdf:reifies <<( s p o )>>`, instead of RDF 1.2 annotation syntax
        /// on the base edge. JSON-LD keeps `@annotation`.
        #[arg(long)]
        raw_reifies: bool,

        /// JSON-LD context for prefix declarations (overrides ledger default).
        ///
        /// Pass as inline JSON: `--context '{"ex": "http://example.org/"}'`
        #[arg(long)]
        context: Option<String>,

        /// Read context from a JSON file (overrides ledger default).
        #[arg(long, value_name = "FILE")]
        context_file: Option<std::path::PathBuf>,

        /// Query at a specific point in time.
        ///
        /// Accepts `t:<N>` (transaction number), `t:latest`/`latest`,
        /// `time:<ISO-8601>` (commit event time; `iso:` is an alias), `recorded:<ISO-8601>` (the
        /// wall-clock time the commit was recorded), and `commit:<prefix>`
        /// (hex digest, min 6 chars). A bare transaction number, ISO-8601
        /// timestamp, or commit prefix also works; a bare integer is read as
        /// a transaction number, so use `commit:<prefix>` to force a prefix
        /// that is all digits.
        #[arg(long)]
        at: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Show commit log for a ledger
    Log {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Show one-line summary per commit
        #[arg(long)]
        oneline: bool,

        /// Maximum number of commits to show [default: 100]
        #[arg(short = 'n', long)]
        count: Option<usize>,

        /// Show the whole chain, with no limit. Against a server this is still
        /// bounded by the server's hard cap.
        #[arg(long, conflicts_with = "count")]
        all: bool,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Verify a ledger's commit chain: every commit decodes, parents exist,
    /// `t` is contiguous, and referenced txn blobs / index root are present
    Verify {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Stop after checking this many commits (newest first)
        #[arg(long)]
        limit: Option<usize>,

        /// Emit the report as JSON
        #[arg(long)]
        json: bool,
    },

    /// Show the contents of a commit (decoded flakes with resolved IRIs)
    Show {
        /// Commit identifier: `t:<N>` or a bare transaction number,
        /// `commit:<prefix>` or a bare hex-digest prefix (min 6 chars), or a
        /// full CID — same forms accepted by `branch create --at`.
        commit: String,

        /// Ledger name (defaults to active ledger)
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Manage configuration
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },

    /// Manage IRI prefix mappings
    Prefix {
        #[command(subcommand)]
        action: PrefixAction,
    },

    /// Generate shell completions
    Completions {
        /// Shell to generate completions for (bash, zsh, fish, powershell, elvish)
        shell: clap_complete::Shell,
    },

    /// Emit a machine-readable manifest of this binary's CLI surface (JSON)
    ///
    /// Hidden machine plumbing: generated from the clap definitions (command
    /// paths, flags, value enums, positionals, compiled features — no help
    /// text), published as a release asset, and consumed by CI in dependent
    /// repos to validate the `fluree ...` strings they ship. Named without a
    /// `__` prefix because clap_complete's bash generator uses `__` as its
    /// command-path separator and panics on such names.
    #[command(hide = true)]
    Manifest {
        /// Write to a file instead of stdout
        #[arg(long, short = 'o')]
        output: Option<std::path::PathBuf>,
    },

    /// Manage JWS tokens for authentication
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },

    /// Manage remote servers
    Remote {
        #[command(subcommand)]
        action: RemoteAction,
    },

    /// Install and check the prover that permanent erasure needs
    Prover {
        #[command(subcommand)]
        action: ProverAction,
    },

    /// Manage authentication tokens for remotes
    Auth {
        #[command(subcommand)]
        action: AuthAction,
    },

    /// Sign this machine in to a fluree.ai account
    ///
    /// Opens the account's approval page in a browser and waits while you
    /// approve the code it shows. The sign-in is kept once per machine (not
    /// per project) and refreshes itself; `fluree auth status` shows it.
    Login {
        /// Account service to sign in to
        #[arg(long, value_name = "URL", default_value = crate::account::DEFAULT_ACCOUNT_URL)]
        url: String,

        /// Print the approval link instead of opening a browser (e.g. over SSH)
        #[arg(long)]
        no_browser: bool,
    },

    /// Sign this machine out of its fluree.ai account
    Logout,

    /// Manage upstream tracking configuration
    Upstream {
        #[command(subcommand)]
        action: UpstreamAction,
    },

    /// Fetch refs from a remote (like git fetch)
    Fetch {
        /// Remote name (e.g., "origin")
        remote: String,
    },

    /// Pull (fetch + fast-forward) a ledger from its upstream
    Pull {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Skip pulling binary index data (indexes are pulled by default)
        #[arg(long)]
        no_indexes: bool,

        /// Accept the permanent erasures the ledger's origins carry, for this
        /// pull: they remove values from history held here, which nothing
        /// undoes. A named remote is designated with `fluree remote
        /// erasure-authority` instead
        #[arg(long)]
        erasure_authority: bool,
    },

    /// Push a ledger to its upstream remote
    Push {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,
    },

    /// Publish a local ledger to a remote server (create + push all commits)
    ///
    /// Creates the ledger on the remote if it doesn't exist, pushes all local
    /// commits, and configures upstream tracking for subsequent push/pull.
    ///
    /// Usage:
    ///   fluree publish <remote> [ledger]
    #[command(verbatim_doc_comment)]
    Publish {
        /// Remote name (e.g., "origin")
        remote: String,

        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Remote ledger name (defaults to local ledger name)
        #[arg(long)]
        remote_name: Option<String>,
    },

    /// Clone a ledger from a remote server (downloads all commits and indexes)
    ///
    /// Usage:
    ///   fluree clone <remote> <ledger>                        # named-remote clone
    ///   fluree clone --origin <uri> <ledger>                  # CID-based clone
    ///   fluree clone --origin <uri> --token <tok> <ledger>    # with auth
    #[command(verbatim_doc_comment)]
    Clone {
        /// Positional args: <remote> <ledger> (named-remote) or <ledger> (with --origin)
        #[arg(num_args = 1..=2)]
        args: Vec<String>,

        /// Bootstrap URI (e.g., "http://localhost:8090") — CID-based clone
        #[arg(long)]
        origin: Option<String>,

        /// Auth token for the origin server
        #[arg(long, requires = "origin")]
        token: Option<String>,

        /// Local alias for the cloned ledger (defaults to remote ledger name).
        /// Not yet supported: CAS addresses embed ledger paths, so aliasing
        /// requires address rewriting (planned for a future release).
        #[arg(long, hide = true)]
        alias: Option<String>,

        /// Skip pulling binary index data (indexes are pulled by default)
        #[arg(long)]
        no_indexes: bool,

        /// Skip cloning original transaction payloads.
        ///
        /// Commits are still cloned (the chain remains valid and verifiable),
        /// but the raw transaction blobs referenced by each commit are not
        /// transferred. Useful when only the materialized ledger state is
        /// needed — e.g., when cloning a large ledger for read-only query use.
        #[arg(long)]
        no_txns: bool,

        /// Accept the permanent erasures the origin's history carries, for
        /// this clone. A named remote is designated with `fluree remote
        /// erasure-authority` instead
        #[arg(long, requires = "origin")]
        erasure_authority: bool,
    },

    /// Track a remote ledger (remote-only, no local data)
    Track {
        #[command(subcommand)]
        action: TrackAction,
    },

    /// Inspect or clear the peer-mode index artifact cache
    Cache {
        #[command(subcommand)]
        action: CacheAction,
    },

    /// Build or update the binary index for a ledger
    ///
    /// Performs incremental indexing when possible (merges only new commits
    /// into the existing index). Falls back to a full rebuild otherwise.
    /// Run this after transactions to clear novelty and speed up queries.
    Index {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,
    },

    /// Full reindex from commit history
    ///
    /// Rebuilds the binary index from scratch by replaying all commits.
    /// Use this when the index is corrupted or you want a clean rebuild.
    /// For routine indexing after transactions, prefer `fluree index`.
    Reindex {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Materialized reasoning: register a reasoning program on a branch, and
    /// list, refresh or retire its reasoning indexes
    ///
    /// A reasoning index contains the branch's asserted facts together with a
    /// program's derived facts, kept current in the background; reasoning
    /// queries that match the program are answered from it.
    #[command(name = "reasoning-indexes")]
    ReasoningIndexes {
        #[command(subcommand)]
        action: ReasoningIndexesAction,
    },

    /// Reclaim index artifacts that no index chain references
    ///
    /// Deletes orphaned index blobs left behind by earlier reindexes and
    /// index builds. Covers every branch of the ledger, because dictionary
    /// blobs are shared across branches. Index builds are held off for the
    /// duration.
    Sweep {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Report what would be reclaimed without deleting anything
        #[arg(long)]
        dry_run: bool,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Encryption at rest: held keys and key rotation
    ///
    /// Runs against a server (`--remote`) or, with `--connection-config`,
    /// directly against the storage that config describes. A rotation
    /// re-envelopes every blob on a retiring key under the current key, in
    /// place and resumably; `verify` reports when none remain, which is the
    /// signal to drop the old key from configuration.
    Encryption {
        #[command(subcommand)]
        action: EncryptionAction,
    },

    /// Manage the Fluree HTTP server
    Server {
        #[command(subcommand)]
        action: ServerAction,
    },

    /// Governance model tooling — access profiles, entities, reasoning
    Model {
        #[command(subcommand)]
        action: ModelAction,
    },

    /// Ontology tools for document extraction: what an HTTP reader reads, conversion, slicing
    Ontology {
        #[command(subcommand)]
        action: OntologyAction,
    },

    /// Catalog tools for document extraction: records an extraction model links names to
    Catalog {
        #[command(subcommand)]
        action: CatalogAction,
    },

    /// Developer memory — store and recall facts, decisions, constraints
    Memory {
        #[command(subcommand)]
        action: MemoryAction,
    },

    /// Model Context Protocol (MCP) server
    Mcp {
        #[command(subcommand)]
        action: McpAction,
    },

    /// Search the embedded, version-pinned Fluree documentation
    Docs {
        #[command(subcommand)]
        action: DocsAction,
    },

    /// Turn a folder of documents into a searchable graph: structure, chunks, embeddings
    Doc {
        #[command(subcommand)]
        action: DocAction,
    },

    /// Manage Apache Iceberg table connections
    Iceberg {
        #[command(subcommand)]
        action: IcebergAction,
    },

    /// Manage SQL graph sources (R2RML over a Trino-protocol endpoint)
    Sql {
        #[command(subcommand)]
        action: SqlAction,
    },

    /// Manage API graph sources (properties read from a JSON API as a query runs)
    Api {
        #[command(subcommand)]
        action: ApiAction,
    },

    /// Manage Delta Lake graph sources (R2RML over Delta tables)
    Delta {
        #[command(subcommand)]
        action: DeltaAction,
    },

    /// Materialize a native twin ledger from a virtual (R2RML-over-Iceberg) graph source
    ///
    /// Bulk-builds every triple, verifies it against the source, and writes it
    /// as a native ledger or a .flpack pack.
    ///
    /// MACHINE-SAFETY: the default posture is co-resident-tolerant (a modest
    /// fixed memory budget + low parallelism, NOT own-the-box auto-sizing).
    /// Raise it explicitly with `--memory-budget-mb` / `--parallelism`, or pass
    /// `--max-performance` on a cleared machine to auto-size to the host.
    ///
    /// PARALLELISM: `--parallelism` sizes the produce-side worker pool — that
    /// many threads render + encode table batches concurrently (it also bounds the
    /// concurrent snapshot pins and FK pre-index scans). Default 2 (co-resident).
    ///
    /// BUDGET MODEL: `--memory-budget-mb` scales the chunk size; below 2GB the
    /// chunk is ~budget×0.6 / working-set, clamped to [16, 128] MB. Peak produce
    /// RAM ≈ parallelism × chunk × ~2.5 (one chunk buffer + encoding sink per
    /// worker) plus the FK parent index. That parent index — held resident for
    /// the whole build — is CHARGED against the budget (up to ~50% of it) and the
    /// build FAILS LOUD if it would overflow, rather than silently OOM the host.
    /// Verify is memory-bounded in both modes: peak is O(sampled subjects) for
    /// `quick` and O(one external-sort run) for `full`.
    Materialize {
        /// The virtual graph-source id to materialize (e.g. `dw-gs:main`).
        graph_source: String,

        /// Name for the twin ledger. Defaults to the graph-source id with a
        /// `-twin` suffix (the `:branch` is preserved).
        #[arg(long)]
        into: Option<String>,

        /// Output form: `pack` (a .flpack file, the default), `ledger` (a local
        /// native ledger, left registered), or `s3` (direct-S3 CAS publish —
        /// not yet supported by the file-backed CLI).
        #[arg(long, value_enum, default_value_t = MaterializeOutput::Pack)]
        output: MaterializeOutput,

        /// Destination path for `--output pack` (default: `<twin>.flpack` in the
        /// current directory).
        #[arg(long)]
        output_path: Option<PathBuf>,

        /// Verification depth run against the built twin before it is announced.
        /// `quick` (default): per-class instance counts + a seeded sample of 3
        /// subjects per class, compared against the build's OWN enumerator — a
        /// SHARED oracle, so it catches ingest/index corruption but NOT enumerator
        /// logic bugs (a bug appears identically on both sides). `full`: a
        /// whole-twin triple diff against the source (strongest; ~one extra full
        /// source read). A failed gate drops the twin and exits non-zero.
        #[arg(long, value_enum, default_value_t = MaterializeVerify::Quick)]
        verify: MaterializeVerify,

        /// Own-the-box: auto-size memory/parallelism to the host (~80% RAM).
        /// Only on a cleared machine — the default is deliberately conservative
        /// to stay co-resident-safe.
        #[arg(long)]
        max_performance: bool,

        /// Proceed even if a source table carries Iceberg merge-on-read delete
        /// files (sets `FLUREE_ICEBERG_ALLOW_MOR_DELETES`). The twin is then a
        /// point-in-time snapshot that may include rows a MoR-aware reader would
        /// hide — documented staleness. Default: fail closed.
        #[arg(long)]
        allow_mor_deletes: bool,

        /// No effect; accepted for compatibility. A foreign-key parent join key
        /// that matches more than one parent row gives one edge per distinct
        /// parent subject, as R2RML specifies, so no source is refused for it.
        #[arg(long)]
        allow_duplicate_parent_keys: bool,

        /// Fluree home directory (overrides `$FLUREE_HOME` / the platform data
        /// dir). Where the twin ledger and its storage live.
        #[arg(long)]
        home: Option<PathBuf>,

        /// Scratch directory for `--verify full`'s on-disk spool + external-sort
        /// runs. Defaults to a subdirectory of the twin's `.fluree` storage area.
        /// Point it at fast local scratch if you like — but AVOID a tmpfs `/tmp`
        /// (RAM-backed on many Linux hosts), which would undo full-verify's
        /// bounded-memory design and can spill tens of GB back into RAM on a large
        /// twin. Unused by `--verify quick`.
        #[arg(long)]
        tmp_dir: Option<PathBuf>,
    },
}

/// Output form for `fluree materialize`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum MaterializeOutput {
    /// A `.flpack` pack file (prebuilt commits + index). The default.
    Pack,
    /// A local native ledger, left registered in this home.
    Ledger,
    /// Direct-S3 CAS publish (for packs too large to ship as a file). Not yet
    /// supported by the file-backed CLI.
    S3,
}

/// Verification depth for `fluree materialize`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum MaterializeVerify {
    /// Per-class counts + a seeded 3-subjects-per-class sample, against the build's
    /// own enumerator (a shared oracle). The always-on default.
    Quick,
    /// A full-triple diff of the whole twin against the source. Strongest;
    /// cost roughly a second full source read.
    Full,
}

/// BM25 full-text index subcommands.
#[derive(Subcommand)]
pub enum Bm25Action {
    /// Create a BM25 full-text search index over a ledger
    ///
    /// The indexing query (FQL / JSON-LD) selects the documents and the text
    /// properties to index; it MUST select `@id`. Example indexing query:
    ///   {"@context":{"as":"https://www.w3.org/ns/activitystreams#"},
    ///    "where":{"@id":"?s"},
    ///    "select":{"?s":["@id","as:content","as:name","as:summary"]}}
    #[command(verbatim_doc_comment)]
    Create {
        /// Graph-source name for the index (no ':'). The alias is
        /// `<name>:<branch>` (e.g. `silver-search:main`).
        #[arg(long)]
        name: String,

        /// Source ledger alias to index (e.g. "silver:main").
        #[arg(long)]
        ledger: String,

        /// Branch for the index graph source (default "main").
        #[arg(long, default_value = "main")]
        branch: String,

        /// Inline indexing query (FQL / JSON-LD).
        #[arg(short = 'e', long = "query")]
        query: Option<String>,

        /// Read the indexing query from a file (or pipe it via stdin).
        #[arg(short = 'f', long = "query-file")]
        query_file: Option<PathBuf>,

        /// BM25 k1 (term-frequency saturation). Default 1.2.
        #[arg(long)]
        k1: Option<f64>,

        /// BM25 b (document-length normalization, 0..=1). Default 0.75.
        #[arg(long)]
        b: Option<f64>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Drop (retract) a BM25 full-text index and delete its snapshots.
    Drop {
        /// Index graph-source alias to drop (e.g. "silver-search:main").
        #[arg(long)]
        index: String,

        /// Required flag to confirm deletion
        #[arg(long)]
        force: bool,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Sync a BM25 full-text index up to its source ledger's latest state.
    ///
    /// Incremental when possible — only re-indexes the subjects changed since
    /// the index's stored watermark — falling back to a full rebuild if needed.
    /// A no-op when the index is already current. Run this from a maintenance
    /// job (once per index) to keep search fresh as the source ledger is
    /// materialized/updated — or start the server with `--bm25-auto-sync` to
    /// have it sync on every source commit.
    Sync {
        /// Index graph-source alias to sync (e.g. "silver-search:main").
        #[arg(long)]
        index: String,

        /// Sync through this source-ledger `t` instead of the source's head.
        #[arg(long)]
        t: Option<i64>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// List BM25 full-text indexes with their source ledger and staleness.
    ///
    /// For each index: its alias, the source ledger it covers, the index
    /// watermark (`index_t`), the source ledger's current `t`, and whether the
    /// index is STALE (source advanced past the index). This is what a
    /// maintenance job enumerates to decide which indexes to `sync` — unlike
    /// `fluree list`, it shows the source ledger and staleness. With `--stale`,
    /// print only stale indexes (one alias per line, for scripting a sync loop).
    List {
        /// Print only stale indexes, one alias per line (script-friendly).
        #[arg(long)]
        stale: bool,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },
}

/// Bulk-import options shared by `create --from` and `graph import`.
#[derive(Args, Debug, Clone)]
pub struct ImportArgs {
    /// CSV/Cypher import: how properties on a relationship (edge) are
    /// stored. `annotated` (default) keeps them as RDF 1.2 / LPG
    /// `@annotation` (queryable from Cypher and SPARQL); `plain` drops
    /// them for pure RDF; `nary` (an intermediate node) is not
    /// implemented yet.
    #[arg(long, value_enum, default_value_t = EdgeProperties::Annotated)]
    pub edge_properties: EdgeProperties,

    /// CSV/Cypher import: base IRI namespace for minted ids, predicates,
    /// and classes (e.g. `--base-iri http://ldbc.example/`). CSV defaults
    /// to `http://example.org/`; Cypher defaults to bare names
    /// (namespace 0), which zero-config Cypher queries read directly.
    #[arg(long)]
    pub base_iri: Option<String>,

    /// Chunk size in MB for splitting large Turtle files (0 = derive from memory budget).
    /// Only used when --from points to a .ttl file.
    #[arg(long, default_value_t = 0)]
    pub chunk_size_mb: usize,

    /// Memory budget in MB for bulk import (0 = auto: 80% of system RAM).
    /// Derives chunk size, concurrency limits, and run budget when not set explicitly.
    #[arg(long, default_value_t = 0)]
    pub memory_budget_mb: usize,

    /// Number of parallel parse threads for bulk import.
    /// 0 = auto (most logical cores, capped to fit the memory budget).
    /// Explicit values are honored as-is (not capped), floored at 1.
    #[arg(long, default_value_t = 0)]
    pub parallelism: usize,

    /// Namespace that salts the blank-node ids this import mints.
    /// Defaults to the ledger id (with `graph import`, the ledger id and
    /// the graph IRI), so importing one source tree twice gives disjoint
    /// blank nodes. Pass the same value to both imports to make them mint
    /// IDENTICAL ids instead — for a rebuild-and-diff, a sharded load of
    /// one logical dataset, or a staging/production pair you want to
    /// compare node-for-node. Any string; two imports match iff they agree
    /// on it.
    #[arg(long)]
    pub skolem_namespace: Option<String>,
}

impl ImportArgs {
    /// The import's options, falling back to the global `--memory-budget-mb`
    /// and `--parallelism` where these leave them at 0.
    pub fn opts(
        self,
        global_memory_budget_mb: usize,
        global_parallelism: usize,
    ) -> crate::commands::create::ImportOpts {
        let or_global = |own: usize, global: usize| if own > 0 { own } else { global };
        crate::commands::create::ImportOpts {
            memory_budget_mb: or_global(self.memory_budget_mb, global_memory_budget_mb),
            parallelism: or_global(self.parallelism, global_parallelism),
            chunk_size_mb: self.chunk_size_mb,
            skolem_namespace: self.skolem_namespace,
            edge_policy: self.edge_properties.into(),
            base_iri: self.base_iri,
        }
    }
}

/// Named-graph subcommands.
#[derive(Subcommand)]
pub enum GraphAction {
    /// List the user-defined named graphs registered on a branch
    ///
    /// Reads the `named-graphs` section of the standard `info` payload
    /// for the targeted branch and, by default, hides the default graph
    /// and the system `txn-meta` / `config` graphs. Pass
    /// `--include-system` to show all four kinds.
    ///
    /// Examples:
    ///   fluree graph list
    ///   fluree graph list --ledger mydb:feature-x
    ///   fluree graph list --ledger mydb --remote origin
    ///   fluree graph list --ledger mydb --include-system --json
    #[command(verbatim_doc_comment)]
    List {
        /// Ledger identifier (e.g. "mydb" or "mydb:feature-x").
        /// Defaults to the active ledger.
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// List graphs on a remote server (by remote name, e.g. "origin")
        #[arg(long)]
        remote: Option<String>,

        /// Emit the filtered `named-graphs` JSON array instead of a table.
        /// The same `--include-system` filter applies as for the table view.
        #[arg(long)]
        json: bool,

        /// Include the default graph and the system `txn-meta` / `config`
        /// graphs in the output. Off by default.
        #[arg(long)]
        include_system: bool,
    },

    /// Bulk-import data into a new named graph of an existing ledger
    ///
    /// Runs the `fluree create --from` pipeline, continuing the ledger's
    /// commits: every statement in the source lands in <IRI>, which must be
    /// new to the ledger. IRIs and strings the ledger already holds keep
    /// their identity, so the graph joins with the rest of the ledger. The
    /// ledger's index is extended rather than rebuilt.
    ///
    /// The source holds default-graph data: Turtle, N-Triples, JSON-LD,
    /// JSONL/NDJSON (optionally .gz/.zst), or CSV / Cypher, as a file or a
    /// directory. TriG and N-Quads are refused, since they name graphs of
    /// their own.
    ///
    /// A ledger with commits after its index is indexed first. Writes to
    /// the ledger wait until the import finishes. With a local server
    /// running, the import runs on the server (a single file); pass
    /// --direct only when no server holds the storage.
    ///
    /// Examples:
    ///   fluree graph import http://example.org/graph/products --from products/
    ///   fluree graph import urn:example:payroll --from payroll.ttl.gz --ledger mydb
    ///   fluree graph import urn:example:payroll --from payroll.ttl --ledger mydb --remote origin
    #[command(verbatim_doc_comment)]
    Import {
        /// Full IRI of the new named graph.
        iri: String,

        /// File or directory to import.
        #[arg(long)]
        from: PathBuf,

        /// Ledger identifier (e.g. "mydb" or "mydb:feature-x").
        /// Defaults to the active ledger.
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Import on a remote server (by remote name, e.g. "origin"). The
        /// server must offer source uploads into a graph; `--from` must be
        /// a single file.
        #[arg(long)]
        remote: Option<String>,

        #[command(flatten)]
        import: ImportArgs,
    },

    /// Drop a named graph from a single branch of a ledger
    ///
    /// SPARQL `DROP GRAPH`: one new commit, after which the graph and its
    /// history are no longer queryable — a query `as-of` an earlier `t`
    /// naming it is refused. The commits that wrote it keep its facts, so
    /// a branch from before the drop still has them. Writing to the IRI
    /// again starts the graph afresh. Use `CLEAR GRAPH` (SPARQL) to
    /// retract the facts and keep their history instead.
    ///
    /// Refuses the default graph and the system `txn-meta` / `config`
    /// graphs.
    ///
    /// Examples:
    ///   fluree graph drop urn:example:org/payroll --ledger mydb
    ///   fluree graph drop urn:example:org/payroll --ledger mydb:feature-x
    ///   fluree graph drop urn:example:org/payroll --ledger mydb --remote origin
    #[command(verbatim_doc_comment)]
    Drop {
        /// Full IRI of the named graph to drop.
        iri: String,

        /// Ledger identifier (e.g. "mydb" or "mydb:feature-x").
        /// Defaults to the active ledger.
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Execute against a remote server (by remote name, e.g. "origin")
        #[arg(long)]
        remote: Option<String>,
    },
}

/// Dropped-ledger subcommands. A dropped ledger is named by its instance id,
/// since a new ledger may already hold the name it was dropped under.
#[derive(Subcommand)]
pub enum DroppedAction {
    /// List dropped ledgers, most recently dropped first
    List {
        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Restore a dropped ledger under the name it was dropped under
    Restore {
        /// Instance id of the dropped ledger (from `fluree dropped list`)
        instance: String,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Delete a dropped ledger's data (irreversible)
    Purge {
        /// Instance id of the dropped ledger (from `fluree dropped list`)
        instance: String,

        /// Required flag to confirm deletion
        #[arg(long)]
        force: bool,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Delete stored data that no ledger or dropped ledger owns (irreversible)
    Sweep {
        /// Only list what would be deleted
        #[arg(long, conflicts_with = "force")]
        dry_run: bool,

        /// Required flag to confirm deletion
        #[arg(long)]
        force: bool,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },
}

/// Reasoning-index subcommands.
#[derive(Subcommand)]
pub enum ReasoningIndexesAction {
    /// Register a reasoning program for persistence
    Register {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Reasoning modes, as a query's `reasoning` key (e.g. `owl2rl`)
        #[arg(long, conflicts_with = "program")]
        reasoning: Option<String>,

        /// The whole program as JSON: the reasoning keys a query would carry
        /// (`reasoning`, `rules`, `ontology`, `reasoningTime`, `@context`),
        /// plus an optional `graph` IRI to reason against
        #[arg(long)]
        program: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Show the branch's reasoning indexes
    List {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Bring the branch's reasoning indexes up to its current commit now
    Refresh {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Refresh only this index (its id)
        #[arg(long)]
        index: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Stop an index from being served or refreshed
    Retire {
        /// The index's id
        index: String,

        /// Ledger name (defaults to active ledger)
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },
}

/// Branch subcommands.
#[derive(Subcommand)]
pub enum BranchAction {
    /// Create a new branch
    Create {
        /// New branch name (e.g., "dev", "feature-x")
        name: String,

        /// Ledger name (defaults to active ledger)
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Source branch to create from (defaults to "main")
        #[arg(long)]
        from: Option<String>,

        /// Point on the source branch to branch at (defaults to its HEAD).
        ///
        /// Same spellings as `query --at`: `t:<N>` (transaction number),
        /// `t:latest`/`latest`, `time:<ISO-8601>` (commit event time; `iso:` is
        /// an alias), `recorded:<ISO-8601>` (the wall-clock time the commit was
        /// recorded), and `commit:<prefix>` (hex digest, min 6 chars). A bare
        /// transaction number, ISO-8601 timestamp, commit prefix, or full CID
        /// also works; a bare integer is read as a transaction number, so use
        /// `commit:<prefix>` to force a prefix that is all digits. The branch
        /// starts at the commit `query --at` with the same value would read.
        #[arg(long)]
        at: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Drop a branch
    Drop {
        /// Branch name to drop (e.g., "dev", "feature-x")
        name: String,

        /// Ledger name (defaults to active ledger)
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// List all branches
    List {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// List branches on a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Rebase a branch onto its source branch's current HEAD
    Rebase {
        /// Branch name to rebase (e.g., "dev", "feature-x")
        name: String,

        /// Ledger name (defaults to active ledger)
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Conflict resolution strategy (default: "take-both")
        /// Options: take-both, abort, take-source (theirs), take-branch (ours), skip
        #[arg(long, default_value = "take-both")]
        strategy: String,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Merge a branch into another branch
    Merge {
        /// Source branch name to merge from (e.g., "dev", "feature-x")
        source: String,

        /// Target branch to merge into (defaults to source's parent branch)
        #[arg(long)]
        target: Option<String>,

        /// Conflict resolution strategy (default: "take-both")
        /// Options: take-both, abort, take-source, take-branch
        #[arg(long, default_value = "take-both")]
        strategy: String,

        /// Ledger name (defaults to active ledger)
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Show a read-only merge preview between two branches
    ///
    /// Returns the rich diff (commits ahead/behind, conflict keys,
    /// fast-forward eligibility) without mutating any state.
    Diff {
        /// Source branch name (e.g., "dev", "feature-x")
        source: String,

        /// Target branch (defaults to source's parent branch)
        #[arg(long)]
        target: Option<String>,

        /// Cap on per-side commit list (default: 50 in CLI; 500 over HTTP).
        /// Pass 0 for unbounded (local mode only).
        #[arg(long, default_value_t = 50)]
        max_commits: usize,

        /// Cap on conflict keys returned (default: 50).
        /// Pass 0 for unbounded (local mode only).
        #[arg(long, default_value_t = 50)]
        max_conflict_keys: usize,

        /// Skip the conflict computation when only counts are needed
        #[arg(long)]
        no_conflicts: bool,

        /// Include source/target values for returned conflict keys
        #[arg(long)]
        conflict_details: bool,

        /// Strategy used to annotate conflict resolution labels
        /// Options: take-both, abort, take-source, take-branch
        #[arg(long)]
        strategy: Option<String>,

        /// Include the aggregate netted change set the merge would apply
        /// (git-diff-style rollup, grouped by subject)
        #[arg(long)]
        changes: bool,

        /// Cap on change entries returned, counted in flakes and cut at
        /// subject boundaries (default: 500). Pass 0 for unbounded
        /// (local mode only). Implies --changes.
        #[arg(long)]
        max_changes: Option<usize>,

        /// Show only net change counts, no per-fact payload. Implies --changes.
        #[arg(long)]
        stat: bool,

        /// Pagination cursor: only subjects sorting strictly after this full
        /// IRI (from a previous run's next_cursor). Implies --changes.
        #[arg(long)]
        changes_after: Option<String>,

        /// Skip SHACL validation of the merged state. Validation runs by
        /// default and its outcome folds into `mergeable`.
        #[arg(long)]
        no_validate: bool,

        /// Emit the raw JSON preview instead of a human-readable summary
        #[arg(long)]
        json: bool,

        /// Ledger name (defaults to active ledger)
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Revert one or more commits by writing a new commit that undoes them
    ///
    /// Accepts either a list of positional commit references (cherry-pick
    /// style) or `--from`/`--to` to revert a git-style range. Each commit
    /// reference may be a `t:N` or bare transaction number, a `commit:<prefix>`
    /// or bare hex digest prefix, or a full commit ID — same forms accepted by
    /// `branch create --at`.
    Revert {
        /// Commits to revert (positional). May appear once for the
        /// single-commit case or multiple times for cherry-pick. Mutually
        /// exclusive with `--from`/`--to`.
        commits: Vec<String>,

        /// Range start (exclusive). Requires `--to`. Mutually exclusive with
        /// positional commits.
        #[arg(long, requires = "to")]
        from: Option<String>,

        /// Range end (inclusive). Requires `--from`. Mutually exclusive with
        /// positional commits.
        #[arg(long, requires = "from")]
        to: Option<String>,

        /// Branch the revert commit will be written to (defaults to active branch)
        #[arg(long)]
        branch: Option<String>,

        /// Conflict resolution strategy (default: "abort")
        /// Options: abort, take-source, take-branch
        #[arg(long, default_value = "abort")]
        strategy: String,

        /// Show what the revert would do without writing a commit. Returns
        /// the resolved commit list, conflict count, and whether the chosen
        /// strategy would let it proceed.
        #[arg(long)]
        preview: bool,

        /// With `--preview`: skip SHACL validation of the inverted state.
        /// Validation runs by default and folds into `revertable`.
        #[arg(long)]
        no_validate: bool,

        /// When `--preview` is set: emit the raw JSON `RevertPreview`
        /// instead of a human-readable summary.
        #[arg(long)]
        json: bool,

        /// Ledger name (defaults to active ledger)
        #[arg(short = 'l', long)]
        ledger: Option<String>,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },
}

/// Where an `encryption` command runs.
#[derive(clap::Args, Debug, Clone)]
pub struct EncryptionTarget {
    /// Execute against a remote server (by remote name, e.g., "origin")
    #[arg(long)]
    pub remote: Option<String>,

    /// Run directly against the storage a connection config (JSON-LD)
    /// describes; the config must list every key involved
    #[arg(long, value_name = "PATH", conflicts_with = "remote")]
    pub connection_config: Option<PathBuf>,

    /// Print the raw JSON response
    #[arg(long)]
    pub json: bool,
}

#[derive(Subcommand, Debug)]
pub enum EncryptionAction {
    /// Show the held key ids and the rotation record, if any
    Status {
        #[command(flatten)]
        target: EncryptionTarget,
    },

    /// Start (or resume) a rotation off `--retire` onto the current key
    Rotate {
        /// Id of the key being retired
        #[arg(long)]
        retire: u32,

        /// Count what would be rewritten without writing anything
        #[arg(long)]
        dry_run: bool,

        /// Limit the sweep to one ledger (name or branch-qualified id)
        #[arg(long)]
        ledger: Option<String>,

        /// Throttle rewrites, e.g. "50mb" per second
        #[arg(long, value_name = "BYTES/S")]
        rate: Option<String>,

        /// Poll status until the sweep stops, printing progress
        #[arg(long)]
        wait: bool,

        #[command(flatten)]
        target: EncryptionTarget,
    },

    /// Resume the rotation the record describes
    Resume {
        /// Poll status until the sweep stops, printing progress
        #[arg(long)]
        wait: bool,

        #[command(flatten)]
        target: EncryptionTarget,
    },

    /// Pause the running sweep after its next blob
    Pause {
        #[command(flatten)]
        target: EncryptionTarget,
    },

    /// Cancel the running sweep; the next rotate starts over
    Cancel {
        #[command(flatten)]
        target: EncryptionTarget,
    },

    /// Count blobs still on a retiring key and stamp the record
    Verify {
        /// Id of the key being retired
        #[arg(long)]
        retire: u32,

        #[command(flatten)]
        target: EncryptionTarget,
    },

    /// Print a fresh base64 AES-256 key for AES256Key / AES256Keys
    GenerateKey,
}

/// Where a backup repository is, and the key it is encrypted under.
#[cfg(feature = "server")]
#[derive(clap::Args, Clone)]
pub struct BackupRepoArgs {
    /// The repository: a folder, or `s3://bucket/prefix`
    #[arg(long, value_name = "LOCATION", required_unless_present = "repo_config")]
    pub repo: Option<String>,

    /// Endpoint of an S3-compatible service holding the repository
    #[arg(long, value_name = "URL")]
    pub repo_endpoint: Option<String>,

    /// Key everything in the repository is encrypted under: 32 bytes in
    /// base64, as `fluree encryption generate-key` prints. Give the same
    /// one to every command, here or in FLUREE_BACKUP_KEY
    #[arg(long, value_name = "KEY")]
    pub repo_key: Option<String>,

    /// The repository as a connection config (JSON-LD), in place of --repo
    /// and --repo-key: for a set of keys, or other S3 settings
    #[arg(
        long,
        value_name = "PATH",
        conflicts_with_all = ["repo", "repo_endpoint", "repo_key"]
    )]
    pub repo_config: Option<PathBuf>,
}

#[cfg(feature = "server")]
impl std::fmt::Debug for BackupRepoArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupRepoArgs")
            .field("repo", &self.repo)
            .field("repo_endpoint", &self.repo_endpoint)
            .field("repo_key", &self.repo_key.as_ref().map(|_| "<redacted>"))
            .field("repo_config", &self.repo_config)
            .finish()
    }
}

/// The store a cluster's nodes keep their ledgers in, as the server is
/// configured with it.
#[cfg(feature = "server")]
#[derive(clap::Args, Debug, Clone)]
pub struct BackupStoreArgs {
    /// The cluster's storage folder (the server's --storage-path)
    #[arg(
        long,
        value_name = "DIR",
        required_unless_present = "connection_config"
    )]
    pub storage_path: Option<PathBuf>,

    /// The server's connection config (JSON-LD), for S3 storage
    #[arg(long, value_name = "PATH", conflicts_with = "storage_path")]
    pub connection_config: Option<PathBuf>,
}

/// How to reach a cluster's admin routes.
#[cfg(feature = "server")]
#[derive(clap::Args, Debug, Clone)]
pub struct BackupClusterArgs {
    /// Admin URL of a cluster member's private listener
    /// (e.g. http://node-1:9090). Repeat for each member; the leader
    /// answers.
    #[arg(long = "cluster", value_name = "URL", required = true)]
    pub members: Vec<String>,

    /// Bearer token for the admin routes, when the server requires one
    #[arg(long, env = "FLUREE_ADMIN_TOKEN", hide_env_values = true)]
    pub admin_token: Option<String>,
}

/// `backup` subcommands.
#[cfg(feature = "server")]
#[derive(Subcommand, Debug)]
pub enum BackupAction {
    /// Create an empty repository
    Init {
        #[command(flatten)]
        repo: BackupRepoArgs,

        /// How many days back a restore can reach: a checkpoint expires
        /// once the one after it is older than this (the newest is always
        /// kept). Default: keep every checkpoint.
        #[arg(long)]
        keep_days: Option<u32>,
    },

    /// Change how long the repository keeps checkpoints
    Policy {
        #[command(flatten)]
        repo: BackupRepoArgs,

        /// How many days back a restore can reach: a checkpoint expires
        /// once the one after it is older than this
        #[arg(long, required_unless_present = "keep_all")]
        keep_days: Option<u32>,

        /// Keep every checkpoint
        #[arg(long, conflicts_with = "keep_days")]
        keep_all: bool,
    },

    /// Back up the cluster: take a checkpoint, copy what changed, publish it,
    /// then expire and collect by the repository's policy
    Run {
        #[command(flatten)]
        repo: BackupRepoArgs,

        #[command(flatten)]
        store: BackupStoreArgs,

        #[command(flatten)]
        cluster: BackupClusterArgs,

        /// Publish without expiring or collecting
        #[arg(long)]
        no_collect: bool,

        /// Stop copying after this long (e.g. 14m, 2h) and exit with code
        /// 5. The next run continues where this one stopped.
        #[arg(long, value_name = "DURATION")]
        time_limit: Option<String>,

        /// Back up a cluster whose storage is encrypted into a repository
        /// that is not
        #[arg(long)]
        allow_plaintext: bool,

        /// Print the report as JSON
        #[arg(long)]
        json: bool,
    },

    /// Bring the repository's permanent erasures and removals up to date,
    /// without a backup. Every run does this; between runs it shortens how
    /// long an erasure is known to the cluster alone
    SyncErasures {
        #[command(flatten)]
        repo: BackupRepoArgs,

        #[command(flatten)]
        store: BackupStoreArgs,

        /// Sync from a cluster whose storage is encrypted into a repository
        /// that is not
        #[arg(long)]
        allow_plaintext: bool,

        /// Print the result as JSON
        #[arg(long)]
        json: bool,
    },

    /// List the repository's checkpoints and jobs
    List {
        #[command(flatten)]
        repo: BackupRepoArgs,

        /// Print the repository state as JSON
        #[arg(long)]
        json: bool,
    },

    /// Restore a checkpoint into a new cluster whose store is empty
    Restore {
        #[command(flatten)]
        repo: BackupRepoArgs,

        /// The new cluster's store
        #[command(flatten)]
        store: BackupStoreArgs,

        #[command(flatten)]
        cluster: BackupClusterArgs,

        /// The checkpoint to restore. Default: the newest.
        #[arg(long)]
        checkpoint: Option<String>,

        /// Restore an encrypted repository into a cluster whose storage is
        /// not encrypted
        #[arg(long)]
        allow_plaintext: bool,

        /// Print the report as JSON
        #[arg(long)]
        json: bool,
    },

    /// Drop a job whose run stopped and that no later run should finish,
    /// such as a restore you are giving up. Refuses a job whose lease is
    /// live. A restore is aborted in its cluster first, which drops what the
    /// restore staged; one the cluster already installed is not aborted
    Abort {
        #[command(flatten)]
        repo: BackupRepoArgs,

        /// The job's id, as `fluree backup list` shows it
        job: String,

        /// For a restore: admin URL of a member of the cluster it restores
        /// into. Repeat for each member; the leader answers.
        #[arg(long = "cluster", value_name = "URL")]
        members: Vec<String>,

        /// Bearer token for the admin routes, when the server requires one
        #[arg(long, env = "FLUREE_ADMIN_TOKEN", hide_env_values = true)]
        admin_token: Option<String>,

        /// For a restore into a cluster you are discarding: drop the job
        /// without asking the cluster, so whether it installed stays unknown
        #[arg(long, conflicts_with = "members")]
        repository_only: bool,
    },
}

/// `cluster` subcommands.
///
/// Wraps the Fluree server's private `/cluster/*` admin endpoints
/// for bootstrapping and managing a Raft cluster. All commands take
/// an admin URL pointing at the VPC-internal listener (`--addr` for
/// the target node, `--leader` for ops that must run on the
/// leader). The endpoints carry no auth — the CLI assumes the
/// operator is reaching them over a private network or SSH tunnel.
#[cfg(feature = "server")]
#[derive(Subcommand)]
pub enum ClusterAction {
    /// Bootstrap a fresh single-node cluster on this node. Run once
    /// on the seed node — it auto-elects itself leader. Subsequent
    /// peers are added with `add` followed by `promote`.
    Init {
        /// Admin URL of the seed node (e.g., http://node-1:9090).
        #[arg(long)]
        addr: String,
        /// This node's id. Must be unique in the cluster and stable
        /// across restarts.
        #[arg(long)]
        node_id: u64,
        /// This node's inter-node Raft RPC URL
        /// (e.g. http://node-1:9090/raft).
        #[arg(long)]
        raft_url: String,
        /// This node's client-facing URL — used by other nodes
        /// when forwarding client requests to this leader
        /// (e.g. http://node-1:8080).
        #[arg(long)]
        client_url: String,
    },

    /// Add a non-voting peer (learner) to the cluster. Issue
    /// against the leader. The new node replicates the log until
    /// caught up, then can be promoted to a voter with
    /// `cluster promote`.
    Add {
        /// Admin URL of the cluster leader.
        #[arg(long)]
        leader: String,
        /// Id for the new peer.
        #[arg(long)]
        node_id: u64,
        /// New peer's inter-node Raft RPC URL.
        #[arg(long)]
        raft_url: String,
        /// New peer's client-facing URL.
        #[arg(long)]
        client_url: String,
        /// Wait for the learner to catch up to the leader's log
        /// before returning. Default: true (the safe choice for
        /// orchestration scripts that immediately follow up with
        /// `promote`).
        #[arg(long, default_value_t = true)]
        blocking: bool,
    },

    /// Change the cluster's voting membership — promotes learners
    /// to voters or demotes / removes existing voters. Issue
    /// against the leader.
    Promote {
        /// Admin URL of the cluster leader.
        #[arg(long)]
        leader: String,
        /// New voter set, comma-separated (e.g., `1,2,3`).
        #[arg(long, value_delimiter = ',')]
        members: Vec<u64>,
        /// Keep voters dropped from `--members` as learners.
        /// Default: removed entirely.
        #[arg(long)]
        retain: bool,
    },

    /// Snapshot cluster state (current leader, term, voters,
    /// learners, last applied index). Any node's admin URL works.
    Status {
        /// Admin URL of the node to query.
        #[arg(long)]
        addr: String,
    },
}

/// Governance model subcommands.
#[derive(Subcommand)]
pub enum ModelAction {
    /// Access control — compile intent into ledger policies
    Access {
        #[command(subcommand)]
        action: ModelAccessAction,
    },

    /// Entity definitions — author SHACL shapes (the single source of truth
    /// that access profiles, validation, and codegen derive from)
    Entity {
        #[command(subcommand)]
        action: ModelEntityAction,
    },

    /// Class hierarchy — RDFS subclass relations (the reasoning facet's
    /// vocabulary; entailment follows rdfs:subClassOf in query and policy)
    Class {
        #[command(subcommand)]
        action: ModelClassAction,
    },
}

/// Class-facet subcommands of `fluree model`.
#[derive(Subcommand)]
pub enum ModelClassAction {
    /// Define (or update) a class and its place in the hierarchy
    Define {
        /// Target dataset (ledger alias)
        dataset: String,

        /// Class IRI (absolute, e.g. https://example.org/Lead)
        #[arg(long)]
        class: String,

        /// Parent class IRI (repeatable) — becomes rdfs:subClassOf
        #[arg(long = "subclass-of")]
        subclass_of: Vec<String>,

        /// Remove ALL parents (deletes every rdfs:subClassOf edge). With
        /// RDFS entailment, a stale parent widens every grant on it — use
        /// this to sever the hierarchy; --subclass-of cannot express empty.
        #[arg(long = "clear-subclass-of", conflicts_with = "subclass_of")]
        clear_subclass_of: bool,

        /// Human label for the class
        #[arg(long)]
        label: Option<String>,

        /// Print the compiled JSON-LD without transacting
        #[arg(long)]
        dry_run: bool,

        /// Remote to run against
        #[arg(long)]
        remote: Option<String>,
    },

    /// Show the class hierarchy on a dataset (policy classes excluded)
    Show {
        /// Target dataset (ledger alias)
        dataset: String,

        /// Remote to run against
        #[arg(long)]
        remote: Option<String>,
    },
}

/// Entity-facet subcommands of `fluree model`.
#[derive(Subcommand)]
pub enum ModelEntityAction {
    /// Define (or update) an entity: compiles to a SHACL node shape
    ///
    /// NOTE: Fluree enforces SHACL at transaction time only where the ledger
    /// config enables it (`f:shaclEnabled true`) — defining an entity does not
    /// by itself activate validation for its class.
    Define {
        /// Target dataset (ledger alias)
        dataset: String,

        /// Entity class IRI (absolute, e.g. https://example.org/Lead)
        #[arg(long)]
        entity: String,

        /// Property spec: "<iri> [string|integer|decimal|boolean|date|datetime|iri] [required] [in[v1,v2,...]]"
        /// (repeatable; type omitted = untyped)
        #[arg(long = "property", required = true)]
        properties: Vec<String>,

        /// Human label for the class
        #[arg(long)]
        label: Option<String>,

        /// Closed shape: instances may carry ONLY the declared properties
        /// (rdf:type excepted). Recommended for app-writable entities —
        /// validation owns the property surface, so access grants stay
        /// thin class policies.
        #[arg(long)]
        closed: bool,

        /// Print the compiled JSON-LD without transacting
        #[arg(long)]
        dry_run: bool,

        /// Remote to run against
        #[arg(long)]
        remote: Option<String>,
    },

    /// Show entity definitions (SHACL node shapes) on a dataset
    Show {
        /// Target dataset (ledger alias)
        dataset: String,

        /// Remote to run against
        #[arg(long)]
        remote: Option<String>,
    },
}

/// Access-facet subcommands of `fluree model`.
#[derive(Subcommand)]
pub enum ModelAccessAction {
    /// Enable an access profile on a dataset (emits thin verb policies)
    ///
    /// Declares WHO may cause which state transitions on a class, in the
    /// engine's own vocabulary: read → a view policy; write → view +
    /// create/update/delete on the class; intake → create-only. Verb
    /// semantics are exact (class targeting matches pre ∪ post state and
    /// rdf:type writes match the class they mint), so no property
    /// allow-list is needed — the property SURFACE of the class belongs
    /// to its SHACL shape (`model entity define --closed`). Re-running is
    /// idempotent (deterministic policy ids); there is no stored intent
    /// node and nothing to sync.
    Enable {
        /// Target dataset (ledger alias)
        dataset: String,

        /// Profile: read | write | intake
        #[arg(long)]
        profile: String,

        /// Target class IRI whose instances the profile governs (absolute,
        /// e.g. https://example.org/Lead) — compiles to f:onClass
        #[arg(long)]
        class: String,

        /// Optional COLUMN narrowing for the write policy (absolute IRIs):
        /// the grant covers only these properties of the class ("may edit
        /// status of Leads, nothing else"). Omit for whole-instance access.
        #[arg(long = "property")]
        properties: Vec<String>,

        /// Policy class IRI override (default: {class}/access/{profile}).
        /// The policy class is the assignment unit grants and tokens carry
        /// — how a request selects its policy set, not a data restriction.
        #[arg(long)]
        policy_class: Option<String>,

        /// Attach the policy class to this space's grant on the dataset
        /// (hosted stacks; requires --remote). Merges with existing classes.
        #[arg(long)]
        space: Option<String>,

        /// Relationship gate (read profile only): a SPARQL property path
        /// from the requesting identity to the instance, with angle-bracketed
        /// IRIs. e.g. "^<https://example.org/owner>" (I see what I own) or
        /// "<https://example.org/memberOf>/^<https://example.org/team>"
        /// (I see entities whose team I'm a member of). Stored verbatim in
        /// the policy via the engine's @path context term.
        #[arg(long)]
        connected: Option<String>,

        /// Print the compiled JSON-LD without transacting
        #[arg(long)]
        dry_run: bool,

        /// Remote to run against
        #[arg(long)]
        remote: Option<String>,
    },

    /// Disable an access profile: delete its compiled policies from the
    /// dataset and optionally detach the policy class from a space grant
    ///
    /// The inverse of `enable`. Identify the policy class either the same
    /// way it was enabled (--profile + --class, deriving the default
    /// {class}/access/{profile} id) or explicitly via --policy-class.
    /// Deletes the policy class node and its owned policy nodes
    /// ({policy-class}/view, {policy-class}/write) in one transaction.
    /// With --space/--remote, first removes the policy class from the
    /// space's grant on the dataset (other classes on the grant survive;
    /// the grant itself and its access level are left in place).
    Disable {
        /// Target dataset (ledger alias)
        dataset: String,

        /// Profile the policy class was enabled with (with --class):
        /// read | write | intake. Not needed with --policy-class.
        #[arg(long)]
        profile: Option<String>,

        /// Class IRI the profile was enabled on (with --profile).
        /// Not needed with --policy-class.
        #[arg(long)]
        class: Option<String>,

        /// Policy class IRI to disable (overrides --profile/--class
        /// derivation; required if enable used a --policy-class override)
        #[arg(long)]
        policy_class: Option<String>,

        /// Detach the policy class from this space's grant on the dataset
        /// (hosted stacks; requires --remote)
        #[arg(long)]
        space: Option<String>,

        /// Print the delete transaction without transacting
        #[arg(long)]
        dry_run: bool,

        /// Remote to run against
        #[arg(long)]
        remote: Option<String>,
    },

    /// Show compiled access policies on a dataset (grouped by policy class)
    Show {
        /// Target dataset (ledger alias)
        dataset: String,

        /// Remote to run against
        #[arg(long)]
        remote: Option<String>,
    },
}

/// Memory subcommands.
#[derive(Subcommand)]
pub enum MemoryAction {
    /// Deprecated: use `fluree mcp init --toolsets memory`. Hidden back-compat
    /// alias — registers the memory MCP server with detected/selected IDEs. The
    /// store is now created lazily on first use, so there is nothing to
    /// initialize up front.
    #[command(hide = true)]
    Init {
        /// Target IDE (auto-detected if omitted)
        #[arg(long)]
        ide: Option<String>,

        /// Accepted for back-compat; no longer affects behavior.
        #[arg(long, short = 'y', hide = true)]
        yes: bool,

        /// Accepted for back-compat; no longer affects behavior.
        #[arg(long, hide = true)]
        no_mcp: bool,
    },

    /// Store a new memory
    Add {
        /// Memory kind: fact, decision, constraint
        #[arg(long, default_value = "fact")]
        kind: String,

        /// Content text (or provide via --file or stdin)
        #[arg(long)]
        text: Option<String>,

        /// Tags for categorization (comma-separated)
        #[arg(long, value_delimiter = ',')]
        tags: Vec<String>,

        /// File/artifact references (comma-separated)
        #[arg(long, value_delimiter = ',')]
        refs: Vec<String>,

        /// Severity for constraints: must, should, prefer
        #[arg(long)]
        severity: Option<String>,

        /// Scope: repo (default) or user
        #[arg(long)]
        scope: Option<String>,

        /// Why this memory exists (available on any kind)
        #[arg(long)]
        rationale: Option<String>,

        /// Alternatives considered (comma-separated)
        #[arg(long)]
        alternatives: Option<String>,

        /// Output format: text or json
        #[arg(long, default_value = "text")]
        format: String,
    },

    /// Recall relevant memories for a query
    Recall {
        /// Search query
        query: String,

        /// Maximum number of results
        #[arg(long, short = 'n', default_value_t = 3)]
        limit: usize,

        /// Skip the first N results (for pagination)
        #[arg(long, default_value_t = 0)]
        offset: usize,

        /// Filter by kind
        #[arg(long)]
        kind: Option<String>,

        /// Filter by tag(s) (comma-separated)
        #[arg(long, value_delimiter = ',')]
        tags: Vec<String>,

        /// Filter by scope: repo or user
        #[arg(long)]
        scope: Option<String>,

        /// Output format: text, json, or context (XML for LLM)
        #[arg(long, default_value = "text")]
        format: String,
    },

    /// Update (supersede) an existing memory
    Update {
        /// ID of the memory to update
        id: String,

        /// New content text
        #[arg(long)]
        text: Option<String>,

        /// New tags (replaces all existing tags)
        #[arg(long, value_delimiter = ',')]
        tags: Option<Vec<String>>,

        /// New artifact refs (replaces all existing refs)
        #[arg(long, value_delimiter = ',')]
        refs: Option<Vec<String>>,

        /// Output format: text or json
        #[arg(long, default_value = "text")]
        format: String,
    },

    /// Delete a memory
    Forget {
        /// ID of the memory to delete
        id: String,
    },

    /// Show memory store status
    Status,

    /// Audit the memory store against the hygiene rubric
    ///
    /// Flags effort narration, unportable paths, over-cap content, bad tags,
    /// refs that no longer resolve or whose files changed after the memory did,
    /// and files this branch changed that no memory covers. Read-only — act on
    /// the findings with `update`, `forget`, and `add`.
    ///
    /// Examples:
    ///   fluree memory audit
    ///   fluree memory audit --base develop
    ///   fluree memory audit --all --format json
    #[command(verbatim_doc_comment)]
    Audit {
        /// Audit every memory instead of just this branch's
        #[arg(long)]
        all: bool,

        /// Base ref the branch is compared against
        #[arg(long, default_value = fluree_db_memory::DEFAULT_BASE_REF)]
        base: String,

        /// Output format: text or json
        #[arg(long, default_value = "text")]
        format: String,
    },

    /// Export all memories as JSON
    Export,

    /// Import memories from a JSON file
    Import {
        /// Path to JSON file
        file: std::path::PathBuf,
    },

    /// Deprecated: use `fluree mcp init --toolsets memory`. Hidden back-compat
    /// alias.
    #[command(hide = true)]
    McpInstall {
        /// Target: claude-code, vscode, cursor, windsurf, zed (auto-detected if omitted)
        #[arg(long)]
        ide: Option<String>,
    },
}

/// MCP subcommands. One `fluree` MCP server exposes a selectable set of
/// toolsets (`memory`, `docs`) over a single stdio transport.
#[derive(Subcommand)]
pub enum McpAction {
    /// Register Fluree's MCP server with an IDE (writes the IDE's MCP config)
    Init {
        /// Target: claude-code, vscode, cursor, windsurf, zed (auto-detected if omitted)
        #[arg(long)]
        ide: Option<String>,

        /// Which toolset(s) to enable: `memory`, `docs`, a comma-separated list,
        /// or `all` (default).
        #[arg(long, default_value = "all")]
        toolsets: String,
    },

    /// Start the Fluree MCP server (stdio transport for IDE integration)
    Serve {
        /// Transport: stdio (default) — reads JSON-RPC from stdin, writes to stdout
        #[arg(long, default_value = "stdio")]
        transport: String,

        /// Which toolset(s) to expose: `memory`, `docs`, a comma-separated list,
        /// or `all`. Defaults to `memory` for back-compat when omitted; `init`
        /// always writes an explicit `--toolsets` into the args it installs.
        #[arg(long, default_value = "memory")]
        toolsets: String,
    },

    /// Show which toolsets are installed for each detected IDE
    Status,

    /// Deprecated alias for `init`.
    #[command(hide = true)]
    Install {
        /// Target: claude-code, vscode, cursor, windsurf, zed (auto-detected if omitted)
        #[arg(long)]
        ide: Option<String>,

        /// Which toolset(s) to enable (alias of `init`'s `--toolsets`).
        #[arg(long, default_value = "all")]
        toolsets: String,
    },
}

/// Docs subcommands. The docs are embedded in this binary, so these work
/// offline and are version-exact for this build.
#[derive(Subcommand)]
pub enum DocsAction {
    /// Search the docs — ranked, section-level hits
    Search {
        /// Topic keywords, e.g. "property paths"
        query: String,
        /// Max hits
        #[arg(long, default_value_t = 10)]
        limit: usize,
        /// Emit JSON instead of human-readable text
        #[arg(long)]
        json: bool,
    },
    /// Print a page (or one heading-scoped section) as markdown
    Get {
        /// Book-relative page path, e.g. "query/sparql.md"
        path: String,
        /// Heading anchor to return just that section, e.g. "property-paths"
        #[arg(long)]
        anchor: Option<String>,
        /// Emit JSON instead of raw markdown
        #[arg(long)]
        json: bool,
    },
    /// Extract code examples for a topic
    Examples {
        /// Topic keywords, e.g. "insert transaction"
        query: String,
        /// Filter by language, e.g. "json", "sparql"
        #[arg(long)]
        lang: Option<String>,
        /// Max examples
        #[arg(long, default_value_t = 10)]
        limit: usize,
        /// Emit JSON instead of human-readable text
        #[arg(long)]
        json: bool,
    },
    /// Print the documentation table of contents
    Tree {
        /// Emit JSON instead of an indented tree
        #[arg(long)]
        json: bool,
    },
}

/// `fluree ontology` subcommands.
#[derive(Subcommand)]
pub enum OntologyAction {
    /// Write an ontology in the shape an extraction model reads well
    ///
    /// From tables: a CSV header (.csv, .tsv), a workbook's sheets (.xlsx), SQL
    /// DDL (.sql), a Snowflake semantic view (.yaml), a Databricks Genie space
    /// export (.json, with --comments for Unity Catalog's descriptions), a dbt
    /// project's semantic models and model properties (.yml, or the project's
    /// directory), an Apache Ossie semantic model (.yaml, .json), or a Neo4j
    /// schema export (.json, from apoc.meta.schema() or db.schema.visualization()).
    /// An Ossie ontology is written as it is, keeping its IRIs.
    /// Tables become classes and columns properties, labelled
    /// in words (`employer_id` reads "employer"); foreign keys become
    /// relations; enumerated columns become a class with a catalog record per
    /// value; primary keys are left out.
    ///
    /// From RDF (Turtle, JSON-LD or RDF/XML): the ontology with what the model reads
    /// made explicit: SKOS labels and definitions moved into rdfs:label and
    /// rdfs:comment, identifier-style labels in words, OWL restrictions and
    /// other blank-node constructs dropped, and OWL axioms and annotation
    /// property declarations (which a reader would read as catalog records)
    /// dropped. With --seed, a large vocabulary is
    /// sliced to the classes the seeds reach first.
    ///
    /// Examples:
    ///   fluree ontology from schema.sql > ontology.ttl
    ///   fluree ontology from sales_view.yaml > ontology.ttl
    ///   fluree ontology from ./models --base https://example.com/shop/ > ontology.ttl
    ///   fluree ontology from accounts.csv --base https://example.com/crm/ > ontology.ttl
    ///   fluree ontology from schemaorg.jsonld --seed schema:Person,schema:Organization > ontology.ttl
    #[command(verbatim_doc_comment)]
    From(OntologyFromArgs),

    /// Report what an HTTP reader will and won't read of an ontology
    ///
    /// Applies the ontology input policy of an HTTP reader (an extraction
    /// model reached over HTTP, `fluree doc ingest`'s [doc.reader]) locally,
    /// and reports what a request carrying this ontology (and catalog) would
    /// fail for, what the reader reads another way, what it never sees, and
    /// advice, including whether it finds the events of each event class
    /// (xt:EventClass) and their kinds. Nothing is sent anywhere. Exits 1 when a request would be
    /// refused. The language-model extractor of `fluree doc ingest` reads more
    /// of an ontology (domains, ranges, every parent class).
    ///
    /// Examples:
    ///   fluree ontology check ontology.ttl
    ///   fluree ontology check ontology.ttl --catalog accounts.ttl
    ///   fluree ontology check schemaorg.jsonld --seed schema:Person --json
    #[command(verbatim_doc_comment)]
    Check(OntologyCheckArgs),
}

/// RDF syntaxes `fluree ontology` reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OntologyInputFormat {
    Turtle,
    Jsonld,
    Rdfxml,
}

/// RDF syntaxes `fluree ontology` writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum OntologyOutputFormat {
    #[default]
    Turtle,
    Jsonld,
}

#[derive(Args, Debug)]
pub struct OntologyFromArgs {
    /// The file to convert (`-` reads stdin), or a dbt project's directory
    #[arg(value_name = "FILE")]
    pub file: PathBuf,

    /// Keep only what these classes reach: IRIs, prefixed names or labels,
    /// comma-separated or repeated
    #[arg(long, value_delimiter = ',', value_name = "CLASSES")]
    pub seed: Vec<String>,

    /// Steps --seed follows from the seed classes (properties of a class, then
    /// the classes in their ranges)
    #[arg(long, default_value_t = 1, value_name = "N", requires = "seed")]
    pub depth: usize,

    /// Output format
    #[arg(long, value_enum, default_value_t)]
    pub format: OntologyOutputFormat,

    /// Write to this file instead of stdout
    #[arg(short = 'o', long, value_name = "FILE")]
    pub output: Option<PathBuf>,

    /// Write enumerated columns' records here instead of with the ontology
    #[arg(long, value_name = "FILE")]
    pub catalog_out: Option<PathBuf>,

    /// Namespace for the IRIs minted from tables (default:
    /// https://example.com/<file name>/)
    #[arg(long, value_name = "IRI")]
    pub base: Option<String>,

    /// A text column with at most this many distinct values, each repeated,
    /// becomes a class with a record per value (0: never; CSV and workbooks)
    #[arg(long, default_value_t = 12, value_name = "N")]
    pub enum_max: usize,

    /// Unity Catalog table and column comments for a Genie export, as JSON:
    /// {"table": {"": "table comment", "column": "column comment"}}
    #[arg(long, value_name = "FILE")]
    pub comments: Option<PathBuf>,

    /// The input's format, when its extension doesn't say
    #[arg(long, value_enum)]
    pub input_format: Option<OntologyFromFormat>,
}

/// What `fluree ontology from` reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OntologyFromFormat {
    Turtle,
    Jsonld,
    Rdfxml,
    Csv,
    Xlsx,
    Sql,
    /// A Snowflake semantic view or Cortex Analyst semantic model (YAML)
    Snowflake,
    /// A Databricks Genie space export (JSON)
    Genie,
    /// A dbt project's semantic models and model properties (YAML, or a directory of them)
    Dbt,
    /// An Apache Ossie semantic model or ontology (YAML or JSON)
    Ossie,
    /// A Neo4j schema export: apoc.meta.schema() or db.schema.visualization() (JSON)
    Neo4j,
}

/// `fluree catalog` subcommands.
#[derive(Subcommand)]
pub enum CatalogAction {
    /// Write a catalog of SKOS records from a CSV file or a workbook sheet
    ///
    /// Each row becomes a record of --class: skos:prefLabel from --label,
    /// skos:altLabel from --alt columns (several in a cell split on ; or |;
    /// email addresses go to skos:hiddenLabel), skos:hiddenLabel from --code
    /// columns, and skos:definition from --definition or written from
    /// --describe columns. Reports the catalog's size against what one
    /// extraction window holds, since the whole catalog goes in every window.
    ///
    /// Examples:
    ///   fluree catalog from accounts.csv --class Organization --label name --alt aliases > accounts.ttl
    ///   fluree catalog from crm.xlsx --sheet Accounts --class organization --ontology ontology.ttl --label Name --code "Account No" > accounts.ttl
    #[command(verbatim_doc_comment)]
    From(CatalogFromArgs),
}

#[derive(Args, Debug)]
pub struct CatalogFromArgs {
    /// The rows: a CSV file (.csv, .tsv) or a workbook (.xlsx)
    #[arg(value_name = "FILE")]
    pub file: PathBuf,

    /// The class every record is typed with: an IRI, or a name (resolved
    /// against --ontology when given, else minted under --base)
    #[arg(long, value_name = "CLASS")]
    pub class: String,

    /// The column holding each record's name
    #[arg(long, value_name = "COLUMN")]
    pub label: String,

    /// Columns holding other names for it (repeatable)
    #[arg(long, value_name = "COLUMN")]
    pub alt: Vec<String>,

    /// Columns holding codes a document may use for it, such as account
    /// numbers or tickers (repeatable)
    #[arg(long, value_name = "COLUMN")]
    pub code: Vec<String>,

    /// The column holding a short description
    #[arg(long, value_name = "COLUMN", conflicts_with = "describe")]
    pub definition: Option<String>,

    /// Columns to write a description from, as "column: value; ..."
    #[arg(long, value_delimiter = ',', value_name = "COLUMNS")]
    pub describe: Vec<String>,

    /// The column holding each record's id, for its IRI (default: the label)
    #[arg(long, value_name = "COLUMN")]
    pub id: Option<String>,

    /// Namespace for record IRIs (default: https://example.com/<file name>/)
    #[arg(long, value_name = "IRI")]
    pub base: Option<String>,

    /// An ontology to find --class in, by IRI, prefixed name or label
    #[arg(long, value_name = "FILE")]
    pub ontology: Option<PathBuf>,

    /// The workbook sheet to read (default: the first)
    #[arg(long, value_name = "NAME")]
    pub sheet: Option<String>,

    /// Output format
    #[arg(long, value_enum, default_value_t)]
    pub format: OntologyOutputFormat,

    /// Write to this file instead of stdout
    #[arg(short = 'o', long, value_name = "FILE")]
    pub output: Option<PathBuf>,
}

#[derive(Args, Debug)]
pub struct OntologyCheckArgs {
    /// The ontology to check (`-` reads stdin). A saved extraction request
    /// (JSON-LD with xt:ontology and xt:instances graphs) works too
    #[arg(value_name = "FILE")]
    pub file: PathBuf,

    /// A catalog of records to check with it (SKOS records)
    #[arg(long, value_name = "FILE")]
    pub catalog: Option<PathBuf>,

    /// Check the slice these classes reach instead of the whole ontology:
    /// IRIs, prefixed names or labels, comma-separated or repeated
    #[arg(long, value_delimiter = ',', value_name = "CLASSES")]
    pub seed: Vec<String>,

    /// Steps --seed follows from the seed classes
    #[arg(long, default_value_t = 1, value_name = "N", requires = "seed")]
    pub depth: usize,

    /// Emit the report as JSON
    #[arg(long)]
    pub json: bool,

    /// The input's format, when its extension doesn't say
    #[arg(long, value_enum)]
    pub input_format: Option<OntologyInputFormat>,
}

/// Server lifecycle subcommands.
#[derive(Subcommand)]
pub enum ServerAction {
    /// Run the server in the foreground (Ctrl-C to stop)
    Run {
        /// Listen address (e.g., "0.0.0.0:8090")
        #[arg(long)]
        listen_addr: Option<SocketAddr>,

        /// Storage path override
        #[arg(long)]
        storage_path: Option<PathBuf>,

        /// Path to a JSON-LD connection config file (S3, DynamoDB, etc.)
        #[arg(long)]
        connection_config: Option<PathBuf>,

        /// Keep all data in memory: needs no .fluree/ directory, writes
        /// nothing to the working directory, and loses everything on exit
        #[arg(long, conflicts_with_all = ["storage_path", "connection_config"])]
        memory: bool,

        /// Log level (trace, debug, info, warn, error)
        #[arg(long)]
        log_level: Option<String>,

        /// Bolt protocol listen address (e.g., "0.0.0.0:7687"); unset = Bolt disabled
        #[arg(long)]
        bolt_listen_addr: Option<SocketAddr>,

        /// Default ledger for Bolt sessions that select no database
        #[arg(long)]
        bolt_default_db: Option<String>,

        /// Configuration profile to activate
        #[arg(long)]
        profile: Option<String>,

        /// Additional server arguments (passed through to server config)
        #[arg(last = true)]
        extra_args: Vec<String>,
    },

    /// Start the server as a background process
    Start {
        /// Listen address (e.g., "0.0.0.0:8090")
        #[arg(long)]
        listen_addr: Option<SocketAddr>,

        /// Storage path override
        #[arg(long)]
        storage_path: Option<PathBuf>,

        /// Path to a JSON-LD connection config file (S3, DynamoDB, etc.)
        #[arg(long)]
        connection_config: Option<PathBuf>,

        /// Accepted only to explain that memory storage is foreground-only
        #[arg(long, hide = true)]
        memory: bool,

        /// Log level (trace, debug, info, warn, error)
        #[arg(long)]
        log_level: Option<String>,

        /// Bolt protocol listen address (e.g., "0.0.0.0:7687"); unset = Bolt disabled
        #[arg(long)]
        bolt_listen_addr: Option<SocketAddr>,

        /// Default ledger for Bolt sessions that select no database
        #[arg(long)]
        bolt_default_db: Option<String>,

        /// Configuration profile to activate
        #[arg(long)]
        profile: Option<String>,

        /// Print resolved configuration without starting the server
        #[arg(long)]
        dry_run: bool,

        /// Additional server arguments (passed through to server config)
        #[arg(last = true)]
        extra_args: Vec<String>,
    },

    /// Stop a backgrounded server
    Stop {
        /// Force kill (SIGKILL) after timeout
        #[arg(long)]
        force: bool,
    },

    /// Show server status
    Status,

    /// Restart a backgrounded server
    Restart {
        /// Listen address (e.g., "0.0.0.0:8090")
        #[arg(long)]
        listen_addr: Option<SocketAddr>,

        /// Storage path override
        #[arg(long)]
        storage_path: Option<PathBuf>,

        /// Path to a JSON-LD connection config file (S3, DynamoDB, etc.)
        #[arg(long)]
        connection_config: Option<PathBuf>,

        /// Accepted only to explain that memory storage is foreground-only
        #[arg(long, hide = true)]
        memory: bool,

        /// Log level (trace, debug, info, warn, error)
        #[arg(long)]
        log_level: Option<String>,

        /// Bolt protocol listen address (e.g., "0.0.0.0:7687"); unset = Bolt disabled
        #[arg(long)]
        bolt_listen_addr: Option<SocketAddr>,

        /// Default ledger for Bolt sessions that select no database
        #[arg(long)]
        bolt_default_db: Option<String>,

        /// Configuration profile to activate
        #[arg(long)]
        profile: Option<String>,

        /// Additional server arguments (passed through to server config)
        #[arg(last = true)]
        extra_args: Vec<String>,
    },

    /// View server logs
    Logs {
        /// Follow log output (like tail -f)
        #[arg(long, short = 'f')]
        follow: bool,

        /// Number of lines to show (default: 50)
        #[arg(long, short = 'n', default_value_t = 50)]
        lines: usize,
    },

    /// Internal: child process entry point for background server.
    /// Do not invoke directly.
    #[command(hide = true)]
    Child {
        /// Serialized server arguments
        #[arg(last = true)]
        args: Vec<String>,
    },
}

#[derive(Subcommand)]
pub enum TrackAction {
    /// Start tracking a remote ledger
    Add {
        /// Ledger alias (local name for this tracked ledger)
        ledger: String,

        /// Remote name (e.g., "origin"); defaults to the only configured remote
        #[arg(long)]
        remote: Option<String>,

        /// Alias on the remote (defaults to local alias)
        #[arg(long)]
        remote_alias: Option<String>,

        /// Query execution mode: "proxy" (remote executes queries; default)
        /// or "peer" (queries run locally over index blocks fetched from the
        /// remote and cached by CID; requires a storage-scope token)
        #[arg(long, value_parser = ["proxy", "peer"])]
        mode: Option<String>,
    },

    /// Stop tracking a remote ledger
    Remove {
        /// Ledger alias to stop tracking
        ledger: String,
    },

    /// List all tracked ledgers
    List,

    /// Show status of tracked ledger(s) from remote
    Status {
        /// Ledger alias (shows all if omitted)
        ledger: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum CacheAction {
    /// Show peer-cache disk usage per remote
    Status,

    /// Delete cached index artifacts (all remotes, or one with --remote).
    /// Always safe: everything cached is content-addressed and re-fetchable.
    Clear {
        /// Only clear the cache for this remote
        #[arg(long)]
        remote: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum ConfigAction {
    /// Get a configuration value
    Get {
        /// Configuration key (e.g., "storage.path")
        key: String,
    },

    /// Set a configuration value
    Set {
        /// Configuration key
        key: String,

        /// Configuration value
        value: String,
    },

    /// List all configuration values
    ///
    /// Credential values (tokens, refresh tokens, client secrets) print as
    /// `[redacted]`; pass `--reveal` to print them in the clear.
    List {
        /// Print credential values in the clear instead of `[redacted]`
        #[arg(long)]
        reveal: bool,
    },

    /// Set origin configuration for a ledger (content origins for CID-based fetch)
    SetOrigins {
        /// Ledger name
        ledger: String,

        /// Path to origins config JSON file
        #[arg(long)]
        file: PathBuf,
    },
}

#[derive(Subcommand)]
pub enum ContextAction {
    /// Show the default JSON-LD context for a ledger
    Get {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Read from a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Set (replace) the default JSON-LD context for a ledger
    ///
    /// Accepts a JSON object mapping prefixes to IRIs, either inline or from a file.
    /// Examples:
    ///   fluree context set mydb '{"ex": "http://example.org/"}'
    ///   fluree context set mydb -f context.json
    #[command(verbatim_doc_comment)]
    Set {
        /// Ledger name (defaults to active ledger)
        ledger: Option<String>,

        /// Inline JSON context (prefix → IRI mappings)
        #[arg(long, short = 'e')]
        expr: Option<String>,

        /// Read context from a JSON file
        #[arg(long, short = 'f')]
        file: Option<std::path::PathBuf>,

        /// Write to a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum PrefixAction {
    /// Add a prefix mapping (e.g., "ex" "http://example.org/")
    Add {
        /// Prefix (e.g., "ex")
        prefix: String,

        /// IRI namespace (e.g., "http://example.org/")
        iri: String,
    },

    /// Remove a prefix mapping
    Remove {
        /// Prefix to remove
        prefix: String,
    },

    /// List all prefix mappings
    List,
}

/// Arguments for `fluree token create` (extracted to reduce enum size).
#[derive(Debug, Clone, clap::Args)]
pub struct TokenCreateArgs {
    /// Ed25519 private key (hex with 0x prefix, base58btc, @filepath, or @- for stdin)
    #[arg(long, required = true)]
    pub private_key: String,

    /// Token lifetime (e.g., "1h", "30m", "7d", "1w") [default: 1h]
    #[arg(long, default_value = "1h")]
    pub expires_in: String,

    /// Subject claim (sub) - identity of the token holder
    #[arg(long)]
    pub subject: Option<String>,

    /// Audience claim (aud) - repeatable for multiple audiences
    #[arg(long = "audience")]
    pub audiences: Vec<String>,

    /// Fluree identity claim (fluree.identity) - takes precedence over sub for policy
    #[arg(long)]
    pub identity: Option<String>,

    /// Allow this backend credential to select request policies (requires --audience
    /// and a receiving server that trusts the issuer as a policy authority)
    #[arg(long, requires = "audiences")]
    pub policy_select: bool,

    /// Grant events, storage, read and write access to all ledgers. Audit
    /// access is separate: add --audit-all
    #[arg(long)]
    pub all: bool,

    /// Grant events access to specific ledger (repeatable)
    #[arg(long = "events-ledger")]
    pub events_ledgers: Vec<String>,

    /// Grant storage access to specific ledger (repeatable)
    #[arg(long = "storage-ledger")]
    pub storage_ledgers: Vec<String>,

    /// Grant data API read access to all ledgers (fluree.ledger.read.all=true)
    #[arg(long)]
    pub read_all: bool,

    /// Grant data API read access to a specific ledger (repeatable)
    #[arg(long = "read-ledger")]
    pub read_ledgers: Vec<String>,

    /// Grant data API write access to all ledgers (fluree.ledger.write.all=true)
    #[arg(long)]
    pub write_all: bool,

    /// Grant data API write access to a specific ledger (repeatable)
    #[arg(long = "write-ledger")]
    pub write_ledgers: Vec<String>,

    /// Grant audit access to all ledgers (fluree.ledger.audit.all=true): raw
    /// commits and removal and erasure details of a ledger with a removal.
    /// Adds to read, write or storage access
    #[arg(long)]
    pub audit_all: bool,

    /// Grant audit access to a specific ledger (repeatable)
    #[arg(long = "audit-ledger")]
    pub audit_ledgers: Vec<String>,

    /// Grant access to specific graph source (repeatable)
    #[arg(long = "graph-source")]
    pub graph_sources: Vec<String>,

    /// Output format
    #[arg(long, default_value = "token", value_enum)]
    pub output: TokenOutputFormat,

    /// Print decoded claims to stderr (for verification)
    #[arg(long)]
    pub print_claims: bool,
}

#[derive(Subcommand)]
pub enum TokenAction {
    /// Create a new JWS token for authentication
    Create(Box<TokenCreateArgs>),

    /// Generate a new Ed25519 keypair
    Keygen {
        /// Output format for the keypair
        #[arg(long, default_value = "hex", value_enum)]
        format: KeyFormat,

        /// Write private key to file (otherwise prints to stdout)
        #[arg(long, short = 'o')]
        output: Option<PathBuf>,
    },

    /// Inspect (decode and verify) a JWS token
    Inspect {
        /// JWS token string or @filepath
        token: String,

        /// Skip signature verification
        #[arg(long)]
        no_verify: bool,

        /// Output format
        #[arg(long, default_value = "pretty", value_enum)]
        output: InspectOutputFormat,
    },
}

/// How a new ledger stores lists (`fluree create --lists`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ListsArg {
    /// A list's members are values of the property holding it (the default)
    Compact,
    /// A list is the `rdf:first`/`rdf:rest` triples RDF defines
    Rdf,
}

impl From<ListsArg> for fluree_db_api::ListStorage {
    fn from(lists: ListsArg) -> Self {
        match lists {
            ListsArg::Compact => fluree_db_api::ListStorage::Compact,
            ListsArg::Rdf => fluree_db_api::ListStorage::Rdf,
        }
    }
}

/// Config file format for `fluree init`.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum InitFormat {
    /// TOML format (default)
    Toml,
    /// JSON-LD format with @context
    Jsonld,
}

/// How properties on a relationship (edge) are stored when importing CSV — the
/// only place node/edge data differs between an RDF and an RDF 1.2 / LPG load.
/// Nodes and property-less edges are always plain RDF either way.
#[derive(Debug, Clone, Copy, Default, ValueEnum)]
pub enum EdgeProperties {
    /// Edge properties → `@annotation` (RDF 1.2 / LPG). The base edge stays a
    /// plain triple; the property is readable from both Cypher (`r.prop`) and
    /// SPARQL (`{| … |}`). The default.
    #[default]
    Annotated,
    /// Edge properties → an intermediate node (pure RDF 1.1, no reification).
    /// Not implemented yet.
    Nary,
    /// Drop edge properties — every edge is a plain RDF 1.1 triple.
    Plain,
}

impl From<EdgeProperties> for fluree_db_api::csv_import::EdgePolicy {
    fn from(e: EdgeProperties) -> Self {
        match e {
            EdgeProperties::Annotated => Self::Annotated,
            EdgeProperties::Nary => Self::Nary,
            EdgeProperties::Plain => Self::Plain,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum TokenOutputFormat {
    /// Just the JWS token string
    Token,
    /// JSON object with token and decoded claims
    Json,
    /// Ready-to-use curl command for events endpoint
    Curl,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum KeyFormat {
    /// Hex with 0x prefix (64 chars)
    Hex,
    /// Base58btc with z prefix (multibase)
    Base58,
    /// JSON object with hex, base58, and did:key
    Json,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum InspectOutputFormat {
    /// Human-readable formatted output
    Pretty,
    /// Raw JSON
    Json,
    /// Table format for claims
    Table,
}

#[derive(Subcommand)]
pub enum ProverAction {
    /// Download this release's prover and install it beside `fluree`, where
    /// a server finds it
    Install {
        /// Release to install from (default: this binary's)
        #[arg(long)]
        version: Option<String>,

        /// Directory to install into (default: beside this binary)
        #[arg(long)]
        dir: Option<PathBuf>,

        /// Replace a prover already there
        #[arg(long)]
        force: bool,
    },

    /// Show the prover a server started here would use, and whether it
    /// proves an image this release accepts
    Status,
}

#[derive(Subcommand)]
pub enum RemoteAction {
    /// Add a remote server
    Add {
        /// Remote name (e.g., "origin")
        name: String,

        /// Server URL (e.g., "http://localhost:8090")
        url: String,

        /// Authentication token (or @filepath to read from file)
        #[arg(long)]
        token: Option<String>,

        /// Accept the permanent erasures this remote's history carries, on
        /// clone and pull (see `remote erasure-authority`)
        #[arg(long)]
        erasure_authority: bool,
    },

    /// Whether clone and pull accept the permanent erasures a remote's
    /// history carries. They remove values from history held here too, which
    /// nothing undoes: designate only a remote trusted to authorize them.
    ErasureAuthority {
        /// Remote name
        name: String,

        /// `true` to accept its erasures, `false` to refuse them
        #[arg(action = clap::ArgAction::Set)]
        enabled: bool,
    },

    /// Remove a remote
    Remove {
        /// Remote name to remove
        name: String,
    },

    /// List all remotes
    List,

    /// Show details for a remote
    Show {
        /// Remote name
        name: String,
    },

    /// List the ledgers your token can access on a remote, with the
    /// serving tiers each offers ("query", "blocks")
    Ledgers {
        /// Remote name; defaults to the only configured remote
        name: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum AuthAction {
    /// Show this machine's fluree.ai sign-in and a remote's authentication status
    Status {
        /// Remote name (defaults to only configured remote)
        #[arg(long)]
        remote: Option<String>,
    },

    /// Store a bearer token for a remote
    Login {
        /// Remote name (defaults to only configured remote)
        #[arg(long)]
        remote: Option<String>,

        /// Token value, @filepath to read from file, or @- for stdin
        #[arg(long)]
        token: Option<String>,
    },

    /// Clear the stored token for a remote
    Logout {
        /// Remote name (defaults to only configured remote)
        #[arg(long)]
        remote: Option<String>,
    },

    /// Print the stored access token for a remote (for scripting)
    ///
    /// Prints exactly the access token to stdout — nothing else — so it
    /// composes into .env files and shell substitution:
    /// `FLUREE_TOKEN=$(fluree auth token --remote prod)`. Warns on stderr
    /// if the token is expired. The refresh token is never printed; use
    /// `fluree config list --reveal` only if you truly need the raw config.
    Token {
        /// Remote name (defaults to only configured remote)
        #[arg(long, conflicts_with = "account")]
        remote: Option<String>,

        /// The machine's fluree.ai sign-in (`fluree login`) instead of a
        /// remote: an access token with time left, refreshed first if it
        /// is about to expire. Needs no project.
        #[arg(long)]
        account: bool,

        /// With `--account`: refresh the token even if it has time left,
        /// e.g. after the account's configuration changed and the service
        /// answers `config_stale`.
        #[arg(long, requires = "account")]
        refresh: bool,
    },
}

#[derive(Subcommand)]
pub enum UpstreamAction {
    /// Set upstream tracking for a ledger
    Set {
        /// Local ledger alias (e.g., "mydb" or "mydb:main")
        local: String,

        /// Remote name (e.g., "origin")
        remote: String,

        /// Remote ledger alias (defaults to local alias)
        #[arg(long)]
        remote_alias: Option<String>,

        /// Automatically pull on fetch
        #[arg(long)]
        auto_pull: bool,
    },

    /// Remove upstream tracking for a ledger
    Remove {
        /// Local ledger alias
        local: String,
    },

    /// List all upstream configurations
    List,
}

// =============================================================================
// Iceberg subcommands
// =============================================================================

/// Iceberg subcommands.
#[derive(Subcommand)]
pub enum IcebergAction {
    /// Map an Iceberg table as a graph source
    ///
    /// Examples:
    ///   fluree iceberg map my-gs --catalog-uri https://polaris.example.com --r2rml mappings/airlines.ttl
    ///   fluree iceberg map my-gs --mode direct --table-location s3://bucket/warehouse/ns/table --r2rml mappings/table.ttl
    ///   fluree iceberg map my-gs --mode glue --region us-east-1 --r2rml mappings/sales.ttl
    ///   fluree iceberg map my-gs --mode s3tables --table-bucket-arn arn:aws:s3tables:us-east-1:123456789012:bucket/demo --r2rml mappings/sales.ttl
    ///   fluree iceberg map my-gs --remote origin --stored-mapping <MAPPING-ID>
    #[command(verbatim_doc_comment)]
    Map(Box<IcebergMapArgs>),

    /// List Iceberg-family graph sources (Iceberg and R2RML mappings)
    List {
        /// List graph sources on a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Show details for an Iceberg-family graph source
    Info {
        /// Graph source name
        name: String,

        /// Query a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Drop an Iceberg-family graph source
    Drop {
        /// Graph source name
        name: String,

        /// Required flag to confirm deletion
        #[arg(long)]
        force: bool,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum ApiAction {
    /// Check a mapping, and show the request it makes and the triples it reads
    ///
    /// Reads files only: no project, no ledger, and no call is made. Without
    /// --input it checks the mapping and lists the values its request needs.
    ///
    /// Examples:
    ///   fluree api test payees.json
    ///   fluree api test payees.json --input payeeId=8f2 --response sample.json
    #[command(verbatim_doc_comment)]
    Test(ApiTestArgs),

    /// Print the JSON Schema of the mapping format, for an editor
    Schema,

    /// Map a JSON API as a graph source
    ///
    /// Queries then read its properties for the subjects they have found, one
    /// request each, through GRAPH <name:main>. Registering makes no request.
    ///
    /// Examples:
    ///   fluree api map payee-api --base-url https://api.example.com/v1 --mapping payees.json --ledger payments:main --auth-bearer-env PAYEE_API_TOKEN
    ///   fluree api map crm --base-url http://localhost:9000 --mapping people.json --mapping firms.json --header-env X-Api-Key=CRM_KEY
    #[command(verbatim_doc_comment)]
    Map(Box<ApiMapArgs>),

    /// List mapped graph sources (API, SQL, Iceberg, Delta and R2RML)
    List {
        /// List graph sources on a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Show details for a mapped graph source
    Info {
        /// Graph source name
        name: String,

        /// Query a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Drop a mapped graph source
    Drop {
        /// Graph source name
        name: String,

        /// Required flag to confirm deletion
        #[arg(long)]
        force: bool,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },
}

/// Arguments for mapping a JSON API as a graph source.
#[derive(Debug, Clone, clap::Args)]
pub struct ApiMapArgs {
    /// Graph source name (e.g., "payee-api")
    pub name: String,

    /// Execute against a remote server (by remote name, e.g., "origin")
    #[arg(long)]
    pub remote: Option<String>,

    /// What every request's path is under (e.g., "https://api.example.com/v1")
    #[arg(long, value_name = "URL")]
    pub base_url: String,

    /// Mapping file, as `fluree api test` checks it (repeatable). Its file name
    /// is what messages call the mapping
    #[arg(long, value_name = "FILE", required = true)]
    pub mapping: Vec<PathBuf>,

    /// Ledger (name:branch) that a mapping's `subject` shape is checked in,
    /// before a subject is asked about
    #[arg(long, value_name = "LEDGER")]
    pub ledger: Option<String>,

    /// Branch name (defaults to "main")
    #[arg(long)]
    pub branch: Option<String>,

    #[command(flatten)]
    pub auth: CatalogAuthArgs,

    /// Header sent with every request (repeatable). Stored with the graph
    /// source; for a secret, prefer --header-env
    #[arg(long, value_name = "NAME=VALUE")]
    pub header: Vec<String>,

    /// Header whose value an environment variable holds (repeatable), read by
    /// the process that makes the requests. The value is not stored. With
    /// --remote, the server must list the variable in
    /// FLUREE_GRAPH_SOURCE_SECRET_ENV_VARS
    #[arg(long, value_name = "NAME=VAR")]
    pub header_env: Vec<String>,

    /// A limit on what one query may ask of the API (repeatable):
    /// calls_per_query, in_flight_per_query, in_flight, timeout_secs,
    /// retry_secs, response_bytes, kept_bytes
    #[arg(long, value_name = "NAME=NUMBER")]
    pub limit: Vec<String>,

    /// Model ledger (name:branch) governing this source: its default graph
    /// supplies the view policies (`fluree model access enable <model> ...`)
    /// and the class/property hierarchy they entail over.
    #[arg(long, value_name = "LEDGER")]
    pub model: Option<String>,

    /// Fallback for governed requests that match no policy: `true` keeps the
    /// source readable under authentication without a model (unset: deny).
    #[arg(long, value_name = "BOOL")]
    pub default_allow: Option<bool>,
}

#[derive(Debug, Clone, Args)]
pub struct ApiTestArgs {
    /// The mapping file (JSON)
    pub mapping: PathBuf,

    /// A saved response to read triples from (JSON)
    #[arg(long, value_name = "FILE")]
    pub response: Option<PathBuf>,

    /// A value for one of the mapping's inputs, by the name in its placeholder,
    /// such as payeeId=8f2 or session.customerId=42 (repeatable)
    #[arg(long, value_name = "NAME=VALUE")]
    pub input: Vec<String>,
}

#[derive(Debug, Clone, Subcommand)]
pub enum SqlAction {
    /// Map tables behind a SQL endpoint as an R2RML graph source
    ///
    /// The endpoint speaks the Trino client protocol: Trino, Starburst,
    /// PrestoDB, or a `fluree-sql-bridge` sidecar in front of Postgres,
    /// MySQL or SQLite.
    ///
    /// Examples:
    ///   fluree sql map orders-db --endpoint https://trino.example.com:8443 --r2rml mappings/orders.ttl --auth-bearer $TOKEN
    ///   fluree sql map crm --endpoint http://localhost:8080 --catalog pg --schema public --r2rml crm.ttl
    #[command(verbatim_doc_comment)]
    Map(Box<SqlMapArgs>),

    /// List mapped graph sources (SQL, Iceberg and R2RML)
    List {
        /// List graph sources on a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Re-run the subject key uniqueness probe against the live tables and
    /// store the result on the source
    Check {
        /// Graph source name (branch defaults to main)
        name: String,
    },

    /// Show details for a mapped graph source
    Info {
        /// Graph source name
        name: String,

        /// Query a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Drop a mapped graph source
    Drop {
        /// Graph source name
        name: String,

        /// Required flag to confirm deletion
        #[arg(long)]
        force: bool,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum DeltaAction {
    /// Map Delta Lake tables as an R2RML graph source
    ///
    /// Tables are named by path, or by their Unity Catalog name. By path, each
    /// rr:tableName in the mapping resolves to its --table entry, else to a
    /// directory under --root with the name's dots as separators
    /// (dbo.orders -> <root>/dbo/orders). With --unity-uri, each rr:tableName is
    /// a Unity Catalog name (catalog.schema.table, or shorter with
    /// --unity-catalog / --unity-schema): Unity places the table and issues the
    /// credentials that read it.
    ///
    /// Query a past table state with `<name>@snapshot:<delta-version>` or
    /// `<name>@time:<ISO-8601>`.
    ///
    /// Examples:
    ///   fluree delta map sales --root s3://lake/Tables --r2rml mappings/sales.ttl
    ///   fluree delta map sales --table orders=s3://lake/raw/orders_v2 --r2rml sales.ttl
    ///   fluree delta map sales --r2rml mappings/sales.ttl \
    ///     --unity-uri https://<workspace>.cloud.databricks.com --unity-catalog main \
    ///     --oauth2-client-id <application-id> \
    ///     --oauth2-client-secret-env DATABRICKS_CLIENT_SECRET --s3-region us-east-1
    #[command(verbatim_doc_comment)]
    Map(Box<DeltaMapArgs>),

    /// List what a Unity Catalog holds
    ///
    /// With no --unity-catalog, its catalogs; with one, that catalog's schemas
    /// and tables; with --unity-schema too, that schema's tables. Each table
    /// shows whether it is a Delta table this reader can read.
    ///
    /// Examples:
    ///   fluree delta browse --unity-uri https://<workspace> --auth-bearer-env DATABRICKS_TOKEN
    ///   fluree delta browse --unity-uri ... --auth-bearer-env ... --unity-catalog main
    #[command(verbatim_doc_comment)]
    Browse(Box<DeltaBrowseArgs>),

    /// Show a Unity Catalog table's columns and declared keys
    Preview(Box<DeltaTableArgs>),

    /// Read a Unity Catalog table with the credentials Unity issues for it
    Verify(Box<DeltaTableArgs>),

    /// Generate an R2RML mapping from Unity Catalog tables
    ///
    /// Declared primary keys become subjects and declared foreign keys joins.
    /// What had to be decided without one is said on standard error.
    ///
    /// Example:
    ///   fluree delta generate main.sales.orders main.sales.customers \
    ///     --unity-uri https://<workspace> --auth-bearer-env DATABRICKS_TOKEN \
    ///     --base-namespace https://example.org/sales# -o sales.ttl
    #[command(verbatim_doc_comment)]
    Generate(Box<DeltaGenerateArgs>),

    /// Check a mapping against the tables `delta map` would read, registering
    /// nothing. Takes the options of `delta map`.
    Validate(Box<DeltaValidateArgs>),

    /// List mapped graph sources (Delta, SQL, Iceberg and R2RML)
    List {
        /// List graph sources on a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Show details for a mapped graph source
    Info {
        /// Graph source name
        name: String,

        /// Query a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },

    /// Drop a mapped graph source
    Drop {
        /// Graph source name
        name: String,

        /// Required flag to confirm deletion
        #[arg(long)]
        force: bool,

        /// Execute against a remote server (by remote name, e.g., "origin")
        #[arg(long)]
        remote: Option<String>,
    },
}

/// A Unity Catalog connection.
#[derive(Debug, Clone, clap::Args)]
pub struct DeltaUnityArgs {
    /// Databricks workspace URL. For `map`, tables without a --table entry are
    /// then named in Unity Catalog (catalog.schema.table), which says where
    /// each lives and issues the credentials that read it. Excludes --root
    #[arg(long, value_name = "URL")]
    pub unity_uri: Option<String>,

    /// Catalog that completes a table name of fewer than three parts, and
    /// that `browse` lists
    #[arg(long, requires = "unity_uri")]
    pub unity_catalog: Option<String>,

    /// Schema that completes a one-part table name, and that `browse` lists
    #[arg(long, requires = "unity_uri")]
    pub unity_schema: Option<String>,

    // A Databricks token, or a service principal's OAuth2 client id and secret.
    #[command(flatten)]
    pub auth: CatalogAuthArgs,
}

/// S3 options for tables read with credentials that name no region.
#[derive(Debug, Clone, clap::Args)]
pub struct DeltaS3Args {
    /// S3 region override
    #[arg(long)]
    pub s3_region: Option<String>,

    /// S3 endpoint override (MinIO, LocalStack)
    #[arg(long)]
    pub s3_endpoint: Option<String>,

    /// Use path-style S3 URLs (MinIO, LocalStack)
    #[arg(long)]
    pub s3_path_style: bool,
}

/// Where a Delta source's tables are, and the mapping over them.
#[derive(Debug, Clone, clap::Args)]
pub struct DeltaSourceArgs {
    /// Directory the mapping's table names resolve beneath: s3://bucket/prefix,
    /// abfss://container@account.dfs.core.windows.net/path (or the OneLake
    /// form), or a local path under FLUREE_ICEBERG_LOCAL_ROOTS
    #[arg(long, conflicts_with = "unity_uri")]
    pub root: Option<String>,

    /// Explicit table location (repeatable): --table orders=s3://lake/raw/orders_v2
    #[arg(long = "table", value_name = "NAME=LOCATION")]
    pub table: Vec<String>,

    /// R2RML mapping file. Each rr:tableName names a Delta table; rr:sqlQuery
    /// is not supported.
    #[arg(long)]
    pub r2rml: PathBuf,

    /// R2RML mapping media type (e.g., "text/turtle"); inferred from extension if omitted
    #[arg(long)]
    pub r2rml_type: Option<String>,

    #[command(flatten)]
    pub s3: DeltaS3Args,

    /// Microsoft Entra tenant id of a service principal for abfss:// locations.
    /// Omit the --azure-* options to use ambient Azure credentials.
    #[arg(long)]
    pub azure_tenant_id: Option<String>,

    /// Service principal (application) client id
    #[arg(long)]
    pub azure_client_id: Option<String>,

    /// Service principal client secret (stored with the graph source; prefer
    /// --azure-client-secret-env)
    #[arg(long, conflicts_with = "azure_client_secret_env")]
    pub azure_client_secret: Option<String>,

    /// Environment variable holding the client secret, read by the process
    /// that reads the tables
    #[arg(long, value_name = "VAR")]
    pub azure_client_secret_env: Option<String>,

    /// PEM file holding the service principal's private key and certificate,
    /// for a principal that signs in with a certificate instead of a secret
    /// (stored with the graph source; prefer --azure-client-certificate-env)
    #[arg(
        long,
        value_name = "PATH",
        conflicts_with_all = ["azure_client_certificate_env", "azure_client_secret", "azure_client_secret_env"]
    )]
    pub azure_client_certificate_file: Option<std::path::PathBuf>,

    /// Environment variable holding that PEM text, read by the process that
    /// reads the tables
    #[arg(long, value_name = "VAR", conflicts_with_all = ["azure_client_secret", "azure_client_secret_env"])]
    pub azure_client_certificate_env: Option<String>,

    #[command(flatten)]
    pub unity: DeltaUnityArgs,
}

/// Arguments for mapping Delta tables as a graph source.
#[derive(Debug, Clone, clap::Args)]
pub struct DeltaMapArgs {
    /// Graph source name (e.g., "sales")
    pub name: String,

    /// Execute against a remote server (by remote name, e.g., "origin")
    #[arg(long)]
    pub remote: Option<String>,

    #[command(flatten)]
    pub source: DeltaSourceArgs,

    /// Branch name (defaults to "main")
    #[arg(long)]
    pub branch: Option<String>,

    /// Model ledger (name:branch) governing this source: its default graph
    /// supplies the view policies (`fluree model access enable <model> ...`)
    /// and the class/property hierarchy they entail over.
    #[arg(long, value_name = "LEDGER")]
    pub model: Option<String>,

    /// Fallback for governed requests that match no policy: `true` keeps the
    /// source readable under authentication without a model (unset: deny).
    #[arg(long, value_name = "BOOL")]
    pub default_allow: Option<bool>,
}

/// Arguments for checking a mapping against the tables a `delta map` with the
/// same options would read.
#[derive(Debug, Clone, clap::Args)]
pub struct DeltaValidateArgs {
    /// Execute against a remote server (by remote name, e.g., "origin")
    #[arg(long)]
    pub remote: Option<String>,

    #[command(flatten)]
    pub source: DeltaSourceArgs,

    /// Print the server's JSON instead of a summary
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum DeltaBrowseDepth {
    Schemas,
    Tables,
}

#[derive(Debug, Clone, clap::Args)]
pub struct DeltaBrowseArgs {
    /// Execute against a remote server (by remote name, e.g., "origin")
    #[arg(long)]
    pub remote: Option<String>,

    #[command(flatten)]
    pub unity: DeltaUnityArgs,

    /// How far a listing of one catalog reaches
    #[arg(long, value_enum, default_value = "tables")]
    pub depth: DeltaBrowseDepth,

    /// Print the server's JSON instead of a summary
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Clone, clap::Args)]
pub struct DeltaTableArgs {
    /// Table name, completed from --unity-catalog and --unity-schema
    pub table: String,

    /// Execute against a remote server (by remote name, e.g., "origin")
    #[arg(long)]
    pub remote: Option<String>,

    #[command(flatten)]
    pub unity: DeltaUnityArgs,

    #[command(flatten)]
    pub s3: DeltaS3Args,

    /// Print the server's JSON instead of a summary
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Clone, clap::Args)]
pub struct DeltaGenerateArgs {
    /// Tables to map, in output order; completed from --unity-catalog and
    /// --unity-schema
    #[arg(required = true)]
    pub tables: Vec<String>,

    /// Execute against a remote server (by remote name, e.g., "origin")
    #[arg(long)]
    pub remote: Option<String>,

    #[command(flatten)]
    pub unity: DeltaUnityArgs,

    /// The IRI every generated class, property and subject derives from
    #[arg(long, value_name = "IRI")]
    pub base_namespace: String,

    /// Write the mapping here instead of standard output
    #[arg(long, short, value_name = "FILE")]
    pub output: Option<PathBuf>,

    /// Subject columns for a table, in place of its declared or chosen key
    /// (repeatable): --subject-key orders=order_id,line
    #[arg(long, value_name = "TABLE=COLUMN[,COLUMN]")]
    pub subject_key: Vec<String>,

    /// Class name for a table (repeatable): --class-name orders=Purchase
    #[arg(long, value_name = "TABLE=NAME")]
    pub class_name: Vec<String>,

    /// Give a table no subject unless it has a declared or provably non-null
    /// key, instead of always choosing one
    #[arg(long)]
    pub strict_subjects: bool,

    /// Keep foreign keys as plain values; emit no joins
    #[arg(long)]
    pub no_joins: bool,

    /// Print the server's JSON (mapping, structure and diagnostics)
    #[arg(long)]
    pub json: bool,
}

/// Arguments for mapping a SQL endpoint as a graph source.
#[derive(Debug, Clone, clap::Args)]
pub struct SqlMapArgs {
    /// Graph source name (e.g., "orders-db")
    pub name: String,

    /// Execute against a remote server (by remote name, e.g., "origin")
    #[arg(long)]
    pub remote: Option<String>,

    /// Statement endpoint base URL (e.g., "https://trino.example.com:8443")
    #[arg(long)]
    pub endpoint: String,

    /// R2RML mapping file. Each rr:tableName names a table reachable through
    /// the endpoint; rr:sqlQuery is also accepted.
    #[arg(long)]
    pub r2rml: PathBuf,

    /// R2RML mapping media type (e.g., "text/turtle"); inferred from extension if omitted
    #[arg(long)]
    pub r2rml_type: Option<String>,

    /// Branch name (defaults to "main")
    #[arg(long)]
    pub branch: Option<String>,

    /// SQL rendering dialect: trino (default), postgres, mysql, sqlite
    #[arg(long)]
    pub dialect: Option<String>,

    /// Header family: trino (default) or presto
    #[arg(long)]
    pub protocol: Option<String>,

    /// Default catalog for unqualified table names
    #[arg(long)]
    pub catalog: Option<String>,

    /// Default schema for unqualified table names
    #[arg(long)]
    pub schema: Option<String>,

    /// Protocol user (X-Trino-User); defaults to "fluree"
    #[arg(long)]
    pub user: Option<String>,

    #[command(flatten)]
    pub auth: CatalogAuthArgs,

    #[command(flatten)]
    pub google: GoogleAuthArgs,

    /// Session property (repeatable): --session query_max_run_time=5m
    #[arg(long = "session", value_name = "KEY=VALUE")]
    pub session: Vec<String>,

    /// Model ledger (name:branch) governing this source: its default graph
    /// supplies the view policies (`fluree model access enable <model> ...`)
    /// and the class/property hierarchy they entail over.
    #[arg(long, value_name = "LEDGER")]
    pub model: Option<String>,

    /// Fallback for governed requests that match no policy: `true` keeps the
    /// source readable under authentication without a model (unset: deny).
    #[arg(long, value_name = "BOOL")]
    pub default_allow: Option<bool>,

    /// Skip the duplicate-subject probe: no table is refused, and queries
    /// answer with set semantics wherever no declared key proves a map's
    /// subjects unique
    #[arg(long)]
    pub allow_duplicate_subjects: bool,
}

/// Arguments for mapping an Iceberg table as a graph source.
///
/// A graph source needs a mapping: exactly one of `--r2rml` and
/// `--stored-mapping`, which clap names together when neither is given.
#[derive(Debug, Clone, clap::Args)]
#[command(group(
    clap::ArgGroup::new("mapping")
        .required(true)
        .multiple(false)
        .args(["r2rml", "stored_mapping"])
))]
pub struct IcebergMapArgs {
    /// Graph source name (e.g., "my-iceberg-gs")
    pub name: String,

    /// Execute against a remote server (by remote name, e.g., "origin")
    #[arg(long)]
    pub remote: Option<String>,

    /// Catalog mode: "rest" (default), "direct", "glue", or "s3tables"
    #[arg(long, default_value = "rest")]
    pub mode: String,

    /// REST catalog URI (required for rest mode)
    #[arg(long)]
    pub catalog_uri: Option<String>,

    /// Table identifier in namespace.table format (e.g., "openflights.airlines").
    /// Optional: tables are defined in the --r2rml mapping file (for glue, each
    /// rr:tableName is a Glue `<database>.<table>`).
    #[arg(long)]
    pub table: Option<String>,

    /// S3 table location for direct mode (e.g., "s3://bucket/warehouse/ns/table").
    ///
    /// WAREHOUSE ROOT (multi-table): point this at the DATABASE/namespace root
    /// (e.g. "s3://bucket/warehouse/dw") of a catalog-less copy — such as a
    /// Snowflake-managed Iceberg database whose table dirs carry random suffixes
    /// (`fact_order.UIHGsQex/`). With an `--r2rml` mapping, each `rr:tableName`
    /// (e.g. `DW.FACT_ORDER`) is resolved to its own dir under the root via one
    /// S3 LIST, matching `<name>.<suffix>/` or bare `<name>/`, case-insensitively
    /// on the name. A root holding a directory per namespace
    /// (`<root>/<namespace>/<table>`, or Hive/Glue's `<namespace>.db/`) is
    /// searched there and only there, so a table missing from its namespace
    /// directory is an error; a root with no such directory ignores the
    /// namespace. Warehouse mode is auto-detected when the
    /// location's leaf directory does not name the requested table; a bare
    /// single-table location resolves as before. (A table named exactly after its
    /// parent directory would read as single-table.) No catalog/OAuth flags are
    /// needed — direct mode reads with ambient IAM credentials.
    #[arg(long)]
    pub table_location: Option<String>,

    /// AWS region of the Glue / S3 Tables catalog (glue / s3tables mode). Falls
    /// back to --s3-region, then the AWS SDK's region chain; for s3tables, the
    /// table bucket ARN's region. S3 data reads use --s3-region when given, else
    /// this region.
    #[arg(long)]
    pub region: Option<String>,

    /// AWS Glue catalog id for cross-account access (glue mode; defaults to the
    /// caller's account)
    #[arg(long)]
    pub catalog_id: Option<String>,

    /// AWS S3 Tables table-bucket ARN (required for s3tables mode),
    /// e.g. "arn:aws:s3tables:us-east-1:123456789012:bucket/my-bucket"
    #[arg(long)]
    pub table_bucket_arn: Option<String>,

    /// R2RML mapping file (Turtle format). Defines how Iceberg table rows are
    /// mapped to RDF triples; table references come from the mapping's
    /// rr:tableName entries. Required unless --stored-mapping names a mapping
    /// the remote stores
    #[arg(long)]
    pub r2rml: Option<PathBuf>,

    /// R2RML mapping media type (e.g., "text/turtle"); inferred from extension if omitted
    #[arg(long)]
    pub r2rml_type: Option<String>,

    /// A catalog connection the remote stores, by its id there (--remote
    /// only). Replaces every connection and credential option; nothing
    /// secret is sent. Needs a mapping: --r2rml or --stored-mapping
    #[arg(
        long,
        value_name = "ID",
        value_parser = stored_id,
        conflicts_with_all = INLINE_CONNECTION_ARGS
    )]
    pub stored_catalog: Option<String>,

    /// An R2RML mapping the remote stores, by its id there (--remote only).
    /// Replaces --r2rml, and implies the mapping's catalog connection, so no
    /// connection option is given; --table defaults to the mapping's first
    /// table. --stored-catalog may name the same connection
    #[arg(
        long,
        value_name = "ID",
        value_parser = stored_id,
        conflicts_with_all = INLINE_CONNECTION_ARGS,
        conflicts_with_all = ["r2rml", "r2rml_type"]
    )]
    pub stored_mapping: Option<String>,

    /// Branch name (defaults to "main")
    #[arg(long)]
    pub branch: Option<String>,

    /// Model ledger (name:branch) governing this source: its default graph
    /// supplies the view policies (`fluree model access enable <model> ...`)
    /// and the class/property hierarchy they entail over.
    #[arg(long, value_name = "LEDGER")]
    pub model: Option<String>,

    /// Fallback for governed requests that match no policy: `true` keeps the
    /// source readable under authentication without a model (unset: deny).
    #[arg(long, value_name = "BOOL")]
    pub default_allow: Option<bool>,

    #[command(flatten)]
    pub auth: CatalogAuthArgs,

    #[command(flatten)]
    pub google: GoogleAuthArgs,

    /// Warehouse identifier (REST mode)
    #[arg(long)]
    pub warehouse: Option<String>,

    /// Disable vended credentials (REST mode, enabled by default); the same
    /// as --storage-identity ambient
    #[arg(long, conflicts_with = "storage_identity")]
    pub no_vended_credentials: bool,

    #[command(flatten)]
    pub storage: StorageIdentityArgs,

    /// S3 region override
    #[arg(long)]
    pub s3_region: Option<String>,

    /// S3 endpoint override (for MinIO, LocalStack)
    #[arg(long)]
    pub s3_endpoint: Option<String>,

    /// Use path-style S3 URLs
    #[arg(long)]
    pub s3_path_style: bool,
}

/// Every `iceberg map` option that describes the catalog connection inline,
/// by clap id (a flattened group by its struct's name). A stored reference
/// names a connection the remote already holds, so none of these can stand
/// beside `--stored-catalog` or `--stored-mapping`. An explicit `--mode`
/// counts; its default does not, since clap checks conflicts against given
/// values only.
pub(crate) const INLINE_CONNECTION_ARGS: [&str; 14] = [
    "mode",
    "catalog_uri",
    "table_location",
    "region",
    "catalog_id",
    "table_bucket_arn",
    "warehouse",
    "no_vended_credentials",
    "s3_region",
    "s3_endpoint",
    "s3_path_style",
    "CatalogAuthArgs",
    "GoogleAuthArgs",
    "StorageIdentityArgs",
];

/// The id of a catalog connection or mapping a remote stores: any non-blank
/// string, sent as given.
fn stored_id(value: &str) -> Result<String, String> {
    if value.trim().is_empty() {
        Err("a stored id cannot be empty".to_string())
    } else {
        Ok(value.trim().to_string())
    }
}

/// How a catalog or SQL endpoint is authenticated: a bearer token, or OAuth2
/// client credentials (or, for an Iceberg REST catalog or SQL endpoint, a
/// Google identity; see [`GoogleAuthArgs`]). At most one; a partial OAuth2
/// set is refused.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct CatalogAuthArgs {
    /// Bearer token. Stored with the graph source; prefer --auth-bearer-env
    #[arg(long, conflicts_with = "auth_bearer_env")]
    pub auth_bearer: Option<String>,

    /// Environment variable holding the bearer token, read by the process that
    /// reads the tables. The token is not stored. With --remote, the server
    /// must list the variable in FLUREE_GRAPH_SOURCE_SECRET_ENV_VARS
    #[arg(long, value_name = "VAR")]
    pub auth_bearer_env: Option<String>,

    /// OAuth2 token URL for client credentials auth (for a Unity Catalog,
    /// defaults to the workspace's own, <unity-uri>/oidc/v1/token)
    #[arg(long)]
    pub oauth2_token_url: Option<String>,

    /// OAuth2 client ID (a Databricks service principal's application id)
    #[arg(long)]
    pub oauth2_client_id: Option<String>,

    /// OAuth2 client secret. Stored with the graph source; prefer
    /// --oauth2-client-secret-env
    #[arg(long, conflicts_with = "oauth2_client_secret_env")]
    pub oauth2_client_secret: Option<String>,

    /// Environment variable holding the OAuth2 client secret; as --auth-bearer-env
    #[arg(long, value_name = "VAR")]
    pub oauth2_client_secret_env: Option<String>,

    /// OAuth2 scope (e.g. "session:role:ICEBERG_READER" for Snowflake Horizon /
    /// Polaris; for a Unity Catalog, defaults to all-apis)
    #[arg(long)]
    pub oauth2_scope: Option<String>,

    /// OAuth2 audience
    #[arg(long)]
    pub oauth2_audience: Option<String>,
}

/// A Google identity for an Iceberg REST catalog (BigLake) or SQL endpoint:
/// one credential source, refreshed automatically.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct GoogleAuthArgs {
    /// Authenticate with the GCE/GKE metadata server's service account (a host
    /// identity: the operator can refuse it with FLUREE_GRAPH_SOURCE_HOST_IDENTITIES)
    #[arg(long)]
    pub auth_google_metadata: bool,

    /// Authenticate with the host's application-default credentials
    /// (GOOGLE_APPLICATION_CREDENTIALS, else gcloud's), e.g. after
    /// `gcloud auth application-default login`; a host identity
    #[arg(long)]
    pub auth_google_adc: bool,

    /// Environment variable holding a service-account key's JSON, read by the
    /// process that reads the tables. The key is not stored
    #[arg(long, value_name = "VAR")]
    pub auth_google_service_account_env: Option<String>,

    /// A Workload Identity Federation credential configuration (what
    /// `gcloud iam workload-identity-pools create-cred-config ... --aws`
    /// prints). Not a secret: it is stored with the graph source
    #[arg(long, value_name = "FILE")]
    pub auth_google_wif_config: Option<PathBuf>,

    /// The Google Cloud project catalog requests bill to (x-goog-user-project).
    /// BigLake requires one for every identity; default: the project a
    /// bq://projects/<P>/… or bl://projects/<P>/… warehouse names. Never sent
    /// with storage reads
    #[arg(long, value_name = "PROJECT")]
    pub auth_google_quota_project: Option<String>,

    /// OAuth scopes, comma-separated (default: cloud-platform)
    #[arg(long, value_name = "SCOPES")]
    pub auth_google_scopes: Option<String>,
}

/// Which identity reads an Iceberg source's metadata and data files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum StorageIdentity {
    /// The catalog's per-table vended credentials, required (the default for
    /// a REST catalog, and for a bl:// BigLake warehouse)
    Vended,
    /// The host's ambient AWS credential chain
    Ambient,
    /// The REST catalog's own Google identity reads gs:// (the default for a
    /// bq:// BigLake federation warehouse, which never vends)
    Catalog,
    /// A Google identity of the source's own (--storage-google-*), e.g. for
    /// --mode direct on gs://
    Google,
}

/// Which identity reads a source's files, and the source's own Google
/// identity when it is `google`.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct StorageIdentityArgs {
    /// Which identity reads the table's files. Default: catalog for a bq://
    /// warehouse, vended for a bl:// one, otherwise vended for a REST catalog
    /// (unless --no-vended-credentials) and ambient for the other modes
    #[arg(long, value_enum)]
    pub storage_identity: Option<StorageIdentity>,

    /// Read the files as the GCE/GKE metadata server's service account
    #[arg(long)]
    pub storage_google_metadata: bool,

    /// Read the files with the host's application-default credentials
    #[arg(long)]
    pub storage_google_adc: bool,

    /// Read the files as the service account whose key JSON this environment
    /// variable holds (the key is not stored)
    #[arg(long, value_name = "VAR")]
    pub storage_google_service_account_env: Option<String>,

    /// Read the files through this Workload Identity Federation credential
    /// configuration (stored with the graph source)
    #[arg(long, value_name = "FILE")]
    pub storage_google_wif_config: Option<PathBuf>,

    /// The project storage requests bill to (requester pays). Never defaulted,
    /// and never the catalog's quota project
    #[arg(long, value_name = "PROJECT")]
    pub storage_google_quota_project: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::PolicyArgs;
    use clap::Parser;

    #[derive(Parser)]
    struct PolicyOnly {
        #[command(flatten)]
        policy: PolicyArgs,
    }

    fn parse(args: &[&str]) -> PolicyArgs {
        let mut argv = vec!["fluree"];
        argv.extend_from_slice(args);
        PolicyOnly::try_parse_from(argv)
            .expect("should parse")
            .policy
    }

    /// The two flags encode a tri-state. Neither must stay unset so the ledger's
    /// `f:defaultAllow` governs — that is the whole point of the tri-state — and
    /// `--no-default-allow` is the deny-by-default escape hatch.
    #[test]
    fn default_allow_flags_parse_as_tri_state() {
        assert_eq!(parse(&[]).default_allow_opt(), None);
        assert_eq!(parse(&["--default-allow"]).default_allow_opt(), Some(true));
        assert_eq!(
            parse(&["--no-default-allow"]).default_allow_opt(),
            Some(false)
        );
    }

    #[test]
    fn default_allow_flags_are_mutually_exclusive() {
        let err = PolicyOnly::try_parse_from(["fluree", "--default-allow", "--no-default-allow"])
            .err()
            .expect("clap should reject both at once");
        assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    fn resolved(args: &[&str]) -> super::RequestPolicy {
        parse(args).resolve().expect("flags resolve")
    }

    /// Either explicit spelling is a policy flag on its own, so `inject_into_opts`
    /// and the remote header builder both run for it.
    #[test]
    fn explicit_default_allow_alone_counts_as_set() {
        assert!(!resolved(&[]).is_set());
        assert!(resolved(&["--default-allow"]).is_set());
        assert!(resolved(&["--no-default-allow"]).is_set());
    }

    const QUERY: super::PolicyOrigin<'static> = super::PolicyOrigin::Opts("the query");

    #[test]
    fn merge_into_opts_carries_explicit_false() {
        let mut opts = serde_json::Map::new();
        resolved(&["--no-default-allow"])
            .merge_into_opts(&mut opts, QUERY)
            .unwrap();
        assert_eq!(
            opts.get("default-allow"),
            Some(&serde_json::Value::Bool(false))
        );

        let mut opts = serde_json::Map::new();
        resolved(&["--default-allow"])
            .merge_into_opts(&mut opts, QUERY)
            .unwrap();
        assert_eq!(
            opts.get("default-allow"),
            Some(&serde_json::Value::Bool(true))
        );

        // Unset injects nothing, leaving config free to govern.
        let mut opts = serde_json::Map::new();
        resolved(&["--as", "did:key:alice"])
            .merge_into_opts(&mut opts, QUERY)
            .unwrap();
        assert!(!opts.contains_key("default-allow"));
    }

    /// A flag and the body's `opts` naming one option differently is refused,
    /// naming both: neither silently replaces the other. (Body opts used to win
    /// here, so `--no-default-allow` was dropped under `"default-allow": true`.)
    #[test]
    fn a_flag_disagreeing_with_body_opts_is_refused() {
        let mut opts = serde_json::Map::new();
        opts.insert("defaultAllow".to_string(), serde_json::Value::Bool(true));
        let err = resolved(&["--no-default-allow"])
            .merge_into_opts(&mut opts, QUERY)
            .expect_err("disagreement must be refused");
        assert!(err.contains("--no-default-allow"), "{err}");
        assert!(err.contains("the query's opts.default-allow true"), "{err}");

        let mut opts = serde_json::Map::new();
        opts.insert("identity".to_string(), "ex:bob".into());
        let err = resolved(&["--as", "ex:alice"])
            .merge_into_opts(&mut opts, QUERY)
            .expect_err("disagreement must be refused");
        assert!(err.contains(r#"--as "ex:alice""#), "{err}");
        assert!(err.contains(r#"opts.identity "ex:bob""#), "{err}");

        let pragma = super::PolicyOrigin::Pragma("the query");
        let own = fluree_db_api::GovernanceOptions {
            policy_class: Some(vec!["ex:B".into()]),
            ..Default::default()
        };
        let err = resolved(&["--policy-class", "ex:A"])
            .reconcile(&own, pragma)
            .expect_err("disagreement must be refused");
        assert!(err.contains(r#"--policy-class ["ex:A"]"#), "{err}");
        assert!(err.contains("`# PRAGMA policy-class`"), "{err}");
    }

    /// A `null` for an option a flag sets is a disagreement too, refused under
    /// any spelling, as is a null `opts`. `GovernanceOptions::from_json` reads a
    /// null as unset, so the comparison alone let it through, and where the
    /// request is layered (a multi-query) the null then cleared the flag the
    /// outer layer carried.
    #[test]
    fn a_null_for_a_flagged_option_is_refused() {
        for (args, key, flag) in [
            (
                vec!["--no-default-allow"],
                "default-allow",
                "--no-default-allow",
            ),
            (vec!["--default-allow"], "defaultAllow", "--default-allow"),
            (vec!["--as", "ex:alice"], "identity", r#"--as "ex:alice""#),
            (
                vec!["--policy-class", "ex:A"],
                "policy_class",
                r#"--policy-class ["ex:A"]"#,
            ),
            (
                vec!["--policy", r#"{"@id":"ex:p"}"#],
                "policy",
                "--policy/--policy-file",
            ),
            (
                vec!["--policy-values", r#"{"?$d":"x"}"#],
                "policyValues",
                "--policy-values/--policy-values-file",
            ),
        ] {
            let mut opts = serde_json::Map::new();
            opts.insert(key.to_string(), serde_json::Value::Null);
            let theirs = format!("the query's opts.{key} null");

            let body = serde_json::json!({ "opts": opts.clone() });
            let err = resolved(&args)
                .reconcile_jsonld(&body, "the query")
                .expect_err("a null must not clear a flag");
            assert!(err.contains(flag) && err.contains(&theirs), "{err}");

            let err = resolved(&args)
                .merge_into_opts(&mut opts, QUERY)
                .expect_err("a null must not clear a flag");
            assert!(err.contains(flag) && err.contains(&theirs), "{err}");
        }

        let err = resolved(&["--no-default-allow"])
            .reconcile_jsonld(&serde_json::json!({ "opts": null }), "the query")
            .expect_err("a null opts must not clear the flags");
        assert!(err.contains("--no-default-allow"), "{err}");
        assert!(err.contains("the query's opts, which is null"), "{err}");

        // A null for an option no flag sets is the request's own business, and
        // with no flag set there is nothing to clear.
        resolved(&["--no-default-allow"])
            .reconcile_jsonld(
                &serde_json::json!({ "opts": { "identity": null } }),
                "the query",
            )
            .unwrap();
        resolved(&[])
            .reconcile_jsonld(&serde_json::json!({ "opts": null }), "the query")
            .unwrap();
    }

    /// Agreeing values, and options only one side names, combine.
    #[test]
    fn agreeing_and_disjoint_options_combine() {
        let mut opts = serde_json::Map::new();
        opts.insert(
            "policy-class".to_string(),
            serde_json::json!(["ex:B", "ex:A"]),
        );
        opts.insert("policyValues".to_string(), serde_json::json!({"?$d": "x"}));
        resolved(&[
            "--policy-class",
            "ex:A",
            "--policy-class",
            "ex:B",
            "--as",
            "ex:alice",
            "--no-default-allow",
        ])
        .merge_into_opts(&mut opts, QUERY)
        .unwrap();
        assert_eq!(opts["policy-class"], serde_json::json!(["ex:B", "ex:A"]));
        assert_eq!(opts["identity"], serde_json::json!("ex:alice"));
        assert_eq!(opts["default-allow"], serde_json::json!(false));
        // The body's own spelling stays the only one.
        assert!(!opts.contains_key("policy-values"));

        let own = fluree_db_api::GovernanceOptions {
            identity: Some("ex:alice".into()),
            default_allow: Some(false),
            ..Default::default()
        };
        let merged = resolved(&["--as", "ex:alice", "--policy-class", "ex:A"])
            .reconcile(&own, QUERY)
            .unwrap();
        assert_eq!(merged.identity.as_deref(), Some("ex:alice"));
        assert_eq!(merged.policy_class, Some(vec!["ex:A".to_string()]));
        assert_eq!(merged.default_allow, Some(false));
    }

    /// A flag that cannot be read or parsed fails resolution, which every
    /// command runs before it picks a route. The remote transport used to parse
    /// `--policy` and `--policy-values` per request and skip a failure, so the
    /// request went out without them.
    #[test]
    fn unreadable_policy_flags_fail_resolution() {
        let missing = std::env::temp_dir().join("fluree-cli-no-such-policy-file.json");
        let missing = missing.to_str().unwrap();
        for (args, needle) in [
            (vec!["--policy", "{not json"], "--policy is not valid JSON"),
            (
                vec!["--policy-file", missing],
                "could not read --policy-file",
            ),
            (
                vec!["--policy-values", "{not json"],
                "--policy-values is not valid JSON",
            ),
            (
                vec!["--policy-values", "[1]"],
                "--policy-values must be a JSON object",
            ),
            (
                vec!["--policy-values-file", missing],
                "could not read --policy-values-file",
            ),
        ] {
            let err = parse(&args).resolve().expect_err("must not resolve");
            assert!(err.contains(needle), "{args:?}: {err}");
        }
    }

    /// Every flag reaches the headers, parsed once.
    #[test]
    fn headers_carry_every_flag() {
        let policy = resolved(&[
            "--as",
            "ex:alice",
            "--policy-class",
            "ex:A",
            "--policy-class",
            "ex:B",
            "--policy",
            r#"{"@id": "ex:p"}"#,
            "--policy-values",
            r#"{"?$dept": "eng"}"#,
            "--no-default-allow",
        ]);
        assert_eq!(
            policy.headers(),
            vec![
                ("fluree-identity", "ex:alice".to_string()),
                ("fluree-policy-class", "ex:A".to_string()),
                ("fluree-policy-class", "ex:B".to_string()),
                ("fluree-policy", r#"{"@id":"ex:p"}"#.to_string()),
                ("fluree-policy-values", r#"{"?$dept":"eng"}"#.to_string()),
                ("fluree-default-allow", "false".to_string()),
            ]
        );
        assert!(resolved(&[]).headers().is_empty());
    }
}

/// `fluree doc` — documents in, a graph-RAG ledger out.
#[allow(clippy::large_enum_variant)]
#[derive(Subcommand, Debug)]
pub enum DocAction {
    /// Parse documents into a ledger: DoCO structure graph, retrieval chunks, embeddings, and a full-text index
    ///
    /// Reads PDF, Markdown, HTML, DOCX, PPTX, XLSX, WebVTT and SubRip
    /// transcripts, email (.eml, .msg) and images. Parsing is deterministic
    /// and local; with `[doc.vlm]` (or `[doc.llm]`) configured, pages the
    /// parser could not read are escalated to that vision model. With
    /// `[doc.embedding]` configured every chunk is embedded. Parses and model
    /// readings are cached under `.fluree/cache/doc/`, so a re-run only pays
    /// for what changed.
    ///
    /// Examples:
    ///   fluree doc ingest ./contracts --ledger contracts
    ///   fluree doc ingest report.pdf notes/ -l docs --no-escalate
    ///   fluree config set doc.embedding.url http://localhost:11434/v1
    ///   fluree config set doc.embedding.model nomic-embed-text
    #[command(verbatim_doc_comment)]
    Ingest(DocIngestArgs),

    /// Parse one document and print its DoCO graph, without writing to a ledger
    ///
    /// Prints the structure graph `fluree doc ingest` would write for this
    /// file, as JSON-LD: sections, paragraphs, lists, tables and their cells,
    /// each with character offsets into the text projection and, for a PDF,
    /// page and bounding box. `--format text` prints that projection instead.
    /// Needs no project; where there is one (or a global config), its
    /// `[doc.vlm]` reads what the deterministic pass could not, and its parse
    /// cache is used.
    ///
    /// Examples:
    ///   fluree doc parse report.pdf > report.jsonld
    ///   fluree doc parse call.vtt --format text
    ///   fluree doc parse memo.docx --doc-iri https://example.org/doc/memo
    #[command(verbatim_doc_comment)]
    Parse(DocParseArgs),

    /// Read one document with an extraction model and print the reading,
    /// without writing to a ledger
    ///
    /// Parses the file as `fluree doc parse` does, sends its text and
    /// structure with the ontology and catalog to the HTTP reader that
    /// serves `--model` (`[doc.reader]`), and prints its reading: a Fluree DB
    /// transaction holding the run, the facts in the ontology's terms, the
    /// claims behind them and the mentions (`--include`), each mention
    /// anchored to the text's offsets. Needs no project; where there is one
    /// (or a global config), its `[doc]` settings and caches are used. What
    /// the read was billed, and each call's run, release and request ID, go
    /// to stderr.
    ///
    /// Examples:
    ///   fluree doc read invoice.pdf --ontology invoices.ttl --model reader-small
    ///   fluree doc read memo.docx --ontology onto.ttl --catalog people.ttl --format turtle
    ///   fluree doc read call.vtt --ontology onto.ttl -o call.trig --format trig
    ///   fluree doc read memo.md --ontology onto.ttl --include none > facts.jsonld
    #[command(verbatim_doc_comment)]
    Read(DocReadArgs),

    /// Search a ledger's chunks by meaning (vector) or by words (full-text)
    ///
    /// Examples:
    ///   fluree doc search "termination notice period" -l contracts
    ///   fluree doc search "LM358B supply voltage" --mode text -n 5
    #[command(verbatim_doc_comment)]
    Search(DocSearchArgs),
}

#[derive(Args, Debug)]
pub struct DocIngestArgs {
    /// Files or directories to ingest
    #[arg(required = true, value_name = "PATH")]
    pub paths: Vec<PathBuf>,

    /// Target ledger (default: the active ledger). Created when missing.
    #[arg(short = 'l', long, value_name = "LEDGER")]
    pub ledger: Option<String>,

    /// IRI prefix documents are minted under; the path relative to the
    /// ingested directory is appended, so a document keeps its IRI across runs
    #[arg(long, default_value = "urn:fluree:doc:", value_name = "IRI")]
    pub base_iri: String,

    /// Skip embeddings even when `[doc.embedding]` is configured
    #[arg(long)]
    pub no_embed: bool,

    /// Never call a vision model, whatever `[doc.vlm]` says
    #[arg(long)]
    pub no_escalate: bool,

    /// Skip indexing after the run: the ledger's own index and the
    /// full-text index
    #[arg(long)]
    pub no_index: bool,

    /// Neither read nor write the parse and reading caches
    #[arg(long)]
    pub no_cache: bool,

    /// Re-ingest documents already in the ledger with the same content,
    /// parser and embedding model
    #[arg(long)]
    pub force: bool,

    /// Emit a chunk once its buffer reaches this many characters
    #[arg(long, default_value_t = 1500, value_name = "N")]
    pub min_chars: usize,

    /// Split a single element longer than this many characters
    #[arg(long, default_value_t = 4000, value_name = "N")]
    pub max_chars: usize,

    /// Most crops one document may send to the vision model
    #[arg(long, default_value_t = 70, value_name = "N")]
    pub max_crops: usize,

    /// Ontology the language model extracts against: a ledger, or a
    /// `.ttl` / `.jsonld` file. Needs `[doc.llm]` (or a Fluree AI account)
    #[arg(long, value_name = "LEDGER|FILE")]
    pub ontology: Option<String>,

    /// The extraction model: one a `[doc.reader]` serves (its `models`),
    /// which reads each document whole against `--ontology` and `--catalog`,
    /// or a language model name for `[doc.llm]`. Default: `doc.model`, else
    /// `[doc.llm] model`
    #[arg(long, value_name = "ID")]
    pub model: Option<String>,

    /// What the reader may keep for the next request sharing it: `ontology`,
    /// `catalog` (the ontology and catalog), or `off` (nothing, overriding
    /// `doc.reader.cache`). Config: `doc.reader.cache`
    #[arg(long, value_name = "ontology|catalog|off")]
    pub cache: Option<String>,

    /// What a reader's answer holds besides the facts, which it always
    /// holds: `claims` (the claim behind each fact), `mentions` (each
    /// occurrence in the text and the record it links to), both, or `none`.
    /// Default: `claims,mentions`
    #[arg(long, value_name = "claims,mentions|claims|mentions|none")]
    pub include: Option<String>,

    /// Known entities, a catalog, to find by their labels (`skos:prefLabel`,
    /// `skos:altLabel`, `skos:hiddenLabel`, `rdfs:label`, `schema:name`): a
    /// ledger, a graph source mapped over a table (`fluree iceberg|sql|delta
    /// map`), or a `.ttl` / `.jsonld` file, optionally scoped to one class
    /// with `#Class`. Repeatable. A mention keeps the entity's own IRI
    #[arg(long, visible_alias = "catalog", value_name = "LEDGER|FILE[#CLASS]", action = clap::ArgAction::Append)]
    pub entities: Vec<String>,

    /// What becomes of the relations the language model reports: `direct`
    /// writes an edge for every predicate the model admits, `reified` keeps
    /// them as review nodes only, `off` extracts entities alone. A reader's
    /// facts always come with its reading (see `--include`)
    #[arg(long, value_enum, default_value_t = DocRelationMode::Direct)]
    pub relations: DocRelationMode,

    /// A file of project priorities placed in the extraction prompt
    /// (config: `doc.extraction.guidance`)
    #[arg(long, value_name = "FILE")]
    pub guidance: Option<PathBuf>,

    /// A file replacing the extraction system prompt; keeps the `{model}`
    /// and `{guidance}` slots (config: `doc.extraction.system_prompt`)
    #[arg(long, value_name = "FILE")]
    pub system_prompt: Option<PathBuf>,

    /// A file replacing the extraction user prompt; keeps the `{existing}`
    /// and `{document}` slots (config: `doc.extraction.user_prompt`)
    #[arg(long, value_name = "FILE")]
    pub user_prompt: Option<PathBuf>,

    /// Chunks sent to the language model at once (config:
    /// `doc.extraction.concurrency`, default 4)
    #[arg(long, value_name = "N")]
    pub concurrency: Option<usize>,

    /// Drop new entities whose class is not in the ontology instead of
    /// keeping them flagged `doc:offModel` (config: `doc.extraction.drop_off_model`)
    #[arg(long)]
    pub drop_off_model: bool,

    /// Language of the documents, for stemming in the entity scan
    #[arg(long, default_value = "en", value_name = "CODE")]
    pub lang: String,

    /// Skip entity and relation extraction even when `--ontology` or `--entities` is given
    #[arg(long)]
    pub no_extract: bool,

    /// Parse, chunk and embed, then report what would be written — write nothing
    #[arg(long)]
    pub dry_run: bool,

    /// Also write each document's transaction as `<relative-path>.jsonld` here
    #[arg(long, value_name = "DIR")]
    pub out_dir: Option<PathBuf>,
}

#[derive(Args, Debug)]
pub struct DocParseArgs {
    /// The document to parse
    #[arg(value_name = "FILE")]
    pub file: PathBuf,

    /// `doco` prints the structure graph; `text` prints the plain-text
    /// projection its `nif:beginIndex`/`nif:endIndex` offsets index into
    #[arg(long, value_enum, default_value_t = DocParseFormat::Doco)]
    pub format: DocParseFormat,

    /// Write to this file instead of stdout
    #[arg(short = 'o', long, value_name = "FILE")]
    pub output: Option<PathBuf>,

    /// IRI prefix the file name is appended to, forming the document IRI,
    /// as `doc ingest` does
    #[arg(long, default_value = "urn:fluree:doc:", value_name = "IRI")]
    pub base_iri: String,

    /// The document IRI in full, in place of `--base-iri` and the file name
    #[arg(long, value_name = "IRI", conflicts_with = "base_iri")]
    pub doc_iri: Option<String>,

    /// Never call a vision model, whatever `[doc.vlm]` says
    #[arg(long)]
    pub no_escalate: bool,

    /// Most crops the document may send to the vision model
    #[arg(long, default_value_t = 70, value_name = "N")]
    pub max_crops: usize,

    /// Neither read nor write the parse and reading caches
    #[arg(long)]
    pub no_cache: bool,
}

#[derive(Args, Debug)]
pub struct DocReadArgs {
    /// The document to read
    #[arg(value_name = "FILE")]
    pub file: PathBuf,

    /// Ontology to read against: a `.ttl` / `.nt` / `.jsonld` / `.json`
    /// file, or a ledger in the project
    #[arg(long, value_name = "FILE|LEDGER")]
    pub ontology: String,

    /// Known entities, a catalog, to link mentions to: a file, a ledger,
    /// or a graph source mapped over a table, optionally scoped to one
    /// class with `#Class`. Repeatable
    #[arg(long, visible_alias = "catalog", value_name = "FILE|LEDGER[#CLASS]", action = clap::ArgAction::Append)]
    pub entities: Vec<String>,

    /// The extraction model, one a `[doc.reader]` serves. Default: `doc.model`
    #[arg(long, value_name = "ID")]
    pub model: Option<String>,

    /// What the reader may keep for the next request sharing it: `ontology`,
    /// `catalog`, or `off` (nothing, overriding `doc.reader.cache`). Config:
    /// `doc.reader.cache`
    #[arg(long, value_name = "ontology|catalog|off")]
    pub cache: Option<String>,

    /// What the reading holds besides the facts, which it always holds:
    /// `claims` (the claim behind each fact), `mentions` (each occurrence
    /// in the text and the record it links to), both, or `none`
    #[arg(
        long,
        value_name = "claims,mentions|claims|mentions|none",
        default_value = "claims,mentions"
    )]
    pub include: String,

    /// `jsonld` prints the reading as the reader wrote it, a Fluree DB
    /// transaction (`fluree insert -f` takes it). A document read in
    /// several calls is a transaction per call, so as `jsonld` it needs
    /// `-o`, and each call goes to a file of its own. `trig` is the same as
    /// TriG, the run in `<#txn-meta>`; `turtle` its statements without the
    /// run
    #[arg(long, value_enum, default_value_t = DocReadFormat::Jsonld)]
    pub format: DocReadFormat,

    /// Write to this file instead of stdout. A JSON-LD reading of several
    /// calls goes to a file per call named after it: `FILE-1.jsonld`, …
    #[arg(short = 'o', long, value_name = "FILE")]
    pub output: Option<PathBuf>,

    /// IRI prefix the file name is appended to, forming the document IRI,
    /// as `doc ingest` does
    #[arg(long, default_value = "urn:fluree:doc:", value_name = "IRI")]
    pub base_iri: String,

    /// The document IRI in full, in place of `--base-iri` and the file name
    #[arg(long, value_name = "IRI", conflicts_with = "base_iri")]
    pub doc_iri: Option<String>,

    /// Never call a vision model, whatever `[doc.vlm]` says
    #[arg(long)]
    pub no_escalate: bool,

    /// Most crops the document may send to the vision model
    #[arg(long, default_value_t = 70, value_name = "N")]
    pub max_crops: usize,

    /// Neither read nor write the parse and reading caches
    #[arg(long)]
    pub no_cache: bool,
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum DocReadFormat {
    Jsonld,
    Turtle,
    Trig,
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum DocParseFormat {
    Doco,
    Text,
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum DocRelationMode {
    Direct,
    Reified,
    Off,
}

#[derive(Args, Debug)]
pub struct DocSearchArgs {
    /// What to look for
    #[arg(required = true, value_name = "QUERY")]
    pub query: String,

    /// Ledger to search (default: the active ledger)
    #[arg(short = 'l', long, value_name = "LEDGER")]
    pub ledger: Option<String>,

    /// Results to return
    #[arg(short = 'n', long, default_value_t = 10, value_name = "N")]
    pub limit: usize,

    /// `vector` embeds the query with `[doc.embedding]` and scores every
    /// chunk's embedding by cosine similarity; `text` runs BM25; `hybrid` runs
    /// both and fuses their scores, each first mapped to 0–1; `auto` picks
    /// hybrid when the chunks carry embeddings, the full-text index exists and
    /// the query can be embedded, else whichever there is
    #[arg(long, value_enum, default_value_t = DocSearchMode::Auto)]
    pub mode: DocSearchMode,

    /// Print the raw query result as JSON instead of a summary
    #[arg(long)]
    pub json: bool,
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum DocSearchMode {
    Auto,
    Vector,
    Text,
    Hybrid,
}
