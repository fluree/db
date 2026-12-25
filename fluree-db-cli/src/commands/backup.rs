//! `fluree backup` — back up a Raft cluster into a repository, and restore a
//! new cluster from one.
//!
//! The command reads the cluster's store directly and talks to its private
//! admin routes for the checkpoint and the restore install. See
//! `docs/operations/raft-clusters.md` for the procedure.

use crate::cli::{BackupAction, BackupClusterArgs, BackupRepoArgs, BackupStoreArgs};
use crate::error::{CliError, CliResult, EXIT_BACKUP_UNFINISHED};
use colored::Colorize;
use comfy_table::ContentArrangement;
use fluree_db_backup::open::{self, Access};
use fluree_db_backup::{
    abort_job, run_backup, run_restore, sync_erasures, AdminClient, BackupOptions, BackupReport,
    Cluster, CopyCounts, ErasureState, JobKind, MissingTransaction, ObjectStore, Policy,
    Repository, RestoreOptions, RestoreReport,
};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

pub async fn run(action: BackupAction) -> CliResult<()> {
    match action {
        BackupAction::Init { repo, keep_days } => {
            let store = repo_store(&repo).await?;
            let encrypted = store.encrypted();
            Repository::init(store, Policy { keep_days })
                .await
                .map_err(backup_err)?;
            println!(
                "{} repository initialized at {}",
                "✓".green().bold(),
                location(&repo)
            );
            if encrypted {
                println!("  it is encrypted: without its key, no backup in it can be read");
            } else {
                println!("  it is not encrypted; to encrypt one, initialize it with --repo-key");
            }
            Ok(())
        }
        BackupAction::Policy {
            repo,
            keep_days,
            keep_all,
        } => {
            let repository = open_repo(&repo).await?;
            let keep_days = if keep_all { None } else { keep_days };
            repository
                .set_policy(Policy { keep_days })
                .await
                .map_err(backup_err)?;
            println!("{} {}", "✓".green().bold(), describe_policy(keep_days));
            Ok(())
        }
        BackupAction::Run {
            repo,
            store,
            cluster,
            no_collect,
            time_limit,
            allow_plaintext,
            json,
        } => {
            let time_limit = time_limit
                .map(|limit| super::token::parse_duration(&limit))
                .transpose()?
                .map(Duration::from_secs);
            if time_limit.is_some_and(|limit| limit.is_zero()) {
                return Err(CliError::Usage(
                    "--time-limit must be longer than zero".to_string(),
                ));
            }
            let repository = open_repo(&repo).await?;
            let live = cluster_store(&store, Access::ReadLive).await?;
            let options = BackupOptions {
                collect: !no_collect,
                time_limit,
                allow_plaintext,
                ..BackupOptions::default()
            };
            let ran = run_backup(live, &repository, &admin_client(&cluster), &options).await;
            if let Err(e @ fluree_db_backup::Error::TimeLimit { .. }) = &ran {
                eprintln!("{} {e}", "!".yellow());
                return Err(CliError::ExitCode(EXIT_BACKUP_UNFINISHED));
            }
            let report = ran.map_err(backup_err)?;
            if json {
                print_json(&report)
            } else {
                print_backup(&report);
                Ok(())
            }
        }
        BackupAction::SyncErasures {
            repo,
            store,
            allow_plaintext,
            json,
        } => {
            let repository = open_repo(&repo).await?;
            let live = cluster_store(&store, Access::ReadLive).await?;
            let synced = sync_erasures(live, &repository, allow_plaintext)
                .await
                .map_err(backup_err)?;
            if json {
                print_json(&synced)
            } else {
                println!("{} {}", "✓".green().bold(), describe_erasures(&synced));
                Ok(())
            }
        }
        BackupAction::List { repo, json } => list(&repo, json).await,
        BackupAction::Abort {
            repo,
            job,
            members,
            admin_token,
            repository_only,
        } => {
            let repository = open_repo(&repo).await?;
            let state = repository.state().await.map_err(backup_err)?;
            let is_restore = state
                .jobs
                .iter()
                .any(|j| j.id == job && j.kind == JobKind::Restore);
            if is_restore && members.is_empty() && !repository_only {
                return Err(CliError::Usage(format!(
                    "job {job} is a restore: give the cluster it restores into with --cluster, \
                     or --repository-only for a cluster you are discarding"
                )));
            }
            let cluster = (!members.is_empty()).then(|| {
                admin_client(&BackupClusterArgs {
                    members,
                    admin_token,
                })
            });
            let aborted = abort_job(
                &repository,
                &job,
                cluster.as_ref().map(|c| c as &dyn Cluster),
            )
            .await
            .map_err(backup_err)?;
            println!(
                "{} aborted {:?} job {}",
                "✓".green().bold(),
                aborted.kind,
                aborted.id
            );
            if aborted.kind == JobKind::Restore {
                if cluster.is_some() {
                    println!(
                        "  the cluster dropped what the restore staged; empty its store before \
                         restoring into it again"
                    );
                } else {
                    println!(
                        "  {} the cluster was not asked: whether it installed the restore is \
                         unknown, and it may hold staged parts that refuse another restore",
                        "!".yellow()
                    );
                }
            }
            Ok(())
        }
        BackupAction::Restore {
            repo,
            store,
            cluster,
            checkpoint,
            allow_plaintext,
            json,
        } => {
            let repository = open_repo(&repo).await?;
            let target = cluster_store(&store, Access::Write).await?;
            let options = RestoreOptions {
                checkpoint,
                allow_plaintext,
                ..RestoreOptions::default()
            };
            let report = run_restore(&repository, target, &admin_client(&cluster), &options)
                .await
                .map_err(backup_err)?;
            if json {
                print_json(&report)
            } else {
                print_restore(&report);
                Ok(())
            }
        }
    }
}

async fn list(repo: &BackupRepoArgs, json: bool) -> CliResult<()> {
    let state = open_repo(repo).await?.state().await.map_err(backup_err)?;
    if json {
        return print_json(&state);
    }
    println!("{}", describe_policy(state.policy.keep_days));
    if state.checkpoints.is_empty() {
        println!("No checkpoints published.");
    } else {
        let mut table = crate::output::new_table();
        table.set_content_arrangement(ContentArrangement::Dynamic);
        table.set_header(vec!["CHECKPOINT", "SOURCE", "CAPTURED", "PINNED"]);
        for checkpoint in state.checkpoints.iter().rev() {
            let pinned = state.pins.iter().any(|p| p.checkpoint == checkpoint.id);
            table.add_row(vec![
                checkpoint.id.clone(),
                checkpoint.source.to_string(),
                timestamp(checkpoint.captured_at_ms),
                if pinned { "yes" } else { "" }.to_string(),
            ]);
        }
        println!("{table}");
    }
    match &state.erasures {
        Some(erasures) => println!("{}", describe_erasures(erasures)),
        None => println!("Erasures and removals have never been synced."),
    }
    let now = chrono::Utc::now().timestamp_millis();
    for job in &state.jobs {
        let lease = if job.lease_live(now) {
            format!("held until {}", timestamp(job.lease_until_ms))
        } else {
            format!(
                "lease expired; the next run of its kind takes it over, \
                 or `fluree backup abort {}` drops it",
                job.id
            )
        };
        println!(
            "Job {} ({:?}, started {}): {lease}",
            job.id,
            job.kind,
            timestamp(job.started_at_ms)
        );
    }
    if !state.expired.is_empty() {
        println!(
            "Expired, waiting for collection: {}",
            state
                .expired
                .iter()
                .map(|c| c.id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    Ok(())
}

fn print_backup(report: &BackupReport) {
    match &report.published {
        Some(checkpoint) => println!(
            "{} published checkpoint {} ({}): {} branches",
            "✓".green().bold(),
            checkpoint.id,
            checkpoint.source,
            report.branches
        ),
        None => println!(
            "{} nothing changed since the newest checkpoint; none published",
            "✓".green().bold()
        ),
    }
    if report.resumed {
        println!("  resumed an earlier run");
    }
    if report.recaptures > 0 {
        println!(
            "  took {} new checkpoint(s) after objects changed under the run",
            report.recaptures
        );
    }
    let copied = &report.copied;
    println!(
        "  {} objects written ({}), {} already in the repository, {} commits read",
        copied.objects_written,
        bytes(copied.bytes_written),
        copied.objects_present,
        copied.commits_read
    );
    print_provider_copies(copied);
    for index in &report.uncovered {
        let which = match &index.reasoning_index {
            Some(id) => format!("reasoning index {id}"),
            None => "index".to_string(),
        };
        println!(
            "  {} {}: {which} not backed up ({})",
            "!".yellow(),
            index.branch,
            index.why
        );
    }
    for what in &report.not_copied {
        println!("  {} not copied: {what}", "!".yellow());
    }
    print_missing(&report.missing_transactions);
    if !report.expired.is_empty() {
        println!("  expired: {}", report.expired.join(", "));
    }
    if let Some(collected) = &report.collected {
        println!(
            "  collected: {} objects and {} seals deleted, {} checkpoint(s) removed",
            collected.objects_deleted,
            collected.seals_deleted,
            collected.checkpoints_removed.len()
        );
        if collected.erased_commits > 0 {
            println!(
                "  what was erased from {} commit(s) is deleted from every checkpoint",
                collected.erased_commits
            );
        }
        for what in &collected.unreadable {
            println!(
                "  {} unreadable in the repository, kept what it may reach: {what}",
                "!".yellow()
            );
        }
    }
}

/// One line a branch: a ledger cloned without its transactions lacks them
/// all.
fn print_missing(missing: &[MissingTransaction]) {
    let mut branches: BTreeMap<&str, Vec<&MissingTransaction>> = BTreeMap::new();
    for transaction in missing {
        let of = branches.entry(&transaction.branch).or_default();
        of.push(transaction);
    }
    for (branch, missing) in branches {
        let damaged = missing.iter().filter(|m| m.damaged).count();
        println!(
            "  {} {branch}: {} commit(s) without their transaction, which the cluster's store \
             lacks or holds damaged ({damaged} damaged); first is {}",
            "!".yellow(),
            missing.len(),
            missing[0].commit
        );
    }
}

fn print_restore(report: &RestoreReport) {
    println!(
        "{} restored checkpoint {} at log index {}",
        "✓".green().bold(),
        report.checkpoint,
        report.log_index
    );
    let copied = &report.copied;
    println!(
        "  {} objects written ({}), {} already in the store",
        copied.objects_written,
        bytes(copied.bytes_written),
        copied.objects_present
    );
    print_provider_copies(copied);
    if report.erased_commits > 0 {
        println!(
            "  {} permanently erased commit(s) restored as their erasures",
            report.erased_commits
        );
    }
    match report.erasures_synced_at_ms {
        Some(at) => println!(
            "  applied every erasure and removal made before {}",
            timestamp(at)
        ),
        None => println!(
            "  {} the repository never synced erasures and removals: none is applied",
            "!".yellow()
        ),
    }
    if report.erased_since {
        println!(
            "  {} an earlier run had installed this restore, and the repository has learned of \
             permanent erasures since. They are not applied: erase the data again in the \
             restored cluster",
            "!".yellow()
        );
    }
    for again in &report.current_again {
        println!(
            "  {} {}: {} value(s) removed after this checkpoint are current again; remove \
             them again",
            "!".yellow(),
            again.ledger,
            again.occurrences
        );
    }
    for what in &report.not_copied {
        println!("  {} not restored: {what}", "!".yellow());
    }
    print_missing(&report.missing_transactions);
    if !report.reindex.is_empty() {
        println!(
            "  {} these ledgers restored without an index; reindex each \
             (POST /v1/fluree/reindex):",
            "!".yellow()
        );
        for ledger in &report.reindex {
            println!("    {ledger}");
        }
    }
    if !report.refresh_reasoning.is_empty() {
        println!(
            "  {} these reasoning indexes restored empty; refresh each:",
            "!".yellow()
        );
        for index in &report.refresh_reasoning {
            println!(
                "    fluree reasoning-indexes refresh {} --index {}",
                index.branch, index.index
            );
        }
    }
    if !report.resync.is_empty() {
        println!(
            "  {} these graph sources restored without their index; rebuild each:",
            "!".yellow()
        );
        for source in &report.resync {
            let how = match source.source_type.as_str() {
                "Bm25" => format!("fluree bm25 sync --index {}", source.id),
                "Vector" => "resync_vector_index in the Rust API".to_string(),
                other => format!("a {other} source"),
            };
            println!("    {} ({how})", source.id);
        }
    }
    if !report.cannot_rebuild.is_empty() {
        println!(
            "  {} these graph sources restored without their index, which this release \
             cannot rebuild:",
            "!".yellow()
        );
        for source in &report.cannot_rebuild {
            println!("    {} ({})", source.id, source.source_type);
        }
    }
}

fn print_provider_copies(copied: &CopyCounts) {
    if copied.copied_by_provider > 0 {
        println!(
            "  {} of the objects written were copied within S3",
            copied.copied_by_provider
        );
    }
}

fn describe_erasures(erasures: &ErasureState) -> String {
    let synced = format!(
        "Erasures and removals synced up to {}; {} erased commit(s) known.",
        timestamp(erasures.synced_at_ms),
        erasures.commits
    );
    if erasures.known == erasures.purged {
        synced
    } else {
        format!(
            "{synced} Checkpoints may still hold what was erased: a run deletes it once the \
             cluster has purged its own."
        )
    }
}

fn describe_policy(keep_days: Option<u32>) -> String {
    match keep_days {
        Some(days) => format!(
            "A restore can reach back {days} day(s): a checkpoint expires once the one \
             after it is older than that. The newest is always kept."
        ),
        None => "Every checkpoint is kept.".to_string(),
    }
}

/// The repository as its messages name it.
fn location(repo: &BackupRepoArgs) -> String {
    match (&repo.repo, &repo.repo_config) {
        (Some(location), _) => location.clone(),
        (None, Some(config)) => format!("the location in {}", config.display()),
        (None, None) => "no location".to_string(),
    }
}

/// Holds the repository's key when `--repo-key` does not. Read here and not
/// by the argument parser, which would take it for the option and refuse it
/// beside `--repo-config`: a config can name this variable itself.
const REPO_KEY_VAR: &str = "FLUREE_BACKUP_KEY";

fn repo_key_var() -> CliResult<Option<String>> {
    match std::env::var(REPO_KEY_VAR) {
        Ok(key) => Ok(Some(key)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        // The error itself prints the value.
        Err(std::env::VarError::NotUnicode(_)) => Err(CliError::Usage(format!(
            "{REPO_KEY_VAR} is not valid UTF-8"
        ))),
    }
}

async fn repo_store(repo: &BackupRepoArgs) -> CliResult<Arc<dyn ObjectStore>> {
    let key = repo_key_var()?;
    if let Some(config) = &repo.repo_config {
        let store = config_store(config, Access::Write).await?;
        if key.is_some() && !store.encrypted() {
            return Err(CliError::Usage(format!(
                "{REPO_KEY_VAR} is set, but {} gives the repository no key: name one in it, \
                 or unset the variable",
                config.display()
            )));
        }
        return Ok(store);
    }
    let Some(at) = &repo.repo else {
        return Err(CliError::Usage(
            "give the repository with --repo or --repo-config".to_string(),
        ));
    };
    let key = repo.repo_key.as_ref().or(key.as_ref());
    open::location_store(at, repo.repo_endpoint.as_deref(), key.map(String::as_str))
        .await
        .map_err(|e| backup_err(e).context(format!("repository {at}")))
}

async fn open_repo(repo: &BackupRepoArgs) -> CliResult<Repository> {
    Repository::open(repo_store(repo).await?)
        .await
        .map_err(|e| backup_err(e).context(format!("repository {}", location(repo))))
}

async fn cluster_store(store: &BackupStoreArgs, access: Access) -> CliResult<Arc<dyn ObjectStore>> {
    if let Some(path) = &store.storage_path {
        let path = path
            .to_str()
            .ok_or_else(|| CliError::Input(format!("{} is not valid UTF-8", path.display())))?;
        return Ok(open::file_store(path, access));
    }
    let Some(config_path) = &store.connection_config else {
        return Err(CliError::Usage(
            "give the cluster's store with --storage-path or --connection-config".to_string(),
        ));
    };
    config_store(config_path, access).await
}

async fn config_store(config_path: &Path, access: Access) -> CliResult<Arc<dyn ObjectStore>> {
    let text = std::fs::read_to_string(config_path)
        .map_err(|e| CliError::Input(format!("{}: {e}", config_path.display())))?;
    let config: serde_json::Value = serde_json::from_str(&text)
        .map_err(|e| CliError::Input(format!("{}: {e}", config_path.display())))?;
    open::config_store(&config, access)
        .await
        .map_err(|e| backup_err(e).context(config_path.display()))
}

fn admin_client(cluster: &BackupClusterArgs) -> AdminClient {
    let bases = cluster
        .members
        .iter()
        .map(|member| format!("{}/cluster", member.trim_end_matches('/')))
        .collect();
    AdminClient::new(bases, cluster.admin_token.clone())
}

fn backup_err(e: fluree_db_backup::Error) -> CliError {
    use fluree_db_backup::Error;
    match e {
        Error::NotInitialized
        | Error::AlreadyInitialized
        | Error::UnsupportedFormat(_)
        | Error::NeedsKey => CliError::Config(e.to_string()),
        Error::Plaintext { .. } => CliError::Usage(format!("{e} (--repo-key, --allow-plaintext)")),
        Error::NotFound(_) => CliError::NotFound(e.to_string()),
        Error::Cluster(_) => CliError::Remote(e.to_string()),
        _ => CliError::Server(e.to_string()),
    }
}

fn print_json<T: serde::Serialize>(value: &T) -> CliResult<()> {
    let text = serde_json::to_string_pretty(value)
        .map_err(|e| CliError::Server(format!("report: {e}")))?;
    println!("{text}");
    Ok(())
}

fn timestamp(millis: i64) -> String {
    chrono::DateTime::from_timestamp_millis(millis)
        .map(|t| t.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| millis.to_string())
}

fn bytes(n: u64) -> String {
    const UNITS: [&str; 4] = ["B", "KiB", "MiB", "GiB"];
    let mut value = n as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{n} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}
