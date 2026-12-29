use crate::cli::RequestPolicy;
use crate::commands::insert::{run_write, WriteOp};
use crate::error::CliResult;
use fluree_db_api::server_defaults::FlureeDir;
use std::path::Path;

/// `fluree upsert`: [`run_write`] with [`WriteOp::Upsert`].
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
        WriteOp::Upsert,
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
