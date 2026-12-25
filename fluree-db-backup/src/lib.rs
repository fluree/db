//! Online, incremental backups of a Fluree deployment into a repository on
//! any storage backend, and restore of a whole deployment from one.
//!
//! A backup takes a checkpoint of the replicated nameservice, copies every
//! object the checkpoint reaches into the repository, verifying each against
//! its id, and publishes the checkpoint once everything it needs is there.
//! Nothing on the live system is held while it runs: an object that has
//! gone by the time it is read makes the backup take a new checkpoint.
//!
//! - [`store`]: the object-store interface over file, S3 and memory stores.
//! - [`repo`]: the repository's layout and its state object.
//! - [`backup`]: one backup run, resumable.
//! - [`restore`]: restore of a checkpoint into an empty deployment.
//! - [`cluster`]: the deployment's checkpoint and restore routes.
//! - [`open`]: opening stores from a folder, an S3 location or a
//!   connection config, with the keys they are encrypted under.

pub mod backup;
pub mod cluster;
mod collect;
mod copy;
mod encrypt;
mod erasures;
mod history;
mod known;
mod missing;
pub mod open;
mod plan;
mod progress;
mod provider;
mod purge;
pub mod repo;
pub mod restore;
mod rewind;
#[cfg(feature = "aws")]
mod s3;
pub mod store;
#[cfg(test)]
mod tests;
mod unreached;

pub use backup::{run_backup, BackupOptions, BackupReport, UncoveredIndex};
pub use cluster::{AdminClient, Cluster};
pub use copy::CopyCounts;
pub use erasures::sync_erasures;
pub use missing::MissingTransaction;
pub use repo::{ErasureState, Job, JobKind, Policy, RepoState, Repository};
pub use restore::{
    abort_job, run_restore, GraphSourceRef, ReasoningIndexRef, RestoreOptions, RestoreReport,
};
pub use rewind::CurrentAgain;
pub use store::{ObjectStore, StorageStore, TieredStore};

use store::StoreError;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Store(StoreError),

    #[error("no backup repository is initialized at this location")]
    NotInitialized,

    #[error("a backup repository is already initialized at this location")]
    AlreadyInitialized,

    #[error("repository format {0} is not supported by this release")]
    UnsupportedFormat(u32),

    #[error("repository object {key} cannot be read: {message}")]
    Corrupt { key: String, message: String },

    #[error("the backup repository is encrypted; give the key it was initialized with")]
    NeedsKey,

    /// What is encrypted in `from` would be stored unencrypted in `to`.
    #[error(
        "{from} is encrypted and {to} is not; give {to} a key, or allow its data to be stored \
         unencrypted"
    )]
    Plaintext {
        from: &'static str,
        to: &'static str,
    },

    /// Another job holds the repository for now.
    #[error("{0}")]
    Busy(String),

    /// The deployment did not give a checkpoint, or refused a restore.
    #[error("{0}")]
    Cluster(String),

    /// The backup cannot copy this deployment as it stands.
    #[error("{0}")]
    Unsupported(String),

    #[error("no checkpoint was published after {attempts} attempts; last cause: {cause}")]
    NoConsistentCheckpoint { attempts: u32, cause: String },

    /// Another run took over this job's lease.
    #[error("job {0} was taken over by another run")]
    LeaseLost(String),

    /// The repository is being collected.
    #[error("the repository is being collected")]
    Collecting,

    /// The run reached its time limit, and left its job for another run
    /// unless it had none yet.
    #[error("{}", time_limit(job.as_deref(), *objects))]
    TimeLimit { job: Option<String>, objects: u64 },

    #[error("{0}")]
    NotFound(String),

    /// A restore cannot go ahead.
    #[error("{0}")]
    Restore(String),

    /// An abort found that the restore job's cluster installed it.
    #[error(
        "restore job {job} is installed in its cluster, at log index {log_index}, so there \
         is nothing to abort; run the restore again, into the same store and cluster, to \
         finish it"
    )]
    Installed { job: String, log_index: u64 },
}

pub type Result<T> = std::result::Result<T, Error>;

impl From<StoreError> for Error {
    fn from(e: StoreError) -> Self {
        if e.damaged {
            Self::Corrupt {
                key: e.key,
                message: e.message,
            }
        } else {
            Self::Store(e)
        }
    }
}

/// Refuse to write what is encrypted in one store into another in the
/// clear.
pub(crate) fn keep_encrypted(
    from: (&'static str, &dyn ObjectStore),
    to: (&'static str, &dyn ObjectStore),
) -> Result<()> {
    if from.1.encrypted() && !to.1.encrypted() {
        return Err(Error::Plaintext {
            from: from.0,
            to: to.0,
        });
    }
    Ok(())
}

fn time_limit(job: Option<&str>, objects: u64) -> String {
    match job {
        Some(job) => format!(
            "the time limit was reached after {objects} objects were copied; the next run \
             continues job {job}"
        ),
        None => "the time limit was reached while the repository was being collected; nothing \
                 was copied"
            .to_string(),
    }
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default()
}
