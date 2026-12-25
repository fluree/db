//! The deployment side of a backup: taking a checkpoint and installing one.

use async_trait::async_trait;
use fluree_db_consensus::raft::checkpoint::{
    RestoreAbort, RestoreStore, Restored, CHECKPOINT_PATH, RESTORE_ABORT_PATH, RESTORE_PATH,
    RESTORE_STORE_PATH,
};
use reqwest::StatusCode;

use crate::{Error, Result};

#[async_trait]
pub trait Cluster: Send + Sync {
    /// A checkpoint file of the nameservice, from the leader after a
    /// linearizable read.
    async fn checkpoint(&self) -> Result<Vec<u8>>;

    /// Whether the store the deployment reads holds the marker of restore
    /// `operation`, so that what the restore copies is what it will read.
    async fn reads_store_of(&self, operation: &str) -> Result<bool>;

    /// Install a checkpoint file into a deployment that holds no data, as
    /// `operation`. Repeating it after it succeeded answers the same log
    /// index.
    async fn restore(&self, operation: &str, file: &[u8]) -> Result<u64>;

    /// Abort restore `operation`: discard what it staged. One that
    /// installed is not undone; the answer says where.
    async fn abort_restore(&self, operation: &str) -> Result<RestoreAbort>;
}

/// A Raft cluster's admin routes, on its private listener.
#[derive(Debug, Clone)]
pub struct AdminClient {
    /// Each member's admin base, `http://host:port/cluster`. Members are
    /// tried in order until the leader answers.
    bases: Vec<String>,
    token: Option<String>,
    http: reqwest::Client,
}

impl AdminClient {
    pub fn new(bases: Vec<String>, token: Option<String>) -> Self {
        Self {
            bases: bases
                .into_iter()
                .map(|b| b.trim_end_matches('/').to_string())
                .collect(),
            token,
            http: reqwest::Client::new(),
        }
    }

    fn authorized(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        }
    }

    /// Send to each member until one answers other than "not the leader".
    async fn to_leader(
        &self,
        what: &str,
        build: impl Fn(&str) -> reqwest::RequestBuilder,
    ) -> Result<reqwest::Response> {
        let mut redirects = Vec::new();
        for base in &self.bases {
            let response = match self.authorized(build(base)).send().await {
                Ok(response) => response,
                Err(e) => {
                    redirects.push(format!("{base}: {e}"));
                    continue;
                }
            };
            if response.status() == StatusCode::MISDIRECTED_REQUEST {
                let body = response.text().await.unwrap_or_default();
                redirects.push(format!("{base}: {}", body.trim()));
                continue;
            }
            return Ok(response);
        }
        Err(Error::Cluster(format!(
            "no cluster member took the {what} request as leader: {}",
            redirects.join("; ")
        )))
    }
}

async fn failure(what: &str, response: reqwest::Response) -> Error {
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    Error::Cluster(format!("{what} failed ({status}): {}", body.trim()))
}

#[async_trait]
impl Cluster for AdminClient {
    async fn checkpoint(&self) -> Result<Vec<u8>> {
        let response = self
            .to_leader("checkpoint", |base| {
                self.http.get(format!("{base}{CHECKPOINT_PATH}"))
            })
            .await?;
        if !response.status().is_success() {
            return Err(failure("checkpoint", response).await);
        }
        Ok(response
            .bytes()
            .await
            .map_err(|e| Error::Cluster(format!("checkpoint: {e}")))?
            .to_vec())
    }

    async fn reads_store_of(&self, operation: &str) -> Result<bool> {
        let response = self
            .to_leader("restore store", |base| {
                self.http
                    .get(format!("{base}{RESTORE_STORE_PATH}?operation={operation}"))
            })
            .await?;
        if !response.status().is_success() {
            return Err(failure("restore store", response).await);
        }
        let store: RestoreStore = response
            .json()
            .await
            .map_err(|e| Error::Cluster(format!("restore store answer: {e}")))?;
        Ok(store.holds_marker)
    }

    async fn restore(&self, operation: &str, file: &[u8]) -> Result<u64> {
        let response = self
            .to_leader("restore", |base| {
                self.http
                    .post(format!("{base}{RESTORE_PATH}?operation={operation}"))
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(file.to_vec())
            })
            .await?;
        if !response.status().is_success() {
            return Err(failure("restore", response).await);
        }
        let restored: Restored = response
            .json()
            .await
            .map_err(|e| Error::Cluster(format!("restore answer: {e}")))?;
        Ok(restored.log_index)
    }

    async fn abort_restore(&self, operation: &str) -> Result<RestoreAbort> {
        let response = self
            .to_leader("restore abort", |base| {
                self.http
                    .post(format!("{base}{RESTORE_ABORT_PATH}?operation={operation}"))
            })
            .await?;
        if !response.status().is_success() {
            return Err(failure("restore abort", response).await);
        }
        response
            .json()
            .await
            .map_err(|e| Error::Cluster(format!("restore abort answer: {e}")))
    }
}
