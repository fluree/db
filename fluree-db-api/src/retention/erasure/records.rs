//! A store's erasure records as objects, for a tool that carries them
//! between stores without opening either as an instance: a backup copies
//! them into its repository, and a restore into the new store.
//!
//! A chain needs its latest replacement, the receipt of each step, and what
//! authorized each step's request: the authorization and the control commit
//! it names. The map object naming the chain is written after them.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use fluree_db_core::ContentId;
use fluree_db_erasure::Verifier;

use super::index::{self, merged, Artifact, ErasedCommit, ErasureStep, DIR};
use super::transfer::Authorization;
use super::{CommitErasure, ErasureJob, ErasureStage, PurgeProgress};
use crate::retention::worker::now_ms;
use crate::retention::Registration;
use crate::{ApiError, Result};

/// The prefix of the map objects' keys.
pub fn map_prefix() -> String {
    format!("{DIR}/map/")
}

/// The prefix of the activation manifests' keys.
pub fn manifest_prefix() -> String {
    format!("{DIR}/manifest/")
}

/// The key of a cluster activation's manifest, named by its hash.
pub fn manifest_key(hash: &str) -> String {
    format!("{DIR}/{}", index::manifest_path(hash))
}

/// The key of the receipt whose SHA-256 is `hash`.
pub fn proof_key(hash: &str) -> String {
    format!("{DIR}/{}", Artifact::Proof.path(hash))
}

/// The prefix of the replacements' keys.
pub fn replacement_prefix() -> String {
    format!("{DIR}/replacement/")
}

/// The key of a replacement, by its id.
pub fn replacement_key(replacement: &str) -> Result<String> {
    let hex = parse(replacement)?.address_digest();
    Ok(format!("{DIR}/{}", Artifact::Replacement.path(&hex)))
}

/// The key of what authorized a request.
pub fn authorization_key(request_id: &str) -> String {
    format!("{DIR}/{}", index::authorization_path(request_id))
}

/// The key of the control commit that `authorization`, a stored one, names,
/// and the SHA-256 of its bytes.
pub fn control_key(authorization: &[u8]) -> Result<(String, String)> {
    let hash = authorization_of(authorization)?.control_bytes;
    Ok((format!("{DIR}/{}", Artifact::Control.path(&hash)), hash))
}

fn authorization_of(bytes: &[u8]) -> Result<Authorization> {
    serde_json::from_slice(bytes)
        .map_err(|e| ApiError::internal(format!("erasure authorization: {e}")))
}

fn parse(cid: &str) -> Result<ContentId> {
    cid.parse()
        .map_err(|_| ApiError::internal(format!("erasure of or by {cid}, which is not an id")))
}

/// The published erasures of a store: the union of its map objects.
#[derive(Clone, Debug, Default)]
pub struct ErasureRecords {
    /// By the address digest of the original commit.
    chains: BTreeMap<String, ErasedCommit>,
    /// The digests of the erased commits' transaction documents.
    txns: HashSet<String>,
}

impl ErasureRecords {
    /// Add the chains `object`, a map object or an activation's manifest,
    /// holds.
    pub fn read(&mut self, object: &[u8]) -> Result<()> {
        let chains: Vec<ErasedCommit> = serde_json::from_slice(object)
            .map_err(|e| ApiError::internal(format!("erasure map: {e}")))?;
        chains.into_iter().try_for_each(|chain| self.add(chain))
    }

    /// Add `chain`, or what it adds to the one held of its commit. Two
    /// chains of a commit of which neither continues the other are of two
    /// histories, and refused.
    pub fn add(&mut self, chain: ErasedCommit) -> Result<()> {
        let digest = parse(&chain.commit)?.address_digest();
        let held = self.chains.get(&digest);
        if held.is_some_and(|held| held.diverges_from(&chain)) {
            return Err(ApiError::http(
                409,
                format!("commit {} has two different erasures", chain.commit),
            ));
        }
        if let Some(next) = merged(held, chain) {
            self.txns.extend(next.txn.clone());
            self.chains.insert(digest, next);
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.chains.is_empty()
    }

    pub fn len(&self) -> usize {
        self.chains.len()
    }

    pub fn chains(&self) -> impl Iterator<Item = &ErasedCommit> {
        self.chains.values()
    }

    /// The erasure of the commit whose address digest is `digest`.
    pub fn of_commit(&self, digest: &str) -> Option<&ErasedCommit> {
        self.chains.get(digest)
    }

    /// Whether `digest` is that of an erased commit's transaction document.
    pub fn is_erased_txn(&self, digest: &str) -> bool {
        self.txns.contains(digest)
    }

    /// The erasures as one map object: its key and bytes.
    pub fn to_object(&self) -> (String, Vec<u8>) {
        let chains: Vec<&ErasedCommit> = self.chains.values().collect();
        let bytes = serde_json::to_vec(&chains).expect("erasure chains serialize");
        let hash = fluree_db_core::sha256_hex(&bytes);
        (format!("{}{hash}.json", map_prefix()), bytes)
    }
}

/// A job for a request that removed `commits`, for a store that never held
/// what it removed, as one restored after the erasure: nothing is left to
/// purge there. `authorization` is what is stored of the request's, with
/// its control commit's bytes.
pub fn purged_job(
    request_id: &str,
    commits: Vec<CommitErasure>,
    authorization: Option<(&[u8], &[u8])>,
) -> Result<ErasureJob> {
    let mut job = ErasureJob {
        request_id: request_id.to_string(),
        requester: None,
        accepted_ms: now_ms(),
        authorized_t: 0,
        authorized_commit: None,
        signatures: Default::default(),
        stage: ErasureStage::Proving,
        commits,
        properties: Vec::new(),
        retries: 0,
        timeouts: 0,
        retry_at_ms: None,
        last_error: None,
        published_ms: Some(now_ms()),
        added: Vec::new(),
        purge: None,
        cluster: None,
        as_written: None,
    };
    if let Some((stored, control)) = authorization {
        let authorization = authorization_of(stored)?;
        let (id, t) = authorization
            .check_control(control)
            .map_err(|e| ApiError::internal(format!("erasure request {request_id}: {e}")))?;
        job.authorized_t = t;
        job.authorized_commit = Some(id.to_string());
        job.signatures = authorization.signatures;
    }
    job.purged_here();
    Ok(job)
}

impl ErasureJob {
    fn purged_here(&mut self) {
        let now = now_ms();
        self.stage = ErasureStage::Purged;
        self.last_error = None;
        self.retry_at_ms = None;
        self.published_ms.get_or_insert(now);
        self.purge = Some(PurgeProgress {
            storage_ms: Some(now),
            purged_ms: Some(now),
            ..Default::default()
        });
    }
}

impl Registration {
    /// Record `job`, a [`purged_job`], or that the request held of the same
    /// id is purged: it was still being proved, and `erased` says every
    /// operation it names is erased. Returns whether anything changed.
    pub fn record_purged(&mut self, job: ErasureJob, erased: impl Fn(&str, u32) -> bool) -> bool {
        let held = self.erasures.iter_mut();
        let Some(held) = held.into_iter().find(|j| j.request_id == job.request_id) else {
            self.erasures.push(job);
            return true;
        };
        let mut named = held
            .commits
            .iter()
            .flat_map(|c| c.slots.iter().map(|slot| (c.commit.as_str(), *slot)));
        if !held.pending() || !named.all(|(commit, slot)| erased(commit, slot)) {
            return false;
        }
        held.purged_here();
        true
    }
}

impl ErasedCommit {
    /// The replacements a later step of the chain redacted further: they
    /// still hold what that step removed.
    pub fn superseded(&self) -> impl Iterator<Item = &str> {
        let steps: &[ErasureStep] = &self.steps;
        let last = steps.len().saturating_sub(1);
        steps[..last].iter().map(|step| step.replacement.as_str())
    }
}

/// Verify that `replacement` is `erased`'s original less exactly the slots
/// its steps name, from the receipt of each step and what is stored of its
/// request's authorization.
pub async fn verify(
    verifier: Arc<Verifier>,
    erased: &ErasedCommit,
    replacement: Vec<u8>,
    receipts: Vec<Vec<u8>>,
    authorizations: &[Option<Vec<u8>>],
) -> Result<()> {
    let signatures = authorizations
        .iter()
        .map(|stored| {
            let mode = match stored {
                Some(bytes) => authorization_of(bytes)?.signatures,
                None => super::SignatureMode::default(),
            };
            Ok(mode.into())
        })
        .collect::<Result<_>>()?;
    index::verify_chain(verifier, erased, replacement, receipts, signatures)
        .await
        .map(|_| ())
}
