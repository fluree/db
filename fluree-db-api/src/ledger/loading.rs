use fluree_db_nameservice::WriteBasis;
use std::sync::Arc;

use crate::ledger_view::{CommitRef, LedgerView};
use crate::time_resolve;
use crate::{ApiError, Fluree, HistoricalLedgerView, LedgerState, Result, TimeSpec};
use fluree_db_binary_index::IndexRoot;
use fluree_db_core::ContentStore;
use fluree_db_core::LedgerId;
use fluree_db_core::{collect_first_parent_cids, load_commit_envelope_by_id, CommitId, ContentId};
use fluree_db_ledger::DecodedIndexRoot;
use fluree_db_nameservice::lifecycle::PendingLedger;
use fluree_db_nameservice::{NameServiceError, NsRecord};
use fluree_db_query::QueryError;

impl Fluree {
    /// Attach the binary index store and range provider to an already-loaded
    /// ledger state when its nameservice record points at a binary index root.
    /// `root` is the index root the state load already decoded, if any.
    pub(crate) async fn attach_index(
        &self,
        state: &mut LedgerState,
        root: Option<DecodedIndexRoot<IndexRoot>>,
    ) -> Result<()> {
        crate::ledger_manager::load_and_attach_binary_store(
            self.backend(),
            self.nameservice(),
            state,
            Some(Arc::clone(self.leaflet_cache())),
            None,
            root,
        )
        .await?;
        Ok(())
    }

    /// Refresh binary-index attachments after a commit.
    ///
    /// Namespace-only deltas do **not** require reloading the binary store: the
    /// post-commit state rebuilds its [`BinaryRangeProvider`] with the updated
    /// snapshot namespace table as a fallback, which lets novelty SIDs decode
    /// correctly while preserving the existing store/cache identity. Reloading
    /// here makes every namespace-introducing commit pay O(index-size) even
    /// though the indexed root has not changed.
    pub(crate) async fn refresh_index(&self, state: &mut LedgerState) -> Result<()> {
        if crate::ns_helpers::binary_store_missing_snapshot_namespaces(state) {
            tracing::debug!(
                ledger_id = %state.ledger_id(),
                "binary store predates snapshot namespaces; keeping existing store with snapshot namespace fallback"
            );
        }
        Ok(())
    }

    /// Load a branch-aware ledger state from an already-resolved nameservice
    /// record and content store, then attach the binary range provider needed
    /// for any path that will run indexed range queries.
    pub(crate) async fn load_queryable_state_with_store<C>(
        &self,
        store: C,
        record: NsRecord,
    ) -> Result<LedgerState>
    where
        C: ContentStore + Clone + 'static,
    {
        let (mut state, root) = LedgerState::load_with_store_decoding_root(
            store,
            record,
            crate::ledger_manager::decode_index_root,
        )
        .await?;
        self.attach_index(&mut state, root).await?;
        Ok(state)
    }

    /// [`Self::load_queryable_state_with_store`] for a branch lookups do not
    /// show yet, as one being restored: its index read through `store`.
    pub(crate) async fn load_unlisted_state(
        &self,
        store: Arc<dyn ContentStore>,
        record: NsRecord,
    ) -> Result<LedgerState> {
        let (mut state, root) = LedgerState::load_with_store_decoding_root(
            store.clone(),
            record,
            crate::ledger_manager::decode_index_root,
        )
        .await?;
        crate::ledger_manager::attach_binary_store_from(
            store,
            &mut state,
            Some(Arc::clone(self.leaflet_cache())),
            None,
            root,
        )
        .await?;
        Ok(state)
    }

    /// Load a ledger by address (e.g., "mydb:main")
    ///
    /// This loads the ledger state DIRECTLY from the nameservice and storage —
    /// it does not read, populate, or lock the connection-wide ledger cache.
    /// The ledger state combines the indexed database with any uncommitted novelty transactions.
    pub async fn ledger(&self, ledger_id: &str) -> Result<LedgerState> {
        self.load_ledger_uncached(ledger_id).await
    }

    /// Load a ledger's state straight from the nameservice and storage,
    /// touching no ledger-manager state: no cache read, no cache populate, and
    /// — the load-bearing part — **no lock acquisition**.
    ///
    /// The name is the constraint: the cached-handle commit path calls this
    /// from `DetachedCacheSlot::recover` while holding that ledger's state
    /// write lock, to repair the cache after a failed commit. Routing this
    /// through the `LedgerManager` (whose `get_or_load`/`reload` take that
    /// same lock) would deadlock the transact path — and the failure mode is
    /// a hang, not a red test. Anything added here must stay manager-free.
    pub(crate) async fn load_ledger_uncached(&self, ledger_id: &str) -> Result<LedgerState> {
        let (mut state, root) = LedgerState::load_decoding_root(
            &self.nameservice_mode,
            ledger_id,
            self.backend(),
            crate::ledger_manager::decode_index_root,
        )
        .await?;
        self.attach_index(&mut state, root).await?;
        // Default context is not loaded here. Opt-in callers route through
        // `Fluree::db_with_default_context` / `db_at_with_default_context`,
        // which fetch and attach the context onto the returned `GraphDb`.
        Ok(state)
    }

    /// Load a historical view of a ledger at a specific time
    ///
    /// This provides time-travel capability by loading the ledger state
    /// as it existed at `target_t`. The view is read-only and time-bounded.
    pub async fn ledger_view_at(
        &self,
        ledger_id: &str,
        target_t: i64,
    ) -> Result<HistoricalLedgerView> {
        let mut view = self
            .ledger_view_at_from_head(ledger_id, target_t, None)
            .await?;
        self.attach_root_class_stats(ledger_id, &mut view.snapshot)
            .await?;
        Ok(view)
    }

    /// The class stats `snapshot`'s index root keeps in its statistics
    /// store, attached as a head load attaches them, for a view that loads
    /// no store of its own. (A view that does attaches them through it.)
    async fn attach_root_class_stats(
        &self,
        ledger_id: &str,
        snapshot: &mut fluree_db_core::LedgerSnapshot,
    ) -> Result<()> {
        let in_store = snapshot
            .stats
            .as_ref()
            .is_some_and(|s| s.class_placement.detail_in_store());
        let Some(index_cid) = snapshot.index_root_id().cloned().filter(|_| in_store) else {
            return Ok(());
        };
        let cs = self.branched_content_store(ledger_id).await?;
        let bytes = cs.get(&index_cid).await.map_err(|e| {
            ApiError::internal(format!("failed to read index root {index_cid}: {e}"))
        })?;
        let root = fluree_db_binary_index::IndexRoot::decode(&bytes)
            .map_err(|e| ApiError::internal(format!("failed to decode index root: {e}")))?;
        let tables = fluree_db_binary_index::read::class_tables::ClassTables::new(root.class_store);
        crate::ledger_manager::attach_class_stats(snapshot, &tables, cs.as_ref(), root.index_t)
            .await;
        Ok(())
    }

    /// [`Self::ledger_view_at`], taking the drops after the index from
    /// `head`, a state in hand, when it is at the ledger's head commit.
    pub(crate) async fn ledger_view_at_from_head(
        &self,
        ledger_id: &str,
        target_t: i64,
        head: Option<fluree_db_ledger::HeadDrops<'_>>,
    ) -> Result<HistoricalLedgerView> {
        let view = HistoricalLedgerView::load_at_from_head(
            &self.nameservice_mode,
            ledger_id,
            self.backend(),
            target_t,
            head,
        )
        .await?;

        Ok(view)
    }
}

// =============================================================================
// Ledger Creation
// =============================================================================

/// Options for [`Fluree::create_ledger_with`].
#[derive(Debug, Clone, Copy, Default)]
pub struct CreateLedgerOptions {
    /// How the ledger stores lists, fixed for its life (`f:listStorage`).
    pub list_storage: fluree_db_core::ledger_config::ListStorage,
}

impl Fluree {
    /// Create a new empty ledger, as [`Self::create_ledger`] does, with the
    /// given options. A ledger storing RDF lists records that in its config
    /// by its first transaction ([`crate::list_storage_txn`]), so it starts
    /// at `t` 1; with the default options it is at `t` 0. When that
    /// transaction fails, the ledger is left at `t` 0 storing compact lists,
    /// and the error says how to complete it.
    pub async fn create_ledger_with(
        &self,
        ledger_id: &str,
        options: CreateLedgerOptions,
    ) -> Result<LedgerState> {
        let ledger = self.create_ledger(ledger_id).await?;
        let id = ledger.ledger_id().to_string();
        match crate::list_storage_txn(&id, options.list_storage) {
            None => Ok(ledger),
            Some(txn) => self
                .insert(ledger, &txn)
                .await
                .map(|result| result.ledger)
                .map_err(|e| {
                    ApiError::http(e.status_code(), crate::list_storage_unrecorded(&id, &e))
                }),
        }
    }

    /// Create a new empty ledger with genesis state
    ///
    /// This operation:
    /// 1. Normalizes the ledger ID (ensures branch suffix like `:main`)
    /// 2. Claims the name under a fresh instance, with its own storage root
    ///    (fails if the name is held)
    /// 3. Creates a genesis database with t=0 (no transactions yet)
    /// 4. Returns the new LedgerState ready for transactions
    ///
    /// # Arguments
    ///
    /// * `ledger_id` - Ledger ID (e.g., "mydb" or "mydb:main")
    ///
    /// # Errors
    ///
    /// Returns `ApiError::LedgerExists` (HTTP 409) if the name holds a ledger,
    /// on any branch, or a drop of it is still in progress. A dropped name is
    /// free at once.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let ledger = fluree.create_ledger("mydb").await?;
    /// // Now you can transact: fluree.insert(ledger, &data).await?
    /// ```
    pub async fn create_ledger(&self, ledger_id: &str) -> Result<LedgerState> {
        use fluree_db_novelty::Novelty;
        use tracing::info;

        // 1. Parse (default branch applied). Claiming the name applies the
        //    stricter rules for new names.
        let ledger_id = LedgerId::parse(ledger_id)?;
        info!(ledger_id = %ledger_id, "Creating ledger");

        // 2. Claim the name under a fresh instance and register the root
        //    branch (fails if the name is held). Works for every read-write
        //    nameservice; the replicated one goes through Raft.
        let pending = self.claim_name(&ledger_id).await?;
        fluree_db_nameservice::lifecycle::activate(self.publisher()?, &pending).await?;
        let record = pending.record;

        // 3. Create genesis LedgerSnapshot with empty state at t=0
        let db = fluree_db_core::LedgerSnapshot::genesis(&ledger_id);

        // 4. Create LedgerState with empty Novelty (t=0), carrying the new
        //    record: its fence and storage root.
        let mut ledger = LedgerState::new(db, Novelty::new(0));
        ledger.ns_record = Some(record);

        info!(ledger_id = %ledger_id, "Ledger created successfully");
        Ok(ledger)
    }

    /// Claim `ledger_id`'s name for a new ledger, not yet visible: the caller
    /// writes its data, then activates or abandons it.
    pub(crate) async fn claim_name(&self, ledger_id: &LedgerId) -> Result<PendingLedger> {
        claim_name(self.publisher()?, ledger_id).await
    }

    /// Create a new branch for a ledger.
    ///
    /// Looks up the source branch to capture its current commit state, then
    /// creates a new [`NsRecord`] for `ledger_name:new_branch`.
    ///
    /// When `at` is `None` or [`TimeSpec::Latest`], the new branch starts at
    /// the source's current HEAD and inherits its index (copied into the new
    /// branch's storage namespace so it's safe from GC on the source). This is
    /// the default behavior.
    ///
    /// Any other `at` names a point on the source branch, read exactly as a
    /// query pinned at `@<at>` on the source reads it: the new branch's head is
    /// the commit that query would see as its head. `AtTime` / `AtRecorded`
    /// resolve through the same timestamp resolver queries use, `AtT` names
    /// that transaction, and `AtCommit` names that commit (a hex digest prefix,
    /// with or without `sha256:` / `fluree:commit:`, or a full CID). The
    /// commit is verified to be on the source's line of commits. The index is
    /// not copied — the index at the source HEAD is typically too fresh for a
    /// historical branch point, so the new branch replays from genesis.
    ///
    /// Commits themselves are **not** copied — the branch's content store
    /// reads historical commits from the source namespace via fallback.
    ///
    /// # Errors
    ///
    /// - [`ApiError::LedgerExists`] if the branch already exists
    /// - [`ApiError::InvalidBranch`] if the source branch has no commits, or
    ///   `at` is a malformed timestamp, a time before the source's first
    ///   commit, a transaction number below 1, or an `AtSnapshot` (a
    ///   graph-source table snapshot, never a commit on a ledger)
    /// - [`ApiError::NotFound`] if the source branch does not exist
    /// - [`ApiError::CommitNotFound`] if `at` names no commit, or one not
    ///   reachable from source HEAD
    pub async fn create_branch(
        &self,
        ledger_name: &str,
        new_branch: &str,
        source_branch: Option<&str>,
        at: Option<TimeSpec>,
    ) -> Result<NsRecord> {
        use fluree_db_core::ledger_id::validate_branch_name;
        use tracing::info;

        validate_branch_name(new_branch).map_err(|e| ApiError::Http {
            status: 400,
            message: e.to_string(),
        })?;

        let source = source_branch.unwrap_or("main");
        let source_id = LedgerId::from_parts(ledger_name, source)?;
        let new_id = LedgerId::from_parts(ledger_name, new_branch)?;

        info!(ledger_name, new_branch, source, "Creating branch");

        // An erasure accepted or published meanwhile would miss the branch.
        #[cfg(feature = "native")]
        let _admission = match self.retention.erasure.get() {
            Some(erasure) => Some(erasure.admission.read().await),
            None => None,
        };

        // Look up the source branch to capture its commit state
        let source_record = self
            .nameservice()
            .lookup(&source_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(source_id.clone().to_string()))?;

        // Verify the source branch has a commit head before creating.
        let source_head = source_record.commit_head_id.clone().ok_or_else(|| {
            ApiError::InvalidBranch(format!(
                "Cannot branch from '{source_id}': it has no commits yet. \
                 Transact to it first."
            ))
        })?;

        // If the caller specified a historical point, resolve it and verify
        // it's reachable from source HEAD before we touch the nameservice.
        // A point that resolves to the source head itself is collapsed to the
        // default (None) path so the user still gets an index copy — otherwise
        // `--at <head-cid>` would silently produce a slower branch than
        // omitting `--at` entirely.
        let at_commit = if let Some(at) = at {
            let view = self.ledger_cached(&source_id).await?.snapshot().await;
            let resolved = branch_point_commit(view, &source_id, at).await?;
            if resolved == source_head {
                None
            } else {
                // Branch-aware: the line crosses the fork point into the
                // source's own parent namespace.
                let store = self.branched_content_store(&source_id).await?;
                let resolved_t = verify_ancestor(&*store, &source_head, &resolved).await?;
                Some((resolved, resolved_t))
            }
        } else {
            None
        };

        let is_historical = at_commit.is_some();

        // The binding lists the branch with its own fence.
        let name = fluree_db_core::LedgerName::parse(ledger_name)?;
        let publisher = self.publisher()?;
        let (from, to) = (source_id.as_ref(), new_id.as_ref());
        let branch_id = &new_id;
        let new_fence = fluree_db_nameservice::lifecycle::create_branch_with(
            publisher,
            &name,
            new_branch,
            source,
            at_commit,
            // The branch holds the source's history, so it serves it as the
            // source does: without what the source's journal removed. Copied
            // before the branch is listed, so nothing reads it without.
            |fence| async move {
                crate::retention::registry::inherit(
                    publisher,
                    self.registry_objects(),
                    from,
                    to,
                    Some(fence),
                )
                .await
                .map_err(|e| {
                    NameServiceError::Storage(format!("the source's removal journal: {e}"))
                })?;
                // A past point can be before a removal, holding the value.
                if is_historical {
                    self.retract_removed_at_branch_point(branch_id)
                        .await
                        .map_err(|e| {
                            NameServiceError::Storage(format!(
                                "retracting what the source's journal removed: {e}"
                            ))
                        })?;
                }
                Ok(())
            },
        )
        .await
        .map(|record| record.fence)
        .map_err(|e| match e {
            NameServiceError::LedgerAlreadyExists(a) => ApiError::ledger_exists(a),
            other => other.into(),
        })?;

        // Historical branches replay from genesis — skip the index copy.
        // The source's current index reflects HEAD, which is too fresh.
        if !is_historical {
            if let Some(ref index_cid) = source_record.index_head_id {
                // Copy the source's index files into the new branch's
                // namespace so it owns its own copy, safe from GC on source.
                if let Err(e) = self
                    .copy_index_to_branch(
                        &source_id,
                        &source_record.storage_root().namespace(new_branch),
                        index_cid,
                    )
                    .await
                {
                    tracing::warn!(
                        %e, source = %source_id, branch = %new_id,
                        "failed to copy index to branch; branch will replay from genesis"
                    );
                } else {
                    // A name reused after an erasure reached an earlier branch
                    // under it keeps that branch's erasure generation, and a
                    // branch takes those of the erasures its source's history
                    // holds. The index is the source's, as read.
                    let basis = match publisher.lookup(new_id.as_ref()).await? {
                        Some(record) => record.write_basis(),
                        None => WriteBasis::fenced(new_fence),
                    }
                    .with_source(&source_record, source_record.erasure_generation);
                    match self
                        .index_publisher()?
                        .publish_index_fenced(&new_id, basis, source_record.index_t, index_cid)
                        .await
                    {
                        Ok(()) => {}
                        // An erasure this member has not installed yet reached
                        // the source: its index is of a view from before.
                        Err(NameServiceError::ApplyLagged(e)) => tracing::warn!(
                            error = %e, source = %source_id, branch = %new_id,
                            "source index not copied; branch will replay from its commits"
                        ),
                        Err(e) => return Err(e.into()),
                    }
                }
            }
        }

        let record = self.nameservice().lookup(&new_id).await?.ok_or_else(|| {
            ApiError::internal(format!(
                "Branch {new_id} was created but not found in nameservice"
            ))
        })?;

        info!(
            ledger_name,
            new_branch, source, "Branch created successfully"
        );
        Ok(record)
    }

    /// Copy index artifacts (excluding dictionaries) from the source branch
    /// namespace into the target branch namespace.
    ///
    /// Copies the index root, fact leaves, branch manifests, and specialty
    /// arenas (numbig, vector, spatial, fulltext). Dictionary blobs are
    /// **not** copied — they are stored globally per ledger (not per branch),
    /// so all branches already share the same dict artifacts.
    pub(crate) async fn copy_index_to_branch(
        &self,
        source_id: &str,
        target: &fluree_db_core::StorageNamespace,
        index_cid: &fluree_db_core::ContentId,
    ) -> Result<()> {
        use fluree_db_binary_index::collect_root_cas_ids_expanded;
        use fluree_db_binary_index::format::index_root::IndexRoot;
        use fluree_db_core::CODEC_FLUREE_DICT_BLOB;

        let storage = self.backend().admin_storage_cloned().ok_or_else(|| {
            ApiError::internal("copy_index_to_branch requires managed storage backend")
        })?;
        // Branch-aware source store so the copy can read inherited index
        // artifacts when `source_id` itself is a branch with ancestors.
        let source_store = fluree_db_nameservice::branched_content_store_for_id(
            self.backend(),
            self.nameservice(),
            source_id,
        )
        .await
        .map_err(ApiError::from)?;

        // Read and parse the index root
        let root_bytes = source_store.get(index_cid).await.map_err(|e| {
            ApiError::internal(format!("failed to read index root {index_cid}: {e}"))
        })?;
        let root = IndexRoot::decode(&root_bytes).map_err(|e| {
            ApiError::internal(format!("failed to decode index root {index_cid}: {e}"))
        })?;

        // Collect every CAS CID reachable from the root, including leaves
        // behind named-graph and annotation branch manifests. Strict:
        // an undecodable branch must abort the copy rather than yield a
        // branch namespace missing leaves the new branch will need.
        let mut all_cids: Vec<fluree_db_core::ContentId> =
            collect_root_cas_ids_expanded(&source_store, &root)
                .await
                .map_err(|e| {
                    ApiError::internal(format!(
                        "failed to expand index root {index_cid} CAS set for branch copy: {e}"
                    ))
                })?
                .into_iter()
                .collect();

        // Add the root CID itself
        all_cids.push(index_cid.clone());

        // Skip dictionary blobs — they are stored globally per ledger (not
        // per branch), so all branches already share the same dict artifacts.
        // Also filter out CIDs with no recognized content kind.
        all_cids
            .retain(|cid| cid.codec() != CODEC_FLUREE_DICT_BLOB && cid.content_kind().is_some());

        // Deduplicate
        all_cids.sort();
        all_cids.dedup();

        // Copy artifacts concurrently from source to target namespace.
        // Reads go through the branch-aware `source_store` so artifacts
        // inherited from an ancestor branch are resolved correctly;
        // writes go straight to the target's per-CID address.
        use futures::stream::{self, StreamExt, TryStreamExt};

        const COPY_CONCURRENCY: usize = 32;

        let source_label = source_id.to_string();
        let artifact_count = all_cids.len();

        let source_store = std::sync::Arc::new(source_store);

        stream::iter(all_cids.into_iter().map(|cid| {
            let kind = cid.content_kind().expect("filtered above");
            let hex = cid.address_digest();
            let storage = storage.clone();
            let source_store = source_store.clone();
            let cid_display = cid.to_string();
            let source_label = source_label.clone();
            async move {
                let bytes = source_store.get(&cid).await.map_err(|e| {
                    ApiError::internal(format!(
                        "failed to read index artifact {cid_display} from {source_label}: {e}"
                    ))
                })?;
                // Content-addressed write, so derived kinds take the derived
                // durability instead of the instance's: page-cache now, one
                // batched flush below before the pointer is published.
                storage
                    .content_write_bytes_with_hash(kind, target, &hex, &bytes)
                    .await
                    .map(|_| ())
                    .map_err(ApiError::from)
            }
        }))
        .buffer_unordered(COPY_CONCURRENCY)
        .try_for_each(|()| async { Ok(()) })
        .await?;
        storage.sync().await.map_err(|e| {
            ApiError::internal(format!(
                "failed to flush index artifacts copied to {target}: {e}"
            ))
        })?;

        tracing::info!(
            source = %source_id, target = %target,
            count = artifact_count,
            "copied index artifacts to branch namespace"
        );

        Ok(())
    }
}

impl Fluree {
    /// List all non-retracted branches for a ledger.
    ///
    /// Fails if any branch record cannot be read, rather than return a list
    /// that silently leaves that branch out.
    pub async fn list_branches(&self, ledger_name: &str) -> Result<Vec<NsRecord>> {
        let mut branches = self.nameservice().branch_records(ledger_name).await?;
        branches.retain(|r| !r.retracted);
        Ok(branches)
    }
}

/// The commit a query pinned at `@<at>` on the source reads as its head.
///
/// Everything but a commit spelling goes through
/// [`time_resolve::resolve_time_spec`], the resolver queries and export use,
/// so a branch at `time:X` and a query at `@time:X` cannot disagree.
async fn branch_point_commit(view: LedgerView, source_id: &str, at: TimeSpec) -> Result<CommitId> {
    if let TimeSpec::AtCommit(spelling) = at {
        // Resolved directly rather than through its `t`: a CID stays exact, so
        // an off-line commit reaches `verify_ancestor`'s explanation.
        let commit_ref = match ContentId::parse_canonical(&spelling) {
            Some(cid) => CommitRef::Exact(cid),
            None => CommitRef::Prefix(spelling),
        };
        return view.resolve_commit(commit_ref).await;
    }
    let as_branch_error = |e| match e {
        ApiError::Query(QueryError::InvalidQuery(msg)) => {
            ApiError::InvalidBranch(format!("Cannot branch from '{source_id}': {msg}"))
        }
        other => other,
    };
    let state = view.to_ledger_state();
    let t = time_resolve::resolve_time_spec(&state, &at)
        .await
        .map_err(as_branch_error)?;
    LedgerView::from_state(&state)
        .resolve_commit(CommitRef::T(t))
        .await
        .map_err(as_branch_error)
}

/// Verify `target` is on the source branch's line of commits, and return
/// its `t` value.
///
/// Used by `create_branch` when a caller specifies a historical commit. The
/// line is the branch's own history: the commits a load, an index build or
/// a replay of that branch reads. Branching anywhere on it replays commits
/// the branch already replays.
///
/// A commit that reached the branch through a merge is not on the line, and
/// is refused. The branch never replays it: what the merge contributed is
/// folded into the merge commit, which was validated against the state it
/// landed on. Branching there would instead replay the merged branch's own
/// history, which this ledger never checked. `revert` draws the same line.
///
/// Loads envelopes only, and stops as soon as the line passes below
/// `target`'s `t`. A line's `t` decreases by one per commit, so the target
/// is out of range from there on.
async fn verify_ancestor<C: ContentStore + ?Sized>(
    store: &C,
    source_head: &CommitId,
    target: &CommitId,
) -> Result<i64> {
    let target_envelope = load_commit_envelope_by_id(store, target)
        .await
        .map_err(|_| {
            ApiError::CommitNotFound(format!("commit {target} not found in source namespace"))
        })?;

    if source_head == target {
        return Ok(target_envelope.t);
    }

    let stop_at = (target_envelope.t - 1).max(0);
    let line = collect_first_parent_cids(store, source_head, stop_at).await?;

    if line.iter().any(|(_, cid)| cid == target) {
        Ok(target_envelope.t)
    } else {
        Err(ApiError::CommitNotFound(format!(
            "commit {target} is not on the line of commits behind {source_head}. \
             A commit that arrived through a merge cannot be branched at: branch \
             at the merge commit instead, or at a commit on the branch that made it"
        )))
    }
}

/// How often a create that writes its data before activating renews its
/// claim on the name: well inside the time lifecycle housekeeping waits for
/// a claim to move before it rolls the create back.
pub(crate) const CLAIM_RENEW_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// Run `work`, a create writing its data, while renewing `pending`'s claim
/// on the name every [`CLAIM_RENEW_INTERVAL`]. `None` when the claim was
/// lost, housekeeping having rolled the create back: `work` is dropped
/// unfinished. A renewal that fails for another reason is retried at the
/// next interval.
pub(crate) async fn while_claimed<F: std::future::Future>(
    store: &dyn crate::NameServicePublisher,
    pending: &mut PendingLedger,
    work: F,
) -> Option<F::Output> {
    renewing_every(CLAIM_RENEW_INTERVAL, ClaimRenewal { store, pending }, work).await
}

/// Run `work`, a drop of `name`'s `branch` under `fence` deleting the
/// branch's storage, while renewing the drop every [`CLAIM_RENEW_INTERVAL`],
/// so housekeeping does not take it for stopped and resume it alongside.
/// `None` when the drop was finished elsewhere: `work` is dropped
/// unfinished, since the branch's folder may hold a branch created since.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn while_dropping_branch<F: std::future::Future>(
    store: &dyn crate::NameServicePublisher,
    name: &fluree_db_core::LedgerName,
    branch: &str,
    fence: fluree_db_nameservice::Fence,
    work: F,
) -> Option<F::Output> {
    let renewal = BranchDropRenewal {
        store,
        name,
        branch,
        fence,
    };
    renewing_every(CLAIM_RENEW_INTERVAL, renewal, work).await
}

/// What [`renewing_every`] renews. Nothing renews in a browser.
#[cfg_attr(target_arch = "wasm32", allow(dead_code))]
trait Renewal {
    /// Renew; `false` when the operation is no longer this caller's.
    fn renew(
        &mut self,
    ) -> impl std::future::Future<Output = fluree_db_nameservice::Result<bool>> + Send;
    /// The operation, for logging.
    fn describe(&self) -> String;
}

#[cfg_attr(target_arch = "wasm32", allow(dead_code))]
struct ClaimRenewal<'a> {
    store: &'a dyn crate::NameServicePublisher,
    pending: &'a mut PendingLedger,
}

impl Renewal for ClaimRenewal<'_> {
    fn renew(
        &mut self,
    ) -> impl std::future::Future<Output = fluree_db_nameservice::Result<bool>> + Send {
        fluree_db_nameservice::lifecycle::renew_claim(self.store, self.pending)
    }

    fn describe(&self) -> String {
        format!("the create of {}", self.pending.record.ledger_id)
    }
}

#[cfg(not(target_arch = "wasm32"))]
struct BranchDropRenewal<'a> {
    store: &'a dyn crate::NameServicePublisher,
    name: &'a fluree_db_core::LedgerName,
    branch: &'a str,
    fence: fluree_db_nameservice::Fence,
}

#[cfg(not(target_arch = "wasm32"))]
impl Renewal for BranchDropRenewal<'_> {
    fn renew(
        &mut self,
    ) -> impl std::future::Future<Output = fluree_db_nameservice::Result<bool>> + Send {
        fluree_db_nameservice::lifecycle::renew_branch_drop(
            self.store,
            self.name,
            self.branch,
            self.fence,
        )
    }

    fn describe(&self) -> String {
        format!("the drop of {}:{}", self.name, self.branch)
    }
}

async fn renewing_every<F: std::future::Future, R: Renewal>(
    interval: std::time::Duration,
    mut renewal: R,
    work: F,
) -> Option<F::Output> {
    // No timer runs in a browser, and nothing there resumes or rolls back.
    #[cfg(target_arch = "wasm32")]
    {
        let _ = (interval, &mut renewal);
        Some(work.await)
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let mut work = std::pin::pin!(work);
        let mut renew = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                out = &mut work => return Some(out),
                _ = renew.tick() => {
                    match renewal.renew().await {
                        Ok(true) => {}
                        Ok(false) => {
                            tracing::warn!(
                                operation = %renewal.describe(),
                                "finished or rolled back elsewhere; stopping it"
                            );
                            return None;
                        }
                        Err(e) => tracing::warn!(
                            operation = %renewal.describe(),
                            error = %e,
                            "could not renew; retrying"
                        ),
                    }
                }
            }
        }
    }
}

/// Claim `ledger_id`'s name in `store` for a new ledger, not yet visible:
/// the caller writes its data, then activates or abandons it.
///
/// Every new ledger is claimed here, so the stricter rules for new names,
/// which existing ledgers are not held to, are applied here: a name or
/// branch taking a reserved layout segment would put the ledger's files
/// inside another's.
pub(crate) async fn claim_name(
    store: &dyn crate::NameServicePublisher,
    ledger_id: &LedgerId,
) -> Result<PendingLedger> {
    fluree_db_core::validate_ledger_name(ledger_id.name())?;
    fluree_db_core::validate_branch_name(ledger_id.branch())?;
    match fluree_db_nameservice::lifecycle::begin_create(store, ledger_id).await {
        Ok(pending) => Ok(pending),
        Err(NameServiceError::LedgerAlreadyExists(a)) => Err(ApiError::ledger_exists(a)),
        Err(e) => Err(e.into()),
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use fluree_db_nameservice::memory::MemoryNameService;
    use fluree_db_nameservice::{lifecycle, BranchRecordStore, LedgerRegistry};
    use std::time::Duration;

    async fn claimed(store: &MemoryNameService) -> PendingLedger {
        lifecycle::begin_create(store, &LedgerId::parse("slow:main").unwrap())
            .await
            .unwrap()
    }

    async fn version(store: &MemoryNameService) -> Option<u64> {
        store.get_binding("slow").await.unwrap().map(|v| v.version)
    }

    /// A branch is never shown without its source's removal journal: one
    /// whose journal cannot be copied is not made.
    #[tokio::test]
    async fn a_branch_whose_journal_cannot_be_copied_is_not_made() {
        use fluree_db_nameservice::ConfigValue;
        let fluree = crate::FlureeBuilder::memory().build_memory();
        fluree.create_ledger("t/journal").await.unwrap();
        fluree
            .graph("t/journal:main")
            .transact()
            .insert(
                &serde_json::json!({"@id": "http://example.org/a", "http://example.org/p": "v"}),
            )
            .commit()
            .await
            .unwrap();
        // The source's registration, unreadable.
        let ns = fluree.publisher().unwrap();
        let record = ns.lookup("t/journal:main").await.unwrap().unwrap();
        let current = ns.get_config("t/journal:main").await.unwrap();
        let mut payload = current
            .as_ref()
            .and_then(|c| c.payload.clone())
            .unwrap_or_default();
        payload.extra.insert(
            crate::retention::registry::EXTRA_KEY.to_string(),
            serde_json::json!("unreadable"),
        );
        let next = ConfigValue::new(current.as_ref().map_or(0, |c| c.v) + 1, Some(payload));
        ns.push_config_fenced("t/journal:main", record.fence, current.as_ref(), &next)
            .await
            .unwrap();

        let made = fluree.create_branch("t/journal", "dev", None, None).await;
        assert!(made.is_err(), "{made:?}");
        assert!(fluree
            .nameservice()
            .lookup("t/journal:dev")
            .await
            .unwrap()
            .is_none());
    }

    /// The claim moves while the work runs, and the create can activate
    /// afterwards.
    #[tokio::test]
    async fn the_claim_is_renewed_while_the_work_runs() {
        let store = MemoryNameService::new();
        let mut pending = claimed(&store).await;
        let before = version(&store).await;

        let work = tokio::time::sleep(Duration::from_millis(200));
        let renewal = ClaimRenewal {
            store: &store,
            pending: &mut pending,
        };
        let out = renewing_every(Duration::from_millis(20), renewal, work).await;
        assert!(out.is_some());
        assert!(version(&store).await > before, "renewed");
        lifecycle::activate(&store, &pending)
            .await
            .expect("activates");
    }

    /// A claim rolled back under a running create stops the work.
    #[tokio::test]
    async fn a_lost_claim_stops_the_work() {
        let store = MemoryNameService::new();
        let mut pending = claimed(&store).await;
        let seen = version(&store).await.unwrap();
        lifecycle::rollback_create(&store, "slow", seen)
            .await
            .unwrap()
            .expect("rolled back");

        let renewal = ClaimRenewal {
            store: &store,
            pending: &mut pending,
        };
        let out = renewing_every(
            Duration::from_millis(20),
            renewal,
            std::future::pending::<()>(),
        )
        .await;
        assert!(out.is_none());
    }

    /// A branch of `slow` dropped as far as deleting its storage: the
    /// branch's fence.
    async fn dropping_branch(store: &MemoryNameService) -> fluree_db_nameservice::Fence {
        let name = fluree_db_core::LedgerName::parse("slow").unwrap();
        lifecycle::create_ledger(store, &LedgerId::parse("slow:main").unwrap())
            .await
            .unwrap();
        let dev = lifecycle::create_branch(store, &name, "dev", "main", None)
            .await
            .unwrap();
        lifecycle::begin_drop_branch(store, &name, "dev")
            .await
            .unwrap();
        dev.fence.unwrap()
    }

    /// A slow branch drop moves the binding while it deletes, so
    /// housekeeping does not take it for stopped and resume it alongside.
    #[tokio::test]
    async fn a_branch_drop_is_renewed_while_it_deletes() {
        let store = MemoryNameService::new();
        let name = fluree_db_core::LedgerName::parse("slow").unwrap();
        let fence = dropping_branch(&store).await;
        let before = version(&store).await;

        let renewal = BranchDropRenewal {
            store: &store,
            name: &name,
            branch: "dev",
            fence,
        };
        let work = tokio::time::sleep(Duration::from_millis(200));
        assert!(renewing_every(Duration::from_millis(20), renewal, work)
            .await
            .is_some());
        assert!(version(&store).await > before, "renewed");
    }

    /// A branch drop that another run finished stops deleting: the branch
    /// may be listed again, under another fence, in the same folder.
    #[tokio::test]
    async fn a_branch_drop_finished_elsewhere_stops_the_work() {
        let store = MemoryNameService::new();
        let name = fluree_db_core::LedgerName::parse("slow").unwrap();
        let fence = dropping_branch(&store).await;
        let record = store
            .raw_record("slow:dev")
            .await
            .unwrap()
            .expect("frozen record");
        lifecycle::finish_drop_branch(&store, &name, &record)
            .await
            .unwrap();
        assert!(
            !lifecycle::branch_drop_under_way(&store, &name, "dev", fence)
                .await
                .unwrap()
        );

        let renewal = BranchDropRenewal {
            store: &store,
            name: &name,
            branch: "dev",
            fence,
        };
        let out = renewing_every(
            Duration::from_millis(20),
            renewal,
            std::future::pending::<()>(),
        )
        .await;
        assert!(out.is_none());
    }
}
