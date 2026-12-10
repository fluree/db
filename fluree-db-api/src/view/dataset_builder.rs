//! Builder for DataSetDb from DatasetSpec
//!
//! Provides utilities to construct `DataSetDb` from query dataset
//! specifications, applying time travel and policy wrappers. Config-graph
//! defaults are applied later, at the query-preparation choke point
//! (`Fluree::complete_config_defaults`).

use crate::view::fluree_ext::LedgerLoads;
use crate::view::{DataSetDb, GraphDb};
use crate::{dataset, time_resolve, ApiError, DatasetSpec, Fluree, GovernanceOptions, Result};
use fluree_db_core::VerifiedIdentity;
use std::sync::Arc;

macro_rules! build_dataset_view_from_spec {
    (
        $self:expr,
        $spec:expr,
        history_transform = $history_transform:expr,
        apply_policy = $apply_policy:expr $(,)?
    ) => {{
        let spec = $spec;
        let mut loads = LedgerLoads::default();

        // History/changes queries are a Fluree dataset extension.
        // In this mode, the "from" array specifies a (from,to) range on ONE ledger,
        // not two distinct default graphs.
        if let Some(range) = spec.history_range() {
            let ledger = $self.ledger(&range.ledger).await?;

            let from_t = time_resolve::resolve_time_spec(&ledger, &range.from).await?;
            let to_t = time_resolve::resolve_time_spec(&ledger, &range.to).await?;

            let view = GraphDb::from_ledger_state(&ledger);
            let view = ($history_transform)(view).await?;
            Ok(DataSetDb::single(view).with_history_range(from_t, to_t))
        } else {
            let mut dataset_db = DataSetDb::new();
            let mut members = Vec::with_capacity(spec.default_graphs.len());

            // Load default graphs, applying per-source policy
            for source in &spec.default_graphs {
                let view = $self.load_dataset_source(source, &mut loads).await?;
                let view = ($apply_policy)(view, source).await?;
                loads.keep_model_heads(&view);
                members.push(view.graph_source_id.clone());
                // If this is a graph source, also register as a named graph
                // so GRAPH <gs_id> patterns can resolve it during execution.
                if let Some(ref gs_id) = view.graph_source_id {
                    dataset_db = dataset_db.with_named(gs_id.as_ref(), view.clone());
                }
                dataset_db = dataset_db.with_default(view);
            }

            // A graph source is read by its own scan, which a default graph shared
            // with other sources does not union in: refuse rather than silently
            // answer from only some of them.
            if let Some(gs_id) = members.iter().flatten().next() {
                if members.iter().any(|m| m.as_ref() != Some(gs_id)) {
                    return Err(ApiError::invalid_query(format!(
                        "graph source {gs_id} cannot share the default graph with other \
                         sources; name it with FROM NAMED and read it inside \
                         GRAPH <{gs_id}> {{ ... }} (JSON-LD: \"fromNamed\" and \
                         [\"graph\", \"{gs_id}\", ...])"
                    )));
                }
            }

            // Load named graphs, applying per-source policy. Two members that
            // read one address at one time under one policy, however each
            // spells it, are one member, named as the first is written
            // (`GraphSource::same_member_as`).
            let mut loaded: Vec<&dataset::GraphSource> =
                Vec::with_capacity(spec.named_graphs.len());
            // Each member's name, with the address it spells, paired with the
            // name of the member it reaches (its own, or the first spelling's).
            let mut named_by_address = Vec::with_capacity(spec.named_graphs.len());
            for source in &spec.named_graphs {
                let first = loaded
                    .iter()
                    .find(|first| first.same_member_as(source))
                    .copied();
                let member = match first {
                    Some(first) => first.name(),
                    None => {
                        let view = $self.load_dataset_source(source, &mut loads).await?;
                        let view = ($apply_policy)(view, source).await?;
                        loads.keep_model_heads(&view);
                        // Register under exactly ONE enumerable key: the name
                        // the user gave the member (its alias, else its text as
                        // written, pin included). A second key onto the same
                        // view would make `GRAPH ?g` bind every solution twice
                        // (azure-chat#50).
                        dataset_db = dataset_db.with_named(source.name(), view);
                        loaded.push(source);
                        source.name()
                    }
                };
                if let Some(address) = source.name_address() {
                    named_by_address.push((address, member));
                }
            }

            // Every spelling of the address a member's name spells reaches
            // that member, not enumerated: `GRAPH <L:main@t:2>` and
            // `GRAPH <urn:fluree:L:main@t:2>` read `FROM NAMED <L@t:2>`. A
            // pinned member also answers to its address with no time (`L`,
            // `L:main`), when no member is named it. An address several
            // members claim reaches none, and `GRAPH` naming it is refused.
            // A graph source in the default graph is named by its id.
            let named_by_address =
                named_by_address
                    .into_iter()
                    .chain(members.iter().flatten().filter_map(|gs_id| {
                        Some((
                            fluree_db_core::LedgerRef::parse(gs_id).ok()?,
                            gs_id.as_ref(),
                        ))
                    }));
            let dataset_db = dataset_db.named_by_address(named_by_address);
            dataset_db.refuse_aliases_spelling_members(
                spec.named_graphs
                    .iter()
                    .filter_map(dataset::GraphSource::alias),
            )?;
            Ok(dataset_db.with_model_heads(loads.model_heads()))
        }
    }};
}

macro_rules! try_single_view_from_spec {
    (
        $spec:expr,
        load_view = $load_view:expr $(,)?
    ) => {{
        let spec = $spec;
        // Single default graph, no named graphs, no history range = single-ledger
        if spec.default_graphs.len() == 1
            && spec.named_graphs.is_empty()
            && spec.history_range.is_none()
        {
            let source = &spec.default_graphs[0];
            let view = ($load_view)(source).await?;
            Ok(Some(view))
        } else {
            Ok(None)
        }
    }};
}

// ============================================================================
// Dataset View Builder
// ============================================================================

impl Fluree {
    /// Build a `DataSetDb` from a `DatasetSpec`.
    ///
    /// This loads views for all graphs in the spec, applying time travel
    /// specifications and per-source policy overrides where present.
    ///
    /// # Per-Source Policy
    ///
    /// If a `GraphSource` has a `policy_override` set, that policy is applied
    /// to that source's view. This enables fine-grained access control where
    /// different graphs in the same query can have different policies.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let (spec, opts) = DatasetSpec::from_query_json(&query)?;
    /// let dataset = fluree.build_dataset_view(&spec).await?;
    /// let result = fluree.query_dataset(&dataset, &query).await?;
    /// ```
    pub async fn build_dataset_view(&self, spec: &DatasetSpec) -> Result<DataSetDb> {
        self.build_dataset_view_as(spec, None).await
    }

    /// [`Fluree::build_dataset_view`] on behalf of an auth-layer-verified
    /// caller.
    ///
    /// No request-level policy is applied, but a per-source `policy_override`
    /// still consults the ledger's `f:overrideControl`, and that check gates on
    /// `server_identity`. Pass the same verified identity a server route would
    /// place in `GovernanceOptions::server_identity`; `None` means anonymous,
    /// which `f:IdentityRestricted` denies.
    pub async fn build_dataset_view_as(
        &self,
        spec: &DatasetSpec,
        server_identity: Option<&VerifiedIdentity>,
    ) -> Result<DataSetDb> {
        build_dataset_view_from_spec!(
            self,
            spec,
            history_transform = |view| self.wrap_policy_defaults(view),
            apply_policy =
                |view, source| self.maybe_apply_source_policy(view, source, server_identity),
        )
    }

    /// Build a `DataSetDb` with policy applied to all views.
    ///
    /// Policy is built from `GovernanceOptions` and applied uniformly
    /// to all views in the dataset, unless a source has a per-source policy
    /// override which takes precedence.
    ///
    /// # Policy Precedence
    ///
    /// Per-source `policy_override` takes precedence over global `opts`:
    /// - If source has `policy_override` with any fields set → use per-source policy
    /// - Otherwise → use global `opts` policy
    pub async fn build_dataset_view_with_policy(
        &self,
        spec: &DatasetSpec,
        opts: &GovernanceOptions,
    ) -> Result<DataSetDb> {
        build_dataset_view_from_spec!(
            self,
            spec,
            history_transform = |view| async { self.wrap_policy(view, opts).await },
            apply_policy = |view, source| self.apply_policy_with_override(view, source, opts),
        )
    }

    /// Apply per-source policy if present, otherwise configured defaults.
    ///
    /// This is used by `build_dataset_view` when no global policy is provided.
    async fn maybe_apply_source_policy(
        &self,
        view: GraphDb,
        source: &dataset::GraphSource,
        server_identity: Option<&VerifiedIdentity>,
    ) -> Result<GraphDb> {
        if let Some(policy_override) = source.policy_override() {
            if policy_override.has_policy() {
                let mut opts = policy_override.to_query_connection_options();
                // The override comes from the request body; the verified
                // identity that gates config overrides is request-level.
                opts.server_identity = server_identity.cloned();
                return self.wrap_policy(view, &opts).await;
            }
        }
        self.wrap_policy_defaults(view).await
    }

    /// Apply policy with per-source override taking precedence over global.
    ///
    /// This is used by `build_dataset_view_with_policy` to allow per-source
    /// policy to override the global policy from `GovernanceOptions`.
    async fn apply_policy_with_override(
        &self,
        view: GraphDb,
        source: &dataset::GraphSource,
        global_opts: &GovernanceOptions,
    ) -> Result<GraphDb> {
        // Per-source policy override takes precedence
        if let Some(policy_override) = source.policy_override() {
            if policy_override.has_policy() {
                let mut opts = policy_override.to_query_connection_options();
                // The override comes from the request body; the verified
                // identity that gates config overrides is request-level.
                opts.server_identity = global_opts.server_identity.clone();
                return self.wrap_policy(view, &opts).await;
            }
        }
        // Fall back to global policy
        self.wrap_policy(view, global_opts).await
    }

    /// Build a single `GraphDb` from a `GraphSource`, on a connection surface:
    /// the member must name a ledger (or graph source) by address.
    ///
    /// The address is loaded as a ledger first; if no ledger has that id, as a
    /// graph source (Iceberg/R2RML), which yields a minimal genesis context
    /// tagged with the graph source id. Then the address's graph is selected,
    /// and config is resolved for that graph so per-graph overrides match the
    /// graph actually queried.
    ///
    /// For sources with a time spec, a graph source reads the pinned table
    /// state (`@time:` / `@recorded:` / `@snapshot:`); `@t:` and `@commit:`
    /// are rejected with a clear error.
    ///
    /// A bare graph IRI or a graph keyword names a graph of *some* ledger, and
    /// a connection surface has no ledger to find it in: that is a 400 naming
    /// the fix, never a nameservice lookup of the IRI as if it were a ledger.
    pub(crate) async fn load_view_from_source(
        &self,
        source: &dataset::GraphSource,
    ) -> Result<GraphDb> {
        self.load_dataset_source(source, &mut LedgerLoads::default())
            .await
    }

    /// [`Self::load_view_from_source`] for one source of a dataset whose
    /// ledgers are loaded through `loads`, once per ledger and time (see
    /// [`LedgerLoads`]). The view carries the model heads captured there, for
    /// its policy to be read at.
    async fn load_dataset_source(
        &self,
        source: &dataset::GraphSource,
        loads: &mut LedgerLoads,
    ) -> Result<GraphDb> {
        use fluree_db_core::{DatasetRef, MemberRef};
        let address = match source.reference() {
            MemberRef::Dataset(
                DatasetRef::Address(address) | DatasetRef::Ambiguous { address, .. },
            ) => address,
            MemberRef::Dataset(DatasetRef::GraphIri(iri)) => {
                return Err(ApiError::invalid_query(format!(
                    "'{iri}' is a graph IRI, not a ledger, and this query has no target \
                     ledger to find it in. Name the ledger too ('<ledger>#{iri}'), or \
                     query that ledger's own endpoint"
                )));
            }
            MemberRef::Keyword(sel) => {
                return Err(ApiError::invalid_query(format!(
                    "'{sel}' names a graph of a ledger, and this query has no target \
                     ledger. Name the ledger too ('<ledger>#{sel}'), or query that \
                     ledger's own endpoint"
                )));
            }
        };
        let time_spec = source.time_spec();

        // Box the ledger-load future: the load chain (get_or_load → load →
        // load_novelty → bulk_apply_commits) is deep, and in debug builds its
        // inline future would balloon this frame — and every dispatcher frame
        // above it that materializes this future before awaiting — pushing the
        // plain `select *` connection query past the default ~2 MB worker stack
        // (fluree/db#1408). Boxing keeps the load future's state on the heap so
        // it costs O(1) stack here and in the callers above.
        let loaded = Box::pin(self.load_graph_db_in_dataset(address.id(), time_spec, loads)).await;
        match loaded {
            Ok(view) => {
                let view = Self::apply_graph_selector(view, address.graph())?;
                let view = self.resolve_and_attach_config(view).await?;
                Ok(view.with_cross_ledger_resolved_heads(Arc::clone(loads.model_heads())))
            }
            Err(e) if e.is_not_found() => {
                // A graph source reads the pinned table state; the pin rides the
                // view to the R2RML provider, or is refused. A name that is
                // neither keeps the ledger's not-found, as every other
                // resolver answers it (see `ledger_or_graph_source`).
                let spec = time_spec.cloned().unwrap_or(dataset::TimeSpec::Latest);
                Box::pin(self.resolve_graph_source_in_dataset(address, &spec, loads))
                    .await?
                    .ok_or(e)
            }
            Err(e) => Err(e),
        }
    }

    /// Check if a DatasetSpec represents a single-ledger query.
    ///
    /// Returns the single view if it's a single-ledger fast-path candidate.
    pub async fn try_single_view_from_spec(&self, spec: &DatasetSpec) -> Result<Option<GraphDb>> {
        try_single_view_from_spec!(
            spec,
            load_view = |source| self.load_view_from_source(source),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dataset::GraphSource;
    use crate::FlureeBuilder;

    fn source(s: &str) -> GraphSource {
        GraphSource::parse(s).unwrap()
    }

    #[tokio::test]
    async fn test_build_dataset_view_single() {
        let fluree = FlureeBuilder::memory().build_memory();
        let _ledger = fluree.create_ledger("testdb").await.unwrap();

        let spec = DatasetSpec::new().with_default(source("testdb:main"));
        let dataset = fluree.build_dataset_view(&spec).await.unwrap();

        assert!(dataset.is_single_ledger());
        assert!(dataset.primary().is_some());
    }

    #[tokio::test]
    async fn test_build_dataset_view_multiple() {
        let fluree = FlureeBuilder::memory().build_memory();
        let _ledger1 = fluree.create_ledger("db1").await.unwrap();
        let _ledger2 = fluree.create_ledger("db2").await.unwrap();

        let spec = DatasetSpec::new()
            .with_default(source("db1:main"))
            .with_named(source("db2:main"));

        let dataset = fluree.build_dataset_view(&spec).await.unwrap();

        assert!(!dataset.is_single_ledger());
        assert_eq!(dataset.len(), 2);
    }

    #[tokio::test]
    async fn test_try_single_view_from_spec() {
        let fluree = FlureeBuilder::memory().build_memory();
        let _ledger = fluree.create_ledger("testdb").await.unwrap();

        // Single default, no time spec - should return Some
        let spec = DatasetSpec::new().with_default(source("testdb:main"));
        let result = fluree.try_single_view_from_spec(&spec).await.unwrap();
        assert!(result.is_some());

        // Single default with time spec - should still return Some (single ledger)
        let spec = DatasetSpec::new()
            .with_default(source("testdb:main").with_time(dataset::TimeSpec::AtT(0)));
        let result = fluree.try_single_view_from_spec(&spec).await.unwrap();
        assert!(result.is_some());
    }

    /// A bare graph IRI names no ledger: on a connection surface it is refused
    /// as a caller mistake, not looked up in the nameservice as a ledger.
    #[tokio::test]
    async fn a_bare_graph_iri_is_refused_without_a_target_ledger() {
        let fluree = FlureeBuilder::memory().build_memory();
        let _ledger = fluree.create_ledger("testdb").await.unwrap();
        for iri in ["http://ex.org/g", "urn:ex:doc:1", "txn-meta"] {
            let spec = DatasetSpec::new()
                .with_default(source("testdb:main"))
                .with_named(source(iri));
            let err = fluree.build_dataset_view(&spec).await.unwrap_err();
            assert_eq!(err.status_code(), 400, "{iri}: {err}");
            assert!(err.to_string().contains("no target"), "{iri}: {err}");
        }
    }

    /// A `fromNamed` alias spelling a default-graph graph source's id, in any
    /// spelling, is refused: the graph source is a member named by its id,
    /// which every spelling of that id reaches, so the alias would make two
    /// spellings of one id read two members. Beside a `from` ledger that is
    /// no graph source, an alias spelling its address names one member and is
    /// kept, as before.
    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn an_alias_spelling_a_default_graph_sources_id_is_refused() {
        let fluree = FlureeBuilder::memory().build_memory();
        fluree.create_ledger("plain").await.unwrap();
        let config =
            crate::R2rmlCreateConfig::new_direct("gs-a", "s3://bucket/wh/table", "mapping")
                .to_iceberg_gs_config("mapping-address")
                .to_json()
                .unwrap();
        fluree
            .publisher()
            .unwrap()
            .publish_graph_source(
                "gs-a",
                "main",
                fluree_db_nameservice::GraphSourceType::Iceberg,
                &config,
                &[],
            )
            .await
            .unwrap();

        for alias in ["gs-a", "urn:fluree:gs-a:main"] {
            let spec = DatasetSpec::new()
                .with_default(source("gs-a:main"))
                .with_named(source("plain:main").with_alias(alias));
            let err = fluree.build_dataset_view(&spec).await.unwrap_err();
            assert_eq!(err.status_code(), 400, "{alias}: {err}");
            assert!(
                err.to_string()
                    .contains("spells an address member 'gs-a:main' answers to"),
                "{alias}: {err}"
            );
        }

        let spec = DatasetSpec::new()
            .with_default(source("plain:main"))
            .with_named(source("gs-a:main").with_alias("plain"));
        fluree.build_dataset_view(&spec).await.unwrap();
    }

    /// [`Fluree::build_dataset_view`], with the model ledger's override control
    /// set to `f:OverrideNone` once the member `after` has its policy. Also the
    /// head each governed member's policy read the model at, by member: the
    /// finished dataset gives every member the same heads, whatever its policy
    /// was read at.
    #[cfg(feature = "iceberg")]
    async fn build_with_model_commit_after(
        fluree: &Fluree,
        spec: &DatasetSpec,
        after: &str,
        model: &fluree_db_core::LedgerId,
        read_at: &std::sync::Mutex<Vec<(String, crate::cross_ledger::ModelHead)>>,
    ) -> Result<DataSetDb> {
        let apply = |view, source: &dataset::GraphSource| {
            let name = source.name().to_string();
            let commits = name == after;
            let wrapped = fluree.wrap_policy_defaults(view);
            async move {
                let view = wrapped.await?;
                if view.has_policy() {
                    let head = view.cross_ledger_resolved_heads()[model].clone();
                    read_at.lock().unwrap().push((name, head));
                }
                if commits {
                    let config = format!(
                        "@prefix f: <https://ns.flur.ee/db#> .
                         GRAPH <urn:fluree:{model}#config> {{
                             <urn:cfg:main> a f:LedgerConfig ; f:policyDefaults <urn:cfg:policy> .
                             <urn:cfg:policy> f:overrideControl f:OverrideNone .
                         }}"
                    );
                    fluree
                        .stage_owned(fluree.ledger(model).await?)
                        .upsert_turtle(&config)
                        .execute()
                        .await?;
                }
                Ok::<_, ApiError>(view)
            }
        };
        build_dataset_view_from_spec!(
            fluree,
            spec,
            history_transform = |view| fluree.wrap_policy_defaults(view),
            apply_policy = apply,
        )
    }

    /// Members of one dataset governed by one model ledger, graph sources and
    /// native ledgers in either order, read it at one version though it commits
    /// between them. The primary member, which the model does not govern,
    /// carries that version for the query to use.
    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn dataset_members_read_their_model_at_one_version() {
        use fluree_db_core::ledger_config::OverrideControl;
        use fluree_db_core::LedgerId;
        let model = "model:main";
        let model_id = LedgerId::parse(model).unwrap();
        let members = ["gs-a:main", "gs-b:main", "governed:main"];
        for (first, second) in members
            .iter()
            .flat_map(|a| members.iter().map(move |b| (*a, *b)))
            .filter(|(a, b)| a != b)
        {
            let case = format!("{first} then {second}");
            let fluree = FlureeBuilder::memory().build_memory();
            fluree.create_ledger("plain").await.unwrap();
            let ledger = fluree.create_ledger(model).await.unwrap();
            let policy = serde_json::json!({
                "@context": { "ex": "http://example.org/", "f": "https://ns.flur.ee/db#" },
                "@id": "ex:readAll", "@type": "f:AccessPolicy",
                "f:action": { "@id": "f:view" }, "f:allow": true
            });
            fluree.insert(ledger, &policy).await.unwrap();
            // The instance registration records, which a governed read checks.
            let (model_instance, _) = fluree.validate_source_model(Some(model)).await.unwrap();
            for name in ["gs-a", "gs-b"] {
                let mut config =
                    crate::R2rmlCreateConfig::new_direct(name, "s3://bucket/wh/table", "mapping")
                        .with_model(model)
                        .to_iceberg_gs_config("mapping-address");
                config.model_instance = model_instance.clone();
                let config = config.to_json().unwrap();
                fluree
                    .publisher()
                    .unwrap()
                    .publish_graph_source(
                        name,
                        "main",
                        fluree_db_nameservice::GraphSourceType::Iceberg,
                        &config,
                        &[],
                    )
                    .await
                    .unwrap();
            }
            let governed = fluree.create_ledger("governed").await.unwrap();
            let config = format!(
                "@prefix f: <https://ns.flur.ee/db#> .
                 GRAPH <urn:fluree:governed:main#config> {{
                     <urn:cfg:main> a f:LedgerConfig ; f:policyDefaults <urn:cfg:policy> .
                     <urn:cfg:policy> f:policySource <urn:cfg:ref> .
                     <urn:cfg:ref> a f:GraphRef ; f:graphSource <urn:cfg:src> .
                     <urn:cfg:src> f:ledger <{model}> ; f:graphSelector f:defaultGraph .
                 }}"
            );
            fluree
                .stage_owned(governed)
                .upsert_turtle(&config)
                .execute()
                .await
                .unwrap();

            let head = || async {
                let record = fluree
                    .nameservice()
                    .lookup(&model_id)
                    .await
                    .unwrap()
                    .unwrap();
                crate::cross_ledger::ModelHead {
                    t: record.commit_t,
                    commit_id: record.commit_head_id,
                }
            };
            let override_none = |dataset: &DataSetDb, name: &str| {
                let config = dataset.named[name].resolved_config().unwrap();
                matches!(
                    config.policy.as_ref().unwrap().override_control,
                    Some(OverrideControl::None)
                )
            };
            let spec = DatasetSpec::new()
                .with_default(source("plain:main"))
                .with_named(source(first))
                .with_named(source(second));

            let before = head().await;
            let read_at = std::sync::Mutex::default();
            let dataset = build_with_model_commit_after(&fluree, &spec, first, &model_id, &read_at)
                .await
                .unwrap_or_else(|e| panic!("{case}: {e}"));
            let after = head().await;
            assert_ne!(before, after, "{case}: the model committed");
            assert_eq!(
                read_at.into_inner().unwrap(),
                [
                    (first.to_string(), before.clone()),
                    (second.to_string(), before.clone())
                ],
                "{case}: the version each policy was read at"
            );
            for view in dataset.default.iter().chain(dataset.named.values()) {
                assert_eq!(
                    view.cross_ledger_resolved_heads().get(&model_id),
                    Some(&before),
                    "{case}: {}",
                    view.ledger_id
                );
            }

            let later = fluree.build_dataset_view(&spec).await.unwrap();
            for view in later.default.iter().chain(later.named.values()) {
                assert_eq!(
                    view.cross_ledger_resolved_heads().get(&model_id),
                    Some(&after),
                    "{case}, built after the commit: {}",
                    view.ledger_id
                );
            }
            for name in [first, second].iter().filter(|n| n.starts_with("gs-")) {
                assert!(!override_none(&dataset, name), "{case}: {name}");
                assert!(
                    override_none(&later, name),
                    "{case}, built after the commit: {name}"
                );
            }
        }
    }
}
