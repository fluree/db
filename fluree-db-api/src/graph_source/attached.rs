//! API sources attached to a graph by its config (`f:liveDefaults`).
//!
//! What an attached source supplies of a record is *live*: a query of the graph gets it
//! from the API, and the value the graph stores is hidden. Both are settled when a view is
//! put under policy ([`Fluree::wrap_policy`] and the like), as that is what every
//! route that runs somebody's query does. The view then hides the stored values
//! from every reader of it, and carries what the engine needs to ask the sources
//! ([`fluree_db_query::lookup::Attached`]).
//!
//! What reads the graph for itself, such as the check of a subject before it is
//! asked about, reads the stored values ([`GraphDb::reading_stored`]).

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use fluree_db_core::graph_registry::FIRST_USER_GRAPH_ID;
use fluree_db_core::ledger_config::{LedgerConfig, LiveDefaults};
use fluree_db_core::{InstanceId, LedgerId, StorageRoot, DEFAULT_GRAPH_ID};
use fluree_db_http::ApiGsConfig;
use fluree_db_ledger::LedgerState;
use fluree_db_nameservice::lifecycle::legacy_instance;
use fluree_db_nameservice::{GraphSourceRecord, GraphSourceType};
use fluree_db_policy::{HiddenValues, PolicyContext, PolicyWrapper};
use fluree_db_query::lookup::{Attached, AttachedSource, LiveGraphs, OF_AN_UPDATE};
use fluree_vocab::rdf;

use super::api::ApiSource;
use crate::config_resolver::resolve_effective_config;
use crate::view::GraphDb;
use crate::{ApiError, Fluree, Result};

impl Fluree {
    /// The sources of `live`, the config of `view`.
    async fn attached_sources(
        &self,
        view: &GraphDb,
        live: &LiveDefaults,
    ) -> Result<Vec<AttachedSource>> {
        if let Some(problem) = live.problems.first() {
            return Err(refusal(view, problem));
        }
        let mut sources = Vec::with_capacity(live.sources.len());
        for source in &live.sources {
            let id = LedgerId::parse(&source.source)?;
            let record = self.nameservice().lookup_graph_source(&id).await;
            let record = record.map_err(|e| ApiError::internal(e.to_string()))?;
            let Some(record) = record.filter(|record| !record.retracted) else {
                return Err(refusal(
                    view,
                    &format!(
                        "it attaches '{}', and there is no such graph source",
                        source.source
                    ),
                ));
            };
            let refuses = check_source(view, &record)?;
            let opened = ApiSource::open(self, record)
                .await
                .map_err(ApiError::Query)?;
            let records = opened.mappings.records();
            let mut attached = AttachedSource {
                graph_source_id: Arc::from(id.to_string()),
                kinds: opened.mappings.kinds(),
                records: records
                    .map_err(|why| refusal(view, &format!("it attaches '{id}', whose {why}")))?,
                refuses,
            };
            keep_stored(view, &mut attached, &source.keep_stored)?;
            sources.push(attached);
        }
        Ok(sources)
    }

    /// `view`, a graph whose config has the sources of `live` attached, with what
    /// they supply live.
    pub(crate) async fn attach_sources(
        &self,
        view: GraphDb,
        live: &LiveDefaults,
    ) -> Result<GraphDb> {
        let sources = self.attached_sources(&view, live).await?;
        let hidden = hidden(&view, &sources)?;
        let policy = match view.policy_arc() {
            Some(policy) => policy.hiding(hidden),
            None => PolicyContext::only_hiding(hidden),
        };
        let attached = Attached {
            ledger_id: Arc::clone(&view.ledger_id),
            snapshot: Arc::clone(&view.snapshot),
            overlay: Arc::clone(&view.overlay),
            t: view.t,
            policy: view.policy_arc().cloned(),
            sources,
            reader: Some(Arc::new(view.clone().reading_stored())),
        };
        Ok(view.with_attached(Arc::new(policy), Arc::new(attached)))
    }

    /// `view`, of what a graph stores, with the sources of `live` attached so that a
    /// read of a live property is refused.
    pub(crate) async fn refuse_sources(
        &self,
        view: GraphDb,
        live: &LiveDefaults,
    ) -> Result<GraphDb> {
        let sources = self.attached_sources(&view, live).await?;
        let policy = match view.policy_arc() {
            Some(policy) => Arc::clone(policy),
            None => Arc::new(PolicyContext::new(PolicyWrapper::root(), None)),
        };
        let attached = stored_only(&view, sources);
        Ok(view.with_attached(policy, attached))
    }

    /// What `config` attaches to the graphs of `ledger`, for a write, which reads what
    /// they store. `None` when it attaches nothing, as nearly every one does.
    pub(crate) async fn live_graphs(
        &self,
        ledger: &LedgerState,
        config: &LedgerConfig,
    ) -> Result<Option<LiveGraphs>> {
        let mut overrides = config.graph_overrides.iter();
        if config.live.is_none() && overrides.all(|graph| graph.live.is_none()) {
            return Ok(None);
        }
        let view = GraphDb::from_ledger_state(ledger);
        let named = view.snapshot.graph_registry.iter_entries();
        let named = named.filter(|(g_id, _)| *g_id >= FIRST_USER_GRAPH_ID);
        let named = named.map(|(g_id, iri)| (g_id, Some(iri)));
        let mut graphs = LiveGraphs::new();
        for (g_id, iri) in [(DEFAULT_GRAPH_ID, None)].into_iter().chain(named) {
            let resolved = resolve_effective_config(config, iri);
            let Some(live) = resolved.live.filter(LiveDefaults::is_on) else {
                continue;
            };
            let sources = self.attached_sources(&view, &live).await?;
            graphs.insert(g_id, stored_only(&view, sources));
        }
        Ok((!graphs.is_empty()).then_some(graphs))
    }
}

/// `sources` as attached for a write, which reads what `view` stores and asks none.
fn stored_only(view: &GraphDb, mut sources: Vec<AttachedSource>) -> Arc<Attached> {
    for source in &mut sources {
        source.refuses = Some(Arc::from(OF_AN_UPDATE));
    }
    Arc::new(Attached {
        ledger_id: Arc::clone(&view.ledger_id),
        snapshot: Arc::clone(&view.snapshot),
        overlay: Arc::clone(&view.overlay),
        t: view.t,
        policy: None,
        sources,
        reader: None,
    })
}

fn refusal(view: &GraphDb, why: &str) -> ApiError {
    ApiError::ledger_config(format!(
        "the f:liveDefaults of ledger '{}' cannot be used: {why}",
        view.ledger_id
    ))
}

/// Refuse to attach a source that is not one of the view's own ledger. Whoever can
/// write a ledger's config would otherwise read with the credential of any source
/// there is, under rules of their own.
///
/// One of another branch of the ledger is attached, as a branch starts with the config
/// of the one it is made from. It is not asked, as whoever can write to one branch may
/// not be able to write to the other: returned is what says so to a query that comes to
/// a live subject.
fn check_source(view: &GraphDb, record: &GraphSourceRecord) -> Result<Option<Arc<str>>> {
    let id = &record.graph_source_id;
    let refuse = |why: String| Err(refusal(view, &format!("it attaches '{id}', {why}")));
    if record.source_type != GraphSourceType::Api {
        return refuse("which is not an API source".into());
    }
    let config = ApiGsConfig::from_json(&record.config).map_err(|e| {
        refusal(
            view,
            &format!("'{id}' has a config that cannot be read: {e}"),
        )
    })?;
    let ledger = match &config.ledger {
        Some(ledger) => LedgerId::parse(ledger)?,
        None => {
            return refuse(
                "which names no ledger. A source can be attached to graphs of the ledger it \
                 was registered with (--ledger)"
                    .into(),
            )
        }
    };
    let own = &view.snapshot.ledger_id;
    if ledger.name() != own.name() {
        return refuse(format!(
            "which belongs to ledger '{ledger}'. A source can be attached to graphs of the \
             ledger it was registered with"
        ));
    }
    if config.model.is_some() || config.default_allow == Some(false) {
        return refuse(
            "which has access rules of its own. What is attached to a graph is read under the \
             rules of that graph: register the source without a model or a default-allow"
                .into(),
        );
    }
    // A ledger dropped and created again under the name is another ledger.
    let name = ledger.ledger_name();
    let legacy = legacy_instance(&name);
    let registered = match &config.ledger_instance {
        Some(instance) => InstanceId::parse(instance)?,
        None => legacy.clone(),
    };
    let is_same = match view.instance_bits {
        0 => registered == legacy,
        bits => StorageRoot::for_instance(&name, &registered).instance_bits() == Some(bits),
    };
    if !is_same {
        return Err(ApiError::GraphSourceSuspended(format!(
            "{id} was registered with ledger '{ledger}' instance {registered}, which was \
             dropped, and is attached to another ledger of that name. Drop and recreate the \
             graph source to use the new ledger"
        )));
    }
    Ok((ledger.branch() != own.branch()).then(|| {
        Arc::from(format!(
            "It is registered with ledger '{ledger}', and a query of another branch does not \
             ask it. Read the property from '{ledger}'."
        ))
    }))
}

/// Leave to the graph the properties that its config keeps stored.
fn keep_stored(view: &GraphDb, source: &mut AttachedSource, kept: &[String]) -> Result<()> {
    if let Some(unknown) = kept
        .iter()
        .find(|kept| !source.supplies().any(|p| p == **kept))
    {
        return Err(refusal(
            view,
            &format!(
                "it keeps <{unknown}> stored, which '{}' does not supply",
                source.graph_source_id
            ),
        ));
    }
    for kind in &mut source.kinds {
        kind.predicates.retain(|p| !kept.contains(p));
        kind.edges.retain(|(p, _)| !kept.contains(p));
    }
    // What makes a stored value one that the source supplies in its place.
    let unclassed = source.records.iter().find_map(|(place, classes)| {
        let mut live = source.kinds[*place].predicates.iter();
        live.find(|p| *p != rdf::TYPE && classes.is_empty())
    });
    match unclassed {
        None => Ok(()),
        Some(predicate) => Err(refusal(
            view,
            &format!(
                "it attaches '{}', whose mapping gives <{predicate}> to a node of no class. A \
                 property is live for a class: name one in the mapping's `subject`, or give the \
                 node an @type, or list the property in f:keepStored",
                source.graph_source_id
            ),
        )),
    }
}

/// The stored values that `sources` supply others in place of.
fn hidden(view: &GraphDb, sources: &[AttachedSource]) -> Result<Vec<HiddenValues>> {
    let mut supplied: BTreeMap<(&str, &str), &AttachedSource> = BTreeMap::new();
    let mut hidden = Vec::new();
    for source in sources {
        let live: HashSet<&str> = source.live().collect();
        for predicate in live {
            let classes = source.classes_with(predicate);
            for class in &classes {
                if let Some(other) = supplied.insert((class, predicate), source) {
                    return Err(refusal(
                        view,
                        &format!(
                            "both '{}' and '{}' supply <{predicate}> of <{class}>. List it in the \
                             f:keepStored of one of them",
                            other.graph_source_id, source.graph_source_id
                        ),
                    ));
                }
            }
            // A term with no code is one the ledger has never held.
            let encode = |iri: &str| view.snapshot.encode_iri(iri);
            let Some(property) = encode(predicate) else {
                continue;
            };
            hidden.push(HiddenValues {
                id: format!("live:{}", source.graph_source_id),
                property,
                classes: classes.iter().copied().filter_map(encode).collect(),
            });
        }
    }
    Ok(hidden)
}
