//! API graph sources: properties of a ledger's subjects, asked of a JSON API
//! while a query runs.
//!
//! A source is a connection and its mappings ([`fluree_db_http`]), published
//! under `f:ApiMapping`. It has no table to scan. The engine asks
//! [`ApiSource::lookup`] about the subjects a window of rows names, and gets
//! back rows for the mappings' tables; every other read of the source is
//! refused.
//!
//! What one query asked and was told lives in an [`ApiSession`], which its
//! provider owns: a subject met twice makes one request and has one answer.

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use fluree_db_core::{ContentKind, GraphId, LedgerId, MemoryCharge, QueryCancellation};
use fluree_db_http::{
    check_together, Answer, ApiClient, ApiGsConfig, ApiMapping, ConnectionError, Guard,
    HttpSourceError, InputSource, Json, Limits, RequestIdentity, Shape, ShapeValue, StoredMapping,
    SubjectRule, Table, Term, Values,
};
use fluree_db_iceberg::auth::fields::ValueClass;
use fluree_db_iceberg::auth::AuthConfig;
use fluree_db_iceberg::ConfigValue;
use fluree_db_nameservice::{GraphSourceRecord, GraphSourceType};
use fluree_db_query::context::checkpoint_handle;
use fluree_db_query::error::{QueryError, Result as QueryResult};
use fluree_db_query::lookup::{Attached, LookupDescription, LookupRefused, LookupRequest};
use fluree_db_query::r2rml::{LookupAnswer, LookupRead, R2rmlTableProvider};
use fluree_db_r2rml::mapping::{CompiledR2rmlMapping, EdgeTo, IriForm, NodeKind};
use futures::StreamExt;
use tracing::info;

use super::cache::R2rmlCache;
use super::surface::SecretRules;
use crate::format::FormatterConfig;
use crate::view::{GraphDb, ViewGovernance};
use crate::{ApiError, Fluree};

/// How often a query waiting on the API looks at whether it was cancelled.
const CANCELLATION_CHECK: Duration = Duration::from_millis(100);

/// Everything needed to register an API graph source.
#[derive(Debug, Clone)]
pub struct ApiSourceCreateConfig {
    /// Graph source name (e.g. `"payee-api"`).
    pub name: String,
    /// Branch (defaults to `"main"`).
    pub branch: Option<String>,
    /// What every request's path is under.
    pub base_url: String,
    pub auth: AuthConfig,
    /// Sent with every request, such as an API key's header.
    pub headers: BTreeMap<String, ConfigValue>,
    /// The mapping documents, each with the name that messages use for it.
    pub mappings: Vec<(String, String)>,
    /// Sent with every request, and made from the caller's session, such as
    /// `"Authorization": "Bearer {session.accessToken}"` (see
    /// [`QueryExecutionOptions::with_session_values`](crate::QueryExecutionOptions::with_session_values)).
    pub session_headers: BTreeMap<String, String>,
    /// The ledger a mapping's `subject` shape is checked in. Required when a
    /// mapping has one.
    pub ledger: Option<String>,
    /// Optional model ledger (`name:branch`) whose default graph supplies the
    /// source's view policies and class/property hierarchy.
    pub model: Option<String>,
    /// Optional `default-allow` for governed requests that match no policy.
    pub default_allow: Option<bool>,
    /// Read the source under the policy of `ledger`, as a query of that ledger is
    /// read, in place of `model` and `default_allow`.
    pub ledger_policy: bool,
    pub limits: Limits,
}

impl ApiSourceCreateConfig {
    pub fn new(
        name: impl Into<String>,
        base_url: impl Into<String>,
        mapping: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            branch: None,
            base_url: base_url.into(),
            auth: AuthConfig::default(),
            headers: BTreeMap::new(),
            session_headers: BTreeMap::new(),
            mappings: vec![("mapping".into(), mapping.into())],
            ledger: None,
            model: None,
            default_allow: None,
            ledger_policy: false,
            limits: Limits::default(),
        }
    }

    pub fn effective_branch(&self) -> &str {
        self.branch.as_deref().unwrap_or("main")
    }

    pub fn graph_source_id(&self) -> String {
        format!("{}:{}", self.name, self.effective_branch())
    }

    fn validate(&self) -> crate::Result<Vec<ApiMapping>> {
        let refuse = |reason: String| Err(ApiError::Config(reason));
        if self.name.trim().is_empty() {
            return refuse("graph source name must not be empty".into());
        }
        if self.name.contains(':') {
            return refuse(format!(
                "graph source name '{}' may not contain ':'",
                self.name
            ));
        }
        if self.mappings.is_empty() {
            return refuse("an API source needs at least one mapping".into());
        }
        if self.ledger_policy {
            if self.ledger.is_none() {
                return refuse(
                    "to be read under its ledger's policy, the source must name the ledger".into(),
                );
            }
            if self.model.is_some() || self.default_allow.is_some() {
                return refuse(
                    "a source read under its ledger's policy takes neither a model nor a \
                     default-allow: the ledger's own config says both"
                        .into(),
                );
            }
        }
        let mappings = compile(&self.mappings).map_err(|e| ApiError::Config(e.to_string()))?;
        for mapping in &mappings {
            if matches!(mapping.subject(), SubjectRule::Shape(_)) && self.ledger.is_none() {
                return refuse(format!(
                    "mapping `{}` has a `subject` shape, so the source must name the ledger to \
                     check it in",
                    mapping.name()
                ));
            }
            let set_twice = mapping.header_names().find(|name| {
                self.headers
                    .keys()
                    .chain(self.session_headers.keys())
                    .any(|key| key.eq_ignore_ascii_case(name))
            });
            if let Some(name) = set_twice {
                return refuse(format!(
                    "the header `{name}` is set by the connection and by mapping `{}`; remove one",
                    mapping.name()
                ));
            }
        }
        Ok(mappings)
    }
}

/// The body of `POST /api/map`, which `fluree api map` builds too.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiMapRequest {
    pub name: String,
    pub branch: Option<String>,
    pub base_url: String,
    /// The stored config's shape, as in `{"type": "bearer", "token": …}`.
    pub auth: Option<serde_json::Value>,
    #[serde(default)]
    pub headers: BTreeMap<String, ConfigValue>,
    #[serde(default)]
    pub session_headers: BTreeMap<String, String>,
    /// Each mapping by name: the document itself, or its text in a string.
    /// Kept as it was sent, so a number in it keeps its own digits.
    pub mappings: BTreeMap<String, Box<serde_json::value::RawValue>>,
    pub ledger: Option<String>,
    pub model: Option<String>,
    pub default_allow: Option<bool>,
    #[serde(default)]
    pub ledger_policy: bool,
    /// As the stored config has them, such as `{"calls_per_query": 50}`.
    pub limits: Option<serde_json::Value>,
}

impl ApiMapRequest {
    /// The source it describes, its secrets checked against what the caller
    /// may name (`rules`).
    pub fn into_config(self, rules: &SecretRules) -> crate::Result<ApiSourceCreateConfig> {
        let auth = match self.auth {
            Some(auth) => super::surface::strict::<AuthConfig>("auth", auth)?,
            None => AuthConfig::None,
        };
        let limits = match self.limits {
            Some(limits) => super::surface::strict::<Limits>("limits", limits)?,
            None => Limits::default(),
        };
        rules.check_auth("auth", &auth)?;
        for (name, value) in &self.headers {
            rules.check_value(&format!("headers.{name}"), value, ValueClass::Secret)?;
        }
        let mut mappings = Vec::with_capacity(self.mappings.len());
        for (name, document) in self.mappings {
            let text = document.get();
            let text = match text.starts_with('"') {
                true => serde_json::from_str(text)
                    .map_err(|e| ApiError::Config(format!("mapping `{name}`: {e}")))?,
                false => text.to_owned(),
            };
            mappings.push((name, text));
        }
        Ok(ApiSourceCreateConfig {
            name: self.name,
            branch: self.branch,
            base_url: self.base_url,
            auth,
            headers: self.headers,
            session_headers: self.session_headers,
            mappings,
            ledger: self.ledger,
            model: self.model,
            default_allow: self.default_allow,
            ledger_policy: self.ledger_policy,
            limits,
        })
    }
}

/// What [`Fluree::create_api_graph_source`] reports back.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ApiSourceCreateResult {
    pub graph_source_id: String,
    pub base_url: String,
    pub mappings: Vec<StoredMapping>,
    pub triples_map_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ledger: Option<String>,
    /// Warnings about the `model` reference (policies a virtual source cannot
    /// evaluate). Empty when no model is set or nothing is amiss.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub model_warnings: Vec<String>,
}

fn compile(documents: &[(String, String)]) -> Result<Vec<ApiMapping>, HttpSourceError> {
    let mappings = documents
        .iter()
        .map(|(name, text)| ApiMapping::compile(name, text))
        .collect::<Result<Vec<_>, _>>()?;
    check_together(&mappings)?;
    Ok(mappings)
}

/// A source's mappings, compiled, and the one model they make together.
#[derive(Debug)]
pub(crate) struct ApiMappings {
    each: Vec<ApiMapping>,
    pub(crate) compiled: Arc<CompiledR2rmlMapping>,
    /// For each mapping, its nested kinds that can be a subject of one that
    /// checks its subjects (see [`Guard`]).
    guarded: Vec<HashSet<usize>>,
}

impl ApiMappings {
    fn new(each: Vec<ApiMapping>) -> Self {
        let maps = each.iter().flat_map(ApiMapping::triples_maps).cloned();
        let guarded = each.iter().map(|mapping| {
            let nested = mapping.kinds().iter().enumerate().skip(1);
            let guarded = nested.filter(|(_, kind)| {
                let mut subjects = each.iter().filter(|other| checks_subjects(other));
                subjects.any(|other| kind.iri.may_equal(&other.kinds()[0].iri))
            });
            guarded.map(|(place, _)| place).collect()
        });
        Self {
            guarded: guarded.collect(),
            compiled: Arc::new(CompiledR2rmlMapping::new(maps.collect())),
            each,
        }
    }

    /// The kinds of node that the answers of all of them hold.
    pub(crate) fn kinds(&self) -> Vec<NodeKind> {
        let mut kinds: Vec<NodeKind> = Vec::new();
        for mapping in &self.each {
            let before = kinds.len();
            kinds.extend(mapping.kinds().iter().cloned().map(|mut kind| {
                for (_, to) in &mut kind.edges {
                    let within = match to {
                        EdgeTo::Node { place, within } => {
                            *place += before;
                            within
                        }
                        EdgeTo::Reference { within, .. } => within,
                    };
                    within.iter_mut().for_each(|place| *place += before);
                }
                kind
            }));
        }
        kinds
    }
}

impl ApiMappings {
    /// The records that the source is asked about, by their place in [`Self::kinds`],
    /// each with the classes that tell them in a graph: that of the mapping's
    /// `subject`, which says whom it can be asked about, or where that names none,
    /// those of its node. An error for a mapping whose records no class tells.
    pub(crate) fn records(&self) -> std::result::Result<Vec<(usize, Vec<String>)>, String> {
        let mut records = Vec::with_capacity(self.each.len());
        let mut place = 0;
        for mapping in &self.each {
            let node = &mapping.kinds()[0];
            let refuse = |why: String| Err(format!("mapping `{}` {why}", mapping.name()));
            let classes =
                match mapping.subject() {
                    SubjectRule::Shape(shape) => {
                        if let Some(predicate) = shape.takes_one_value() {
                            return refuse(format!(
                            "asks in its `subject` for one value of <{predicate}>. A property is \
                             live for all of a class, and the others would lose their stored \
                             values. Give those it can be asked about a class of their own"
                        ));
                        }
                        match &*shape.types {
                            [] => node.classes.clone(),
                            [class] => vec![class.clone()],
                            _ => return refuse(
                                "names several classes in its `subject`. Name the one that only \
                                 those it can be asked about have"
                                    .into(),
                            ),
                        }
                    }
                    SubjectRule::Any => node.classes.clone(),
                };
            records.push((place, classes));
            place += mapping.kinds().len();
        }
        Ok(records)
    }
}

fn checks_subjects(mapping: &ApiMapping) -> bool {
    matches!(mapping.subject(), SubjectRule::Shape(_))
}

impl Fluree {
    /// The ledger whose policy the source `record` follows, at the version that
    /// governs it now: the head its nameservice record names. `None` for a source
    /// that follows none.
    pub(crate) async fn rules_ledger_of(
        &self,
        record: &GraphSourceRecord,
    ) -> crate::Result<Option<crate::view::ModelVersion>> {
        if record.source_type != GraphSourceType::Api {
            return Ok(None);
        }
        let config = ApiGsConfig::from_json(&record.config).map_err(connection_api_error)?;
        let Some(ledger) = config.ledger.filter(|_| config.ledger_policy) else {
            return Ok(None);
        };
        let id = LedgerId::parse(&ledger)?;
        let current = self.nameservice().lookup(&id).await;
        let current = current.map_err(|e| ApiError::internal(e.to_string()))?;
        let Some(current) = current.filter(|record| !record.retracted) else {
            return Err(ApiError::Config(format!(
                "graph source '{}' is read under the policy of ledger '{ledger}', which does not \
                 exist",
                record.graph_source_id
            )));
        };
        if let Some(instance) = current.instance() {
            super::source_instance::check_registered_instance(
                record,
                "is read under the policy of",
                &ledger,
                config.ledger_instance.as_deref(),
                &instance,
            )?;
        }
        let head = crate::cross_ledger::ModelHead {
            t: current.commit_t,
            commit_id: current.commit_head_id,
        };
        Ok(Some((current.ledger_id, head)))
    }

    /// Register an API graph source: check its mappings, store them in CAS and
    /// publish the record. No request is made, as there is no subject to ask
    /// about.
    pub async fn create_api_graph_source(
        &self,
        config: ApiSourceCreateConfig,
    ) -> crate::Result<ApiSourceCreateResult> {
        let graph_source_id = config.graph_source_id();
        info!(graph_source_id = %graph_source_id, "Creating API graph source");
        let mappings = config.validate()?;
        let mut stored = ApiGsConfig {
            auth: config.auth.clone(),
            headers: config.headers.clone(),
            session_headers: config.session_headers.clone(),
            default_allow: config.default_allow,
            ledger_policy: config.ledger_policy,
            limits: config.limits.clone(),
            ..ApiGsConfig::new(config.base_url.clone())
        };
        stored.validate().map_err(connection_api_error)?;
        stored
            .auth
            .validate_static()
            .map_err(|e| ApiError::Config(e.to_string()))?;

        let (model_instance, mut model_warnings) =
            self.validate_source_model(config.model.as_deref()).await?;
        stored.model.clone_from(&config.model);
        stored.model_instance = model_instance;
        if let Some(ledger) = &config.ledger {
            stored.ledger_instance = self.subject_ledger_instance(ledger).await?;
            stored.ledger = Some(LedgerId::parse(ledger)?.to_string());
        }

        let compiled = ApiMappings::new(mappings).compiled;
        if config.model.is_some() {
            model_warnings.extend(fluree_db_query::r2rml::class_overlap_warnings(&compiled));
        }
        let store = self.graph_source_store(&graph_source_id)?;
        for (name, text) in &config.mappings {
            let cid = store
                .put(ContentKind::GraphSourceMapping, text.as_bytes())
                .await
                .map_err(|e| ApiError::Config(format!("Failed to store mapping `{name}`: {e}")))?;
            stored.mappings.push(StoredMapping {
                name: name.clone(),
                source: cid.to_string(),
            });
        }
        let json = stored.to_json().map_err(connection_api_error)?;
        self.publisher()?
            .publish_graph_source(
                &config.name,
                config.effective_branch(),
                GraphSourceType::Api,
                &json,
                &[],
            )
            .await?;
        info!(graph_source_id = %graph_source_id, "Created API graph source");
        Ok(ApiSourceCreateResult {
            graph_source_id,
            base_url: stored.base_url,
            mappings: stored.mappings,
            triples_map_count: compiled.triples_maps.len(),
            ledger: stored.ledger,
            model_warnings,
        })
    }

    /// The instance of the ledger subjects are to be checked in, which must
    /// exist and hold its own data.
    async fn subject_ledger_instance(&self, ledger: &str) -> crate::Result<Option<String>> {
        let id = LedgerId::parse(ledger)?;
        let ns = self.nameservice();
        let internal =
            |e: fluree_db_nameservice::NameServiceError| ApiError::internal(e.to_string());
        if ns
            .lookup_graph_source(&id)
            .await
            .map_err(internal)?
            .is_some()
        {
            return Err(ApiError::Config(format!(
                "ledger '{ledger}' is a graph source; a `subject` shape is checked in a ledger"
            )));
        }
        match ns.lookup(&id).await.map_err(internal)? {
            Some(record) if !record.retracted => Ok(record.instance().map(|i| i.to_string())),
            _ => Err(ApiError::Config(format!(
                "ledger '{ledger}', which `subject` shapes are checked in, does not exist"
            ))),
        }
    }
}

/// Who a query runs for: how its view of the source was governed, and what the
/// host gave of their session.
pub(crate) struct SourceCaller {
    governance: Option<ViewGovernance>,
    /// The source's ledger under the caller's policy, where the source is read
    /// under the same.
    ledger: Option<Arc<GraphDb>>,
    /// The ledger that the source is attached to a graph of, the same way.
    attached: Option<Arc<GraphDb>>,
    /// By the name that a placeholder writes, `session.` included.
    session: Values,
}

/// Who each source of a query is read for, as its views say.
#[derive(Default)]
pub(crate) struct Callers<'v> {
    named: HashMap<&'v str, &'v GraphDb>,
    attached: HashMap<&'v str, Arc<GraphDb>>,
}

impl<'v> Callers<'v> {
    /// The query names the source `id`, and reads it as `view`.
    pub(crate) fn named(&mut self, id: &'v str, view: &'v GraphDb) -> QueryResult<()> {
        match self.named.insert(id, view) {
            Some(prior) => alike(id, prior, view),
            None => Ok(()),
        }
    }

    /// The query reads a graph with these sources attached.
    pub(crate) fn attached(&mut self, attached: Option<&'v Arc<Attached>>) -> QueryResult<()> {
        let Some(attached) = attached else {
            return Ok(());
        };
        let Some(reader) = attached.reader.clone() else {
            return Ok(());
        };
        let reader = reader.downcast::<GraphDb>().map_err(|_| {
            QueryError::Internal("the reader of a graph with sources attached is no view".into())
        })?;
        let asked = attached.sources.iter();
        for source in asked.filter(|source| source.refuses.is_none()) {
            let prior = self
                .attached
                .insert(&source.graph_source_id, Arc::clone(&reader));
            if let Some(prior) = prior {
                alike(&source.graph_source_id, &prior, &reader)?;
            }
        }
        Ok(())
    }

    pub(crate) fn tell(
        self,
        provider: &dyn R2rmlTableProvider,
        given: Option<&Arc<crate::query::SessionValues>>,
    ) {
        if self.named.is_empty() && self.attached.is_empty() {
            return;
        }
        let mut session = Values::default();
        for (name, value) in given.iter().flat_map(|given| &given.0) {
            session.insert(format!("session.{name}"), value);
        }
        let ids: HashSet<&str> = self
            .named
            .keys()
            .chain(self.attached.keys())
            .copied()
            .collect();
        for id in ids {
            let view = self.named.get(id);
            let caller = SourceCaller {
                governance: view.and_then(|view| view.governance().cloned()),
                ledger: view.and_then(|view| view.rules_view.clone()),
                attached: self.attached.get(id).cloned(),
                session: session.clone(),
            };
            provider.set_caller(id, Arc::new(caller));
        }
    }
}

/// Refuse a source read as two views that do not agree on who may see what: which
/// of them would decide the subjects that may be looked up?
fn alike(id: &str, one: &GraphDb, other: &GraphDb) -> QueryResult<()> {
    let digest = |view: &GraphDb| view.governance().map(ViewGovernance::digest);
    if digest(one) != digest(other) {
        return Err(QueryError::InvalidQuery(format!(
            "graph source '{id}' is read under two different policies in one query"
        )));
    }
    Ok(())
}

/// What one query asked API sources, and was told.
#[derive(Default)]
pub(crate) struct ApiSession {
    callers: Mutex<HashMap<String, Arc<SourceCaller>>>,
    /// The ledger each source checks subjects in, as this query's caller sees
    /// it. One view for the query, so a subject is not allowed in one block
    /// and refused in another. By source, and the graph it is attached to.
    views: tokio::sync::Mutex<HashMap<(String, Option<GraphId>), GraphDb>>,
    /// By source and request.
    answers: Mutex<HashMap<(String, RequestIdentity), OneAnswer>>,
    /// By source.
    spent: Mutex<HashMap<String, Spent>>,
}

/// The answer to a request, once one of those who need it has asked.
type OneAnswer = Arc<tokio::sync::OnceCell<Answer>>;

#[derive(Default)]
struct Spent {
    calls: usize,
    kept: MemoryCharge,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl ApiSession {
    pub(crate) fn set_caller(&self, source: String, caller: Arc<dyn Any + Send + Sync>) {
        if let Ok(caller) = caller.downcast::<SourceCaller>() {
            lock(&self.callers).insert(source, caller);
        }
    }

    /// What the host gave of the caller's session.
    fn values(&self, source: &str) -> Values {
        let callers = lock(&self.callers);
        let caller = callers.get(source);
        caller.map_or_else(Values::default, |caller| caller.session.clone())
    }
}

/// One API source, as its record describes it.
#[derive(Debug)]
pub(crate) struct ApiSource {
    id: String,
    record: GraphSourceRecord,
    config: ApiGsConfig,
    pub(crate) mappings: Arc<ApiMappings>,
}

/// A subject that a mapping's request could be made for.
#[derive(Clone)]
struct Candidate<'a> {
    /// Its place among the source's mappings.
    place: usize,
    mapping: &'a ApiMapping,
    /// What the request is about: the node read, or the one around it.
    subject: Arc<str>,
    /// The read it is for, by place.
    read: usize,
    /// The inputs known so far.
    values: Values,
    predicates: Vec<Arc<str>>,
}

/// One request, and the subjects it is made for: a list can hold many.
struct Ask<'a> {
    place: usize,
    mapping: &'a ApiMapping,
    /// Its inputs, but for those made for each call.
    values: Values,
    /// Each with the reads it is for.
    subjects: BTreeMap<Arc<str>, Vec<usize>>,
    predicates: Vec<Arc<str>>,
}

impl Ask<'_> {
    fn predicates(&self) -> Vec<&str> {
        self.predicates.iter().map(|p| &**p).collect()
    }
}

/// What was read of one response.
struct Heard<'a> {
    ask: &'a Ask<'a>,
    json: Json,
    /// The part of the answer that each subject is in.
    subjects: HashMap<&'a str, usize>,
    /// For each part, the reads it is for.
    reads: Vec<Vec<usize>>,
    parts: Vec<Vec<Table>>,
    /// The nested nodes read that need a check of their own.
    met: HashSet<String>,
}

impl<'a> Heard<'a> {
    /// Nothing of `json` read yet. What it says of a node inside one subject it
    /// does not say of the same node inside another, so where a node can be in
    /// several, each subject is a part of its own.
    fn of(ask: &'a Ask<'a>, json: Json) -> Self {
        let apart = ask.mapping.shares_nodes(&ask.predicates());
        let mut subjects = HashMap::new();
        let mut reads: Vec<Vec<usize>> = Vec::new();
        for (subject, theirs) in &ask.subjects {
            if apart || reads.is_empty() {
                reads.push(Vec::new());
            }
            let place = reads.len() - 1;
            reads[place].extend(theirs);
            subjects.insert(&**subject, place);
        }
        Self {
            ask,
            json,
            subjects,
            reads,
            parts: Vec::new(),
            met: HashSet::new(),
        }
    }
}

impl ApiSource {
    pub(crate) async fn open(fluree: &Fluree, record: GraphSourceRecord) -> QueryResult<Self> {
        let id = record.graph_source_id.to_string();
        let config = ApiGsConfig::from_json(&record.config).map_err(|e| {
            QueryError::Internal(format!(
                "graph source '{id}' has a config that cannot be read: {e}"
            ))
        })?;
        let cache = fluree.r2rml_cache();
        // Content ids name what they hold, so they key it alone.
        let key: String = config
            .mappings
            .iter()
            .map(|m| format!("{}\u{1f}{}\u{1e}", m.name, m.source))
            .collect();
        let mappings = match cache.api_mappings(&key) {
            Some(mappings) => mappings,
            None => {
                let mappings = Arc::new(load(fluree, &id, &config).await?);
                cache.put_api_mappings(key, Arc::clone(&mappings));
                mappings
            }
        };
        Ok(Self {
            id,
            record,
            config,
            mappings,
        })
    }

    /// Why `mapping` cannot be asked with these values of a session.
    fn refusal(&self, mapping: &ApiMapping, session: &Values) -> Option<String> {
        let mut needed = match self.config.session_inputs() {
            Ok(names) => names,
            Err(e) => return Some(format!("cannot be asked: {e}")),
        };
        let inputs = mapping.inputs().iter();
        let of_session = inputs.filter(|input| input.source == InputSource::Session);
        needed.extend(of_session.map(|input| input.name.clone()));
        if let Some(missing) = needed.iter().find(|name| session.is_blank(name)) {
            return Some(format!(
                "needs `{missing}` of the caller's session, and whoever runs the query gave no \
                 value for it"
            ));
        }
        // Not a subject's fault, which would only leave the subject out.
        mapping.is_misdirected(session).then(|| {
            "cannot use a value of the caller's session, which would ask for something else".into()
        })
    }

    pub(crate) fn describe(&self, session: &ApiSession) -> LookupDescription {
        let ledger = self.config.ledger.as_deref().unwrap_or("its ledger");
        let session = session.values(&self.id);
        LookupDescription {
            refused: self
                .mappings
                .each
                .iter()
                .filter_map(|mapping| {
                    Some(LookupRefused {
                        why: self.refusal(mapping, &session)?,
                        predicates: mapping.predicates().into_iter().map(Arc::from).collect(),
                    })
                })
                .collect(),
            mapping: Arc::clone(&self.mappings.compiled),
            kinds: self.mappings.kinds(),
            requests: self
                .mappings
                .each
                .iter()
                .map(|mapping| LookupRequest {
                    request: mapping.describe_request(),
                    subject: mapping.subject_template(),
                    check: match mapping.subject() {
                        SubjectRule::Any => None,
                        SubjectRule::Shape(shape) => {
                            Some(format!("{} in {ledger}", describe_shape(shape)))
                        }
                    },
                })
                .collect(),
        }
    }

    /// What the API holds of `reads`, as rows of the mappings' tables.
    pub(crate) async fn lookup(
        &self,
        fluree: &Fluree,
        session: &ApiSession,
        graph: Option<GraphId>,
        reads: Vec<LookupRead>,
        memory: &QueryCancellation,
    ) -> QueryResult<Vec<LookupAnswer>> {
        let (mut candidates, not_made) = self.candidates(&reads)?;
        let given = session.values(&self.id);
        for candidate in &mut candidates {
            // Refused before the query ran, if it was planned as one is.
            if let Some(why) = self.refusal(candidate.mapping, &given) {
                let why = format!("graph source '{}' {why}", self.id);
                return Err(QueryError::InvalidQuery(why));
            }
            candidate.values.extend(&given);
        }
        let subjects_of = |candidates: &[Candidate<'_>]| {
            let subjects = candidates.iter().map(|c| c.read);
            subjects.collect::<HashSet<_>>().len()
        };
        let made = subjects_of(&candidates);
        let allowed = self.allowed(fluree, session, graph, candidates).await?;
        // A lookup that comes back empty looks the same as an API with no answer.
        // An IRI no mapping makes is `not_made`; one that does not match a
        // mapping's `subject` is `not_allowed`.
        tracing::debug!(
            graph_source_id = %self.id,
            subjects = reads.len(),
            not_made,
            not_allowed = made - subjects_of(&allowed),
            "api subjects"
        );
        let asks = asks_of(allowed);
        if asks.is_empty() {
            return Ok(Vec::new());
        }
        let answers = self.answers(fluree, session, &asks, memory).await?;
        let mut heard = Vec::new();
        for (ask, answer) in asks.iter().zip(answers) {
            let Answer::Body(text) = answer else { continue };
            // Without the parser's own words, which can quote the response.
            let json = Json::parse(&text).map_err(|_| {
                let why = "the response is not valid JSON, or an object in it names a member twice";
                self.response_error(ask.mapping, &why)
            })?;
            let mut one = Heard::of(ask, json);
            self.read(&mut one, &HashSet::new())?;
            heard.push(one);
        }
        let met: HashSet<&String> = heard.iter().flat_map(|one| &one.met).collect();
        let hidden = self.hidden(fluree, session, graph, met).await?;
        for one in &mut heard {
            if !one.met.is_disjoint(&hidden) {
                self.read(one, &hidden)?;
            }
        }
        let answers = heard.into_iter().flat_map(|one| {
            let parts = one.reads.into_iter().zip(one.parts);
            parts.map(|(reads, tables)| {
                let tables = tables.into_iter().filter(|table| !table.rows.is_empty());
                LookupAnswer {
                    reads,
                    tables: tables.map(|t| (t.name.clone(), t.to_batch())).collect(),
                }
            })
        });
        Ok(answers.collect())
    }

    /// Read what `heard` holds, without the nested nodes that are `hidden`.
    fn read(&self, heard: &mut Heard<'_>, hidden: &HashSet<String>) -> QueryResult<()> {
        let ask = heard.ask;
        let mut guard = Guard {
            kinds: self.mappings.guarded[ask.place].clone(),
            hidden: hidden.clone(),
            met: HashSet::new(),
        };
        heard.parts = ask
            .mapping
            .read_answer(
                &heard.json,
                &ask.values,
                &ask.predicates(),
                &heard.subjects,
                &mut guard,
            )
            .map_err(|e| self.response_error(ask.mapping, &e))?;
        heard.met = guard.met;
        Ok(())
    }

    /// Those of `nodes`, which came inside answers about others, that the caller
    /// could not ask about: a mapping makes such a subject, and it does not match
    /// the mapping's shape.
    async fn hidden(
        &self,
        fluree: &Fluree,
        session: &ApiSession,
        graph: Option<GraphId>,
        nodes: HashSet<&String>,
    ) -> QueryResult<HashSet<String>> {
        let mut hidden = HashSet::new();
        for mapping in &self.mappings.each {
            let SubjectRule::Shape(shape) = mapping.subject() else {
                continue;
            };
            let subjects = &mapping.kinds()[0].iri;
            let could_be = |iri: &str| subjects.may_equal(&IriForm::OneOf(vec![iri.to_owned()]));
            let nodes: Vec<&str> = nodes
                .iter()
                .map(|iri| iri.as_str())
                .filter(|iri| could_be(iri))
                .collect();
            if nodes.is_empty() {
                continue;
            }
            let matching = self
                .matching(fluree, session, graph, shape, &[], &nodes)
                .await?;
            let matching: HashSet<usize> = matching.into_iter().map(|(place, _)| place).collect();
            let missing = nodes
                .iter()
                .enumerate()
                .filter(|(i, _)| !matching.contains(i));
            hidden.extend(missing.map(|(_, iri)| (*iri).to_owned()));
        }
        Ok(hidden)
    }

    /// What to ask about each subject read: a request of each mapping that supplies
    /// something of it, with the inputs that the subject's IRI holds. None for an
    /// IRI no mapping makes: how many subjects are only such is counted. One that
    /// can only be a node inside an answer about another is an error, since what
    /// the source says of it is not nothing.
    fn candidates(&self, reads: &[LookupRead]) -> QueryResult<(Vec<Candidate<'_>>, usize)> {
        let mut candidates = Vec::new();
        let mut not_made = 0;
        for (read_at, read) in reads.iter().enumerate() {
            let before = candidates.len();
            let wanted: Vec<&str> = read.predicates.iter().map(|p| &**p).collect();
            let mut supplied_any = false;
            let mut only_within = false;
            for (place, mapping) in self.mappings.each.iter().enumerate() {
                only_within |= mapping.holds_only_within(&read.subject, &wanted);
                let supplied = mapping.predicates();
                let of_mapping = |p: &&Arc<str>| supplied.contains(&&***p);
                supplied_any |= read.predicates.iter().any(|p| of_mapping(&p));
                let predicates = read.predicates.iter().chain(&read.nested);
                let predicates: Vec<Arc<str>> = predicates.filter(of_mapping).cloned().collect();
                for (subject, values) in mapping.asks_for(&read.subject, &wanted) {
                    candidates.push(Candidate {
                        place,
                        mapping,
                        subject: subject.into(),
                        read: read_at,
                        values,
                        predicates: predicates.clone(),
                    });
                }
            }
            if candidates.len() == before {
                if only_within {
                    return Err(QueryError::InvalidQuery(format!(
                        "graph source '{}' describes a subject that the query asks about only \
                         inside its answer about another. Lead to it from that one in the same \
                         GRAPH block",
                        self.id
                    )));
                }
                not_made += usize::from(supplied_any);
            }
        }
        Ok((candidates, not_made))
    }

    /// Those of `candidates` whose subject the caller may ask about, with the
    /// inputs that the subject's match in the ledger gives. Each way it matches
    /// is one set of inputs, and so a request of its own.
    async fn allowed<'a>(
        &self,
        fluree: &Fluree,
        session: &ApiSession,
        graph: Option<GraphId>,
        candidates: Vec<Candidate<'a>>,
    ) -> QueryResult<Vec<Candidate<'a>>> {
        let mut allowed = Vec::with_capacity(candidates.len());
        let mut shaped: Vec<(&SubjectRule, Vec<Candidate<'a>>)> = Vec::new();
        for candidate in candidates {
            let rule = candidate.mapping.subject();
            match rule {
                SubjectRule::Any => allowed.push(candidate),
                SubjectRule::Shape(_) => match shaped.iter_mut().find(|(r, _)| *r == rule) {
                    Some((_, candidates)) => candidates.push(candidate),
                    None => shaped.push((rule, vec![candidate])),
                },
            }
        }
        for (rule, candidates) in shaped {
            let SubjectRule::Shape(shape) = rule else {
                continue;
            };
            let subjects: Vec<&str> = candidates.iter().map(|c| &*c.subject).collect();
            let inputs = rule.inputs();
            for (place, found) in self
                .matching(fluree, session, graph, shape, &inputs, &subjects)
                .await?
            {
                let Some(candidate) = candidates.get(place) else {
                    continue;
                };
                let mut values = candidate.values.clone();
                for (name, value) in inputs.iter().zip(found) {
                    values.insert(*name, value);
                }
                // An empty branch would ask for the account at any branch.
                if !candidate.mapping.is_misdirected(&values) {
                    allowed.push(Candidate {
                        values,
                        ..candidate.clone()
                    });
                }
            }
        }
        Ok(allowed)
    }

    /// Each way that one of `subjects` matches `shape` in the source's ledger
    /// now, as the query's caller sees it: the subject's place, and the values
    /// of `inputs`.
    async fn matching(
        &self,
        fluree: &Fluree,
        session: &ApiSession,
        graph: Option<GraphId>,
        shape: &Shape,
        inputs: &[&str],
        subjects: &[&str],
    ) -> QueryResult<Vec<(usize, Vec<String>)>> {
        let view = self.subject_view(fluree, session, graph).await?;
        let rows: Vec<serde_json::Value> = subjects
            .iter()
            .enumerate()
            .map(|(i, iri)| serde_json::json!([{ "@id": iri }, i]))
            .collect();
        let mut names = 0;
        let mut pattern = shape_pattern(shape, &mut names);
        pattern["@id"] = "?subject".into();
        let selected: Vec<String> = std::iter::once("?place".into())
            .chain(inputs.iter().map(|name| input_variable(name)))
            .collect();
        let query = serde_json::json!({
            "selectDistinct": selected,
            "where": [["values", [["?subject", "?place"], rows]], pattern],
            // Every IRI here is whole, whatever its scheme looks like.
            "opts": { "strictCompactIri": false },
        });
        let refuse = |why: String| {
            QueryError::Internal(format!(
                "graph source '{}': checking which subjects may be looked up failed: {why}",
                self.id
            ))
        };
        // Its values are text, a number's too, and it tells an IRI from a string.
        let found = view
            .query(fluree)
            .jsonld(&query)
            .format(FormatterConfig::sparql_json());
        let found = Box::pin(found.execute_formatted())
            .await
            .map_err(|e| refuse(e.to_string()))?;
        let rows = found["results"]["bindings"].as_array();
        rows.into_iter()
            .flatten()
            .map(|row| {
                let text = |variable: &str| {
                    let value = row[variable.trim_start_matches('?')]["value"].as_str();
                    value.ok_or_else(|| refuse(format!("its answer has no {variable}")))
                };
                let place = text("?place")?
                    .parse()
                    .map_err(|_| refuse("its answer has no place in it".into()))?;
                let values = selected[1..].iter().map(|v| Ok(text(v)?.to_owned()));
                Ok((place, values.collect::<QueryResult<_>>()?))
            })
            .collect()
    }

    /// The graph that the source's subjects are checked in, under the caller's own
    /// policy: the head of its ledger, or the `graph` it is attached to, as the
    /// query reads it. Refused when the query's caller was never given: the check
    /// would otherwise see what the caller cannot.
    ///
    /// It holds what is stored, also of a property that is live: a subject has to be
    /// known before anything is asked about it.
    async fn subject_view(
        &self,
        fluree: &Fluree,
        session: &ApiSession,
        graph: Option<GraphId>,
    ) -> QueryResult<GraphDb> {
        let key = (self.id.clone(), graph);
        let mut views = session.views.lock().await;
        if let Some(view) = views.get(&key) {
            return Ok(view.clone());
        }
        let refuse = |why: String| {
            QueryError::Internal(format!(
                "graph source '{}' cannot check which subjects may be looked up: {why}",
                self.id
            ))
        };
        let caller = lock(&session.callers).get(&self.id).cloned();
        let caller = caller.ok_or_else(|| refuse("the query names no caller".into()))?;
        let read = match graph {
            Some(graph) => {
                let ledger = caller.attached.as_ref();
                let ledger = ledger.ok_or_else(|| refuse("no graph has it attached".into()))?;
                let view = Box::pin(fluree.ledger_graph_view(ledger, graph)).await;
                Some(view.map_err(|e| refuse(e.to_string()))?)
            }
            // Checked and read already, for its policy.
            None => caller.ledger.as_deref().cloned(),
        };
        if let Some(view) = read {
            views.insert(key, view.clone());
            return Ok(view);
        }
        let ledger = self
            .config
            .ledger
            .as_deref()
            .ok_or_else(|| refuse("it names no ledger".into()))?;
        let id = LedgerId::parse(ledger).map_err(|e| refuse(e.to_string()))?;
        let current = fluree
            .nameservice()
            .lookup(&id)
            .await
            .map_err(|e| QueryError::Nameservice(e.to_string()))?
            .filter(|record| !record.retracted)
            .ok_or_else(|| refuse(format!("ledger '{ledger}' does not exist")))?;
        if let Some(instance) = current.instance() {
            super::source_instance::check_registered_instance(
                &self.record,
                "checks its subjects in",
                ledger,
                self.config.ledger_instance.as_deref(),
                &instance,
            )
            .map_err(|e| match e {
                ApiError::GraphSourceSuspended(why) => QueryError::GraphSourceSuspended(why),
                e => refuse(e.to_string()),
            })?;
        }
        let governed = async {
            let view = fluree.db(&id).await?.reading_stored();
            match &caller.governance {
                Some(governance) => fluree.wrap_policy_as(view, governance).await,
                None => fluree.wrap_policy_defaults(view).await,
            }
        };
        let view = Box::pin(governed).await.map_err(|e| match e {
            ApiError::Query(e) => e,
            e => refuse(e.to_string()),
        })?;
        views.insert(key, view.clone());
        Ok(view)
    }

    /// The answer to each of `asks`, in their order. One request is made for
    /// each that this query has not made before.
    async fn answers(
        &self,
        fluree: &Fluree,
        session: &ApiSession,
        asks: &[Ask<'_>],
        memory: &QueryCancellation,
    ) -> QueryResult<Vec<Answer>> {
        let cells = {
            let mut answers = lock(&session.answers);
            let mut cells = Vec::with_capacity(asks.len());
            for ask in asks {
                let identity = ask
                    .mapping
                    .request_identity(&ask.values)
                    .map_err(|e| self.error(ConnectionError::Source(e)))?;
                let cell = answers.entry((self.id.clone(), identity)).or_default();
                cells.push(Arc::clone(cell));
            }
            cells
        };
        let mut unmade: Vec<usize> = Vec::new();
        for (i, cell) in cells.iter().enumerate() {
            let is_first = !unmade.iter().any(|&j| Arc::ptr_eq(&cells[j], cell));
            if is_first && cell.get().is_none() {
                unmade.push(i);
            }
        }
        self.spend_calls(session, unmade.len(), memory)?;
        if !unmade.is_empty() {
            let client = self.client(fluree).await?;
            let made = cells.len() - unmade.len();
            tracing::debug!(
                graph_source_id = %self.id,
                calls = unmade.len(),
                reused = made,
                "api lookup"
            );
            let calls = unmade.into_iter().map(|i| {
                let (ask, cell, client) = (&asks[i], &cells[i], &client);
                async move {
                    cell.get_or_try_init(|| self.call(session, client, ask))
                        .await
                        .map(|_| ())
                }
            });
            let mut calls = futures::stream::iter(calls)
                .buffer_unordered(self.config.limits.in_flight_per_query);
            loop {
                match tokio::time::timeout(CANCELLATION_CHECK, calls.next()).await {
                    Ok(None) => break,
                    Ok(Some(done)) => done?,
                    Err(_) => {}
                }
                checkpoint_handle(memory)?;
            }
        }
        cells
            .iter()
            .map(|cell| {
                cell.get()
                    .cloned()
                    .ok_or_else(|| QueryError::Internal("an API call has no answer".into()))
            })
            .collect()
    }

    /// Count `more` requests against the query's limit, before any is made.
    fn spend_calls(
        &self,
        session: &ApiSession,
        more: usize,
        memory: &QueryCancellation,
    ) -> QueryResult<()> {
        let mut spent = lock(&session.spent);
        let spent = spent.entry(self.id.clone()).or_insert_with(|| Spent {
            calls: 0,
            kept: MemoryCharge::new(memory),
        });
        let (limit, total) = (self.config.limits.calls_per_query, spent.calls + more);
        if total > limit {
            return Err(QueryError::ResourceLimit(format!(
                "graph source '{}': the query needs at least {total} requests, over the \
                 `calls_per_query` limit of {limit}. Narrow the subjects it looks up, such as \
                 with a sub-SELECT that has a LIMIT",
                self.id
            )));
        }
        spent.calls = total;
        Ok(())
    }

    async fn call(
        &self,
        session: &ApiSession,
        client: &ApiClient,
        ask: &Ask<'_>,
    ) -> QueryResult<Answer> {
        let mut values = ask.values.clone();
        for (name, value) in Values::generated() {
            values.insert(name, value);
        }
        let request = ask
            .mapping
            .render_request(&values)
            .map_err(|e| self.error(ConnectionError::Source(e)))?;
        let answer = client
            .send(
                &request,
                &ask.mapping.describe_request(),
                ask.mapping.is_repeatable(),
                &session.values(&self.id),
            )
            .await
            .map_err(|e| self.error(e))?;
        if let Answer::Body(body) = &answer {
            let mut spent = lock(&session.spent);
            if let Some(spent) = spent.get_mut(&self.id) {
                spent.kept.record(body.len());
                let limit = self.config.limits.kept_bytes;
                if spent.kept.bytes() > limit {
                    return Err(QueryError::ResourceLimit(format!(
                        "graph source '{}': the responses the query keeps are over the \
                         `kept_bytes` limit of {limit}",
                        self.id
                    )));
                }
            }
        }
        Ok(answer)
    }

    /// The process's client for this connection. Its key is a fingerprint of
    /// the config as stored, so a rotated secret does not re-key it; the
    /// cache's time to live bounds how long the old one is used.
    async fn client(&self, fluree: &Fluree) -> QueryResult<Arc<ApiClient>> {
        let identity = fluree.identity_context();
        let key = super::r2rml::catalog_client_cache_key(&self.id, &self.record.config, identity);
        let cache: &R2rmlCache = fluree.r2rml_cache();
        if let Some(client) = cache.api_client(&key) {
            return Ok(client);
        }
        let build = async {
            let config = self
                .config
                .hydrate(identity.secret_resolver.as_ref())
                .await?;
            let auth = config.auth.create_provider_arc(identity)?;
            ApiClient::new(&config, auth)
        };
        let client = Arc::new(build.await.map_err(|e| self.error(e))?);
        cache.put_api_client(key, Arc::clone(&client));
        Ok(client)
    }

    /// A refusal of every read but a lookup.
    pub(crate) fn no_scan(&self) -> QueryError {
        QueryError::InvalidQuery(format!(
            "graph source '{}' answers only about subjects a query has already found; it cannot be \
             read as a whole",
            self.id
        ))
    }

    fn error(&self, e: ConnectionError) -> QueryError {
        let message = format!("graph source '{}': {e}", self.id);
        match e {
            ConnectionError::Identity(refusal) => {
                super::iceberg_catalog::identity_query_error(refusal)
                    .unwrap_or(QueryError::Internal(message))
            }
            ConnectionError::Call { .. } | ConnectionError::Auth => {
                QueryError::GraphSourceCall(message)
            }
            ConnectionError::Source(_) => QueryError::InvalidQuery(message),
            ConnectionError::Config(_) => QueryError::Internal(message),
        }
    }

    /// A response that does not fit the mapping.
    fn response_error(&self, mapping: &ApiMapping, e: &dyn std::fmt::Display) -> QueryError {
        QueryError::GraphSourceCall(format!(
            "graph source '{}', mapping `{}`: {e}",
            self.id,
            mapping.name()
        ))
    }
}

async fn load(fluree: &Fluree, id: &str, config: &ApiGsConfig) -> QueryResult<ApiMappings> {
    let fail = |name: &str, why: String| {
        QueryError::Internal(format!("graph source '{id}': mapping `{name}`: {why}"))
    };
    let store = fluree
        .graph_source_store(id)
        .map_err(|e| QueryError::Internal(e.to_string()))?;
    let mut documents = Vec::with_capacity(config.mappings.len());
    for StoredMapping { name, source } in &config.mappings {
        let cid = source
            .parse::<fluree_db_core::ContentId>()
            .map_err(|e| fail(name, format!("its reference cannot be read: {e}")))?;
        let bytes = store
            .get(&cid)
            .await
            .map_err(|e| fail(name, format!("could not be loaded: {e}")))?;
        let text =
            String::from_utf8(bytes.into_vec()).map_err(|_| fail(name, "is not UTF-8".into()))?;
        documents.push((name.clone(), text));
    }
    compile(&documents)
        .map(ApiMappings::new)
        .map_err(|e| QueryError::Internal(format!("graph source '{id}': {e}")))
}

/// The requests to make for `candidates`: one for all that share a mapping and
/// its inputs.
fn asks_of(candidates: Vec<Candidate<'_>>) -> Vec<Ask<'_>> {
    let mut asks: Vec<Ask<'_>> = Vec::new();
    let mut places: HashMap<(&str, Values), usize> = HashMap::new();
    for candidate in candidates {
        let key = (candidate.mapping.name(), candidate.values.clone());
        let place = *places.entry(key).or_insert_with(|| {
            asks.push(Ask {
                place: candidate.place,
                mapping: candidate.mapping,
                values: candidate.values,
                subjects: BTreeMap::new(),
                predicates: Vec::new(),
            });
            asks.len() - 1
        });
        let ask = &mut asks[place];
        ask.subjects
            .entry(candidate.subject)
            .or_default()
            .push(candidate.read);
        for predicate in candidate.predicates {
            if !ask.predicates.contains(&predicate) {
                ask.predicates.push(predicate);
            }
        }
    }
    asks
}

/// The query variable of the input `name`, which none of [`shape_pattern`]'s own
/// can be.
fn input_variable(name: &str) -> String {
    format!("?in_{name}")
}

/// `shape` as a JSON-LD query pattern, its inputs as variables.
fn shape_pattern(shape: &Shape, names: &mut usize) -> serde_json::Value {
    let mut node = serde_json::Map::new();
    if !shape.types.is_empty() {
        node.insert("@type".into(), shape.types.clone().into());
    }
    for (predicate, value) in &shape.properties {
        let value = match value {
            ShapeValue::Input(name) => input_variable(name).into(),
            ShapeValue::Term(Term::Iri(iri)) => serde_json::json!({ "@id": iri }),
            ShapeValue::Term(Term::Literal {
                value,
                datatype,
                language,
            }) => {
                let mut literal = serde_json::json!({ "@value": value });
                if let Some(language) = language {
                    literal["@language"] = language.clone().into();
                } else if let Some(datatype) = datatype {
                    literal["@type"] = datatype.clone().into();
                }
                literal
            }
            ShapeValue::Shape(inner) => {
                *names += 1;
                let id = format!("?node{names}");
                let mut inner = shape_pattern(inner, names);
                inner["@id"] = id.into();
                inner
            }
        };
        node.insert(predicate.clone(), value);
    }
    node.into()
}

/// What a shape asks of a subject, by the names of its classes and properties.
fn describe_shape(shape: &Shape) -> String {
    let types = shape.types.iter().map(|class| format!("a <{class}>"));
    let properties = shape
        .properties
        .iter()
        .map(|(predicate, _)| format!("<{predicate}>"));
    types.chain(properties).collect::<Vec<_>>().join(", ")
}

fn connection_api_error(e: ConnectionError) -> ApiError {
    ApiError::Config(e.to_string())
}

/// The mapping reference an API record carries, for callers that only ask
/// whether it has one.
pub(crate) fn mapping_source(
    record: &GraphSourceRecord,
) -> Result<Option<fluree_db_iceberg::config::MappingSource>, String> {
    let config = ApiGsConfig::from_json(&record.config).map_err(|e| e.to_string())?;
    Ok(config
        .mappings
        .first()
        .map(|mapping| fluree_db_iceberg::config::MappingSource {
            source: mapping.source.clone(),
            media_type: Some("application/json".into()),
        }))
}

/// The content ids of every mapping an API record refers to.
pub(crate) fn mapping_cids(record: &GraphSourceRecord) -> Vec<String> {
    ApiGsConfig::from_json(&record.config)
        .map(|config| config.mappings.into_iter().map(|m| m.source).collect())
        .unwrap_or_default()
}

pub(crate) fn policy_config(record: &GraphSourceRecord) -> super::r2rml::SourcePolicy {
    ApiGsConfig::from_json(&record.config).ok().map_or_else(
        super::r2rml::SourcePolicy::default,
        |c| super::r2rml::SourcePolicy {
            model: c.model,
            model_instance: c.model_instance,
            default_allow: c.default_allow,
        },
    )
}
