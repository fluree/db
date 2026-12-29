//! Top-level query IR: the resolved-and-lowered `Query` that flows from
//! parsing through planning, execution, and result formatting.
//!
//! `Query` is the canonical query representation. Its `output` field
//! captures the result-shape decision (SELECT, ASK, CONSTRUCT). `patterns`
//! holds the WHERE clause IR. `grouping` carries the optional aggregation
//! phase (GROUP BY / aggregates / HAVING). `ordering` carries the ORDER BY
//! sort specs. `limit` and `offset` are the slicing modifiers applied last.
//! `reasoning` carries the configuration the rewriter consumes (modes plus
//! an optional pre-resolved schema bundle). Hydration formatting lives
//! inside the `Column::Hydration` variant on the SELECT projection.

use std::collections::{HashMap, HashSet};

use fluree_graph_json_ld::ParsedContext;

use super::grouping::Grouping;
use super::pattern::Pattern;
use super::projection::{Column, Projection};
use super::reasoning::ReasoningConfig;
use super::triple::{Ref, TriplePattern};
use crate::sort::SortSpec;
use crate::var_registry::{VarId, VarRegistry};

/// Resolved CONSTRUCT template patterns
///
/// Contains the template patterns that will be instantiated with query bindings
/// to produce output triples. Uses the same TriplePattern type as WHERE clause
/// patterns, but variables are resolved against the query result bindings rather
/// than matched against the database.
///
/// `patterns`, `graphs` and `reifications` index into one another, so they
/// change only through [`push_pattern`](Self::push_pattern) and
/// [`push_reification`](Self::push_reification).
#[derive(Debug, Clone)]
pub struct ConstructTemplate {
    /// Template patterns (resolved TriplePatterns with Sids and VarIds)
    patterns: Vec<TriplePattern>,
    /// Variables that originated as template blank nodes (`[ ]`, `_:a`, or the
    /// blank cells of a desugared RDF collection `( ... )`).
    ///
    /// These are never produced by the WHERE clause, so the CONSTRUCT output
    /// path must mint a FRESH blank node for each on every solution row —
    /// shared across a row's template triples, distinct across rows — rather
    /// than resolving them against the (absent) bindings. Empty for templates
    /// with no blank nodes, including every JSON-LD/FQL construct and DESCRIBE.
    pub bnode_vars: HashSet<VarId>,
    /// The named graph each pattern writes into, parallel to `patterns`
    /// (`None`: the default graph). Empty when no pattern names a graph. A
    /// template that names one produces a dataset, not a single graph.
    graphs: Vec<Option<Ref>>,
    /// RDF 1.2 reifier attachments: `reifier` reifies the triple that
    /// `patterns[triple]` instantiates to. A row that leaves either unbound
    /// contributes no attachment.
    reifications: Vec<TemplateReification>,
    /// Patterns that are only reified (`r rdf:reifies <<( s p o )>>`), so
    /// their triple is not written. Empty when every pattern is asserted.
    reified_only: HashSet<usize>,
    /// Triple terms the template writes as values: variable `v` stands for
    /// the term `term_templates[term_vars[v]]` instantiates to on each row.
    /// A term template's object may be another term variable, pushed first.
    term_templates: Vec<TriplePattern>,
    term_vars: HashMap<VarId, usize>,
    /// The variables each pattern that restates a triple of the WHERE has
    /// the list entries of its triple bound to, parallel to `patterns`
    /// (see [`mark_list_entries`](Self::mark_list_entries)). Empty when no
    /// pattern restates one.
    list_entries: Vec<Option<ListEntryVars>>,
}

/// The variables a CONSTRUCT template triple's list entries are bound to
/// (`crate::list_entries`): the packed places of the entries of the owner's
/// lists that hold the triple's object (an empty list when an earlier
/// solution named them), and whether the owner also holds the object beside
/// them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListEntryVars {
    pub positions: VarId,
    pub beside: VarId,
}

/// A reifier attachment in a CONSTRUCT template (see
/// [`ConstructTemplate::reifications`]).
#[derive(Debug, Clone)]
pub struct TemplateReification {
    /// Index into [`ConstructTemplate::patterns`] of the reified triple.
    pub triple: usize,
    /// The reifier: a variable (a template blank node for `[ ]`-style
    /// reifiers), or a constant.
    pub reifier: Ref,
}

impl ConstructTemplate {
    /// Create a construct template from patterns with no template blank nodes.
    pub fn new(patterns: Vec<TriplePattern>) -> Self {
        Self::with_bnode_vars(patterns, HashSet::new())
    }

    /// Create a construct template carrying its template blank-node variables
    /// (see [`ConstructTemplate::bnode_vars`]).
    pub fn with_bnode_vars(patterns: Vec<TriplePattern>, bnode_vars: HashSet<VarId>) -> Self {
        Self {
            patterns,
            bnode_vars,
            graphs: Vec::new(),
            reifications: Vec::new(),
            reified_only: HashSet::new(),
            term_templates: Vec::new(),
            term_vars: HashMap::new(),
            list_entries: Vec::new(),
        }
    }

    /// Make `var` stand for the triple term `pattern` instantiates to.
    pub fn push_term_template(&mut self, var: VarId, pattern: TriplePattern) {
        self.term_vars.insert(var, self.term_templates.len());
        self.term_templates.push(pattern);
    }

    /// The term templates, each after any it nests.
    pub fn term_templates(&self) -> &[TriplePattern] {
        &self.term_templates
    }

    /// The index into [`term_templates`](Self::term_templates) of the term
    /// `var` stands for.
    pub fn term_template_of(&self, var: VarId) -> Option<usize> {
        self.term_vars.get(&var).copied()
    }

    /// Append a pattern that writes into `graph` (`None`: the default graph)
    /// and return its index. `graphs` stays empty until the first named
    /// graph appears, then is kept aligned with `patterns`.
    pub fn push_pattern(&mut self, pattern: TriplePattern, graph: Option<Ref>) -> usize {
        if graph.is_some() || !self.graphs.is_empty() {
            self.graphs.resize(self.patterns.len(), None);
            self.graphs.push(graph);
        }
        if !self.list_entries.is_empty() {
            self.list_entries.push(None);
        }
        self.patterns.push(pattern);
        self.patterns.len() - 1
    }

    /// Append a pattern whose triple is reified but not written (see
    /// [`push_pattern`](Self::push_pattern)).
    pub fn push_reified_pattern(&mut self, pattern: TriplePattern, graph: Option<Ref>) -> usize {
        let i = self.push_pattern(pattern, graph);
        self.reified_only.insert(i);
        i
    }

    /// Whether `patterns[i]`'s triple is written, rather than only reified.
    pub fn is_asserted(&self, i: usize) -> bool {
        !self.reified_only.contains(&i)
    }

    /// Attach `reifier` to `patterns[triple]`, an index
    /// [`push_pattern`](Self::push_pattern) returned.
    pub fn push_reification(&mut self, triple: usize, reifier: Ref) {
        assert!(
            triple < self.patterns.len(),
            "reification of pattern {triple}, but the template has {}",
            self.patterns.len()
        );
        self.reifications
            .push(TemplateReification { triple, reifier });
    }

    /// The template patterns.
    pub fn patterns(&self) -> &[TriplePattern] {
        &self.patterns
    }

    /// The reifier attachments, each naming a pattern that exists.
    pub fn reifications(&self) -> &[TemplateReification] {
        &self.reifications
    }

    /// The graph `patterns[i]` writes into (`None`: the default graph).
    pub fn graph(&self, i: usize) -> Option<&Ref> {
        self.graphs.get(i).and_then(Option::as_ref)
    }

    /// Whether any pattern writes into a named graph, which makes the result
    /// a dataset.
    pub fn names_graphs(&self) -> bool {
        self.graphs.iter().any(Option::is_some)
    }

    /// Iterate over variables in the patterns, graph names and reifiers.
    /// Variables mentioned more than once appear more than once.
    pub fn var_iter(&self) -> impl Iterator<Item = VarId> + '_ {
        let refs = self
            .graphs
            .iter()
            .flatten()
            .chain(self.reifications.iter().map(|r| &r.reifier));
        self.patterns
            .iter()
            .chain(&self.term_templates)
            .flat_map(TriplePattern::referenced_vars)
            .chain(refs.filter_map(Ref::as_var))
    }

    /// Collect all variables referenced in the template: its patterns, graph
    /// names and reifiers.
    pub fn referenced_vars(&self) -> HashSet<VarId> {
        self.var_iter().collect()
    }

    /// Rename `old` to `new` in the patterns, graph names and reifiers.
    pub fn substitute_var(&mut self, old: VarId, new: VarId) {
        let rename = |r: &mut Ref| {
            if r.as_var() == Some(old) {
                *r = Ref::Var(new);
            }
        };
        for pattern in &mut self.patterns {
            pattern.substitute_var(old, new);
        }
        for graph in self.graphs.iter_mut().flatten() {
            rename(graph);
        }
        for reification in &mut self.reifications {
            rename(&mut reification.reifier);
        }
        if self.bnode_vars.remove(&old) {
            self.bnode_vars.insert(new);
        }
    }

    /// Under `grouping`, the template is instantiated once per group row, and
    /// a template variable that row does not bind is unbound (§16.2: the
    /// triples that read it are skipped). Rename each such variable to one
    /// nothing binds; template blank nodes are minted per row and stay.
    pub fn unbind_outside_group_row(&mut self, grouping: &Grouping, vars: &mut VarRegistry) {
        let unbound: HashSet<VarId> = self
            .var_iter()
            .filter(|v| !grouping.group_row_binds(*v) && !self.bnode_vars.contains(v))
            .collect();
        for var in unbound {
            let fresh = vars.fresh("?__construct_unbound_");
            self.substitute_var(var, fresh);
        }
    }

    /// Give each default-graph pattern that restates a triple `where_patterns`
    /// read (`reads_triple`) the variables its list entries are bound to. Its
    /// triples are those the WHERE read, so where they are entries of a list,
    /// they are written as that list. Called once the query's variables are
    /// registered, so the new ones alias none.
    pub fn mark_list_entries(&mut self, where_patterns: &[Pattern], vars: &mut VarRegistry) {
        let reified: HashSet<usize> = self.reifications.iter().map(|r| r.triple).collect();
        let marks: Vec<Option<ListEntryVars>> = (0..self.patterns.len())
            .map(|i| {
                let t = &self.patterns[i];
                let minted = [t.s.as_var(), t.p.as_var(), t.o.as_var()]
                    .into_iter()
                    .flatten()
                    .any(|v| self.bnode_vars.contains(&v));
                let restates = self.graph(i).is_none()
                    && !reified.contains(&i)
                    && t.o.is_var()
                    && !minted
                    && reads_triple(where_patterns, t);
                restates.then(|| ListEntryVars {
                    positions: vars.fresh("?__list_positions_"),
                    beside: vars.fresh("?__list_beside_"),
                })
            })
            .collect();
        self.list_entries = if marks.iter().any(Option::is_some) {
            marks
        } else {
            Vec::new()
        };
    }

    /// The variables `patterns[i]`'s list entries are bound to, when it
    /// restates a triple of the WHERE.
    pub fn list_entries(&self, i: usize) -> Option<ListEntryVars> {
        self.list_entries.get(i).copied().flatten()
    }

    /// Whether any pattern restates a triple of the WHERE.
    pub fn writes_list_entries(&self) -> bool {
        !self.list_entries.is_empty()
    }
}

/// Whether `patterns` read the triple `t` into their solutions: as one of
/// their triple patterns, or one of an OPTIONAL's, a UNION branch's, or a
/// subquery's that selects its variables.
fn reads_triple(patterns: &[Pattern], t: &TriplePattern) -> bool {
    patterns.iter().any(|pattern| match pattern {
        Pattern::Triple(w) => w.s == t.s && w.p == t.p && w.o == t.o,
        Pattern::Optional(inner) => reads_triple(inner, t),
        Pattern::Union(branches) => branches.iter().any(|branch| reads_triple(branch, t)),
        Pattern::Subquery(sq) => {
            t.referenced_vars().iter().all(|v| sq.select.contains(v))
                && reads_triple(&sq.patterns, t)
        }
        // Read from a named graph or another endpoint, where the list a
        // CONSTRUCT writes is the default graph's.
        Pattern::Graph { .. } | Pattern::Lookup(_) | Pattern::Service(_) => false,
        // These test a row; their triples add nothing to it.
        Pattern::Filter(_) | Pattern::Minus(_) | Pattern::Exists(_) | Pattern::NotExists(_) => {
            false
        }
        // Planning introduces these, after the template is marked.
        Pattern::ListView(_) | Pattern::DefaultGraphSource { .. } => false,
        // An annotated triple is read through its reifier, and the rest bind
        // without matching a triple pattern.
        Pattern::EdgeAnnotation { .. }
        | Pattern::TermComponents(_)
        | Pattern::Bind { .. }
        | Pattern::Unwind { .. }
        | Pattern::Values { .. }
        | Pattern::PropertyPath(_)
        | Pattern::ShortestPath(_)
        | Pattern::IndexSearch(_)
        | Pattern::VectorSearch(_)
        | Pattern::R2rml(_)
        | Pattern::GeoSearch(_)
        | Pattern::S2Search(_) => false,
    })
}

/// A restriction applied to a SELECT query's result stream.
///
/// The variants are mutually exclusive: a SELECT query is either plain (no
/// restriction), `selectDistinct`, or `selectOne` — never a combination. The
/// parser already enforces this; encoding it as `Option<Restriction>` makes
/// the invariant structural.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Restriction {
    /// Filter duplicates from the result stream (`selectDistinct ...`).
    Distinct,
    /// Return only the first row (`selectOne ...`).
    ///
    /// Distinct from `query.limit = Some(1)`: `One` also changes the output
    /// shape — formatters render a bare row (or null) rather than a one-element
    /// array. `LIMIT 1` caps the result set but keeps the array shape.
    One,
}

/// What a grouped SELECT may do with a projected variable its grouping neither
/// keys, aggregates nor binds.
///
/// It is a property of the top-level output only. A sub-query's projection is a
/// bare `Vec<VarId>` ([`super::SubqueryPattern`]), so it cannot carry
/// [`Self::PerGroupList`]: a per-group list never crosses a sub-query boundary.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum UngroupedProjection {
    /// A plan error (the SPARQL rule, SPARQL 1.1 §11.4, and Cypher's).
    #[default]
    Reject,
    /// Rendered as a per-group list: the documented JSON-LD query behavior.
    /// Set only by the JSON-LD user-query entry point.
    PerGroupList,
}

/// Describes what the query produces.
#[derive(Debug, Clone)]
pub enum QueryOutput {
    /// SELECT — projects rows from the algebra. The `projection` carries
    /// column structure (and per-column hydration); `restriction` carries the
    /// optional `selectDistinct` / `selectOne` modifier; `ungrouped` what a
    /// grouped query may do with a projected variable it does not group.
    Select {
        projection: Projection,
        restriction: Option<Restriction>,
        ungrouped: UngroupedProjection,
    },
    /// CONSTRUCT — template patterns instantiated with bindings.
    Construct(ConstructTemplate),
    /// ASK — boolean result.
    Ask,
}

impl QueryOutput {
    fn select_vars(vars: Vec<VarId>, restriction: Option<Restriction>) -> Self {
        Self::Select {
            projection: Projection::Tuple(vars.into_iter().map(Column::Var).collect()),
            restriction,
            ungrouped: UngroupedProjection::Reject,
        }
    }

    /// Construct a plain `Select` from a variable list (`select ?x ?y ...`).
    pub fn select_all(vars: Vec<VarId>) -> Self {
        Self::select_vars(vars, None)
    }

    /// Construct a `Select` with `Distinct` restriction (`selectDistinct ?x ...`).
    pub fn select_distinct(vars: Vec<VarId>) -> Self {
        Self::select_vars(vars, Some(Restriction::Distinct))
    }

    /// Construct a `Select` with `One` restriction (`selectOne ?x ...`).
    pub fn select_one(vars: Vec<VarId>) -> Self {
        Self::select_vars(vars, Some(Restriction::One))
    }

    /// Construct a `Select` with a Wildcard projection (`select *`).
    pub fn wildcard() -> Self {
        Self::Select {
            projection: Projection::Wildcard,
            restriction: None,
            ungrouped: UngroupedProjection::Reject,
        }
    }

    /// Construct a `Select` with a Wildcard projection and `Distinct`
    /// restriction (`select distinct *`).
    pub fn wildcard_distinct() -> Self {
        Self::Select {
            projection: Projection::Wildcard,
            restriction: Some(Restriction::Distinct),
            ungrouped: UngroupedProjection::Reject,
        }
    }

    /// What a grouped query may do with a projected variable it does not
    /// group. [`UngroupedProjection::Reject`] for every non-SELECT output.
    pub fn ungrouped_projection(&self) -> UngroupedProjection {
        match self {
            QueryOutput::Select { ungrouped, .. } => *ungrouped,
            _ => UngroupedProjection::Reject,
        }
    }

    /// Set what a grouped SELECT may do with a projected variable it does not
    /// group. [`UngroupedProjection::PerGroupList`] is the JSON-LD query
    /// surface's; an output that cannot carry a list (SPARQL-results rows)
    /// sets [`UngroupedProjection::Reject`]. No effect on other outputs.
    pub fn set_ungrouped_projection(&mut self, policy: UngroupedProjection) {
        if let QueryOutput::Select { ungrouped, .. } = self {
            *ungrouped = policy;
        }
    }

    /// The projection of a SELECT output, if any.
    pub fn projection(&self) -> Option<&Projection> {
        match self {
            QueryOutput::Select { projection, .. } => Some(projection),
            _ => None,
        }
    }

    /// The restriction on a SELECT output. `None` for non-SELECT outputs and
    /// for plain SELECT (no modifier).
    fn restriction(&self) -> Option<Restriction> {
        match self {
            QueryOutput::Select { restriction, .. } => *restriction,
            _ => None,
        }
    }

    /// Columns of a SELECT projection. `None` for non-Select outputs;
    /// empty slice for Wildcard.
    pub fn columns(&self) -> Option<&[Column]> {
        self.projection().map(Projection::columns)
    }

    /// Bound variables of the projection in column order.
    /// `None` when projection trimming is not applicable (Wildcard,
    /// Construct, Ask).
    pub fn projected_vars(&self) -> Option<Vec<VarId>> {
        self.projection()?.bound_vars()
    }

    /// Bound select variables, or an empty `Vec` for non-Select outputs.
    pub fn projected_vars_or_empty(&self) -> Vec<VarId> {
        self.projected_vars().unwrap_or_default()
    }

    /// Returns `true` iff rows should be flattened from `[v]` to `v` at
    /// format time. Only fires for the bare-string `select: "?x"` form.
    pub fn should_flatten_scalar(&self) -> bool {
        self.projection().is_some_and(Projection::is_scalar_var)
    }

    /// The construct template, if any.
    pub fn construct_template(&self) -> Option<&ConstructTemplate> {
        match self {
            QueryOutput::Construct(t) => Some(t),
            _ => None,
        }
    }

    /// Returns `true` if the output is a SELECT whose projection contains
    /// any hydration column.
    pub fn has_hydration(&self) -> bool {
        self.projection().is_some_and(Projection::has_hydration)
    }

    /// Returns `true` for `selectDistinct`.
    pub fn is_distinct(&self) -> bool {
        self.restriction() == Some(Restriction::Distinct)
    }

    /// Returns `true` for `selectOne`.
    pub fn is_select_one(&self) -> bool {
        self.restriction() == Some(Restriction::One)
    }

    /// Returns `true` for `SELECT *`.
    pub fn is_wildcard(&self) -> bool {
        self.projection().is_some_and(Projection::is_wildcard)
    }

    /// Returns `true` for `Ask` output.
    pub fn is_ask(&self) -> bool {
        matches!(self, Self::Ask)
    }

    /// Returns `true` for `Construct` output.
    pub fn is_construct(&self) -> bool {
        matches!(self, Self::Construct(_))
    }

    /// Variables this output references from the upstream solution stream.
    ///
    /// Returns `None` when dependency trimming is not applicable:
    /// - `Select` with `Wildcard` projection: all WHERE vars are needed
    /// - `Ask`: all WHERE vars needed for solvability checking
    /// - `Select` with empty projection: no explicit projection
    /// - `Construct` with no template patterns
    pub fn referenced_vars(&self) -> Option<HashSet<VarId>> {
        match self {
            QueryOutput::Ask => None,
            QueryOutput::Select { projection, .. } => {
                let vars = projection.bound_vars()?;
                if vars.is_empty() {
                    None
                } else {
                    Some(vars.into_iter().collect())
                }
            }
            QueryOutput::Construct(t) if t.patterns.is_empty() => None,
            QueryOutput::Construct(t) => Some(t.referenced_vars()),
        }
    }
}

/// A query's trailing `VALUES` clause (SPARQL's `ValuesClause` after the
/// solution modifiers) and the binds the query level generated, which read it.
///
/// The VALUES joins after the WHERE operator tree and before grouping (a
/// deliberate deviation from SPARQL 1.1 §18.2.4.3, which joins it after HAVING:
/// here it restricts the aggregates' input). `then` holds the level's generated
/// binds (GROUP BY expressions, aggregate inputs, and SELECT expressions placed
/// before grouping), evaluated in order after the join, so they read its
/// variables, as a sub-SELECT's binds do (its VALUES is spliced right after its
/// WHERE). Kept out of `patterns` so the WHERE planner cannot reorder the join
/// relative to OPTIONAL/UNION.
#[derive(Debug, Clone)]
pub struct PostValues {
    /// The VALUES block's variables, in column order.
    pub vars: Vec<VarId>,
    /// Its rows, one binding per variable (`Binding::Unbound` for UNDEF).
    pub rows: Vec<Vec<crate::binding::Binding>>,
    /// Binds evaluated in order after the join.
    pub then: Vec<(VarId, super::Expression)>,
}

impl PostValues {
    /// A VALUES block with no binds after it.
    pub fn new(vars: Vec<VarId>, rows: Vec<Vec<crate::binding::Binding>>) -> Self {
        Self {
            vars,
            rows,
            then: Vec::new(),
        }
    }

    /// The variables bound once the join and its binds have run.
    pub fn produced_vars(&self) -> Vec<VarId> {
        self.vars
            .iter()
            .copied()
            .chain(self.then.iter().map(|(var, _)| *var))
            .collect()
    }

    /// Rename `old` to `new` in the VALUES columns and the binds.
    ///
    /// Returns `false` when a bind expression could not rewrite `old` (see
    /// [`Expression::substitute_var`]).
    #[must_use]
    pub fn substitute_var(&mut self, old: VarId, new: VarId) -> bool {
        let mut ok = true;
        for var in &mut self.vars {
            if *var == old {
                *var = new;
            }
        }
        for (var, expr) in &mut self.then {
            if *var == old {
                *var = new;
            }
            ok &= expr.substitute_var(old, new);
        }
        ok
    }

    /// The clause as WHERE patterns, in evaluation order: the VALUES block,
    /// then its binds.
    pub fn to_patterns(&self) -> Vec<Pattern> {
        std::iter::once(Pattern::Values {
            vars: self.vars.clone(),
            rows: self.rows.clone(),
        })
        .chain(self.then.iter().map(|(var, expr)| Pattern::Bind {
            var: *var,
            expr: expr.clone(),
        }))
        .collect()
    }
}

/// Resolved query ready for execution.
///
/// This is the canonical query IR — produced by parsing/lowering, consumed
/// by planning, execution, and result formatting.
#[derive(Debug, Clone)]
pub struct Query {
    /// Parsed JSON-LD context (for result formatting)
    pub context: ParsedContext,
    /// Original JSON context from the query (for CONSTRUCT output)
    pub orig_context: Option<serde_json::Value>,
    /// Query output specification (projection, construct template, ASK, or wildcard).
    pub output: QueryOutput,
    /// Resolved patterns (triples, filters, optionals, etc.)
    pub patterns: Vec<Pattern>,
    /// Optional aggregation phase: GROUP BY + aggregates + HAVING.
    pub grouping: Option<Grouping>,
    /// ORDER BY specs applied after grouping. Empty when the query is
    /// unordered.
    pub ordering: Vec<SortSpec>,
    /// Synthetic `(var, expr)` binds for expression-based ORDER BY
    /// (e.g. `ORDER BY DESC(?a / ?b)`). Evaluated once per solution as a
    /// dedicated stage AFTER grouping/aggregation/HAVING/post-binds and BEFORE
    /// the sort, so the keys can reference GROUP BY keys, aggregate outputs, and
    /// SELECT post-binds. The matching `SortSpec` in `ordering` references the
    /// synthetic var; these vars are never projected to the output. Empty for
    /// var-only ORDER BY.
    pub order_binds: Vec<(VarId, super::Expression)>,
    /// Maximum rows to return (applied last). `None` is unbounded;
    /// `Some(0)` is a legitimate "return nothing" some fast-paths bail on.
    pub limit: Option<usize>,
    /// Rows to skip before returning results. `None` is no skip.
    pub offset: Option<usize>,
    /// Reasoning configuration (RDFS/OWL/datalog modes, schema bundle).
    pub reasoning: ReasoningConfig,
    /// The trailing VALUES clause and the binds after it ([`PostValues`]),
    /// applied after the WHERE operator tree is fully built.
    pub post_values: Option<PostValues>,
    /// When true, scan operators bypass the **variable-predicate**
    /// filter that hides Fluree-system predicates (`f:reifies*` in
    /// every graph; the broader `f:` namespace in the default graph).
    /// Surfaced via `opts.includeSystemFacts: true` on JSON-LD
    /// queries and `# PRAGMA include-system-facts: true` on SPARQL.
    ///
    /// Direct user mention of `f:reifies*` IRIs is rejected at parse
    /// time (`fluree-db-query` JSON-LD firewall and `fluree-db-sparql`
    /// post-lower scan) regardless of this flag — the parser
    /// rejection is the contract-level boundary; this flag only
    /// relaxes the per-row scan filter for `?p`-shape patterns.
    pub include_system_facts: bool,
    /// The request's own union default graph switch: `Some(true)` reads the
    /// default graph as the union of the ledger's default graph and its named
    /// graphs, `Some(false)` reads the default graph alone, and `None` defers
    /// to the ledger's `f:unionDefaultGraph` setting. Surfaced via
    /// `opts.unionDefaultGraph` on JSON-LD queries and
    /// `# PRAGMA union-default-graph` on SPARQL. It governs only a default
    /// graph the query does not narrow to named graphs of its own.
    pub union_default_graph: Option<bool>,
    /// `@vocab` prefix of the ledger context a Cypher query was lowered
    /// against, if any. Read by `labels()`/`type()`/`keys()`/`properties()`
    /// evaluation so IRI compaction matches `db.labels()`: strip the vocab
    /// prefix when it applies, otherwise keep the full IRI (round-trippable).
    /// `None` for JSON-LD/SPARQL queries and vocab-less Cypher.
    pub cypher_vocab: Option<std::sync::Arc<str>>,
    /// What an unmatched OPTIONAL binds its optional-only variables to: the
    /// surface language's null semantics. SPARQL / JSON-LD leave the default
    /// `Unbound`; Cypher lowering sets `Poisoned`.
    pub unmatched_optional: crate::binding::UnmatchedOptional,
    /// Answer triple patterns in SPARQL's view of RDF lists, where a list is
    /// its owner edge and `rdf:first`/`rdf:rest` cells and its members are
    /// not values of their predicate (see [`crate::list_view`]). Set only for
    /// the Graph Store `GET`, whose output must round trip; every query
    /// surface reads a list's members as values.
    pub rdf_list_view: bool,
}

impl Query {
    /// Whether the query was lowered from Cypher. Its expressions read a
    /// node's properties as they are evaluated (`properties(n)`, `keys(n)`,
    /// a member of a list element), and its typed results hydrate the nodes
    /// they return: reads no pattern states.
    pub fn lowered_from_cypher(&self) -> bool {
        self.unmatched_optional == crate::binding::UnmatchedOptional::Poisoned
    }

    /// Create a new query with default Wildcard output.
    pub fn new(context: ParsedContext) -> Self {
        Self {
            context,
            orig_context: None,
            output: QueryOutput::wildcard(),
            patterns: Vec::new(),
            grouping: None,
            ordering: Vec::new(),
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            reasoning: ReasoningConfig::default(),
            post_values: None,
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: crate::binding::UnmatchedOptional::Unbound,
            rdf_list_view: false,
        }
    }

    /// Create a copy of this query with different patterns.
    ///
    /// Used by pattern rewriting (RDFS expansion) to create a query with
    /// expanded patterns while preserving all other query properties.
    pub fn with_patterns(&self, patterns: Vec<Pattern>) -> Self {
        Self {
            context: self.context.clone(),
            orig_context: self.orig_context.clone(),
            output: self.output.clone(),
            patterns,
            grouping: self.grouping.clone(),
            ordering: self.ordering.clone(),
            order_binds: self.order_binds.clone(),
            limit: self.limit,
            offset: self.offset,
            reasoning: self.reasoning.clone(),
            post_values: self.post_values.clone(),
            include_system_facts: self.include_system_facts,
            union_default_graph: self.union_default_graph,
            cypher_vocab: self.cypher_vocab.clone(),
            unmatched_optional: self.unmatched_optional,
            rdf_list_view: self.rdf_list_view,
        }
    }
}
