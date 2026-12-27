//! Query planner - pattern reordering and selectivity estimation
//!
//! Reorders WHERE-clause patterns for optimal join order using statistics-based
//! cardinality estimates. When a `StatsView` is provided, uses HLL-derived
//! property statistics; otherwise falls back to heuristic defaults.
//!
//! The main entry point is `reorder_patterns_with_seed`, called from
//! `build_where_operators_seeded_with_needed` in `execute/where_plan.rs`.

use crate::ir::triple::{Ref, Term, TriplePattern};
use crate::ir::{CompareOp, Function, Grouping, OrderRole, Pattern, SubqueryPattern};
use crate::var_registry::VarId;
use fluree_db_core::{FlakeValue, PropertyStatData, Sid, StatsView};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

// =============================================================================
// Statistics-Based Selectivity Estimation
// =============================================================================

/// Pattern type classification for selectivity scoring
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PatternType {
    /// All three components bound (s p o) - most selective
    ExactMatch,
    /// Subject bound, predicate bound, object variable (s p ?o)
    BoundSubject,
    /// Subject variable, predicate bound, object bound (?s p o)
    BoundObject,
    /// rdf:type pattern with class bound (?s rdf:type Class)
    ClassPattern,
    /// Only predicate bound (?s p ?o)
    PropertyScan,
    /// All variables (?s ?p ?o) - full scan, least selective
    FullScan,
}

// Row count estimate constants used by estimate_triple_row_count
/// Highest selectivity - exact match or minimum row estimate
const HIGHLY_SELECTIVE: f64 = 1.0;
/// Medium selectivity - fallback for bound-subject patterns
const MODERATELY_SELECTIVE: f64 = 10.0;
/// Fallback for bound-object patterns (`?s <p> <o>`).
///
/// With no statistics, we still treat a bound object as more selective than a
/// pure property scan (`?s <p> ?o`) because it can use a predicate+object index
/// access path.
const DEFAULT_BOUND_OBJECT_SELECTIVITY: f64 = 1_000.0;
/// Fallback for property-scan patterns (`?s <p> ?o`).
///
/// With no statistics, assume these are relatively large so we avoid placing
/// them before bound-object constraints.
const DEFAULT_PROPERTY_SCAN_SELECTIVITY: f64 = 1_000_000.0;
/// Output estimate for a transitive path (`<s> <p>+ ?o`, etc.) anchored at a bound
/// endpoint: a constant subject/object, or a variable already bound by an earlier
/// pattern. Such a path enumerates the reachable set from that fixed node — a small
/// bounded closure, not a world scan — so it should drive a join (the planner then
/// probes the joined predicate by the produced var) instead of letting a
/// high-cardinality predicate scan run first. See issue #1287.
const ANCHORED_PROPERTY_PATH_SELECTIVITY: f64 = 100.0;
/// A `WITH DISTINCT <one var>` subquery anchored by a constant in its body
/// (e.g. `MATCH (p {id: $x})-[:KNOWS*1..2]-(friend) WITH DISTINCT friend`) emits
/// the projected distinct rows reachable from that anchor — NOT the body's join
/// product. The product wildly overestimates (a 2-hop KNOWS reads ~792M) and
/// pushes the producer behind unrelated sources in join ordering. Estimate such
/// an anchored producer at this small bounded value so it is placed first and
/// binds its output before consumers are ranked.
///
/// Tuned above the pure-ordering minimum: it ALSO seeds the object→subject
/// hash-join driving estimate for a downstream consumer (a `(message
/// HAS_CREATOR friend)` probe), so it must stay realistic enough that
/// `probe_count / driving_est` clears [`hash_join`'s scan-ratio cap](crate::hash_join)
/// — too small (e.g. 100) re-rejects the very hash join this ordering unlocks.
/// That coupling is asserted by `hash_join::tests::producer_seed_clears_scan_ratio_cap`,
/// which fails if either this value or `HASH_JOIN_MAX_SCAN_RATIO` drifts below
/// the targeted probe size.
pub(crate) const DISTINCT_SUBQUERY_PRODUCER_SELECTIVITY: f64 = 500.0;
/// Full scan - all variables unbound
const FULL_SCAN: f64 = 1e12;

// Fallback caps differ by pattern type:
// - bound-subject (s p ?o): min count 10
// - bound-object (?s p o): min count 1000
const BOUND_SUBJECT_FALLBACK_CAP: f64 = 10.0;
const BOUND_OBJECT_FALLBACK_CAP: f64 = 1000.0;

/// Default row estimate for search patterns (IndexSearch, VectorSearch,
/// GeoSearch, S2Search) when no explicit limit is provided.
const DEFAULT_SEARCH_LIMIT: f64 = 100.0;

/// Default row estimate for Service patterns — high to place them late
/// since they involve network calls to remote endpoints.
const DEFAULT_SERVICE_ROW_COUNT: f64 = FULL_SCAN;

/// Classify a triple pattern for selectivity scoring, considering which
/// variables are already bound from previous patterns in the execution pipeline.
///
/// Treats variables present in `bound_vars` as effectively bound, producing
/// a more accurate pattern type for cardinality estimation during join ordering.
pub(crate) fn classify_pattern(
    pattern: &TriplePattern,
    bound_vars: &HashSet<VarId>,
) -> PatternType {
    let s_bound = pattern.s_bound() || pattern.s.as_var().is_some_and(|v| bound_vars.contains(&v));
    let p_bound = pattern.p_bound() || pattern.p.as_var().is_some_and(|v| bound_vars.contains(&v));
    let o_bound = pattern.o_bound() || pattern.o.as_var().is_some_and(|v| bound_vars.contains(&v));

    // rdf:type with a literal class object → ClassPattern (can look up specific class count).
    // If the object is a runtime-bound variable, we can't look up the class, so fall through
    // to BoundObject which uses the generic ndv_values-based estimate.
    if p_bound && o_bound && !s_bound && pattern.p.is_rdf_type() && pattern.o_bound() {
        return PatternType::ClassPattern;
    }

    match (s_bound, p_bound, o_bound) {
        (true, true, true) => PatternType::ExactMatch,
        (true, true, false) => PatternType::BoundSubject,
        (false, true, true) => PatternType::BoundObject,
        (false, true, false) => PatternType::PropertyScan,
        (false, false, false) => PatternType::FullScan,
        (true, false, _) => PatternType::BoundSubject,
        (false, false, true) => PatternType::FullScan,
    }
}

/// A [`ListViewPattern`](crate::list_view::ListViewPattern)'s rows: its
/// stored triples, plus the cells the view adds, which no statistic counts —
/// a compact list stores no `rdf:first`, so stats alone would rank
/// `?c rdf:first ?x` empty and seed a walk from every cell. Without a bound
/// subject the cells are every list's, read in full: two per member.
fn estimate_list_view_row_count(
    lv: &crate::list_view::ListViewPattern,
    bound_vars: &HashSet<VarId>,
    stats: Option<&StatsView>,
) -> f64 {
    let t = &lv.triple;
    let stored = estimate_triple_row_count(t, bound_vars, stats);
    let bound = |r: Option<VarId>| r.is_none_or(|v| bound_vars.contains(&v));
    let reads_cells = match &t.p {
        Ref::Var(_) => true,
        Ref::Sid(p) => {
            fluree_db_core::namespaces::is_rdf_first(p)
                || fluree_db_core::namespaces::is_rdf_rest(p)
        }
        Ref::Iri(iri) => {
            [fluree_vocab::rdf::FIRST, fluree_vocab::rdf::REST].contains(&iri.as_ref())
        }
    };
    if !reads_cells {
        return stored;
    }
    if bound(t.s.as_var()) {
        return stored + HIGHLY_SELECTIVE;
    }
    let members = match (lv.view.predicates(), stats) {
        (Some(predicates), Some(stats)) => predicates
            .iter()
            .map(|p| stats.get_property(p).map(|d| d.count as f64))
            .sum::<Option<f64>>()
            .unwrap_or(DEFAULT_PROPERTY_SCAN_SELECTIVITY),
        _ => DEFAULT_PROPERTY_SCAN_SELECTIVITY,
    };
    let cells = 2.0 * members;
    if bound(t.o.as_var()) {
        stored + (cells / MODERATELY_SELECTIVE).max(HIGHLY_SELECTIVE)
    } else {
        stored + cells
    }
}

/// Look up property statistics by predicate term (SID or IRI).
fn property_stats<'a>(stats: &'a StatsView, pred: &Ref) -> Option<&'a PropertyStatData> {
    if let Some(sid) = pred.as_sid() {
        return stats.get_property(sid);
    }
    if let Some(iri) = pred.as_iri() {
        return stats.get_property_by_iri(iri);
    }
    None
}

/// Estimate the size of a DISTINCT projection from mandatory triple domains.
/// Their NDVs are approximate: use this only for costing, never to cap results.
/// Multiplying the per-variable domains avoids assuming independence/selectivity
/// will reduce the projection. Missing domains and computed bindings stay unknown.
pub(crate) fn estimate_projected_distinct_rows(
    patterns: &[Pattern],
    vars: &[VarId],
    stats: &StatsView,
) -> Option<f64> {
    if vars.is_empty()
        || !patterns.iter().all(|p| {
            matches!(
                p,
                Pattern::Triple(_) | Pattern::Filter(_) | Pattern::Values { .. }
            )
        })
    {
        return None;
    }
    let mut seen = HashSet::new();
    let mut rows = 1.0;
    for &var in vars {
        if !seen.insert(var) {
            continue;
        }
        let ndv = patterns
            .iter()
            .filter_map(|pattern| {
                let Pattern::Triple(tp) = pattern else {
                    return None;
                };
                let prop = property_stats(stats, &tp.p)?;
                [
                    (tp.s.as_var() == Some(var)).then_some(prop.ndv_subjects),
                    (tp.o.as_var() == Some(var)).then_some(prop.ndv_values),
                ]
                .into_iter()
                .flatten()
                .filter(|&n| n > 0)
                .min()
            })
            .min()?;
        rows *= ndv as f64;
    }
    Some(rows)
}

/// [`estimate_triple_row_count`] for a triple whose object variable a
/// FILTER bounds: an equality bound as that constant object; a range over
/// numbers or temporals as the rows of the predicate's tabled values inside
/// it; any other bound (strings, no tables) as the bare triple.
pub(crate) fn estimate_bounded_triple_row_count(
    pattern: &TriplePattern,
    bounds: &fluree_db_core::ObjectBounds,
    bound_vars: &HashSet<VarId>,
    stats: Option<&StatsView>,
) -> f64 {
    if let (Some((lo, true)), Some((hi, true))) = (&bounds.lower, &bounds.upper) {
        if lo == hi {
            let constant = TriplePattern {
                o: Term::Value(lo.clone()),
                ..pattern.clone()
            };
            return estimate_triple_row_count(&constant, bound_vars, stats);
        }
    }
    let bare = estimate_triple_row_count(pattern, bound_vars, stats);
    let unbound_object = pattern.o.as_var().is_some_and(|v| !bound_vars.contains(&v));
    let orderable = [&bounds.lower, &bounds.upper]
        .into_iter()
        .flatten()
        .all(|(v, _)| !matches!(v, fluree_db_core::FlakeValue::String(_)));
    if !unbound_object
        || !orderable
        || !bounds.has_value_bounds()
        || bounds.string_datatype.is_some()
    {
        return bare;
    }
    let Some(stats) = stats else {
        return bare;
    };
    let pred = match &pattern.p {
        Ref::Sid(sid) => sid.clone(),
        Ref::Iri(iri) => match stats.iri_encoder.as_ref() {
            Some(e) => e.encode(iri),
            None => return bare,
        },
        Ref::Var(_) => return bare,
    };
    let Some(counts) = stats.value_counts_of(&pred) else {
        return bare;
    };
    let rows: u64 = counts
        .iter()
        .filter(|(value, _)| bounds.matches_number(value))
        .map(|(_, &n)| n)
        .sum();
    (rows as f64).max(HIGHLY_SELECTIVE).min(bare)
}

/// The live rows of a pattern whose object is a constant, from the
/// predicate's value tables: the published index's, so an estimate.
fn constant_object_rows(stats: &StatsView, pattern: &TriplePattern) -> Option<u64> {
    let encode = |iri: &str| stats.iri_encoder.as_ref().map(|e| e.encode(iri));
    let pred = match &pattern.p {
        Ref::Sid(sid) => sid.clone(),
        Ref::Iri(iri) => encode(iri)?,
        Ref::Var(_) => return None,
    };
    let value = match &pattern.o {
        Term::Sid(sid) => fluree_db_core::FlakeValue::Ref(sid.clone()),
        Term::Iri(iri) => fluree_db_core::FlakeValue::Ref(encode(iri)?),
        Term::Value(v) => v.clone(),
        Term::Var(_) => return None,
    };
    stats.value_count(&pred, &value)
}

fn property_known_absent(stats: &StatsView, pred: &Ref) -> bool {
    stats.has_property_stats()
        && match pred {
            Ref::Sid(sid) => stats.get_property(sid).is_none(),
            Ref::Iri(iri) => stats.get_property_by_iri(iri).is_none(),
            Ref::Var(_) => false,
        }
}

/// Look up class instance count by class term (SID or IRI).
fn class_count(stats: &StatsView, class: &Term) -> Option<u64> {
    if let Some(sid) = class.as_sid() {
        return stats.get_class_count(sid);
    }
    if let Some(iri) = class.as_iri() {
        return stats.get_class_count_by_iri(iri);
    }
    None
}

/// Estimate the number of result rows a triple pattern adds to the pipeline.
///
/// This is context-aware: it considers which variables are already bound from
/// previous patterns. A triple `?s :name ?name` is a full PropertyScan (count rows)
/// when `?s` is unbound, but only ~count/ndv_subjects rows per incoming row when
/// `?s` is already bound from an earlier pattern.
///
/// Bound-subject / bound-object fan-out is kept FRACTIONAL (floored at 1.0, never
/// rounded up): it is a per-row multiplier that seed ranking compares across
/// patterns and the hash-join cost model multiplies along a chain. Rounding it up
/// erased the distinction between a 1.004-per-subject predicate and a
/// 1.96-per-subject one, so a star join over both tied and kept source order — and
/// with HLL-estimated NDV the ratio for a one-value-per-subject predicate lands
/// anywhere in ~[0.9, 1.1], so `ceil` flipped the plan on sketch noise.
pub(crate) fn estimate_triple_row_count(
    pattern: &TriplePattern,
    bound_vars: &HashSet<VarId>,
    stats: Option<&StatsView>,
) -> f64 {
    match classify_pattern(pattern, bound_vars) {
        PatternType::ExactMatch => HIGHLY_SELECTIVE,

        PatternType::ClassPattern => {
            if let Some(s) = stats {
                if let Some(count) = class_count(s, &pattern.o) {
                    return count as f64;
                }
                if let Some(prop) = property_stats(s, &pattern.p) {
                    if prop.ndv_values > 0 {
                        // Class count missing from stats.
                        //
                        // Using the mean class size (count/ndv_values) can severely
                        // underestimate common classes (e.g., `bsbm:Product`), which
                        // leads to bad join ordering when paired with small predicates
                        // like `rdfs:label`.
                        //
                        // Use a more conservative fallback: scale by sqrt(ndv_values)
                        // (between mean and total) to avoid treating unknown classes
                        // as extremely selective.
                        let ndv = prop.ndv_values as f64;
                        let est = prop.count as f64 / ndv.sqrt().max(1.0);
                        return est.ceil().max(HIGHLY_SELECTIVE);
                    }
                }
                if property_known_absent(s, &pattern.p) {
                    return 0.0;
                }
            }
            DEFAULT_BOUND_OBJECT_SELECTIVITY
        }

        PatternType::BoundSubject => {
            if let Some(s) = stats {
                if let Some(prop) = property_stats(s, &pattern.p) {
                    if prop.ndv_subjects > 0 {
                        return (prop.count as f64 / prop.ndv_subjects as f64)
                            .max(HIGHLY_SELECTIVE);
                    }
                    return (prop.count as f64).min(BOUND_SUBJECT_FALLBACK_CAP);
                }
                if property_known_absent(s, &pattern.p) {
                    return 0.0;
                }
            }
            MODERATELY_SELECTIVE
        }

        PatternType::BoundObject => {
            if let Some(s) = stats {
                if let Some(rows) = constant_object_rows(s, pattern) {
                    return (rows as f64).max(HIGHLY_SELECTIVE);
                }
                if let Some(prop) = property_stats(s, &pattern.p) {
                    if prop.ndv_values > 0 {
                        return (prop.count as f64 / prop.ndv_values as f64).max(HIGHLY_SELECTIVE);
                    }
                    return (prop.count as f64).min(BOUND_OBJECT_FALLBACK_CAP);
                }
                if property_known_absent(s, &pattern.p) {
                    return 0.0;
                }
            }
            // Structural selectivities for the `f:reifies*` edge-annotation
            // encoding, which stats never cover (system predicates). A bound
            // reifiesSubject/reifiesObject object pins one edge endpoint —
            // matches ≈ that node's degree. A bound reifiesPredicate object
            // matches every annotation sharing the relationship type —
            // nearly the whole sidecar. Left to the generic default all
            // three tie, and the expanded annotation chain can drive from
            // reifiesPredicate: per driving row it enumerates ~(sidecar /
            // #types) candidate reifiers and existence-checks each, which
            // turned a 21k-row Cypher UNWIND over reified edges into
            // minutes of CPU.
            if let Ref::Sid(p) = &pattern.p {
                if p.namespace_code == fluree_vocab::namespaces::FLUREE_DB {
                    use fluree_vocab::db::{REIFIES_OBJECT, REIFIES_PREDICATE, REIFIES_SUBJECT};
                    match p.name.as_ref() {
                        REIFIES_SUBJECT | REIFIES_OBJECT => return MODERATELY_SELECTIVE,
                        REIFIES_PREDICATE => return DEFAULT_PROPERTY_SCAN_SELECTIVITY,
                        _ => {}
                    }
                }
            }
            DEFAULT_BOUND_OBJECT_SELECTIVITY
        }

        PatternType::PropertyScan => {
            if let Some(s) = stats {
                if let Some(prop) = property_stats(s, &pattern.p) {
                    return prop.count as f64;
                }
                if property_known_absent(s, &pattern.p) {
                    return 0.0;
                }
            }
            DEFAULT_PROPERTY_SCAN_SELECTIVITY
        }

        PatternType::FullScan => {
            // `?s ?p <o>` (or `?o` bound by an earlier pattern): an
            // object-pinned wildcard is a reverse OPST probe bounded by the
            // node's in-degree, not a world scan. Cypher's untyped
            // relationship `(a)-[r]->(n {…})` lowers to exactly this shape;
            // scoring it FULL_SCAN poisoned every downstream driving-set
            // estimate (hash joins rejected with driving-est 1e12) and made
            // reorder treat the whole chain as hopeless.
            let o_bound =
                pattern.o_bound() || pattern.o.as_var().is_some_and(|v| bound_vars.contains(&v));
            if o_bound {
                DEFAULT_BOUND_OBJECT_SELECTIVITY
            } else {
                FULL_SCAN
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PropertyJoinAnalysis {
    pub enough_patterns: bool,
    pub subject_is_var: bool,
    pub same_subject: bool,
    pub predicates_bound: bool,
    pub object_modes_supported: bool,
    pub object_vars_distinct: bool,
    pub has_bound_objects: bool,
    pub predicates_distinct: bool,
}

impl PropertyJoinAnalysis {
    #[inline]
    pub fn eligible(self) -> bool {
        self.enough_patterns
            && self.subject_is_var
            && self.same_subject
            && self.predicates_bound
            && self.object_modes_supported
            && self.object_vars_distinct
            && self.predicates_distinct
    }
}

/// Analyze whether a block qualifies for `PropertyJoinOperator`.
///
/// This exposes the individual gating rules so debug instrumentation can report
/// why a star-shaped block fell back to nested joins.
pub fn analyze_property_join(patterns: &[TriplePattern]) -> PropertyJoinAnalysis {
    let enough_patterns = patterns.len() >= 2;
    let first_s = match patterns.first().and_then(|p| p.s.as_var()) {
        Some(v) => v,
        None => {
            return PropertyJoinAnalysis {
                enough_patterns,
                subject_is_var: false,
                same_subject: false,
                predicates_bound: patterns
                    .iter()
                    .all(crate::ir::triple::TriplePattern::p_bound),
                object_modes_supported: false,
                object_vars_distinct: false,
                has_bound_objects: false,
                predicates_distinct: false,
            };
        }
    };

    let same_subject = patterns.iter().all(|p| match &p.s {
        Ref::Var(v) => *v == first_s,
        _ => false,
    });

    let predicates_bound = patterns
        .iter()
        .all(crate::ir::triple::TriplePattern::p_bound);

    let mut obj_vars: HashSet<VarId> = HashSet::new();
    let mut object_modes_supported = true;
    let mut object_vars_distinct = true;
    let mut has_bound_objects = false;
    for p in patterns {
        match &p.o {
            Term::Var(v) => {
                if *v == first_s || !obj_vars.insert(*v) {
                    object_vars_distinct = false;
                }
            }
            Term::Sid(_) | Term::Iri(_) | Term::Value(_) => {
                has_bound_objects = true;
            }
            #[allow(unreachable_patterns)]
            _ => {
                object_modes_supported = false;
                object_vars_distinct = false;
            }
        }
    }

    let predicates: HashSet<String> = patterns
        .iter()
        .filter_map(|p| match &p.p {
            Ref::Sid(sid) => Some(format!("sid:{sid}")),
            Ref::Iri(iri) => Some(format!("iri:{iri}")),
            _ => None,
        })
        .collect();
    let predicates_distinct = predicates.len() == patterns.len();

    PropertyJoinAnalysis {
        enough_patterns,
        subject_is_var: true,
        same_subject,
        predicates_bound,
        object_modes_supported,
        object_vars_distinct,
        has_bound_objects,
        predicates_distinct,
    }
}

/// Detect property-join pattern
///
/// Same ?s var, multiple distinct specified predicates, object vars.
/// Used by the planner to choose PropertyJoinOperator.
pub fn is_property_join(patterns: &[TriplePattern]) -> bool {
    analyze_property_join(patterns).eligible()
}

/// Represents a range constraint extracted from a filter expression
///
/// Used for filter pushdown to convert filters like `?age > 18 AND ?age < 65`
/// into index range bounds.
#[derive(Debug, Clone, PartialEq)]
pub struct RangeConstraint {
    /// The variable this constraint applies to
    pub var: VarId,
    /// Lower bound: (value, inclusive)
    pub lower: Option<(RangeValue, bool)>,
    /// Upper bound: (value, inclusive)
    pub upper: Option<(RangeValue, bool)>,
    /// Whether an `=` contributed to the bounds. `=` never equates a string
    /// with a temporal, where `<` and `>` order one by parsing it, so only
    /// bounds without one may compare across the two
    /// ([`ObjectBounds::temporal_string_ordering`]).
    pub from_equality: bool,
}

/// A value that can be used in range constraints
///
/// Simplified version of FlakeValue for filter pushdown.
#[derive(Debug, Clone, PartialEq)]
pub enum RangeValue {
    Long(i64),
    Double(f64),
    Decimal(Box<bigdecimal::BigDecimal>),
    /// The `xsd:string` term with this lexical form: a plain string constant
    /// (SPARQL `"a"` or `"a"^^xsd:string`, a JSON-LD or Cypher string). It
    /// bounds `xsd:string` objects only ([`ObjectBounds`]).
    String(String),
    /// Temporal value for range pushdown (NOT used for xsd:duration — it has no total order)
    Temporal(fluree_db_core::value::FlakeValue),
    /// A typed literal whose datatype has no value space of its own
    /// ([`Expression::as_typed_string_literal`]): only ever an `=` bound, the
    /// one term with this lexical form and datatype IRI.
    TypedString {
        value: String,
        datatype: Arc<str>,
    },
}

impl RangeConstraint {
    /// Create a new range constraint for a variable
    pub fn new(var: VarId) -> Self {
        Self {
            var,
            lower: None,
            upper: None,
            from_equality: false,
        }
    }

    /// Set the lower bound
    pub fn with_lower(mut self, value: RangeValue, inclusive: bool) -> Self {
        self.lower = Some((value, inclusive));
        self
    }

    /// Set the upper bound
    pub fn with_upper(mut self, value: RangeValue, inclusive: bool) -> Self {
        self.upper = Some((value, inclusive));
        self
    }

    /// Merge another constraint into this one (tighten bounds)
    ///
    /// Takes the tighter of the two bounds. For lower bounds,
    /// the higher value is tighter. For upper bounds, the lower value is tighter.
    ///
    /// Returns `false` when the two constraints carry bounds on the same side
    /// that cannot be ordered against each other (e.g. a numeric and a string
    /// lower bound). The tighter bound is then unknowable, so the caller must
    /// not push either one down; `self` is left unchanged in that case.
    #[must_use]
    pub fn merge(&mut self, other: &RangeConstraint) -> bool {
        use std::cmp::Ordering;

        if self.var != other.var {
            return true;
        }
        // The merged bounds order a string against a temporal unless an `=`
        // contributed to either.
        let temporal_strings = !(self.from_equality || other.from_equality);

        // Merge lower bounds: take the higher (tighter) one
        let mut lower = self.lower.clone();
        if let Some((other_val, other_incl)) = &other.lower {
            match &self.lower {
                None => lower = other.lower.clone(),
                Some((self_val, self_incl)) => {
                    let Some(ord) = compare_range_values(other_val, self_val, temporal_strings)
                    else {
                        return false;
                    };
                    if ord == Ordering::Greater
                        || (ord == Ordering::Equal && !other_incl && *self_incl)
                    {
                        lower = other.lower.clone();
                    }
                }
            }
        }

        // Merge upper bounds: take the lower (tighter) one
        let mut upper = self.upper.clone();
        if let Some((other_val, other_incl)) = &other.upper {
            match &self.upper {
                None => upper = other.upper.clone(),
                Some((self_val, self_incl)) => {
                    let Some(ord) = compare_range_values(other_val, self_val, temporal_strings)
                    else {
                        return false;
                    };
                    if ord == Ordering::Less
                        || (ord == Ordering::Equal && !other_incl && *self_incl)
                    {
                        upper = other.upper.clone();
                    }
                }
            }
        }

        self.lower = lower;
        self.upper = upper;
        self.from_equality |= other.from_equality;
        true
    }

    /// Check if this constraint is unsatisfiable (contradictory bounds)
    ///
    /// Returns true if:
    /// - lower > upper (impossible range)
    /// - lower == upper but either bound is exclusive (empty range)
    ///
    /// This enables early short-circuit when filters produce impossible ranges
    /// like `?x > 10 AND ?x < 5`.
    pub fn is_unsatisfiable(&self) -> bool {
        match (&self.lower, &self.upper) {
            (Some((lower_val, lower_incl)), Some((upper_val, upper_incl))) => {
                match compare_range_values(lower_val, upper_val, !self.from_equality) {
                    Some(std::cmp::Ordering::Greater) => true, // lower > upper
                    Some(std::cmp::Ordering::Equal) => {
                        // lower == upper: only satisfiable if both inclusive
                        !(*lower_incl && *upper_incl)
                    }
                    Some(std::cmp::Ordering::Less) => false, // normal range
                    // Bounds of different classes (numeric vs string, ...) are
                    // not provably contradictory here; the scan's class-aware
                    // `ObjectBounds::matches` rejects every row anyway.
                    None => false,
                }
            }
            _ => false, // Open-ended ranges are always satisfiable
        }
    }
}

/// Compare two range values within their class.
///
/// Numeric values (`Long`, `Double`, `Decimal`) order by mathematical value
/// via the same `FlakeValue::numeric_cmp` the scan-side `ObjectBounds::matches`
/// uses, so the bound the planner keeps is the bound the scan enforces.
/// Temporal values order by instant when they are the same temporal type.
/// Returns `None` for pairs that have no order (numeric vs string, date vs
/// time, ...) — never a fabricated `Equal`, which would let `merge` keep an
/// arbitrary bound and silently drop the other. With `temporal_strings`
/// (the bounds order a string against a temporal,
/// [`ObjectBounds::temporal_string_ordering`]), two strings either of which
/// reads as a temporal have no order either: as text and as temporals they
/// can order differently.
fn compare_range_values(
    a: &RangeValue,
    b: &RangeValue,
    temporal_strings: bool,
) -> Option<std::cmp::Ordering> {
    match (a, b) {
        // A typed string orders only against its own datatype's strings, and
        // is only ever an `=` bound, so two compare only to merge equalities.
        (
            RangeValue::TypedString {
                value: x,
                datatype: dx,
            },
            RangeValue::TypedString {
                value: y,
                datatype: dy,
            },
        ) if dx == dy => Some(x.cmp(y)),
        (RangeValue::TypedString { .. }, _) | (_, RangeValue::TypedString { .. }) => None,
        (RangeValue::String(x), RangeValue::String(y)) => {
            let reads_as_temporal =
                |s: &String| ObjectBounds::string_orders_temporals(&FlakeValue::String(s.clone()));
            if temporal_strings && (reads_as_temporal(x) || reads_as_temporal(y)) {
                return None;
            }
            Some(x.cmp(y))
        }
        (RangeValue::String(_), _) | (_, RangeValue::String(_)) => None,
        (RangeValue::Temporal(a), RangeValue::Temporal(b)) => a.temporal_cmp(b),
        (RangeValue::Temporal(_), _) | (_, RangeValue::Temporal(_)) => None,
        // Long / Double / Decimal in any combination.
        _ => a.to_flake_value().numeric_cmp(&b.to_flake_value()),
    }
}

/// Extract range constraints from a pushdown-safe filter expression
///
/// Returns `None` if the filter is not range-safe (contains OR, NOT, functions, etc.),
/// or if any part of it compares against a constant that has no `RangeValue`
/// representation (e.g. a boolean), or if two bounds on the same side of one
/// variable cannot be ordered against each other. The result is total-or-nothing:
/// callers treat `Some` as "the pushed bounds are equivalent to the whole filter"
/// and drop the filter, so a partial extraction would silently discard the
/// conjuncts it could not represent.
/// Returns `Some(vec)` with extracted constraints for each variable.
///
/// # Supported patterns
///
/// - `?var op const` where op is `<`, `<=`, `>`, `>=`, `=`
/// - `const op ?var` (reversed comparison)
/// - `(op const ?var const)` — "sandwich" pattern producing two-sided bounds
/// - `AND` of the above (constraints are merged for tighter bounds)
pub fn extract_range_constraints(expr: &Expression) -> Option<Vec<RangeConstraint>> {
    if !expr.is_range_safe() {
        return None;
    }

    match expr {
        Expression::Call { func, args } => match func {
            // Comparison operators
            Function::Eq | Function::Lt | Function::Le | Function::Gt | Function::Ge => {
                let op = func_to_compare_op(func);

                // 3-arg sandwich: (op const ?var const) → two-sided bounds
                if args.len() == 3 {
                    if let (Some(lo_val), Some(var), Some(hi_val)) = (
                        extract_const(&args[0]),
                        extract_var(&args[1]),
                        extract_const(&args[2]),
                    ) {
                        // Pair 1: const op ?var → ?var reversed_op const
                        let left_constraint =
                            create_constraint(var, reverse_compare_op(op), lo_val, false);
                        // Pair 2: ?var op const
                        let right_constraint = create_constraint(var, op, hi_val, false);
                        // Merge both into one constraint
                        let mut merged = left_constraint;
                        if !merged.merge(&right_constraint) {
                            return None;
                        }
                        return Some(vec![merged]);
                    }
                    return None;
                }

                // 2-arg: ?var op const or const op ?var
                if args.len() != 2 {
                    return None;
                }
                let (left, right) = (&args[0], &args[1]);

                // `?var = "x"^^ex:T`, either way round: the one term.
                if op == crate::ir::CompareOp::Eq {
                    let typed = |e: &Expression| {
                        e.as_typed_string_literal().map(|(value, datatype)| {
                            RangeValue::TypedString {
                                value: value.to_string(),
                                datatype: Arc::from(datatype),
                            }
                        })
                    };
                    let found = match (extract_var(left), extract_var(right)) {
                        (Some(var), _) => typed(right).map(|val| (var, val)),
                        (_, Some(var)) => typed(left).map(|val| (var, val)),
                        _ => None,
                    };
                    if let Some((var, val)) = found {
                        return Some(vec![create_constraint(var, op, val, false)]);
                    }
                }
                // Try ?var op const
                if let (Some(var), Some(val)) = (extract_var(left), extract_const(right)) {
                    return Some(vec![create_constraint(var, op, val, false)]);
                }
                // Try const op ?var (reverse the comparison)
                if let (Some(val), Some(var)) = (extract_const(left), extract_var(right)) {
                    let reversed_op = reverse_compare_op(op);
                    return Some(vec![create_constraint(var, reversed_op, val, false)]);
                }
                None
            }

            Function::And => {
                let mut all_constraints: HashMap<VarId, RangeConstraint> = HashMap::new();

                for e in args {
                    // Every conjunct must extract. A conjunct that yields no
                    // constraint (e.g. `?v < 0.01` with a decimal literal) would
                    // otherwise be dropped from the filter it was part of.
                    let constraints = extract_range_constraints(e)?;
                    for constraint in constraints {
                        match all_constraints.entry(constraint.var) {
                            std::collections::hash_map::Entry::Occupied(mut existing) => {
                                if !existing.get_mut().merge(&constraint) {
                                    return None;
                                }
                            }
                            std::collections::hash_map::Entry::Vacant(slot) => {
                                slot.insert(constraint);
                            }
                        }
                    }
                }

                if all_constraints.is_empty() {
                    None
                } else {
                    Some(all_constraints.into_values().collect())
                }
            }

            _ => None,
        },

        _ => None,
    }
}

/// Convert a Function comparison operator to CompareOp
fn func_to_compare_op(func: &Function) -> CompareOp {
    match func {
        Function::Eq => CompareOp::Eq,
        Function::Ne => CompareOp::Ne,
        Function::Lt => CompareOp::Lt,
        Function::Le => CompareOp::Le,
        Function::Gt => CompareOp::Gt,
        Function::Ge => CompareOp::Ge,
        _ => panic!("func_to_compare_op called with non-comparison function"),
    }
}

/// Extract a VarId from an expression if it's a simple variable reference
fn extract_var(expr: &Expression) -> Option<VarId> {
    match expr {
        Expression::Var(v) => Some(*v),
        _ => None,
    }
}

/// Extract a RangeValue from an expression if it's a constant
fn extract_const(expr: &Expression) -> Option<RangeValue> {
    use fluree_db_core::value::FlakeValue;

    match expr {
        Expression::Const(FlakeValue::Long(n)) => Some(RangeValue::Long(*n)),
        // NaN is not a meaningful range bound.
        Expression::Const(FlakeValue::Double(d)) if d.is_nan() => None,
        Expression::Const(FlakeValue::Double(d)) => Some(RangeValue::Double(*d)),
        Expression::Const(FlakeValue::Decimal(d)) => Some(RangeValue::Decimal(d.clone())),
        Expression::Const(FlakeValue::String(s)) => Some(RangeValue::String(s.clone())),
        // Temporal/duration values: only totally-orderable kinds push down.
        // Duration is partially ordered (months vs days) so skip it.
        Expression::Const(fv) if fv.is_temporal() || fv.is_duration() => {
            if matches!(fv, FlakeValue::Duration(_)) {
                None
            } else {
                Some(RangeValue::Temporal(fv.clone()))
            }
        }
        _ => None,
    }
}

/// Reverse a comparison operator (for const op var -> var op const)
fn reverse_compare_op(op: crate::ir::CompareOp) -> crate::ir::CompareOp {
    use crate::ir::CompareOp;
    match op {
        CompareOp::Eq => CompareOp::Eq,
        CompareOp::Ne => CompareOp::Ne,
        CompareOp::Lt => CompareOp::Gt,
        CompareOp::Le => CompareOp::Ge,
        CompareOp::Gt => CompareOp::Lt,
        CompareOp::Ge => CompareOp::Le,
    }
}

/// Create a range constraint from a comparison
fn create_constraint(
    var: VarId,
    op: crate::ir::CompareOp,
    val: RangeValue,
    _from_reversed: bool,
) -> RangeConstraint {
    use crate::ir::CompareOp;

    let mut constraint = RangeConstraint::new(var);

    match op {
        CompareOp::Eq => {
            // Equality: lower = upper = val, both inclusive
            constraint.lower = Some((val.clone(), true));
            constraint.upper = Some((val, true));
            constraint.from_equality = true;
        }
        CompareOp::Lt => {
            // ?var < val: upper bound exclusive
            constraint.upper = Some((val, false));
        }
        CompareOp::Le => {
            // ?var <= val: upper bound inclusive
            constraint.upper = Some((val, true));
        }
        CompareOp::Gt => {
            // ?var > val: lower bound exclusive
            constraint.lower = Some((val, false));
        }
        CompareOp::Ge => {
            // ?var >= val: lower bound inclusive
            constraint.lower = Some((val, true));
        }
        CompareOp::Ne => {
            // Not equal: cannot be represented as range constraint
            // (would need to split into two ranges)
        }
    }

    constraint
}

use crate::ir::Expression;
use fluree_db_core::ObjectBounds;

impl RangeValue {
    /// Convert to FlakeValue for use with ObjectBounds
    pub fn to_flake_value(&self) -> FlakeValue {
        match self {
            RangeValue::Long(n) => FlakeValue::Long(*n),
            RangeValue::Double(d) => FlakeValue::Double(*d),
            RangeValue::Decimal(d) => FlakeValue::Decimal(d.clone()),
            RangeValue::String(s) | RangeValue::TypedString { value: s, .. } => {
                FlakeValue::String(s.clone())
            }
            RangeValue::Temporal(fv) => fv.clone(),
        }
    }
}

impl RangeConstraint {
    /// Convert to ObjectBounds for filter pushdown
    ///
    /// Returns None if the constraint has no bounds (would match everything).
    pub fn to_object_bounds(&self) -> Option<ObjectBounds> {
        if self.lower.is_none() && self.upper.is_none() {
            return None;
        }

        let mut bounds = ObjectBounds {
            temporal_string_ordering: !self.from_equality,
            ..ObjectBounds::new()
        };

        if let Some((val, inclusive)) = &self.lower {
            bounds = bounds.with_lower(val.to_flake_value(), *inclusive);
        }

        if let Some((val, inclusive)) = &self.upper {
            bounds = bounds.with_upper(val.to_flake_value(), *inclusive);
        }

        let typed =
            [&self.lower, &self.upper]
                .into_iter()
                .flatten()
                .find_map(|(val, _)| match val {
                    RangeValue::TypedString { datatype, .. } => Some(Arc::clone(datatype)),
                    _ => None,
                });
        if let Some(datatype) = typed {
            bounds = bounds.with_string_datatype(datatype);
        }

        Some(bounds)
    }
}

/// Extract object bounds for a pattern's object variable from a filter
///
/// Given a filter expression and a variable ID (typically the object variable
/// of a triple pattern), extracts range bounds that can be pushed down to
/// the scan operator.
///
/// # Returns
///
/// - `Some(ObjectBounds)` if the filter has range-safe constraints on the variable
/// - `None` if no pushdown is possible (not range-safe, wrong variable, etc.)
///
/// Extracts range-safe constraints from a filter expression for the given object variable and converts them to `ObjectBounds` for scan pushdown.
pub fn extract_object_bounds_for_var(
    filter: &Expression,
    object_var: VarId,
) -> Option<ObjectBounds> {
    if let Some(bounds) = term_component_constraint(filter, object_var) {
        return Some(bounds);
    }
    // Only proceed if filter is range-safe
    let constraints = extract_range_constraints(filter)?;

    // Find constraint for our object variable
    let constraint = constraints.into_iter().find(|c| c.var == object_var)?;

    // Check if the range is satisfiable
    if constraint.is_unsatisfiable() {
        // Unsatisfiable range means the query will return no results.
        // For now, return None (filter won't be pushed down, will filter to empty later).
        // A future optimization could short-circuit the entire query.
        return None;
    }

    constraint.to_object_bounds()
}

// =============================================================================
// Generalized Selectivity Scoring for All Pattern Types
// =============================================================================

/// A constant on one component of a triple-term variable — `PREDICATE(?t) =
/// <p>`, `sameTerm(SUBJECT(?t), <s>)`, `sameTerm(OBJECT(?t), "v"^^dt)` —
/// in either operand order, as bounds the scan enforces on the handle: the
/// predicate as one handle interval, the subject and object against the
/// handle's dictionary key. An object literal must come as a resolved
/// binding under `sameTerm`, which carries its datatype or tag; a plain
/// `=` on a literal is value equality and stays a filter.
fn term_component_constraint(filter: &Expression, object_var: VarId) -> Option<ObjectBounds> {
    let Expression::Call { func, args } = filter else {
        return None;
    };
    let same_term = match func {
        Function::SameTerm => true,
        Function::Eq => false,
        _ => return None,
    };
    if args.len() != 2 {
        return None;
    }
    let accessor = |e: &Expression| match e {
        Expression::Call { func, args }
            if args.len() == 1 && args[0] == Expression::Var(object_var) =>
        {
            match func {
                Function::TripleSubject | Function::TriplePredicate | Function::TripleObject => {
                    Some(func.clone())
                }
                _ => None,
            }
        }
        _ => None,
    };
    let (func, constant) = accessor(&args[0])
        .map(|f| (f, &args[1]))
        .or_else(|| accessor(&args[1]).map(|f| (f, &args[0])))?;
    match (func, constant) {
        (Function::TriplePredicate, Expression::Const(FlakeValue::Ref(sid))) => {
            Some(ObjectBounds::term_predicate(sid.clone()))
        }
        (Function::TripleSubject, Expression::Const(FlakeValue::Ref(sid))) => {
            Some(ObjectBounds::term_subject(sid.clone()))
        }
        (Function::TripleObject, Expression::Const(FlakeValue::Ref(sid))) => {
            Some(ObjectBounds::term_object(
                FlakeValue::Ref(sid.clone()),
                fluree_db_core::DatatypeConstraint::Explicit(
                    fluree_db_core::edge::id_datatype_sid(),
                ),
            ))
        }
        (Function::TripleObject, Expression::Resolved(b)) if same_term => match b.as_ref() {
            crate::binding::Binding::Lit { val, dtc, .. } => {
                Some(ObjectBounds::term_object(val.clone(), dtc.clone()))
            }
            _ => None,
        },
        _ => None,
    }
}

/// Cardinality estimate for a generalized pattern.
///
/// Each variant carries only the data meaningful for that category:
/// - `Source`: estimated row count
/// - `Expander`: expansion factor (>= 1.0)
/// - `Deferred`: no numeric payload
#[derive(Debug, Clone, PartialEq)]
pub enum PatternEstimate {
    /// Produces rows — estimated row count (Triple, VALUES, UNION, Subquery,
    /// IndexSearch, VectorSearch, GeoSearch, S2Search, Graph, PropertyPath,
    /// R2rml, Service)
    Source { row_count: f64 },
    /// Grows the stream via left-join — expansion factor (>= 1.0) (OPTIONAL)
    Expander { multiplier: f64 },
    /// FILTER, BIND, MINUS, EXISTS, NOT EXISTS — placed once ready
    Deferred,
}

impl PatternEstimate {
    /// Row count estimate (meaningful for Source; returns 0.0 otherwise).
    fn row_count(&self) -> f64 {
        match self {
            PatternEstimate::Source { row_count } => *row_count,
            _ => 0.0,
        }
    }

    /// Row multiplier (meaningful for Expander; returns 1.0 otherwise).
    fn multiplier(&self) -> f64 {
        match self {
            PatternEstimate::Expander { multiplier } => *multiplier,
            _ => 1.0,
        }
    }
}

/// Does this subquery body contain a constant anchor — a specific starting node
/// (`<const> p ?x`) or a property-value lookup that pins a subject
/// (`?x p <const>`, e.g. `?root id $personId`) — that bounds the traversal to a
/// small reachable set? Used to recognize an anchored `DISTINCT` producer (see
/// [`DISTINCT_SUBQUERY_PRODUCER_SELECTIVITY`]). A broad `?x rdf:type Class` is
/// NOT an anchor: it constrains membership, not a starting point.
fn subquery_body_has_constant_anchor(patterns: &[Pattern]) -> bool {
    patterns.iter().any(|p| match p {
        Pattern::Triple(tp) => {
            let const_subject = !matches!(tp.s, Ref::Var(_));
            let pins_subject = tp.o.as_var().is_none() && !tp.p.is_rdf_type();
            const_subject || pins_subject
        }
        Pattern::PropertyPath(pp) => {
            !matches!(pp.subject, Ref::Var(_)) || !matches!(pp.object, Ref::Var(_))
        }
        Pattern::Union(branches) => branches
            .iter()
            .any(|b| subquery_body_has_constant_anchor(b)),
        Pattern::Optional(ps) | Pattern::Graph { patterns: ps, .. } => {
            subquery_body_has_constant_anchor(ps)
        }
        Pattern::Subquery(inner) => subquery_body_has_constant_anchor(&inner.patterns),
        _ => false,
    })
}

/// Estimate a subquery's OUTPUT cardinality (what join ordering and the
/// hash-join driving estimate care about) — NOT the size of its internal scan.
///
/// - A scalar aggregate (implicit `GROUP BY`) emits exactly one row.
/// - A `DISTINCT` producer of a single var anchored by a constant in its body
///   (`WITH DISTINCT friend` over an `{id: $x}`-anchored traversal) emits the
///   projected distinct rows reachable from the anchor, not the body product —
///   estimated at [`DISTINCT_SUBQUERY_PRODUCER_SELECTIVITY`].
/// - Everything else keeps the body cardinality as an upper bound.
///
/// Used by [`estimate_pattern`] for join *ordering*, where a loose upper bound
/// is acceptable. The operator cost model takes the narrower
/// [`subquery_output_estimate_is_bounded`] gate before trusting this value (see
/// `SubqueryOperator::estimated_rows`), so an arbitrary subquery's body-cardinality
/// guess does not perturb downstream hash-join decisions.
pub(crate) fn estimate_subquery_output(sq: &SubqueryPattern, stats: Option<&StatsView>) -> f64 {
    let rows = match &sq.grouping {
        Some(Grouping::Implicit { .. }) => HIGHLY_SELECTIVE,
        _ if sq.distinct
            && sq.select.len() == 1
            && sq.limit.is_none()
            && subquery_body_has_constant_anchor(&sq.patterns) =>
        {
            DISTINCT_SUBQUERY_PRODUCER_SELECTIVITY
        }
        _ => estimate_branch_cardinality(&sq.patterns, stats),
    };
    // A LIMIT caps the output regardless of grouping.
    let rows = sq.limit.map_or(rows, |l| rows.min(l as f64));
    rows.max(HIGHLY_SELECTIVE)
}

/// Is [`estimate_subquery_output`] reliable enough to feed the operator cost
/// model (`SubqueryOperator::estimated_rows`, which seeds the downstream
/// hash-join driving estimate)?
///
/// True only for shapes whose output is bounded INDEPENDENT of body
/// cardinality:
/// - a scalar aggregate (implicit `GROUP BY`) — exactly one row;
/// - an anchored `DISTINCT` single-var producer — the intended hash-join seed;
/// - any subquery with an explicit `LIMIT` — a hard cap.
///
/// For everything else (a plain row-per-solution subquery, or an explicit
/// `GROUP BY` whose distinct-key count we cannot estimate) the value is just the
/// body cardinality — a fine upper bound for join *ordering* but too unreliable
/// to perturb hash-join cost decisions, so the operator keeps the conservative
/// `None`.
pub(crate) fn subquery_output_estimate_is_bounded(sq: &SubqueryPattern) -> bool {
    matches!(&sq.grouping, Some(Grouping::Implicit { .. }))
        || sq.limit.is_some()
        || (sq.distinct && sq.select.len() == 1 && subquery_body_has_constant_anchor(&sq.patterns))
}

/// Estimate cardinality for any pattern type.
///
/// The `bound_vars` parameter indicates which variables are already bound from
/// earlier patterns in the pipeline. For triple patterns this significantly
/// affects the estimate: a triple whose subject variable is already bound is a
/// per-subject lookup (cheap), not a full property scan (expensive).
pub fn estimate_pattern(
    pattern: &Pattern,
    bound_vars: &HashSet<VarId>,
    stats: Option<&StatsView>,
) -> PatternEstimate {
    match pattern {
        Pattern::Triple(tp) => PatternEstimate::Source {
            row_count: estimate_triple_row_count(tp, bound_vars, stats),
        },

        Pattern::ListView(lv) => PatternEstimate::Source {
            row_count: estimate_list_view_row_count(lv, bound_vars, stats),
        },

        Pattern::Values { rows, .. } => PatternEstimate::Source {
            row_count: rows.len() as f64,
        },

        Pattern::Union(branches) => {
            let total: f64 = branches
                .iter()
                .map(|branch| estimate_branch_cardinality(branch, stats))
                .sum();
            PatternEstimate::Source {
                row_count: total.max(HIGHLY_SELECTIVE),
            }
        }

        Pattern::Subquery(sq) => PatternEstimate::Source {
            row_count: estimate_subquery_output(sq, stats),
        },

        Pattern::Optional(_) => PatternEstimate::Expander { multiplier: 1.0 },

        // MINUS, EXISTS, and NOT EXISTS are order-sensitive: they must run
        // after all preceding patterns. The planner intercepts them before
        // calling estimate_pattern (see reorder_patterns), so in practice
        // these arms are only reached by direct callers like explain.rs.
        Pattern::Minus(_) | Pattern::Exists(_) | Pattern::NotExists(_) => PatternEstimate::Deferred,

        Pattern::Filter(_) | Pattern::Bind { .. } => PatternEstimate::Deferred,

        // UNWIND a runtime list — defer until the list expression's vars are
        // bound (it reads them per row), like a correlated Bind.
        Pattern::Unwind { .. } => PatternEstimate::Deferred,

        Pattern::IndexSearch(isp) => PatternEstimate::Source {
            row_count: isp.limit.map_or(DEFAULT_SEARCH_LIMIT, |l| l as f64),
        },

        Pattern::VectorSearch(vsp) => PatternEstimate::Source {
            row_count: vsp.limit.map_or(DEFAULT_SEARCH_LIMIT, |l| l as f64),
        },

        Pattern::GeoSearch(gsp) => PatternEstimate::Source {
            row_count: gsp.limit.map_or(DEFAULT_SEARCH_LIMIT, |l| l as f64),
        },

        Pattern::S2Search(s2p) => PatternEstimate::Source {
            row_count: s2p.limit.map_or(DEFAULT_SEARCH_LIMIT, |l| l as f64),
        },

        Pattern::Graph { name, patterns } => PatternEstimate::Source {
            row_count: estimate_graph_block(name, patterns, stats),
        },

        // A bound term is one dictionary decode; a bound subject or object is
        // a reverse-tree prefix range. Otherwise the link scan should bind the
        // term first, so this ranks after any real scan.
        Pattern::TermComponents(tc) => {
            let anchors = |c: &crate::ir::Component| match c {
                crate::ir::Component::Var(v) => bound_vars.contains(v),
                crate::ir::Component::Node(_) | crate::ir::Component::Literal(..) => true,
                crate::ir::Component::Any => false,
            };
            let anchored = anchors(&tc.subject) || anchors(&tc.object);
            let row_count = if bound_vars.contains(&tc.term) {
                HIGHLY_SELECTIVE
            } else if anchored {
                MODERATELY_SELECTIVE
            } else {
                FULL_SCAN
            };
            PatternEstimate::Source { row_count }
        }

        Pattern::PropertyPath(pp) => {
            // Anchored at a bound endpoint => a bounded closure from a fixed node,
            // not a full predicate scan. Estimating it as a world scan made reorder
            // drive a high-cardinality join predicate first (issue #1287).
            let anchored = |r: &Ref| match r {
                Ref::Var(v) => bound_vars.contains(v),
                _ => true, // constant Sid/Iri endpoint
            };
            let row_count = if anchored(&pp.subject) || anchored(&pp.object) {
                ANCHORED_PROPERTY_PATH_SELECTIVITY
            } else {
                DEFAULT_PROPERTY_SCAN_SELECTIVITY
            };
            PatternEstimate::Source { row_count }
        }

        // Anchored shortest-path must run after both endpoints are bound.
        // Defer it on its referenced (endpoint) vars, like a correlated
        // subquery, so reorder never hoists it ahead of its inputs.
        Pattern::ShortestPath(_) => PatternEstimate::Deferred,

        Pattern::R2rml(rp) => PatternEstimate::Source {
            // D7 (E1): a variable-predicate R2RML scan with NO pruning key (no
            // bound subject, class, or pinned TriplesMap) reads every row of
            // every TriplesMap it resolves — a full-source scan. Estimating it as
            // `FULL_SCAN` (not the default property-scan cost, which ties it with a
            // selective co-subject scan and leaves reorder's emit order) places it
            // LAST among co-subject R2RML scans, so it becomes the LIMIT-budgeted
            // correlated OUTER driven by the selective inner scan — the property-
            // scoped browse crawl that otherwise ran the wildcard unbudgeted and
            // DNF'd. A class-prune hint is no pruning key here: it narrows which
            // maps resolve, not the rows read, and the rewrite sets it on exactly
            // this wildcard (beside the star its class fused into), which must
            // still run last. Gated so OFF is byte-identical to the pre-fix
            // estimate.
            row_count: if crate::r2rml::property_var_budget_enabled()
                && rp.predicate_var.is_some()
                && rp.subject_constant.is_none()
                && rp.class_filter.is_none()
                && rp.triples_map_iri.is_none()
            {
                FULL_SCAN
            } else if rp.subject_constant.is_some() {
                // `<s> <p> ?o`: one subject's rows.
                MODERATELY_SELECTIVE
            } else if rp.object_constant.is_some() || !rp.star_constraints.is_empty() {
                // `?s <p> <const>` (alone, or a constant member of its star): the
                // equality the operator enforces keeps few of the rows. It must
                // rank ahead of a co-subject scan with no constant, because a
                // star whose maps are not proven to mint each subject once is
                // separate scans joined on the subject, and the scan that runs
                // FIRST drives the others: its rows are the child window each
                // later scan is read once per. Ordered the other way round, a
                // selective lookup over a 12M-row table read the table once per
                // 512K rows of the unselective scan.
                DEFAULT_BOUND_OBJECT_SELECTIVITY
            } else {
                DEFAULT_PROPERTY_SCAN_SELECTIVITY
            },
        },

        Pattern::Service(_) => PatternEstimate::Source {
            row_count: DEFAULT_SERVICE_ROW_COUNT,
        },

        // Placed by its subjects, not by cost: about an answer for each.
        Pattern::Lookup(_) => PatternEstimate::Expander { multiplier: 1.0 },

        // Edge-annotation patterns expand before planning; estimated by the
        // wrapped edge's cardinality as a first approximation.
        Pattern::EdgeAnnotation { edge, .. } => PatternEstimate::Source {
            row_count: estimate_triple_row_count(edge, bound_vars, stats),
        },

        // DefaultGraphSource wraps an expanded edge-annotation chain and
        // runs it once per default-graph source.
        Pattern::DefaultGraphSource { patterns, .. } => PatternEstimate::Source {
            row_count: estimate_branch_cardinality_from(patterns, bound_vars, stats),
        },
    }
}

/// Estimate cardinality for a sequence of patterns (UNION branch or subquery body).
///
/// Uses a context-aware multiplicative model: tracks which variables become bound as
/// each pattern is placed, so subsequent triples use the appropriate expansion factor
/// rather than standalone row counts.
pub fn estimate_branch_cardinality(patterns: &[Pattern], stats: Option<&StatsView>) -> f64 {
    estimate_branch_cardinality_from(patterns, &HashSet::new(), stats)
}

/// The statistics of the graphs a `GRAPH` block named `name` reads, when the
/// query's dataset spans ledgers and they are known
/// ([`StatsView::graph_scopes`]): the named member's for `GRAPH <iri>`, every
/// named member's merged for `GRAPH ?g`. `None` for any other query, or when
/// some graph the block can read has statistics that cannot speak for it.
fn graph_scope_stats<'a>(
    name: &crate::ir::GraphName,
    stats: Option<&'a StatsView>,
) -> Option<&'a StatsView> {
    let scopes = stats?.graph_scopes.as_deref()?;
    match name {
        crate::ir::GraphName::Iri(iri) => scopes.named.get(iri.as_ref()).map(Arc::as_ref),
        crate::ir::GraphName::Var(_) => scopes.any_named.as_deref(),
    }
}

/// The statistics to order `patterns` from. In a dataset spanning ledgers, a
/// group is ordered from its scopes' own statistics only when its answer
/// cannot depend on the order chosen ([`order_is_free`]); any other group is
/// ordered from the primary's, exactly as it was before scopes had statistics.
fn ordering_stats<'a>(patterns: &[Pattern], stats: Option<&'a StatsView>) -> Option<&'a StatsView> {
    let stats = stats?;
    match stats.graph_scopes.as_deref() {
        Some(scopes) if !order_is_free(patterns) => Some(&scopes.primary),
        _ => Some(stats),
    }
}

/// Whether every order the planner may give `patterns` answers the same.
///
/// A `GRAPH` block runs correlated with the rows before it, so it commutes
/// with them only when it binds every variable it reads on every row: a BIND
/// or FILTER reading an outer variable, an OPTIONAL, MINUS or sub-SELECT
/// inside the block, or a path that can match at zero length, answers by what
/// is bound when it runs. So a block qualifies only as triples, with FILTERs
/// over the variables those triples bind. Beside it, only what commutes with
/// it by itself (triples, VALUES without UNDEF) or is placed by the written
/// order or by variable readiness whatever the estimates are (FILTER, BIND,
/// OPTIONAL, MINUS, EXISTS) qualifies.
fn order_is_free(patterns: &[Pattern]) -> bool {
    patterns.iter().all(|pattern| match pattern {
        Pattern::Triple(_)
        | Pattern::Filter(_)
        | Pattern::Bind { .. }
        | Pattern::Optional(_)
        | Pattern::Minus(_)
        | Pattern::Exists(_)
        | Pattern::NotExists(_) => true,
        Pattern::Values { vars, rows } => {
            let bound: HashSet<VarId> =
                crate::ir::pattern::values_bound_in_every_row(vars, rows).collect();
            vars.iter().all(|v| bound.contains(v))
        }
        Pattern::Graph { patterns, .. } => graph_block_commutes(patterns),
        _ => false,
    })
}

/// [`order_is_free`] for a `GRAPH` block's own patterns.
fn graph_block_commutes(patterns: &[Pattern]) -> bool {
    let bound: HashSet<VarId> = patterns
        .iter()
        .filter(|p| matches!(p, Pattern::Triple(_)))
        .flat_map(Pattern::produced_vars)
        .collect();
    patterns.iter().all(|pattern| match pattern {
        Pattern::Triple(_) => true,
        Pattern::Filter(expr) => {
            let mut embeds_patterns = false;
            expr.for_each_embedded_patterns(&mut |_| embeds_patterns = true);
            !embeds_patterns && expr.referenced_vars().iter().all(|v| bound.contains(v))
        }
        _ => false,
    })
}

/// The rows a `GRAPH` block produces on its own.
///
/// A dataset spanning ledgers estimates the block from the statistics of the
/// graphs it reads ([`graph_scope_stats`]), and an "empty" verdict from them
/// stands: those graphs hold none of the predicate.
///
/// Otherwise the block keeps the query's statistics. For one ledger
/// `properties` is the cross-graph aggregate, so for the ledger's own named
/// graphs it is the same information the default graph is estimated from, and
/// dropping it would rank every inner triple at the unknown-scan default and
/// reorder native plans that mix default-graph triples with a `GRAPH <g>`
/// block.
///
/// The one verdict that does not carry over is "empty". The name may instead
/// be another ledger or a graph source, whose contents these statistics say
/// nothing about, and a predicate that is merely absent *here* would rank the
/// block as empty, place it first, and never let bound outer values seed it.
/// So an estimate that claims the block is empty is demoted to the statless
/// one, which reads as unknown. The cost is that a native named graph whose
/// predicate is genuinely absent ledger-wide is no longer short-circuited into
/// first place; that shape returns nothing either way. A `GRAPH ?g` block
/// takes the same demotion in a dataset spanning ledgers whose named graphs'
/// statistics are not all known; over one ledger its graphs are that ledger's
/// own, and "empty" is true of them.
fn estimate_graph_block(
    name: &crate::ir::GraphName,
    patterns: &[Pattern],
    stats: Option<&StatsView>,
) -> f64 {
    if let Some(scope) = graph_scope_stats(name, stats) {
        return estimate_branch_cardinality(patterns, Some(scope));
    }
    let spans_ledgers = stats.is_some_and(|s| s.graph_scopes.is_some());
    let with_stats = estimate_branch_cardinality(patterns, stats);
    let demote = matches!(name, crate::ir::GraphName::Iri(_)) || spans_ledgers;
    if !demote || with_stats > HIGHLY_SELECTIVE {
        with_stats
    } else {
        estimate_branch_cardinality(patterns, None)
    }
}

/// How much more a `GRAPH` block costs per row run downstream than as the
/// seed, in a dataset spanning ledgers. Downstream, it is a correlated
/// operator that plans and opens its inner block once per parent row
/// (`GraphOperator`); as the seed it runs once, and the pattern that would
/// have driven it becomes a join probe per block row. With the block and the
/// other candidate estimated alike (a label graph with a row per subject
/// under an unfiltered scan), the per-row plan and open decide: measured over
/// 500k rows (release build), the block seeding took 3.7 s and the other order 6.0 s.
const CORRELATED_GRAPH_ROW_COST: f64 = 2.0;

/// The rows a seed candidate is ranked by: its estimate, except that a
/// `GRAPH` block whose statistics are known in a dataset spanning ledgers
/// ([`graph_scope_stats`]) is ranked at its estimate over
/// [`CORRELATED_GRAPH_ROW_COST`], so it seeds unless another candidate is
/// clearly smaller. Only for the seed: once rows are bound, the block runs
/// per row wherever it is placed.
fn seed_rank_rows(pattern: &Pattern, row_count: f64, stats: Option<&StatsView>) -> f64 {
    match pattern {
        Pattern::Graph { name, .. } if graph_scope_stats(name, stats).is_some() => {
            row_count / CORRELATED_GRAPH_ROW_COST
        }
        _ => row_count,
    }
}

/// [`estimate_branch_cardinality`] with variables already bound by the
/// enclosing scope — the first triple's estimate then reflects those bindings
/// instead of its standalone row count.
pub(crate) fn estimate_branch_cardinality_from(
    patterns: &[Pattern],
    outer_bound: &HashSet<VarId>,
    stats: Option<&StatsView>,
) -> f64 {
    if patterns.is_empty() {
        return HIGHLY_SELECTIVE;
    }

    let mut bound_vars: HashSet<VarId> = outer_bound.clone();

    // Separate triples from non-triples
    let mut triples: Vec<&TriplePattern> = Vec::new();
    let mut non_triple_estimate: f64 = HIGHLY_SELECTIVE;
    // Did any non-triple pattern contribute a real row count (as opposed to an
    // Expander/Deferred that says nothing about absolute cardinality)?
    //
    // `Service` is excluded on purpose. Its `DEFAULT_SERVICE_ROW_COUNT` is a
    // placement sentinel — `FULL_SCAN`, chosen to sort remote calls last — not
    // knowledge of how many rows the endpoint returns. Counting it here would
    // read "unknown, and expensive" as "known to be big" and let a triple-free
    // SERVICE branch skip the unknown-scan default, which is the opposite of
    // what that constant is for.
    let mut has_sized_source = false;

    for p in patterns {
        match p {
            Pattern::Triple(tp) => triples.push(tp),
            Pattern::Filter(_) | Pattern::Bind { .. } => {
                // Filters/binds don't change cardinality estimate significantly
            }
            other => {
                if let PatternEstimate::Source { row_count } =
                    estimate_pattern(other, &bound_vars, stats)
                {
                    non_triple_estimate *= row_count.max(HIGHLY_SELECTIVE);
                    if !matches!(other, Pattern::Service(_)) {
                        has_sized_source = true;
                    }
                }
                for v in other.produced_vars() {
                    bound_vars.insert(v);
                }
            }
        }
    }

    if triples.is_empty() {
        // A branch made ONLY of sized sources already knows its own cardinality —
        // multiplying by the unknown-scan default would invent rows that are not
        // there. This is the common shape of a chained UNION: `{A} UNION {B} UNION
        // {C}` nests as `Union([[Union([[A],[B]])], [C]])`, so the outer branch
        // holding the inner UNION has no triples of its own. Scaling it by
        // DEFAULT_PROPERTY_SCAN_SELECTIVITY put a 30-row union at 20M rows, which
        // pushed it behind every real scan; the correlated UnionOperator then
        // rebuilt and re-ran all three branches once per driving row.
        //
        // With no sized source (only OPTIONAL/MINUS/FILTER/BIND) nothing is known,
        // so the unknown-scan default still applies.
        return if has_sized_source {
            non_triple_estimate.max(HIGHLY_SELECTIVE)
        } else {
            DEFAULT_PROPERTY_SCAN_SELECTIVITY * non_triple_estimate
        };
    }

    // Sort triples by standalone row count for initial ordering (most selective first)
    let empty_bound: HashSet<VarId> = HashSet::new();
    let mut sorted_triples: Vec<&TriplePattern> = triples;
    sorted_triples.sort_by(|a, b| {
        let ea = estimate_triple_row_count(a, &empty_bound, stats);
        let eb = estimate_triple_row_count(b, &empty_bound, stats);
        ea.partial_cmp(&eb).unwrap_or(std::cmp::Ordering::Equal)
    });

    // Start with most selective triple (standalone estimate — nothing bound yet)
    let first = sorted_triples[0];
    let mut running = estimate_triple_row_count(first, &bound_vars, stats);
    for v in first.produced_vars() {
        bound_vars.insert(v);
    }

    // Multiplicative model: each subsequent triple's contribution depends on
    // which variables are now bound from previous triples
    for tp in sorted_triples.iter().skip(1) {
        let expansion = estimate_triple_row_count(tp, &bound_vars, stats);
        running *= expansion;
        for v in tp.produced_vars() {
            bound_vars.insert(v);
        }
    }

    (running * non_triple_estimate).max(HIGHLY_SELECTIVE)
}

/// Check if a general pattern shares any variables with the bound set.
pub fn pattern_shares_variables(pattern: &Pattern, bound_vars: &HashSet<VarId>) -> bool {
    pattern
        .referenced_vars()
        .iter()
        .any(|v| bound_vars.contains(v))
}

/// Try to nest a deferred pattern into a compound pattern's inner lists.
///
/// Returns `true` if the pattern was nested, `false` if the pattern is not
/// a supported compound type or (for UNION) none of the deferred pattern's
/// required variables appear in every branch.
///
/// For UNION the deferred pattern is cloned into every branch, but only if
/// at least one required variable appears in the intersection of all branch
/// variable sets.  Variables from prior patterns are already bound in the
/// parent scope and available inside each branch, so only the UNION-specific
/// variables need the intersection check.
///
/// For Graph and Service the deferred pattern is nested only when it reads
/// nothing but its row ([`Pattern::reads_dataset`]): the body runs against
/// another graph or endpoint, and a pattern nested there would read that one
/// instead of its own group's. A pattern that reads the graph or endpoint
/// variable of a `GRAPH ?g` / `SERVICE ?e` stays outside too: that variable
/// is bound only outside the body. So does one that would read another row in
/// a `GRAPH`, there or in a UNION branch: [`reads_differ_in_graph`], where
/// `before` is what the group has placed ahead of `compound`.
fn try_nest_deferred(
    compound: &mut Pattern,
    deferred: &DeferredPattern,
    before: &[Pattern],
) -> bool {
    if matches!(compound, Pattern::Graph { .. } | Pattern::Service(_))
        && deferred.pattern.reads_dataset()
    {
        return false;
    }
    // The graph or endpoint variable is not in scope inside its own body: the
    // operator joins it at merge time, so a pattern that reads it stays
    // outside, where it is bound.
    let scoped_var = match compound {
        Pattern::Graph {
            name: crate::ir::GraphName::Var(g),
            ..
        } => Some(*g),
        Pattern::Service(sp) => match &sp.endpoint {
            crate::ir::ServiceEndpoint::Var(e) => Some(*e),
            crate::ir::ServiceEndpoint::Iri(_) => None,
        },
        _ => None,
    };
    if scoped_var.is_some_and(|v| deferred.pattern.referenced_vars().contains(&v)) {
        return false;
    }
    if reads_differ_in_graph(compound, &deferred.pattern, before) {
        return false;
    }
    match compound {
        Pattern::Union(branches) => {
            let produced_in_every_branch = branches
                .iter()
                .map(|b| crate::ir::pattern::produced_vars_of(b))
                .reduce(|mut union_vars, branch_vars| {
                    union_vars.retain(|v| branch_vars.contains(v));
                    union_vars
                })
                .unwrap_or_default();
            if !deferred
                .required_vars
                .iter()
                .any(|v| produced_in_every_branch.contains(v))
            {
                return false;
            }
            for branch in branches.iter_mut() {
                branch.push(deferred.pattern.clone());
            }
            true
        }
        Pattern::Graph { patterns, .. } => {
            patterns.push(deferred.pattern.clone());
            true
        }
        Pattern::Service(sp) => {
            sp.patterns.push(deferred.pattern.clone());
            true
        }
        _ => false,
    }
}

/// Whether `deferred` would read another row inside a `GRAPH` of `compound`
/// than beside it, after the patterns `before`. See [`either_side_may_bind`].
/// The row a group is seeded with is not among `before`: a filter written in a
/// UNION branch is the branch's own, and does not read the row outside it.
fn reads_differ_in_graph(compound: &Pattern, deferred: &Pattern, before: &[Pattern]) -> bool {
    match compound {
        Pattern::Graph { patterns, .. } => {
            let reads = deferred.referenced_vars();
            either_side_may_bind(patterns, &reads, |v| {
                before.iter().any(|p| p.produced_vars().contains(&v))
            })
        }
        Pattern::Union(branches) => branches
            .iter()
            .flatten()
            .any(|p| reads_differ_in_graph(p, deferred, before)),
        _ => false,
    }
}

/// Whether an outer row can bind one of `reads` (`outer`) that `block` can
/// leave unbound. Beside the block a pattern reads the outer row's value there;
/// inside a block that is run once for many outer rows, it reads none.
pub(crate) fn either_side_may_bind(
    block: &[Pattern],
    reads: &[VarId],
    outer: impl Fn(VarId) -> bool,
) -> bool {
    let mut either = reads
        .iter()
        .filter(|v| block.iter().any(|p| p.produced_vars().contains(v)) && outer(**v))
        .peekable();
    if either.peek().is_none() {
        return false;
    }
    let certain: HashSet<VarId> = block
        .iter()
        .flat_map(|p| must_bind_vars(p, BindTargets::MayBeUnbound))
        .collect();
    either.any(|v| !certain.contains(v))
}

// =============================================================================
// Generalized Pattern Reordering
// =============================================================================

/// A pattern annotated with its original position in the input list.
///
/// `orig_index` is used as a deterministic tiebreaker when two patterns have
/// equal selectivity estimates, preserving the user's original ordering.
struct RankedPattern {
    orig_index: usize,
    pattern: Pattern,
    /// Original indices of patterns this one must not be placed before — the
    /// left-join ordering barrier (see [`left_join_order_barriers`]). Empty
    /// unless an OPTIONAL in the group shares a not-yet-certain variable with it.
    after_indices: Vec<usize>,
    /// The inner predicate a sibling filter pins on this link triple's term
    /// (see [`link_triple_pin`]).
    link_pin: Option<Sid>,
}

impl RankedPattern {
    fn estimate(&self, bound_vars: &HashSet<VarId>, stats: Option<&StatsView>) -> PatternEstimate {
        estimate_pinned(&self.pattern, self.link_pin.as_ref(), bound_vars, stats)
    }
}

/// [`estimate_pattern`], except that a link scan `?r rdf:reifies ?t` whose
/// term a filter pins to inner predicate `pin` reads only that predicate's
/// handle interval: its live links, not every link.
fn estimate_pinned(
    pattern: &Pattern,
    pin: Option<&Sid>,
    bound_vars: &HashSet<VarId>,
    stats: Option<&StatsView>,
) -> PatternEstimate {
    if let (Some(pin), Some(stats), Pattern::Triple(tp)) = (pin, stats, pattern) {
        if classify_pattern(tp, bound_vars) == PatternType::PropertyScan {
            if let Some(links) = stats.link_count(pin) {
                return PatternEstimate::Source {
                    row_count: links as f64,
                };
            }
        }
    }
    estimate_pattern(pattern, bound_vars, stats)
}

/// The inner predicates a group's filters pin on its term variables.
pub fn link_pins(patterns: &[Pattern]) -> HashMap<VarId, Sid> {
    patterns
        .iter()
        .filter_map(|p| match p {
            Pattern::Filter(expr) => term_predicate_pin(expr),
            _ => None,
        })
        .collect()
}

/// [`estimate_pattern`] for a pattern of a group whose filters pin `pins`.
pub fn estimate_in_group(
    pattern: &Pattern,
    pins: &HashMap<VarId, Sid>,
    bound_vars: &HashSet<VarId>,
    stats: Option<&StatsView>,
) -> PatternEstimate {
    estimate_pinned(
        pattern,
        link_triple_pin(pattern, pins).as_ref(),
        bound_vars,
        stats,
    )
}

/// The inner predicate `sameTerm(PREDICATE(?t), <p>)` pins on term variable
/// `?t`, as the link lowering writes it.
fn term_predicate_pin(filter: &Expression) -> Option<(VarId, Sid)> {
    let Expression::Call { args, .. } = filter else {
        return None;
    };
    let var = args.iter().find_map(|arg| match arg {
        Expression::Call {
            func: Function::TriplePredicate,
            args,
        } => match args.as_slice() {
            [Expression::Var(v)] => Some(*v),
            _ => None,
        },
        _ => None,
    })?;
    term_component_constraint(filter, var)?
        .term_predicate
        .map(|p| (var, p))
}

/// The pinned inner predicate of a link triple `?r rdf:reifies ?t`.
fn link_triple_pin(pattern: &Pattern, pins: &HashMap<VarId, Sid>) -> Option<Sid> {
    let Pattern::Triple(tp) = pattern else {
        return None;
    };
    let Ref::Sid(p) = &tp.p else {
        return None;
    };
    if !fluree_db_core::is_rdf_reifies(p) {
        return None;
    }
    pins.get(&tp.o.as_var()?).cloned()
}

/// A deferred pattern (FILTER/BIND) with pre-computed input variables.
///
/// `required_vars` is the set of variables that must be bound before this
/// pattern can execute. For FILTER this is all referenced variables; for BIND
/// it is the expression's variables (the target variable is an output).
struct DeferredPattern {
    orig_index: usize,
    required_vars: HashSet<VarId>,
    pattern: Pattern,
    /// May this pattern be nested INTO a preceding compound (UNION / GRAPH /
    /// SERVICE) once it becomes ready — see [`try_nest_deferred`]?
    ///
    /// True for the dependency-placed FILTER/BIND/subquery cases, where nesting
    /// is the whole point (filter pushdown into each branch). The VALUES barrier
    /// sets it false.
    ///
    /// **Defensive, not load-bearing today, and deliberately untested.** No
    /// reachable plan needs it: a barriered VALUES' `required_vars` contains the
    /// left-join-introduced variable, and by the barrier's own precondition
    /// nothing ahead of that left join binds it — so the VALUES cannot become
    /// ready until the OPTIONAL has been placed, at which point
    /// `drain_ready_deferred` sees the OPTIONAL as `result.last()` and
    /// `try_nest_deferred` rejects it anyway. Flipping this flag leaves every
    /// suite green. It is kept as a cheap invariant guard in case
    /// `required_vars` is ever narrowed, NOT because it closes an observed
    /// route — please don't read a missing test here as missing coverage.
    nestable: bool,
    /// Original indices of patterns this one must not be placed before.
    ///
    /// `required_vars` is a variable-readiness test, so it cannot express "stay
    /// behind THIS pattern": any sibling binding the same variable satisfies it.
    /// The VALUES barrier needs the positional form — a UNION branch binding
    /// `?b` otherwise drains the VALUES before the OPTIONAL that introduces `?b`
    /// is placed at all. Empty for every dependency-placed deferral.
    after_indices: Vec<usize>,
    /// For FILTER, EXISTS, NOT EXISTS, BIND and UNWIND: who binds each variable
    /// the pattern reads (see [`attach_filter_binders`]). Empty for everything
    /// else.
    binders: Vec<VarBinders>,
}

/// The patterns in a group that bind one variable a filter reads.
///
/// A variable can be in the schema while unbound on some rows: VALUES with
/// UNDEF, an OPTIONAL, or one UNION branch leaves it unbound, and a later
/// pattern may still fill it in. A filter applies to its whole group, so it
/// must see the value those rows end up with. That value is settled once a
/// pattern binding the variable on every row has been placed, or once every
/// pattern that can bind it has.
struct VarBinders {
    every_row: Vec<usize>,
    any: Vec<usize>,
}

impl VarBinders {
    fn settled(&self, placed: &HashSet<usize>) -> bool {
        self.every_row.iter().any(|i| placed.contains(i))
            || self.any.iter().all(|i| placed.contains(i))
    }
}

/// Fill [`DeferredPattern::binders`] for each deferred FILTER, EXISTS, NOT
/// EXISTS, BIND and UNWIND: one [`VarBinders`] per variable it reads that
/// another pattern in the group binds, by original index. SPARQL applies a
/// FILTER to its group wherever it is written (§18.2.2.6), so binders written
/// after it count too. BIND and UNWIND are placed by their dependencies rather
/// than where they are written, so they wait on the same binders; otherwise a
/// VALUES UNDEF column lets them run before the triple that actually binds the
/// variable.
///
/// What a pattern reads is [`deferred_required_vars`]. A BIND or UNWIND target
/// is an output: a pattern that also binds it joins on the value the BIND or
/// UNWIND produces, so it is not a binder to wait for. An UNWIND held behind
/// one overwrites the value that pattern bound.
///
/// `seed_bound_in_every_row` are the seed variables no pattern can change;
/// any other seed variable may be unbound on some rows and gets binders too.
fn attach_filter_binders(
    deferred: &mut [DeferredPattern],
    patterns: &[Pattern],
    seed_bound_in_every_row: &HashSet<VarId>,
) {
    let waits_for_binders = |p: &Pattern| {
        matches!(
            p,
            Pattern::Filter(_)
                | Pattern::Exists(_)
                | Pattern::NotExists(_)
                | Pattern::Bind { .. }
                | Pattern::Unwind { .. }
        ) || crate::lookup::any_lookup(std::slice::from_ref(p))
    };
    if !deferred.iter().any(|dp| waits_for_binders(&dp.pattern)) {
        return;
    }
    let produced: Vec<Vec<VarId>> = patterns.iter().map(Pattern::produced_vars).collect();
    let mut every_row_vars: Vec<Option<HashSet<VarId>>> = vec![None; patterns.len()];
    for dp in deferred
        .iter_mut()
        .filter(|dp| waits_for_binders(&dp.pattern))
    {
        let mut reads = match dp.pattern.order_role() {
            OrderRole::Join | OrderRole::LeftJoin
                if crate::lookup::any_lookup(std::slice::from_ref(&dp.pattern)) =>
            {
                dp.required_vars.iter().copied().collect()
            }
            _ => deferred_required_vars(&dp.pattern),
        };
        reads.sort_unstable();
        reads.dedup();
        for v in reads {
            if seed_bound_in_every_row.contains(&v) {
                continue;
            }
            let any: Vec<usize> = (0..patterns.len())
                .filter(|&j| j != dp.orig_index && produced[j].contains(&v))
                .collect();
            if any.is_empty() {
                continue;
            }
            let every_row = any
                .iter()
                .copied()
                .filter(|&j| {
                    every_row_vars[j]
                        .get_or_insert_with(|| must_bind_vars(&patterns[j], BindTargets::Bound))
                        .contains(&v)
                })
                .collect();
            dp.binders.push(VarBinders { every_row, any });
        }
    }
}

/// How [`must_bind_vars`] counts the target of a BIND.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BindTargets {
    /// Bound on every row. Subquery correlation needs this: a variable a
    /// WITH-pipeline BIND produces is the subquery's own, not an input.
    Bound,
    /// Unbound on a row whose expression errors, so not bound on every row.
    MayBeUnbound,
}

/// Variables `pattern` binds in **every** solution it emits.
///
/// [`Pattern::produced_vars`] is a MAY-bind set and must not be used for this
/// question: it unions a `UNION`'s branches (`ir/pattern.rs`) and recurses
/// straight through a nested `Optional`. Reading it as "already bound" is what
/// let a variable bound in only ONE union branch suppress
/// [`values_optional_barrier_indices`] for a later sibling OPTIONAL that
/// genuinely introduces it — the barrier stopped firing and #1690 came back one
/// UNION away from the shape it was written for.
///
/// **`Bind` is the one may-bind variant, so callers choose ([`BindTargets`]).**
/// `Pattern::Bind` binds nothing on a row whose expression errors — `bind.rs`
/// yields `Binding::Unbound`. [`subquery_correlation_vars`] counts it anyway: a
/// variable the subquery produces through a WITH-pipeline binder must not be
/// read as an external correlation, or the subquery is deferred on a variable
/// only it can bind. Join-chain placement does not count it (see
/// `where_plan::build_where_operators_seeded_with_needed`). The barrier and
/// binder sites here still count it, so a BIND-then-OPTIONAL lead can fabricate
/// exactly as a UNION lead does; tightening them changes placement and wants
/// its own tests.
///
/// Shared with [`subquery_correlation_vars`], which needs the same rule to
/// decide whether a shared SELECT-list variable is a join key or a correlation
/// input — it used to state it as an inline `matches!` allow-list.
pub(crate) fn must_bind_vars(pattern: &Pattern, bind_targets: BindTargets) -> HashSet<VarId> {
    let all = |patterns: &[Pattern]| -> HashSet<VarId> {
        patterns
            .iter()
            .flat_map(|p| must_bind_vars(p, bind_targets))
            .collect()
    };
    match pattern {
        // A left join binds nothing unconditionally.
        Pattern::Optional(_) => HashSet::new(),
        // Pure row filters introduce no bindings at all.
        Pattern::Filter(_) | Pattern::Minus(_) | Pattern::Exists(_) | Pattern::NotExists(_) => {
            HashSet::new()
        }
        // A UNION guarantees only what EVERY branch guarantees.
        Pattern::Union(branches) => branches
            .iter()
            .map(|branch| all(branch))
            .reduce(|mut acc, branch_vars| {
                acc.retain(|v| branch_vars.contains(v));
                acc
            })
            .unwrap_or_default(),
        // Containers: whatever their body guarantees. A `GRAPH ?g` that emits a
        // row has always bound `?g`.
        Pattern::Graph { name, patterns } => {
            let mut vars = all(patterns);
            if let crate::ir::GraphName::Var(v) = name {
                vars.insert(*v);
            }
            vars
        }
        Pattern::Lookup(block) => {
            let mut vars = all(&block.patterns);
            if let crate::ir::GraphName::Var(v) = &block.name {
                vars.insert(*v);
            }
            vars
        }
        Pattern::DefaultGraphSource { patterns } => all(patterns),
        Pattern::Service(sp) => all(&sp.patterns),
        // A subquery exposes only its SELECT list, and only the members of it
        // its own body binds unconditionally.
        Pattern::Subquery(sq) => {
            let body = all(&sq.patterns);
            sq.select
                .iter()
                .copied()
                .filter(|v| body.contains(v))
                .collect()
        }
        Pattern::EdgeAnnotation {
            edge,
            annotation,
            body,
            term,
        } => {
            let mut vars: HashSet<VarId> = edge.produced_vars().into_iter().collect();
            if let Ref::Var(v) = annotation {
                vars.insert(*v);
            }
            vars.insert(*term);
            vars.extend(all(body));
            vars
        }
        // A constant table guarantees only the columns with no UNDEF cell. Both
        // surfaces lower `UNDEF` to `Binding::Unbound` — SPARQL in
        // `lower_values_pattern`, JSON-LD in `lower_values_cell` — so such a
        // column does not bind its variable in every row, and a leading
        // `VALUES (?s ?f) { (ex:alice UNDEF) … }` otherwise recorded `?f` as
        // required-bound and SUPPRESSED the barrier for a following OPTIONAL
        // that genuinely introduces it. Same suppressor class as the UNION
        // above, and UNDEF-in-VALUES is the parameterized-query idiom #1690
        // names as its motivating usage, so it is not a corner.
        //
        // A zero-row table is vacuously must-bind on every column: it emits no
        // solutions at all (the missing-predicate sentinel in `parse/lower.rs`
        // and `empty_path_result` are both this). Cypher's WITH-pipeline
        // binders never emit `Unbound`, so this narrowing cannot reach the
        // `self_produced` set [`subquery_correlation_vars`] builds for them.
        Pattern::Values { vars, rows } => {
            crate::ir::pattern::values_bound_in_every_row(vars, rows).collect()
        }
        Pattern::Bind { var, .. } => match bind_targets {
            BindTargets::Bound => HashSet::from([*var]),
            BindTargets::MayBeUnbound => HashSet::new(),
        },
        // Every solution these emit carries their produced vars.
        Pattern::Triple(_)
        | Pattern::ListView(_)
        | Pattern::Unwind { .. }
        | Pattern::PropertyPath(_)
        | Pattern::TermComponents(_)
        | Pattern::ShortestPath(_)
        | Pattern::IndexSearch(_)
        | Pattern::VectorSearch(_)
        | Pattern::R2rml(_)
        | Pattern::GeoSearch(_)
        | Pattern::S2Search(_) => pattern.produced_vars().into_iter().collect(),
    }
}

/// Variables a **left join** inside `pattern` can introduce — bound in some of
/// its solutions and left UNBOUND in others because an `OPTIONAL` produced them.
/// Recurses through every container that shares the enclosing solution pipeline,
/// so an OPTIONAL nested in a preceding `GRAPH`/`SERVICE`/`UNION` counts too.
///
/// A `UNION` that merely binds a variable on one branch is deliberately NOT
/// included. `Join` is commutative, so a VALUES hoisted past a UNION still meets
/// the other branch's rows with the variable unbound, and they still adopt the
/// value — same answer. Only a left join reorders into a different query, which
/// is why this is narrower than "may-bind minus must-bind".
///
/// A `Subquery` contributes the SELECT-list variables its body does not bind
/// unconditionally: the same conditional-output shape reached through the
/// subquery's outward schema.
fn left_join_introduced_vars(pattern: &Pattern, out: &mut HashSet<VarId>) {
    match pattern {
        Pattern::Optional(inner) => {
            // `produced_vars` recurses, so nested containers inside the OPTIONAL
            // are covered — everything it binds is conditional on the left join.
            out.extend(inner.iter().flat_map(super::ir::Pattern::produced_vars));
        }
        Pattern::Union(branches) => {
            for p in branches.iter().flatten() {
                left_join_introduced_vars(p, out);
            }
        }
        Pattern::Graph { patterns, .. } | Pattern::DefaultGraphSource { patterns } => {
            for p in patterns {
                left_join_introduced_vars(p, out);
            }
        }
        Pattern::Service(sp) => {
            for p in &sp.patterns {
                left_join_introduced_vars(p, out);
            }
        }
        Pattern::Lookup(block) => {
            for p in &block.patterns {
                left_join_introduced_vars(p, out);
            }
        }
        Pattern::Subquery(sq) => {
            let body = must_bind_vars(pattern, BindTargets::Bound);
            out.extend(sq.select.iter().copied().filter(|v| !body.contains(v)));
        }
        Pattern::EdgeAnnotation { body, .. } => {
            for p in body {
                left_join_introduced_vars(p, out);
            }
        }
        // These bind nothing in the enclosing pipeline, whatever they hold.
        Pattern::Filter(_) | Pattern::Minus(_) | Pattern::Exists(_) | Pattern::NotExists(_) => {}
        // No pattern list inside.
        Pattern::Triple(_)
        | Pattern::ListView(_)
        | Pattern::Bind { .. }
        | Pattern::Unwind { .. }
        | Pattern::Values { .. }
        | Pattern::PropertyPath(_)
        | Pattern::TermComponents(_)
        | Pattern::ShortestPath(_)
        | Pattern::IndexSearch(_)
        | Pattern::VectorSearch(_)
        | Pattern::R2rml(_)
        | Pattern::GeoSearch(_)
        | Pattern::S2Search(_) => {}
    }
}

/// Which preceding patterns must a `VALUES` at this position stay behind?
///
/// Returns the original indices of every preceding pattern that *introduces* one
/// of the VALUES variables through a left join — binds it where nothing ahead of
/// that left join already did. Empty means the VALUES is free to be reordered.
///
/// These are POSITIONAL blockers, deliberately, because `required_vars` alone is
/// not enough: it is a variable-readiness test, so a sibling that happens to bind
/// the same variable (a UNION branch, say) satisfies it and drains the VALUES
/// before the OPTIONAL has been placed at all. The barrier has to name the
/// pattern, not just the variable.
///
/// `Join(LeftJoin(P, O), V)` and `LeftJoin(Join(P, V), O)` are the same query
/// only when `V` binds nothing `O` introduces. When `O` does introduce one of
/// `V`'s variables, hoisting `V` seeds that variable before the left join even
/// runs; the left join then matches on the seeded value and — being a left join,
/// so dropping nothing — lets every driving row out carrying it (#1690).
///
/// A variable already bound ahead of the OPTIONAL is deliberately NOT counted:
/// there the OPTIONAL only *restricts* a required variable, and restricting a
/// required variable commutes across the left join. So `VALUES ?ev` over an
/// `?ev` a preceding triple binds keeps its seed, and with it the
/// exact-cardinality seed race that `values_seed_beats_disconnected_class_anchor`
/// pins (the 21k-row UNWIND cliff). "Already bound" here means
/// [`must_bind_vars`], never `produced_vars` — see that function's note.
///
/// The whole table defers as a unit when ANY of its variables is introduced this
/// way: a multi-var `VALUES (?ev ?f)` with `?ev` required-bound gives up the
/// seed on `?ev` too, because the table has to join above the OPTIONAL as one
/// pattern. Recovering that seed means splitting it into a semi-join on the
/// required-bound projection plus the full join above the OPTIONAL — a real
/// design addition, deliberately left out of the fix.
fn values_optional_barrier_indices(
    values_vars: &[VarId],
    preceding: &[Pattern],
    seed_bound_in_every_row: &HashSet<VarId>,
) -> Vec<usize> {
    let mut blockers = Vec::new();
    if values_vars.is_empty() {
        return blockers;
    }
    let wanted: HashSet<VarId> = values_vars.iter().copied().collect();
    // Variables bound REQUIREDLY before the pattern under test.
    let mut required_before: HashSet<VarId> = seed_bound_in_every_row.clone();
    for (i, p) in preceding.iter().enumerate() {
        let mut introduced = HashSet::new();
        left_join_introduced_vars(p, &mut introduced);
        if introduced
            .iter()
            .any(|v| wanted.contains(v) && !required_before.contains(v))
        {
            blockers.push(i);
        }
        required_before.extend(must_bind_vars(p, BindTargets::Bound));
    }
    blockers
}

/// Which earlier patterns must each pattern stay behind, because a left join or a
/// MINUS between them does not commute?
///
/// Inner joins commute; a left join does not. For an OPTIONAL `O` and another
/// pattern `P` in the same group, with `A` the patterns written before the
/// earlier of the two, reordering them is sound only when every variable they
/// share is certainly bound by `A`:
///
/// - `P` after `O` hoisted above it: `LeftJoin(A, O) ⋈ P` becomes
///   `LeftJoin(A ⋈ P, O)`. If `P` binds a variable only `O` would otherwise
///   supply, the left join then matches against it and keeps every row it fails
///   on — a fabricated binding (#1924).
/// - `P` before `O` sunk below it: the same identity read the other way.
/// - Two OPTIONALs: `LeftJoin(LeftJoin(A, O1), O2)` and the swapped form differ
///   when both can bind a shared variable (#1925).
///
/// The result maps each original index to the earlier indices it must follow.
/// Every edge points from a later index to an earlier one, so the constraints
/// are acyclic and always satisfiable by the written order.
///
/// A variable certainly bound before the earlier pattern ([`must_bind_vars`])
/// is exempt: the OPTIONAL only restricts it there, and restricting a required
/// variable commutes. That is the well-designed case — every variable an
/// OPTIONAL shares with the rest of its group is bound by a required pattern
/// written before it — so such groups get no barrier and keep their plans.
/// The first required binder of each such variable does get one (nothing binds
/// the variable before it), which keeps it ahead of the OPTIONAL and so makes
/// the exemption hold in the reordered plan too.
///
/// A FILTER, EXISTS or NOT EXISTS is never the earlier side: it constrains the
/// whole group wherever it is written, so an OPTIONAL after it must not be held
/// behind it. It waits for the OPTIONAL instead (see [`VarBinders`]).
///
/// A MINUS is the earlier side for a pattern that binds one of its variables. It
/// removes the rows that agree with one of its solutions on the variables that both
/// bind, so `Minus(A, M) ⋈ P` and `Minus(A ⋈ P, M)` differ when `P` binds one that `A`
/// leaves unbound: that value can disagree, and the row is kept, or be the only one
/// they share, and the row is removed. What `M` only reads, as in a FILTER, is not
/// compared. A MINUS as the later side needs no edge: `reorder_patterns` keeps it
/// behind every pattern before it that binds something. One with nothing of the kind
/// before it is placed once its own variables are bound, and holds nothing back.
pub(crate) fn left_join_order_barriers(
    patterns: &[Pattern],
    seed_bound_in_every_row: &HashSet<VarId>,
) -> Vec<Vec<usize>> {
    let mut barriers: Vec<Vec<usize>> = vec![Vec::new(); patterns.len()];
    if !patterns.iter().any(|p| p.order_role().is_positional()) {
        return barriers;
    }
    let vars: Vec<HashSet<VarId>> = patterns
        .iter()
        .map(|p| p.referenced_vars().into_iter().collect())
        .collect();
    let mut certain_before: HashSet<VarId> = seed_bound_in_every_row.clone();
    let mut binds_before = false;
    for (i, earlier) in patterns.iter().enumerate() {
        if let Pattern::Minus(inner) = earlier {
            let mut compared: HashSet<VarId> =
                inner.iter().flat_map(Pattern::produced_vars).collect();
            compared.retain(|v| !certain_before.contains(v));
            for (j, later) in patterns.iter().enumerate().skip(i + 1) {
                if binds_before && later.produced_vars().iter().any(|v| compared.contains(v)) {
                    barriers[j].push(i);
                }
            }
        } else if !matches!(
            earlier.order_role(),
            OrderRole::GroupFilter | OrderRole::GroupTest
        ) {
            let earlier_is_optional = earlier.order_role() == OrderRole::LeftJoin;
            for (j, later) in patterns.iter().enumerate().skip(i + 1) {
                if !earlier_is_optional && later.order_role() != OrderRole::LeftJoin {
                    continue;
                }
                if vars[i]
                    .intersection(&vars[j])
                    .any(|v| !certain_before.contains(v))
                {
                    barriers[j].push(i);
                }
            }
        }
        certain_before.extend(must_bind_vars(earlier, BindTargets::Bound));
        binds_before |= !earlier.produced_vars().is_empty();
    }
    barriers
}

/// Move out the candidates whose ordering barrier is not yet satisfied, so the
/// placement functions only see placeable patterns. Restore them with
/// [`unpark`].
fn park_blocked(list: &mut Vec<RankedPattern>, placed: &HashSet<usize>) -> Vec<RankedPattern> {
    if list.iter().all(|rp| rp.after_indices.is_empty()) {
        return Vec::new();
    }
    let (parked, ready): (Vec<_>, Vec<_>) = std::mem::take(list)
        .into_iter()
        .partition(|rp| !rp.after_indices.iter().all(|i| placed.contains(i)));
    *list = ready;
    parked
}

/// Return parked candidates, restoring original order so tie-breaks that
/// depend on list position are unchanged.
fn unpark(list: &mut Vec<RankedPattern>, parked: Vec<RankedPattern>) {
    if parked.is_empty() {
        return;
    }
    list.extend(parked);
    list.sort_by_key(|rp| rp.orig_index);
}

/// Reorder all pattern types for optimal join order.
///
/// Handles all pattern types including triples, compound patterns (UNION,
/// OPTIONAL, MINUS, EXISTS, etc.), VALUES, FILTER, BIND, and source patterns
/// (IndexSearch, VectorSearch, GeoSearch, S2Search, Graph, PropertyPath,
/// R2rml, Service). Uses a priority-based greedy algorithm:
///
/// 1. **Sources** first (lowest estimate) — same greedy logic as triple reorder
/// 2. **Eligible expanders** next (lowest multiplier) — defer row expansion
///
/// Deferred patterns (FILTER, BIND, MINUS, EXISTS) are drained as soon as
/// they are ready.
pub fn reorder_patterns(
    patterns: &[Pattern],
    stats: Option<&StatsView>,
    initial_bound_vars: &HashSet<VarId>,
) -> Vec<Pattern> {
    reorder_patterns_with_seed(
        patterns,
        stats,
        &SeedVars::all_bound(initial_bound_vars.clone()),
    )
}

/// The variables a seed operator hands to the group planned on top of it.
#[derive(Clone, Debug, Default)]
pub struct SeedVars {
    /// Every variable of the seed's schema: available to join on and to cost.
    pub schema: HashSet<VarId>,
    /// The ones bound on every row. Any other may be unbound on some rows, and
    /// a pattern of the group can still bind it, so it settles nothing: not a
    /// FILTER or BIND reading it, and not a left-join barrier.
    pub bound_in_every_row: HashSet<VarId>,
}

impl SeedVars {
    /// A seed that binds every variable of `schema` on every row.
    pub fn all_bound(schema: HashSet<VarId>) -> Self {
        Self {
            bound_in_every_row: schema.clone(),
            schema,
        }
    }
}

/// [`reorder_patterns`] for a group planned on top of `seed`.
pub fn reorder_patterns_with_seed(
    patterns: &[Pattern],
    stats: Option<&StatsView>,
    seed: &SeedVars,
) -> Vec<Pattern> {
    reorder_patterns_for_goal(patterns, stats, seed, None)
}

/// The greedy order alone, as a group that the seed look-ahead does not run
/// on is reordered.
pub(crate) fn reorder_patterns_greedy(
    patterns: &[Pattern],
    stats: Option<&StatsView>,
    seed: &SeedVars,
) -> Vec<Pattern> {
    reorder_greedy(patterns, stats, seed)
}

/// [`reorder_patterns_with_seed`] for a plan that needs only its first
/// `row_goal` rows ([`crate::temporal_mode::PlanningContext::row_goal`]). A
/// goal small enough to prefer startup latency
/// ([`crate::hash_join::ROW_GOAL_MAX`]) keeps the greedy start: the seed
/// look-ahead weighs every row the plan produces, not the first ones.
pub fn reorder_patterns_for_goal(
    patterns: &[Pattern],
    stats: Option<&StatsView>,
    seed: &SeedVars,
    row_goal: Option<usize>,
) -> Vec<Pattern> {
    let greedy = reorder_greedy(patterns, stats, seed);
    let small_goal = row_goal.is_some_and(|goal| goal <= crate::hash_join::ROW_GOAL_MAX);
    match stats {
        Some(stats) if seed.schema.is_empty() && !small_goal => {
            look_ahead_seed(patterns, greedy, stats)
        }
        _ => greedy,
    }
}

/// The most starting triples [`look_ahead_seed`] completes and scores.
const SEED_LOOKAHEAD_CANDIDATES: usize = 4;
/// How many times fewer rows an alternative start must be estimated to
/// produce before [`look_ahead_seed`] takes it over today's: a near-tie is
/// estimate noise, not a better plan.
const SEED_LOOKAHEAD_MIN_GAIN: f64 = 2.0;
/// The group sizes [`look_ahead_seed`] considers: a short chain, where
/// completing each candidate costs little beside the plan it can save.
const SEED_LOOKAHEAD_MIN_TRIPLES: usize = 3;
const SEED_LOOKAHEAD_MAX_TRIPLES: usize = 8;

/// The greedy order picks its first triple by the smallest estimate alone,
/// blind to what that start costs the steps after it: a small class whose
/// members fan out can lose to a larger but selective start. For a short,
/// connected group of triples, FILTERs at most beside them
/// ([`seed_look_ahead_group`]), with nothing
/// bound on entry, complete the greedy order from each of the cheapest
/// anchored starting triples ([`anchored`]), today's among them, and keep the
/// order whose steps are estimated to produce the fewest rows in all
/// ([`chain_rows`]), when that is at most half of today's
/// ([`SEED_LOOKAHEAD_MIN_GAIN`]). Otherwise today's order stands.
///
/// Each candidate completes from the query's own order without it, so the
/// greedy tie-breaks read the written positions, as they do for today's, and
/// the FILTERs land where the greedy places them.
fn look_ahead_seed(patterns: &[Pattern], greedy: Vec<Pattern>, stats: &StatsView) -> Vec<Pattern> {
    let Some(triples) = look_ahead_triples(patterns) else {
        return greedy;
    };
    let tps: Vec<&TriplePattern> = triples.iter().map(|&(_, tp)| tp).collect();
    if !connected(&tps) || !tps.iter().all(|tp| has_stats(tp, stats)) {
        return greedy;
    }
    let today = chain_rows(&greedy, stats);
    let today_start = greedy.iter().find_map(|p| match p {
        Pattern::Triple(tp) => Some(tp),
        _ => None,
    });
    let none = HashSet::new();
    let mut starts: Vec<(f64, usize)> = triples
        .iter()
        .filter(|&&(_, tp)| Some(tp) != today_start && anchored(tp))
        .map(|&(i, tp)| (estimate_triple_row_count(tp, &none, Some(stats)), i))
        .collect();
    starts.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    let mut best: Option<(f64, Vec<Pattern>)> = None;
    for &(_, start) in starts.iter().take(SEED_LOOKAHEAD_CANDIDATES - 1) {
        let rest: Vec<Pattern> = patterns
            .iter()
            .enumerate()
            .filter(|&(i, _)| i != start)
            .map(|(_, p)| p.clone())
            .collect();
        let mut order = vec![patterns[start].clone()];
        order.extend(reorder_greedy(
            &rest,
            Some(stats),
            &SeedVars::all_bound(patterns[start].produced_vars().into_iter().collect()),
        ));
        let rows = chain_rows(&order, stats);
        if beats_today(rows, today) && best.as_ref().is_none_or(|(b, _)| rows < *b) {
            best = Some((rows, order));
        }
    }
    best.map_or(greedy, |(_, order)| order)
}

/// Whether the seed look-ahead may reorder a group of `patterns`: 3 to 8
/// triples with only FILTERs beside them. Execution and EXPLAIN both ask
/// this, so EXPLAIN looks ahead exactly where execution does. Whether the
/// look-ahead then changes the start rests on the statistics.
pub fn seed_look_ahead_group(patterns: &[Pattern]) -> bool {
    look_ahead_triples(patterns).is_some()
}

/// The triples of a [`seed_look_ahead_group`], each with its position in
/// `patterns`.
///
/// A FILTER the greedy order places once its variables are bound, and the
/// chain's estimate leaves out, for every candidate alike. Not one that
/// bounds a triple's object: execution pushes that into the scan and moves
/// the bounded triple to the front when its bounded estimate is no larger
/// than the first triple's, which would undo a start the look-ahead chose.
/// A BIND binds a variable later triples can join on, so the chain would not
/// start with nothing bound.
fn look_ahead_triples(patterns: &[Pattern]) -> Option<Vec<(usize, &TriplePattern)>> {
    let mut triples = Vec::new();
    let mut filters = Vec::new();
    for (i, p) in patterns.iter().enumerate() {
        match p {
            Pattern::Triple(tp) => triples.push((i, tp)),
            Pattern::Filter(expr) => filters.push(expr),
            _ => return None,
        }
    }
    if !(SEED_LOOKAHEAD_MIN_TRIPLES..=SEED_LOOKAHEAD_MAX_TRIPLES).contains(&triples.len()) {
        return None;
    }
    let bounds_an_object = filters.iter().any(|expr| {
        triples
            .iter()
            .filter_map(|(_, tp)| tp.o.as_var())
            .any(|o| extract_object_bounds_for_var(expr, o).is_some())
    });
    (!bounds_an_object).then_some(triples)
}

/// Whether `tp` is anchored by a constant subject or object, so its own
/// estimate comes from a value table or a class count. Only such a start may
/// replace today's: an unanchored scan is weighed by averages (rows per
/// class, types per edge) that a typed chain can miss several times over in
/// either direction, past [`SEED_LOOKAHEAD_MIN_GAIN`].
fn anchored(tp: &TriplePattern) -> bool {
    tp.s.as_var().is_none() || !matches!(tp.o, Term::Var(_))
}

/// Whether a start estimated to produce `rows` in all replaces today's,
/// estimated at `today`: at most `1 / SEED_LOOKAHEAD_MIN_GAIN` of it.
fn beats_today(rows: f64, today: f64) -> bool {
    rows <= today / SEED_LOOKAHEAD_MIN_GAIN
}

/// The estimated rows each step of `order` produces, summed: each step's
/// [`corrected_step_rows`] where it applies, elsewhere the running estimate
/// the physical join choice weighs it against
/// ([`crate::hash_join::HashJoinPlanner`]).
fn chain_rows(order: &[Pattern], stats: &StatsView) -> f64 {
    let mut bound = HashSet::new();
    let mut reached = Reached::default();
    let (mut rows, mut total) = (1.0, 0.0);
    for p in order {
        if let Pattern::Triple(tp) = p {
            let corrected = corrected_step_rows(tp, &bound, &reached, stats);
            reached.record(tp, &bound, stats);
            rows *= corrected.unwrap_or_else(|| estimate_triple_row_count(tp, &bound, Some(stats)));
            total += rows;
        }
        bound.extend(p.produced_vars());
    }
    total
}

/// What [`corrected_step_rows`] knows of each variable bound so far.
#[derive(Default)]
struct Reached {
    /// Distinct values of the population the variable was first bound from:
    /// the subjects or the objects of a property other than `rdf:type`.
    domain: HashMap<VarId, f64>,
    /// The latest property other than `rdf:type` the variable is a subject of.
    subject_of: HashMap<VarId, Sid>,
}

impl Reached {
    fn record(&mut self, tp: &TriplePattern, bound: &HashSet<VarId>, stats: &StatsView) {
        if tp.p.is_rdf_type() {
            return;
        }
        let prop = property_stats(stats, &tp.p);
        let fresh = |v: &VarId| !bound.contains(v);
        if let Some(s) = tp.s.as_var() {
            if let Some(n) = prop.map(|p| p.ndv_subjects).filter(|&n| n > 0 && fresh(&s)) {
                self.domain.insert(s, n as f64);
            }
            if let Some(sid) = predicate_sid(stats, &tp.p) {
                self.subject_of.insert(s, sid);
            }
        }
        if let Some(o) = tp.o.as_var() {
            if let Some(n) = prop.map(|p| p.ndv_values).filter(|&n| n > 0 && fresh(&o)) {
                self.domain.insert(o, n as f64);
            }
        }
    }
}

/// A predicate's SID, encoding an IRI with the stats' namespace table.
fn predicate_sid(stats: &StatsView, pred: &Ref) -> Option<Sid> {
    match pred {
        Ref::Sid(sid) => Some(sid.clone()),
        Ref::Iri(iri) => stats.iri_encoder.as_ref().map(|e| e.encode(iri)),
        Ref::Var(_) => None,
    }
}

/// The rows per input row of a step the running estimate misjudges in a
/// chain, from what earlier steps bound its variables to. `None` where the
/// population a variable ranges over, or its overlap with the step's
/// property, is unknown: the running estimate stands there.
///
/// - **A constant-object check** `?x p C` on a bound `?x`: the share of
///   `p`'s subjects with `C` (`C`'s value count over `p`'s distinct subjects,
///   since one subject holds a value at most once however many values it has),
///   times the share of `?x`'s population that has `p` at all (contained when
///   it is no larger than `p`'s subjects). The running estimate counts one row.
/// - **A bound-object join** `?s p ?o` from a bound `?o`: `p`'s facts per
///   distinct object, times the share of `?o`'s population that are objects of
///   `p`. The running estimate assumes every `?o` is one.
/// - **The types of a bound subject** `?s rdf:type ?t`: the types per edge of
///   the property `?s` was last reached as a subject of
///   ([`StatsView::types_per_subject_edge`]), not the average over every
///   typed subject.
///
/// Containment assumes the smaller population lies inside the larger; the
/// check share assumes `?x`'s population holds `C` as often as `p`'s
/// subjects do. Classes are excluded: a variable bound from `rdf:type` is a
/// class, whose share of a property's values says nothing of other subjects.
fn corrected_step_rows(
    tp: &TriplePattern,
    bound: &HashSet<VarId>,
    reached: &Reached,
    stats: &StatsView,
) -> Option<f64> {
    let bound_var = |v: Option<VarId>| v.filter(|v| bound.contains(v));
    let fresh_var = |v: Option<VarId>| v.is_some_and(|v| !bound.contains(&v));
    if tp.p.is_rdf_type() {
        let s = bound_var(tp.s.as_var())?;
        if !fresh_var(tp.o.as_var()) {
            return None;
        }
        return stats
            .types_per_subject_edge
            .get(reached.subject_of.get(&s)?);
    }
    let prop = property_stats(stats, &tp.p)?;
    let share = |part: f64, whole: f64| (part / whole).min(1.0);
    if let Some(s) = bound_var(tp.s.as_var()) {
        let value_rows = constant_object_rows(stats, tp)?;
        if prop.ndv_subjects == 0 {
            return None;
        }
        let subjects = prop.ndv_subjects as f64;
        let has_property = share(subjects, *reached.domain.get(&s)?);
        return Some(share(value_rows as f64, subjects) * has_property);
    }
    let o = bound_var(tp.o.as_var())?;
    if !fresh_var(tp.s.as_var()) || prop.ndv_values == 0 {
        return None;
    }
    let objects = prop.ndv_values as f64;
    Some(prop.count as f64 / objects * share(objects, *reached.domain.get(&o)?))
}

/// Whether `tp`'s estimate reads statistics, not a fallback guess: its
/// predicate is a property with statistics, or it checks membership of a
/// class that has them.
fn has_stats(tp: &TriplePattern, stats: &StatsView) -> bool {
    property_stats(stats, &tp.p).is_some()
        || (tp.p.is_rdf_type() && class_count(stats, &tp.o).is_some())
}

/// Whether the triples form one group joined through shared variables.
fn connected(triples: &[&TriplePattern]) -> bool {
    let mut reached: HashSet<VarId> = triples[0].referenced_vars().into_iter().collect();
    let mut joined = vec![false; triples.len()];
    joined[0] = true;
    loop {
        let mut grew = false;
        for (i, tp) in triples.iter().enumerate() {
            if !joined[i] && tp.referenced_vars().iter().any(|v| reached.contains(v)) {
                joined[i] = true;
                reached.extend(tp.referenced_vars());
                grew = true;
            }
        }
        if !grew {
            return joined.iter().all(|&j| j);
        }
    }
}

/// [`reorder_patterns_with_seed`]'s greedy order, without the seed
/// look-ahead.
fn reorder_greedy(
    patterns: &[Pattern],
    stats: Option<&StatsView>,
    seed: &SeedVars,
) -> Vec<Pattern> {
    if patterns.len() <= 1 {
        return patterns.to_vec();
    }

    let stats = ordering_stats(patterns, stats);
    let mut bound_vars = seed.schema.clone();
    let link_pins = link_pins(patterns);

    // PIPELINE outputs of UNCORRELATED sibling subqueries (Cypher WITH-pipeline
    // producers). A pattern consuming one of these must be placed AFTER the
    // producing subquery — otherwise the greedy source race can place the
    // consumer first (e.g. a cheap `?post a :Post` scan ahead of a var-length
    // WITH whose cost estimate is high), which turns the uncorrelated producer
    // into a per-row correlated subquery over its own consumer and silently
    // collapses the consumer's bindings. Correlated subqueries are excluded:
    // their own outputs are handled by the correlation deferral below.
    //
    // CRITICAL: a subquery's shared GROUP BY key is a JOIN KEY, not a pipeline
    // output — see [`subquery_pipeline_output_vars`]. Without that narrowing,
    // BSBM BI-8's `avg(price) … GROUP BY ?product` made the preceding
    // `?product`-establishing offer scan look like a consumer of the subquery,
    // deferring it behind a lookup keyed by `?product` and blowing the plan up.
    let subquery_output_vars: HashSet<VarId> = patterns
        .iter()
        .enumerate()
        .filter_map(|(i, p)| match p {
            Pattern::Subquery(sq) if subquery_correlation_vars(sq, patterns, i).is_empty() => {
                Some(subquery_pipeline_output_vars(sq, patterns, i))
            }
            _ => None,
        })
        .flatten()
        .collect();

    // Only dependencies with a producer in this scope can become ready later.
    // Do not delay pipeline consumers on permanently unbound variables (or
    // expression-local EXISTS variables) behind unrelated scans.
    let scope_produced_vars: HashSet<VarId> = if subquery_output_vars.is_empty() {
        HashSet::new()
    } else {
        patterns.iter().flat_map(Pattern::produced_vars).collect()
    };

    // Anchor vars for the seed race: subquery-producer outputs plus every
    // VALUES/UNWIND var. A constant row set is a guaranteed producer with
    // EXACT cardinality, so a disconnected `rdf:type <C>` class anchor must
    // not out-seed it on the strength of a fallback class estimate — at
    // 72k nodes the `ClassNotInStats` sqrt heuristic reads ~20k, so a
    // 21k-row UNWIND suddenly lost the seed to the class scan and was
    // deferred to a final 21k-row filter over the whole expanded stream
    // (~1.3s at 18k uris → ~712s at 21k, the KB reindex cliff). Feeding the
    // VALUES vars into the anchor set lets the existing class-anchor
    // demotion fire at seed time; genuinely class-only queries keep their
    // seed via the demotion's non-empty-pool fallback.
    //
    // A VALUES held behind an OPTIONAL barrier (see
    // [`values_optional_barrier_indices`]) or a MINUS is deliberately excluded:
    // it is not seeding anything, so letting it demote a class anchor would cost
    // that anchor its seed with nothing taking its place.
    let mut barriers = left_join_order_barriers(patterns, &seed.bound_in_every_row);
    let mut seed_anchor_vars: HashSet<VarId> = subquery_output_vars.clone();
    for (i, p) in patterns.iter().enumerate() {
        if let Pattern::Values { vars, .. } = p {
            if barriers[i].is_empty()
                && values_optional_barrier_indices(vars, &patterns[..i], &seed.bound_in_every_row)
                    .is_empty()
            {
                seed_anchor_vars.extend(vars.iter().copied());
            }
        }
    }

    let mut lookups: Lookups = HashMap::new();
    // By index, what each pattern follows only because requests are fewer or
    // rows are, and may go ahead of ([`relax_lookup_place`]).
    let mut preferred: Vec<Vec<usize>> = vec![Vec::new(); patterns.len()];
    for (i, pattern) in patterns.iter().enumerate() {
        if matches!(
            pattern.order_role(),
            OrderRole::AntiJoin | OrderRole::GroupTest | OrderRole::GroupFilter
        ) {
            continue;
        }
        if crate::lookup::any_lookup(std::slice::from_ref(pattern)) {
            let others = patterns.iter().enumerate().filter(|(j, _)| *j != i);
            let others = others.flat_map(|(_, other)| other.produced_vars());
            let bindable = others.chain(seed.schema.iter().copied()).collect();
            let wanted = crate::lookup::subjects_wanted_of(pattern, &bindable).unwrap_or_default();
            let place = place_lookup(i, &wanted, patterns, &barriers, &seed.schema);
            for j in place.behind {
                barriers[j].push(i);
                preferred[j].push(i);
            }
            preferred[i] = place.ahead.clone();
            preferred[i].retain(|j| !barriers[i].contains(j));
            lookups.insert(i, (wanted, place.ahead));
        }
    }

    // Classify each pattern by its cardinality category.
    let mut sources: Vec<RankedPattern> = Vec::new();
    let mut expanders: Vec<RankedPattern> = Vec::new();
    let mut deferred: Vec<DeferredPattern> = Vec::new();

    for (i, pattern) in patterns.iter().enumerate() {
        // MINUS, EXISTS, and NOT EXISTS are order-sensitive: MINUS operates on
        // the solution produced by ALL preceding patterns, and EXISTS/NOT
        // EXISTS on the whole group (their `binders` cover patterns written
        // after them). Treat them as deferred until the preceding
        // binding-producing patterns are placed. Variable readiness alone is
        // insufficient: VALUES/OPTIONAL may leave a shared variable unbound,
        // and a later triple fills it in without adding a new schema variable.
        // Hoisting negation ahead of that triple changes which mappings it can
        // remove.
        if matches!(
            pattern.order_role(),
            OrderRole::AntiJoin | OrderRole::GroupTest
        ) {
            // Require all variables produced by preceding patterns (order
            // preservation), but for a lookup it does not depend on: the rows it
            // drops first are not asked about. A MINUS applies to the rows as they
            // are where it is written, so what the lookup asks about has to be
            // bound by then. EXISTS waits for that as a test of the whole group.
            let is_minus = pattern.order_role() == OrderRole::AntiJoin;
            let mut certain: HashSet<VarId> = HashSet::new();
            if is_minus && !lookups.is_empty() {
                certain.extend(&seed.bound_in_every_row);
                let local = (0..i).filter(|j| !lookups.contains_key(j));
                certain
                    .extend(local.flat_map(|j| must_bind_vars(&patterns[j], BindTargets::Bound)));
            }
            let runs_ahead_of = |j: usize| {
                tests_without_lookup(i, j, patterns, &lookups)
                    && (!is_minus || lookups[&j].0.is_subset(&certain))
            };
            let preceding: Vec<usize> = (0..i).filter(|&j| !runs_ahead_of(j)).collect();
            let mut required: HashSet<VarId> = preceding
                .iter()
                .flat_map(|&j| patterns[j].produced_vars())
                .collect();
            // If no preceding patterns, require the pattern's own referenced
            // variables so it cannot execute before any sources provide bindings.
            if required.is_empty() {
                required = pattern.referenced_vars().into_iter().collect();
                // With only lookups before it that it does not depend on, wait
                // for what another pattern binds, not for the test's own.
                if preceding.len() < i {
                    required.retain(|v| {
                        (0..patterns.len()).any(|j| {
                            j != i
                                && !tests_without_lookup(i, j, patterns, &lookups)
                                && patterns[j].produced_vars().contains(v)
                        })
                    });
                }
            }
            deferred.push(DeferredPattern {
                orig_index: i,
                required_vars: required,
                pattern: pattern.clone(),
                nestable: true,
                after_indices: preceding
                    .into_iter()
                    .filter(|&j| !patterns[j].produced_vars().is_empty())
                    .collect(),
                binders: Vec::new(),
            });
            continue;
        }

        // A lookup runs once its subjects are bound on every row, and after
        // the joins that may drop some of those rows ([`place_lookup`]).
        if let Some((wanted, ahead)) = lookups.get(&i) {
            deferred.push(DeferredPattern {
                orig_index: i,
                required_vars: wanted.clone(),
                pattern: pattern.clone(),
                nestable: false,
                after_indices: ahead.clone(),
                binders: Vec::new(),
            });
            continue;
        }

        // A VALUES is order-sensitive for exactly the same reason MINUS is
        // whenever a PRECEDING left join introduces one of its variables —
        // an OPTIONAL sibling, or one nested in a preceding GRAPH/SERVICE/UNION
        // container.
        //
        // `Pattern::Values` is otherwise an exact-cardinality *source* and wins
        // the seed race outright (see `seed_anchor_vars` above), which rewrites
        // `Join(LeftJoin(P, O), V)` into `LeftJoin(Join(P, V), O)`. Those are
        // NOT the same query: with `V` seeded first the left join matches
        // against an already-bound variable and, dropping nothing, lets every
        // driving row out carrying the seeded value. A row whose OPTIONAL bound
        // `?b` to `ns:X0` is then reported as `?b = ns:B` — a fabricated
        // binding, not merely an extra row (#1690).
        //
        // The barrier is POSITIONAL (`after_indices`), not just a var
        // dependency: `required_vars` is a variable-readiness test, so a
        // sibling UNION branch that happens to bind the same variable would
        // satisfy it and drain the VALUES before the OPTIONAL is placed at all.
        // Naming the blocking patterns lands the VALUES after every left join
        // that feeds it — the plan the post-query `} VALUES …` spelling already
        // gets, and the one W3C `bindings/values07` pins.
        //
        // The barrier does NOT turn the VALUES into a filter. Per SPARQL 1.1
        // §18.2.4 this stays `Join(…, ToMultiSet(data))`, and a solution whose
        // OPTIONAL left the variable UNBOUND is *compatible* with every VALUES
        // row: it SURVIVES and ADOPTS the VALUES binding. `FILTER(?b = …)` is
        // not the equivalent rewrite — FILTER drops unbound rows, VALUES adopts
        // them.
        if let Pattern::Values { vars, .. } = pattern {
            let blockers =
                values_optional_barrier_indices(vars, &patterns[..i], &seed.bound_in_every_row);
            if !blockers.is_empty() {
                deferred.push(DeferredPattern {
                    orig_index: i,
                    required_vars: patterns[..i]
                        .iter()
                        .flat_map(super::ir::Pattern::produced_vars)
                        .collect(),
                    pattern: pattern.clone(),
                    nestable: false,
                    after_indices: blockers,
                    binders: Vec::new(),
                });
                continue;
            }
        }

        // A CORRELATED subquery — one whose SELECT list shares variables with
        // other patterns in this group — must execute AFTER those variables are
        // bound. `SubqueryOperator` derives its correlation set from the
        // variables its child (the patterns placed before it) provides; if the
        // subquery were hoisted ahead of them, that set would be empty and it
        // would compute a single global result instead of a per-row correlated
        // one. Defer it on its correlation variables, exactly like MINUS/EXISTS.
        //
        // UNCORRELATED subqueries are intentionally NOT deferred: they fall
        // through to source classification, so a scalar-aggregate subquery is
        // still placed early via its (now accurate) single-row estimate.
        if let Pattern::Subquery(sq) = pattern {
            let corr = subquery_correlation_vars(sq, patterns, i);
            if !corr.is_empty() {
                deferred.push(DeferredPattern {
                    orig_index: i,
                    required_vars: corr,
                    pattern: pattern.clone(),
                    nestable: true,
                    after_indices: Vec::new(),
                    binders: Vec::new(),
                });
                continue;
            }
        } else {
            // Consumer of an uncorrelated WITH-subquery's output: defer it on
            // those vars so the producing subquery is placed first.
            let mut needs: HashSet<VarId> = pattern
                .referenced_vars()
                .into_iter()
                .filter(|v| subquery_output_vars.contains(v))
                .collect();
            if !needs.is_empty() {
                // A scalar consumer can also read non-pipeline outputs (for
                // example an aggregate from a sibling subquery). Waiting only
                // for the pipeline subset evaluates the expression too early.
                if matches!(
                    pattern,
                    Pattern::Filter(_) | Pattern::Bind { .. } | Pattern::Unwind { .. }
                ) {
                    needs.extend(
                        deferred_required_vars(pattern)
                            .into_iter()
                            .filter(|v| scope_produced_vars.contains(v)),
                    );
                }
                deferred.push(DeferredPattern {
                    orig_index: i,
                    required_vars: needs,
                    pattern: pattern.clone(),
                    nestable: true,
                    after_indices: Vec::new(),
                    binders: Vec::new(),
                });
                continue;
            }
        }

        let link_pin = link_triple_pin(pattern, &link_pins);
        match estimate_pinned(pattern, link_pin.as_ref(), &bound_vars, stats) {
            PatternEstimate::Source { .. } => sources.push(RankedPattern {
                orig_index: i,
                pattern: pattern.clone(),
                after_indices: barriers[i].clone(),
                link_pin,
            }),
            PatternEstimate::Expander { .. } => expanders.push(RankedPattern {
                orig_index: i,
                pattern: pattern.clone(),
                after_indices: barriers[i].clone(),
                link_pin,
            }),
            PatternEstimate::Deferred => {
                let mut required_vars: HashSet<VarId> =
                    deferred_required_vars(pattern).into_iter().collect();
                // Two placements must stay order-preserving (like MINUS/EXISTS
                // above), not dependency-driven:
                //
                // - A variable-free FILTER (e.g. `FILTER(1 = 1)`) has an empty
                //   dependency set, so dependency placement would hoist it to
                //   the very front — where it gates the synthetic unit seed
                //   row instead of the group's solutions and wipes out the
                //   whole group (#1439).
                // - A BIND containing `BNODE(...)` is solution-scoped: its
                //   result identity depends on the solution it is evaluated
                //   against, so it must not run against a partial join prefix.
                //
                // All other filters/binds keep the existing dependency
                // placement byte-identically.
                //
                // Coupled with `where_plan::inline_singleton_values_objects`:
                // both classifications below are also inner-join members of its
                // fold region (see the comment on its `is_inner_join_member`),
                // so a new order-sensitive arm here that is likewise an
                // inner-join member must be checked against that fold.
                let order_sensitive = match pattern {
                    Pattern::Filter(_) => required_vars.is_empty(),
                    Pattern::Bind { expr, .. } => expr.contains_bnode(),
                    _ => false,
                };
                if order_sensitive {
                    required_vars.extend(
                        patterns[..i]
                            .iter()
                            .flat_map(super::ir::Pattern::produced_vars),
                    );
                }
                deferred.push(DeferredPattern {
                    orig_index: i,
                    required_vars,
                    pattern: pattern.clone(),
                    nestable: true,
                    after_indices: Vec::new(),
                    binders: Vec::new(),
                });
            }
        }
    }

    for dp in &mut deferred {
        for &b in &barriers[dp.orig_index] {
            if !dp.after_indices.contains(&b) {
                dp.after_indices.push(b);
            }
        }
    }
    attach_filter_binders(&mut deferred, patterns, &seed.bound_in_every_row);

    let mut result: Vec<Pattern> = Vec::with_capacity(patterns.len());
    // Original indices already emitted into `result`, for the positional
    // `after_indices` barrier (see [`DeferredPattern::after_indices`]).
    let mut placed_indices: HashSet<usize> = HashSet::new();

    // Place any deferred patterns whose inputs are already satisfied by the
    // initial bound_vars (e.g. from a seed operator).
    drain_ready_deferred(
        &mut deferred,
        &mut bound_vars,
        &mut result,
        &mut placed_indices,
    );

    // Greedy loop: place patterns by priority
    while !sources.is_empty() || !expanders.is_empty() {
        let parked_sources = park_blocked(&mut sources, &placed_indices);
        let parked_expanders = park_blocked(&mut expanders, &placed_indices);
        let placed = try_place_source(
            &mut sources,
            &mut bound_vars,
            stats,
            &mut result,
            &seed_anchor_vars,
            &deferred,
            &mut placed_indices,
        ) || try_place_expander(
            &mut expanders,
            &mut bound_vars,
            stats,
            &mut result,
            &mut placed_indices,
        );

        let barrier_bound = !(parked_sources.is_empty() && parked_expanders.is_empty());
        unpark(&mut sources, parked_sources);
        unpark(&mut expanders, parked_expanders);

        if !placed {
            // Nothing eligible could be placed — e.g. an uncorrelated OPTIONAL
            // that a later OPTIONAL is held behind. Force-place the first
            // remaining pattern; under a left-join barrier, the earliest
            // unblocked one in written order, so the barrier still holds.
            let rp = if barrier_bound {
                let ready = |rp: &RankedPattern| {
                    rp.after_indices.iter().all(|i| placed_indices.contains(i))
                };
                let pick = [&sources, &expanders]
                    .into_iter()
                    .enumerate()
                    .flat_map(|(li, list)| {
                        list.iter()
                            .enumerate()
                            .filter(|(_, rp)| ready(rp))
                            .map(move |(idx, rp)| (rp.orig_index, li, idx))
                    })
                    .min();
                match pick {
                    Some((_, 0, idx)) => sources.remove(idx),
                    Some((_, _, idx)) => expanders.remove(idx),
                    None => {
                        if relax_lookup_place(
                            [&mut sources, &mut expanders],
                            &mut deferred,
                            &preferred,
                            &bound_vars,
                            &placed_indices,
                        ) {
                            drain_ready_deferred(
                                &mut deferred,
                                &mut bound_vars,
                                &mut result,
                                &mut placed_indices,
                            );
                            continue;
                        }
                        if let Some(dp) = release_barrier_blocker(
                            &mut deferred,
                            [&sources, &expanders],
                            &placed_indices,
                        ) {
                            for v in dp.pattern.produced_vars() {
                                bound_vars.insert(v);
                            }
                            placed_indices.insert(dp.orig_index);
                            result.push(dp.pattern);
                            drain_ready_deferred(
                                &mut deferred,
                                &mut bound_vars,
                                &mut result,
                                &mut placed_indices,
                            );
                            continue;
                        }
                        // Unreachable as far as we know; placing out of order
                        // is unsound, but dropping the pattern is worse.
                        debug_assert!(false, "left-join barrier stalled with no deferred blocker");
                        if !sources.is_empty() {
                            sources.remove(0)
                        } else {
                            expanders.remove(0)
                        }
                    }
                }
            } else if !sources.is_empty() {
                sources.remove(0)
            } else if !expanders.is_empty() {
                expanders.remove(0)
            } else {
                break;
            };
            for v in rp.pattern.produced_vars() {
                bound_vars.insert(v);
            }
            placed_indices.insert(rp.orig_index);
            result.push(rp.pattern);
        }

        // After each placement, drain any deferred patterns that have become
        // ready.  BIND outputs feed back into bound_vars, so a single source
        // placement can cascade through multiple BINDs.
        drain_ready_deferred(
            &mut deferred,
            &mut bound_vars,
            &mut result,
            &mut placed_indices,
        );
    }

    while relax_lookup_place(
        [&mut sources, &mut expanders],
        &mut deferred,
        &preferred,
        &bound_vars,
        &placed_indices,
    ) {
        drain_ready_deferred(
            &mut deferred,
            &mut bound_vars,
            &mut result,
            &mut placed_indices,
        );
    }

    // Append any remaining deferred patterns (their inputs may never be bound,
    // e.g. referencing variables from an OPTIONAL that hasn't been placed yet).
    deferred.sort_by_key(|dp| dp.orig_index);
    for dp in deferred {
        result.push(dp.pattern);
    }

    result
}

/// Let one pattern off the place it has around a lookup, when nothing else can
/// be placed. Returns whether there was one.
///
/// A barrier, or a variable that must be bound, says which of two patterns
/// comes first for a right answer. A place around a lookup ([`LookupPlace`]) is
/// only the cheaper order, and `preferred` holds those. The two can make
/// patterns wait for each other: an OPTIONAL that holds a lookup is preferred
/// after a triple that a barrier holds behind that OPTIONAL. Placed out of turn,
/// a local pattern costs rows and a lookup costs requests, so a local one goes
/// first.
fn relax_lookup_place(
    candidates: [&mut Vec<RankedPattern>; 2],
    deferred: &mut [DeferredPattern],
    preferred: &[Vec<usize>],
    bound_vars: &HashSet<VarId>,
    placed: &HashSet<usize>,
) -> bool {
    let only_preferred = |after: &[usize], at: usize| {
        let mut waits = after.iter().filter(|i| !placed.contains(i)).peekable();
        waits.peek().is_some() && waits.all(|i| preferred[at].contains(i))
    };
    let local = candidates
        .into_iter()
        .flatten()
        .filter(|rp| only_preferred(&rp.after_indices, rp.orig_index))
        .min_by_key(|rp| rp.orig_index);
    if let Some(rp) = local {
        rp.after_indices.clear();
        return true;
    }
    let lookup = deferred
        .iter_mut()
        .filter(|dp| {
            dp.required_vars.is_subset(bound_vars)
                && dp.binders.iter().all(|b| b.settled(placed))
                && only_preferred(&dp.after_indices, dp.orig_index)
        })
        .min_by_key(|dp| dp.orig_index);
    match lookup {
        Some(dp) => {
            dp.after_indices.clear();
            true
        }
        None => false,
    }
}

/// Release the deferred pattern a barrier-held candidate is waiting on.
///
/// Every candidate can be held behind an earlier pattern that is itself
/// deferred on a variable only a held candidate binds: an OPTIONAL deferred as
/// the pipeline consumer of an uncorrelated sub-SELECT written after it, which
/// the barrier holds behind the OPTIONAL. Nothing becomes ready, so the
/// earliest such blocker is placed as written, which is its algebraic position
/// and satisfies every barrier.
///
/// What blocks can be blocked in turn, as an OPTIONAL that holds a lookup is
/// deferred too. One with a lookup is released last: without its subjects it
/// cannot run.
fn release_barrier_blocker(
    deferred: &mut Vec<DeferredPattern>,
    candidates: [&Vec<RankedPattern>; 2],
    placed: &HashSet<usize>,
) -> Option<DeferredPattern> {
    let mut open: Vec<usize> = candidates
        .into_iter()
        .flatten()
        .flat_map(|rp| rp.after_indices.iter().copied())
        .collect();
    let mut blockers: HashSet<usize> = HashSet::new();
    while let Some(i) = open.pop() {
        if !placed.contains(&i) && blockers.insert(i) {
            let behind = deferred.iter().filter(|dp| dp.orig_index == i);
            open.extend(behind.flat_map(|dp| dp.after_indices.iter().copied()));
        }
    }
    let idx = deferred
        .iter()
        .enumerate()
        .filter(|(_, dp)| {
            blockers.contains(&dp.orig_index) && dp.after_indices.iter().all(|i| placed.contains(i))
        })
        .min_by_key(|(_, dp)| {
            let is_lookup = crate::lookup::any_lookup(std::slice::from_ref(&dp.pattern));
            (is_lookup, dp.orig_index)
        })
        .map(|(idx, _)| idx)?;
    Some(deferred.remove(idx))
}

/// Tie-break signal for join ordering: if the candidate source is placed (binding
/// its produced vars), the largest probe-predicate count that would become an
/// object→subject hash join — a remaining triple `?s <p> ?o` whose object `?o` the
/// candidate binds while the subject `?s` stays new. Driving from such a start keeps
/// that high-cardinality predicate a single contiguous hash-probe scan instead of a
/// forward join over a large intermediate, so among equally-selective starts we
/// prefer the one unlocking the biggest such scan. Returns `0` when nothing is
/// unlocked or stats are absent, so it only ever breaks exact row-count ties.
fn unlocked_object_hash_scan(
    candidate: usize,
    remaining: &[RankedPattern],
    bound_vars: &HashSet<VarId>,
    stats: Option<&StatsView>,
) -> u64 {
    let Some(stats) = stats else { return 0 };
    let produced: HashSet<VarId> = remaining[candidate]
        .pattern
        .produced_vars()
        .into_iter()
        .collect();
    remaining
        .iter()
        .enumerate()
        .filter(|(k, _)| *k != candidate)
        .filter_map(|(_, rp)| {
            let Pattern::Triple(tp) = &rp.pattern else {
                return None;
            };
            let o = tp.o.as_var()?;
            let s = tp.s.as_var()?;
            // Object newly bound by the candidate; subject still new (the probe shape).
            if produced.contains(&o) && !produced.contains(&s) && !bound_vars.contains(&s) {
                property_stats(stats, &tp.p).map(|p| p.count)
            } else {
                None
            }
        })
        .max()
        .unwrap_or(0)
}

/// A disconnected `?x rdf:type <const>` class anchor: a `rdf:type` triple whose
/// object is a constant class and whose subject variable is part of neither the
/// bound set nor the producer component. Seeding/placing from such a triple
/// drives the join backward off the (often broad) class extension — e.g. `home
/// rdf:type Country` reverse-scanning `IS_PART_OF`/`IS_LOCATED_IN` for every
/// city. Only class anchors are matched: a selective property-value anchor such
/// as `?c name "X"` (cardinality 1) is a *good* disconnected seed and is left
/// alone. See [`try_place_source`].
fn is_disconnected_class_anchor(
    pattern: &Pattern,
    bound_vars: &HashSet<VarId>,
    anchor_vars: &HashSet<VarId>,
) -> bool {
    let Pattern::Triple(tp) = pattern else {
        return false;
    };
    if !tp.p.is_rdf_type() || !matches!(tp.o, Term::Iri(_) | Term::Sid(_)) {
        return false;
    }
    match &tp.s {
        Ref::Var(v) => !bound_vars.contains(v) && !anchor_vars.contains(v),
        _ => false,
    }
}

/// Seed-candidate pool, phase 1: sources joinable with the bound set, or — when
/// none are (e.g. the only forward continuation is a not-yet-placed producer) —
/// every source as a fallback. Returns indices into `remaining`.
fn connected_or_fallback_pool(
    remaining: &[RankedPattern],
    bound_vars: &HashSet<VarId>,
) -> Vec<usize> {
    let has_bound = !bound_vars.is_empty();
    let connected: Vec<usize> = remaining
        .iter()
        .enumerate()
        .filter(|(_, rp)| !has_bound || pattern_shares_variables(&rp.pattern, bound_vars))
        .map(|(idx, _)| idx)
        .collect();
    if connected.is_empty() {
        (0..remaining.len()).collect()
    } else {
        connected
    }
}

/// Seed-candidate pool, phase 2: drop "broad index" sources so they cannot win
/// the seed and flip the chain into a scattered reverse object-drive:
///   * disconnected `rdf:type <const>` class anchors (the IC3 chain-A
///     `home:Country` reverse-drive), and
///   * RDF-star annotation sidecars `?ann f:reifiesSubject/Object ?x`, which
///     index every annotated edge — seeding from one scans the whole sidecar
///     instead of driving the concrete base edge / `f:reifiesPredicate`
///     discriminator (the IC5 `HAS_MEMBER` reified-edge case).
///
/// Applies ONLY when a pipeline is active (bound vars or a producer) AND a
/// connected alternative exists — otherwise the broad source IS the legitimate
/// seed and is kept. Deliberately narrow: a selective property-value anchor such
/// as `?c name "X"` is never demoted, and demotion never empties the pool.
/// Returns `base_pool` unchanged when nothing is demoted.
fn demote_disconnected_class_anchors(
    base_pool: Vec<usize>,
    remaining: &[RankedPattern],
    bound_vars: &HashSet<VarId>,
    anchor_vars: &HashSet<VarId>,
) -> Vec<usize> {
    let pipeline_active = !bound_vars.is_empty() || !anchor_vars.is_empty();
    let connected = |rp: &RankedPattern| {
        pattern_shares_variables(&rp.pattern, bound_vars)
            || pattern_shares_variables(&rp.pattern, anchor_vars)
    };
    let has_connected_alt = pipeline_active && remaining.iter().any(connected);
    if !has_connected_alt {
        return base_pool;
    }
    // Sidecar demotion exists to hand the seed to the concrete base edge.
    // For an UNTYPED relationship the chain's `f:reifiesPredicate` triple
    // joins on the base edge's predicate VAR, so once the base is placed the
    // connected pool can be nothing but the chain itself — demoting
    // reifiesSubject/reifiesObject would then crown reifiesPredicate, whose
    // bound-object fan is ~(sidecar / #relationship-types) per driving row
    // (the KB `p.p` OOM). Only demote sidecars while a connected
    // non-annotation-chain alternative is still available to seed.
    let has_non_chain_alt = remaining
        .iter()
        .any(|rp| connected(rp) && !is_annotation_chain_triple(&rp.pattern));
    let demoted: Vec<usize> = base_pool
        .iter()
        .copied()
        .filter(|&i| {
            let p = &remaining[i].pattern;
            !is_disconnected_class_anchor(p, bound_vars, anchor_vars)
                && !(has_non_chain_alt
                    && is_broad_annotation_sidecar(p)
                    && !reifier_subject_bound(p, bound_vars))
        })
        .collect();
    if demoted.is_empty() {
        base_pool
    } else {
        demoted
    }
}

/// Rank two seed candidates `i`/`j` (lower = better). The whole tie-break chain
/// lives here, one level per `then_with`, in strict priority order:
///   1. **search-source priority** — only at seed time (no bound vars), so a
///      search source emits its result IDs/IriMatch bindings before plain
///      triples consume them;
///   2. **estimated cardinality** — the primary signal;
///   3. **unlocked deferred FILTER** — among EQUAL-cardinality starts only,
///      prefer the one whose new variables let a still-pending FILTER run (see
///      [`unlocks_deferred_filter`]): a filter can only drop rows, so it shrinks
///      the stream every later probe has to pay for;
///   4. **unlocked object→subject hash scan** — among EQUAL-cardinality starts
///      only, prefer the one that keeps the LARGER predicate hash-able rather
///      than forward-joining over a big intermediate (the BSBM-BI bowtie: 46× on
///      BI-1's F2);
///   5. **original position** — stable final tie-break.
fn rank_seed_candidates(
    i: usize,
    j: usize,
    remaining: &[RankedPattern],
    bound_vars: &HashSet<VarId>,
    stats: Option<&StatsView>,
    has_bound: bool,
    deferred: &[DeferredPattern],
) -> std::cmp::Ordering {
    let search_priority = |pattern: &Pattern| match pattern {
        Pattern::IndexSearch(_)
        | Pattern::VectorSearch(_)
        | Pattern::GeoSearch(_)
        | Pattern::S2Search(_) => 0_u8,
        _ => 1_u8,
    };
    let ci = remaining[i].estimate(bound_vars, stats);
    let cj = remaining[j].estimate(bound_vars, stats);
    let (ri, rj) = if has_bound {
        (ci.row_count(), cj.row_count())
    } else {
        (
            seed_rank_rows(&remaining[i].pattern, ci.row_count(), stats),
            seed_rank_rows(&remaining[j].pattern, cj.row_count(), stats),
        )
    };

    // 1. Search sources seed first — but only before anything is bound.
    let by_search = if has_bound {
        std::cmp::Ordering::Equal
    } else {
        search_priority(&remaining[i].pattern).cmp(&search_priority(&remaining[j].pattern))
    };
    by_search
        // 2. Primary: estimated cardinality (for the seed, a `GRAPH` block's
        //    per-row cost downstream weighs in: `seed_rank_rows`).
        .then_with(|| ri.partial_cmp(&rj).unwrap_or(std::cmp::Ordering::Equal))
        // 3. Equal-cardinality only: let a pending FILTER run as early as possible.
        .then_with(|| {
            let fi = unlocks_deferred_filter(&remaining[i], bound_vars, deferred);
            let fj = unlocks_deferred_filter(&remaining[j], bound_vars, deferred);
            fj.cmp(&fi)
        })
        // 4. Equal-cardinality only: keep the larger predicate hash-able.
        .then_with(|| {
            let bi = unlocked_object_hash_scan(i, remaining, bound_vars, stats);
            let bj = unlocked_object_hash_scan(j, remaining, bound_vars, stats);
            bj.cmp(&bi)
        })
        // 5. Stable: original position.
        .then_with(|| remaining[i].orig_index.cmp(&remaining[j].orig_index))
}

/// Tie-break signal for join ordering: would placing `candidate` make a
/// still-deferred FILTER that *pins* one of its new variables ready to run?
///
/// Among candidates the cost model cannot separate, the one whose new
/// variable feeds an equality or a two-sided range filter shrinks the stream
/// before the remaining probes pay for it. BSBM Explore Q5: the candidate
/// product's three bound-subject probes all estimate ~1 row, but two of them
/// feed `±k` windows that discard ~97% of candidates; original position put
/// the unfiltered `rdfs:label` probe first, so every candidate paid for a label
/// lookup the filters then threw away (~25% of the query at 10M products).
///
/// Only pinning filters qualify (see [`filter_pins_var`]). A one-sided bound
/// is not a reliable reducer: BSBM Q7's `?date > now` keeps half the offers,
/// and hoisting its probe ahead of `?offer :vendor ?vendor` delayed the
/// selective `?vendor :country <DE>` existence check behind it — measured +15%
/// on Q7 at 100M. BIND, VALUES and the order-sensitive deferred forms never count, and
/// `candidate` must contribute one of the filter's variables (a filter that
/// is already ready was drained earlier).
fn unlocks_deferred_filter(
    candidate: &RankedPattern,
    bound_vars: &HashSet<VarId>,
    deferred: &[DeferredPattern],
) -> bool {
    let produced: HashSet<VarId> = candidate.pattern.produced_vars().into_iter().collect();
    if produced.is_empty() {
        return false;
    }
    deferred.iter().any(|dp| {
        let Pattern::Filter(expr) = &dp.pattern else {
            return false;
        };
        dp.required_vars
            .iter()
            .all(|v| produced.contains(v) || bound_vars.contains(v))
            && produced
                .iter()
                .any(|v| dp.required_vars.contains(v) && filter_pins_var(expr, *v))
    })
}

/// Does `expr` pin `v` to a point or a bounded interval — `?v = e`, `?v IN
/// (...)`, or both a lower and an upper bound on `?v` across the conjuncts of
/// an AND (a `(lo < ?v < hi)` sandwich included) — with every comparand free
/// of `v`? One-sided bounds, negations and other predicates do not pin.
fn filter_pins_var(expr: &Expression, v: VarId) -> bool {
    fn visit(expr: &Expression, v: VarId, lower: &mut bool, upper: &mut bool, eq: &mut bool) {
        let Expression::Call { func, args } = expr else {
            return;
        };
        let is_v = |e: &Expression| matches!(e, Expression::Var(x) if *x == v);
        let free_of_v = |e: &Expression| !e.referenced_vars().contains(&v);
        match func {
            Function::And => {
                for arg in args {
                    visit(arg, v, lower, upper, eq);
                }
            }
            Function::In if args.first().is_some_and(is_v) && args[1..].iter().all(free_of_v) => {
                *eq = true;
            }
            Function::Eq | Function::Lt | Function::Le | Function::Gt | Function::Ge => {
                if args.len() == 3 && is_v(&args[1]) && free_of_v(&args[0]) && free_of_v(&args[2]) {
                    match func {
                        Function::Eq => *eq = true,
                        _ => {
                            *lower = true;
                            *upper = true;
                        }
                    }
                    return;
                }
                if args.len() != 2 {
                    return;
                }
                let var_on_left = match (&args[0], &args[1]) {
                    (a, other) if is_v(a) && free_of_v(other) => true,
                    (other, b) if is_v(b) && free_of_v(other) => false,
                    _ => return,
                };
                match (func, var_on_left) {
                    (Function::Eq, _) => *eq = true,
                    (Function::Lt | Function::Le, true) | (Function::Gt | Function::Ge, false) => {
                        *upper = true;
                    }
                    _ => *lower = true,
                }
            }
            _ => {}
        }
    }
    let (mut lower, mut upper, mut eq) = (false, false, false);
    visit(expr, v, &mut lower, &mut upper, &mut eq);
    eq || (lower && upper)
}

/// A broad RDF-star annotation *sidecar* triple: `?ann f:reifiesSubject ?s` or
/// `?ann f:reifiesObject ?o`. These index every annotated edge in the ledger, so
/// seeding from one (e.g. `?ann f:reifiesObject ?friend`) scans the whole
/// annotation sidecar before the concrete base edge or the `f:reifiesPredicate`
/// discriminator narrows it to one predicate — like scanning a global secondary
/// index before choosing the table. `f:reifiesPredicate` is deliberately NOT
/// matched: its object is the concrete base predicate, so it *is* the
/// discriminator and a good driver. Demoted from the seed pool by
/// [`try_place_source`] whenever a connected alternative (the base edge) exists.
fn is_broad_annotation_sidecar(pattern: &Pattern) -> bool {
    let Pattern::Triple(tp) = pattern else {
        return false;
    };
    match &tp.p {
        Ref::Sid(sid) => {
            sid.namespace_code == fluree_vocab::namespaces::FLUREE_DB
                && (sid.name.as_ref() == fluree_vocab::db::REIFIES_SUBJECT
                    || sid.name.as_ref() == fluree_vocab::db::REIFIES_OBJECT)
        }
        _ => false,
    }
}

/// A sidecar is only *broad* while its reifier subject is unbound. Once
/// `?ann` is bound — by a body triple placed earlier or by the chain's own
/// `f:reifiesPredicate` step — `?ann f:reifiesObject ?o` is a one-row
/// subject probe, and demoting it hands the seed to whichever connected
/// non-chain triple remains: the base edge with only `(s, p)` bound (fan =
/// out-degree) or a body triple such as `?ann :derives_from ?x` (fan =
/// annotations per reifier). Every later per-row probe then runs once per
/// fanned row instead of once per reifier — the StarBench P2 / P11 timeouts.
fn reifier_subject_bound(pattern: &Pattern, bound_vars: &HashSet<VarId>) -> bool {
    match pattern {
        Pattern::Triple(tp) => tp.s.as_var().is_some_and(|v| bound_vars.contains(&v)),
        _ => false,
    }
}

/// Any triple of the `f:reifies*` annotation chain (all three system
/// predicates, unlike [`is_broad_annotation_sidecar`] which excludes the
/// `f:reifiesPredicate` discriminator). Used by
/// [`demote_disconnected_class_anchors`] to detect when demoting the
/// sidecars would leave the chain to seed itself.
fn is_annotation_chain_triple(pattern: &Pattern) -> bool {
    let Pattern::Triple(tp) = pattern else {
        return false;
    };
    match &tp.p {
        Ref::Sid(sid) => {
            sid.namespace_code == fluree_vocab::namespaces::FLUREE_DB
                && matches!(
                    sid.name.as_ref(),
                    fluree_vocab::db::REIFIES_SUBJECT
                        | fluree_vocab::db::REIFIES_PREDICATE
                        | fluree_vocab::db::REIFIES_OBJECT
                )
        }
        _ => false,
    }
}

/// Try to place the best source. Returns true if one was placed.
///
/// Three phases (each a named helper): build the connected/fallback candidate
/// pool, demote broad-index sources — disconnected `rdf:type <const>` class
/// anchors and RDF-star annotation sidecars — when a connected alternative
/// exists (see [`demote_disconnected_class_anchors`]), then pick the best by
/// [`rank_seed_candidates`]. `anchor_vars` are the outputs
/// of uncorrelated WITH-subquery producers (see `reorder_patterns`) — a
/// pseudo-bound pipeline component for both the connectivity test and the
/// demotion guard.
fn try_place_source(
    remaining: &mut Vec<RankedPattern>,
    bound_vars: &mut HashSet<VarId>,
    stats: Option<&StatsView>,
    result: &mut Vec<Pattern>,
    anchor_vars: &HashSet<VarId>,
    deferred: &[DeferredPattern],
    placed: &mut HashSet<usize>,
) -> bool {
    if remaining.is_empty() {
        return false;
    }

    let has_bound = !bound_vars.is_empty();
    let base_pool = connected_or_fallback_pool(remaining, bound_vars);
    let pool = demote_disconnected_class_anchors(base_pool, remaining, bound_vars, anchor_vars);

    let best_idx = pool.into_iter().min_by(|&i, &j| {
        rank_seed_candidates(i, j, remaining, bound_vars, stats, has_bound, deferred)
    });

    if let Some(idx) = best_idx {
        let rp = remaining.remove(idx);
        for v in rp.pattern.produced_vars() {
            bound_vars.insert(v);
        }
        placed.insert(rp.orig_index);
        result.push(rp.pattern);
        true
    } else {
        false
    }
}

/// Try to place the best eligible expander. Returns true if one was placed.
fn try_place_expander(
    remaining: &mut Vec<RankedPattern>,
    bound_vars: &mut HashSet<VarId>,
    stats: Option<&StatsView>,
    result: &mut Vec<Pattern>,
    placed: &mut HashSet<usize>,
) -> bool {
    let eligible_idx = remaining
        .iter()
        .enumerate()
        .filter(|(_, rp)| pattern_shares_variables(&rp.pattern, bound_vars))
        .min_by(|(_, a), (_, b)| {
            let ca = a.estimate(bound_vars, stats);
            let cb = b.estimate(bound_vars, stats);
            ca.multiplier()
                .partial_cmp(&cb.multiplier())
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.orig_index.cmp(&b.orig_index))
        })
        .map(|(idx, _)| idx);

    if let Some(idx) = eligible_idx {
        let rp = remaining.remove(idx);
        for v in rp.pattern.produced_vars() {
            bound_vars.insert(v);
        }
        placed.insert(rp.orig_index);
        result.push(rp.pattern);
        true
    } else {
        false
    }
}

/// Drain all deferred patterns whose required variables are currently bound.
///
/// For FILTER, the required variables are the expression's referenced variables.
/// For BIND, the required variables are the expression's referenced variables
/// (the target variable is an *output*, not an input).
///
/// BIND outputs are added to `bound_vars` after placement, which may enable
/// further deferred patterns.  The function loops until no more can be placed.
/// Among simultaneously-ready patterns, original position order is preserved.
///
/// When the last element of `result` is a compound pattern (UNION, Graph, or
/// Service), ready deferred patterns are nested *into* the compound pattern's
/// inner lists instead of being appended after it. This allows filters and
/// binds to participate in the compound pattern's inner `reorder_patterns`
/// pipeline, enabling filter pushdown and inline evaluation within each branch.
fn drain_ready_deferred(
    deferred: &mut Vec<DeferredPattern>,
    bound_vars: &mut HashSet<VarId>,
    result: &mut Vec<Pattern>,
    placed: &mut HashSet<usize>,
) {
    loop {
        // Find all deferred patterns whose inputs are satisfied.
        let mut ready_indices: Vec<usize> = deferred
            .iter()
            .enumerate()
            .filter(|(_, dp)| {
                dp.required_vars.is_subset(bound_vars)
                    && dp.after_indices.iter().all(|i| placed.contains(i))
                    && dp.binders.iter().all(|b| b.settled(placed))
            })
            .map(|(idx, _)| idx)
            .collect();

        if ready_indices.is_empty() {
            break;
        }

        // A lookup goes after anything else that is ready: a filter saves it
        // requests, and a BIND may make another filter ready.
        let is_lookup =
            |idx: &usize| crate::lookup::any_lookup(std::slice::from_ref(&deferred[*idx].pattern));
        if ready_indices.iter().any(is_lookup) && !ready_indices.iter().all(is_lookup) {
            ready_indices.retain(|idx| !is_lookup(idx));
        }

        // Remove in reverse order to preserve indices, then sort by original
        // position, constant-IRI BINDs first: nothing in a ready batch depends on
        // another, and the plan builder seeds the triples only from a constant
        // IRI that no literal BIND precedes (`where_plan::bind_seeds_block`).
        let mut ready: Vec<DeferredPattern> = ready_indices
            .into_iter()
            .rev()
            .map(|idx| deferred.remove(idx))
            .collect();
        ready.sort_by_key(|dp| {
            let constant_iri_bind =
                matches!(&dp.pattern, Pattern::Bind { expr, .. } if expr.is_constant_iri());
            (!constant_iri_bind, dp.orig_index)
        });

        for dp in ready {
            let nested = dp.nestable
                && result
                    .split_last_mut()
                    .is_some_and(|(last, before)| try_nest_deferred(last, &dp, before));

            // A deferred pattern's produced variables must enter the bound set
            // so later patterns referencing them place after and correlate.
            // This covers BIND/UNWIND (their target var) and a deferred
            // ShortestPath (its path var) — without it, e.g. an UNWIND that
            // reads a deferred shortestPath's path never becomes ready and
            // lands after a property accessor on the unwound var, cross-joining.
            for v in dp.pattern.produced_vars() {
                bound_vars.insert(v);
            }
            placed.insert(dp.orig_index);

            if !nested {
                result.push(dp.pattern);
            }
        }
    }
}

/// The lookups of a group, by index: the variables each wants from the rows it runs on,
/// and the patterns it follows.
type Lookups = HashMap<usize, (HashSet<VarId>, Vec<usize>)>;

/// Where a lookup runs among the joins of its group.
#[derive(Default)]
struct LookupPlace {
    /// The patterns it runs after: each may drop a row, or bind what a filter
    /// drops one by, and so save a request.
    ahead: Vec<usize>,
    /// The joins that run after it, as only its output connects them to its
    /// subjects. Ahead of it they would multiply with the rest.
    behind: Vec<usize>,
}

/// Place the lookup at `i`, which wants the variables `wanted`.
fn place_lookup(
    i: usize,
    wanted: &HashSet<VarId>,
    patterns: &[Pattern],
    barriers: &[Vec<usize>],
    seed: &HashSet<VarId>,
) -> LookupPlace {
    let produced: Vec<Vec<VarId>> = patterns.iter().map(Pattern::produced_vars).collect();
    let read: Vec<Vec<VarId>> = patterns.iter().map(Pattern::referenced_vars).collect();
    // What cannot run before it: a pattern that reads something only it binds,
    // or that waits for one that does.
    let mut waits = HashSet::from([i]);
    loop {
        let mut elsewhere = seed.clone();
        for (j, vars) in produced.iter().enumerate() {
            if !waits.contains(&j) {
                elsewhere.extend(vars);
            }
        }
        let only_behind: HashSet<VarId> = waits
            .iter()
            .flat_map(|&j| &produced[j])
            .filter(|v| !elsewhere.contains(v))
            .copied()
            .collect();
        let more: Vec<usize> = (0..patterns.len())
            .filter(|j| !waits.contains(j))
            .filter(|&j| {
                barriers[j].iter().any(|b| waits.contains(b))
                    || read[j].iter().any(|v| only_behind.contains(v))
            })
            .collect();
        if more.is_empty() {
            break;
        }
        waits.extend(more);
    }
    // What it cannot run before, for a left join or a MINUS between them. A MINUS
    // follows all that is bound before it.
    let mut first: HashSet<usize> = HashSet::new();
    let mut open = barriers[i].clone();
    while let Some(j) = open.pop() {
        if first.insert(j) {
            open.extend(&barriers[j]);
            if patterns[j].order_role() == OrderRole::AntiJoin {
                open.extend((0..j).filter(|&k| !produced[k].is_empty()));
            }
        }
    }
    let mut joins: Vec<usize> = (0..patterns.len())
        .filter(|j| !waits.contains(j))
        .filter(|&j| {
            matches!(
                patterns[j].order_role(),
                OrderRole::Join | OrderRole::LeftJoin
            ) && !matches!(patterns[j], Pattern::Bind { .. } | Pattern::Unwind { .. })
                && !crate::lookup::any_lookup(std::slice::from_ref(&patterns[j]))
        })
        .collect();
    let mut place = LookupPlace::default();
    let mut connected: HashSet<VarId> = wanted.union(seed).copied().collect();
    connected.extend(crate::lookup::asked_vars(&patterns[i]));
    while let Some(at) = joins
        .iter()
        .position(|&j| read[j].iter().any(|v| connected.contains(v)))
    {
        let j = joins.remove(at);
        connected.extend(&read[j]);
        place.ahead.push(j);
    }
    let output: HashSet<VarId> = produced[i].iter().copied().collect();
    let (behind, mut apart): (Vec<usize>, Vec<usize>) = joins
        .into_iter()
        .partition(|&j| !first.contains(&j) && read[j].iter().any(|v| output.contains(v)));
    // What is left shares nothing with the lookup. It can still match nothing,
    // such as a triple about a subject the query writes out, and then there is
    // no row to ask for. Joined to one that runs behind, it follows that one.
    let mut following: HashSet<VarId> = behind.iter().flat_map(|&j| &read[j]).copied().collect();
    while let Some(at) = apart
        .iter()
        .position(|&j| read[j].iter().any(|v| following.contains(v)))
    {
        following.extend(&read[apart.remove(at)]);
    }
    place.ahead.extend(apart);
    place.behind = behind;
    place
}

/// Whether the test at `i`, a `MINUS`, `EXISTS` or `NOT EXISTS`, keeps the same
/// rows with the lookup at `j` still to run: it reads nothing the lookup adds.
fn tests_without_lookup(i: usize, j: usize, patterns: &[Pattern], lookups: &Lookups) -> bool {
    let Some((wanted, _)) = lookups.get(&j) else {
        return false;
    };
    let read = patterns[i].referenced_vars();
    patterns[j]
        .produced_vars()
        .iter()
        .all(|v| wanted.contains(v) || !read.contains(v))
}

/// Variables a subquery correlates on: its SELECT-list variables that are also
/// produced by some OTHER pattern in the enclosing group. These must be bound
/// before the subquery runs, so the planner defers it until they are. An empty
/// result means the subquery is uncorrelated (safe to place early).
///
/// A shared variable that the subquery **produces itself** (binds in its own
/// WHERE — e.g. a `GROUP BY` key) is a JOIN key, not a correlation input:
/// seeding it per outer row is equivalent to evaluating the subquery once and
/// filtering its output to that value, so it can run once and be hash-joined.
///
/// Three safety conditions on this declassification:
/// 1. **No inner slice.** With `LIMIT`/`OFFSET`, the per-row restriction changes
///    which rows survive the slice (e.g. `ORDER BY DESC(?x) LIMIT 1` means "top
///    row per outer binding"), so such a subquery stays genuinely correlated.
/// 2. **Unconditionally bound.** The variable must be bound in *every* subquery
///    solution — NOT only inside a `UNION` branch or `OPTIONAL`. A
///    conditionally-bound var can be Unbound in some output rows; evaluating
///    once and joining would then differ from per-row seeding (an Unbound join
///    key would scan rather than filter). That is exactly [`must_bind_vars`],
///    which this site shares with the VALUES/OPTIONAL barrier so the two
///    cannot drift apart.
/// 3. **Not a pinned import.** A Cypher `CALL (p)` import
///    ([`SubqueryPattern::pinned_vars`]) is a per-row binding by contract. The
///    body can nest a sliced, `DISTINCT` or aggregating `WITH` that reads it,
///    where per-row seeding and one evaluation differ, so the import stays a
///    correlation input and the CALL waits for its producer. The executor
///    still evaluates once and hash-joins when the body allows it.
fn subquery_correlation_vars(
    sq: &SubqueryPattern,
    siblings: &[Pattern],
    self_idx: usize,
) -> HashSet<VarId> {
    let select: HashSet<VarId> = sq.select.iter().copied().collect();
    if select.is_empty() {
        return HashSet::new();
    }
    // Variables the subquery binds in EVERY solution on its own — but only when
    // no inner slice makes per-row seeding result-sensitive. This is the
    // must-bind question, so it uses the shared [`must_bind_vars`]: a var bound
    // only in a UNION branch or an OPTIONAL is NOT declassified, while the
    // WITH-pipeline binders (UNWIND, BIND, VALUES) alongside triples and
    // property paths ARE counted — otherwise a var the subquery produces via one
    // of them is mistaken for an external correlation, the subquery is deferred
    // on a var only it can bind (so it never becomes ready and is placed last),
    // and a consuming OPTIONAL/Filter runs first uncorrelated, clobbering it.
    //
    // This replaced an inline `matches!` allow-list that stated the same rule
    // but was flat (no Graph/Service recursion) and treated UNION as wholly
    // absent rather than intersecting its branches.
    let self_produced: HashSet<VarId> = if sq.limit.is_none() && sq.offset.is_none() {
        sq.patterns
            .iter()
            .flat_map(|p| must_bind_vars(p, BindTargets::Bound))
            .collect()
    } else {
        HashSet::new()
    };
    // A correlation input must be bound BEFORE the subquery runs, so only a
    // PRECEDING sibling can supply one. A following sibling that re-produces a
    // select var is a downstream CONSUMER, not a correlation — e.g. the Cypher
    // WITH pipeline `… WITH m [ORDER BY m.x] LIMIT n  MATCH (m)-…`: the WITH
    // lowers to this subquery and the trailing MATCH (plus the deterministic
    // `?#__prop_m_x` accessor a later `RETURN m.x` shares) re-produces `m`/`m.x`
    // AFTER it. Without the position guard those looked like correlations on a
    // sliced subquery (slice empties `self_produced`), so the WITH was deferred
    // behind its own consumer and the consuming MATCH ran first as an unseeded
    // scan — silently empty results or an ignored limit. Restricting to
    // preceding siblings keeps a genuinely correlated sliced sub-SELECT (its
    // producer precedes it) per-row while letting the WITH producer lead.
    let mut corr = HashSet::new();
    for (j, p) in siblings.iter().enumerate().take(self_idx) {
        debug_assert!(j < self_idx);
        for v in p.produced_vars() {
            if select.contains(&v) && (!self_produced.contains(&v) || sq.pinned_vars.contains(&v)) {
                corr.insert(v);
            }
        }
    }
    corr
}

/// Variables a subquery binds itself and exposes in its SELECT — its
/// WITH-pipeline outputs. A sibling that consumes one of these must run after
/// the subquery (see the call site in `reorder_patterns`).
fn subquery_produced_select_vars(sq: &SubqueryPattern) -> HashSet<VarId> {
    let select: HashSet<VarId> = sq.select.iter().copied().collect();
    sq.patterns
        .iter()
        .flat_map(Pattern::produced_vars)
        .filter(|v| select.contains(v))
        .collect()
}

/// The vars an uncorrelated sub-SELECT contributes as WITH-pipeline OUTPUTS —
/// the ones a *later* sibling genuinely has to wait for. This is
/// [`subquery_produced_select_vars`] minus any **GROUP BY key that another
/// sibling in the same block also produces**.
///
/// A shared GROUP BY key is a JOIN KEY, not a pipeline output: the subquery is
/// an aggregate lookup table keyed by it, so a sibling that establishes that
/// key must NOT be deferred behind the lookup. This is the BSBM BI-8 shape —
/// `{ SELECT ?product (avg(?price) AS ?avgPrice) … GROUP BY ?product }` sitting
/// after `?product a :PT . ?offer :product ?product …`: `?product` is already
/// established by the offer scan, and only the aggregate `?avgPrice` is a new
/// output (consumed by a later FILTER, which the normal filter deferral already
/// orders). Treating `?product` as a pipeline output deferred the offer scan
/// behind the per-`?product` average lookup and blew the plan up (>3000x).
///
/// Cypher `WITH [DISTINCT] ?friend` producers have no shared GROUP BY key
/// (DISTINCT is not an explicit `GROUP BY`), so `?friend` stays an output and
/// the consuming pattern still defers — the IC3/IC9 win is preserved.
fn subquery_pipeline_output_vars(
    sq: &SubqueryPattern,
    siblings: &[Pattern],
    self_idx: usize,
) -> HashSet<VarId> {
    let mut outputs = subquery_produced_select_vars(sq);
    let group_keys: HashSet<VarId> = sq
        .grouping
        .as_ref()
        .map(|g| g.group_by_vars().collect())
        .unwrap_or_default();
    if group_keys.is_empty() {
        return outputs;
    }
    let sibling_produced: HashSet<VarId> = siblings
        .iter()
        .enumerate()
        .filter(|(j, _)| *j != self_idx)
        .flat_map(|(_, p)| p.produced_vars())
        .collect();
    outputs.retain(|v| !(group_keys.contains(v) && sibling_produced.contains(v)));
    outputs
}

/// The *input* variables of a deferred pattern: the ones that must be bound
/// before it can execute, and the ones [`attach_filter_binders`] waits on.
///
/// - FILTER: all referenced variables
/// - BIND / UNWIND: the expression's variables, not the target variable
/// - ShortestPath: its start anchors
/// - EXISTS / NOT EXISTS: every variable they mention
fn deferred_required_vars(pattern: &Pattern) -> Vec<VarId> {
    match pattern {
        Pattern::Filter(expr) => expr.referenced_vars(),
        Pattern::Bind { expr, .. } => expr.referenced_vars(),
        Pattern::Unwind { list, .. } => list.referenced_vars(),
        // Only the start anchors an Enumerate path search; requiring the end
        // would deadlock when no other pattern produces it.
        Pattern::ShortestPath(sp) => sp.required_input_vars(),
        // EXISTS / NOT EXISTS correlate on everything they mention. Other
        // patterns should not be classified as Deferred, but handle
        // gracefully by returning all referenced variables.
        other => other.referenced_vars(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::triple::Term;
    use crate::ir::GraphName;
    use fluree_db_core::{PropertyStatData, Sid, StatsView};
    use std::sync::Arc;

    fn make_pattern(s: VarId, p_name: &str, o: VarId) -> TriplePattern {
        TriplePattern::new(Ref::Var(s), Ref::Sid(Sid::new(100, p_name)), Term::Var(o))
    }

    fn triple(s: VarId, p_name: &str, o: VarId) -> Pattern {
        Pattern::Triple(make_pattern(s, p_name, o))
    }

    fn optional(s: VarId, p_name: &str, o: VarId) -> Pattern {
        Pattern::Optional(vec![triple(s, p_name, o)])
    }

    /// Well-designed: every variable the OPTIONAL shares with its group is
    /// bound by a required pattern written before it. No barrier fires beyond
    /// the first binder of `?s`, so the trailing `?s r ?y` may still be hoisted
    /// into the star ahead of the OPTIONAL and the plan is unchanged.
    #[test]
    fn left_join_barrier_leaves_well_designed_groups_free() {
        let (s, o, x, y) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let patterns = vec![triple(s, "p", o), optional(s, "q", x), triple(s, "r", y)];
        let barriers = left_join_order_barriers(&patterns, &HashSet::new());
        assert_eq!(barriers, vec![vec![], vec![0], vec![]]);

        let reordered = reorder_patterns(&patterns, None, &HashSet::new());
        let optional_at = reordered
            .iter()
            .position(|p| matches!(p, Pattern::Optional(_)))
            .expect("optional placed");
        assert_eq!(
            optional_at, 2,
            "both triples join ahead of the OPTIONAL: {reordered:?}"
        );
    }

    /// #1924: the triple after the OPTIONAL shares `?org`, which nothing before
    /// the OPTIONAL binds, so it is held behind it.
    #[test]
    fn left_join_barrier_holds_triple_sharing_an_optional_var() {
        let (p, f, org, y) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let patterns = vec![
            triple(p, "knows", f),
            optional(p, "worksFor", org),
            triple(y, "worksFor", org),
        ];
        let barriers = left_join_order_barriers(&patterns, &HashSet::new());
        assert_eq!(barriers, vec![vec![], vec![0], vec![1]]);
    }

    /// A seed variable unbound on some rows settles nothing: the OPTIONAL can
    /// still introduce `?org` on those rows, so the triple reading it stays
    /// behind the OPTIONAL. Only a seed binding `?org` on every row frees it.
    #[test]
    fn left_join_barrier_ignores_a_seed_var_unbound_on_some_rows() {
        let (p, y, org) = (VarId(0), VarId(1), VarId(2));
        let patterns = vec![optional(p, "worksFor", org), triple(y, "worksFor", org)];
        let schema: HashSet<VarId> = [p, org].into_iter().collect();

        let partly_bound = SeedVars {
            schema: schema.clone(),
            bound_in_every_row: [p].into_iter().collect(),
        };
        let reordered = reorder_patterns_with_seed(&patterns, None, &partly_bound);
        assert!(
            matches!(reordered.first(), Some(Pattern::Optional(_))),
            "{reordered:?}"
        );

        let barriers = left_join_order_barriers(&patterns, &schema);
        assert_eq!(barriers, vec![Vec::<usize>::new(), vec![]]);
    }

    /// #1690 under a seed: the trailing VALUES stays behind the OPTIONAL that
    /// introduces `?f` when the seed leaves `?f` unbound on some rows.
    #[test]
    fn values_barrier_ignores_a_seed_var_unbound_on_some_rows() {
        let (s, n, f) = (VarId(0), VarId(1), VarId(2));
        let values = Pattern::Values {
            vars: vec![f],
            rows: vec![vec![crate::binding::Binding::iri("ex:alice")]],
        };
        let patterns = vec![triple(s, "name", n), optional(s, "friend", f), values];
        let is_values = |p: &Pattern| matches!(p, Pattern::Values { .. });
        let is_optional = |p: &Pattern| matches!(p, Pattern::Optional(_));

        let partly_bound = SeedVars {
            schema: [f].into_iter().collect(),
            bound_in_every_row: HashSet::new(),
        };
        let reordered = reorder_patterns_with_seed(&patterns, None, &partly_bound);
        assert!(
            reordered.iter().position(is_optional) < reordered.iter().position(is_values),
            "{reordered:?}"
        );

        let all_bound = SeedVars::all_bound([f].into_iter().collect());
        let reordered = reorder_patterns_with_seed(&patterns, None, &all_bound);
        assert!(
            reordered.iter().position(is_values) < reordered.iter().position(is_optional),
            "with `?f` bound on every row the VALUES may seed: {reordered:?}"
        );
    }

    /// #1925: two OPTIONALs sharing `?f` keep their written order, even though
    /// the first shares nothing with the required pattern.
    #[test]
    fn left_join_barrier_orders_optionals_sharing_a_var() {
        let (s, n, f, k) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let patterns = vec![
            triple(s, "name", n),
            optional(k, "g", f),
            optional(s, "fr", f),
        ];
        let barriers = left_join_order_barriers(&patterns, &HashSet::new());
        assert_eq!(barriers, vec![vec![], vec![], vec![0, 1]]);

        let reordered = reorder_patterns(&patterns, None, &HashSet::new());
        assert_eq!(
            format!("{reordered:?}"),
            format!("{patterns:?}"),
            "written order is the only sound order"
        );
    }

    /// What a MINUS removes depends on whether `?a` is bound yet, so a pattern that binds
    /// it stays behind. One that does not, or that binds what every row has, is free.
    #[test]
    fn a_minus_holds_back_what_binds_one_of_its_variables() {
        let (s, a, q, n) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let minus = || Pattern::Minus(vec![triple(s, "status", a)]);
        let bind = |var| Pattern::Bind {
            var,
            expr: Expression::Const(fluree_db_core::FlakeValue::Long(1)),
        };
        let values = |var| Pattern::Values {
            vars: vec![var],
            rows: vec![vec![crate::binding::Binding::iri("ex:open")]],
        };
        let after = |later: Pattern| {
            let patterns = [triple(s, "name", n), minus(), later];
            let barriers = left_join_order_barriers(&patterns, &HashSet::new());
            let place = |of: &Pattern, order: &[Pattern]| {
                let of = format!("{of:?}");
                order.iter().position(|p| format!("{p:?}") == of).unwrap()
            };
            let order = reorder_patterns(&patterns, None, &HashSet::new());
            let is_behind = place(&patterns[2], &order) > place(&patterns[1], &order);
            assert!(is_behind || barriers[2].is_empty(), "{order:?}");
            !barriers[2].is_empty()
        };
        for later in [
            triple(q, "status", a),
            values(a),
            bind(a),
            optional(q, "status", a),
            Pattern::Union(vec![vec![triple(q, "status", a)], vec![bind(n)]]),
            subquery_selecting(a, "of", q),
        ] {
            assert!(after(later.clone()), "{later:?}");
        }
        for later in [
            triple(s, "knows", q),
            values(s),
            Pattern::Filter(Expression::Var(a)),
            Pattern::Minus(vec![triple(q, "status", a)]),
        ] {
            assert!(!after(later.clone()), "{later:?}");
        }
        // With nothing before it to remove from, it waits for its own variables.
        let first = [minus(), triple(q, "status", a), triple(s, "name", n)];
        let barriers = left_join_order_barriers(&first, &HashSet::new());
        assert_eq!(barriers, vec![Vec::<usize>::new(); 3]);
    }

    /// Groups with no OPTIONAL or MINUS pay nothing.
    #[test]
    fn left_join_barrier_is_empty_without_optionals() {
        let (s, o, y) = (VarId(0), VarId(1), VarId(2));
        let patterns = vec![triple(s, "p", o), triple(y, "r", o)];
        assert_eq!(
            left_join_order_barriers(&patterns, &HashSet::new()),
            vec![Vec::<usize>::new(); 2]
        );
    }

    fn subquery_selecting(out: VarId, p_name: &str, other: VarId) -> Pattern {
        Pattern::Subquery(SubqueryPattern::new(
            vec![out],
            vec![triple(out, p_name, other)],
        ))
    }

    /// An OPTIONAL written before an uncorrelated sub-SELECT whose output it
    /// reads: the OPTIONAL is deferred behind the sub-SELECT as its pipeline
    /// consumer, while the barrier holds the sub-SELECT behind the OPTIONAL.
    /// Neither can move, and the plan must still contain both, in written
    /// order.
    #[test]
    fn left_join_barrier_stall_releases_the_deferred_optional() {
        let (m, x, z) = (VarId(0), VarId(1), VarId(2));
        let patterns = vec![optional(m, "p", x), subquery_selecting(m, "fr", z)];
        let reordered = reorder_patterns(&patterns, None, &HashSet::new());
        assert_eq!(format!("{reordered:?}"), format!("{patterns:?}"));
    }

    /// The same stall behind a required triple.
    #[test]
    fn left_join_barrier_stall_after_a_required_triple_keeps_every_pattern() {
        let (a, b, m, z) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let patterns = vec![
            triple(a, "p", b),
            optional(m, "q", b),
            subquery_selecting(m, "fr", z),
        ];
        let reordered = reorder_patterns(&patterns, None, &HashSet::new());
        assert_eq!(format!("{reordered:?}"), format!("{patterns:?}"));
    }

    #[test]
    fn scalar_pipeline_consumers_wait_for_all_inputs() {
        use crate::ir::{AggregateFn, AggregateSpec, Aggregation, Expression, InputSemantics};
        use fluree_db_core::{FlakeValue, NonEmpty};
        let (key, input, average, bound, output) =
            (VarId(0), VarId(1), VarId(2), VarId(3), VarId(4));
        let grouped = Pattern::Subquery(
            SubqueryPattern::new(
                vec![key, average],
                vec![Pattern::Triple(make_pattern(key, "price", input))],
            )
            .with_uncorrelated()
            .with_grouping(Grouping::Explicit {
                group_by: NonEmpty::singleton(key),
                aggregation: Some(Aggregation {
                    aggregates: NonEmpty::singleton(AggregateSpec {
                        function: AggregateFn::Avg(input, InputSemantics::List),
                        output_var: average,
                    }),
                }),
                having: None,
                binds: vec![],
            }),
        );
        let pipeline = Pattern::Subquery(
            SubqueryPattern::new(
                vec![key, bound],
                vec![
                    // A scalar producer wins the source race over the grouped
                    // price scan, exposing the premature-consumer schedule.
                    Pattern::Values {
                        vars: vec![key],
                        rows: vec![vec![crate::binding::Binding::lit(
                            FlakeValue::Long(1),
                            Sid::xsd_integer(),
                        )]],
                    },
                    Pattern::Bind {
                        var: bound,
                        expr: Expression::Const(FlakeValue::Long(5)),
                    },
                ],
            )
            .with_uncorrelated(),
        );
        let expr = Expression::div(Expression::Var(average), Expression::Var(bound));
        for consumer in [
            Pattern::Bind {
                var: output,
                expr: expr.clone(),
            },
            Pattern::Filter(Expression::gt(
                expr.clone(),
                Expression::Const(FlakeValue::Long(1)),
            )),
            Pattern::Unwind {
                var: output,
                list: expr,
            },
        ] {
            let ordered = reorder_patterns(
                &[grouped.clone(), pipeline.clone(), consumer],
                None,
                &HashSet::new(),
            );
            assert!(
                matches!(
                    ordered.last(),
                    Some(Pattern::Bind { .. } | Pattern::Filter(_) | Pattern::Unwind { .. })
                ),
                "scalar consumer ran before one of its input subqueries: {ordered:?}"
            );
        }

        // A missing variable cannot acquire a value from the remaining grouped
        // scan. Keep the old early placement for this COALESCE consumer, rather
        // than treating the missing variable as an unsatisfied dependency.
        let fallback = Expression::call(
            crate::ir::Function::Coalesce,
            vec![Expression::Var(bound), Expression::Var(VarId(100))],
        );
        for consumer in [
            Pattern::Bind {
                var: output,
                expr: fallback.clone(),
            },
            Pattern::Filter(Expression::gt(
                fallback.clone(),
                Expression::Const(FlakeValue::Long(1)),
            )),
            Pattern::Unwind {
                var: output,
                list: fallback,
            },
        ] {
            let ordered = reorder_patterns(
                &[grouped.clone(), pipeline.clone(), consumer],
                None,
                &HashSet::new(),
            );
            assert!(
                matches!(
                    ordered.get(1),
                    Some(Pattern::Bind { .. } | Pattern::Filter(_) | Pattern::Unwind { .. })
                ),
                "a permanently unbound input delayed the consumer: {ordered:?}",
            );
        }
    }

    /// A constant object's estimate is its value's live rows when the
    /// predicate has value tables, not the property's mean rows per value: a
    /// skewed property ranks a rare value and a common one apart.
    #[test]
    fn a_constant_object_reads_its_value_count() {
        let country = Sid::new(100, "country");
        let mut stats = StatsView::default();
        stats.properties.insert(
            country.clone(),
            PropertyStatData {
                count: 1_000,
                ndv_values: 10,
                ndv_subjects: 1_000,
            },
        );
        let pattern =
            |o: Term| TriplePattern::new(Ref::Var(VarId(0)), Ref::Sid(country.clone()), o);
        let us = Term::Sid(Sid::new(200, "US"));
        let mean = estimate_triple_row_count(&pattern(us.clone()), &HashSet::new(), Some(&stats));
        assert_eq!(mean, 100.0, "count / ndv without tables");

        stats.value_counts = Some(Arc::new(HashMap::from([(
            country.clone(),
            HashMap::from([
                (FlakeValue::Ref(Sid::new(200, "US")), 400),
                (FlakeValue::Ref(Sid::new(200, "DE")), 7),
                (FlakeValue::Ref(Sid::new(200, "CN")), 593),
            ]),
        )])));
        let rows = |o: Term| estimate_triple_row_count(&pattern(o), &HashSet::new(), Some(&stats));
        assert_eq!(rows(us), 400.0);
        assert_eq!(rows(Term::Sid(Sid::new(200, "DE"))), 7.0);
        assert_eq!(
            rows(Term::Sid(Sid::new(200, "FR"))),
            HIGHLY_SELECTIVE,
            "a value the tables lack"
        );
        let bound = HashSet::from([VarId(1)]);
        assert_eq!(
            estimate_triple_row_count(&pattern(Term::Var(VarId(1))), &bound, Some(&stats)),
            100.0,
            "a runtime-bound object keeps the mean"
        );

        // Novelty that grows the property well past the rows the tables
        // count (a value written in bulk since the index) sets them aside.
        let with_count = |count: u64, o: Term| {
            let mut grown = stats.clone();
            grown.properties.get_mut(&country).unwrap().count = count;
            estimate_triple_row_count(&pattern(o), &HashSet::new(), Some(&grown))
        };
        assert_eq!(
            with_count(1_249, Term::Sid(Sid::new(200, "DE"))),
            7.0,
            "within a quarter"
        );
        assert_eq!(
            with_count(1_251, Term::Sid(Sid::new(200, "FR"))),
            125.1,
            "count / ndv once novelty outgrows the tables"
        );
    }

    /// The seed look-ahead starts a short chain where its steps are
    /// estimated to produce the fewest rows, not at its smallest triple: a
    /// rare kind whose members fan out loses to a selective country check,
    /// unless the country is common enough that the kind's chain is cheaper.
    #[test]
    fn the_seed_look_ahead_starts_where_the_chain_produces_fewest_rows() {
        let sid = |n: &str| Sid::new(100, n);
        let prop = |count, ndv_values, ndv_subjects| PropertyStatData {
            count,
            ndv_values,
            ndv_subjects,
        };
        let mut stats = StatsView::default();
        stats.properties.insert(sid("kind"), prop(100, 10, 100));
        stats
            .properties
            .insert(sid("ptype"), prop(10_000, 10, 10_000));
        stats
            .properties
            .insert(sid("maker"), prop(10_000, 1_000, 10_000));
        stats
            .properties
            .insert(sid("country"), prop(5_000, 10, 5_000));
        let with_counts = |kind_rows: u64, country_rows: u64| {
            let mut stats = stats.clone();
            stats.value_counts = Some(Arc::new(HashMap::from([
                (
                    sid("kind"),
                    HashMap::from([(FlakeValue::Ref(sid("Big")), kind_rows)]),
                ),
                (
                    sid("country"),
                    HashMap::from([(FlakeValue::Ref(sid("JP")), country_rows)]),
                ),
            ])));
            complete_tables(&mut stats);
            stats
        };
        let (pt, p, m) = (VarId(0), VarId(1), VarId(2));
        let triple = |s: VarId, pred: &str, o: Term| {
            Pattern::Triple(TriplePattern::new(Ref::Var(s), Ref::Sid(sid(pred)), o))
        };
        let patterns = vec![
            triple(pt, "kind", Term::Sid(sid("Big"))),
            triple(p, "ptype", Term::Var(pt)),
            triple(p, "maker", Term::Var(m)),
            triple(m, "country", Term::Sid(sid("JP"))),
        ];
        let first =
            |stats: &StatsView| match &reorder_patterns(&patterns, Some(stats), &HashSet::new())[0]
            {
                Pattern::Triple(tp) => tp.p.clone(),
                other => panic!("{other:?}"),
            };
        assert_eq!(
            first(&with_counts(10, 50)),
            Ref::Sid(sid("country")),
            "50 makers in JP make far fewer rows than 10 kinds' 10,000 products"
        );
        assert_eq!(
            first(&with_counts(10, 4_000)),
            Ref::Sid(sid("kind")),
            "4,000 makers in JP outrun the kind's chain"
        );
        let small_goal = crate::hash_join::ROW_GOAL_MAX;
        let first_for_goal = |goal| match &reorder_patterns_for_goal(
            &patterns,
            Some(&with_counts(10, 50)),
            &SeedVars::default(),
            Some(goal),
        )[0]
        {
            Pattern::Triple(tp) => tp.p.clone(),
            other => panic!("{other:?}"),
        };
        assert_eq!(
            first_for_goal(small_goal),
            Ref::Sid(sid("kind")),
            "a small row goal keeps the greedy start"
        );
        assert_eq!(
            first_for_goal(small_goal + 1),
            Ref::Sid(sid("country")),
            "a goal past the startup cutoff looks ahead"
        );
        let greedy = reorder_greedy(&patterns, Some(&with_counts(10, 50)), &SeedVars::default());
        assert!(
            matches!(&greedy[0], Pattern::Triple(tp) if tp.p == Ref::Sid(sid("kind"))),
            "without the look-ahead the smallest triple seeds"
        );
    }

    /// A class named by IRI is as eligible for the look-ahead as one named by
    /// SID: both read the class count, with no `rdf:type` property entry.
    #[test]
    fn the_seed_look_ahead_reads_a_class_named_by_iri() {
        let sid = |n: &str| Sid::new(100, n);
        let mut stats = StatsView::default();
        stats.classes.insert(sid("Big"), 10);
        for (p, count, ndv_values) in [
            ("ptype", 10_000, 10),
            ("maker", 10_000, 1_000),
            ("country", 5_000, 10),
        ] {
            stats.properties.insert(
                sid(p),
                PropertyStatData {
                    count,
                    ndv_values,
                    ndv_subjects: count,
                },
            );
        }
        stats.value_counts = Some(Arc::new(HashMap::from([(
            sid("country"),
            HashMap::from([(FlakeValue::Ref(sid("JP")), 50)]),
        )])));
        complete_tables(&mut stats);
        let prefixes = HashMap::from([(100u16, "http://ex.org/".to_string())]);
        stats.iri_encoder = Some(
            fluree_db_core::stats_view::StatsIriEncoder::from_namespace_codes(
                &prefixes,
                fluree_db_core::ns_encoding::NsSplitMode::default(),
            ),
        );
        let (pt, p, m) = (VarId(0), VarId(1), VarId(2));
        let triple = |s: VarId, pred: &str, o: Term| {
            Pattern::Triple(TriplePattern::new(Ref::Var(s), Ref::Sid(sid(pred)), o))
        };
        let rest = [
            triple(p, "ptype", Term::Var(pt)),
            triple(p, "maker", Term::Var(m)),
            triple(m, "country", Term::Sid(sid("JP"))),
        ];
        let by_iri = Pattern::Triple(TriplePattern::new(
            Ref::Var(pt),
            Ref::Sid(Sid::new(
                fluree_vocab::namespaces::RDF,
                fluree_vocab::predicates::RDF_TYPE,
            )),
            Term::Iri("http://ex.org/Big".into()),
        ));
        for (form, class) in [("SID", type_anchor(pt, "Big")), ("IRI", by_iri)] {
            let mut patterns = vec![class];
            patterns.extend(rest.iter().cloned());
            let ordered = reorder_patterns(&patterns, Some(&stats), &HashSet::new());
            assert!(
                matches!(&ordered[0], Pattern::Triple(tp) if tp.p == Ref::Sid(sid("country"))),
                "{form}: {ordered:?}"
            );
        }
    }

    /// An alternative start replaces today's at exactly half its rows, and
    /// not above.
    #[test]
    fn the_seed_look_ahead_takes_a_start_at_half_of_todays_rows() {
        assert!(beats_today(50.0, 100.0));
        assert!(!beats_today(50.001, 100.0));
    }

    fn rdf_type() -> Sid {
        Sid::new(
            fluree_vocab::namespaces::RDF,
            fluree_vocab::predicates::RDF_TYPE,
        )
    }

    /// BSBM's published statistics for BI Q1's inner join, with the producer
    /// and reviewer countries' value counts and six types per producer edge.
    fn bsbm_q1_stats() -> StatsView {
        let sid = |n: &str| Sid::new(100, n);
        let mut stats = StatsView::default();
        for (p, count, ndv_values, ndv_subjects) in [
            ("country", 154_607, 10, 149_594),
            ("producer", 284_826, 5_970, 283_619),
            ("reviewer", 2_848_260, 125_441, 3_150_025),
            ("reviewFor", 2_848_260, 308_677, 3_150_025),
        ] {
            let data = PropertyStatData {
                count,
                ndv_values,
                ndv_subjects,
            };
            stats.properties.insert(sid(p), data);
        }
        stats.properties.insert(
            rdf_type(),
            PropertyStatData {
                count: 10_458_238,
                ndv_values: 2_005,
                ndv_subjects: 8_867_906,
            },
        );
        stats.classes.insert(sid("ProductType"), 2_011);
        let countries = [
            ("AT", 7_684),
            ("US", 61_847),
            ("JP", 15_471),
            ("GB", 15_225),
            ("KR", 7_596),
        ];
        stats.value_counts = Some(Arc::new(HashMap::from([(
            sid("country"),
            countries
                .iter()
                .map(|&(c, n)| (FlakeValue::Ref(sid(c)), n))
                .collect(),
        )])));
        stats.types_per_subject_edge =
            fluree_db_core::stats_view::TypesPerSubjectEdge::from_ratios(HashMap::from([
                (sid("producer"), 6.0),
                (sid("reviewFor"), 1.0),
                (sid("reviewer"), 1.0),
                (sid("country"), 1.0),
            ]));
        complete_tables(&mut stats);
        stats
    }

    /// BI Q1's inner join as written, products of `producer_country` reviewed
    /// from `reviewer_country`.
    fn bsbm_q1(producer_country: &str, reviewer_country: &str) -> Vec<Pattern> {
        let sid = |n: &str| Sid::new(100, n);
        let (pt, product, producer, review, reviewer) =
            (VarId(0), VarId(1), VarId(2), VarId(3), VarId(4));
        let triple = |s: VarId, p: Sid, o: Term| {
            Pattern::Triple(TriplePattern::new(Ref::Var(s), Ref::Sid(p), o))
        };
        vec![
            triple(pt, rdf_type(), Term::Sid(sid("ProductType"))),
            triple(product, rdf_type(), Term::Var(pt)),
            triple(product, sid("producer"), Term::Var(producer)),
            triple(producer, sid("country"), Term::Sid(sid(producer_country))),
            triple(review, sid("reviewFor"), Term::Var(product)),
            triple(review, sid("reviewer"), Term::Var(reviewer)),
            triple(reviewer, sid("country"), Term::Sid(sid(reviewer_country))),
        ]
    }

    fn seed_start(patterns: &[Pattern], stats: &StatsView) -> String {
        let greedy = reorder_greedy(patterns, Some(stats), &SeedVars::default());
        match &look_ahead_seed(patterns, greedy, stats)[0] {
            Pattern::Triple(tp) => {
                let o = match &tp.o {
                    Term::Sid(o) => format!(" {}", o.name),
                    _ => String::new(),
                };
                format!("{}{o}", tp.p.as_sid().map_or("?", |p| p.name.as_ref()))
            }
            other => panic!("{other:?}"),
        }
    }

    /// The rows per input row [`corrected_step_rows`] gives the last of
    /// `steps`, after the ones before it bind their variables.
    fn corrected_last_step(steps: &[TriplePattern], stats: &StatsView) -> Option<f64> {
        let (last, before) = steps.split_last().expect("a step");
        let mut bound = HashSet::new();
        let mut reached = Reached::default();
        for tp in before {
            reached.record(tp, &bound, stats);
            bound.extend(tp.referenced_vars());
        }
        corrected_step_rows(last, &bound, &reached, stats)
    }

    /// `stats`' value tables completed as a build writes them, counting
    /// every row of their property: the rows the test does not name, under
    /// one other value. A table counting far fewer rows than its property
    /// reads as outgrown by novelty and is set aside.
    fn complete_tables(stats: &mut StatsView) {
        let Some(tables) = stats.value_counts.as_deref() else {
            return;
        };
        let mut tables = tables.clone();
        for (p, counts) in &mut tables {
            let tabled: u64 = counts.values().sum();
            let rest = stats
                .properties
                .get(p)
                .map_or(0, |d| d.count.saturating_sub(tabled));
            if rest > 0 {
                counts.insert(FlakeValue::String("rest".into()), rest);
            }
        }
        stats.value_counts = Some(Arc::new(tables));
    }

    fn stat(count: u64, ndv_values: u64, ndv_subjects: u64) -> PropertyStatData {
        PropertyStatData {
            count,
            ndv_values,
            ndv_subjects,
        }
    }

    /// A subject holds a value at most once however many values it has, so a
    /// check's share is the value's count over the property's distinct
    /// subjects, not over its facts: with ten tags per subject, half of the
    /// subjects carry `C`, not a twentieth. A population larger than the
    /// property's subjects is assumed to hold it only in their proportion.
    #[test]
    fn a_corrected_check_divides_by_distinct_subjects() {
        let sid = |n: &str| Sid::new(100, n);
        let mut stats = StatsView::default();
        stats.properties.insert(sid("tag"), stat(1_000, 20, 100));
        stats.value_counts = Some(Arc::new(HashMap::from([(
            sid("tag"),
            HashMap::from([(FlakeValue::Ref(sid("C")), 50)]),
        )])));
        complete_tables(&mut stats);
        let (y, x) = (VarId(0), VarId(1));
        let knows = |p: &str| TriplePattern::new(Ref::Var(y), Ref::Sid(sid(p)), Term::Var(x));
        let check = TriplePattern::new(Ref::Var(x), Ref::Sid(sid("tag")), Term::Sid(sid("C")));
        for (objects, expected) in [(100, 0.5), (400, 0.125)] {
            stats
                .properties
                .insert(sid("knows"), stat(1_000, objects, 1_000));
            assert_eq!(
                corrected_last_step(&[knows("knows"), check.clone()], &stats),
                Some(expected),
                "{objects} known objects"
            );
        }
    }

    /// Where a variable's population or its overlap with the step's property
    /// is unknown, the running estimate stands: a class's members, a class
    /// itself, and a property without statistics.
    #[test]
    fn a_corrected_step_needs_the_population_it_reads() {
        let sid = |n: &str| Sid::new(100, n);
        let mut stats = StatsView::default();
        stats.properties.insert(sid("country"), stat(100, 10, 100));
        stats.properties.insert(rdf_type(), stat(1_000, 20, 500));
        stats.classes.insert(sid("Person"), 50);
        stats.value_counts = Some(Arc::new(HashMap::from([(
            sid("country"),
            HashMap::from([(FlakeValue::Ref(sid("JP")), 10)]),
        )])));
        let (x, t) = (VarId(0), VarId(1));
        let check = |s: VarId, p: Sid, o: &str| {
            TriplePattern::new(Ref::Var(s), Ref::Sid(p), Term::Sid(sid(o)))
        };
        let members = check(x, rdf_type(), "Person");
        assert_eq!(
            corrected_last_step(&[members, check(x, sid("country"), "JP")], &stats),
            None,
            "a class's members have no property population"
        );
        let typed = TriplePattern::new(Ref::Var(x), Ref::Sid(rdf_type()), Term::Var(t));
        assert_eq!(
            corrected_last_step(&[typed, check(t, rdf_type(), "Person")], &stats),
            None,
            "a variable bound to classes"
        );
        let unknown = TriplePattern::new(Ref::Var(t), Ref::Sid(sid("unseen")), Term::Var(x));
        assert_eq!(
            corrected_last_step(&[unknown, check(x, sid("country"), "JP")], &stats),
            None,
            "an edge without statistics"
        );
    }

    /// A bound subject's types follow the edge it was last reached as a
    /// subject of: six per product edge, one and a half per labelled subject.
    /// Reached only as an object, it keeps the running estimate.
    #[test]
    fn corrected_types_follow_the_subjects_edge() {
        let sid = |n: &str| Sid::new(100, n);
        let mut stats = StatsView::default();
        for p in ["producer", "label", "reviewFor"] {
            stats.properties.insert(sid(p), stat(100, 10, 100));
        }
        stats.properties.insert(rdf_type(), stat(1_000, 20, 500));
        stats.types_per_subject_edge =
            fluree_db_core::stats_view::TypesPerSubjectEdge::from_ratios(HashMap::from([
                (sid("producer"), 6.0),
                (sid("label"), 1.5),
            ]));
        let (s, o, t, r) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let edge = |p: &str| TriplePattern::new(Ref::Var(s), Ref::Sid(sid(p)), Term::Var(o));
        let types = TriplePattern::new(Ref::Var(s), Ref::Sid(rdf_type()), Term::Var(t));
        assert_eq!(
            corrected_last_step(&[edge("producer"), types.clone()], &stats),
            Some(6.0)
        );
        assert_eq!(
            corrected_last_step(&[edge("label"), types.clone()], &stats),
            Some(1.5)
        );
        let review = TriplePattern::new(Ref::Var(r), Ref::Sid(sid("reviewFor")), Term::Var(s));
        assert_eq!(corrected_last_step(&[review, types], &stats), None);
    }

    /// Measured on BSBM: products of a small producer country reviewed from
    /// the US run 2.4-2.6x faster from the producer side, every other pair
    /// from the reviewer's country. Scored by the running estimate alone,
    /// every pair started at the reviewer's country; the corrected step
    /// estimates find the producer start where it wins and keep the reviewer
    /// start elsewhere.
    #[test]
    fn seed_look_ahead_starts_q1_where_bsbm_ran_fastest() {
        let stats = bsbm_q1_stats();
        for (pair, start) in [
            (("AT", "US"), "country AT"),
            (("KR", "US"), "country KR"),
            (("US", "US"), "country US"),
            (("JP", "GB"), "country GB"),
            (("JP", "JP"), "country JP"),
        ] {
            let q = bsbm_q1(pair.0, pair.1);
            assert_eq!(seed_start(&q, &stats), start, "{pair:?}");
        }
    }

    /// A FILTER beside the triples keeps the look-ahead's start: the greedy
    /// order places it, and Q1 with a no-op FILTER ran 4.5x slower from the
    /// greedy start. A FILTER bounding a triple's object does not, since
    /// execution moves the bounded triple to the front, and neither does a
    /// BIND, which binds a variable before the chain starts.
    #[test]
    fn seed_look_ahead_admits_a_filter_that_bounds_no_object() {
        use crate::ir::Expression;
        use fluree_db_core::FlakeValue;
        let stats = bsbm_q1_stats();
        let (producer, reviewer) = (VarId(2), VarId(4));
        let with = |p: Pattern| {
            let mut q = bsbm_q1("JP", "GB");
            q.insert(5, p);
            q
        };
        let nobody = Expression::Const(FlakeValue::Ref(Sid::new(100, "nobody")));
        let no_op = Pattern::Filter(Expression::ne(Expression::Var(reviewer), nobody));
        assert_eq!(seed_start(&with(no_op), &stats), "country GB");

        let greedy = reorder_greedy(&bsbm_q1("JP", "GB"), Some(&stats), &SeedVars::default());
        let Pattern::Triple(greedy_start) = &greedy[0] else {
            panic!("{greedy:?}")
        };
        let range = Pattern::Filter(Expression::gt(
            Expression::Var(producer),
            Expression::Const(FlakeValue::Long(5)),
        ));
        let bind = Pattern::Bind {
            var: VarId(9),
            expr: Expression::Const(FlakeValue::Long(1)),
        };
        for (shape, p) in [("range FILTER", range), ("BIND", bind)] {
            let q = with(p);
            let order = look_ahead_seed(
                &q,
                reorder_greedy(&q, Some(&stats), &SeedVars::default()),
                &stats,
            );
            let start = order.iter().find_map(|p| match p {
                Pattern::Triple(tp) => Some(tp),
                _ => None,
            });
            assert_eq!(start, Some(greedy_start), "{shape}");
        }
    }

    /// A start no constant anchors is estimated from averages a typed chain
    /// can miss by several times either way: members of a bound class
    /// variable by `rdf:type` facts per class, types of a subject reached as
    /// an object by the global ratio. On BSBM 100M this chain ran 3.6x
    /// slower from the vendor scan the look-ahead estimated cheaper than
    /// today's `rdfs:subClassOf` start, so only an anchored start may
    /// replace today's.
    #[test]
    fn seed_look_ahead_keeps_todays_start_over_an_unanchored_scan() {
        let sid = |n: &str| Sid::new(100, n);
        let mut stats = StatsView::default();
        for (p, count, ndv_values, ndv_subjects) in [
            ("vendor", 5_696_520, 2_935, 5_193_770),
            ("product", 5_696_520, 319_507, 5_193_770),
            ("subClassOf", 2_010, 810, 1_921),
        ] {
            stats.properties.insert(
                sid(p),
                PropertyStatData {
                    count,
                    ndv_values,
                    ndv_subjects,
                },
            );
        }
        stats.properties.insert(
            rdf_type(),
            PropertyStatData {
                count: 10_458_238,
                ndv_values: 2_005,
                ndv_subjects: 8_948_288,
            },
        );
        stats.classes.insert(sid("ProductType"), 2_011);
        let (v0, v1, v2, v3, v4) = (VarId(0), VarId(1), VarId(2), VarId(3), VarId(4));
        let triple = |s: VarId, p: Sid, o: Term| {
            Pattern::Triple(TriplePattern::new(Ref::Var(s), Ref::Sid(p), o))
        };
        let chain = vec![
            triple(v1, sid("vendor"), Term::Var(v0)),
            triple(v3, rdf_type(), Term::Sid(sid("ProductType"))),
            triple(v1, sid("product"), Term::Var(v2)),
            triple(v3, sid("subClassOf"), Term::Var(v4)),
            triple(v4, rdf_type(), Term::Sid(sid("ProductType"))),
            triple(v2, rdf_type(), Term::Var(v3)),
        ];
        assert_eq!(seed_start(&chain, &stats), "subClassOf");
    }

    /// A FILTER-bounded object estimates from the tabled values the bounds
    /// admit; a string range keeps the bare triple's estimate.
    #[test]
    fn a_bounded_object_reads_the_tabled_values_in_range() {
        use fluree_db_core::ObjectBounds;
        let age = Sid::new(100, "age");
        let mut stats = StatsView::default();
        stats.properties.insert(
            age.clone(),
            PropertyStatData {
                count: 100,
                ndv_values: 3,
                ndv_subjects: 100,
            },
        );
        stats.value_counts = Some(Arc::new(HashMap::from([(
            age.clone(),
            HashMap::from([
                (FlakeValue::Long(10), 70),
                (FlakeValue::Long(20), 20),
                (FlakeValue::Double(30.5), 10),
            ]),
        )])));
        let tp = TriplePattern::new(Ref::Var(VarId(0)), Ref::Sid(age), Term::Var(VarId(1)));
        let est = |b: ObjectBounds| {
            estimate_bounded_triple_row_count(&tp, &b, &HashSet::new(), Some(&stats))
        };
        assert_eq!(
            est(ObjectBounds::new().with_lower(FlakeValue::Long(18), true)),
            30.0
        );
        assert_eq!(
            est(ObjectBounds::new()
                .with_lower(FlakeValue::Long(20), true)
                .with_upper(FlakeValue::Long(20), true)),
            20.0,
            "an equality bound"
        );
        assert_eq!(
            est(ObjectBounds::new().with_lower(FlakeValue::Long(99), true)),
            HIGHLY_SELECTIVE
        );
        assert_eq!(
            est(ObjectBounds::new().with_lower(FlakeValue::String("a".into()), true)),
            100.0,
            "a string range keeps the bare estimate"
        );
    }

    #[test]
    fn populated_stats_treat_missing_predicate_as_empty() {
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "known"),
            PropertyStatData {
                count: 250_000,
                ndv_values: 200_000,
                ndv_subjects: 200_000,
            },
        );

        let missing = make_pattern(VarId(0), "missing", VarId(1));
        assert_eq!(
            estimate_triple_row_count(&missing, &HashSet::new(), Some(&stats)),
            0.0
        );

        let unknown_stats = StatsView::default();
        assert_eq!(
            estimate_triple_row_count(&missing, &HashSet::new(), Some(&unknown_stats)),
            DEFAULT_PROPERTY_SCAN_SELECTIVITY
        );
    }

    fn stats_with(entries: &[(&str, u64, u64)]) -> StatsView {
        let mut stats = StatsView::default();
        for (name, count, ndv) in entries {
            stats.properties.insert(
                Sid::new(100, *name),
                PropertyStatData {
                    count: *count,
                    ndv_values: *ndv,
                    ndv_subjects: *ndv,
                },
            );
        }
        stats
    }

    #[test]
    fn projected_distinct_estimate_uses_domains_without_collapsing_columns() {
        let s = VarId(0);
        let city = VarId(1);
        let category = VarId(2);
        let mut stats = stats_with(&[("city", 50_000, 500), ("category", 50_000, 10)]);
        stats
            .properties
            .get_mut(&Sid::new(100, "city"))
            .unwrap()
            .ndv_subjects = 50_000;
        let patterns = vec![
            Pattern::Triple(make_pattern(s, "city", city)),
            Pattern::Triple(make_pattern(s, "category", category)),
        ];
        assert_eq!(
            estimate_projected_distinct_rows(&patterns, &[city], &stats),
            Some(500.0)
        );
        assert_eq!(
            estimate_projected_distinct_rows(&patterns, &[city, category], &stats),
            Some(5000.0)
        );
        assert_eq!(
            estimate_projected_distinct_rows(&patterns, &[city, city], &stats),
            Some(500.0)
        );
        assert_eq!(
            estimate_projected_distinct_rows(&patterns[..1], &[s], &stats),
            Some(50_000.0)
        );

        // A second mandatory domain can tighten the estimate of the same var.
        let constrained = vec![
            patterns[0].clone(),
            Pattern::Triple(make_pattern(s, "category", city)),
        ];
        assert_eq!(
            estimate_projected_distinct_rows(&constrained, &[city], &stats),
            Some(10.0)
        );
    }

    #[test]
    fn projected_distinct_estimate_keeps_unknown_and_computed_domains_unknown() {
        let s = VarId(0);
        let city = VarId(1);
        let stats = stats_with(&[("city", 50_000, 500)]);
        let mut patterns = vec![Pattern::Triple(make_pattern(s, "city", city))];
        assert_eq!(
            estimate_projected_distinct_rows(&patterns, &[city], &StatsView::default()),
            None
        );
        assert_eq!(
            estimate_projected_distinct_rows(&patterns, &[city, VarId(2)], &stats),
            None
        );
        assert_eq!(
            estimate_projected_distinct_rows(
                &patterns,
                &[city],
                &stats_with(&[("city", 50_000, 0)])
            ),
            None
        );
        patterns.push(Pattern::Bind {
            var: city,
            expr: crate::ir::Expression::Var(s),
        });
        assert_eq!(
            estimate_projected_distinct_rows(&patterns, &[city], &stats),
            None
        );
        assert_eq!(
            estimate_projected_distinct_rows(
                &[Pattern::Optional(vec![patterns[0].clone()])],
                &[city],
                &stats
            ),
            None
        );
    }

    /// A `GRAPH <iri>` block naming one of this ledger's own named graphs must
    /// keep the ledger's statistics: `properties` is the cross-graph aggregate,
    /// so the predicates inside it are the same ones the default graph is
    /// estimated from. Estimating the block statelessly rated every inner triple
    /// at the unknown-scan default and moved it behind the selective triple,
    /// which in single-db mode re-runs the named graph once per parent row.
    #[test]
    fn iri_named_graph_block_keeps_ledger_statistics() {
        let stats = stats_with(&[("name", 200_000, 200_000), ("email", 50, 50)]);
        let s = VarId(0);

        let block = vec![Pattern::Triple(make_pattern(s, "email", VarId(2)))];
        assert_eq!(
            estimate_pattern(
                &Pattern::Graph {
                    name: GraphName::Iri(Arc::from("http://example.org/g")),
                    patterns: block.clone(),
                },
                &HashSet::new(),
                Some(&stats),
            ),
            PatternEstimate::Source { row_count: 50.0 },
            "the block must be estimated from the ledger's own stats, not the              unknown-scan default"
        );

        let ordered = reorder_patterns(
            &[
                Pattern::Triple(make_pattern(s, "name", VarId(1))),
                Pattern::Graph {
                    name: GraphName::Iri(Arc::from("http://example.org/g")),
                    patterns: block,
                },
            ],
            Some(&stats),
            &HashSet::new(),
        );
        assert!(
            matches!(&ordered[0], Pattern::Graph { .. }),
            "the 50-row block must drive the 200k-row triple: {ordered:?}"
        );
    }

    /// The one verdict the ledger's statistics cannot carry into a named graph is
    /// "empty": the name may be another ledger or a graph source, and a predicate
    /// absent *here* says nothing about what is there. Ranking such a block empty
    /// placed it first and left bound outer values with nothing to seed. It reads
    /// as unknown instead.
    #[test]
    fn absent_predicate_in_an_iri_named_graph_reads_as_unknown_not_empty() {
        let stats = stats_with(&[("name", 200_000, 200_000)]);

        let absent = Pattern::Graph {
            name: GraphName::Iri(Arc::from("http://example.org/remote")),
            patterns: vec![Pattern::Triple(make_pattern(
                VarId(0),
                "elsewhere",
                VarId(1),
            ))],
        };
        assert_eq!(
            estimate_pattern(&absent, &HashSet::new(), Some(&stats)),
            PatternEstimate::Source {
                row_count: DEFAULT_PROPERTY_SCAN_SELECTIVITY
            },
            "a predicate absent from this ledger must not rank a foreign graph empty"
        );

        // A bare triple on the same predicate still reads as empty — this
        // demotion is scoped to the named-graph arm.
        assert_eq!(
            estimate_triple_row_count(
                &make_pattern(VarId(0), "elsewhere", VarId(1)),
                &HashSet::new(),
                Some(&stats)
            ),
            0.0
        );
    }

    const LABELS: &str = "http://example.org/labels";

    /// `primary` as the statistics of a dataset spanning ledgers, whose named
    /// graphs `named` are described by their own, and `GRAPH ?g` by
    /// `any_named`.
    fn spanning(
        primary: StatsView,
        named: Vec<(&str, StatsView)>,
        any_named: Option<StatsView>,
    ) -> StatsView {
        let scopes = fluree_db_core::GraphScopeStats {
            primary: Arc::new(primary.clone()),
            named: named
                .into_iter()
                .map(|(name, stats)| (Arc::from(name), Arc::new(stats)))
                .collect(),
            any_named: any_named.map(Arc::new),
        };
        StatsView {
            graph_scopes: Some(Arc::new(scopes)),
            ..primary
        }
    }

    fn label_block(name: GraphName, predicate: &str) -> Pattern {
        Pattern::Graph {
            name,
            patterns: vec![triple(VarId(0), predicate, VarId(2))],
        }
    }

    /// A `GRAPH ?g` block over another ledger's graph is estimated from that
    /// ledger's statistics. Estimated from the primary's, its predicate read
    /// as absent, the block ranked first and ran unseeded over the whole
    /// named graph however selective the rest of the query was.
    #[test]
    fn graph_block_across_ledgers_is_estimated_from_its_graphs_statistics() {
        let s = VarId(0);
        let primary = stats_with(&[("flagged", 2_000, 2_000), ("status", 500_000, 500_000)]);
        let labels = stats_with(&[("label", 500_000, 500_000)]);
        let dataset = spanning(
            primary.clone(),
            vec![(LABELS, labels.clone())],
            Some(labels),
        );

        for name in [GraphName::Var(VarId(9)), GraphName::Iri(Arc::from(LABELS))] {
            assert_eq!(
                estimate_pattern(
                    &label_block(name.clone(), "label"),
                    &HashSet::new(),
                    Some(&dataset)
                ),
                PatternEstimate::Source {
                    row_count: 500_000.0
                },
                "{name:?}: the block reads the named graph's statistics"
            );
            let ordered = reorder_patterns(
                &[
                    triple(s, "flagged", VarId(1)),
                    label_block(name.clone(), "label"),
                ],
                Some(&dataset),
                &HashSet::new(),
            );
            assert!(
                matches!(&ordered[0], Pattern::Triple(_)),
                "{name:?}: the 2k-row triple must seed the 500k-row block: {ordered:?}"
            );
        }

        // One ledger's statistics keep today's estimates: `GRAPH ?g` ranges
        // over that ledger's own graphs, so "absent" is true of them and the
        // block that cannot match ranks first.
        assert_eq!(
            estimate_pattern(
                &label_block(GraphName::Var(VarId(9)), "label"),
                &HashSet::new(),
                Some(&primary)
            ),
            PatternEstimate::Source {
                row_count: HIGHLY_SELECTIVE
            }
        );
        let ordered = reorder_patterns(
            &[
                triple(s, "flagged", VarId(1)),
                label_block(GraphName::Var(VarId(9)), "label"),
            ],
            Some(&primary),
            &HashSet::new(),
        );
        assert!(matches!(&ordered[0], Pattern::Graph { .. }), "{ordered:?}");
    }

    /// Placed after a pattern, a `GRAPH` block runs once per parent row, each
    /// run planned and opened anew; seeding, it runs once and the other
    /// pattern probes per row. So between two candidates estimated alike —
    /// an unfiltered scan and a label graph with a row per subject — the
    /// block seeds, and only a clearly smaller scan takes the seed from it.
    #[test]
    fn graph_block_across_ledgers_seeds_a_near_tie() {
        let s = VarId(0);
        let labels = stats_with(&[("label", 500_000, 500_000)]);
        let dataset = spanning(
            stats_with(&[("status", 500_000, 500_000), ("flagged", 200_000, 200_000)]),
            vec![(LABELS, labels.clone())],
            Some(labels),
        );
        for name in [GraphName::Var(VarId(9)), GraphName::Iri(Arc::from(LABELS))] {
            let ordered = reorder_patterns(
                &[
                    triple(s, "status", VarId(1)),
                    label_block(name.clone(), "label"),
                ],
                Some(&dataset),
                &HashSet::new(),
            );
            assert!(
                matches!(&ordered[0], Pattern::Graph { .. }),
                "{name:?}: the block seeds a tie: {ordered:?}"
            );
            let ordered = reorder_patterns(
                &[
                    triple(s, "flagged", VarId(1)),
                    label_block(name.clone(), "label"),
                ],
                Some(&dataset),
                &HashSet::new(),
            );
            assert!(
                matches!(&ordered[0], Pattern::Triple(_)),
                "{name:?}: a scan under half the block's rows seeds: {ordered:?}"
            );
        }

        // Once a row is bound the block runs per row wherever it goes, and the
        // bound-subject probe is placed before it.
        let ordered = reorder_patterns(
            &[
                triple(s, "status", VarId(1)),
                label_block(GraphName::Var(VarId(9)), "label"),
            ],
            Some(&dataset),
            &[s].into_iter().collect(),
        );
        assert!(matches!(&ordered[0], Pattern::Triple(_)), "{ordered:?}");
    }

    /// A block whose answer depends on what is bound when it runs is ordered
    /// exactly as it was before scopes had statistics: from the primary's.
    /// Its own graph's would seed it (one row against the triple's two
    /// thousand), ahead of the variable its BIND or FILTER reads.
    #[test]
    fn a_graph_block_that_reads_what_is_bound_keeps_the_primarys_order() {
        let (s, a, x, o) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let primary = stats_with(&[("flagged", 2_000, 2_000)]);
        let dataset = spanning(
            primary.clone(),
            vec![(LABELS, stats_with(&[("rank", 1, 1)]))],
            Some(stats_with(&[("rank", 1, 1)])),
        );
        let rank = || triple(o, "rank", VarId(4));
        let order_from = |inner: Vec<Pattern>, stats: &StatsView| {
            reorder_patterns(
                &[
                    triple(s, "flagged", a),
                    Pattern::Graph {
                        name: GraphName::Iri(Arc::from(LABELS)),
                        patterns: inner,
                    },
                ],
                Some(stats),
                &HashSet::new(),
            )
        };
        let order = |inner: Vec<Pattern>| order_from(inner, &dataset);
        assert!(
            matches!(order(vec![rank()])[0], Pattern::Graph { .. }),
            "a block of triples commutes, and its one row seeds"
        );
        let not_equal = |v: VarId| {
            Pattern::Filter(crate::ir::Expression::ne(
                crate::ir::Expression::Var(o),
                crate::ir::Expression::Var(v),
            ))
        };
        let depends: [(&str, Vec<Pattern>); 5] = [
            (
                "BIND",
                vec![
                    Pattern::Bind {
                        var: x,
                        expr: crate::ir::Expression::Var(a),
                    },
                    rank(),
                ],
            ),
            ("FILTER", vec![rank(), not_equal(a)]),
            ("OPTIONAL", vec![rank(), optional(o, "label", a)]),
            (
                "MINUS",
                vec![rank(), Pattern::Minus(vec![triple(o, "label", a)])],
            ),
            (
                "UNION",
                vec![Pattern::Union(vec![
                    vec![rank()],
                    vec![triple(o, "label", a)],
                ])],
            ),
        ];
        for (what, inner) in depends {
            let ordered = order(inner.clone());
            assert_eq!(
                format!("{ordered:?}"),
                format!("{:?}", order_from(inner, &primary)),
                "{what}: the order is the primary's"
            );
            assert!(
                !matches!(what, "BIND" | "FILTER") || matches!(ordered[0], Pattern::Triple(_)),
                "{what}: the outer triple binds what the block reads"
            );
        }
        // Reading only what its own triples bind, a FILTER changes nothing.
        assert!(matches!(
            order(vec![rank(), not_equal(VarId(4))])[0],
            Pattern::Graph { .. }
        ));
    }

    /// The named graphs' statistics say "empty" of a predicate none of them
    /// holds, and that stands: the block can match nothing. Where some named
    /// graph has no statistics that speak for it (a graph source), `GRAPH ?g`
    /// is estimated from the primary's, demoted from "empty" to unknown as
    /// `GRAPH <iri>` always was, since the primary's say nothing of it.
    #[test]
    fn graph_block_across_ledgers_without_known_statistics_reads_unknown() {
        let labels = stats_with(&[("label", 500_000, 500_000)]);
        let known = spanning(
            stats_with(&[("status", 500_000, 500_000)]),
            vec![(LABELS, labels.clone())],
            Some(labels.clone()),
        );
        assert_eq!(
            estimate_pattern(
                &label_block(GraphName::Var(VarId(9)), "elsewhere"),
                &HashSet::new(),
                Some(&known)
            ),
            PatternEstimate::Source {
                row_count: HIGHLY_SELECTIVE
            }
        );

        let undecided = spanning(
            stats_with(&[("status", 500_000, 500_000)]),
            vec![(LABELS, labels)],
            None,
        );
        assert_eq!(
            estimate_pattern(
                &label_block(GraphName::Var(VarId(9)), "label"),
                &HashSet::new(),
                Some(&undecided)
            ),
            PatternEstimate::Source {
                row_count: DEFAULT_PROPERTY_SCAN_SELECTIVITY
            }
        );
        assert_eq!(
            estimate_pattern(
                &label_block(
                    GraphName::Iri(Arc::from("http://example.org/source")),
                    "label"
                ),
                &HashSet::new(),
                Some(&undecided)
            ),
            PatternEstimate::Source {
                row_count: DEFAULT_PROPERTY_SCAN_SELECTIVITY
            }
        );
    }

    #[test]
    fn absent_predicate_drives_before_large_known_scan() {
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "large"),
            PropertyStatData {
                count: 250_000,
                ndv_values: 200_000,
                ndv_subjects: 200_000,
            },
        );

        let large = Pattern::Triple(make_pattern(VarId(0), "large", VarId(1)));
        let missing = Pattern::Triple(make_pattern(VarId(2), "missing", VarId(3)));
        let ordered = reorder_patterns(&[large, missing], Some(&stats), &HashSet::new());
        assert!(
            matches!(
                &ordered[0],
                Pattern::Triple(tp)
                    if matches!(&tp.p, Ref::Sid(sid) if sid.name.as_ref() == "missing")
            ),
            "missing predicate should drive first: {ordered:?}"
        );
    }

    /// SPARQLoscope dblp-core `optional-join-3-star-2` / `join-3-star-*`, with the
    /// v4.1.6 import statistics verbatim. After `signatureOrdinal` seeds, both
    /// remaining probes are bound-subject: `rdf:type` at 126.96M/64.69M ≈ 1.96 per
    /// subject and `signatureDblpName` at 29.40M/29.28M ≈ 1.004. The rounded-up
    /// estimate read both as 2 and kept source order, putting the 127M-row
    /// predicate second (2.4x slower); the fractional fan-out orders them.
    #[test]
    fn star_join_fractional_fanout_orders_near_tied_bound_subject_probes() {
        let rdf_type = Sid::new(
            fluree_vocab::namespaces::RDF,
            fluree_vocab::predicates::RDF_TYPE,
        );
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "signatureOrdinal"),
            PropertyStatData {
                count: 29_400_871,
                ndv_values: 502,
                ndv_subjects: 29_281_959,
            },
        );
        stats.properties.insert(
            rdf_type.clone(),
            PropertyStatData {
                count: 126_963_741,
                ndv_values: 34,
                ndv_subjects: 64_688_460,
            },
        );
        stats.properties.insert(
            Sid::new(100, "signatureDblpName"),
            PropertyStatData {
                count: 29_400_871,
                ndv_values: 4_037_180,
                ndv_subjects: 29_281_959,
            },
        );

        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "signatureOrdinal", VarId(1))),
            Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Sid(rdf_type),
                Term::Var(VarId(2)),
            )),
            Pattern::Triple(make_pattern(VarId(0), "signatureDblpName", VarId(3))),
        ];
        let ordered = reorder_patterns(&patterns, Some(&stats), &HashSet::new());
        let names: Vec<&str> = ordered
            .iter()
            .map(|p| match p {
                Pattern::Triple(tp) => match &tp.p {
                    Ref::Sid(sid) => sid.name.as_ref(),
                    _ => "?",
                },
                _ => "?",
            })
            .collect();
        assert_eq!(
            names,
            ["signatureOrdinal", "signatureDblpName", "type"],
            "the ~1-per-subject probe must run before the ~2-per-subject one"
        );

        // The same order must hold for the v4.1.2 statistics (HLL noise put
        // ndv_subjects above the flake count there), so the plan no longer
        // depends on which side of an integer the sketch lands.
        for key in ["signatureOrdinal", "signatureDblpName"] {
            stats
                .properties
                .get_mut(&Sid::new(100, key))
                .unwrap()
                .ndv_subjects = 32_417_916;
        }
        let ordered = reorder_patterns(&patterns, Some(&stats), &HashSet::new());
        assert!(
            matches!(&ordered[1], Pattern::Triple(tp)
                if matches!(&tp.p, Ref::Sid(sid) if sid.name.as_ref() == "signatureDblpName")),
            "v4.1.2 stats must reorder identically: {ordered:?}"
        );
    }

    /// BSBM Explore Q5 after the shared-feature join: three bound-subject
    /// probes on the candidate product all estimate ~1 row. The two whose
    /// objects feed a pending range FILTER must run before the unfiltered
    /// `label` probe, so the filter discards candidates before the label
    /// lookup pays for them. Original position alone put `label` first.
    #[test]
    fn deferred_filter_breaks_bound_subject_probe_ties() {
        let mut stats = StatsView::default();
        for name in ["label", "numeric1", "numeric2"] {
            stats.properties.insert(
                Sid::new(100, name),
                PropertyStatData {
                    count: 10_000,
                    ndv_values: 2_000,
                    ndv_subjects: 10_000,
                },
            );
        }
        let product = VarId(0);
        let window = |v: VarId, lo: i64, hi: i64| {
            Expression::and(vec![
                Expression::gt(Expression::Var(v), Expression::Const(FlakeValue::Long(lo))),
                Expression::lt(Expression::Var(v), Expression::Const(FlakeValue::Long(hi))),
            ])
        };
        let patterns = vec![
            Pattern::Triple(make_pattern(product, "label", VarId(1))),
            Pattern::Triple(make_pattern(product, "numeric1", VarId(2))),
            Pattern::Filter(window(VarId(2), -120, 120)),
            Pattern::Triple(make_pattern(product, "numeric2", VarId(3))),
            Pattern::Filter(window(VarId(3), -170, 170)),
        ];
        let bound: HashSet<VarId> = [product].into_iter().collect();
        let ordered = reorder_patterns(&patterns, Some(&stats), &bound);
        let shape: Vec<String> = ordered
            .iter()
            .map(|p| match p {
                Pattern::Triple(tp) => match &tp.p {
                    Ref::Sid(sid) => sid.name.to_string(),
                    _ => "?".to_string(),
                },
                Pattern::Filter(_) => "filter".to_string(),
                _ => "?".to_string(),
            })
            .collect();
        assert_eq!(
            shape,
            ["numeric1", "filter", "numeric2", "filter", "label"],
            "filter-bearing probes go first among equal-cardinality candidates"
        );
    }

    /// Both tie-breaks can fire on the same pair. The filter wins only at
    /// equal cardinality; absent the filter, the BI bowtie keeps its hash scan.
    #[test]
    fn pinned_filter_and_hash_scan_tie_break_precedence() {
        let stats = stats_with(&[
            ("vendor", 10_000, 10_000),
            ("numeric", 10_000, 10_000),
            ("reviewer", 100_000, 100_000),
        ]);
        let product = VarId(0);
        let vendor = VarId(1);
        let numeric = VarId(2);
        let remaining = vec![
            RankedPattern {
                orig_index: 0,
                pattern: Pattern::Triple(make_pattern(product, "vendor", vendor)),
                after_indices: Vec::new(),
                link_pin: None,
            },
            RankedPattern {
                orig_index: 1,
                pattern: Pattern::Triple(make_pattern(product, "numeric", numeric)),
                after_indices: Vec::new(),
                link_pin: None,
            },
            RankedPattern {
                orig_index: 2,
                pattern: Pattern::Triple(make_pattern(VarId(3), "reviewer", vendor)),
                after_indices: Vec::new(),
                link_pin: None,
            },
        ];
        let bound = HashSet::from([product]);
        let deferred = vec![DeferredPattern {
            orig_index: 3,
            required_vars: HashSet::from([numeric]),
            pattern: Pattern::Filter(Expression::eq(
                Expression::Var(numeric),
                Expression::Const(FlakeValue::Long(100)),
            )),
            nestable: false,
            after_indices: Vec::new(),
            binders: Vec::new(),
        }];
        assert_eq!(
            unlocked_object_hash_scan(0, &remaining, &bound, Some(&stats)),
            100_000
        );
        assert!(unlocks_deferred_filter(&remaining[1], &bound, &deferred));
        assert!(
            rank_seed_candidates(0, 1, &remaining, &bound, Some(&stats), true, &deferred).is_gt()
        );
        assert!(rank_seed_candidates(0, 1, &remaining, &bound, Some(&stats), true, &[]).is_lt());
    }

    /// A one-sided bound does not pull its probe forward: BSBM Q7's
    /// `?date > now` keeps half the offers, and hoisting `validTo` ahead of
    /// the probe that unlocks the selective `?vendor :country <DE>` check cost
    /// 15% on that query. Original position stands.
    #[test]
    fn one_sided_filter_keeps_original_probe_order() {
        let mut stats = StatsView::default();
        for name in ["price", "vendor", "validTo"] {
            stats.properties.insert(
                Sid::new(100, name),
                PropertyStatData {
                    count: 10_000,
                    ndv_values: 2_000,
                    ndv_subjects: 10_000,
                },
            );
        }
        let offer = VarId(0);
        let patterns = vec![
            Pattern::Triple(make_pattern(offer, "price", VarId(1))),
            Pattern::Triple(make_pattern(offer, "vendor", VarId(2))),
            Pattern::Triple(make_pattern(offer, "validTo", VarId(3))),
            Pattern::Filter(Expression::gt(
                Expression::Var(VarId(3)),
                Expression::Const(FlakeValue::Long(20_080_620)),
            )),
        ];
        let bound: HashSet<VarId> = [offer].into_iter().collect();
        let ordered = reorder_patterns(&patterns, Some(&stats), &bound);
        let first = match &ordered[0] {
            Pattern::Triple(tp) => match &tp.p {
                Ref::Sid(sid) => sid.name.to_string(),
                _ => "?".to_string(),
            },
            _ => "?".to_string(),
        };
        assert_eq!(
            first, "price",
            "one-sided filter must not reorder: {ordered:?}"
        );
        assert!(filter_pins_var(
            &Expression::and(vec![
                Expression::gt(
                    Expression::Var(VarId(3)),
                    Expression::Const(FlakeValue::Long(1))
                ),
                Expression::lt(
                    Expression::Var(VarId(3)),
                    Expression::Const(FlakeValue::Long(9))
                ),
            ]),
            VarId(3)
        ));
        assert!(filter_pins_var(
            &Expression::eq(
                Expression::Var(VarId(3)),
                Expression::Const(FlakeValue::Long(1))
            ),
            VarId(3)
        ));
        assert!(!filter_pins_var(
            &Expression::gt(
                Expression::Var(VarId(3)),
                Expression::Const(FlakeValue::Long(1))
            ),
            VarId(3)
        ));
    }

    /// The FILTER tie-break is exactly that — a tie-break. A cheaper probe
    /// still runs before a filtered but more expensive one.
    #[test]
    fn deferred_filter_tie_break_never_overrides_cardinality() {
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "label"),
            PropertyStatData {
                count: 10_000,
                ndv_values: 2_000,
                ndv_subjects: 10_000,
            },
        );
        stats.properties.insert(
            Sid::new(100, "tag"),
            PropertyStatData {
                count: 50_000,
                ndv_values: 2_000,
                ndv_subjects: 10_000,
            },
        );
        let product = VarId(0);
        let patterns = vec![
            Pattern::Triple(make_pattern(product, "tag", VarId(2))),
            Pattern::Filter(Expression::and(vec![
                Expression::gt(
                    Expression::Var(VarId(2)),
                    Expression::Const(FlakeValue::Long(0)),
                ),
                Expression::lt(
                    Expression::Var(VarId(2)),
                    Expression::Const(FlakeValue::Long(120)),
                ),
            ])),
            Pattern::Triple(make_pattern(product, "label", VarId(1))),
        ];
        let bound: HashSet<VarId> = [product].into_iter().collect();
        let ordered = reorder_patterns(&patterns, Some(&stats), &bound);
        assert!(
            matches!(&ordered[0], Pattern::Triple(tp)
                if matches!(&tp.p, Ref::Sid(sid) if sid.name.as_ref() == "label")),
            "the ~1-row probe must still run before the ~5-row filtered probe: {ordered:?}"
        );
    }

    #[test]
    fn class_stats_win_before_missing_rdf_type_property_zero() {
        let class = Sid::new(100, "Class");
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "known"),
            PropertyStatData {
                count: 250_000,
                ndv_values: 200_000,
                ndv_subjects: 200_000,
            },
        );
        stats.classes.insert(class.clone(), 42);

        let pattern = TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(
                fluree_vocab::namespaces::RDF,
                fluree_vocab::predicates::RDF_TYPE,
            )),
            Term::Sid(class),
        );
        assert_eq!(
            estimate_triple_row_count(&pattern, &HashSet::new(), Some(&stats)),
            42.0
        );
    }

    #[test]
    fn anchored_property_path_is_selective_and_drives_the_join() {
        // Issue #1287: <c912> skos:broader+ ?b . ?b skos:prefLabel ?lbl
        use crate::ir::path::{PathModifier, PropertyPathPattern};
        let b = VarId(0);
        let lbl = VarId(1);
        let bound = HashSet::new();

        // Anchored at a constant subject => bounded closure (selective).
        let anchored = Pattern::PropertyPath(PropertyPathPattern::new(
            Ref::Sid(Sid::new(9, "c912")),
            Sid::new(1, "broader"),
            PathModifier::OneOrMore,
            Ref::Var(b),
        ));
        assert_eq!(
            estimate_pattern(&anchored, &bound, None).row_count(),
            ANCHORED_PROPERTY_PATH_SELECTIVITY
        );

        // Both endpoints free => genuinely unbounded, keep the world-scan estimate.
        let unanchored = Pattern::PropertyPath(PropertyPathPattern::new(
            Ref::Var(VarId(2)),
            Sid::new(1, "broader"),
            PathModifier::OneOrMore,
            Ref::Var(b),
        ));
        assert_eq!(
            estimate_pattern(&unanchored, &bound, None).row_count(),
            DEFAULT_PROPERTY_SCAN_SELECTIVITY
        );

        // End to end: the anchored path drives ahead of a 150k prefLabel scan even
        // when written after it — otherwise the planner full-scans prefLabel (88s).
        let pref = Pattern::Triple(TriplePattern::new(
            Ref::Var(b),
            Ref::Sid(Sid::new(2, "prefLabel")),
            Term::Var(lbl),
        ));
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(2, "prefLabel"),
            PropertyStatData {
                count: 150_000,
                ndv_values: 150_000,
                ndv_subjects: 6_000,
            },
        );
        let ordered = reorder_patterns(&[pref, anchored], Some(&stats), &HashSet::new());
        assert!(
            matches!(&ordered[0], Pattern::PropertyPath(_)),
            "anchored path must drive before the high-cardinality scan: {ordered:?}"
        );
    }

    /// Count top-level patterns matching a predicate.
    fn count_patterns(patterns: &[Pattern], pred: fn(&Pattern) -> bool) -> usize {
        patterns.iter().filter(|p| pred(p)).count()
    }

    /// Assert that every branch of the first UNION in `patterns` contains
    /// at least one pattern matching `pred`.
    fn assert_union_branches_contain(patterns: &[Pattern], pred: fn(&Pattern) -> bool, msg: &str) {
        let union = patterns
            .iter()
            .find(|p| matches!(p, Pattern::Union(_)))
            .expect("expected a UNION in the pattern list");
        if let Pattern::Union(branches) = union {
            for (i, branch) in branches.iter().enumerate() {
                assert!(branch.iter().any(&pred), "UNION branch {i}: {msg}");
            }
        }
    }

    #[test]
    fn r2rml_full_source_wildcard_reorders_last_for_budget() {
        // D7 (E1): the property-scoped browse crawl lowers to a selective
        // const-predicate R2RML scan (`?s <prop> ?v`) plus a variable-predicate
        // FULL-SOURCE wildcard (`?s ?p ?o`) sharing `?s`, emitted in the order
        // [wildcard, prop-scan]. Because a pruning-key-less wildcard now estimates
        // as FULL_SCAN, reorder places it LAST, so the selective scan drives and
        // the wildcard becomes the LIMIT-budgeted correlated OUTER (not the
        // unbudgeted inner full-source scan that DNF'd).
        use crate::ir::R2rmlPattern;
        let s = VarId(0);
        let prop_scan = R2rmlPattern::new("gs", s, Some(VarId(1))).with_predicate("http://ex/prop");
        let wildcard = R2rmlPattern::new("gs", s, Some(VarId(3))).with_predicate_var(VarId(2));
        let patterns = vec![Pattern::R2rml(wildcard), Pattern::R2rml(prop_scan)];
        let ordered = reorder_patterns(&patterns, None, &HashSet::new());
        assert_eq!(ordered.len(), 2);
        assert!(
            matches!(&ordered[0], Pattern::R2rml(rp) if rp.predicate_filter.is_some() && rp.predicate_var.is_none()),
            "the selective const-predicate scan must drive (placed first): {ordered:?}"
        );
        assert!(
            matches!(&ordered[1], Pattern::R2rml(rp) if rp.predicate_var.is_some()),
            "the full-source wildcard must be placed LAST (budgeted correlated outer): {ordered:?}"
        );
    }

    /// A star whose maps are not proven to mint each subject once runs as
    /// separate scans joined on the subject, written unconstrained member
    /// first (`?t ex:amount ?amt . ?t ex:ofAccount <…/4242>`). The scan holding
    /// the constant must be placed first, so it drives the join: placed last,
    /// it is read once per window of the other's rows. A bound subject, and a
    /// star member's constant, rank the same way.
    #[test]
    fn an_r2rml_scan_holding_a_constant_drives_its_co_subject_scan() {
        use crate::ir::R2rmlPattern;
        use crate::r2rml::ObjectConstant;
        let t = VarId(0);
        let amount =
            || R2rmlPattern::new("gs", t, Some(VarId(1))).with_predicate("http://ex/amount");
        let of_account = {
            let mut p = R2rmlPattern::new("gs", t, None).with_predicate("http://ex/ofAccount");
            p.object_constant = Some(ObjectConstant::Iri("http://ex/account/4242".to_string()));
            p
        };
        let star_constrained = {
            let mut p = amount();
            p.star_constraints = vec![(
                "http://ex/ofAccount".to_string(),
                ObjectConstant::Iri("http://ex/account/4242".to_string()),
            )];
            p
        };
        let subject_bound = {
            let mut p = R2rmlPattern::new("gs", t, Some(VarId(2))).with_predicate("http://ex/kind");
            p.subject_constant = Some("http://ex/txn/7".to_string());
            p
        };
        for (constrained, other) in [
            (of_account, amount()),
            (
                star_constrained,
                R2rmlPattern::new("gs", t, Some(VarId(2))).with_predicate("http://ex/kind"),
            ),
            (subject_bound, amount()),
        ] {
            let is_constrained = |p: &Pattern| {
                matches!(p, Pattern::R2rml(rp) if rp.object_constant.is_some()
                    || !rp.star_constraints.is_empty()
                    || rp.subject_constant.is_some())
            };
            for patterns in [
                vec![
                    Pattern::R2rml(other.clone()),
                    Pattern::R2rml(constrained.clone()),
                ],
                vec![
                    Pattern::R2rml(constrained.clone()),
                    Pattern::R2rml(other.clone()),
                ],
            ] {
                let ordered = reorder_patterns(&patterns, None, &HashSet::new());
                assert_eq!(ordered.len(), 2);
                assert!(is_constrained(&ordered[0]), "{ordered:?}");
            }
        }
    }

    #[test]
    fn r2rml_class_hinted_wildcard_still_reorders_last() {
        // The rewrite hints a crawl wildcard to the class it fused into the
        // co-subject star. The hint narrows which maps resolve, not the rows
        // read, so the wildcard must still run last: the LIMIT-budgeted
        // correlated outer, driven by the star.
        use crate::ir::R2rmlPattern;
        let s = VarId(0);
        let mut star = R2rmlPattern::new("gs", s, Some(VarId(1))).with_predicate("http://ex/prop");
        star.class_filter = Some("http://ex/C".to_string());
        let mut wildcard = R2rmlPattern::new("gs", s, Some(VarId(3))).with_predicate_var(VarId(2));
        wildcard.class_prune_hint = Some("http://ex/C".to_string());
        let patterns = vec![Pattern::R2rml(wildcard), Pattern::R2rml(star)];
        let ordered = reorder_patterns(&patterns, None, &HashSet::new());
        assert!(
            matches!(&ordered[1], Pattern::R2rml(rp) if rp.predicate_var.is_some()),
            "the hinted wildcard must be placed LAST: {ordered:?}"
        );
    }

    #[test]
    fn test_reorder_patterns() {
        // When the first pattern placed shares variables with others,
        // subsequent joinable patterns are preferred over non-joinable ones.
        //
        // p1: ?s :name ?name (shares ?s with p3)
        // p2: ?x :type ?t   (disjoint)
        // p3: ?s :age ?age   (shares ?s with p1)
        //
        // Input order puts p1 first so the greedy algorithm picks it,
        // then prefers p3 (joinable via ?s) over p2 (non-joinable).

        let p1 = make_pattern(VarId(0), "name", VarId(1));
        let p2 = make_pattern(VarId(2), "type", VarId(3));
        let p3 = make_pattern(VarId(0), "age", VarId(4));

        let patterns: Vec<Pattern> = vec![p1, p2, p3].into_iter().map(Pattern::Triple).collect();
        let ordered = reorder_patterns(&patterns, None, &HashSet::new());

        assert_eq!(ordered.len(), 3);

        // p1 placed first (original position tiebreaker, all equal estimates)
        let first = match &ordered[0] {
            Pattern::Triple(tp) => tp,
            _ => panic!("expected Triple pattern"),
        };
        assert!(first.produced_vars().contains(&VarId(0)));
        assert!(first.produced_vars().contains(&VarId(1)));

        // p3 placed second (shares ?s=VarId(0) with p1, preferred over disjoint p2)
        let second = match &ordered[1] {
            Pattern::Triple(tp) => tp,
            _ => panic!("expected Triple pattern"),
        };
        assert!(second.produced_vars().contains(&VarId(0)));
        assert!(second.produced_vars().contains(&VarId(4)));

        // p2 placed last (disjoint, no joinable preference)
        let last = match &ordered[2] {
            Pattern::Triple(tp) => tp,
            _ => panic!("expected Triple pattern"),
        };
        assert!(last.produced_vars().contains(&VarId(2)));
        assert!(last.produced_vars().contains(&VarId(3)));
    }

    #[test]
    fn test_reorder_patterns_seeded_prefers_joinable_over_more_selective_cartesian() {
        // If vars are already bound from an upstream operator, prefer patterns that
        // join with those vars to avoid cartesian explosions.

        let s = VarId(0);
        let o1 = VarId(1);
        let x = VarId(2);
        let y = VarId(3);

        // Joinable with seed (?s)
        let joinable =
            TriplePattern::new(Ref::Var(s), Ref::Sid(Sid::new(100, "wide")), Term::Var(o1));

        // Not joinable with seed, but extremely selective
        let non_joining =
            TriplePattern::new(Ref::Var(x), Ref::Sid(Sid::new(100, "narrow")), Term::Var(y));

        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "wide"),
            fluree_db_core::PropertyStatData {
                count: 1_000_000,
                ndv_values: 1_000_000,
                ndv_subjects: 1_000_000,
            },
        );
        stats.properties.insert(
            Sid::new(100, "narrow"),
            fluree_db_core::PropertyStatData {
                count: 1,
                ndv_values: 1,
                ndv_subjects: 1,
            },
        );

        let mut seed = HashSet::new();
        seed.insert(s);

        let patterns: Vec<Pattern> = vec![non_joining, joinable]
            .into_iter()
            .map(Pattern::Triple)
            .collect();
        let ordered = reorder_patterns(&patterns, Some(&stats), &seed);

        let first = match &ordered[0] {
            Pattern::Triple(tp) => tp,
            _ => panic!("expected Triple pattern"),
        };
        assert!(
            first.produced_vars().contains(&s),
            "expected first pattern to join with seeded bound vars"
        );
    }

    #[test]
    fn reorder_bowtie_drives_the_side_that_unlocks_the_bigger_hash_join() {
        // BSBM-BI F2 shape, written producer/DE-first:
        //   ?product producer ?producer . ?producer country DE .
        //   ?review reviewFor ?product . ?review reviewer ?reviewer . ?reviewer country US .
        // Both country filters tie on estimate (same predicate). The tie-break must
        // drive from the US side, because that makes the 2.85M-row rev:reviewer join
        // an object→subject hash join; DE-first only unlocks the 285K producer join
        // and leaves the reviewer chain as forward joins (the 110s→2.38s case).
        let product = VarId(0);
        let producer = VarId(1);
        let review = VarId(2);
        let reviewer = VarId(3);
        let pat = |s: VarId, p: &str, o: Term| {
            Pattern::Triple(TriplePattern::new(Ref::Var(s), Ref::Sid(Sid::new(1, p)), o))
        };
        let patterns = vec![
            pat(product, "producer", Term::Var(producer)),
            pat(producer, "country", Term::Sid(Sid::new(9, "DE"))),
            pat(review, "reviewFor", Term::Var(product)),
            pat(review, "reviewer", Term::Var(reviewer)),
            pat(reviewer, "country", Term::Sid(Sid::new(9, "US"))),
        ];

        let mut stats = StatsView::default();
        let mut put = |name: &str, count: u64, ndv_values: u64| {
            stats.properties.insert(
                Sid::new(1, name),
                PropertyStatData {
                    count,
                    ndv_values,
                    ndv_subjects: count,
                },
            );
        };
        put("producer", 284_826, 5_600);
        put("country", 386_525, 25); // count/ndv = 15,461 — both filters tie here
        put("reviewFor", 2_848_260, 280_000);
        put("reviewer", 2_848_260, 570_000);

        let ordered = reorder_patterns(&patterns, Some(&stats), &HashSet::new());
        let first = match &ordered[0] {
            Pattern::Triple(tp) => tp,
            _ => panic!("expected Triple first"),
        };
        // Drives from the US country filter (binds ?reviewer), not the DE one.
        assert_eq!(first.p.as_sid().map(|s| &*s.name), Some("country"));
        assert_eq!(
            first.o.as_sid().map(|s| &*s.name),
            Some("US"),
            "tie-break should drive the side that unlocks the 2.85M rev:reviewer hash join, got {ordered:?}"
        );
        // ...and rev:reviewer is placed before producer (US chain first).
        let pred_order: Vec<&str> = ordered
            .iter()
            .filter_map(|p| match p {
                Pattern::Triple(tp) => tp.p.as_sid().map(|s| &*s.name),
                _ => None,
            })
            .collect();
        let pos = |name: &str| pred_order.iter().position(|p| *p == name).unwrap();
        assert!(
            pos("reviewer") < pos("producer"),
            "reviewer chain should precede producer chain: {pred_order:?}"
        );
    }

    #[test]
    fn test_reorder_patterns_with_stats_but_iri_predicates_dont_use_stats_yet() {
        // This test is intentionally designed to expose a current gap:
        //
        // - The query parser/lowering emits `Term::Iri` for IRIs to support cross-ledger joins.
        // - Property statistics in `StatsView` are keyed by `Sid`.
        // - The planner's selectivity calculation only consults stats
        //   when it can extract a `Sid` via `pattern.p.as_sid()`.
        //
        // As a result, even when stats *exist*, planning may silently fall back to default scoring
        // for parsed queries, because their predicates are `Term::Iri`.
        //
        // Desired behavior (future fix): if stats exist for a predicate IRI, we should use them
        // so that join order reflects cardinality/selectivity.

        let s = VarId(0);
        let o1 = VarId(1);
        let o2 = VarId(2);

        // Two property-scan patterns with IRI predicates.
        let p_a = TriplePattern::new(
            Ref::Var(s),
            Ref::Iri(Arc::from("http://example.org/a")),
            Term::Var(o1),
        );
        let p_z = TriplePattern::new(
            Ref::Var(s),
            Ref::Iri(Arc::from("http://example.org/z")),
            Term::Var(o2),
        );

        // Stats say predicate "z" is far more selective (count 1 vs 1000).
        // If stats were consulted during planning, p_z should be ordered first.
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "a"),
            PropertyStatData {
                count: 1000,
                ndv_values: 1000,
                ndv_subjects: 1000,
            },
        );
        stats.properties.insert(
            Sid::new(100, "z"),
            PropertyStatData {
                count: 1,
                ndv_values: 1,
                ndv_subjects: 1,
            },
        );
        // Populate IRI-keyed maps as a stand-in for the real `from_db_stats_with_namespaces`
        // construction used in execution.
        stats.properties_by_iri.insert(
            Arc::from("http://example.org/a"),
            PropertyStatData {
                count: 1000,
                ndv_values: 1000,
                ndv_subjects: 1000,
            },
        );
        stats.properties_by_iri.insert(
            Arc::from("http://example.org/z"),
            PropertyStatData {
                count: 1,
                ndv_values: 1,
                ndv_subjects: 1,
            },
        );

        let patterns: Vec<Pattern> = vec![p_a, p_z].into_iter().map(Pattern::Triple).collect();
        let ordered = reorder_patterns(&patterns, Some(&stats), &HashSet::new());

        // EXPECTATION (desired): stats-driven selectivity should pick predicate ".../z" first.
        //
        // CURRENT (bug/gap): because predicates are Term::Iri, stats lookups miss and ordering
        // falls back to original position as tie-breaker.
        let first = match &ordered[0] {
            Pattern::Triple(tp) => tp,
            _ => panic!("expected Triple pattern"),
        };
        assert_eq!(
            first.p.as_iri(),
            Some("http://example.org/z"),
            "expected stats-driven ordering to pick the most selective predicate first; got ordered[0]={:?}",
            ordered[0]
        );
    }

    #[test]
    fn test_is_property_join() {
        // Valid property join: ?s :name ?n, ?s :age ?a
        let p1 = make_pattern(VarId(0), "name", VarId(1));
        let p2 = make_pattern(VarId(0), "age", VarId(2));
        assert!(is_property_join(&[p1.clone(), p2.clone()]));

        // Bound-object existence predicates are allowed when the star still shares one subject.
        let p2_bound = TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(100, "type")),
            Term::Sid(Sid::new(100, "Deal")),
        );
        assert!(is_property_join(&[p1.clone(), p2_bound]));

        // Not property join: different subjects
        let p3 = make_pattern(VarId(3), "type", VarId(4));
        assert!(!is_property_join(&[p1.clone(), p3]));

        // Not property join: single pattern
        assert!(!is_property_join(std::slice::from_ref(&p1)));

        // Not property join: predicate is var
        let p4 = TriplePattern::new(Ref::Var(VarId(0)), Ref::Var(VarId(5)), Term::Var(VarId(1)));
        assert!(!is_property_join(&[p1, p4]));
    }

    // Range extraction tests
    use crate::ir::{Expression, FlakeValue, Function};
    use std::str::FromStr;

    #[test]
    fn test_extract_range_simple_gt() {
        // ?age > 18
        let expr = Expression::gt(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(18)),
        );

        let constraints = extract_range_constraints(&expr).expect("should extract");
        assert_eq!(constraints.len(), 1);

        let c = &constraints[0];
        assert_eq!(c.var, VarId(0));
        assert_eq!(c.lower, Some((RangeValue::Long(18), false))); // > is exclusive
        assert_eq!(c.upper, None);
    }

    #[test]
    fn test_extract_range_simple_le() {
        // ?age <= 65
        let expr = Expression::le(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(65)),
        );

        let constraints = extract_range_constraints(&expr).expect("should extract");
        let c = &constraints[0];

        assert_eq!(c.lower, None);
        assert_eq!(c.upper, Some((RangeValue::Long(65), true))); // <= is inclusive
    }

    #[test]
    fn test_extract_range_eq() {
        // ?status = "active"
        let expr = Expression::eq(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::String("active".to_string())),
        );

        let constraints = extract_range_constraints(&expr).expect("should extract");
        let c = &constraints[0];

        // Equality means lower = upper = val, both inclusive
        assert_eq!(
            c.lower,
            Some((RangeValue::String("active".to_string()), true))
        );
        assert_eq!(
            c.upper,
            Some((RangeValue::String("active".to_string()), true))
        );
        assert!(c.from_equality);
    }

    /// `=` and `>= && <=` push the same two bounds, but only the ranges may
    /// order a string against a temporal, so the bounds record which it was.
    #[test]
    fn test_object_bounds_record_equality() {
        let a = || Expression::Const(FlakeValue::String("a".to_string()));
        let eq = Expression::eq(Expression::Var(VarId(0)), a());
        let closed = Expression::and(vec![
            Expression::ge(Expression::Var(VarId(0)), a()),
            Expression::le(Expression::Var(VarId(0)), a()),
        ]);
        let eq_and_range = Expression::and(vec![eq.clone(), closed.clone()]);
        for (expr, ordering) in [(eq, false), (closed, true), (eq_and_range, false)] {
            let bounds = extract_object_bounds_for_var(&expr, VarId(0)).expect("pushed");
            assert_eq!(bounds.temporal_string_ordering, ordering, "{expr:?}");
        }
    }

    #[test]
    fn test_extract_range_reversed_comparison() {
        // 18 < ?age (means ?age > 18)
        let expr = Expression::lt(
            Expression::Const(FlakeValue::Long(18)),
            Expression::Var(VarId(0)),
        );

        let constraints = extract_range_constraints(&expr).expect("should extract");
        let c = &constraints[0];

        // 18 < ?age means ?age > 18
        assert_eq!(c.var, VarId(0));
        assert_eq!(c.lower, Some((RangeValue::Long(18), false))); // > is exclusive
        assert_eq!(c.upper, None);
    }

    #[test]
    fn test_extract_range_and_merges() {
        // ?age >= 18 AND ?age < 65
        let expr = Expression::and(vec![
            Expression::ge(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(18)),
            ),
            Expression::lt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(65)),
            ),
        ]);

        let constraints = extract_range_constraints(&expr).expect("should extract");
        assert_eq!(constraints.len(), 1);

        let c = &constraints[0];
        assert_eq!(c.var, VarId(0));
        assert_eq!(c.lower, Some((RangeValue::Long(18), true))); // >= inclusive
        assert_eq!(c.upper, Some((RangeValue::Long(65), false))); // < exclusive
    }

    #[test]
    fn test_extract_range_and_multiple_vars() {
        // ?age >= 18 AND ?score > 100
        let expr = Expression::and(vec![
            Expression::ge(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(18)),
            ),
            Expression::gt(
                Expression::Var(VarId(1)),
                Expression::Const(FlakeValue::Long(100)),
            ),
        ]);

        let constraints = extract_range_constraints(&expr).expect("should extract");
        assert_eq!(constraints.len(), 2);

        // Check both vars have constraints
        let vars: Vec<_> = constraints.iter().map(|c| c.var).collect();
        assert!(vars.contains(&VarId(0)));
        assert!(vars.contains(&VarId(1)));
    }

    fn decimal(s: &str) -> Expression {
        use std::str::FromStr;
        Expression::Const(FlakeValue::Decimal(Box::new(
            bigdecimal::BigDecimal::from_str(s).unwrap(),
        )))
    }

    fn decimal_value(s: &str) -> FlakeValue {
        use std::str::FromStr;
        FlakeValue::Decimal(Box::new(bigdecimal::BigDecimal::from_str(s).unwrap()))
    }

    fn date(s: &str) -> Expression {
        Expression::Const(FlakeValue::Date(Box::new(
            fluree_db_core::Date::parse(s).unwrap(),
        )))
    }

    #[test]
    fn test_extract_range_and_rejects_unrepresentable_conjunct() {
        // ?v >= 0 AND ?v < true — a boolean has no RangeValue. The whole AND
        // must fail to extract; a partial `>= 0` would replace the filter and
        // silently drop the other conjunct.
        let lower = Expression::ge(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(0)),
        );
        let bool_upper = Expression::lt(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Boolean(true)),
        );

        assert!(extract_range_constraints(&Expression::and(vec![
            lower.clone(),
            bool_upper.clone()
        ]))
        .is_none());
        // Order irrelevant.
        assert!(extract_range_constraints(&Expression::and(vec![
            bool_upper.clone(),
            lower.clone()
        ]))
        .is_none());
        // Nested AND is not a loophole.
        assert!(extract_range_constraints(&Expression::and(vec![
            Expression::and(vec![lower.clone(), bool_upper]),
            Expression::lt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(100)),
            ),
        ]))
        .is_none());
    }

    #[test]
    fn test_extract_range_and_rejects_incomparable_bounds_on_same_side() {
        // ?v > 5 AND ?v > "z" — two lower bounds with no order between them.
        // Neither can be proven tighter, so nothing may be pushed.
        let expr = Expression::and(vec![
            Expression::gt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(5)),
            ),
            Expression::gt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::String("z".to_string())),
            ),
        ]);
        assert!(extract_range_constraints(&expr).is_none());

        // Same when the numeric lower bound arrives via the sandwich form
        // (< 5 ?v 10) and the string lower bound via a plain comparison.
        let sandwich = Expression::Call {
            func: Function::Lt,
            args: vec![
                Expression::Const(FlakeValue::Long(5)),
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(10)),
            ],
        };
        assert!(extract_range_constraints(&sandwich).is_some());
        let mixed = Expression::and(vec![
            sandwich,
            Expression::gt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::String("z".to_string())),
            ),
        ]);
        assert!(extract_range_constraints(&mixed).is_none());
    }

    #[test]
    fn test_extract_range_decimal_bound_mixed_with_integer() {
        // ?v >= 0 AND ?v < 0.01 — the shape that used to drop the decimal bound.
        let expr = Expression::and(vec![
            Expression::ge(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(0)),
            ),
            Expression::lt(Expression::Var(VarId(0)), decimal("0.01")),
        ]);

        let constraints = extract_range_constraints(&expr).expect("should extract");
        assert_eq!(constraints.len(), 1);
        let c = &constraints[0];
        assert_eq!(c.lower, Some((RangeValue::Long(0), true)));
        assert_eq!(
            c.upper,
            Some((
                RangeValue::Decimal(Box::new(bigdecimal::BigDecimal::from_str("0.01").unwrap())),
                false
            ))
        );

        let bounds = extract_object_bounds_for_var(&expr, VarId(0)).expect("bounds");
        assert!(bounds.matches_number(&FlakeValue::Double(0.005)));
        assert!(bounds.matches_number(&FlakeValue::Long(0)));
        assert!(bounds.matches_number(&decimal_value("0.0099")));
        assert!(!bounds.matches_number(&FlakeValue::Double(0.01)));
        assert!(!bounds.matches_number(&decimal_value("0.01")));
        assert!(!bounds.matches_number(&FlakeValue::Long(7)));
        assert!(!bounds.matches_number(&FlakeValue::Double(497.2607)));
        assert!(!bounds.matches_number(&FlakeValue::Double(-0.5)));
    }

    #[test]
    fn test_range_constraint_merge_tighter_across_numeric_types() {
        // Upper: ?v < 5 AND ?v < 0.01 => 0.01 wins, in either order.
        for (a, b) in [
            (Expression::Const(FlakeValue::Long(5)), decimal("0.01")),
            (decimal("0.01"), Expression::Const(FlakeValue::Long(5))),
        ] {
            let expr = Expression::and(vec![
                Expression::lt(Expression::Var(VarId(0)), a),
                Expression::lt(Expression::Var(VarId(0)), b),
            ]);
            let c = extract_range_constraints(&expr).expect("should extract");
            assert_eq!(
                c[0].upper,
                Some((
                    RangeValue::Decimal(Box::new(
                        bigdecimal::BigDecimal::from_str("0.01").unwrap()
                    )),
                    false
                ))
            );
        }

        // Lower: ?v > 0.5 AND ?v > 0e0 => 0.5 wins.
        let expr = Expression::and(vec![
            Expression::gt(Expression::Var(VarId(0)), decimal("0.5")),
            Expression::gt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Double(0.0)),
            ),
        ]);
        let c = extract_range_constraints(&expr).expect("should extract");
        assert_eq!(
            c[0].lower,
            Some((
                RangeValue::Decimal(Box::new(bigdecimal::BigDecimal::from_str("0.5").unwrap())),
                false
            ))
        );

        // Equal values across types: the exclusive bound is the tighter one.
        let expr = Expression::and(vec![
            Expression::ge(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(1)),
            ),
            Expression::gt(Expression::Var(VarId(0)), decimal("1.0")),
        ]);
        let c = extract_range_constraints(&expr).expect("should extract");
        assert_eq!(c[0].lower.as_ref().map(|(_, incl)| *incl), Some(false));
    }

    #[test]
    fn test_extract_range_decimal_unsatisfiable_across_types() {
        // ?v > 1.5 AND ?v < 1 => empty range; no bounds pushed, filter kept.
        let expr = Expression::and(vec![
            Expression::gt(Expression::Var(VarId(0)), decimal("1.5")),
            Expression::lt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(1)),
            ),
        ]);
        let c = extract_range_constraints(&expr).expect("should extract");
        assert!(c[0].is_unsatisfiable());
        assert!(extract_object_bounds_for_var(&expr, VarId(0)).is_none());
    }

    #[test]
    fn test_range_constraint_merge_temporal_keeps_tighter() {
        // ?d >= 2020-01-01 AND ?d >= 2021-06-01 => the later date is the bound.
        // Without a temporal ordering the merge kept whichever came first.
        for (a, b) in [("2020-01-01", "2021-06-01"), ("2021-06-01", "2020-01-01")] {
            let expr = Expression::and(vec![
                Expression::ge(Expression::Var(VarId(0)), date(a)),
                Expression::ge(Expression::Var(VarId(0)), date(b)),
            ]);
            let c = extract_range_constraints(&expr).expect("should extract");
            let Some((RangeValue::Temporal(FlakeValue::Date(d)), true)) = &c[0].lower else {
                panic!(
                    "expected an inclusive date lower bound, got {:?}",
                    c[0].lower
                );
            };
            assert_eq!(**d, fluree_db_core::Date::parse("2021-06-01").unwrap());
        }

        // Upper side, and unsatisfiable detection across the pair.
        let expr = Expression::and(vec![
            Expression::ge(Expression::Var(VarId(0)), date("2021-06-01")),
            Expression::lt(Expression::Var(VarId(0)), date("2020-01-01")),
        ]);
        let c = extract_range_constraints(&expr).expect("should extract");
        assert!(c[0].is_unsatisfiable());
    }

    #[test]
    fn test_pushdown_does_not_consume_filter_with_unrepresentable_conjunct() {
        // The consumer-side check: a FILTER whose AND could only partially
        // extract must be neither narrowed nor marked consumed.
        let filter = Expression::and(vec![
            Expression::ge(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(0)),
            ),
            Expression::lt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Boolean(true)),
            ),
        ]);
        assert!(extract_object_bounds_for_var(&filter, VarId(0)).is_none());

        let triple =
            TriplePattern::new(Ref::Var(VarId(1)), Ref::Var(VarId(2)), Term::Var(VarId(0)));
        let (bounds, consumed) =
            crate::execute::pushdown::extract_bounds_from_filters(&[triple], &[filter]);
        assert!(bounds.is_empty());
        assert!(consumed.is_empty());
    }

    #[test]
    fn test_pushdown_consumes_mixed_decimal_filter_with_both_bounds() {
        let filter = Expression::and(vec![
            Expression::ge(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(0)),
            ),
            Expression::lt(Expression::Var(VarId(0)), decimal("0.01")),
        ]);
        let triple =
            TriplePattern::new(Ref::Var(VarId(1)), Ref::Var(VarId(2)), Term::Var(VarId(0)));
        let (bounds, consumed) =
            crate::execute::pushdown::extract_bounds_from_filters(&[triple], &[filter]);
        assert_eq!(consumed, vec![0]);
        let b = bounds.get(&VarId(0)).expect("bounds for ?v");
        assert!(b.lower.is_some(), "lower bound pushed");
        assert!(b.upper.is_some(), "upper bound pushed");
        assert!(b.matches_number(&FlakeValue::Double(0.005)));
        assert!(!b.matches_number(&FlakeValue::Double(0.01)));
    }

    #[test]
    fn test_extract_range_or_not_supported() {
        // OR is not range-safe
        let expr = Expression::or(vec![
            Expression::eq(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(1)),
            ),
            Expression::eq(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(2)),
            ),
        ]);

        assert!(extract_range_constraints(&expr).is_none());
    }

    #[test]
    fn test_extract_range_double_values() {
        // ?price > 19.99
        let expr = Expression::gt(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Double(19.99)),
        );

        let constraints = extract_range_constraints(&expr).expect("should extract");
        let c = &constraints[0];

        assert_eq!(c.lower, Some((RangeValue::Double(19.99), false)));
    }

    #[test]
    fn test_range_constraint_merge_tighter_lower() {
        // ?age > 10 AND ?age > 20 => lower should be 20
        let mut c1 = RangeConstraint::new(VarId(0)).with_lower(RangeValue::Long(10), false);
        let c2 = RangeConstraint::new(VarId(0)).with_lower(RangeValue::Long(20), false);

        assert!(c1.merge(&c2));
        assert_eq!(c1.lower, Some((RangeValue::Long(20), false)));
    }

    #[test]
    fn test_range_constraint_merge_tighter_upper() {
        // ?age < 100 AND ?age < 65 => upper should be 65
        let mut c1 = RangeConstraint::new(VarId(0)).with_upper(RangeValue::Long(100), false);
        let c2 = RangeConstraint::new(VarId(0)).with_upper(RangeValue::Long(65), false);

        assert!(c1.merge(&c2));
        assert_eq!(c1.upper, Some((RangeValue::Long(65), false)));
    }

    #[test]
    fn test_range_constraint_merge_exclusivity() {
        // ?age >= 18 AND ?age > 18 => should be exclusive (tighter)
        let mut c1 = RangeConstraint::new(VarId(0)).with_lower(RangeValue::Long(18), true); // inclusive
        let c2 = RangeConstraint::new(VarId(0)).with_lower(RangeValue::Long(18), false); // exclusive

        assert!(c1.merge(&c2));
        // Exclusive is tighter than inclusive at the same value
        assert_eq!(c1.lower, Some((RangeValue::Long(18), false)));
    }

    #[test]
    fn test_range_constraint_unsatisfiable_lower_gt_upper() {
        // ?x > 10 AND ?x < 5 => unsatisfiable (lower > upper)
        let c = RangeConstraint::new(VarId(0))
            .with_lower(RangeValue::Long(10), false)
            .with_upper(RangeValue::Long(5), false);

        assert!(c.is_unsatisfiable());
    }

    #[test]
    fn test_range_constraint_unsatisfiable_equal_exclusive() {
        // ?x > 10 AND ?x < 10 => unsatisfiable (equal but both exclusive)
        let c = RangeConstraint::new(VarId(0))
            .with_lower(RangeValue::Long(10), false)
            .with_upper(RangeValue::Long(10), false);

        assert!(c.is_unsatisfiable());

        // ?x >= 10 AND ?x < 10 => unsatisfiable (equal, one exclusive)
        let c2 = RangeConstraint::new(VarId(0))
            .with_lower(RangeValue::Long(10), true)
            .with_upper(RangeValue::Long(10), false);

        assert!(c2.is_unsatisfiable());

        // ?x > 10 AND ?x <= 10 => unsatisfiable (equal, one exclusive)
        let c3 = RangeConstraint::new(VarId(0))
            .with_lower(RangeValue::Long(10), false)
            .with_upper(RangeValue::Long(10), true);

        assert!(c3.is_unsatisfiable());
    }

    #[test]
    fn test_range_constraint_satisfiable_equal_inclusive() {
        // ?x >= 10 AND ?x <= 10 => satisfiable (exactly 10)
        let c = RangeConstraint::new(VarId(0))
            .with_lower(RangeValue::Long(10), true)
            .with_upper(RangeValue::Long(10), true);

        assert!(!c.is_unsatisfiable());
    }

    #[test]
    fn test_range_constraint_satisfiable_normal_range() {
        // ?x >= 5 AND ?x <= 10 => satisfiable
        let c = RangeConstraint::new(VarId(0))
            .with_lower(RangeValue::Long(5), true)
            .with_upper(RangeValue::Long(10), true);

        assert!(!c.is_unsatisfiable());
    }

    #[test]
    fn test_range_constraint_satisfiable_open_ended() {
        // Only lower bound => always satisfiable
        let c1 = RangeConstraint::new(VarId(0)).with_lower(RangeValue::Long(10), false);
        assert!(!c1.is_unsatisfiable());

        // Only upper bound => always satisfiable
        let c2 = RangeConstraint::new(VarId(0)).with_upper(RangeValue::Long(10), false);
        assert!(!c2.is_unsatisfiable());

        // No bounds => always satisfiable
        let c3 = RangeConstraint::new(VarId(0));
        assert!(!c3.is_unsatisfiable());
    }

    // Tests for object bounds conversion and pushdown

    #[test]
    fn test_range_value_to_flake_value() {
        assert_eq!(RangeValue::Long(42).to_flake_value(), FlakeValue::Long(42));
        assert_eq!(
            RangeValue::String("hello".to_string()).to_flake_value(),
            FlakeValue::String("hello".to_string())
        );
        // Double conversion
        let d = RangeValue::Double(3.13).to_flake_value();
        match d {
            FlakeValue::Double(v) => assert!((v - 3.13).abs() < 0.001),
            _ => panic!("Expected Double"),
        }
    }

    #[test]
    fn test_range_constraint_to_object_bounds() {
        // Lower bound only
        let c1 = RangeConstraint::new(VarId(0)).with_lower(RangeValue::Long(18), false);
        let bounds = c1.to_object_bounds().expect("should have bounds");
        assert!(!bounds.is_empty());
        // Verify it filters correctly
        assert!(!bounds.matches_number(&FlakeValue::Long(18))); // exclusive
        assert!(bounds.matches_number(&FlakeValue::Long(19)));

        // Two-sided bounds
        let c2 = RangeConstraint::new(VarId(0))
            .with_lower(RangeValue::Long(18), false)
            .with_upper(RangeValue::Long(65), true);
        let bounds = c2.to_object_bounds().expect("should have bounds");
        assert!(!bounds.matches_number(&FlakeValue::Long(18))); // exclusive lower
        assert!(bounds.matches_number(&FlakeValue::Long(19)));
        assert!(bounds.matches_number(&FlakeValue::Long(65))); // inclusive upper
        assert!(!bounds.matches_number(&FlakeValue::Long(66)));
    }

    #[test]
    fn test_range_constraint_to_object_bounds_empty() {
        // No bounds => None
        let c = RangeConstraint::new(VarId(0));
        assert!(c.to_object_bounds().is_none());
    }

    #[test]
    fn test_extract_object_bounds_for_var_simple() {
        // ?age > 18
        let filter = Expression::gt(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(18)),
        );

        // Extract for ?age (VarId(0))
        let bounds =
            extract_object_bounds_for_var(&filter, VarId(0)).expect("should extract bounds");

        // Should filter 18 out (exclusive) but include 19
        assert!(!bounds.matches_number(&FlakeValue::Long(18)));
        assert!(bounds.matches_number(&FlakeValue::Long(19)));
        assert!(bounds.matches_number(&FlakeValue::Long(100)));
    }

    #[test]
    fn test_extract_object_bounds_for_var_two_sided() {
        // ?age > 18 AND ?age < 65
        let filter = Expression::and(vec![
            Expression::gt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(18)),
            ),
            Expression::lt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(65)),
            ),
        ]);

        let bounds =
            extract_object_bounds_for_var(&filter, VarId(0)).expect("should extract bounds");

        assert!(!bounds.matches_number(&FlakeValue::Long(18)));
        assert!(bounds.matches_number(&FlakeValue::Long(19)));
        assert!(bounds.matches_number(&FlakeValue::Long(64)));
        assert!(!bounds.matches_number(&FlakeValue::Long(65)));
    }

    #[test]
    fn test_extract_object_bounds_for_var_wrong_var() {
        // ?age > 18 - but we ask for bounds on ?name (VarId(1))
        let filter = Expression::gt(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(18)),
        );

        // No bounds for VarId(1)
        assert!(extract_object_bounds_for_var(&filter, VarId(1)).is_none());
    }

    #[test]
    fn test_extract_object_bounds_for_var_unsatisfiable() {
        // ?x > 10 AND ?x < 5 => unsatisfiable, returns None
        let filter = Expression::and(vec![
            Expression::gt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(10)),
            ),
            Expression::lt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(5)),
            ),
        ]);

        // Unsatisfiable range returns None (no point in pushdown)
        assert!(extract_object_bounds_for_var(&filter, VarId(0)).is_none());
    }

    #[test]
    fn test_extract_object_bounds_for_var_not_range_safe() {
        // OR is not range-safe
        let filter = Expression::or(vec![
            Expression::eq(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(18)),
            ),
            Expression::eq(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(21)),
            ),
        ]);

        assert!(extract_object_bounds_for_var(&filter, VarId(0)).is_none());
    }

    // =========================================================================
    // Sandwich (3-arg variadic comparison) tests
    // =========================================================================

    /// Build a 3-arg comparison expression: (op a b c)
    fn sandwich(func: Function, a: Expression, b: Expression, c: Expression) -> Expression {
        Expression::Call {
            func,
            args: vec![a, b, c],
        }
    }

    #[test]
    fn test_is_range_safe_sandwich() {
        // (< 10 ?x 20) → range-safe
        let expr = sandwich(
            Function::Lt,
            Expression::Const(FlakeValue::Long(10)),
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(20)),
        );
        assert!(expr.is_range_safe());

        // (<= 10 ?x 20) → range-safe
        let expr = sandwich(
            Function::Le,
            Expression::Const(FlakeValue::Long(10)),
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(20)),
        );
        assert!(expr.is_range_safe());

        // (> 20 ?x 10) → range-safe
        let expr = sandwich(
            Function::Gt,
            Expression::Const(FlakeValue::Long(20)),
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(10)),
        );
        assert!(expr.is_range_safe());

        // (>= 20 ?x 10) → range-safe
        let expr = sandwich(
            Function::Ge,
            Expression::Const(FlakeValue::Long(20)),
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(10)),
        );
        assert!(expr.is_range_safe());

        // (= 5 ?x 5) → range-safe
        let expr = sandwich(
            Function::Eq,
            Expression::Const(FlakeValue::Long(5)),
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(5)),
        );
        assert!(expr.is_range_safe());
    }

    #[test]
    fn test_is_range_safe_non_sandwich_variadic() {
        // (< ?x ?y 20) → NOT range-safe (var var const)
        let expr = Expression::Call {
            func: Function::Lt,
            args: vec![
                Expression::Var(VarId(0)),
                Expression::Var(VarId(1)),
                Expression::Const(FlakeValue::Long(20)),
            ],
        };
        assert!(!expr.is_range_safe());

        // (< 10 20 ?x) → NOT range-safe (const const var)
        let expr = Expression::Call {
            func: Function::Lt,
            args: vec![
                Expression::Const(FlakeValue::Long(10)),
                Expression::Const(FlakeValue::Long(20)),
                Expression::Var(VarId(0)),
            ],
        };
        assert!(!expr.is_range_safe());

        // (< ?x 10 ?y) → NOT range-safe (var const var)
        let expr = Expression::Call {
            func: Function::Lt,
            args: vec![
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(10)),
                Expression::Var(VarId(1)),
            ],
        };
        assert!(!expr.is_range_safe());
    }

    #[test]
    fn test_extract_range_sandwich_lt() {
        // (< 10 ?x 20) → lower=10 exclusive, upper=20 exclusive
        let expr = sandwich(
            Function::Lt,
            Expression::Const(FlakeValue::Long(10)),
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(20)),
        );

        let constraints = extract_range_constraints(&expr).expect("should extract");
        assert_eq!(constraints.len(), 1);

        let c = &constraints[0];
        assert_eq!(c.var, VarId(0));
        assert_eq!(c.lower, Some((RangeValue::Long(10), false))); // 10 < ?x → exclusive
        assert_eq!(c.upper, Some((RangeValue::Long(20), false))); // ?x < 20 → exclusive
    }

    #[test]
    fn test_extract_range_sandwich_le() {
        // (<= 10 ?x 20) → lower=10 inclusive, upper=20 inclusive
        let expr = sandwich(
            Function::Le,
            Expression::Const(FlakeValue::Long(10)),
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(20)),
        );

        let constraints = extract_range_constraints(&expr).expect("should extract");
        assert_eq!(constraints.len(), 1);

        let c = &constraints[0];
        assert_eq!(c.var, VarId(0));
        assert_eq!(c.lower, Some((RangeValue::Long(10), true))); // 10 <= ?x → inclusive
        assert_eq!(c.upper, Some((RangeValue::Long(20), true))); // ?x <= 20 → inclusive
    }

    #[test]
    fn test_extract_range_sandwich_gt() {
        // (> 20 ?x 10) → 20 > ?x > 10 → upper=20 exclusive, lower=10 exclusive
        let expr = sandwich(
            Function::Gt,
            Expression::Const(FlakeValue::Long(20)),
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(10)),
        );

        let constraints = extract_range_constraints(&expr).expect("should extract");
        assert_eq!(constraints.len(), 1);

        let c = &constraints[0];
        assert_eq!(c.var, VarId(0));
        // Pair 1: 20 > ?x → ?x < 20 → upper=20 exclusive
        assert_eq!(c.upper, Some((RangeValue::Long(20), false)));
        // Pair 2: ?x > 10 → lower=10 exclusive
        assert_eq!(c.lower, Some((RangeValue::Long(10), false)));
    }

    #[test]
    fn test_extract_range_sandwich_ge() {
        // (>= 20 ?x 10) → 20 >= ?x >= 10 → upper=20 inclusive, lower=10 inclusive
        let expr = sandwich(
            Function::Ge,
            Expression::Const(FlakeValue::Long(20)),
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(10)),
        );

        let constraints = extract_range_constraints(&expr).expect("should extract");
        assert_eq!(constraints.len(), 1);

        let c = &constraints[0];
        assert_eq!(c.var, VarId(0));
        // Pair 1: 20 >= ?x → ?x <= 20 → upper=20 inclusive
        assert_eq!(c.upper, Some((RangeValue::Long(20), true)));
        // Pair 2: ?x >= 10 → lower=10 inclusive
        assert_eq!(c.lower, Some((RangeValue::Long(10), true)));
    }

    #[test]
    fn test_extract_range_sandwich_eq() {
        // (= 5 ?x 5) → point range: lower=5 inclusive, upper=5 inclusive
        let expr = sandwich(
            Function::Eq,
            Expression::Const(FlakeValue::Long(5)),
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(5)),
        );

        let constraints = extract_range_constraints(&expr).expect("should extract");
        assert_eq!(constraints.len(), 1);

        let c = &constraints[0];
        assert_eq!(c.var, VarId(0));
        assert_eq!(c.lower, Some((RangeValue::Long(5), true)));
        assert_eq!(c.upper, Some((RangeValue::Long(5), true)));
        assert!(!c.is_unsatisfiable());
    }

    #[test]
    fn test_extract_range_sandwich_eq_unsatisfiable() {
        // (= 5 ?x 10) → both constants must be equal for satisfiability
        let expr = sandwich(
            Function::Eq,
            Expression::Const(FlakeValue::Long(5)),
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(10)),
        );

        let constraints = extract_range_constraints(&expr).expect("should extract");
        assert_eq!(constraints.len(), 1);

        let c = &constraints[0];
        // lower=5 inclusive, upper=10 inclusive (from two Eq constraints)
        // But Eq sets BOTH lower and upper, so merge produces:
        // lower = max(5, 10) = 10 inclusive, upper = min(5, 10) = 5 inclusive
        // This is unsatisfiable (lower > upper)
        assert!(c.is_unsatisfiable());
    }

    #[test]
    fn test_extract_range_sandwich_object_bounds() {
        // (< 10 ?x 20) should produce correct ObjectBounds
        let expr = sandwich(
            Function::Lt,
            Expression::Const(FlakeValue::Long(10)),
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(20)),
        );

        let bounds = extract_object_bounds_for_var(&expr, VarId(0)).expect("should extract bounds");

        assert!(!bounds.matches_number(&FlakeValue::Long(10))); // exclusive lower
        assert!(bounds.matches_number(&FlakeValue::Long(11)));
        assert!(bounds.matches_number(&FlakeValue::Long(19)));
        assert!(!bounds.matches_number(&FlakeValue::Long(20))); // exclusive upper
        assert!(!bounds.matches_number(&FlakeValue::Long(5))); // below range
        assert!(!bounds.matches_number(&FlakeValue::Long(25))); // above range
    }

    // =========================================================================
    // Generalized selectivity scoring and reordering tests
    // =========================================================================

    #[test]
    fn test_pattern_cardinality_variants() {
        use crate::ir::{Expression, FlakeValue, SubqueryPattern};

        let empty = HashSet::new();

        let triple = Pattern::Triple(make_pattern(VarId(0), "name", VarId(1)));
        assert!(matches!(
            estimate_pattern(&triple, &empty, None),
            PatternEstimate::Source { .. }
        ));

        let values = Pattern::Values {
            vars: vec![VarId(0)],
            rows: vec![],
        };
        assert!(matches!(
            estimate_pattern(&values, &empty, None),
            PatternEstimate::Source { .. }
        ));

        let union = Pattern::Union(vec![
            vec![Pattern::Triple(make_pattern(VarId(0), "a", VarId(1)))],
            vec![Pattern::Triple(make_pattern(VarId(0), "b", VarId(2)))],
        ]);
        assert!(matches!(
            estimate_pattern(&union, &empty, None),
            PatternEstimate::Source { .. }
        ));

        let subquery = Pattern::Subquery(SubqueryPattern::new(
            vec![VarId(0)],
            vec![Pattern::Triple(make_pattern(VarId(0), "x", VarId(1)))],
        ));
        assert!(matches!(
            estimate_pattern(&subquery, &empty, None),
            PatternEstimate::Source { .. }
        ));

        let optional = Pattern::Optional(vec![Pattern::Triple(make_pattern(
            VarId(0),
            "opt",
            VarId(3),
        ))]);
        assert!(matches!(
            estimate_pattern(&optional, &empty, None),
            PatternEstimate::Expander { .. }
        ));

        let minus = Pattern::Minus(vec![Pattern::Triple(make_pattern(
            VarId(0),
            "del",
            VarId(4),
        ))]);
        assert!(matches!(
            estimate_pattern(&minus, &empty, None),
            PatternEstimate::Deferred
        ));

        let exists = Pattern::Exists(vec![Pattern::Triple(make_pattern(VarId(0), "e", VarId(5)))]);
        assert!(matches!(
            estimate_pattern(&exists, &empty, None),
            PatternEstimate::Deferred
        ));

        let not_exists = Pattern::NotExists(vec![Pattern::Triple(make_pattern(
            VarId(0),
            "ne",
            VarId(6),
        ))]);
        assert!(matches!(
            estimate_pattern(&not_exists, &empty, None),
            PatternEstimate::Deferred
        ));

        let filter = Pattern::Filter(Expression::gt(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(0)),
        ));
        assert!(matches!(
            estimate_pattern(&filter, &empty, None),
            PatternEstimate::Deferred
        ));

        let bind = Pattern::Bind {
            var: VarId(7),
            expr: Expression::Const(FlakeValue::Long(42)),
        };
        assert!(matches!(
            estimate_pattern(&bind, &empty, None),
            PatternEstimate::Deferred
        ));
    }

    #[test]
    fn test_estimate_values_cardinality() {
        use crate::binding::Binding;
        use fluree_db_core::Sid;

        let values = Pattern::Values {
            vars: vec![VarId(0)],
            rows: vec![
                vec![Binding::lit(FlakeValue::Long(1), Sid::new(2, "long"))],
                vec![Binding::lit(FlakeValue::Long(2), Sid::new(2, "long"))],
                vec![Binding::lit(FlakeValue::Long(3), Sid::new(2, "long"))],
            ],
        };

        let card = estimate_pattern(&values, &HashSet::new(), None);
        let PatternEstimate::Source { row_count } = card else {
            panic!("expected Source")
        };
        assert!((row_count - 3.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_estimate_union_sum_of_branches() {
        // UNION of two branches with known property selectivity
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "a"),
            PropertyStatData {
                count: 100,
                ndv_values: 50,
                ndv_subjects: 100,
            },
        );
        stats.properties.insert(
            Sid::new(100, "b"),
            PropertyStatData {
                count: 200,
                ndv_values: 100,
                ndv_subjects: 200,
            },
        );

        let union = Pattern::Union(vec![
            vec![Pattern::Triple(make_pattern(VarId(0), "a", VarId(1)))],
            vec![Pattern::Triple(make_pattern(VarId(0), "b", VarId(2)))],
        ]);

        let card = estimate_pattern(&union, &HashSet::new(), Some(&stats));
        let PatternEstimate::Source { row_count } = card else {
            panic!("expected Source")
        };
        // Sum of branch estimates: 100 + 200 = 300
        assert!((row_count - 300.0).abs() < f64::EPSILON);
    }

    /// A chained `{A} UNION {B} UNION {C}` nests as `Union([[Union([[A],[B]])],
    /// [C]])`, so the outer branch holding the inner UNION owns no triples of
    /// its own. Scaling such a branch by the unknown-property-scan default put
    /// a 30-row union at 20M rows, which pushed it behind every real scan and
    /// left the correlated `UnionOperator` rebuilding all three branches once
    /// per driving row (measured: 53 s on a 200k-row driver).
    #[test]
    fn test_estimate_nested_union_is_not_scaled_by_unknown_scan_default() {
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "a"),
            PropertyStatData {
                count: 100,
                ndv_values: 10,
                ndv_subjects: 100,
            },
        );

        let branch = |o: &str| {
            vec![Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Sid(Sid::new(100, "a")),
                Term::Iri(Arc::from(o)),
            ))]
        };
        // Each bound-object branch is count/ndv = 10 rows.
        let nested = Pattern::Union(vec![
            vec![Pattern::Union(vec![branch("ex:x"), branch("ex:y")])],
            branch("ex:z"),
        ]);

        let card = estimate_pattern(&nested, &HashSet::new(), Some(&stats));
        let PatternEstimate::Source { row_count } = card else {
            panic!("expected Source")
        };
        assert!(
            (row_count - 30.0).abs() < f64::EPSILON,
            "nested union should cost its branches (10+10+10), got {row_count}"
        );
    }

    /// With nothing sized to go on, the unknown-scan default still applies.
    #[test]
    fn test_estimate_branch_with_no_sized_source_keeps_scan_default() {
        let optional_only = vec![Pattern::Optional(vec![Pattern::Triple(make_pattern(
            VarId(0),
            "opt",
            VarId(1),
        ))])];

        let card = estimate_branch_cardinality(&optional_only, None);
        assert!(
            (card - DEFAULT_PROPERTY_SCAN_SELECTIVITY).abs() < f64::EPSILON,
            "expected the unknown-scan default, got {card}"
        );
    }

    #[test]
    fn test_estimate_optional_multiplier() {
        let optional = Pattern::Optional(vec![Pattern::Triple(make_pattern(
            VarId(0),
            "opt",
            VarId(1),
        ))]);

        let card = estimate_pattern(&optional, &HashSet::new(), None);
        let PatternEstimate::Expander { multiplier } = card else {
            panic!("expected Expander")
        };
        assert!(multiplier >= 1.0);
    }

    #[test]
    fn test_reorder_all_triple_only_passes_through() {
        // When zone contains only Triple/Filter/Bind patterns, reorder_patterns
        // passes them through unchanged (the existing collect_inner_join_block path
        // handles these).
        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
            Pattern::Triple(make_pattern(VarId(0), "age", VarId(2))),
        ];

        let reordered = reorder_patterns(&patterns, None, &HashSet::new());

        // Triple-only: passed through in original order
        assert_eq!(reordered.len(), 2);
        assert!(matches!(&reordered[0], Pattern::Triple(_)));
        assert!(matches!(&reordered[1], Pattern::Triple(_)));
    }

    #[test]
    fn test_reorder_minus_after_sources() {
        // MINUS is order-dependent (W3C §8.3): it operates on the solution
        // produced by ALL preceding patterns. Even when its correlation
        // variables are pre-bound, it should be placed after its preceding
        // source patterns to preserve left-hand-side semantics.
        let s = VarId(0);
        let o1 = VarId(1);
        let o2 = VarId(2);
        let d = VarId(3);

        let triple1 = Pattern::Triple(make_pattern(s, "selective", o1));
        let triple2 = Pattern::Triple(make_pattern(s, "wide", o2));
        let minus = Pattern::Minus(vec![Pattern::Triple(make_pattern(s, "deleted", d))]);

        let patterns = vec![triple1, triple2, minus];

        let mut bound = HashSet::new();
        bound.insert(s);

        let reordered = reorder_patterns(&patterns, None, &bound);

        // MINUS requires all variables from preceding patterns (s, o1, o2).
        // Sources come first, MINUS is placed last.
        assert!(matches!(&reordered[0], Pattern::Triple(_)));
        assert!(matches!(&reordered[1], Pattern::Triple(_)));
        assert!(
            matches!(&reordered[2], Pattern::Minus(_)),
            "MINUS should be placed after sources, got: {:?}",
            reordered[2]
        );
    }

    #[test]
    fn negation_waits_for_preceding_patterns_even_when_schema_is_already_bound() {
        let p = VarId(0);
        let values = Pattern::Values {
            vars: vec![p],
            rows: vec![vec![crate::binding::Binding::Unbound]],
        };
        // This triple supplies the value missing from VALUES, but produces
        // no new schema variable. A variable-readiness check alone is unsound.
        let person = Pattern::Triple(TriplePattern::new(
            Ref::Var(p),
            Ref::Sid(Sid::new(100, "type")),
            Term::Sid(Sid::new(100, "Person")),
        ));
        let inner = vec![triple(p, "worksFor", VarId(1))];
        for negation in [
            Pattern::Minus(inner.clone()),
            Pattern::Exists(inner.clone()),
            Pattern::NotExists(inner),
        ] {
            let patterns = vec![values.clone(), person.clone(), negation.clone()];
            for seed in [HashSet::new(), HashSet::from([p])] {
                let reordered = reorder_patterns(&patterns, None, &seed);
                assert_eq!(
                    format!("{:?}", reordered.last().unwrap()),
                    format!("{negation:?}"),
                    "negation must follow both binders: {reordered:?}"
                );
            }
        }
    }

    fn assert_placed_last(reordered: &[Pattern], pattern: &Pattern) {
        assert_eq!(
            format!("{:?}", reordered.last().unwrap()),
            format!("{pattern:?}"),
            "{reordered:?}"
        );
    }

    #[test]
    fn filters_wait_for_binders_written_after_them() {
        let p = VarId(0);
        let values = Pattern::Values {
            vars: vec![p],
            rows: vec![vec![crate::binding::Binding::Unbound]],
        };
        let person = Pattern::Triple(TriplePattern::new(
            Ref::Var(p),
            Ref::Sid(Sid::new(100, "type")),
            Term::Sid(Sid::new(100, "Person")),
        ));
        let inner = vec![triple(p, "worksFor", VarId(1))];
        let bound = Pattern::Filter(Expression::Call {
            func: Function::Bound,
            args: vec![Expression::Var(p)],
        });
        // A FILTER applies to its whole group, so each waits for the triple
        // that fills the UNDEF row even though it is written first.
        for filter in [
            Pattern::Exists(inner.clone()),
            Pattern::NotExists(inner),
            bound,
        ] {
            let patterns = vec![values.clone(), filter.clone(), person.clone()];
            let reordered = reorder_patterns(&patterns, None, &HashSet::new());
            assert_placed_last(&reordered, &filter);
        }
    }

    #[test]
    fn filters_wait_for_a_required_binder_after_an_optional() {
        let (p, f, org, x) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let knows = triple(p, "knows", f);
        let works = optional(p, "worksFor", org);
        // Fills `?org` on the rows the OPTIONAL left unbound.
        let fills = triple(f, "worksFor", org);
        let bound = Pattern::Filter(Expression::Call {
            func: Function::Bound,
            args: vec![Expression::Var(org)],
        });
        for patterns in [
            vec![knows.clone(), works.clone(), fills.clone(), bound.clone()],
            vec![knows.clone(), works.clone(), bound.clone(), fills],
        ] {
            let reordered = reorder_patterns(&patterns, None, &HashSet::new());
            assert_placed_last(&reordered, &bound);
        }

        // A NOT EXISTS written before the OPTIONAL that binds one of its
        // variables waits for it, rather than the OPTIONAL waiting for it.
        let negation = Pattern::NotExists(vec![triple(p, "knows", x), triple(x, "worksFor", org)]);
        let reordered = reorder_patterns(&[knows, negation.clone(), works], None, &HashSet::new());
        assert_placed_last(&reordered, &negation);
    }

    #[test]
    fn filters_on_a_required_variable_do_not_wait_for_an_optional() {
        let (s, a, b) = (VarId(0), VarId(1), VarId(2));
        let first = triple(s, "a", a);
        // Binds `?s` too, but the triple already binds it on every row.
        let opt = optional(s, "b", b);
        let filter = Pattern::Filter(Expression::Call {
            func: Function::Bound,
            args: vec![Expression::Var(s)],
        });
        let reordered = reorder_patterns(&[first, opt, filter], None, &HashSet::new());
        assert!(
            position_of(&reordered, |p| matches!(p, Pattern::Filter(_)))
                < position_of(&reordered, |p| matches!(p, Pattern::Optional(_))),
            "{reordered:?}"
        );
    }

    /// A BIND or UNWIND target is its output, so a triple that also binds it
    /// joins on that value instead of holding it back. Placed after the
    /// triple, an UNWIND overwrote the value the triple matched.
    #[test]
    fn bind_and_unwind_run_before_a_triple_that_binds_their_target() {
        let (s, x) = (VarId(0), VarId(1));
        let lookup = triple(s, "num", x);
        let long = |n| Expression::Const(FlakeValue::Long(n));
        let bind = Pattern::Bind {
            var: x,
            expr: long(3),
        };
        let unwind = Pattern::Unwind {
            var: x,
            list: Expression::call(Function::Range, vec![long(1), long(3)]),
        };
        let held: Vec<Vec<Pattern>> = [bind, unwind]
            .into_iter()
            .map(|binder| reorder_patterns(&[binder, lookup.clone()], None, &HashSet::new()))
            .filter(|reordered| matches!(reordered[0], Pattern::Triple(_)))
            .collect();
        assert!(held.is_empty(), "held behind the triple: {held:?}");
    }

    #[test]
    fn test_reorder_expander_after_sources() {
        // OPTIONAL should be placed after all sources. A required
        // triple binds ?s ahead of it, so the OPTIONAL only restricts ?s and the
        // later triple may join ahead of it. (An OPTIONAL written FIRST is a
        // different query — `LeftJoin({}, O)` — and must stay first; see
        // `leading_optional_is_joined_not_left_joined` in
        // fluree-db-api/tests/it_optional_after_union.rs.)
        let s = VarId(0);
        let o1 = VarId(1);
        let o2 = VarId(2);
        let o3 = VarId(3);

        let triple1 = Pattern::Triple(make_pattern(s, "name", o1));
        let triple2 = Pattern::Triple(make_pattern(s, "age", o2));
        let optional = Pattern::Optional(vec![Pattern::Triple(make_pattern(s, "email", o3))]);

        let patterns = vec![triple1.clone(), optional.clone(), triple2.clone()];

        let reordered = reorder_patterns(&patterns, None, &HashSet::new());

        // Sources (triples) should come before the expander (OPTIONAL)
        assert!(matches!(&reordered[0], Pattern::Triple(_)));
        assert!(matches!(&reordered[1], Pattern::Triple(_)));
        assert!(matches!(&reordered[2], Pattern::Optional(_)));
    }

    #[test]
    fn test_reorder_minus_waits_for_dependencies() {
        // MINUS cannot be placed until a correlation variable is bound.
        // If ?x is only bound by the second triple, MINUS waits.
        let s = VarId(0);
        let o1 = VarId(1);
        let x = VarId(2);
        let d = VarId(3);

        // First triple binds ?s and ?o1 (not ?x)
        let triple1 = Pattern::Triple(make_pattern(s, "name", o1));
        // Second triple binds ?x
        let triple2 = Pattern::Triple(make_pattern(x, "type", VarId(4)));
        // MINUS needs ?x
        let minus = Pattern::Minus(vec![Pattern::Triple(make_pattern(x, "bad", d))]);

        let patterns = vec![minus.clone(), triple1.clone(), triple2.clone()];

        let reordered = reorder_patterns(&patterns, None, &HashSet::new());

        // MINUS should not be first (it needs ?x which isn't bound yet)
        assert!(
            !matches!(&reordered[0], Pattern::Minus(_)),
            "MINUS should not be placed before its dependency variables are bound"
        );
    }

    #[test]
    fn test_reorder_union_placed_by_cardinality() {
        // A more selective UNION should be placed before a less selective triple
        let s = VarId(0);
        let o = VarId(1);

        // Selective union: single small branch
        let union = Pattern::Union(vec![vec![Pattern::Triple(TriplePattern::new(
            Ref::Var(s),
            Ref::Sid(Sid::new(100, "rare")),
            Term::Value(FlakeValue::String("specific".to_string())),
        ))]]);

        // Unselective triple (full property scan)
        let wide_triple = Pattern::Triple(make_pattern(s, "wide", o));

        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "rare"),
            PropertyStatData {
                count: 5,
                ndv_values: 5,
                ndv_subjects: 5,
            },
        );
        stats.properties.insert(
            Sid::new(100, "wide"),
            PropertyStatData {
                count: 1_000_000,
                ndv_values: 500_000,
                ndv_subjects: 500_000,
            },
        );

        let patterns = vec![wide_triple, union];

        let reordered = reorder_patterns(&patterns, Some(&stats), &HashSet::new());

        // The union (estimate ~5) should come before the wide triple (estimate ~1M)
        assert!(
            matches!(&reordered[0], Pattern::Union(_)),
            "Selective UNION should be placed before unselective triple, got: {:?}",
            reordered[0]
        );
    }

    #[test]
    fn test_pattern_shares_variables() {
        let pattern = Pattern::Triple(make_pattern(VarId(0), "name", VarId(1)));

        let mut bound = HashSet::new();
        assert!(!pattern_shares_variables(&pattern, &bound));

        bound.insert(VarId(0));
        assert!(pattern_shares_variables(&pattern, &bound));

        bound.clear();
        bound.insert(VarId(99));
        assert!(!pattern_shares_variables(&pattern, &bound));
    }

    #[test]
    fn test_estimate_branch_cardinality() {
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "name"),
            PropertyStatData {
                count: 1000,
                ndv_values: 500,
                ndv_subjects: 1000,
            },
        );

        let branch = vec![Pattern::Triple(make_pattern(VarId(0), "name", VarId(1)))];
        let est = estimate_branch_cardinality(&branch, Some(&stats));

        // Single triple: should be the triple's selectivity (count = 1000)
        assert!((est - 1000.0).abs() < f64::EPSILON);
    }

    /// A triple-free branch whose only sized member is a nested UNION knows its
    /// own cardinality, so the unknown-scan default must not be multiplied in
    /// on top of it — that is the chained-UNION shape whose 20M-row estimate
    /// pushed a 30-row union behind every real scan.
    #[test]
    fn triple_free_branch_with_a_nested_union_is_not_scaled_by_the_unknown_default() {
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "name"),
            PropertyStatData {
                count: 1000,
                ndv_values: 500,
                ndv_subjects: 1000,
            },
        );

        let branch = vec![Pattern::Union(vec![
            vec![Pattern::Triple(make_pattern(VarId(0), "name", VarId(1)))],
            vec![Pattern::Triple(make_pattern(VarId(0), "name", VarId(2)))],
        ])];
        let est = estimate_branch_cardinality(&branch, Some(&stats));

        assert!(
            est < DEFAULT_PROPERTY_SCAN_SELECTIVITY,
            "a sized branch must keep its own estimate ({est}), not be scaled by \
             the unknown-scan default"
        );
    }

    /// SERVICE is the one `Source` whose row count is a placement sentinel
    /// (`FULL_SCAN`, to sort remote calls last) rather than knowledge of the
    /// endpoint's cardinality. A triple-free SERVICE branch therefore knows
    /// nothing, and must keep the unknown-scan default — otherwise "unknown and
    /// expensive" would be read as "known to be big" and the branch could sort
    /// ahead of local work.
    #[test]
    fn triple_free_service_branch_keeps_the_unknown_scan_default() {
        let service = || {
            Pattern::Service(crate::ir::ServicePattern {
                silent: false,
                endpoint: crate::ir::ServiceEndpoint::Iri(Arc::from("http://example.org/sparql")),
                patterns: vec![Pattern::Triple(make_pattern(VarId(0), "name", VarId(1)))],
                source_body: None,
                source_prologue: None,
            })
        };

        let est = estimate_branch_cardinality(&[service()], None);
        assert!(
            est >= DEFAULT_PROPERTY_SCAN_SELECTIVITY * DEFAULT_SERVICE_ROW_COUNT,
            "a SERVICE-only branch must stay at the unknown-scan default \
             ({est}), so a remote call is not promoted ahead of local scans"
        );

        // The exclusion is specific to SERVICE: a branch that also holds a
        // genuinely sized member still escapes the default.
        let sized = vec![
            service(),
            Pattern::Values {
                vars: vec![VarId(5)],
                rows: vec![vec![crate::binding::Binding::sid(Sid::new(13, "a"))]],
            },
        ];
        assert!(
            estimate_branch_cardinality(&sized, None)
                < DEFAULT_PROPERTY_SCAN_SELECTIVITY * DEFAULT_SERVICE_ROW_COUNT,
            "a sized member alongside the SERVICE still sizes the branch"
        );
    }

    // =========================================================================
    // Compound pattern absorption tests
    // =========================================================================

    fn is_filter(p: &Pattern) -> bool {
        matches!(p, Pattern::Filter(_))
    }

    fn is_bind(p: &Pattern) -> bool {
        matches!(p, Pattern::Bind { .. })
    }

    fn is_deferred(p: &Pattern) -> bool {
        is_filter(p) || is_bind(p)
    }

    #[test]
    fn test_filter_pushed_into_union_when_all_branches_bind_var() {
        let s = VarId(0);
        let name = VarId(1);
        let age = VarId(2);

        let patterns = vec![
            Pattern::Triple(make_pattern(s, "name", name)),
            Pattern::Union(vec![
                vec![Pattern::Triple(make_pattern(s, "age", age))],
                vec![Pattern::Triple(make_pattern(s, "years", age))],
            ]),
            Pattern::Filter(Expression::gt(
                Expression::Var(age),
                Expression::Const(FlakeValue::Long(25)),
            )),
        ];
        let reordered = reorder_patterns(&patterns, None, &HashSet::new());

        assert_eq!(count_patterns(&reordered, is_filter), 0);
        assert_union_branches_contain(&reordered, is_filter, "should contain pushed-in filter");
    }

    #[test]
    fn test_filter_stays_after_union_when_not_all_branches_bind_var() {
        let s = VarId(0);
        let name = VarId(1);
        let age = VarId(2);
        let label = VarId(3);

        let patterns = vec![
            Pattern::Triple(make_pattern(s, "name", name)),
            Pattern::Union(vec![
                vec![Pattern::Triple(make_pattern(s, "age", age))],
                vec![Pattern::Triple(make_pattern(s, "label", label))],
            ]),
            Pattern::Filter(Expression::gt(
                Expression::Var(age),
                Expression::Const(FlakeValue::Long(25)),
            )),
        ];
        let reordered = reorder_patterns(&patterns, None, &HashSet::new());

        assert_eq!(
            count_patterns(&reordered, is_filter),
            1,
            "filter should stay at top level when not all branches bind the var"
        );
    }

    #[test]
    fn test_bind_and_filter_cascade_into_union() {
        let s = VarId(0);
        let age = VarId(1);
        let double = VarId(2);

        let patterns = vec![
            Pattern::Union(vec![
                vec![Pattern::Triple(make_pattern(s, "age", age))],
                vec![Pattern::Triple(make_pattern(s, "years", age))],
            ]),
            Pattern::Bind {
                var: double,
                expr: Expression::Call {
                    func: Function::Mul,
                    args: vec![Expression::Var(age), Expression::Const(FlakeValue::Long(2))],
                },
            },
            Pattern::Filter(Expression::gt(
                Expression::Var(double),
                Expression::Const(FlakeValue::Long(50)),
            )),
        ];
        let reordered = reorder_patterns(&patterns, None, &HashSet::new());

        assert_eq!(count_patterns(&reordered, is_deferred), 0);
        assert_union_branches_contain(&reordered, is_bind, "should contain pushed-in BIND");
        assert_union_branches_contain(&reordered, is_filter, "should contain pushed-in FILTER");
    }

    #[test]
    fn test_filter_pushed_into_graph() {
        let s = VarId(0);
        let age = VarId(1);

        let patterns = vec![
            Pattern::Graph {
                name: GraphName::Iri(Arc::from("http://example.org/g")),
                patterns: vec![Pattern::Triple(make_pattern(s, "age", age))],
            },
            Pattern::Filter(Expression::gt(
                Expression::Var(age),
                Expression::Const(FlakeValue::Long(25)),
            )),
        ];
        let reordered = reorder_patterns(&patterns, None, &HashSet::new());

        assert_eq!(count_patterns(&reordered, is_filter), 0);

        let graph = reordered
            .iter()
            .find(|p| matches!(p, Pattern::Graph { .. }))
            .expect("Graph should be in result");
        if let Pattern::Graph { patterns, .. } = graph {
            assert!(
                patterns.iter().any(is_filter),
                "Graph inner patterns should contain the filter"
            );
        }
    }

    #[test]
    fn test_filter_pushed_into_service() {
        use crate::ir::{ServiceEndpoint, ServicePattern};

        let s = VarId(0);
        let age = VarId(1);

        let patterns = vec![
            Pattern::Service(ServicePattern::new(
                false,
                ServiceEndpoint::Iri(Arc::from("fluree:ledger:mydb:main")),
                vec![Pattern::Triple(make_pattern(s, "age", age))],
            )),
            Pattern::Filter(Expression::gt(
                Expression::Var(age),
                Expression::Const(FlakeValue::Long(25)),
            )),
        ];
        let reordered = reorder_patterns(&patterns, None, &HashSet::new());

        assert_eq!(
            count_patterns(&reordered, is_filter),
            0,
            "filter should not remain at top level"
        );

        let service = reordered
            .iter()
            .find(|p| matches!(p, Pattern::Service(_)))
            .expect("Service should be in result");
        if let Pattern::Service(sp) = service {
            assert!(
                sp.patterns.iter().any(is_filter),
                "Service inner patterns should contain the filter"
            );
        }
    }

    #[test]
    fn a_filter_stays_beside_a_graph_when_either_side_may_bind_what_it_reads() {
        use crate::binding::Binding;

        let (s, name, k, tier) = (VarId(0), VarId(1), VarId(2), VarId(3));
        // Binds `?name` on every row and `?k` on some.
        let graph = || Pattern::Graph {
            name: GraphName::Iri(Arc::from("http://example.org/g")),
            patterns: vec![triple(s, "name", name), optional(s, "k", k)],
        };
        let union = || Pattern::Union(vec![vec![graph()], vec![graph()]]);
        let reads =
            |v| Pattern::Filter(Expression::call(Function::Bound, vec![Expression::Var(v)]));
        // `UNDEF` leaves the filter waiting for the block.
        let binds = |v| Pattern::Values {
            vars: vec![s, v],
            rows: vec![
                vec![
                    Binding::sid(Sid::new(100, "a")),
                    Binding::lit(FlakeValue::Long(1), Sid::new(2, "long")),
                ],
                vec![Binding::sid(Sid::new(100, "b")), Binding::Unbound],
            ],
        };
        for container in [graph(), union()] {
            for (outer, read, stays) in [
                (binds(k), k, true),
                // The block binds `?name` on every row: one value, both sides.
                (binds(name), name, false),
                // Nothing outside binds `?k`.
                (binds(tier), k, false),
            ] {
                let patterns = [outer, container.clone(), reads(read)];
                let reordered = reorder_patterns(&patterns, None, &HashSet::new());
                assert_eq!(
                    count_patterns(&reordered, is_filter),
                    usize::from(stays),
                    "{reordered:?}"
                );
            }
        }
    }

    #[test]
    fn graph_reading_patterns_stay_outside_a_preceding_graph_or_service() {
        use crate::ir::{ServiceEndpoint, ServicePattern};

        // Every pattern reads only variables the body binds, so each is
        // ready as soon as the container is placed and the nesting decision
        // is what keeps it outside.
        let (s, o, age) = (VarId(0), VarId(1), VarId(2));
        let reads_a_graph = [
            Pattern::NotExists(vec![Pattern::Triple(make_pattern(s, "knows", age))]),
            Pattern::Exists(vec![Pattern::Triple(make_pattern(s, "knows", age))]),
            Pattern::Minus(vec![Pattern::Triple(make_pattern(s, "knows", age))]),
            Pattern::Filter(Expression::Exists {
                patterns: vec![Pattern::Triple(make_pattern(s, "knows", age))],
                negated: true,
            }),
            Pattern::Filter(Expression::gt(
                Expression::call(
                    Function::Fulltext,
                    vec![
                        Expression::Var(age),
                        Expression::Const(FlakeValue::String("rust".into())),
                    ],
                ),
                Expression::Const(FlakeValue::Long(0)),
            )),
            Pattern::Bind {
                var: o,
                expr: Expression::call(Function::Labels, vec![Expression::Var(s)]),
            },
        ];
        let body = || vec![Pattern::Triple(make_pattern(s, "age", age))];
        let containers = [
            Pattern::Graph {
                name: GraphName::Iri(Arc::from("http://example.org/g")),
                patterns: body(),
            },
            Pattern::Service(ServicePattern::new(
                false,
                ServiceEndpoint::Iri(Arc::from("fluree:ledger:mydb:main")),
                body(),
            )),
        ];

        for container in &containers {
            for pattern in &reads_a_graph {
                let reordered =
                    reorder_patterns(&[container.clone(), pattern.clone()], None, &HashSet::new());
                assert_eq!(reordered.len(), 2, "{reordered:?}");
                let inner = match &reordered[0] {
                    Pattern::Graph { patterns, .. } => patterns,
                    Pattern::Service(sp) => &sp.patterns,
                    other => panic!("container should stay first: {other:?}"),
                };
                assert_eq!(inner.len(), 1, "nested into the container: {reordered:?}");
            }
        }
    }

    #[test]
    fn a_pattern_that_reads_the_graph_variable_stays_outside_its_block() {
        use crate::ir::{ServiceEndpoint, ServicePattern};

        let (s, age, g, out) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let reads_g = [
            Pattern::Filter(Expression::eq(
                Expression::Var(g),
                Expression::Const(FlakeValue::String("http://example.org/g".into())),
            )),
            Pattern::Bind {
                var: out,
                expr: Expression::call(Function::Str, vec![Expression::Var(g)]),
            },
            Pattern::Filter(Expression::call(Function::Bound, vec![Expression::Var(g)])),
        ];
        let body = || vec![Pattern::Triple(make_pattern(s, "age", age))];
        let containers = [
            Pattern::Graph {
                name: GraphName::Var(g),
                patterns: body(),
            },
            Pattern::Service(ServicePattern::new(false, ServiceEndpoint::Var(g), body())),
        ];
        for container in &containers {
            for pattern in &reads_g {
                let reordered =
                    reorder_patterns(&[container.clone(), pattern.clone()], None, &HashSet::new());
                assert_eq!(reordered.len(), 2, "{reordered:?}");
            }
            // A pattern that reads only the body's variables still nests.
            let plain = Pattern::Filter(Expression::gt(
                Expression::Var(age),
                Expression::Const(FlakeValue::Long(25)),
            ));
            let reordered = reorder_patterns(&[container.clone(), plain], None, &HashSet::new());
            assert_eq!(reordered.len(), 1, "{reordered:?}");
        }
    }

    #[test]
    fn test_multiple_filters_only_relevant_ones_pushed() {
        let s = VarId(0);
        let name = VarId(1);
        let age = VarId(2);

        let patterns = vec![
            Pattern::Triple(make_pattern(s, "name", name)),
            Pattern::Union(vec![
                vec![Pattern::Triple(make_pattern(s, "age", age))],
                vec![Pattern::Triple(make_pattern(s, "years", age))],
            ]),
            Pattern::Filter(Expression::gt(
                Expression::Var(age),
                Expression::Const(FlakeValue::Long(25)),
            )),
            Pattern::Filter(Expression::eq(
                Expression::Var(name),
                Expression::Const(FlakeValue::String("Alice".to_string())),
            )),
        ];
        let reordered = reorder_patterns(&patterns, None, &HashSet::new());

        // Name filter is ready before UNION (bound by triple) so stays top-level.
        // Age filter is pushed into UNION branches.
        assert_eq!(count_patterns(&reordered, is_filter), 1);
        assert_union_branches_contain(&reordered, is_filter, "should contain pushed-in age filter");
    }

    // --- seed-time WITH-producer vs disconnected class anchor ------------------

    fn type_anchor(subject: VarId, class: &str) -> Pattern {
        Pattern::Triple(TriplePattern::new(
            Ref::Var(subject),
            Ref::Sid(Sid::new(
                fluree_vocab::namespaces::RDF,
                fluree_vocab::predicates::RDF_TYPE,
            )),
            Term::Sid(Sid::new(100, class)),
        ))
    }

    fn with_producer(out: VarId) -> Pattern {
        use crate::ir::SubqueryPattern;
        Pattern::Subquery(SubqueryPattern::new(
            vec![out],
            vec![Pattern::Triple(make_pattern(out, "knows", VarId(99)))],
        ))
    }

    #[test]
    fn with_producer_seeds_before_disconnected_class_anchor() {
        // IC3 Stage 2 shape: WITH-subquery produces `friend`; `home rdf:type
        // Country` is a tiny (111) but disconnected class anchor. Without the
        // guard, Country seeds #0 and drives the chain backward (50s plan).
        let (friend, city, home) = (VarId(0), VarId(1), VarId(2));
        let mut stats = StatsView::default();
        stats.classes.insert(Sid::new(100, "Country"), 111);
        // Realistic shape: the location predicates are broad scans, the producer
        // body (`knows`) is comparatively small — so once the disconnected Country
        // anchor is dropped from the seed pool, the producer wins the seed.
        for (p, c) in [
            ("IS_PART_OF", 10_000),
            ("IS_LOCATED_IN", 10_000),
            ("knows", 50),
        ] {
            stats.properties.insert(
                Sid::new(100, p),
                PropertyStatData {
                    count: c,
                    ndv_values: c,
                    ndv_subjects: c,
                },
            );
        }

        let patterns = vec![
            type_anchor(home, "Country"),
            Pattern::Triple(make_pattern(city, "IS_PART_OF", home)),
            Pattern::Triple(make_pattern(friend, "IS_LOCATED_IN", city)), // consumes friend
            with_producer(friend),
        ];
        let ordered = reorder_patterns(&patterns, Some(&stats), &HashSet::new());

        let sub_pos = ordered
            .iter()
            .position(|p| matches!(p, Pattern::Subquery(_)))
            .expect("subquery present");
        let anchor_pos = ordered
            .iter()
            .position(|p| matches!(p, Pattern::Triple(tp) if tp.p.is_rdf_type()))
            .expect("rdf:type anchor present");
        assert!(
            sub_pos < anchor_pos,
            "WITH producer must seed before the disconnected class anchor: {ordered:?}"
        );
        assert!(
            !matches!(&ordered[0], Pattern::Triple(tp) if tp.p.is_rdf_type()),
            "class anchor must not seed the block: {ordered:?}"
        );
    }

    #[test]
    fn pure_class_anchor_seeds_without_producer() {
        // No WITH producer: `home rdf:type Country` is the genuine anchor and must
        // still seed (the guard must not penalize class anchors in general).
        let (home, city, p) = (VarId(0), VarId(1), VarId(2));
        let mut stats = StatsView::default();
        stats.classes.insert(Sid::new(100, "Country"), 111);

        let patterns = vec![
            type_anchor(home, "Country"),
            Pattern::Triple(make_pattern(city, "IS_PART_OF", home)),
            Pattern::Triple(make_pattern(p, "IS_LOCATED_IN", city)),
        ];
        let ordered = reorder_patterns(&patterns, Some(&stats), &HashSet::new());
        assert!(
            matches!(&ordered[0], Pattern::Triple(tp) if tp.p.is_rdf_type()),
            "with no producer the class anchor still seeds first: {ordered:?}"
        );
    }

    #[test]
    fn class_anchor_demoted_in_fallback_when_producer_continues() {
        // IC3 mid-block shape: a selective chain has already bound `cx`, so no
        // remaining source shares the bound set — the only forward continuation
        // is the WITH producer (connected via `friend`, an anchor var). A cheap
        // disconnected `home rdf:type Country` is also available. The producer
        // must win: the class anchor must not seed a reverse drive out of the
        // fall-back-to-all pool. (The seed-only demotion failed this.)
        let (friend, cx, mx, home) = (VarId(0), VarId(1), VarId(2), VarId(4));
        let mut stats = StatsView::default();
        stats.classes.insert(Sid::new(100, "Country"), 111);

        let patterns = vec![
            type_anchor(home, "Country"),
            with_producer(friend),
            Pattern::Triple(make_pattern(mx, "HAS_CREATOR", friend)), // consumer of friend
        ];
        let mut bound = HashSet::new();
        bound.insert(cx); // pretend the selective chain already bound `cx`
        let ordered = reorder_patterns(&patterns, Some(&stats), &bound);

        let sub_pos = ordered
            .iter()
            .position(|p| matches!(p, Pattern::Subquery(_)))
            .expect("subquery present");
        let anchor_pos = ordered
            .iter()
            .position(|p| matches!(p, Pattern::Triple(tp) if tp.p.is_rdf_type()))
            .expect("rdf:type anchor present");
        assert!(
            sub_pos < anchor_pos,
            "producer must beat the class anchor in the fall-back pool: {ordered:?}"
        );
    }

    #[test]
    fn annotation_sidecar_demoted_for_base_edge() {
        // RDF-star reified edge (IC5 shape): `?ann f:reifiesObject ?friend` is a
        // broad annotation sidecar; `?forum HAS_MEMBER ?friend` is the concrete
        // base edge. Both are object-bound on `friend`. The base edge must seed —
        // not the sidecar — even though the sidecar is written first (and would
        // otherwise win the orig-index tie).
        let (friend, forum, ann) = (VarId(0), VarId(1), VarId(2));
        let reifies_object = Pattern::Triple(TriplePattern::new(
            Ref::Var(ann),
            Ref::Sid(Sid::new(
                fluree_vocab::namespaces::FLUREE_DB,
                fluree_vocab::db::REIFIES_OBJECT,
            )),
            Term::Var(friend),
        ));
        let base_edge = Pattern::Triple(make_pattern(forum, "HAS_MEMBER", friend));
        let patterns = vec![reifies_object, base_edge];
        let mut bound = HashSet::new();
        bound.insert(friend);
        let ordered = reorder_patterns(&patterns, None, &bound);
        assert!(
            matches!(&ordered[0], Pattern::Triple(tp)
                if matches!(&tp.p, Ref::Sid(s) if s.name.as_ref() == "HAS_MEMBER")),
            "concrete base edge must seed before the f:reifiesObject sidecar: {ordered:?}"
        );
    }

    #[test]
    fn values_seed_beats_disconnected_class_anchor() {
        // A VALUES/UNWIND row set is a guaranteed producer with EXACT
        // cardinality; a disconnected `rdf:type <C>` class anchor whose
        // (fallback) estimate happens to undercut the VALUES row count must
        // not steal the seed — deferring the VALUES (the join keys!) to a
        // final filter turned a 21k-row UNWIND into a ~712s scan cliff.
        let (uri, s) = (VarId(0), VarId(1));
        let values = Pattern::Values {
            vars: vec![uri],
            rows: (0..2000)
                .map(|i| {
                    vec![crate::binding::Binding::lit(
                        FlakeValue::Long(i),
                        Sid::new(2, "long"),
                    )]
                })
                .collect(),
        };
        let lookup = Pattern::Triple(TriplePattern::new(
            Ref::Var(s),
            Ref::Sid(Sid::new(100, "value")),
            Term::Var(uri),
        ));
        // Stats-less class estimate = DEFAULT_BOUND_OBJECT_SELECTIVITY
        // (1000) < 2000 VALUES rows — the pre-fix seed winner.
        let class = Pattern::Triple(TriplePattern::new(
            Ref::Var(s),
            Ref::Iri(std::sync::Arc::from(fluree_vocab::rdf::TYPE)),
            Term::Sid(Sid::new(100, "Indexed")),
        ));
        let ordered = reorder_patterns(&[class, lookup, values], None, &HashSet::new());
        assert!(
            matches!(ordered[0], Pattern::Values { .. }),
            "the exact-cardinality VALUES must seed, not the class anchor: {ordered:?}"
        );
    }

    /// One-row VALUES over a variable an `OPTIONAL` introduces.
    fn optional_shadowed_values_group() -> (Pattern, Pattern, Pattern) {
        let (ev, a, b) = (VarId(0), VarId(1), VarId(2));
        let anchor = Pattern::Triple(make_pattern(ev, "entity1", a));
        let optional = Pattern::Optional(vec![Pattern::Triple(make_pattern(ev, "entity2", b))]);
        let values = Pattern::Values {
            vars: vec![b],
            rows: vec![vec![crate::binding::Binding::lit(
                FlakeValue::Long(1),
                Sid::new(2, "long"),
            )]],
        };
        (anchor, optional, values)
    }

    #[test]
    fn values_after_optional_is_not_hoisted_above_it() {
        // `?ev :entity1 ?a . OPTIONAL { ?ev :entity2 ?b } . VALUES ?b { … }`.
        // Seeding the VALUES rewrites `Join(LeftJoin(P, O), V)` as
        // `LeftJoin(Join(P, V), O)`: the left join then drops nothing and every
        // driving row exits carrying the seeded value — a binding the data
        // never had for it (#1690).
        let (anchor, optional, values) = optional_shadowed_values_group();
        let ordered = reorder_patterns(&[anchor, optional, values], None, &HashSet::new());

        let optional_at = ordered
            .iter()
            .position(|p| matches!(p, Pattern::Optional(_)))
            .expect("OPTIONAL survives the reorder");
        let values_at = ordered
            .iter()
            .position(|p| matches!(p, Pattern::Values { .. }))
            .expect("VALUES survives the reorder");
        assert!(
            values_at > optional_at,
            "VALUES over an OPTIONAL-introduced var must stay below it: {ordered:?}"
        );
    }

    #[test]
    fn values_before_optional_still_seeds() {
        // The barrier is positional: written FIRST, the same VALUES is the
        // correct seed and keeps it.
        let (anchor, optional, values) = optional_shadowed_values_group();
        let ordered = reorder_patterns(&[values, anchor, optional], None, &HashSet::new());
        assert!(
            matches!(ordered[0], Pattern::Values { .. }),
            "a VALUES written before the OPTIONAL still seeds: {ordered:?}"
        );
    }

    /// Index of the first pattern matching `pred`.
    fn position_of(ordered: &[Pattern], pred: impl Fn(&Pattern) -> bool) -> usize {
        ordered
            .iter()
            .position(pred)
            .unwrap_or_else(|| panic!("pattern survives the reorder: {ordered:?}"))
    }

    #[test]
    fn union_may_bind_does_not_suppress_the_optional_barrier() {
        // `?ev :entity1 ?a . { {?ev :entity2 ?b} UNION {?ev :other ?c} }
        //  OPTIONAL { ?ev :entity2 ?b } . VALUES ?b { … }`
        //
        // `Union::produced_vars` unions its branches, so reading it as
        // "already bound" recorded `?b` as required-bound and SUPPRESSED the
        // barrier for the sibling OPTIONAL that genuinely introduces it — the
        // fabricated binding was reachable one UNION away from the shape the
        // barrier was written for. `must_bind_vars` takes the branch
        // INTERSECTION, so `?b` is correctly not required-bound here.
        let (ev, a, b, c) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let anchor = Pattern::Triple(make_pattern(ev, "entity1", a));
        let union = Pattern::Union(vec![
            vec![Pattern::Triple(make_pattern(ev, "entity2", b))],
            vec![Pattern::Triple(make_pattern(ev, "other", c))],
        ]);
        let optional = Pattern::Optional(vec![Pattern::Triple(make_pattern(ev, "entity2", b))]);
        let values = Pattern::Values {
            vars: vec![b],
            rows: vec![vec![crate::binding::Binding::lit(
                FlakeValue::Long(1),
                Sid::new(2, "long"),
            )]],
        };

        let ordered = reorder_patterns(&[anchor, union, optional, values], None, &HashSet::new());
        let optional_at = position_of(&ordered, |p| matches!(p, Pattern::Optional(_)));
        let values_at = position_of(&ordered, |p| matches!(p, Pattern::Values { .. }));
        assert!(
            values_at > optional_at,
            "a UNION branch binding the var must not suppress the barrier: {ordered:?}"
        );
    }

    #[test]
    fn an_undef_column_does_not_suppress_the_optional_barrier() {
        // `?ev :entity1 ?a . VALUES (?ev ?b) { (1 UNDEF) (2 UNDEF) }
        //  OPTIONAL { ?ev :entity2 ?b } . VALUES ?b { … }`
        //
        // `Values::produced_vars` is its whole variable list, so a leading table
        // with an all-UNDEF `?b` column read as "?b is required-bound", the
        // barrier didn't fire for the OPTIONAL that genuinely introduces `?b`,
        // and the trailing VALUES went back to seed position — the #1690
        // fabrication, one UNDEF away from the shape the barrier was written
        // for. `must_bind_vars` counts only the columns with no `Unbound` cell,
        // so `?ev` stays required-bound and `?b` correctly does not.
        //
        // UNDEF is not a corner here: parameterized VALUES is the usage #1690
        // is filed over.
        //
        // Asserted on the PLAN, not the rows, for the same reason as
        // `union_may_bind_does_not_suppress_the_optional_barrier`: this shape's
        // ANSWER is also wrong for the independent, pre-existing reason filed as
        // #1713 (an OPTIONAL over a variable already present as `Unbound`
        // matches the triples and then doesn't write the binding), so pinning
        // rows would pin that defect's output.
        let (ev, a, b) = (VarId(0), VarId(1), VarId(2));
        let anchor = Pattern::Triple(make_pattern(ev, "entity1", a));
        let parameterized = Pattern::Values {
            vars: vec![ev, b],
            rows: (0..2)
                .map(|i| {
                    vec![
                        crate::binding::Binding::lit(FlakeValue::Long(i), Sid::new(2, "long")),
                        crate::binding::Binding::Unbound,
                    ]
                })
                .collect(),
        };
        let optional = Pattern::Optional(vec![Pattern::Triple(make_pattern(ev, "entity2", b))]);
        let values = Pattern::Values {
            vars: vec![b],
            rows: vec![vec![crate::binding::Binding::lit(
                FlakeValue::Long(1),
                Sid::new(2, "long"),
            )]],
        };

        let ordered = reorder_patterns(
            &[anchor, parameterized, optional, values],
            None,
            &HashSet::new(),
        );
        let optional_at = position_of(&ordered, |p| matches!(p, Pattern::Optional(_)));
        let values_at = position_of(
            &ordered,
            |p| matches!(p, Pattern::Values { vars, .. } if vars == &vec![b]),
        );
        assert!(
            values_at > optional_at,
            "an UNDEF column must not suppress the barrier: {ordered:?}"
        );
    }

    #[test]
    fn a_bound_values_column_still_seeds_past_an_optional() {
        // The over-fire direction for the arm above: the SAME leading table with
        // `?b` actually bound in every row really does make `?b` required-bound,
        // so the OPTIONAL only RESTRICTS it and the trailing VALUES keeps its
        // exact-cardinality seed. Excluding a column on the mere presence of the
        // variable — rather than on an `Unbound` cell — would cost that seed.
        let (ev, a, b) = (VarId(0), VarId(1), VarId(2));
        let anchor = Pattern::Triple(make_pattern(ev, "entity1", a));
        let bound_table = Pattern::Values {
            vars: vec![ev, b],
            rows: (0..2)
                .map(|i| {
                    vec![
                        crate::binding::Binding::lit(FlakeValue::Long(i), Sid::new(2, "long")),
                        crate::binding::Binding::lit(FlakeValue::Long(1), Sid::new(2, "long")),
                    ]
                })
                .collect(),
        };
        let optional = Pattern::Optional(vec![Pattern::Triple(make_pattern(ev, "entity2", b))]);
        let values = Pattern::Values {
            vars: vec![b],
            rows: vec![vec![crate::binding::Binding::lit(
                FlakeValue::Long(1),
                Sid::new(2, "long"),
            )]],
        };

        let ordered = reorder_patterns(
            &[anchor, bound_table, optional, values],
            None,
            &HashSet::new(),
        );
        let optional_at = position_of(&ordered, |p| matches!(p, Pattern::Optional(_)));
        let values_at = position_of(
            &ordered,
            |p| matches!(p, Pattern::Values { vars, .. } if vars == &vec![b]),
        );
        assert!(
            values_at < optional_at,
            "a fully-bound VALUES column must keep the trailing seed: {ordered:?}"
        );
    }

    #[test]
    fn pure_union_without_an_optional_keeps_the_values_seed() {
        // The other direction: with no left join anywhere, hoisting the VALUES
        // past a UNION is a plain commutative join reorder. Branch rows that
        // leave `?b` unbound still adopt the value either way, so this shape
        // must KEEP its exact-cardinality seed.
        let (ev, b, c) = (VarId(0), VarId(1), VarId(2));
        let union = Pattern::Union(vec![
            vec![Pattern::Triple(make_pattern(ev, "entity2", b))],
            vec![Pattern::Triple(make_pattern(ev, "other", c))],
        ]);
        let values = Pattern::Values {
            vars: vec![b],
            rows: vec![vec![crate::binding::Binding::lit(
                FlakeValue::Long(1),
                Sid::new(2, "long"),
            )]],
        };

        let ordered = reorder_patterns(&[union, values], None, &HashSet::new());
        assert!(
            matches!(ordered[0], Pattern::Values { .. }),
            "a UNION with no left join must not cost the VALUES its seed: {ordered:?}"
        );
    }

    #[test]
    fn optional_nested_in_a_preceding_graph_still_raises_the_barrier() {
        // `?ev :entity1 ?a . GRAPH <g> { ?ev :snap ?s . OPTIONAL { ?ev :entity2 ?b } }
        //  VALUES ?b { … }` — the left join is one container down, but it
        // introduces `?b` into the same solution pipeline, so hoisting the
        // VALUES fabricates exactly as it does for a top-level OPTIONAL.
        use crate::ir::GraphName;
        let (ev, a, s, b) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let anchor = Pattern::Triple(make_pattern(ev, "entity1", a));
        let graph = Pattern::Graph {
            name: GraphName::Iri(std::sync::Arc::from("http://example.org/g")),
            patterns: vec![
                Pattern::Triple(make_pattern(ev, "snap", s)),
                Pattern::Optional(vec![Pattern::Triple(make_pattern(ev, "entity2", b))]),
            ],
        };
        let values = Pattern::Values {
            vars: vec![b],
            rows: vec![vec![crate::binding::Binding::lit(
                FlakeValue::Long(1),
                Sid::new(2, "long"),
            )]],
        };

        let ordered = reorder_patterns(&[anchor, graph, values], None, &HashSet::new());
        let graph_at = position_of(&ordered, |p| matches!(p, Pattern::Graph { .. }));
        let values_at = position_of(&ordered, |p| matches!(p, Pattern::Values { .. }));
        assert!(
            values_at > graph_at,
            "an OPTIONAL nested in a preceding GRAPH must still raise the barrier: {ordered:?}"
        );
    }

    #[test]
    fn subquery_conditionally_bound_output_stays_below_the_subquery() {
        // A subquery whose SELECT list exposes a var its body binds only inside
        // an OPTIONAL is the same conditional-output shape, reached through the
        // subquery's outward schema — `Subquery::produced_vars` is the SELECT
        // list, so it reads as unconditionally bound without `must_bind_vars`.
        //
        // HONEST SCOPE: this does NOT go red if the barrier is removed. The
        // correlated-subquery deferral above already keeps the VALUES down for
        // this shape, so the route is unsound on paper but was never reachable
        // in practice. Kept as a regression pin on the ORDER for the may-bind
        // class — not as evidence the barrier is what holds it.
        let (ev, a, b) = (VarId(0), VarId(1), VarId(2));
        let anchor = Pattern::Triple(make_pattern(ev, "entity1", a));
        let subquery = Pattern::Subquery(SubqueryPattern::new(
            vec![ev, b],
            vec![
                Pattern::Triple(make_pattern(ev, "snap", a)),
                Pattern::Optional(vec![Pattern::Triple(make_pattern(ev, "entity2", b))]),
            ],
        ));
        let values = Pattern::Values {
            vars: vec![b],
            rows: vec![vec![crate::binding::Binding::lit(
                FlakeValue::Long(1),
                Sid::new(2, "long"),
            )]],
        };

        let ordered = reorder_patterns(&[anchor, subquery, values], None, &HashSet::new());
        let subquery_at = position_of(&ordered, |p| matches!(p, Pattern::Subquery(_)));
        let values_at = position_of(&ordered, |p| matches!(p, Pattern::Values { .. }));
        assert!(
            values_at > subquery_at,
            "a subquery exposing an OPTIONAL-bound var must raise the barrier: {ordered:?}"
        );
    }

    #[test]
    fn values_on_a_required_var_still_seeds_past_an_optional() {
        // The OPTIONAL only RESTRICTS `?ev` — a preceding triple already binds
        // it — so restricting it commutes across the left join and the seed is
        // kept. Without this carve-out every OPTIONAL mentioning the seed
        // variable would cost the exact-cardinality seed (the 21k-row UNWIND
        // cliff `values_seed_beats_disconnected_class_anchor` pins).
        let (ev, a, b) = (VarId(0), VarId(1), VarId(2));
        let anchor = Pattern::Triple(make_pattern(ev, "entity1", a));
        let optional = Pattern::Optional(vec![Pattern::Triple(make_pattern(ev, "entity2", b))]);
        let values = Pattern::Values {
            vars: vec![ev],
            rows: (0..3)
                .map(|i| {
                    vec![crate::binding::Binding::lit(
                        FlakeValue::Long(i),
                        Sid::new(2, "long"),
                    )]
                })
                .collect(),
        };
        let ordered = reorder_patterns(&[anchor, optional, values], None, &HashSet::new());
        assert!(
            matches!(ordered[0], Pattern::Values { .. }),
            "VALUES over a var the OPTIONAL only restricts must keep its seed: {ordered:?}"
        );
    }

    #[test]
    fn untyped_rel_chain_never_drives_reifies_predicate() {
        // Untyped relationship with a property read (`-[p]->` + `p.p`): the
        // base edge's predicate is a VAR, so `f:reifiesPredicate` joins the
        // chain via that var and stays in the connected pool after the base
        // is placed. Demoting the two sidecars there (the pre-fix behavior)
        // crowned reifiesPredicate — whose bound-object fan is
        // ~(sidecar / #relationship-types) per driving row: the KB `p.p`
        // OOM. With no non-chain alternative the sidecars stay rankable and
        // one of them must beat reifiesPredicate.
        let (s, o, cy, ann) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let fsid = |name| Ref::Sid(Sid::new(fluree_vocab::namespaces::FLUREE_DB, name));
        let base = Pattern::Triple(TriplePattern::new(Ref::Var(s), Ref::Var(cy), Term::Var(o)));
        let r_subj = Pattern::Triple(TriplePattern::new(
            Ref::Var(ann),
            fsid(fluree_vocab::db::REIFIES_SUBJECT),
            Term::Var(s),
        ));
        let r_pred = Pattern::Triple(TriplePattern::new(
            Ref::Var(ann),
            fsid(fluree_vocab::db::REIFIES_PREDICATE),
            Term::Var(cy),
        ));
        let r_obj = Pattern::Triple(TriplePattern::new(
            Ref::Var(ann),
            fsid(fluree_vocab::db::REIFIES_OBJECT),
            Term::Var(o),
        ));
        let patterns = vec![base, r_subj, r_pred, r_obj];
        let mut bound = HashSet::new();
        bound.insert(s); // the delegate's seeded child binds the subject
        let ordered = reorder_patterns(&patterns, None, &bound);

        let pos = |pred: &str| {
            ordered
                .iter()
                .position(|p| {
                    matches!(p, Pattern::Triple(tp)
                    if matches!(&tp.p, Ref::Sid(ps) if ps.name.as_ref() == pred))
                })
                .unwrap_or(usize::MAX)
        };
        let sidecar_first =
            pos(fluree_vocab::db::REIFIES_SUBJECT).min(pos(fluree_vocab::db::REIFIES_OBJECT));
        assert!(
            sidecar_first < pos(fluree_vocab::db::REIFIES_PREDICATE),
            "a bound-object sidecar must be placed before f:reifiesPredicate: {ordered:?}"
        );
    }

    #[test]
    fn object_pinned_wildcard_is_not_a_full_scan() {
        // `?s ?p <o>` / object bound by an earlier pattern: a reverse
        // (in-degree-bounded) probe, not a world scan. The FULL_SCAN score
        // poisoned downstream driving-set estimates (Cypher's untyped
        // `(a)-[r]->(n {value: …})` shape).
        let (s, p, o) = (VarId(0), VarId(1), VarId(2));
        let tp = TriplePattern::new(Ref::Var(s), Ref::Var(p), Term::Var(o));
        let unbound: HashSet<VarId> = HashSet::new();
        assert_eq!(estimate_triple_row_count(&tp, &unbound, None), FULL_SCAN);

        let mut o_bound: HashSet<VarId> = HashSet::new();
        o_bound.insert(o);
        assert_eq!(
            estimate_triple_row_count(&tp, &o_bound, None),
            DEFAULT_BOUND_OBJECT_SELECTIVITY
        );
    }

    #[test]
    fn full_reifies_chain_drives_base_edge_first() {
        // The REAL delegate path: the expanded edge-annotation chain (base edge +
        // three `f:reifies*` sidecars) reordered with the child's `friend` already
        // bound — exactly what `DefaultGraphSourceOperator` feeds to
        // `build_where_operators_seeded` -> `reorder_patterns`. The base
        // `HAS_MEMBER` edge must be placed before `f:reifiesObject`, otherwise the
        // plan scans the global annotation sidecar.
        let (friend, forum, ann) = (VarId(0), VarId(1), VarId(2));
        let sid = |name| Ref::Sid(Sid::new(fluree_vocab::namespaces::FLUREE_DB, name));
        let base_edge = Pattern::Triple(make_pattern(forum, "HAS_MEMBER", friend));
        let reifies_subject = Pattern::Triple(TriplePattern::new(
            Ref::Var(ann),
            sid(fluree_vocab::db::REIFIES_SUBJECT),
            Term::Var(forum),
        ));
        let reifies_predicate = Pattern::Triple(TriplePattern::new(
            Ref::Var(ann),
            sid(fluree_vocab::db::REIFIES_PREDICATE),
            Term::Sid(Sid::new(100, "HAS_MEMBER")),
        ));
        let reifies_object = Pattern::Triple(TriplePattern::new(
            Ref::Var(ann),
            sid(fluree_vocab::db::REIFIES_OBJECT),
            Term::Var(friend),
        ));
        // Emission order as produced by `expand_edge_annotation_patterns`.
        let patterns = vec![
            base_edge,
            reifies_subject,
            reifies_predicate,
            reifies_object,
        ];
        let mut bound = HashSet::new();
        bound.insert(friend); // the delegate's seeded child binds `friend`
        let ordered = reorder_patterns(&patterns, None, &bound);

        let pos = |pred: &str| {
            ordered
                .iter()
                .position(|p| {
                    matches!(p, Pattern::Triple(tp)
                    if matches!(&tp.p, Ref::Sid(s) if s.name.as_ref() == pred))
                })
                .unwrap_or(usize::MAX)
        };
        assert!(
            pos("HAS_MEMBER") < pos(fluree_vocab::db::REIFIES_OBJECT),
            "base edge must drive before the f:reifiesObject sidecar: {ordered:?}"
        );
    }

    #[test]
    fn bound_reifier_sidecars_stay_ahead_of_body_fanout() {
        // StarBench P11: `<< ?s :TREATS ?o >> :derives_from ?x` once the
        // chain's `f:reifiesPredicate` step has bound `?ann`. The two
        // remaining sidecars are one-row subject probes now, while the body
        // triple fans ~22 rows per reifier. Demoting the sidecars (pre-fix)
        // crowned the body triple, so every later probe ran once per fanned
        // row instead of once per reifier.
        use fluree_vocab::db::{REIFIES_OBJECT, REIFIES_SUBJECT};
        let (s, o, ann, x) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let fsid = |name| Ref::Sid(Sid::new(fluree_vocab::namespaces::FLUREE_DB, name));
        let base = Pattern::Triple(make_pattern(s, "TREATS", o));
        let r_subj = Pattern::Triple(TriplePattern::new(
            Ref::Var(ann),
            fsid(REIFIES_SUBJECT),
            Term::Var(s),
        ));
        let r_obj = Pattern::Triple(TriplePattern::new(
            Ref::Var(ann),
            fsid(REIFIES_OBJECT),
            Term::Var(o),
        ));
        let body = Pattern::Triple(make_pattern(ann, "derives_from", x));
        let mut stats = stats_with(&[
            ("TREATS", 100_000, 6_000),
            ("derives_from", 6_500_000, 300_000),
        ]);
        for name in [REIFIES_SUBJECT, REIFIES_OBJECT] {
            stats.properties.insert(
                Sid::new(fluree_vocab::namespaces::FLUREE_DB, name),
                PropertyStatData {
                    count: 300_000,
                    ndv_values: 30_000,
                    ndv_subjects: 300_000,
                },
            );
        }
        let patterns = vec![base, r_subj, r_obj, body];
        let mut bound = HashSet::new();
        bound.insert(ann);
        let ordered = reorder_patterns(&patterns, Some(&stats), &bound);

        let pos = |pred: &str| {
            ordered
                .iter()
                .position(|p| {
                    matches!(p, Pattern::Triple(tp)
                    if matches!(&tp.p, Ref::Sid(ps) if ps.name.as_ref() == pred))
                })
                .unwrap_or(usize::MAX)
        };
        let last_sidecar = pos(REIFIES_SUBJECT).max(pos(REIFIES_OBJECT));
        assert!(
            last_sidecar < pos("derives_from"),
            "bound-reifier sidecars must run before the fanning body triple: {ordered:?}"
        );
        assert!(
            last_sidecar < pos("TREATS"),
            "bound-reifier sidecars must run before the base edge: {ordered:?}"
        );
    }

    #[test]
    fn bound_reifier_sidecar_beats_partially_bound_wildcard_edge() {
        // StarBench P2: `<< ?s ?p ?o >> :derives_from ?x` once
        // `f:reifiesSubject` / `f:reifiesPredicate` have bound `?ann`, `?s`
        // and `?p`. `?ann f:reifiesObject ?o` is a one-row probe; the base
        // edge with only (s, p) bound fans out over the subject's objects,
        // each of which then needed its own reifiesObject check.
        use fluree_vocab::db::REIFIES_OBJECT;
        let (s, p, o, ann) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let base = Pattern::Triple(TriplePattern::new(Ref::Var(s), Ref::Var(p), Term::Var(o)));
        let r_obj = Pattern::Triple(TriplePattern::new(
            Ref::Var(ann),
            Ref::Sid(Sid::new(
                fluree_vocab::namespaces::FLUREE_DB,
                REIFIES_OBJECT,
            )),
            Term::Var(o),
        ));
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(fluree_vocab::namespaces::FLUREE_DB, REIFIES_OBJECT),
            PropertyStatData {
                count: 300_000,
                ndv_values: 30_000,
                ndv_subjects: 300_000,
            },
        );
        let patterns = vec![base, r_obj];
        let bound: HashSet<VarId> = [ann, s, p].into_iter().collect();
        let ordered = reorder_patterns(&patterns, Some(&stats), &bound);
        assert!(
            matches!(&ordered[0], Pattern::Triple(tp)
                if matches!(&tp.p, Ref::Sid(ps) if ps.name.as_ref() == REIFIES_OBJECT)),
            "bound-reifier f:reifiesObject probe must precede the (s, p)-bound wildcard edge: {ordered:?}"
        );
    }

    #[test]
    fn producer_then_consumer_order_not_regressed() {
        // IC9 shape: the WITH producer seeds, then its consumer (`HAS_CREATOR`,
        // which references `friend`) drains immediately after.
        let (friend, message) = (VarId(0), VarId(1));
        let patterns = vec![
            Pattern::Triple(make_pattern(message, "HAS_CREATOR", friend)),
            with_producer(friend),
        ];
        let ordered = reorder_patterns(&patterns, None, &HashSet::new());
        assert!(
            matches!(&ordered[0], Pattern::Subquery(_)),
            "producer seeds first: {ordered:?}"
        );
        assert!(
            matches!(&ordered[1], Pattern::Triple(tp)
                if matches!(&tp.p, Ref::Sid(s) if s.name.as_ref() == "HAS_CREATOR")),
            "consumer drains right after the producer: {ordered:?}"
        );
    }

    // --- F3 narrowing: shared GROUP BY key is a join key, not a pipeline output ---

    /// A grouped sub-SELECT: `SELECT <select> { <body> } GROUP BY <group_key>`.
    fn grouped_sq(select: Vec<VarId>, group_key: VarId, body: Vec<Pattern>) -> Pattern {
        Pattern::Subquery(
            crate::ir::SubqueryPattern::new(select, body).with_grouping(
                crate::ir::Grouping::assemble(vec![group_key], vec![], vec![], None)
                    .expect("valid grouping")
                    .unwrap(),
            ),
        )
    }

    #[test]
    fn bi8_shared_group_key_excluded_from_pipeline_outputs() {
        // BI-8 shape: preceding triples establish ?product, then a GROUP BY
        // ?product sub-SELECT (avg-price lookup keyed by ?product) selects
        // ?product + ?avgPrice. The shared group key ?product is a JOIN KEY, so
        // it must NOT be a pipeline output (only the new ?avgPrice would be, and
        // that is not body-produced here). Directly exercises the narrowing.
        let (product, offer, avg) = (VarId(0), VarId(1), VarId(2));
        let avg_sq = grouped_sq(
            vec![product, avg],
            product,
            vec![Pattern::Triple(make_pattern(offer, "product", product))],
        );
        let siblings = vec![
            type_anchor(product, "ProductType1"),
            Pattern::Triple(make_pattern(offer, "product", product)),
            avg_sq.clone(),
        ];
        let Pattern::Subquery(sq) = &avg_sq else {
            unreachable!()
        };
        let outputs = subquery_pipeline_output_vars(sq, &siblings, 2);
        assert!(
            !outputs.contains(&product),
            "shared GROUP BY key must not be a pipeline output: {outputs:?}"
        );
    }

    #[test]
    fn bi8_group_key_scan_not_deferred_behind_subquery() {
        // End-to-end: the ?product-establishing scan must NOT be deferred behind
        // the GROUP BY ?product subquery (the regression forced the subquery to
        // seed and drove the offer scan as its per-?product consumer).
        let (product, offer, avg) = (VarId(0), VarId(1), VarId(2));
        let patterns = vec![
            type_anchor(product, "ProductType1"),
            Pattern::Triple(make_pattern(offer, "product", product)),
            grouped_sq(
                vec![product, avg],
                product,
                vec![Pattern::Triple(make_pattern(offer, "product", product))],
            ),
        ];
        let ordered = reorder_patterns(&patterns, None, &HashSet::new());
        let sub_pos = ordered
            .iter()
            .position(|p| matches!(p, Pattern::Subquery(_)))
            .expect("subquery present");
        let type_pos = ordered
            .iter()
            .position(|p| matches!(p, Pattern::Triple(tp) if tp.p.is_rdf_type()))
            .expect("type anchor present");
        assert!(
            type_pos < sub_pos,
            "the ?product scan must lead, not defer behind the lookup subquery: {ordered:?}"
        );
        assert!(
            !matches!(&ordered[0], Pattern::Subquery(_)),
            "the grouped lookup subquery must not be forced to seed: {ordered:?}"
        );
    }

    #[test]
    fn cypher_with_producer_output_still_defers_consumer() {
        // Companion guard: a real Cypher WITH producer (no GROUP BY) keeps its
        // output as a pipeline var, so the consumer still defers. Producer-first
        // input order (as the lowered WITH yields).
        let (friend, message) = (VarId(0), VarId(1));
        let producer = with_producer(friend); // SELECT ?friend { ?friend knows 99 }
        let siblings = vec![
            producer.clone(),
            Pattern::Triple(make_pattern(message, "HAS_CREATOR", friend)),
        ];
        let Pattern::Subquery(sq) = &producer else {
            unreachable!()
        };
        assert!(
            subquery_pipeline_output_vars(sq, &siblings, 0).contains(&friend),
            "ungrouped WITH producer's output stays a pipeline output (IC3/IC9 win)"
        );
        let ordered = reorder_patterns(&siblings, None, &HashSet::new());
        assert!(
            matches!(&ordered[0], Pattern::Subquery(_)),
            "producer still seeds before its consumer: {ordered:?}"
        );
    }

    #[test]
    fn sibling_group_by_subqueries_are_peer_sources() {
        // BI-8 outer shape: two sub-SELECTs both GROUP BY ?vendor, joined on it.
        // Neither produces ?vendor as a pipeline output for the other (it is the
        // shared join key), so neither is deferred as the other's consumer.
        let (vendor, a_out, b_out, offer) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let sub_a = grouped_sq(
            vec![vendor, a_out],
            vendor,
            vec![Pattern::Triple(make_pattern(offer, "vendor", vendor))],
        );
        let sub_b = grouped_sq(
            vec![vendor, b_out],
            vendor,
            vec![Pattern::Triple(make_pattern(offer, "vendor", vendor))],
        );
        let siblings = vec![sub_a.clone(), sub_b.clone()];
        for (idx, sub) in [(0usize, &sub_a), (1usize, &sub_b)] {
            let Pattern::Subquery(sq) = sub else {
                unreachable!()
            };
            assert!(
                !subquery_pipeline_output_vars(sq, &siblings, idx).contains(&vendor),
                "shared GROUP BY ?vendor is a join key between peers, not a pipeline output"
            );
        }
    }

    /// Position of the first triple whose predicate name is `name`.
    fn triple_pos(ordered: &[Pattern], name: &str) -> usize {
        ordered
            .iter()
            .position(|p| {
                matches!(p, Pattern::Triple(tp)
                    if matches!(&tp.p, Ref::Sid(s) if s.name.as_ref() == name))
            })
            .unwrap_or_else(|| panic!("predicate {name} present in {ordered:?}"))
    }

    #[test]
    fn demotion_is_class_anchor_specific_property_anchor_survives() {
        // Companion to `class_anchor_demoted_in_fallback_when_producer_continues`:
        // the SAME pipeline shape, but the disconnected anchor is a SELECTIVE
        // property-value anchor (`?home id <x>`), not an rdf:type class anchor.
        // Demotion targets only class anchors, so the property anchor stays in
        // the pool and — being more selective than the producer — seeds first.
        // (If demotion over-reached to property anchors, the producer would win,
        // exactly as it does for a class anchor.)
        let (friend, home, mx) = (VarId(0), VarId(2), VarId(3));
        let patterns = vec![
            value_anchor(home),
            with_producer(friend),
            Pattern::Triple(make_pattern(mx, "HAS_CREATOR", friend)), // consumer of friend
        ];
        let ordered = reorder_patterns(&patterns, None, &HashSet::new());
        assert!(
            matches!(&ordered[0], Pattern::Triple(tp) if !tp.p.is_rdf_type()),
            "selective property-value anchor is not demoted and seeds first: {ordered:?}"
        );
        assert!(
            ordered
                .iter()
                .position(|p| matches!(p, Pattern::Subquery(_)))
                .expect("producer present")
                > 0,
            "producer does not seed ahead of the surviving property anchor: {ordered:?}"
        );
    }

    #[test]
    fn hash_scan_tiebreak_only_breaks_equal_cardinality_seeds() {
        // Two seed candidates A (`?x pa ?y`) and B (`?z pb ?w`) plus a large
        // downstream predicate `?m big ?y` whose object A binds. The hash-scan
        // tie-break is subordinate to cardinality, so it must decide ONLY when A
        // and B tie.
        let (x, y, z, w, m) = (VarId(0), VarId(1), VarId(2), VarId(3), VarId(4));
        let stat = |c: u64| PropertyStatData {
            count: c,
            ndv_values: c,
            ndv_subjects: c,
        };

        // Equal cardinality (100 vs 100): the unlocked-object-hash-scan tie-break
        // prefers A, which keeps the 1M-row `big` predicate hash-able.
        let mut tied = StatsView::default();
        tied.properties.insert(Sid::new(100, "pa"), stat(100));
        tied.properties.insert(Sid::new(100, "pb"), stat(100));
        tied.properties
            .insert(Sid::new(100, "big"), stat(1_000_000));
        let patterns = vec![
            Pattern::Triple(make_pattern(x, "pa", y)),
            Pattern::Triple(make_pattern(z, "pb", w)),
            Pattern::Triple(make_pattern(m, "big", y)),
        ];
        let ordered = reorder_patterns(&patterns, Some(&tied), &HashSet::new());
        assert!(
            triple_pos(&ordered, "pa") < triple_pos(&ordered, "pb"),
            "equal cardinality: A unlocks the big hash scan and seeds before B: {ordered:?}"
        );

        // Break the tie on cardinality (B = 50 < A = 100): cardinality is primary,
        // so B wins and the hash-scan tie-break is never consulted.
        let mut skewed = StatsView::default();
        skewed.properties.insert(Sid::new(100, "pa"), stat(100));
        skewed.properties.insert(Sid::new(100, "pb"), stat(50));
        skewed
            .properties
            .insert(Sid::new(100, "big"), stat(1_000_000));
        let patterns = vec![
            Pattern::Triple(make_pattern(x, "pa", y)),
            Pattern::Triple(make_pattern(z, "pb", w)),
            Pattern::Triple(make_pattern(m, "big", y)),
        ];
        let ordered = reorder_patterns(&patterns, Some(&skewed), &HashSet::new());
        assert!(
            triple_pos(&ordered, "pb") < triple_pos(&ordered, "pa"),
            "strictly-more-selective B wins; the unlock tie-break does not override cardinality: {ordered:?}"
        );
    }

    // --- which subquery shapes feed the operator cost model -------------------
    //
    // `subquery_output_estimate_is_bounded` gates `SubqueryOperator::estimated_rows`
    // (which seeds the downstream hash-join driving estimate). Only reliably
    // bounded shapes may return `Some`; an arbitrary subquery keeps the
    // conservative `None` so its body-cardinality guess cannot perturb hash-join
    // decisions for unrelated queries.

    use crate::ir::{AggregateFn, AggregateSpec};

    /// A `?s <p> <const>` triple — a constant-object anchor (not `rdf:type`).
    fn value_anchor(subject: VarId) -> Pattern {
        Pattern::Triple(TriplePattern::new(
            Ref::Var(subject),
            Ref::Sid(Sid::new(100, "id")),
            Term::Sid(Sid::new(100, "x")),
        ))
    }

    fn count_all_grouping(group_by: Vec<VarId>, out: VarId) -> Grouping {
        Grouping::assemble(
            group_by,
            vec![AggregateSpec {
                function: AggregateFn::CountAll,
                output_var: out,
            }],
            vec![],
            None,
        )
        .expect("valid grouping")
        .expect("aggregate present")
    }

    #[test]
    fn scalar_aggregate_subquery_is_bounded() {
        // Implicit GROUP BY → exactly one row.
        let sq = SubqueryPattern::new(vec![VarId(0)], vec![value_anchor(VarId(1))])
            .with_grouping(count_all_grouping(vec![], VarId(0)));
        assert!(subquery_output_estimate_is_bounded(&sq));
    }

    #[test]
    fn anchored_distinct_producer_is_bounded() {
        // `WITH DISTINCT ?x` over an anchored body — the intended hash-join seed.
        let sq = SubqueryPattern::new(vec![VarId(0)], vec![value_anchor(VarId(0))]).with_distinct();
        assert!(subquery_output_estimate_is_bounded(&sq));
    }

    /// A plain `?x knows ?y` body — no anchor, multiplies rows.
    fn unanchored_body() -> Vec<Pattern> {
        vec![Pattern::Triple(make_pattern(VarId(0), "knows", VarId(1)))]
    }

    #[test]
    fn limited_subquery_is_bounded() {
        // An explicit LIMIT is a hard cap regardless of shape.
        let sq = SubqueryPattern::new(vec![VarId(0)], unanchored_body()).with_limit(5);
        assert!(subquery_output_estimate_is_bounded(&sq));
    }

    #[test]
    fn plain_row_per_solution_subquery_is_unbounded() {
        // Non-DISTINCT, no grouping, no limit: body cardinality only → keep None.
        let sq = SubqueryPattern::new(vec![VarId(0)], unanchored_body());
        assert!(!subquery_output_estimate_is_bounded(&sq));
    }

    #[test]
    fn explicit_group_by_subquery_is_unbounded() {
        // Distinct-key count is unknown → not safe to feed the cost model.
        let sq = SubqueryPattern::new(vec![VarId(0)], unanchored_body())
            .with_grouping(count_all_grouping(vec![VarId(0)], VarId(2)));
        assert!(!subquery_output_estimate_is_bounded(&sq));
    }

    #[test]
    fn distinct_without_anchor_is_unbounded() {
        // DISTINCT single-var but no constant anchor in the body: the 500-row
        // producer estimate does not apply, so it is not a trustworthy seed.
        let sq = SubqueryPattern::new(vec![VarId(0)], unanchored_body()).with_distinct();
        assert!(!subquery_output_estimate_is_bounded(&sq));
    }

    /// S7's shape: a link scan whose term a filter pins to a rare inner
    /// predicate drives the join once the stats count that predicate's live
    /// links; ranked at every link, it loses to a smaller scan.
    #[test]
    fn a_pinned_link_scan_is_ranked_by_its_inner_predicates_links() {
        let (source, ty, ann, term) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let reifies = fluree_db_core::rdf_reifies_sid().clone();
        let part_of = Sid::new(100, "PART_OF");
        let patterns = vec![
            triple(source, "type", ty),
            triple(ann, "derives_from", source),
            Pattern::Triple(TriplePattern::new(
                Ref::Var(ann),
                Ref::Sid(reifies.clone()),
                Term::Var(term),
            )),
            Pattern::Filter(Expression::Call {
                func: Function::SameTerm,
                args: vec![
                    Expression::Call {
                        func: Function::TriplePredicate,
                        args: vec![Expression::Var(term)],
                    },
                    Expression::Const(FlakeValue::Ref(part_of.clone())),
                ],
            }),
        ];
        let mut stats = stats_with(&[("type", 600_000, 100), ("derives_from", 3_000_000, 1_000)]);
        stats.properties.insert(
            reifies.clone(),
            PropertyStatData {
                count: 2_000_000,
                ndv_values: 2_000_000,
                ndv_subjects: 2_000_000,
            },
        );
        let first =
            |stats: &StatsView| match &reorder_patterns(&patterns, Some(stats), &HashSet::new())[0]
            {
                Pattern::Triple(tp) => tp.p.clone(),
                other => panic!("{other:?}"),
            };
        assert_eq!(first(&stats), Ref::Sid(Sid::new(100, "type")));

        stats.links = Some(HashMap::from([(part_of.clone(), 120_000)]));
        assert_eq!(first(&stats), Ref::Sid(reifies));
        let pins = link_pins(&patterns);
        assert_eq!(
            estimate_in_group(&patterns[2], &pins, &HashSet::new(), Some(&stats)).row_count(),
            120_000.0
        );
        // Once the reifier is bound the scan is a probe, pinned or not.
        assert!(
            estimate_in_group(&patterns[2], &pins, &HashSet::from([ann]), Some(&stats)).row_count()
                < 10.0
        );
    }
}
