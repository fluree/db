//! Query rewrite pass: geof:distance patterns → Pattern::GeoSearch
//!
//! Detects: Triple(?s, pred, ?loc) → Bind(?dist = geof:distance(?loc, WKT)) → Filter(?dist < radius)
//! Emits: Pattern::GeoSearch with index acceleration
//!
//! This optimization runs for both SPARQL and JSON-LD queries, enabling `geof:distance`
//! patterns to use the accelerated GeoPoint binary index path.

use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
use crate::ir::triple::{Ref, Term, TriplePattern};
use crate::ir::{
    Expression, FlakeValue, Function, GeoSearchCenter, GeoSearchPattern, GraphName, Pattern,
};
use crate::var_registry::VarId;
use fluree_db_core::geo::try_extract_point;
use fluree_db_core::Sid;
use std::collections::HashMap;

/// Rewrite geof:distance patterns to GeoSearch
///
/// Scans patterns for the SPARQL geo pattern:
/// - Triple(?place, pred, ?loc)
/// - Bind(?dist = geof:distance(?loc, WKT))
/// - Filter(?dist < radius)
///
/// And rewrites to Pattern::GeoSearch for index acceleration.
///
/// # Arguments
///
/// * `patterns` - The pattern list to rewrite
/// * `encode_iri` - Callback to encode IRI strings to Sids
pub fn rewrite_geo_patterns<F>(patterns: Vec<Pattern>, encode_iri: &F) -> Vec<Pattern>
where
    F: Fn(&str) -> Option<Sid>,
{
    rewrite_recursive(patterns, encode_iri, &|_| true, None, &mut Found::default())
}

/// [`rewrite_geo_patterns`] in each scope `index_covers` — the binary index
/// the GeoSearch operator reads there covers that scope's `t` — and the
/// patterns as written in any other, stamping the `geo_search` routing site
/// either way when the query has a shape to rewrite. `index_covers` is asked
/// for the query's own scope (`None`) and for each `GRAPH` block, whose graph
/// can be read at another `t`, through an index of its own or none.
pub fn rewrite_geo_patterns_if_indexed<F>(
    patterns: Vec<Pattern>,
    encode_iri: &F,
    index_covers: &dyn Fn(Option<&GraphName>) -> bool,
) -> Vec<Pattern>
where
    F: Fn(&str) -> Option<Sid>,
{
    let mut found = Found::default();
    let patterns = rewrite_recursive(patterns, encode_iri, index_covers, None, &mut found);
    if found.shape {
        let outcome = if found.rewritten {
            FastPathOutcome::Proceed
        } else {
            FastPathOutcome::Fallback(FastPathFallback::GateDeclined)
        };
        stamp_fast_path("geo_search", outcome);
    }
    patterns
}

/// What a rewrite met: a shape it handles, and one it rewrote.
#[derive(Default)]
struct Found {
    shape: bool,
    rewritten: bool,
}

fn rewrite_recursive<F>(
    patterns: Vec<Pattern>,
    encode_iri: &F,
    index_covers: &dyn Fn(Option<&GraphName>) -> bool,
    scope: Option<&GraphName>,
    found: &mut Found,
) -> Vec<Pattern>
where
    F: Fn(&str) -> Option<Sid>,
{
    // 1. Recurse into nested scopes first.
    //
    // Service and Subquery are intentionally not rewritten: the geo rewrite
    // produces `Pattern::GeoSearch`, which depends on the local binary
    // GeoPoint index. A Service block targets a remote endpoint (no such
    // index), and a Subquery is its own scope that the parent should not
    // mutate in place.
    let patterns: Vec<Pattern> = patterns
        .into_iter()
        .map(|p| match p {
            Pattern::Service(_) | Pattern::Subquery(_) => p,
            Pattern::Graph { name, patterns } => {
                let patterns =
                    rewrite_recursive(patterns, encode_iri, index_covers, Some(&name), found);
                Pattern::Graph { name, patterns }
            }
            other => other.map_subpatterns(&mut |xs| {
                rewrite_recursive(xs, encode_iri, index_covers, scope, found)
            }),
        })
        .collect();

    // 2. Find candidates within THIS scope
    let candidates = find_geo_candidates(&patterns, encode_iri);

    // 3. Apply rewrites
    if candidates.is_empty() {
        return patterns;
    }
    found.shape = true;
    if !index_covers(scope) {
        return patterns;
    }
    found.rewritten = true;
    apply_rewrites(patterns, candidates)
}

/// A candidate for geo rewrite
struct GeoCandidate {
    triple_idx: usize,
    bind_idx: usize,
    filter_idx: usize,
    predicate: Sid,
    subject_var: VarId,
    distance_var: VarId,
    location_var: VarId,
    center: GeoSearchCenter,
    radius_meters: f64,
}

fn find_geo_candidates<F>(patterns: &[Pattern], encode_iri: &F) -> Vec<GeoCandidate>
where
    F: Fn(&str) -> Option<Sid>,
{
    let mut candidates = Vec::new();

    // 1. Build map: object_var -> (idx, TriplePattern)
    let mut obj_var_to_triple: HashMap<VarId, (usize, &TriplePattern)> = HashMap::new();
    for (idx, p) in patterns.iter().enumerate() {
        if let Pattern::Triple(tp) = p {
            if let Term::Var(obj_var) = &tp.o {
                obj_var_to_triple.insert(*obj_var, (idx, tp));
            }
        }
    }

    // 2. Scan for Bind patterns with geof:distance
    for (bind_idx, p) in patterns.iter().enumerate() {
        if let Pattern::Bind {
            var: dist_var,
            expr,
        } = p
        {
            if let Some((loc_var, center)) = extract_distance_call(expr) {
                // 3. Check if loc_var traces to a Triple
                if let Some((triple_idx, tp)) = obj_var_to_triple.get(&loc_var) {
                    // 4. Extract predicate Sid
                    let predicate = match &tp.p {
                        Ref::Sid(sid) => Some(sid.clone()),
                        Ref::Iri(iri) => encode_iri(iri),
                        Ref::Var(_) => None, // Can't rewrite variable predicate
                    };

                    if let Some(predicate) = predicate {
                        // 5. Extract subject var
                        let subject_var = match &tp.s {
                            Ref::Var(v) => Some(*v),
                            _ => None, // Need variable subject for GeoSearch
                        };

                        if let Some(subject_var) = subject_var {
                            // 6. Find matching Filter
                            for (filter_idx, fp) in patterns.iter().enumerate() {
                                if let Pattern::Filter(filter_expr) = fp {
                                    if let Some(radius) =
                                        extract_lt_comparison(filter_expr, *dist_var)
                                    {
                                        // 7. GeoSearch binds the point itself, so
                                        // the triple goes. A point another pattern
                                        // also joins on stays with the triple: the
                                        // two would bind it in different encodings.
                                        if !is_var_used_elsewhere(
                                            patterns,
                                            loc_var,
                                            *triple_idx,
                                            bind_idx,
                                            filter_idx,
                                        ) {
                                            candidates.push(GeoCandidate {
                                                triple_idx: *triple_idx,
                                                bind_idx,
                                                filter_idx,
                                                predicate,
                                                subject_var,
                                                distance_var: *dist_var,
                                                location_var: loc_var,
                                                center,
                                                radius_meters: radius,
                                            });
                                        }
                                        break; // One filter per candidate
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    candidates
}

/// Extract geof:distance call parameters
///
/// Matches: FunctionCall { name: GeofDistance, args: [Var(loc), Const(wkt)] }
/// Returns: (loc_var, GeoSearchCenter::Const { lat, lng })
fn extract_distance_call(expr: &Expression) -> Option<(VarId, GeoSearchCenter)> {
    if let Expression::Call { func, args } = expr {
        // Match GeofDistance function
        if !matches!(func, Function::GeofDistance) {
            return None;
        }

        // Need exactly 2 args
        if args.len() != 2 {
            return None;
        }

        // First arg must be a variable (the location)
        let loc_var = match &args[0] {
            Expression::Var(v) => *v,
            _ => return None,
        };

        // Second arg must be a constant point: a WKT string, or the
        // GeoPoint a typed `geo:wktLiteral` POINT constant lowers to
        let (lat, lng) = match &args[1] {
            Expression::Const(FlakeValue::String(wkt)) => try_extract_point(wkt)?,
            Expression::Const(FlakeValue::GeoPoint(bits)) => (bits.lat(), bits.lng()),
            _ => return None,
        };

        Some((loc_var, GeoSearchCenter::Const { lat, lng }))
    } else {
        None
    }
}

/// Extract less-than comparison with a variable
///
/// Matches:
/// - Compare { op: Lt/Le, left: Var(target), right: Const(num) }
/// - Compare { op: Gt/Ge, left: Const(num), right: Var(target) }
///
/// Returns: radius in meters (must be non-negative)
fn extract_lt_comparison(expr: &Expression, target_var: VarId) -> Option<f64> {
    if let Expression::Call { func, args } = expr {
        if args.len() != 2 {
            return None;
        }
        match func {
            Function::Lt | Function::Le => {
                // ?dist < 5000 or ?dist <= 5000
                if matches!(&args[0], Expression::Var(v) if *v == target_var) {
                    return extract_numeric_const(&args[1]).filter(|&r| r >= 0.0);
                }
            }
            Function::Gt | Function::Ge => {
                // 5000 > ?dist or 5000 >= ?dist
                if matches!(&args[1], Expression::Var(v) if *v == target_var) {
                    return extract_numeric_const(&args[0]).filter(|&r| r >= 0.0);
                }
            }
            _ => {}
        }
    }
    None
}

/// Extract numeric constant from a Expression
fn extract_numeric_const(expr: &Expression) -> Option<f64> {
    match expr {
        Expression::Const(FlakeValue::Long(n)) => Some(*n as f64),
        Expression::Const(FlakeValue::Double(n)) => Some(*n),
        _ => None,
    }
}

/// Check if a variable is used elsewhere in patterns
///
/// Returns true if the variable appears in any pattern except the ones being rewritten
fn is_var_used_elsewhere(
    patterns: &[Pattern],
    var: VarId,
    skip_triple: usize,
    skip_bind: usize,
    skip_filter: usize,
) -> bool {
    patterns
        .iter()
        .enumerate()
        .filter(|(idx, _)| *idx != skip_triple && *idx != skip_bind && *idx != skip_filter)
        .any(|(_, p)| p.referenced_vars().contains(&var))
}

/// Apply rewrites to the pattern list
fn apply_rewrites(patterns: Vec<Pattern>, mut candidates: Vec<GeoCandidate>) -> Vec<Pattern> {
    // Sort by index descending so we can remove from the back first
    candidates.sort_by(|a, b| {
        let max_a = a.triple_idx.max(a.bind_idx).max(a.filter_idx);
        let max_b = b.triple_idx.max(b.bind_idx).max(b.filter_idx);
        max_b.cmp(&max_a)
    });

    let mut result = patterns;

    for candidate in candidates {
        // Collect indices to remove (in descending order)
        let mut to_remove = vec![
            candidate.filter_idx,
            candidate.bind_idx,
            candidate.triple_idx,
        ];
        to_remove.sort_by(|a, b| b.cmp(a)); // Descending

        // Remove patterns
        for idx in &to_remove {
            result.remove(*idx);
        }

        // Build GeoSearch pattern
        let geo_search = Pattern::GeoSearch(
            GeoSearchPattern::new(
                candidate.predicate.clone(),
                candidate.center,
                candidate.radius_meters,
                candidate.subject_var,
            )
            .with_distance_var(candidate.distance_var)
            .with_location_var(candidate.location_var),
        );

        // Insert where the triple was, less the patterns removed before it
        let removed_before = to_remove
            .iter()
            .filter(|&&idx| idx < candidate.triple_idx)
            .count();
        let insert_pos = candidate.triple_idx - removed_before;

        result.insert(insert_pos, geo_search);
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::var_registry::VarRegistry;

    fn mock_encoder(iri: &str) -> Option<Sid> {
        match iri {
            "http://example.org/location" => Some(Sid::new(1, "location")),
            "http://example.org/name" => Some(Sid::new(2, "name")),
            _ => None,
        }
    }

    #[test]
    fn test_extract_distance_call() {
        let mut vars = VarRegistry::new();
        let loc_var = vars.get_or_insert("?loc");

        // geof:distance(?loc, "POINT(2.35 48.86)")
        let expr = Expression::Call {
            func: Function::GeofDistance,
            args: vec![
                Expression::Var(loc_var),
                Expression::Const(FlakeValue::String("POINT(2.35 48.86)".to_string())),
            ],
        };

        let result = extract_distance_call(&expr);
        assert!(result.is_some());
        let (v, center) = result.unwrap();
        assert_eq!(v, loc_var);
        match center {
            GeoSearchCenter::Const { lat, lng } => {
                assert!((lat - 48.86).abs() < 0.001);
                assert!((lng - 2.35).abs() < 0.001);
            }
            _ => panic!("Expected Const center"),
        }
    }

    #[test]
    fn test_extract_lt_comparison() {
        let mut vars = VarRegistry::new();
        let dist_var = vars.get_or_insert("?dist");
        let other_var = vars.get_or_insert("?other");

        // ?dist < 1000
        let expr = Expression::lt(
            Expression::Var(dist_var),
            Expression::Const(FlakeValue::Long(1000)),
        );
        assert_eq!(extract_lt_comparison(&expr, dist_var), Some(1000.0));
        assert_eq!(extract_lt_comparison(&expr, other_var), None);

        // ?dist <= 500.5
        let expr2 = Expression::le(
            Expression::Var(dist_var),
            Expression::Const(FlakeValue::Double(500.5)),
        );
        assert_eq!(extract_lt_comparison(&expr2, dist_var), Some(500.5));

        // 2000 > ?dist
        let expr3 = Expression::gt(
            Expression::Const(FlakeValue::Long(2000)),
            Expression::Var(dist_var),
        );
        assert_eq!(extract_lt_comparison(&expr3, dist_var), Some(2000.0));

        // Negative radius should fail
        let expr4 = Expression::lt(
            Expression::Var(dist_var),
            Expression::Const(FlakeValue::Long(-100)),
        );
        assert_eq!(extract_lt_comparison(&expr4, dist_var), None);
    }

    #[test]
    fn test_basic_rewrite() {
        let mut vars = VarRegistry::new();
        let place_var = vars.get_or_insert("?place");
        let loc_var = vars.get_or_insert("?loc");
        let dist_var = vars.get_or_insert("?dist");

        let pred_sid = Sid::new(1, "location");

        // Build: Triple(?place, location, ?loc), Bind(?dist = distance), Filter(?dist < 1000)
        let patterns = vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(place_var),
                Ref::Sid(pred_sid.clone()),
                Term::Var(loc_var),
            )),
            Pattern::Bind {
                var: dist_var,
                expr: Expression::Call {
                    func: Function::GeofDistance,
                    args: vec![
                        Expression::Var(loc_var),
                        Expression::Const(FlakeValue::String("POINT(2.35 48.86)".to_string())),
                    ],
                },
            },
            Pattern::Filter(Expression::lt(
                Expression::Var(dist_var),
                Expression::Const(FlakeValue::Long(1000)),
            )),
        ];

        let result = rewrite_geo_patterns(patterns, &mock_encoder);

        // Should have one GeoSearch pattern
        assert_eq!(result.len(), 1);
        match &result[0] {
            Pattern::GeoSearch(gsp) => {
                assert_eq!(gsp.predicate, pred_sid);
                assert_eq!(gsp.subject_var, place_var);
                assert_eq!(gsp.distance_var, Some(dist_var));
                // The triple is gone, so the GeoSearch binds the point.
                assert_eq!(gsp.location_var, Some(loc_var));
                assert!((gsp.radius_meters - 1000.0).abs() < 0.001);
            }
            _ => panic!("Expected GeoSearch pattern"),
        }
    }

    #[test]
    fn test_loc_var_used_elsewhere_is_not_rewritten() {
        let mut vars = VarRegistry::new();
        let place_var = vars.get_or_insert("?place");
        let loc_var = vars.get_or_insert("?loc");
        let dist_var = vars.get_or_insert("?dist");

        let pred_sid = Sid::new(1, "location");

        // Build patterns where ?loc is also used in another pattern
        let patterns = vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(place_var),
                Ref::Sid(pred_sid.clone()),
                Term::Var(loc_var),
            )),
            Pattern::Bind {
                var: dist_var,
                expr: Expression::Call {
                    func: Function::GeofDistance,
                    args: vec![
                        Expression::Var(loc_var),
                        Expression::Const(FlakeValue::String("POINT(2.35 48.86)".to_string())),
                    ],
                },
            },
            Pattern::Filter(Expression::lt(
                Expression::Var(dist_var),
                Expression::Const(FlakeValue::Long(1000)),
            )),
            // ?loc is used here too: the triple would bind it in another encoding
            Pattern::Filter(Expression::eq(
                Expression::Var(loc_var),
                Expression::Const(FlakeValue::String("test".to_string())),
            )),
        ];

        let result = rewrite_geo_patterns(patterns, &mock_encoder);

        // Left as written: GeoSearch would bind ?loc itself, in a different
        // encoding from the triple the other pattern joins with.
        assert_eq!(result.len(), 4);
        assert!(!result.iter().any(|p| matches!(p, Pattern::GeoSearch(_))));
    }

    #[test]
    fn test_no_filter_no_rewrite() {
        let mut vars = VarRegistry::new();
        let place_var = vars.get_or_insert("?place");
        let loc_var = vars.get_or_insert("?loc");
        let dist_var = vars.get_or_insert("?dist");

        let pred_sid = Sid::new(1, "location");

        // Build: Triple + Bind without Filter
        let patterns = vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(place_var),
                Ref::Sid(pred_sid.clone()),
                Term::Var(loc_var),
            )),
            Pattern::Bind {
                var: dist_var,
                expr: Expression::Call {
                    func: Function::GeofDistance,
                    args: vec![
                        Expression::Var(loc_var),
                        Expression::Const(FlakeValue::String("POINT(2.35 48.86)".to_string())),
                    ],
                },
            },
        ];

        let result = rewrite_geo_patterns(patterns.clone(), &mock_encoder);

        // Should be unchanged - no Filter means no rewrite
        assert_eq!(result.len(), 2);
        assert!(matches!(&result[0], Pattern::Triple(_)));
        assert!(matches!(&result[1], Pattern::Bind { .. }));
    }

    #[test]
    fn test_variable_predicate_skipped() {
        let mut vars = VarRegistry::new();
        let place_var = vars.get_or_insert("?place");
        let pred_var = vars.get_or_insert("?pred");
        let loc_var = vars.get_or_insert("?loc");
        let dist_var = vars.get_or_insert("?dist");

        // Build with variable predicate
        let patterns = vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(place_var),
                Ref::Var(pred_var), // Variable predicate!
                Term::Var(loc_var),
            )),
            Pattern::Bind {
                var: dist_var,
                expr: Expression::Call {
                    func: Function::GeofDistance,
                    args: vec![
                        Expression::Var(loc_var),
                        Expression::Const(FlakeValue::String("POINT(2.35 48.86)".to_string())),
                    ],
                },
            },
            Pattern::Filter(Expression::lt(
                Expression::Var(dist_var),
                Expression::Const(FlakeValue::Long(1000)),
            )),
        ];

        let result = rewrite_geo_patterns(patterns.clone(), &mock_encoder);

        // Should be unchanged - variable predicate can't be rewritten
        assert_eq!(result.len(), 3);
        assert!(matches!(&result[0], Pattern::Triple(_)));
    }

    #[test]
    fn test_iri_predicate_encoded() {
        let mut vars = VarRegistry::new();
        let place_var = vars.get_or_insert("?place");
        let loc_var = vars.get_or_insert("?loc");
        let dist_var = vars.get_or_insert("?dist");

        // Build with IRI predicate
        let patterns = vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(place_var),
                Ref::Iri("http://example.org/location".into()), // IRI predicate
                Term::Var(loc_var),
            )),
            Pattern::Bind {
                var: dist_var,
                expr: Expression::Call {
                    func: Function::GeofDistance,
                    args: vec![
                        Expression::Var(loc_var),
                        Expression::Const(FlakeValue::String("POINT(2.35 48.86)".to_string())),
                    ],
                },
            },
            Pattern::Filter(Expression::lt(
                Expression::Var(dist_var),
                Expression::Const(FlakeValue::Long(1000)),
            )),
        ];

        let result = rewrite_geo_patterns(patterns, &mock_encoder);

        // Should be rewritten - IRI gets encoded via mock_encoder
        assert_eq!(result.len(), 1);
        assert!(matches!(&result[0], Pattern::GeoSearch(_)));
    }

    #[test]
    fn test_unknown_iri_skipped() {
        let mut vars = VarRegistry::new();
        let place_var = vars.get_or_insert("?place");
        let loc_var = vars.get_or_insert("?loc");
        let dist_var = vars.get_or_insert("?dist");

        // Build with unknown IRI predicate
        let patterns = vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(place_var),
                Ref::Iri("http://unknown.org/prop".into()), // Unknown IRI
                Term::Var(loc_var),
            )),
            Pattern::Bind {
                var: dist_var,
                expr: Expression::Call {
                    func: Function::GeofDistance,
                    args: vec![
                        Expression::Var(loc_var),
                        Expression::Const(FlakeValue::String("POINT(2.35 48.86)".to_string())),
                    ],
                },
            },
            Pattern::Filter(Expression::lt(
                Expression::Var(dist_var),
                Expression::Const(FlakeValue::Long(1000)),
            )),
        ];

        let result = rewrite_geo_patterns(patterns.clone(), &mock_encoder);

        // Should be unchanged - unknown IRI can't be encoded
        assert_eq!(result.len(), 3);
    }

    #[test]
    fn test_nested_in_optional() {
        let mut vars = VarRegistry::new();
        let place_var = vars.get_or_insert("?place");
        let loc_var = vars.get_or_insert("?loc");
        let dist_var = vars.get_or_insert("?dist");

        let pred_sid = Sid::new(1, "location");

        // Build pattern inside Optional
        let inner_patterns = vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(place_var),
                Ref::Sid(pred_sid.clone()),
                Term::Var(loc_var),
            )),
            Pattern::Bind {
                var: dist_var,
                expr: Expression::Call {
                    func: Function::GeofDistance,
                    args: vec![
                        Expression::Var(loc_var),
                        Expression::Const(FlakeValue::String("POINT(2.35 48.86)".to_string())),
                    ],
                },
            },
            Pattern::Filter(Expression::lt(
                Expression::Var(dist_var),
                Expression::Const(FlakeValue::Long(1000)),
            )),
        ];

        let patterns = vec![Pattern::Optional(inner_patterns)];

        let result = rewrite_geo_patterns(patterns, &mock_encoder);

        // Should have one Optional containing one GeoSearch
        assert_eq!(result.len(), 1);
        match &result[0] {
            Pattern::Optional(inner) => {
                assert_eq!(inner.len(), 1);
                assert!(matches!(&inner[0], Pattern::GeoSearch(_)));
            }
            _ => panic!("Expected Optional pattern"),
        }
    }

    /// Each `GRAPH` block is rewritten by its own graph's index, not the
    /// query's: a block whose graph's index does not cover its `t` keeps its
    /// patterns, beside one whose does, and whatever it is nested in.
    #[test]
    fn a_graph_block_is_rewritten_only_where_its_own_index_covers_it() {
        let mut vars = VarRegistry::new();
        let mut near = |place: &str, loc: &str, dist: &str| {
            let (place, loc, dist) = (
                vars.get_or_insert(place),
                vars.get_or_insert(loc),
                vars.get_or_insert(dist),
            );
            vec![
                Pattern::Triple(TriplePattern::new(
                    Ref::Var(place),
                    Ref::Sid(Sid::new(1, "location")),
                    Term::Var(loc),
                )),
                Pattern::Bind {
                    var: dist,
                    expr: Expression::Call {
                        func: Function::GeofDistance,
                        args: vec![
                            Expression::Var(loc),
                            Expression::Const(FlakeValue::String("POINT(2.35 48.86)".to_string())),
                        ],
                    },
                },
                Pattern::Filter(Expression::lt(
                    Expression::Var(dist),
                    Expression::Const(FlakeValue::Long(1000)),
                )),
            ]
        };
        let graph = |name: &str, patterns| Pattern::Graph {
            name: GraphName::Iri(name.into()),
            patterns,
        };
        let mut patterns = near("?a", "?al", "?ad");
        patterns.push(graph("covered", near("?b", "?bl", "?bd")));
        patterns.push(graph("uncovered", near("?c", "?cl", "?cd")));
        patterns.push(graph(
            "covered",
            vec![graph("uncovered", near("?d", "?dl", "?dd"))],
        ));

        let rewritten = rewrite_geo_patterns_if_indexed(
            patterns,
            &mock_encoder,
            &|scope| !matches!(scope, Some(GraphName::Iri(iri)) if iri.as_ref() == "uncovered"),
        );

        let searches = |patterns: &[Pattern]| match patterns {
            [Pattern::GeoSearch(_)] => true,
            [Pattern::Triple(_), Pattern::Bind { .. }, Pattern::Filter(_)] => false,
            other => panic!("neither rewritten nor as written: {other:?}"),
        };
        let mut blocks = Vec::new();
        let mut own = Vec::new();
        for pattern in rewritten {
            match pattern {
                Pattern::Graph { patterns, .. } => blocks.push(patterns),
                other => own.push(other),
            }
        }
        assert!(searches(&own), "the query's own scope is covered");
        assert!(searches(&blocks[0]), "a covered graph");
        assert!(!searches(&blocks[1]), "an uncovered graph");
        let [Pattern::Graph { patterns, .. }] = blocks[2].as_slice() else {
            panic!("a nested block: {:?}", blocks[2]);
        };
        assert!(!searches(patterns), "an uncovered graph in a covered one");
    }
}
