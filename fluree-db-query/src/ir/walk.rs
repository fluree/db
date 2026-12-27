//! A walk over every pattern a query evaluates, for analyses that must see
//! all of them: the graphs a query reads, the facts it reads, the search
//! indexes it consults.

use super::expression::Expression;
use super::grouping::Grouping;
use super::pattern::Pattern;
use super::query::Query;
use crate::var_registry::VarId;

// The walk, written once for both borrows: `for_each_pattern` reads the
// patterns and `for_each_pattern_mut` may rewrite them in place. One body
// keeps the two from drifting: a pattern kind or expression position one of
// them visits, the other visits too.
macro_rules! walk {
    (
        $for_each_pattern:ident,
        $for_each_pattern_in:ident,
        $patterns:ident,
        $solution_modifiers:ident,
        $expression:ident,
        $as_ref:ident,
        $iter:ident,
        $embedded:ident,
        [$($mut_:tt)?] $(,)?
    ) => {
        /// Calls `visit` on each pattern `query` evaluates, wherever it sits:
        /// nested in another pattern or a subquery, or in an expression (an
        /// `EXISTS` in a FILTER, a BIND, a HAVING, a per-group bind, an ORDER
        /// BY key or a bind after the trailing VALUES). A pattern is visited
        /// before those nested in it. A `SERVICE` is visited but its body,
        /// which another endpoint evaluates, is not.
        pub fn $for_each_pattern(
            query: &$($mut_)? Query,
            visit: &mut dyn FnMut(&$($mut_)? Pattern),
        ) {
            $patterns(&$($mut_)? query.patterns, visit);
            $solution_modifiers(query.grouping.$as_ref(), &$($mut_)? query.order_binds, visit);
            if let Some(post_values) = &$($mut_)? query.post_values {
                for (_, expr) in &$($mut_)? post_values.then {
                    $expression(expr, visit);
                }
            }
        }

        /// The walk over a pattern list alone, such as a lowered policy
        /// condition's or an update's WHERE.
        pub fn $for_each_pattern_in(
            list: &$($mut_)? [Pattern],
            visit: &mut dyn FnMut(&$($mut_)? Pattern),
        ) {
            $patterns(list, visit);
        }

        fn $patterns(list: &$($mut_)? [Pattern], visit: &mut dyn FnMut(&$($mut_)? Pattern)) {
            for pattern in list {
                visit(&$($mut_)? *pattern);
                match pattern {
                    Pattern::Optional(inner)
                    | Pattern::Minus(inner)
                    | Pattern::Exists(inner)
                    | Pattern::NotExists(inner)
                    | Pattern::DefaultGraphSource { patterns: inner }
                    | Pattern::Graph {
                        patterns: inner, ..
                    }
                    | Pattern::EdgeAnnotation { body: inner, .. } => $patterns(inner, visit),
                    Pattern::Union(branches) => {
                        for branch in branches {
                            $patterns(branch, visit);
                        }
                    }
                    Pattern::Lookup(block) => {
                        $patterns(&$($mut_)? block.patterns, visit);
                        // What the graph is asked can hold more than what the block
                        // is: another such block, for what follows a subject there.
                        if let Some(stored) = &$($mut_)? block.stored {
                            $patterns(&$($mut_)? stored.patterns, visit);
                        }
                    }
                    Pattern::Subquery(sub) => {
                        $patterns(&$($mut_)? sub.patterns, visit);
                        $solution_modifiers(
                            sub.grouping.$as_ref(),
                            &$($mut_)? sub.order_binds,
                            visit,
                        );
                    }
                    Pattern::Filter(expr)
                    | Pattern::Bind { expr, .. }
                    | Pattern::Unwind { list: expr, .. } => $expression(expr, visit),
                    Pattern::Triple(_)
                    | Pattern::ListView(_)
                    | Pattern::Values { .. }
                    | Pattern::PropertyPath(_)
                    | Pattern::TermComponents(_)
                    | Pattern::ShortestPath(_)
                    | Pattern::IndexSearch(_)
                    | Pattern::VectorSearch(_)
                    | Pattern::R2rml(_)
                    | Pattern::GeoSearch(_)
                    | Pattern::S2Search(_)
                    | Pattern::Service(_) => {}
                }
            }
        }

        fn $solution_modifiers(
            grouping: Option<&$($mut_)? Grouping>,
            order_binds: &$($mut_)? [(VarId, Expression)],
            visit: &mut dyn FnMut(&$($mut_)? Pattern),
        ) {
            if let Some(
                Grouping::Implicit { having, binds, .. } | Grouping::Explicit { having, binds, .. },
            ) = grouping
            {
                for expr in having.$iter().chain(binds.$iter().map(|(_, expr)| expr)) {
                    $expression(expr, visit);
                }
            }
            for (_, expr) in order_binds {
                $expression(expr, visit);
            }
        }

        fn $expression(expr: &$($mut_)? Expression, visit: &mut dyn FnMut(&$($mut_)? Pattern)) {
            expr.$embedded(&mut |inner| $patterns(inner, visit));
        }
    };
}

walk!(
    for_each_pattern,
    for_each_pattern_in,
    patterns,
    solution_modifiers,
    expression,
    as_ref,
    iter,
    for_each_embedded_patterns,
    [],
);

walk!(
    for_each_pattern_mut,
    for_each_pattern_in_mut,
    patterns_mut,
    solution_modifiers_mut,
    expression_mut,
    as_mut,
    iter_mut,
    for_each_embedded_patterns_mut,
    [mut],
);
