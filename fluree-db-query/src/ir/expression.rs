//! Filter / bind expressions: the AST that's evaluated against solutions
//! at FILTER, BIND, and HAVING positions, plus the comparison and
//! arithmetic operators and the built-in function catalog.

use super::pattern::Pattern;
use crate::var_registry::VarId;
use fluree_db_core::value::FlakeValue;

/// Which quantifier a [`Expression::ListPredicate`] applies over a list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListPredicateKind {
    /// `all` — true iff the predicate holds for every element.
    All,
    /// `any` — true iff the predicate holds for at least one element.
    Any,
    /// `none` — true iff the predicate holds for no element.
    None,
    /// `single` — true iff the predicate holds for exactly one element.
    Single,
}

/// Filter expression AST
///
/// Represents expressions that can be evaluated against solution bindings.
/// All operations are represented as function calls for uniform dispatch.
#[derive(Debug, Clone)]
pub enum Expression {
    /// Variable reference
    Var(VarId),
    /// Constant value
    Const(FlakeValue),
    /// Function call (includes operators like +, -, =, AND, OR, etc.)
    Call {
        func: Function,
        args: Vec<Expression>,
    },
    /// Map literal `{k: v, …}` — builds an ordered map value from its entries.
    /// Keys are static (resolved at lowering); values are sub-expressions
    /// evaluated per row. Insertion order is preserved for display; identity
    /// (equality / grouping) is key-order-insensitive. Duplicate keys resolve
    /// last-wins at construction. Produces a [`crate::binding::Binding::Map`].
    Map(Vec<(std::sync::Arc<str>, Expression)>),

    /// List comprehension `[var IN list WHERE filter | map]`. Iterates `list`,
    /// binding `var` to each element (a scoped local, excluded from
    /// `referenced_vars`); keeps elements passing `filter` (if any) and projects
    /// `map` (identity if absent). Produces a [`crate::binding::Binding::List`].
    ListComprehension {
        var: VarId,
        list: Box<Expression>,
        filter: Option<Box<Expression>>,
        map: Option<Box<Expression>>,
    },
    /// `reduce(acc = init, var IN list | body)`. Folds `list` left-to-right:
    /// `acc` starts at `init`, and each step re-binds `acc` and `var` (both
    /// scoped locals) and evaluates `body` to the next accumulator.
    Reduce {
        acc: VarId,
        init: Box<Expression>,
        var: VarId,
        list: Box<Expression>,
        body: Box<Expression>,
    },
    /// List predicate `all/any/none/single(var IN list WHERE pred)` — tests
    /// `pred` (with `var` a scoped local) across the elements of `list`,
    /// short-circuiting. Produces a boolean.
    ListPredicate {
        kind: ListPredicateKind,
        var: VarId,
        list: Box<Expression>,
        predicate: Box<Expression>,
    },
    /// Eval-time member access `target.key` — used when `target` can't be a
    /// graph-join variable (a loop-local from a comprehension/reduce). At eval:
    /// a [`crate::binding::Binding::Map`] target looks up `key`; a node (ref)
    /// target scans `(node, predicate_iri, ?)` for the data property; anything
    /// else is null. `predicate_iri` is resolved at lowering (it needs the
    /// Cypher vocab, absent from the engine). Outer query-variable property
    /// access still lowers to the efficient auxiliary-pattern join instead.
    Member {
        target: Box<Expression>,
        key: std::sync::Arc<str>,
        predicate_iri: std::sync::Arc<str>,
    },
    /// EXISTS / NOT EXISTS subquery inside a compound filter expression.
    ///
    /// Used when EXISTS/NOT EXISTS appears as part of a larger expression
    /// (e.g., `FILTER(?x = ?y || NOT EXISTS { ... })`). Standalone
    /// `FILTER EXISTS { ... }` is handled at the pattern level instead.
    ///
    /// Evaluated asynchronously by the FilterOperator before the main
    /// expression: the result is pre-computed per row and substituted
    /// as a boolean constant.
    Exists {
        patterns: Vec<Pattern>,
        negated: bool,
    },
    /// Pattern comprehension `[(a)-[:T]->(b) WHERE pred | proj]`: a correlated
    /// subquery that projects `proj` over each match of `patterns` (the inner
    /// `WHERE` is folded into `patterns` as a `Filter`) and collects the results
    /// into a list. Like [`Expression::Exists`] it is resolved **asynchronously**
    /// per outer row (seeded with that row's bindings) and replaced with a
    /// [`Expression::Resolved`] list — it never reaches the synchronous evaluator.
    PatternComprehension {
        patterns: Vec<Pattern>,
        projection: Box<Expression>,
    },
    /// A value pre-computed by async resolution (the list result of a
    /// [`Expression::PatternComprehension`]). The synchronous evaluator returns
    /// it directly. Never produced by lowering — only substituted in at runtime.
    Resolved(Box<crate::binding::Binding>),
}

/// Which variables an [`Expression`] walk covers: every one it mentions, or
/// only the ones it reads from its row (see [`Expression::row_reads`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VarScope {
    All,
    RowReads,
}

impl Expression {
    /// Rename every occurrence of variable `old` to `new` (recursively through
    /// call arguments and EXISTS sub-patterns). Used by the equijoin-filter fold.
    ///
    /// Returns `false` when some occurrence could not be renamed: a pattern
    /// inside an `EXISTS` or pattern comprehension could not rewrite it, or it
    /// reaches a subquery scope (see [`Pattern::substitute_var`]). Callers that
    /// need the whole scope renamed must keep their original.
    #[must_use]
    pub fn substitute_var(&mut self, old: VarId, new: VarId) -> bool {
        self.substitute(old, new, VarScope::All, false)
    }

    /// Rename every occurrence of `old` to `new`, crossing subquery boundaries
    /// and renaming member patterns that [`Self::substitute_var`] leaves alone
    /// (see [`Pattern::substitute_var_fresh`]). Only safe when `new` is a fresh
    /// variable that nothing in the query binds: the rename can then never
    /// merge two variables.
    pub fn substitute_var_fresh(&mut self, old: VarId, new: VarId) {
        let _ = self.substitute(old, new, VarScope::All, true);
    }

    /// Rename `old` to `new` where this expression reads it from its row
    /// ([`Self::row_reads`]), leaving its correlated sub-patterns alone: inside
    /// them `old` stays the variable the row binds, or a free one. The grouped
    /// SAMPLE rewrite renames this way.
    ///
    /// A row read is renamed wherever it occurs, so this is always `true`.
    pub fn substitute_row_read(&mut self, old: VarId, new: VarId) -> bool {
        self.substitute(old, new, VarScope::RowReads, false)
    }

    fn substitute(&mut self, old: VarId, new: VarId, scope: VarScope, across: bool) -> bool {
        match self {
            Expression::Var(v) => {
                if *v == old {
                    *v = new;
                }
                true
            }
            Expression::Const(_) | Expression::Resolved(_) => true,
            Expression::Call { args, .. } => {
                let mut ok = true;
                for arg in args {
                    ok &= arg.substitute(old, new, scope, across);
                }
                ok
            }
            Expression::Map(entries) => {
                let mut ok = true;
                for (_, v) in entries {
                    ok &= v.substitute(old, new, scope, across);
                }
                ok
            }
            // Scoped iteration: always rename in the list/init (outer scope), but
            // not inside the body when the bound (loop/acc) variable shadows.
            Expression::ListComprehension {
                var,
                list,
                filter,
                map,
            } => {
                let mut ok = list.substitute(old, new, scope, across);
                if *var != old {
                    if let Some(f) = filter {
                        ok &= f.substitute(old, new, scope, across);
                    }
                    if let Some(m) = map {
                        ok &= m.substitute(old, new, scope, across);
                    }
                }
                ok
            }
            Expression::Reduce {
                acc,
                init,
                var,
                list,
                body,
            } => {
                let mut ok = init.substitute(old, new, scope, across);
                ok &= list.substitute(old, new, scope, across);
                if *acc != old && *var != old {
                    ok &= body.substitute(old, new, scope, across);
                }
                ok
            }
            Expression::ListPredicate {
                var,
                list,
                predicate,
                ..
            } => {
                let mut ok = list.substitute(old, new, scope, across);
                if *var != old {
                    ok &= predicate.substitute(old, new, scope, across);
                }
                ok
            }
            Expression::Member { target, .. } => target.substitute(old, new, scope, across),
            Expression::Exists { patterns, .. } => {
                if scope == VarScope::All {
                    let mut ok = true;
                    for p in patterns {
                        ok &= p.rename_var(old, new, across);
                    }
                    ok
                } else {
                    true
                }
            }
            Expression::PatternComprehension {
                patterns,
                projection,
            } => match scope {
                VarScope::All => {
                    let mut ok = true;
                    for p in patterns.iter_mut() {
                        ok &= p.rename_var(old, new, across);
                    }
                    ok &= projection.substitute(old, new, scope, across);
                    ok
                }
                // A projection variable the pattern also mentions is the
                // pattern's; only an outer one is a read of the row.
                VarScope::RowReads => {
                    if !patterns
                        .iter()
                        .flat_map(Pattern::referenced_vars)
                        .any(|v| v == old)
                    {
                        projection.substitute(old, new, scope, across)
                    } else {
                        true
                    }
                }
            },
        }
    }

    /// True if this expression (or any sub-expression / sub-pattern it
    /// contains) calls the given built-in function.
    ///
    /// Used by the query-context setup code as a perf guardrail: queries
    /// that don't call `fulltext(...)` skip building the per-graph fulltext
    /// arena map.
    pub fn contains_function(&self, target: &Function) -> bool {
        match self {
            Expression::Var(_) | Expression::Const(_) => false,
            Expression::Call { func, args } => {
                func == target || args.iter().any(|a| a.contains_function(target))
            }
            Expression::Map(entries) => entries.iter().any(|(_, v)| v.contains_function(target)),
            Expression::ListComprehension {
                list, filter, map, ..
            } => {
                list.contains_function(target)
                    || filter.as_ref().is_some_and(|f| f.contains_function(target))
                    || map.as_ref().is_some_and(|m| m.contains_function(target))
            }
            Expression::Reduce {
                init, list, body, ..
            } => {
                init.contains_function(target)
                    || list.contains_function(target)
                    || body.contains_function(target)
            }
            Expression::ListPredicate {
                list, predicate, ..
            } => list.contains_function(target) || predicate.contains_function(target),
            Expression::Member { target: t, .. } => t.contains_function(target),
            Expression::Exists { patterns, .. } => {
                patterns.iter().any(|p| p.contains_function(target))
            }
            Expression::PatternComprehension {
                patterns,
                projection,
            } => {
                patterns.iter().any(|p| p.contains_function(target))
                    || projection.contains_function(target)
            }
            Expression::Resolved(_) => false,
        }
    }

    /// Whether evaluating this expression reads the dataset rather than its row
    /// alone: through an embedded pattern, a node's property, or a function that
    /// looks facts up ([`Function::reads_dataset`]). Such an expression answers
    /// for the graph it is evaluated in, so it cannot move into a scope that
    /// switches the active graph or source.
    pub fn reads_dataset(&self) -> bool {
        match self {
            Expression::Var(_) | Expression::Const(_) | Expression::Resolved(_) => false,
            Expression::Call { func, args } => {
                func.reads_dataset() || args.iter().any(Self::reads_dataset)
            }
            Expression::Map(entries) => entries.iter().any(|(_, v)| v.reads_dataset()),
            Expression::ListComprehension {
                list, filter, map, ..
            } => {
                list.reads_dataset()
                    || filter.as_deref().is_some_and(Self::reads_dataset)
                    || map.as_deref().is_some_and(Self::reads_dataset)
            }
            Expression::Reduce {
                init, list, body, ..
            } => init.reads_dataset() || list.reads_dataset() || body.reads_dataset(),
            Expression::ListPredicate {
                list, predicate, ..
            } => list.reads_dataset() || predicate.reads_dataset(),
            Expression::Member { .. }
            | Expression::Exists { .. }
            | Expression::PatternComprehension { .. } => true,
        }
    }

    /// Visit every pattern list embedded in this expression — EXISTS / NOT
    /// EXISTS sub-patterns (`FILTER(EXISTS { … } && …)`, `BIND(EXISTS { … }
    /// AS ?x)`) and pattern comprehensions — recursing through
    /// sub-expressions. The callback receives each embedded list once;
    /// callers that need to walk *nested* pattern structure recurse
    /// themselves (mirrors [`Self::contains_function`]'s traversal).
    pub fn for_each_embedded_patterns(&self, f: &mut dyn FnMut(&[Pattern])) {
        match self {
            Expression::Var(_) | Expression::Const(_) | Expression::Resolved(_) => {}
            Expression::Call { args, .. } => {
                for a in args {
                    a.for_each_embedded_patterns(f);
                }
            }
            Expression::Map(entries) => {
                for (_, v) in entries {
                    v.for_each_embedded_patterns(f);
                }
            }
            Expression::ListComprehension {
                list, filter, map, ..
            } => {
                list.for_each_embedded_patterns(f);
                if let Some(x) = filter {
                    x.for_each_embedded_patterns(f);
                }
                if let Some(x) = map {
                    x.for_each_embedded_patterns(f);
                }
            }
            Expression::Reduce {
                init, list, body, ..
            } => {
                init.for_each_embedded_patterns(f);
                list.for_each_embedded_patterns(f);
                body.for_each_embedded_patterns(f);
            }
            Expression::ListPredicate {
                list, predicate, ..
            } => {
                list.for_each_embedded_patterns(f);
                predicate.for_each_embedded_patterns(f);
            }
            Expression::Member { target, .. } => target.for_each_embedded_patterns(f),
            Expression::Exists { patterns, .. } => f(patterns),
            Expression::PatternComprehension {
                patterns,
                projection,
            } => {
                f(patterns);
                projection.for_each_embedded_patterns(f);
            }
        }
    }

    /// [`Self::for_each_embedded_patterns`], with each list given to `f` to
    /// change.
    pub fn for_each_embedded_patterns_mut(&mut self, f: &mut dyn FnMut(&mut Vec<Pattern>)) {
        match self {
            Expression::Var(_) | Expression::Const(_) | Expression::Resolved(_) => {}
            Expression::Call { args, .. } => {
                for a in args {
                    a.for_each_embedded_patterns_mut(f);
                }
            }
            Expression::Map(entries) => {
                for (_, v) in entries {
                    v.for_each_embedded_patterns_mut(f);
                }
            }
            Expression::ListComprehension {
                list, filter, map, ..
            } => {
                list.for_each_embedded_patterns_mut(f);
                if let Some(x) = filter {
                    x.for_each_embedded_patterns_mut(f);
                }
                if let Some(x) = map {
                    x.for_each_embedded_patterns_mut(f);
                }
            }
            Expression::Reduce {
                init, list, body, ..
            } => {
                init.for_each_embedded_patterns_mut(f);
                list.for_each_embedded_patterns_mut(f);
                body.for_each_embedded_patterns_mut(f);
            }
            Expression::ListPredicate {
                list, predicate, ..
            } => {
                list.for_each_embedded_patterns_mut(f);
                predicate.for_each_embedded_patterns_mut(f);
            }
            Expression::Member { target, .. } => target.for_each_embedded_patterns_mut(f),
            Expression::Exists { patterns, .. } => f(patterns),
            Expression::PatternComprehension {
                patterns,
                projection,
            } => {
                f(patterns);
                projection.for_each_embedded_patterns_mut(f);
            }
        }
    }
}

// Manual PartialEq: Pattern doesn't implement PartialEq, so we can't derive.
// EXISTS subqueries are evaluated at runtime, never structurally compared.
impl PartialEq for Expression {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Expression::Var(a), Expression::Var(b)) => a == b,
            (Expression::Const(a), Expression::Const(b)) => a == b,
            (Expression::Call { func: f1, args: a1 }, Expression::Call { func: f2, args: a2 }) => {
                f1 == f2 && a1 == a2
            }
            (Expression::Map(a), Expression::Map(b)) => a == b,
            (
                Expression::ListComprehension {
                    var: v1,
                    list: l1,
                    filter: f1,
                    map: m1,
                },
                Expression::ListComprehension {
                    var: v2,
                    list: l2,
                    filter: f2,
                    map: m2,
                },
            ) => v1 == v2 && l1 == l2 && f1 == f2 && m1 == m2,
            (
                Expression::Reduce {
                    acc: a1,
                    init: i1,
                    var: v1,
                    list: l1,
                    body: b1,
                },
                Expression::Reduce {
                    acc: a2,
                    init: i2,
                    var: v2,
                    list: l2,
                    body: b2,
                },
            ) => a1 == a2 && i1 == i2 && v1 == v2 && l1 == l2 && b1 == b2,
            (
                Expression::ListPredicate {
                    kind: k1,
                    var: v1,
                    list: l1,
                    predicate: p1,
                },
                Expression::ListPredicate {
                    kind: k2,
                    var: v2,
                    list: l2,
                    predicate: p2,
                },
            ) => k1 == k2 && v1 == v2 && l1 == l2 && p1 == p2,
            (
                Expression::Member {
                    target: t1,
                    key: k1,
                    predicate_iri: p1,
                },
                Expression::Member {
                    target: t2,
                    key: k2,
                    predicate_iri: p2,
                },
            ) => t1 == t2 && k1 == k2 && p1 == p2,
            (Expression::Exists { .. }, Expression::Exists { .. }) => false,
            // Patterns aren't comparable (mirrors Exists); a resolved value is.
            (Expression::PatternComprehension { .. }, Expression::PatternComprehension { .. }) => {
                false
            }
            (Expression::Resolved(a), Expression::Resolved(b)) => a == b,
            _ => false,
        }
    }
}

impl Expression {
    // =========================================================================
    // Constructors for common expression types
    // =========================================================================

    /// Create a binary call expression: `func(left, right)`.
    pub fn binary(func: impl Into<Function>, left: Expression, right: Expression) -> Self {
        Self::call(func.into(), vec![left, right])
    }

    /// Create an equality comparison
    pub fn eq(left: Expression, right: Expression) -> Self {
        Self::binary(Function::Eq, left, right)
    }

    /// Create a not-equal comparison
    pub fn ne(left: Expression, right: Expression) -> Self {
        Self::binary(Function::Ne, left, right)
    }

    /// Create a less-than comparison
    pub fn lt(left: Expression, right: Expression) -> Self {
        Self::binary(Function::Lt, left, right)
    }

    /// Create a less-than-or-equal comparison
    pub fn le(left: Expression, right: Expression) -> Self {
        Self::binary(Function::Le, left, right)
    }

    /// Create a greater-than comparison
    pub fn gt(left: Expression, right: Expression) -> Self {
        Self::binary(Function::Gt, left, right)
    }

    /// Create a greater-than-or-equal comparison
    pub fn ge(left: Expression, right: Expression) -> Self {
        Self::binary(Function::Ge, left, right)
    }

    /// Create an addition expression
    #[allow(clippy::should_implement_trait)]
    pub fn add(left: Expression, right: Expression) -> Self {
        Self::binary(Function::Add, left, right)
    }

    /// Create a subtraction expression
    #[allow(clippy::should_implement_trait)]
    pub fn sub(left: Expression, right: Expression) -> Self {
        Self::binary(Function::Sub, left, right)
    }

    /// Create a multiplication expression
    #[allow(clippy::should_implement_trait)]
    pub fn mul(left: Expression, right: Expression) -> Self {
        Self::binary(Function::Mul, left, right)
    }

    /// Create a division expression
    #[allow(clippy::should_implement_trait)]
    pub fn div(left: Expression, right: Expression) -> Self {
        Self::binary(Function::Div, left, right)
    }

    /// Create a unary negation expression
    pub fn negate(expr: Expression) -> Self {
        Expression::Call {
            func: Function::Negate,
            args: vec![expr],
        }
    }

    /// Create a logical AND expression
    pub fn and(exprs: Vec<Expression>) -> Self {
        Expression::Call {
            func: Function::And,
            args: exprs,
        }
    }

    /// Create a logical OR expression
    pub fn or(exprs: Vec<Expression>) -> Self {
        Expression::Call {
            func: Function::Or,
            args: exprs,
        }
    }

    /// Create a logical NOT expression
    #[allow(clippy::should_implement_trait)]
    pub fn not(expr: Expression) -> Self {
        Expression::Call {
            func: Function::Not,
            args: vec![expr],
        }
    }

    /// Create an IF expression
    pub fn if_then_else(
        condition: Expression,
        then_expr: Expression,
        else_expr: Expression,
    ) -> Self {
        Expression::Call {
            func: Function::If,
            args: vec![condition, then_expr, else_expr],
        }
    }

    /// Create an IN expression
    pub fn in_list(expr: Expression, values: Vec<Expression>) -> Self {
        let mut args = vec![expr];
        args.extend(values);
        Expression::Call {
            func: Function::In,
            args,
        }
    }

    /// Create a NOT IN expression
    pub fn not_in_list(expr: Expression, values: Vec<Expression>) -> Self {
        let mut args = vec![expr];
        args.extend(values);
        Expression::Call {
            func: Function::NotIn,
            args,
        }
    }

    /// Create a function call expression
    pub fn call(func: Function, args: Vec<Expression>) -> Self {
        Expression::Call { func, args }
    }

    // =========================================================================
    // Query methods
    // =========================================================================

    /// Whether this expression is a constant IRI, `IRI("…")`: what SPARQL
    /// `<iri>` / `ex:x` and JSON-LD `["iri", "…"]` lower to.
    pub fn is_constant_iri(&self) -> bool {
        matches!(
            self,
            Expression::Call { func: Function::Iri, args }
                if matches!(args.as_slice(), [Expression::Const(FlakeValue::String(_))])
        )
    }

    /// Whether this expression contains a `BNODE(...)` call.
    ///
    /// `BNODE` is *solution-scoped* (SPARQL 1.1 §17.4.2.9): its result
    /// identity depends on which solution it is evaluated against, so a
    /// BIND containing it is order-sensitive — the planner must not float it
    /// to the earliest point its variables are bound (evaluating it against a
    /// partial join prefix collapses per-solution identity; #1439 cluster D9).
    pub fn contains_bnode(&self) -> bool {
        match self {
            Expression::Call { func, args } => {
                matches!(func, Function::Bnode) || args.iter().any(Expression::contains_bnode)
            }
            Expression::Map(entries) => entries.iter().any(|(_, v)| v.contains_bnode()),
            Expression::ListComprehension {
                list, filter, map, ..
            } => {
                list.contains_bnode()
                    || filter.as_deref().is_some_and(Expression::contains_bnode)
                    || map.as_deref().is_some_and(Expression::contains_bnode)
            }
            Expression::Reduce {
                init, list, body, ..
            } => init.contains_bnode() || list.contains_bnode() || body.contains_bnode(),
            Expression::ListPredicate {
                list, predicate, ..
            } => list.contains_bnode() || predicate.contains_bnode(),
            Expression::Member { target, .. } => target.contains_bnode(),
            // BNODE inside an EXISTS/pattern-comprehension subplan cannot leak
            // a binding into this scope — irrelevant to bind placement.
            Expression::Var(_)
            | Expression::Const(_)
            | Expression::Exists { .. }
            | Expression::PatternComprehension { .. }
            | Expression::Resolved(_) => false,
        }
    }

    /// Variables this expression references when evaluated, including every
    /// variable its correlated sub-patterns mention (see [`Self::row_reads`]).
    /// Expressions produce values, never bindings, so there is no
    /// `produced_vars` counterpart.
    pub fn referenced_vars(&self) -> Vec<VarId> {
        let mut vars = Vec::new();
        self.collect_vars(VarScope::All, &mut vars);
        vars
    }

    /// Variables this expression reads from the row it is evaluated on:
    /// [`Self::referenced_vars`] without the variables of its correlated
    /// sub-patterns, an `EXISTS` / `NOT EXISTS` body and a pattern
    /// comprehension's pattern (with what its projection reads from that
    /// pattern).
    ///
    /// A sub-pattern correlates with the row only where the row binds its
    /// variables; any other variable is free inside it (SPARQL's
    /// `substitute(P, μ)`). Over a group row, then, these are what the grouping
    /// has to supply: a sub-pattern variable it does not supply is not read,
    /// it is free.
    pub fn row_reads(&self) -> Vec<VarId> {
        let mut vars = Vec::new();
        self.collect_vars(VarScope::RowReads, &mut vars);
        vars
    }

    fn collect_vars(&self, scope: VarScope, out: &mut Vec<VarId>) {
        match self {
            Expression::Var(v) => out.push(*v),
            Expression::Const(_) | Expression::Resolved(_) => {}
            Expression::Call { args, .. } => {
                for arg in args {
                    arg.collect_vars(scope, out);
                }
            }
            Expression::Map(entries) => {
                for (_, v) in entries {
                    v.collect_vars(scope, out);
                }
            }
            // The loop/acc variables are bound internally — exclude them, but
            // keep the free vars referenced by the list and the scoped bodies.
            Expression::ListComprehension {
                var,
                list,
                filter,
                map,
            } => {
                list.collect_vars(scope, out);
                let mut inner = Vec::new();
                if let Some(f) = filter {
                    f.collect_vars(scope, &mut inner);
                }
                if let Some(m) = map {
                    m.collect_vars(scope, &mut inner);
                }
                out.extend(inner.into_iter().filter(|x| x != var));
            }
            Expression::Reduce {
                acc,
                init,
                var,
                list,
                body,
            } => {
                init.collect_vars(scope, out);
                list.collect_vars(scope, out);
                let mut inner = Vec::new();
                body.collect_vars(scope, &mut inner);
                out.extend(inner.into_iter().filter(|x| x != acc && x != var));
            }
            Expression::ListPredicate {
                var,
                list,
                predicate,
                ..
            } => {
                list.collect_vars(scope, out);
                let mut inner = Vec::new();
                predicate.collect_vars(scope, &mut inner);
                out.extend(inner.into_iter().filter(|x| x != var));
            }
            Expression::Member { target, .. } => target.collect_vars(scope, out),
            // EXISTS has no projection — only the pattern's correlation vars.
            Expression::Exists { patterns, .. } => {
                if scope == VarScope::All {
                    out.extend(patterns.iter().flat_map(Pattern::referenced_vars));
                }
            }
            // A pattern comprehension's projection can capture OUTER variables
            // that never appear in the inner pattern (e.g. `[(a)-->(b) | c]`).
            // Those are real dependencies, and reads of the row — include them
            // so dependency trimming can't drop them. Pattern-internal vars
            // (`b`) are correlation variables.
            Expression::PatternComprehension {
                patterns,
                projection,
            } => {
                let inner: Vec<VarId> =
                    patterns.iter().flat_map(Pattern::referenced_vars).collect();
                let mut projected = Vec::new();
                projection.collect_vars(scope, &mut projected);
                match scope {
                    VarScope::All => {
                        let mut vars = inner;
                        for v in projected {
                            if !vars.contains(&v) {
                                vars.push(v);
                            }
                        }
                        out.extend(vars);
                    }
                    VarScope::RowReads => {
                        out.extend(projected.into_iter().filter(|v| !inner.contains(v)));
                    }
                }
            }
        }
    }

    /// Returns true if this filter can be pushed down to index scans as range bounds.
    ///
    /// "Range-safe" filters can be converted to contiguous range constraints on the
    /// object position of index scans, enabling early filtering at the storage layer
    /// rather than post-scan filtering in the operator pipeline.
    ///
    /// # Accepted patterns
    ///
    /// - **Simple comparisons** (`<`, `<=`, `>`, `>=`, `=`) between a variable and constant
    /// - **Conjunctions** (`AND`) of range-safe expressions
    ///
    /// # Rejected patterns (NOT range-safe)
    ///
    /// - `!=` (not-equal) - cannot be represented as a contiguous range
    /// - `OR` - would require multiple disjoint ranges
    /// - `NOT` - negation cannot be efficiently bounded
    /// - Arithmetic expressions - require evaluation, not just bounds
    /// - Function calls - require runtime evaluation
    /// - `IN` clauses - multiple discrete values, not a range
    /// - Variable-to-variable comparisons - no constant bound available
    ///
    /// # Usage
    ///
    /// Filters that are range-safe are extracted during query planning and converted
    /// to `ObjectBounds` for index scans. Non-range-safe filters are applied as
    /// `FilterOperator` nodes after the scan completes.
    ///
    /// # Example
    ///
    /// ```text
    /// FILTER(?age > 18 AND ?age < 65)  -> range-safe (becomes scan bounds)
    /// FILTER(?age != 30)               -> NOT range-safe (post-scan filter)
    /// FILTER(?x > ?y)                  -> NOT range-safe (no constant bound)
    /// (< 10 ?x 20)                     -> range-safe (sandwich: const var const)
    /// (< ?x ?y 20)                     -> NOT range-safe (non-sandwich variadic)
    /// ```
    /// The typed literal this is when it is `STRDT` of two constants
    /// (a SPARQL `"x"^^ex:T` lowers to one, as does JSON-LD
    /// `(str-dt "x" "ex:T")`) whose datatype has no value space of its own,
    /// as `(lexical form, datatype IRI)`. `=` against such a literal is
    /// identity of terms, so a scan can apply it as that term
    /// ([`fluree_db_core::ObjectBounds::string_datatype`]).
    ///
    /// A datatype whose values are numbers, temporals, booleans or JSON is
    /// compared by value, so it is not one; nor are `xsd:string` (a plain
    /// string), `rdf:langString`, and the datatypes the index keys other
    /// than by their string (WKT geometries, full text).
    pub fn as_typed_string_literal(&self) -> Option<(&str, &str)> {
        let Expression::Call {
            func: Function::StrDt,
            args,
        } = self
        else {
            return None;
        };
        let [Expression::Const(FlakeValue::String(value)), datatype] = args.as_slice() else {
            return None;
        };
        // The datatype is a constant IRI: a string (a typed literal, JSON-LD
        // `str-dt`) or `IRI(…)` of one (SPARQL's `STRDT(…, ex:T)`).
        let datatype = match datatype {
            Expression::Const(FlakeValue::String(iri)) => iri,
            Expression::Call {
                func: Function::Iri,
                args,
            } => match args.as_slice() {
                [Expression::Const(FlakeValue::String(iri))] => iri,
                _ => return None,
            },
            _ => return None,
        };
        let keyed_otherwise = [
            fluree_vocab::xsd::STRING,
            fluree_vocab::rdf::LANG_STRING,
            fluree_vocab::geo::WKT_LITERAL,
            fluree_vocab::fluree::FULL_TEXT,
        ];
        if keyed_otherwise.contains(&datatype.as_str())
            || !fluree_db_core::graph_registry::is_iri_reference(datatype)
        {
            return None;
        }
        matches!(
            fluree_db_core::coerce_value(FlakeValue::String(value.clone()), datatype),
            Ok(FlakeValue::String(_))
        )
        .then_some((value.as_str(), datatype.as_str()))
    }

    pub fn is_range_safe(&self) -> bool {
        match self {
            Expression::Call { func, args } => match func {
                // `=` against a typed literal it can bound as that term.
                Function::Eq
                    if args.len() == 2
                        && matches!(
                            (&args[0], &args[1]),
                            (Expression::Var(_), typed) | (typed, Expression::Var(_))
                                if typed.as_typed_string_literal().is_some()
                        ) =>
                {
                    true
                }
                // Comparison operators (except Ne) are range-safe if var vs const
                Function::Eq | Function::Lt | Function::Le | Function::Gt | Function::Ge => {
                    // 2-arg: var vs const (either order)
                    (args.len() == 2
                        && matches!(
                            (&args[0], &args[1]),
                            (Expression::Var(_), Expression::Const(_))
                                | (Expression::Const(_), Expression::Var(_))
                        ))
                    // 3-arg sandwich: const var const
                    || (args.len() == 3
                        && matches!(
                            (&args[0], &args[1], &args[2]),
                            (Expression::Const(_), Expression::Var(_), Expression::Const(_))
                        ))
                }
                // AND of range-safe expressions is range-safe
                Function::And => args.iter().all(Expression::is_range_safe),
                // Everything else is NOT range-safe
                _ => false,
            },
            // Var, Const, Exists are not range-safe on their own
            Expression::Var(_)
            | Expression::Const(_)
            | Expression::Map(_)
            | Expression::ListComprehension { .. }
            | Expression::Reduce { .. }
            | Expression::ListPredicate { .. }
            | Expression::Member { .. }
            | Expression::Exists { .. }
            | Expression::PatternComprehension { .. }
            | Expression::Resolved(_) => false,
        }
    }
}

/// Comparison operators
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CompareOp {
    /// Return the operator symbol as a static string.
    pub fn symbol(self) -> &'static str {
        match self {
            CompareOp::Eq => "=",
            CompareOp::Ne => "!=",
            CompareOp::Lt => "<",
            CompareOp::Le => "<=",
            CompareOp::Gt => ">",
            CompareOp::Ge => ">=",
        }
    }
}

impl std::fmt::Display for CompareOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.symbol())
    }
}

/// Arithmetic operators
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithmeticOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

impl ArithmeticOp {
    /// Return the operator symbol as a static string.
    pub fn symbol(self) -> &'static str {
        match self {
            ArithmeticOp::Add => "+",
            ArithmeticOp::Sub => "-",
            ArithmeticOp::Mul => "*",
            ArithmeticOp::Div => "/",
            ArithmeticOp::Mod => "%",
        }
    }
}

impl std::fmt::Display for ArithmeticOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.symbol())
    }
}

// =============================================================================
// From implementations for lowering unresolved AST types
// =============================================================================

impl From<CompareOp> for Function {
    fn from(op: CompareOp) -> Self {
        match op {
            CompareOp::Eq => Function::Eq,
            CompareOp::Ne => Function::Ne,
            CompareOp::Lt => Function::Lt,
            CompareOp::Le => Function::Le,
            CompareOp::Gt => Function::Gt,
            CompareOp::Ge => Function::Ge,
        }
    }
}

impl From<ArithmeticOp> for Function {
    fn from(op: ArithmeticOp) -> Self {
        match op {
            ArithmeticOp::Add => Function::Add,
            ArithmeticOp::Sub => Function::Sub,
            ArithmeticOp::Mul => Function::Mul,
            ArithmeticOp::Div => Function::Div,
            ArithmeticOp::Mod => Function::Mod,
        }
    }
}

impl From<&crate::parse::ast::UnresolvedFilterValue> for FlakeValue {
    fn from(val: &crate::parse::ast::UnresolvedFilterValue) -> Self {
        use crate::parse::ast::UnresolvedFilterValue;
        match val {
            UnresolvedFilterValue::Long(l) => FlakeValue::Long(*l),
            UnresolvedFilterValue::Double(d) => FlakeValue::Double(*d),
            UnresolvedFilterValue::String(s) => FlakeValue::String(s.to_string()),
            UnresolvedFilterValue::Bool(b) => FlakeValue::Boolean(*b),
            // IRI operands are lowered to `IRI(<string>)` calls before this
            // conversion is reached (see `lower_filter_expr_inner`); as a
            // plain constant the IRI string is the only sensible value.
            UnresolvedFilterValue::Iri(s) => FlakeValue::String(s.to_string()),
            // An unexpanded `prefix:name` atom, or an unquoted bare word, is
            // the string it always was.
            UnresolvedFilterValue::Curie(s) | UnresolvedFilterValue::Bare(s) => {
                FlakeValue::String(s.to_string())
            }
        }
    }
}

/// Built-in functions
///
/// `Hash` agrees with `Eq` over the whole value, fields included: a
/// `Lang { strict }` or `Datatype { strict }` computes a different answer in
/// each mode, so anything keyed by a function (the encoded bool-predicate
/// cache) must see the mode.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Function {
    // =========================================================================
    // Comparison operators
    // =========================================================================
    /// Equality (=)
    Eq,
    /// Not equal (!=)
    Ne,
    /// Less than (<)
    Lt,
    /// Less than or equal (<=)
    Le,
    /// Greater than (>)
    Gt,
    /// Greater than or equal (>=)
    Ge,

    // =========================================================================
    // Arithmetic operators
    // =========================================================================
    /// Addition (+)
    Add,
    /// Subtraction (-)
    Sub,
    /// Multiplication (*)
    Mul,
    /// Division (/)
    Div,
    /// Modulus (%)
    Mod,
    /// Unary negation (-)
    Negate,

    // =========================================================================
    // Logical operators
    // =========================================================================
    /// Logical AND
    And,
    /// Logical OR
    Or,
    /// Logical NOT
    Not,
    /// Logical XOR (Cypher `XOR`). Two-valued: `bool(a) ^ bool(b)`, matching the
    /// truthiness semantics of the `(a OR b) AND NOT(a AND b)` form it replaces.
    /// Cypher-only; never produced by SPARQL/JSON-LD lowering.
    Xor,
    /// IN expression (?x IN (1, 2, 3))
    In,
    /// NOT IN expression (?x NOT IN (1, 2, 3))
    NotIn,

    // =========================================================================
    // String functions
    // =========================================================================
    Strlen,
    Substr,
    Ucase,
    Lcase,
    Contains,
    StrStarts,
    StrEnds,
    Regex,
    Concat,
    StrBefore,
    StrAfter,
    Replace,
    Str,
    StrDt,
    StrLang,
    EncodeForUri,
    /// Cypher `replace(s, search, replacement)` — LITERAL replace-all (vs the
    /// regex [`Replace`]).
    ReplaceAll,
    /// Cypher `split(s, delim)` — split a string into a list (list-valued).
    Split,
    /// Cypher `trim` / `ltrim` / `rtrim` — strip leading/trailing whitespace.
    Trim,
    LTrim,
    RTrim,
    /// Cypher `left(s, n)` / `right(s, n)` — first / last `n` characters.
    Left,
    Right,

    // =========================================================================
    // Numeric functions
    // =========================================================================
    Abs,
    Round,
    Ceil,
    Floor,
    Rand,
    /// Cypher `sqrt(x)`.
    Sqrt,
    /// Cypher `sign(x)` — -1 / 0 / 1.
    Sign,
    /// Cypher `log(x)` — natural logarithm.
    Ln,
    /// Exponentiation (`x ^ y`).
    Pow,

    // =========================================================================
    // RDF term constructors
    // =========================================================================
    Iri,
    Bnode,

    // =========================================================================
    // DateTime functions
    // =========================================================================
    Now,
    /// Current UTC calendar date (Cypher's zero-arg `date()`; no SPARQL
    /// builtin maps here).
    Today,
    Year,
    Month,
    Day,
    Hours,
    Minutes,
    Seconds,
    Tz,
    Timezone,

    // =========================================================================
    // Type functions
    // =========================================================================
    IsIri,
    IsBlank,
    IsLiteral,
    IsNumeric,

    // =========================================================================
    // RDF term functions
    // =========================================================================
    /// `LANG(expr)` — the language tag of a literal (empty string if none).
    ///
    /// `strict` selects the SPARQL 1.1 §17.4.2.2 behavior for non-literal
    /// arguments: a type error (no value). The lenient form — Fluree's
    /// JSON-LD-surface behavior — returns `""` for IRIs/refs instead. The
    /// surface lowering picks the mode (SPARQL → strict, JSON-LD → lenient);
    /// see decision D-12 in `docs/audit/burn-down/ROADMAP.md` §4.
    Lang {
        strict: bool,
    },
    /// `DATATYPE(expr)` — the datatype IRI of a literal.
    ///
    /// `strict` selects the SPARQL 1.1 §17.4.2.3 behavior for non-literal
    /// arguments: a type error (no value). The lenient form preserves the
    /// deliberate JSON-LD-surface extension where `DATATYPE(<iri>)` reports
    /// the `@id` ref type. See decision D-12 in
    /// `docs/audit/burn-down/ROADMAP.md` §4.
    Datatype {
        strict: bool,
    },
    LangMatches,
    SameTerm,
    /// SPARQL 1.2 `SUBJECT(term)`: the subject of a triple term.
    TripleSubject,
    /// SPARQL 1.2 `PREDICATE(term)`: the predicate of a triple term.
    TriplePredicate,
    /// SPARQL 1.2 `OBJECT(term)`: the object of a triple term.
    TripleObject,
    /// SPARQL 1.2 `isTRIPLE(term)`.
    IsTriple,
    /// SPARQL 1.2 `TRIPLE(s, p, o)`: the triple term with those components.
    Triple,

    // =========================================================================
    // Fluree-specific functions
    // =========================================================================
    /// Transaction time of the matching flake (i64).
    T,
    /// Operation type of the matching flake in history queries — boolean
    /// (`true` = assert, `false` = retract). Mirrors `Flake.op` on disk;
    /// returns `None` for current-state scans.
    Op,

    // =========================================================================
    // Hash functions
    // =========================================================================
    Md5,
    Sha1,
    Sha256,
    Sha384,
    Sha512,

    // =========================================================================
    // UUID functions
    // =========================================================================
    Uuid,
    StrUuid,

    // =========================================================================
    // Vector/embedding similarity functions
    // =========================================================================
    DotProduct,
    CosineSimilarity,
    EuclideanDistance,

    // =========================================================================
    // Geospatial functions
    // =========================================================================
    GeofDistance,

    // =========================================================================
    // Fulltext scoring functions
    // =========================================================================
    Fulltext,

    // =========================================================================
    // Conditional functions
    // =========================================================================
    Bound,
    If,
    Coalesce,

    // =========================================================================
    // XSD datatype constructor (cast) functions — W3C SPARQL 1.1 §17.5
    // SPARQL-only: JSON-LD queries do not produce these (casts are a SPARQL concept).
    // =========================================================================
    XsdBoolean,
    XsdInteger,
    XsdFloat,
    XsdDouble,
    XsdDecimal,
    XsdString,
    XsdDateTime,
    XsdDate,
    XsdTime,
    /// Cypher `toFloat(x)`: `xsd:double(x)` with Cypher's string spellings.
    CypherToFloat,

    // =========================================================================
    // Path functions (Cypher shortestPath result values)
    // =========================================================================
    /// `length(p)` — hop count of a path value (`nodes - 1`).
    PathLength,

    // =========================================================================
    // List functions (Cypher list values)
    // =========================================================================
    /// `size(list|string)` — element count of a list or length of a string.
    Size,
    /// `head(list)` — first element (null if empty).
    Head,
    /// `last(list)` — last element (null if empty).
    Last,
    /// `tail(list)` — the list without its first element.
    Tail,
    /// `reverse(list|string)` — reversed list or string.
    Reverse,
    /// List constructor `[a, b, …]` — builds a list value from its arguments.
    MakeList,
    /// `nodes(path)` — the list of node refs along a path value.
    Nodes,
    /// `range(start, end[, step])` — inclusive integer list.
    Range,
    /// `pathPairs(path)` — consecutive node pairs `[[a,b],[b,c],…]` along a path
    /// value, each pair a two-element list. Drives per-edge aggregation (IC14).
    PathPairs,
    /// `list[index]` — element access (0-based; negative indexes from the end).
    /// Out-of-range / non-integer index / non-list → unbound (Cypher null).
    ListIndex,

    // =========================================================================
    // Cypher metadata functions
    // =========================================================================
    /// `labels(node)` — Cypher label strings from `rdf:type` assertions.
    Labels,
    /// `type(rel)` — relationship type string from `f:reifiesPredicate`.
    RelType,
    /// `startNode(rel)` / `endNode(rel)` — the relationship's start / end node
    /// ref, from `f:reifiesSubject` / `f:reifiesObject` on the reifier.
    StartNode,
    EndNode,
    /// `relationships(path)` — the list of relationship values along a path
    /// (one per hop), built from the path's nodes and per-hop predicates.
    Relationships,
    /// Construct a relationship value: `MakeRel(start, Const(Ref(predicate)), end)`
    /// → [`crate::binding::Binding::Rel`] (reifier = None). Internal; emitted by
    /// the var-length relationship-variable binding.
    MakeRel,
    /// Construct a path value: `MakePath(Const(Ref(predicate)), node0, …, nodeN)`
    /// → [`crate::binding::Binding::Path`] with every hop using `predicate`.
    /// Internal; emitted by the var-length path-variable binding.
    MakePath,
    /// Construct a multi-hop path value from interleaved nodes and per-hop
    /// relationship values: `MakePathHops(node0, rel1, node1, rel2, node2, …)`
    /// → [`crate::binding::Binding::Path`]. Each `rel` argument evaluates to a
    /// [`crate::binding::Binding::Rel`] (a `MakeRel` call or a bound edge
    /// annotation) already carrying the stored edge orientation. Internal;
    /// emitted by the fixed multi-hop path-variable binding.
    MakePathHops,
    /// `keys(node)` — the list of a node's data-property keys (local names),
    /// excluding `rdf:type`, the `f:reifies*` bundle, and relationship (ref)
    /// edges. Produces a [`crate::binding::Binding::List`] of strings.
    Keys,
    /// `properties(node)` — a map of a node's data properties (`{key: value}`),
    /// using the same exclusions as [`Function::Keys`]. Produces a
    /// [`crate::binding::Binding::Map`].
    Properties,

    // =========================================================================
    // Custom/unknown function
    // =========================================================================
    Custom(String),
}

impl Function {
    /// Whether this function looks facts up in the active graph, where every
    /// other function computes from its arguments alone. An unknown function
    /// is taken to.
    pub fn reads_dataset(&self) -> bool {
        match self {
            Function::Fulltext
            | Function::Labels
            | Function::Keys
            | Function::Properties
            | Function::RelType
            | Function::StartNode
            | Function::EndNode
            | Function::Custom(_) => true,
            Function::Eq
            | Function::Ne
            | Function::Lt
            | Function::Le
            | Function::Gt
            | Function::Ge
            | Function::Add
            | Function::Sub
            | Function::Mul
            | Function::Div
            | Function::Mod
            | Function::Negate
            | Function::And
            | Function::Or
            | Function::Not
            | Function::Xor
            | Function::In
            | Function::NotIn
            | Function::Strlen
            | Function::Substr
            | Function::Ucase
            | Function::Lcase
            | Function::Contains
            | Function::StrStarts
            | Function::StrEnds
            | Function::Regex
            | Function::Concat
            | Function::StrBefore
            | Function::StrAfter
            | Function::Replace
            | Function::Str
            | Function::TripleSubject
            | Function::TriplePredicate
            | Function::TripleObject
            | Function::IsTriple
            | Function::Triple
            | Function::StrDt
            | Function::StrLang
            | Function::EncodeForUri
            | Function::ReplaceAll
            | Function::Split
            | Function::Trim
            | Function::LTrim
            | Function::RTrim
            | Function::Left
            | Function::Right
            | Function::Abs
            | Function::Round
            | Function::Ceil
            | Function::Floor
            | Function::Rand
            | Function::Sqrt
            | Function::Sign
            | Function::Ln
            | Function::Pow
            | Function::Iri
            | Function::Bnode
            | Function::Now
            | Function::Today
            | Function::Year
            | Function::Month
            | Function::Day
            | Function::Hours
            | Function::Minutes
            | Function::Seconds
            | Function::Tz
            | Function::Timezone
            | Function::IsIri
            | Function::IsBlank
            | Function::IsLiteral
            | Function::IsNumeric
            | Function::Lang { .. }
            | Function::Datatype { .. }
            | Function::LangMatches
            | Function::SameTerm
            | Function::T
            | Function::Op
            | Function::Md5
            | Function::Sha1
            | Function::Sha256
            | Function::Sha384
            | Function::Sha512
            | Function::Uuid
            | Function::StrUuid
            | Function::DotProduct
            | Function::CosineSimilarity
            | Function::EuclideanDistance
            | Function::GeofDistance
            | Function::Bound
            | Function::If
            | Function::Coalesce
            | Function::XsdBoolean
            | Function::XsdInteger
            | Function::XsdFloat
            | Function::XsdDouble
            | Function::XsdDecimal
            | Function::XsdString
            | Function::XsdDateTime
            | Function::XsdDate
            | Function::XsdTime
            | Function::CypherToFloat
            | Function::PathLength
            | Function::Size
            | Function::Head
            | Function::Last
            | Function::Tail
            | Function::Reverse
            | Function::MakeList
            | Function::Nodes
            | Function::Range
            | Function::PathPairs
            | Function::ListIndex
            | Function::Relationships
            | Function::MakeRel
            | Function::MakePath
            | Function::MakePathHops => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `STRDT` of two constants folds into a typed bound only for a datatype
    /// whose `=` is identity of terms, its datatype a string or `IRI(…)`.
    #[test]
    fn typed_string_literal_folds_only_term_identity_datatypes() {
        use fluree_vocab::{fluree, geo, rdf, xsd};
        let c = |s: &str| Expression::Const(FlakeValue::String(s.into()));
        let strdt = |value: &str, datatype: Expression| Expression::Call {
            func: Function::StrDt,
            args: vec![c(value), datatype],
        };
        let iri = |s: &str| Expression::Call {
            func: Function::Iri,
            args: vec![c(s)],
        };
        let custom = "http://example.org/T";
        assert_eq!(
            strdt("x", c(custom)).as_typed_string_literal(),
            Some(("x", custom))
        );
        assert_eq!(
            strdt("x", iri(custom)).as_typed_string_literal(),
            Some(("x", custom))
        );
        for datatype in [xsd::ANY_URI, xsd::TOKEN, "T"] {
            assert!(
                strdt("x", c(datatype)).as_typed_string_literal().is_some(),
                "{datatype}"
            );
        }
        for (value, datatype) in [
            ("x", xsd::STRING),
            ("5", xsd::INTEGER),
            ("5.5", xsd::DECIMAL),
            ("2026-01-01", xsd::DATE),
            ("true", xsd::BOOLEAN),
            ("x", rdf::LANG_STRING),
            (r#"{"a":1}"#, rdf::JSON),
            ("POLYGON((0 0, 1 0, 1 1, 0 0))", geo::WKT_LITERAL),
            ("x", fluree::FULL_TEXT),
            ("x", "not an iri"),
        ] {
            assert_eq!(
                strdt(value, c(datatype)).as_typed_string_literal(),
                None,
                "{datatype}"
            );
        }
        // Not two constants.
        let var = Expression::Call {
            func: Function::StrDt,
            args: vec![Expression::Var(VarId(0)), c(custom)],
        };
        assert_eq!(var.as_typed_string_literal(), None);
    }

    #[test]
    fn substitute_var_reports_a_miss_inside_an_exists() {
        let path = Pattern::PropertyPath(crate::ir::PropertyPathPattern::new(
            crate::ir::Ref::Var(VarId(1)),
            fluree_db_core::Sid::new(100, "feature"),
            crate::ir::PathModifier::OneOrMore,
            crate::ir::Ref::Sid(fluree_db_core::Sid::new(100, "p1")),
        ));
        let mut expr = Expression::Exists {
            patterns: vec![path],
            negated: false,
        };
        assert!(!expr.substitute_var(VarId(1), VarId(0)));
        assert!(expr.referenced_vars().contains(&VarId(1)));

        // A plain expression renames cleanly.
        let mut plain = Expression::Call {
            func: Function::Eq,
            args: vec![Expression::Var(VarId(1)), Expression::Var(VarId(0))],
        };
        assert!(plain.substitute_var(VarId(1), VarId(2)));
        assert_eq!(plain.referenced_vars(), vec![VarId(2), VarId(0)]);
    }

    #[test]
    fn test_filter_expr_is_range_safe() {
        // Range-safe: ?x > 10
        let expr = Expression::gt(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(10)),
        );
        assert!(expr.is_range_safe());

        // Range-safe: AND of range-safe
        let and_expr = Expression::and(vec![
            Expression::ge(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(18)),
            ),
            Expression::lt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(65)),
            ),
        ]);
        assert!(and_expr.is_range_safe());

        // Not range-safe: OR
        let or_expr = Expression::or(vec![Expression::eq(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(1)),
        )]);
        assert!(!or_expr.is_range_safe());
    }
}
