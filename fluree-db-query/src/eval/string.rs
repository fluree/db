//! String function implementations
//!
//! Implements SPARQL string functions: STR, LANG, LCASE, UCASE, STRLEN,
//! CONTAINS, STRSTARTS, STRENDS, REGEX, CONCAT, STRBEFORE, STRAFTER,
//! REPLACE, SUBSTR, ENCODE_FOR_URI, STRDT, STRLANG

use crate::binding::{Binding, RowAccess};
use crate::context::ExecutionContext;
use crate::error::{QueryError, Result};
use crate::ir::Expression;
use fluree_db_core::FlakeValue;
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use regex::NoExpand;
use std::borrow::Cow;
use std::sync::Arc;

use super::helpers::{build_regex_with_flags, check_arity};
use super::value::ComparableValue;
use crate::parse::UnresolvedDatatypeConstraint;

fn anchored_literal_regex_prefix<'a>(pattern: &'a str, flags: &str) -> Option<&'a str> {
    if !flags.is_empty() {
        return None;
    }
    let prefix = pattern.strip_prefix('^')?;
    if prefix.is_empty() {
        return None;
    }
    if prefix.bytes().any(|b| {
        matches!(
            b,
            b'.' | b'+'
                | b'*'
                | b'?'
                | b'('
                | b')'
                | b'['
                | b']'
                | b'{'
                | b'}'
                | b'|'
                | b'\\'
                | b'^'
                | b'$'
        )
    }) {
        return None;
    }
    Some(prefix)
}

/// Extract the language tag from a binding, if present.
/// Returns Some(lang) for language-tagged literals, None otherwise.
/// Handles both materialized (`Lit`) and binary-store (`EncodedLit`) bindings.
fn extract_lang_tag<R: RowAccess>(
    expr: &Expression,
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Option<Arc<str>> {
    if let Expression::Var(var_id) = expr {
        match row.get(*var_id) {
            Some(Binding::Lit { dtc, .. }) => {
                // Clone the constraint's existing Arc rather than
                // re-allocating from the &str view.
                if let fluree_db_core::DatatypeConstraint::LangTag(tag) = dtc {
                    return Some(Arc::clone(tag));
                }
                return None;
            }
            Some(Binding::EncodedLit { lang_id, .. }) => {
                // Memoized per query (LangTagCache) — one store meta-decode
                // per distinct id instead of a String + Arc allocation pair
                // per row.
                return ctx.and_then(|c| c.lang_tag_for_id(*lang_id));
            }
            _ => {}
        }
    }
    None
}

/// Wrap a string result with an optional language tag.
/// If lang is Some, returns TypedLiteral with the language tag.
/// Otherwise returns a plain String.
fn string_with_lang(s: &str, lang: Option<Arc<str>>) -> ComparableValue {
    match lang {
        Some(tag) => ComparableValue::TypedLiteral {
            val: FlakeValue::String(s.to_string()),
            dtc: Some(UnresolvedDatatypeConstraint::LangTag(tag)),
        },
        None => ComparableValue::String(Arc::from(s)),
    }
}

pub fn eval_str<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 1, "STR")?;
    if let Expression::Var(var_id) = &args[0] {
        // A late-materialized subject resolves once per distinct id per
        // query; the memoized string is exactly what the generic path below
        // produces for it (see `ExecutionContext::subject_iri_str_memo`).
        if let (Some(ctx), Some(crate::binding::Binding::EncodedSid { s_id, .. })) =
            (ctx, row.get(*var_id))
        {
            let s_id = *s_id;
            let memo = ctx.subject_iri_str_memo(s_id, || {
                // The generic path below, verbatim: an encoded subject
                // evaluates to `ComparableValue::Iri` (one dictionary walk
                // and one string build per call), a materialized one to `Sid`.
                let v = args[0].eval_to_comparable(row, Some(ctx)).ok().flatten()?;
                let s = match &v {
                    ComparableValue::Sid(..) => {
                        v.into_string_value_with_namespaces(Some(ctx.namespaces()))
                    }
                    _ => v.into_string_value(),
                };
                match s {
                    Some(ComparableValue::String(s)) => Some(s),
                    _ => None,
                }
            });
            if let Some(iri) = memo {
                return Ok(Some(ComparableValue::String(iri)));
            }
        }
    }
    let val = args[0].eval_to_comparable(row, ctx)?;
    Ok(val.and_then(|v| match &v {
        ComparableValue::Sid(..) => {
            // Expand SID to full IRI using namespace codes from execution context.
            // Per W3C SPARQL spec, STR() on an IRI must return the full IRI string.
            let namespaces = ctx.map(ExecutionContext::namespaces);
            v.into_string_value_with_namespaces(namespaces)
        }
        _ => v.into_string_value(),
    }))
}

/// `LANG` of a binding, read from its tag without materializing the value.
fn lang_of_binding(
    binding: Option<&Binding>,
    ctx: Option<&ExecutionContext<'_>>,
    strict: bool,
) -> Result<Option<ComparableValue>> {
    let tag = match binding {
        Some(Binding::Lit { dtc, .. }) => dtc
            .lang_tag()
            .map(std::string::ToString::to_string)
            .unwrap_or_default(),
        Some(Binding::EncodedLit { lang_id, .. }) => {
            if let Some(store) = ctx.and_then(|c| c.binary_store().map(Arc::as_ref)) {
                store
                    .decode_meta(*lang_id, fluree_db_core::list_index::NONE)
                    .and_then(|m| m.lang)
                    .unwrap_or_default()
            } else {
                String::new()
            }
        }
        // SPARQL §17.4.2.2: LANG of a non-literal (IRI/ref, bnode) or an
        // unbound variable is a type error → no value.
        _ if strict => return Ok(None),
        _ => String::new(),
    };
    Ok(Some(ComparableValue::String(Arc::from(tag))))
}

/// `strict` selects the SPARQL behavior for non-literal arguments: a type
/// error, evaluated as "no value" (`Ok(None)`) so a FILTER excludes the row
/// and a project-expression/BIND leaves the variable unbound (§17.2/§18.5).
/// The lenient (JSON-LD surface) mode keeps the historical behavior of
/// returning `""` for any non-literal. See decision D-12.
pub fn eval_lang<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
    strict: bool,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 1, "LANG")?;
    // Fast path: a bare variable reads the binding's language tag directly,
    // without materializing the value.
    if let Expression::Var(var_id) = &args[0] {
        return lang_of_binding(row.get(*var_id), ctx, strict);
    }
    // A term accessor binds its component the way a variable is bound.
    if let Expression::Call {
        func:
            func @ (crate::ir::Function::TripleSubject
            | crate::ir::Function::TriplePredicate
            | crate::ir::Function::TripleObject),
        args: inner,
    } = &args[0]
    {
        if let Some(binding) = crate::eval::rdf::term_component_binding(func, inner, row, ctx)? {
            return lang_of_binding(Some(&binding), ctx, strict);
        }
    }
    // General case: evaluate the argument expression and read the tag off the
    // resulting value (only lang-tagged strings carry one).
    let tag: Arc<str> = match args[0].eval_to_comparable(row, ctx)? {
        Some(ComparableValue::TypedLiteral {
            dtc: Some(fluree_vocab::UnresolvedDatatypeConstraint::LangTag(tag)),
            ..
        }) => tag,
        Some(ComparableValue::Sid(_) | ComparableValue::Iri(_)) if strict => return Ok(None),
        None if strict => return Ok(None),
        _ => Arc::from(""),
    };
    Ok(Some(ComparableValue::String(tag)))
}

pub fn eval_lcase<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 1, "LCASE")?;
    let lang = extract_lang_tag(&args[0], row, ctx);
    match args[0].eval_to_comparable(row, ctx)? {
        Some(v) => match v.as_str() {
            Some(s) => Ok(Some(string_with_lang(&s.to_lowercase(), lang))),
            None => Err(QueryError::InvalidFilter(
                "LCASE requires a string argument".to_string(),
            )),
        },
        None => Ok(None),
    }
}

pub fn eval_ucase<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 1, "UCASE")?;
    let lang = extract_lang_tag(&args[0], row, ctx);
    match args[0].eval_to_comparable(row, ctx)? {
        Some(v) => match v.as_str() {
            Some(s) => Ok(Some(string_with_lang(&s.to_uppercase(), lang))),
            None => Err(QueryError::InvalidFilter(
                "UCASE requires a string argument".to_string(),
            )),
        },
        None => Ok(None),
    }
}

pub fn eval_strlen<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 1, "STRLEN")?;
    match args[0].eval_to_comparable(row, ctx)? {
        Some(v) => match v.as_str() {
            Some(s) => {
                // ASCII fast-path: len() is O(1) and equals char count for ASCII
                let len = if s.is_ascii() {
                    s.len()
                } else {
                    s.chars().count()
                };
                Ok(Some(ComparableValue::Long(len as i64)))
            }
            None => Err(QueryError::InvalidFilter(
                "STRLEN requires a string argument".to_string(),
            )),
        },
        None => Ok(None),
    }
}

pub fn eval_contains<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 2, "CONTAINS")?;
    let haystack = args[0].eval_to_comparable(row, ctx)?;
    let needle = args[1].eval_to_comparable(row, ctx)?;
    let (Some(haystack), Some(needle)) = (haystack, needle) else {
        return Ok(None);
    };
    match (haystack.string_arg(), needle.string_arg()) {
        (Some(h), Some(n)) => Ok(Some(ComparableValue::Bool(h.contains(n)))),
        _ => Err(QueryError::InvalidFilter(
            "CONTAINS requires string arguments".to_string(),
        )),
    }
}

pub fn eval_str_starts<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 2, "STRSTARTS")?;
    let haystack = args[0].eval_to_comparable(row, ctx)?;
    let prefix = args[1].eval_to_comparable(row, ctx)?;
    let (Some(haystack), Some(prefix)) = (haystack, prefix) else {
        return Ok(None);
    };
    match (haystack.string_arg(), prefix.string_arg()) {
        (Some(h), Some(p)) => Ok(Some(ComparableValue::Bool(h.starts_with(p)))),
        _ => Err(QueryError::InvalidFilter(
            "STRSTARTS requires string arguments".to_string(),
        )),
    }
}

pub fn eval_str_ends<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 2, "STRENDS")?;
    let haystack = args[0].eval_to_comparable(row, ctx)?;
    let suffix = args[1].eval_to_comparable(row, ctx)?;
    let (Some(haystack), Some(suffix)) = (haystack, suffix) else {
        return Ok(None);
    };
    match (haystack.string_arg(), suffix.string_arg()) {
        (Some(h), Some(s)) => Ok(Some(ComparableValue::Bool(h.ends_with(s)))),
        _ => Err(QueryError::InvalidFilter(
            "STRENDS requires string arguments".to_string(),
        )),
    }
}

pub fn eval_regex<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    if args.len() < 2 {
        return Err(QueryError::InvalidFilter(
            "REGEX requires 2-3 arguments".to_string(),
        ));
    }
    let text = args[0].eval_to_comparable(row, ctx)?;
    let pattern = args[1].eval_to_comparable(row, ctx)?;
    let flags = if args.len() > 2 {
        match args[2].eval_to_comparable(row, ctx)? {
            Some(v) => v
                .as_str()
                .map(std::string::ToString::to_string)
                .ok_or_else(|| {
                    QueryError::InvalidFilter("REGEX flags must be a string".to_string())
                })?,
            None => return Ok(None),
        }
    } else {
        String::new()
    };

    let (Some(text), Some(pattern)) = (text, pattern) else {
        return Ok(None);
    };
    match (text.string_arg(), pattern.string_arg()) {
        (Some(t), Some(p)) => {
            if let Some(prefix) = anchored_literal_regex_prefix(p, &flags) {
                return Ok(Some(ComparableValue::Bool(t.starts_with(prefix))));
            }
            let re = build_regex_with_flags(p, &flags)?;
            if let Some(ctx) = ctx {
                ctx.tracker.consume_fuel(1)?;
            }
            Ok(Some(ComparableValue::Bool(re.is_match(t))))
        }
        _ => Err(QueryError::InvalidFilter(
            "REGEX requires string arguments".to_string(),
        )),
    }
}

pub fn eval_concat<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    let mut result = String::new();
    // Per W3C: preserve language tag only if ALL args have the same tag
    let mut common_lang: Option<Option<Arc<str>>> = None;
    for arg in args {
        // CONCAT requires string arguments (§17.4.3.5). A non-string bound value
        // (e.g. an xsd:integer) or an unbound argument is a type error, so the
        // whole result is unbound — not silently skipped/coerced (concat02).
        let Some(val) = arg.eval_to_comparable(row, ctx)? else {
            return Ok(None);
        };
        // §17.4.3.5: CONCAT accepts only strings (`string_arg`'s accept-set).
        // An IRI or a literal of another datatype (both of which `as_str()`
        // would expose) is a type error → the whole result is unbound.
        let Some(s) = val.string_arg() else {
            return Ok(None);
        };
        // The language tag can live on the VALUE itself (a constant `"a"@en`,
        // a STRLANG/REPLACE result — both `TypedLiteral{LangTag}`) or only on
        // the raw BINDING (the Var fast paths `extract_lang_tag` reads).
        // Prefer the value's own tag, then fall back to the binding's —
        // reading only the binding dropped the tag for constant/computed
        // args, so `CONCAT("a"@en, "b"@en)` came back plain instead of @en.
        let value_lang = match &val {
            ComparableValue::TypedLiteral {
                dtc: Some(UnresolvedDatatypeConstraint::LangTag(t)),
                ..
            } => Some(Arc::clone(t)),
            _ => None,
        };
        let lang = value_lang.or_else(|| extract_lang_tag(arg, row, ctx));
        match &common_lang {
            None => common_lang = Some(lang),
            // RDF 1.1 language tags compare case-insensitively; the first
            // argument's spelling is kept for the result.
            Some(Some(prev)) => match &lang {
                Some(l) if prev.eq_ignore_ascii_case(l) => {}
                _ => common_lang = Some(None), // mismatch → no tag
            },
            Some(None) => {}
        }
        result.push_str(s);
    }
    let lang = common_lang.flatten();
    Ok(Some(string_with_lang(&result, lang)))
}

/// Extract the `(string content, language tag)` of a STRBEFORE/STRAFTER argument.
///
/// Returns `None` when the argument is unbound or not a string-typed literal
/// (e.g. a number or IRI) — both cases make the function raise a type error,
/// which demotes to an unbound result. The language tag comes from a
/// language-tagged `TypedLiteral` value (constants) or, for variable bindings
/// that materialize as a plain string, from [`extract_lang_tag`].
fn str_arg_and_lang<R: RowAccess>(
    expr: &Expression,
    value: Option<ComparableValue>,
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Option<(Arc<str>, Option<Arc<str>>)> {
    match value? {
        // Common case: a variable-bound string already holds an `Arc<str>`,
        // so this is a zero-copy move.
        ComparableValue::String(s) => Some((s, extract_lang_tag(expr, row, ctx))),
        ComparableValue::TypedLiteral {
            val: FlakeValue::String(s) | FlakeValue::Json(s),
            dtc,
        } => match dtc {
            Some(UnresolvedDatatypeConstraint::LangTag(tag)) => Some((Arc::from(s), Some(tag))),
            // A datatype that does not read as text (e.g. `STRDT("x","ex:dt")`)
            // is not a valid STRBEFORE/STRAFTER argument per SPARQL 1.1 — raise
            // a type error (→ unbound) rather than treating it as a string.
            dtc if !super::value::reads_as_text(dtc.as_ref()) => None,
            // Simple literal, `xsd:string`, or a text datatype: no language tag.
            _ => Some((Arc::from(s), extract_lang_tag(expr, row, ctx))),
        },
        _ => None,
    }
}

/// SPARQL 1.1 §17.4.3.5 argument compatibility for STRBEFORE/STRAFTER.
///
/// The search string (`arg2`) is compatible when it is a simple literal /
/// `xsd:string` (no language tag), or when it shares `arg1`'s language tag.
/// An incompatible pair raises a type error (→ unbound).
fn args_compatible(lang1: &Option<Arc<str>>, lang2: &Option<Arc<str>>) -> bool {
    match lang2 {
        None => true,
        // RDF 1.1 language tags compare case-insensitively (`@en` == `@EN`).
        Some(l2) => lang1
            .as_deref()
            .is_some_and(|l1| l1.eq_ignore_ascii_case(l2)),
    }
}

pub fn eval_str_before<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 2, "STRBEFORE")?;
    let arg1 = args[0].eval_to_comparable(row, ctx)?;
    let arg2 = args[1].eval_to_comparable(row, ctx)?;
    let (Some((s, lang1)), Some((sub, lang2))) = (
        str_arg_and_lang(&args[0], arg1, row, ctx),
        str_arg_and_lang(&args[1], arg2, row, ctx),
    ) else {
        return Ok(None);
    };
    if !args_compatible(&lang1, &lang2) {
        return Ok(None);
    }
    match s.find(sub.as_ref()) {
        // Found (including the empty search string, found at position 0):
        // the result carries arg1's language tag.
        Some(pos) => Ok(Some(string_with_lang(&s[..pos], lang1))),
        // Not found: a plain empty simple literal (no language tag).
        None => Ok(Some(ComparableValue::String(Arc::from("")))),
    }
}

pub fn eval_str_after<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 2, "STRAFTER")?;
    let arg1 = args[0].eval_to_comparable(row, ctx)?;
    let arg2 = args[1].eval_to_comparable(row, ctx)?;
    let (Some((s, lang1)), Some((sub, lang2))) = (
        str_arg_and_lang(&args[0], arg1, row, ctx),
        str_arg_and_lang(&args[1], arg2, row, ctx),
    ) else {
        return Ok(None);
    };
    if !args_compatible(&lang1, &lang2) {
        return Ok(None);
    }
    match s.find(sub.as_ref()) {
        // Found (the empty search string matches at 0 → the whole string):
        // the result carries arg1's language tag.
        Some(pos) => Ok(Some(string_with_lang(&s[pos + sub.len()..], lang1))),
        // Not found: a plain empty simple literal (no language tag).
        None => Ok(Some(ComparableValue::String(Arc::from("")))),
    }
}

/// Translate an XPath `fn:replace` replacement string (SPARQL 1.1 §17.4.3.15)
/// into the `regex` crate's expansion syntax.
///
/// `$N` is group N, `\$` a literal `$` and `\\` a literal backslash. A
/// multi-digit `$N` above `groups` gives up trailing digits as literals.
/// `${name}` keeps its `regex` meaning, any other `$` is a literal, and the
/// rest is passed through unchanged.
fn xpath_replacement(replacement: &str, groups: usize) -> Cow<'_, str> {
    if !replacement.contains(['$', '\\']) {
        return Cow::Borrowed(replacement);
    }
    let mut out = String::with_capacity(replacement.len());
    let mut chars = replacement.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => match chars.next_if(|&n| n == '$' || n == '\\') {
                Some('$') => out.push_str("$$"),
                _ => out.push('\\'),
            },
            // `$$` is already a literal `$` for `regex`; keep the pair whole.
            '$' if chars.next_if_eq(&'$').is_some() => out.push_str("$$"),
            '$' => {
                let Some(first) = chars.next_if(char::is_ascii_digit) else {
                    // Only `${name}` keeps its `regex` meaning. Any other `$` is
                    // text, so it can't name a group that isn't there.
                    let named = chars.peek() == Some(&'{');
                    out.push_str(if named { "$" } else { "$$" });
                    continue;
                };
                let mut group = first.to_digit(10).unwrap_or_default() as usize;
                while let Some(digit) = chars.peek().and_then(|d| d.to_digit(10)) {
                    let longer = group.saturating_mul(10).saturating_add(digit as usize);
                    if longer > groups {
                        break;
                    }
                    group = longer;
                    chars.next();
                }
                // Braced, so a following letter or `_` is not read as a name.
                out.push_str(&format!("${{{group}}}"));
            }
            c => out.push(c),
        }
    }
    Cow::Owned(out)
}

pub fn eval_replace<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    if args.len() < 3 {
        return Err(QueryError::InvalidFilter(
            "REPLACE requires 3-4 arguments".to_string(),
        ));
    }
    let lang = extract_lang_tag(&args[0], row, ctx);
    let input = args[0].eval_to_comparable(row, ctx)?;
    let pattern = args[1].eval_to_comparable(row, ctx)?;
    let replacement = args[2].eval_to_comparable(row, ctx)?;
    let flags = if args.len() > 3 {
        match args[3].eval_to_comparable(row, ctx)? {
            Some(v) => v
                .as_str()
                .map(std::string::ToString::to_string)
                .ok_or_else(|| {
                    QueryError::InvalidFilter("REPLACE flags must be a string".to_string())
                })?,
            None => return Ok(None),
        }
    } else {
        String::new()
    };

    match (
        input.as_ref().and_then(ComparableValue::string_arg),
        pattern.as_ref().and_then(ComparableValue::string_arg),
        replacement.as_ref().and_then(ComparableValue::string_arg),
    ) {
        (Some(s), Some(p), Some(r)) => {
            let re = build_regex_with_flags(p, &flags)?;
            if let Some(ctx) = ctx {
                ctx.tracker.consume_fuel(1)?;
            }
            let replaced = if flags.contains('q') {
                re.replace_all(s, NoExpand(r))
            } else {
                let replacement = xpath_replacement(r, re.captures_len() - 1);
                re.replace_all(s, replacement.as_ref())
            };
            Ok(Some(string_with_lang(&replaced, lang)))
        }
        _ => Ok(None),
    }
}

pub fn eval_substr<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    if args.len() < 2 || args.len() > 3 {
        return Err(QueryError::InvalidFilter(
            "SUBSTR requires 2-3 arguments".to_string(),
        ));
    }
    let lang = extract_lang_tag(&args[0], row, ctx);
    let input = args[0].eval_to_comparable(row, ctx)?;
    let start = args[1].eval_to_comparable(row, ctx)?;
    let length = if args.len() > 2 {
        args[2].eval_to_comparable(row, ctx)?
    } else {
        None
    };

    let s = match input.as_ref().and_then(ComparableValue::string_arg) {
        Some(s) => s,
        None if input.is_none() => return Ok(None),
        None => {
            return Err(QueryError::InvalidFilter(
                "SUBSTR requires a string as first argument".to_string(),
            ))
        }
    };

    let start_1 = match start {
        Some(ComparableValue::Long(n)) => n,
        None => return Ok(None),
        _ => {
            return Err(QueryError::InvalidFilter(
                "SUBSTR requires an integer as second argument".to_string(),
            ))
        }
    };

    let start_0 = if start_1 < 1 {
        0
    } else {
        (start_1 - 1) as usize
    };

    // ASCII fast-path: byte indexing is safe and avoids Vec<char> allocation
    if s.is_ascii() {
        let byte_count = s.len();
        if start_0 >= byte_count {
            return Ok(Some(ComparableValue::String(Arc::from(""))));
        }
        let result = match length {
            Some(ComparableValue::Long(len)) if len > 0 => {
                let end = (start_0 + (len as usize)).min(byte_count);
                &s[start_0..end]
            }
            Some(ComparableValue::Long(_)) => "",
            None => &s[start_0..],
            Some(_) => {
                return Err(QueryError::InvalidFilter(
                    "SUBSTR requires an integer as third argument".to_string(),
                ))
            }
        };
        return Ok(Some(string_with_lang(result, lang)));
    }

    // Multi-byte path: use character-based indexing per W3C SPARQL spec
    let chars: Vec<char> = s.chars().collect();
    let char_count = chars.len();

    if start_0 >= char_count {
        return Ok(Some(ComparableValue::String(Arc::from(""))));
    }

    let result: String = match length {
        Some(ComparableValue::Long(len)) if len > 0 => {
            let end = (start_0 + (len as usize)).min(char_count);
            chars[start_0..end].iter().collect()
        }
        Some(ComparableValue::Long(_)) => String::new(),
        None => chars[start_0..].iter().collect(),
        Some(_) => {
            return Err(QueryError::InvalidFilter(
                "SUBSTR requires an integer as third argument".to_string(),
            ))
        }
    };
    Ok(Some(string_with_lang(&result, lang)))
}

/// `fn:encode-for-uri` escapes everything but the RFC 3986 unreserved characters.
const ENCODE_FOR_URI_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

pub fn eval_encode_for_uri<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 1, "ENCODE_FOR_URI")?;
    match args[0].eval_to_comparable(row, ctx)? {
        Some(v) => match v.as_str() {
            Some(s) => Ok(Some(ComparableValue::String(Arc::from(
                utf8_percent_encode(s, ENCODE_FOR_URI_SET).to_string(),
            )))),
            None => Err(QueryError::InvalidFilter(
                "ENCODE_FOR_URI requires a string argument".to_string(),
            )),
        },
        None => Ok(None),
    }
}

pub fn eval_str_dt<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 2, "STRDT")?;
    // Per W3C SPARQL spec: STRDT requires a simple literal (no language tag,
    // no existing datatype). If the variable binding has a language tag, error.
    if let Expression::Var(var_id) = &args[0] {
        if let Some(Binding::Lit { dtc, .. }) = row.get(*var_id) {
            if dtc.lang_tag().is_some() {
                return Ok(None); // language-tagged → type error → unbound
            }
        }
    }
    let val = args[0].eval_to_comparable(row, ctx)?;
    let dt = args[1].eval_to_comparable(row, ctx)?;
    match (val, dt) {
        (Some(ComparableValue::String(s)), Some(dt_val)) => {
            // The datatype argument usually arrives as a Sid — a constant IRI
            // in expression position lowers through the IRI encoder — which
            // `as_str()` deliberately does not expose. Decode it back to the
            // full IRI; without it the constructed literal silently lost its
            // datatype (DATATYPE(STRDT(?x, xsd:integer)) came back unbound
            // and the EBV/equality paths saw a plain string).
            let dt_iri: Option<Arc<str>> = match &dt_val {
                ComparableValue::Sid(sid) => ctx.and_then(|c| c.decode_sid(sid)).map(Arc::from),
                other => other.as_str().map(Arc::from),
            };
            // Any IRI is a datatype (§17.4.2.9), one in a namespace the ledger
            // has never seen included, and so is a name with no scheme, which
            // every write path stores as one. Anything else is a type error:
            // the value is unbound, and a transaction's strict WHERE refuses
            // it, since the literal could not be stored.
            let Some(dt_iri) =
                dt_iri.filter(|iri| fluree_db_core::graph_registry::is_iri_reference(iri))
            else {
                if ctx.is_some_and(|c| c.strict_bind_errors) {
                    return Err(QueryError::InvalidExpression(format!(
                        "STRDT's datatype must be an IRI, not {dt_val:?}"
                    )));
                }
                return Ok(None);
            };
            // A JSON value is stored canonical, so the literal is built in its
            // canonical form, the term a write of it stores:
            // `STRDT("[1, 2]", rdf:JSON)` is the stored `[1,2]`, compared or
            // bound. Text that is not JSON stays a string.
            let val = if dt_iri.as_ref() == fluree_vocab::rdf::JSON {
                fluree_db_core::coerce::coerce_string_value(&s, &dt_iri)
                    .ok()
                    .filter(|v| matches!(v, FlakeValue::Json(_)))
                    .unwrap_or_else(|| FlakeValue::String(s.to_string()))
            } else {
                FlakeValue::String(s.to_string())
            };
            Ok(Some(ComparableValue::TypedLiteral {
                val,
                dtc: Some(UnresolvedDatatypeConstraint::Explicit(dt_iri)),
            }))
        }
        (Some(_), Some(_)) => Ok(None),
        _ => Ok(None),
    }
}

pub fn eval_str_lang<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 2, "STRLANG")?;
    // Per W3C SPARQL spec: STRLANG requires a simple literal (no language tag).
    if let Expression::Var(var_id) = &args[0] {
        if let Some(Binding::Lit { dtc, .. }) = row.get(*var_id) {
            if dtc.lang_tag().is_some() {
                return Ok(None); // language-tagged → type error → unbound
            }
        }
    }
    let val = args[0].eval_to_comparable(row, ctx)?;
    let lang = args[1].eval_to_comparable(row, ctx)?;
    match (val, lang) {
        (Some(ComparableValue::String(s)), Some(lang_val)) => {
            Ok(Some(ComparableValue::TypedLiteral {
                val: FlakeValue::String(s.to_string()),
                dtc: lang_val
                    .as_str()
                    .map(|s| UnresolvedDatatypeConstraint::LangTag(Arc::from(s))),
            }))
        }
        (Some(_), Some(_)) => Ok(None),
        _ => Ok(None),
    }
}

/// Cypher `replace(original, search, replacement)` — LITERAL (non-regex)
/// replace-all of every occurrence of `search`.
pub fn eval_replace_all<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 3, "replace")?;
    let lang = extract_lang_tag(&args[0], row, ctx);
    let input = args[0].eval_to_comparable(row, ctx)?;
    let search = args[1].eval_to_comparable(row, ctx)?;
    let replacement = args[2].eval_to_comparable(row, ctx)?;
    match (
        input.as_ref().and_then(ComparableValue::as_str),
        search.as_ref().and_then(ComparableValue::as_str),
        replacement.as_ref().and_then(ComparableValue::as_str),
    ) {
        (Some(s), Some(from), Some(to)) => {
            if let Some(ctx) = ctx {
                ctx.tracker.consume_fuel(1)?;
            }
            // Empty search would loop forever in some implementations; std's
            // replace handles it (inserts between chars), but Cypher returns the
            // input unchanged for an empty search.
            let out = if from.is_empty() {
                s.to_string()
            } else {
                s.replace(from, to)
            };
            Ok(Some(string_with_lang(&out, lang)))
        }
        _ if input.is_none() || search.is_none() || replacement.is_none() => Ok(None),
        _ => Err(QueryError::InvalidFilter(
            "replace() requires string arguments".to_string(),
        )),
    }
}

/// Cypher `trim` / `ltrim` / `rtrim` — strip surrounding whitespace.
pub fn eval_trim<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
    side: TrimSide,
) -> Result<Option<ComparableValue>> {
    let name = side.fn_name();
    check_arity(args, 1, name)?;
    let lang = extract_lang_tag(&args[0], row, ctx);
    match args[0].eval_to_comparable(row, ctx)? {
        Some(v) => match v.as_str() {
            Some(s) => {
                let trimmed = match side {
                    TrimSide::Both => s.trim(),
                    TrimSide::Left => s.trim_start(),
                    TrimSide::Right => s.trim_end(),
                };
                Ok(Some(string_with_lang(trimmed, lang)))
            }
            None => Err(QueryError::InvalidFilter(format!(
                "{name}() requires a string argument"
            ))),
        },
        None => Ok(None),
    }
}

/// Cypher `left(s, n)` / `right(s, n)` — first / last `n` characters
/// (character-based; clamps when `n` exceeds the length, returns empty for
/// `n <= 0`).
pub fn eval_left_right<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
    from_left: bool,
) -> Result<Option<ComparableValue>> {
    let name = if from_left { "left" } else { "right" };
    check_arity(args, 2, name)?;
    let lang = extract_lang_tag(&args[0], row, ctx);
    let s = args[0].eval_to_comparable(row, ctx)?;
    let n = args[1].eval_to_comparable(row, ctx)?;
    let (s, n) = match (s, n) {
        (Some(s), Some(n)) => (s, n),
        _ => return Ok(None),
    };
    let Some(s) = s.as_str() else {
        return Err(QueryError::InvalidFilter(format!(
            "{name}() requires a string first argument"
        )));
    };
    let n = match n {
        ComparableValue::Long(n) => n.max(0) as usize,
        _ => {
            return Err(QueryError::InvalidFilter(format!(
                "{name}() requires an integer length"
            )))
        }
    };
    let total = s.chars().count();
    let take = n.min(total);
    let out: String = if from_left {
        s.chars().take(take).collect()
    } else {
        s.chars().skip(total - take).collect()
    };
    Ok(Some(string_with_lang(&out, lang)))
}

/// Which side(s) a [`eval_trim`] call strips.
#[derive(Clone, Copy)]
pub enum TrimSide {
    Both,
    Left,
    Right,
}

impl TrimSide {
    fn fn_name(self) -> &'static str {
        match self {
            TrimSide::Both => "trim",
            TrimSide::Left => "ltrim",
            TrimSide::Right => "rtrim",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binding::Batch;
    use crate::ir::Function;
    use crate::var_registry::VarId;
    use fluree_db_core::value::FlakeValue;
    use fluree_db_core::Sid;

    fn make_string_batch() -> Batch {
        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let col = vec![Binding::lit(
            FlakeValue::String("Hello World".to_string()),
            Sid::new(2, "string"),
        )];
        Batch::new(schema, vec![col]).unwrap()
    }

    #[test]
    fn test_strlen() {
        let batch = make_string_batch();
        let row = batch.row_view(0).unwrap();
        let result = eval_strlen::<_>(&[Expression::Var(VarId(0))], &row, None).unwrap();
        assert_eq!(result, Some(ComparableValue::Long(11)));
    }

    #[test]
    fn test_ucase() {
        let batch = make_string_batch();
        let row = batch.row_view(0).unwrap();
        let result = eval_ucase::<_>(&[Expression::Var(VarId(0))], &row, None).unwrap();
        assert_eq!(
            result,
            Some(ComparableValue::String(Arc::from("HELLO WORLD")))
        );
    }

    #[test]
    fn test_contains() {
        let batch = make_string_batch();
        let row = batch.row_view(0).unwrap();
        let result = eval_contains::<_>(
            &[
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::String("World".to_string())),
            ],
            &row,
            None,
        )
        .unwrap();
        assert_eq!(result, Some(ComparableValue::Bool(true)));
    }

    #[test]
    fn test_anchored_literal_regex_prefix_shortcut() {
        assert_eq!(anchored_literal_regex_prefix("^Hello", ""), Some("Hello"));
        assert_eq!(anchored_literal_regex_prefix("^Hel.o", ""), None);
        assert_eq!(anchored_literal_regex_prefix("^Hello", "i"), None);
    }

    #[test]
    fn test_eval_regex_uses_literal_prefix_semantics() {
        let batch = make_string_batch();
        let row = batch.row_view(0).unwrap();
        let result = eval_regex::<_>(
            &[
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::String("^Hello".to_string())),
            ],
            &row,
            None,
        )
        .unwrap();
        assert_eq!(result, Some(ComparableValue::Bool(true)));
    }

    #[test]
    fn test_encode_for_uri_keeps_unreserved_characters() {
        let batch = make_string_batch();
        let row = batch.row_view(0).unwrap();
        let result = eval_encode_for_uri::<_>(
            &[Expression::Const(FlakeValue::String(
                "aZ09-_.~ /?#%é".to_string(),
            ))],
            &row,
            None,
        )
        .unwrap();
        assert_eq!(
            result,
            Some(ComparableValue::String(Arc::from(
                "aZ09-_.~%20%2F%3F%23%25%C3%A9"
            )))
        );
    }

    // STRBEFORE / STRAFTER — SPARQL 1.1 §17.4.3.7/8 datatyping rules.

    fn lang_batch(value: &str, lang: &str) -> Batch {
        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let col = vec![Binding::lit_lang(
            FlakeValue::String(value.to_string()),
            lang,
        )];
        Batch::new(schema, vec![col]).unwrap()
    }

    fn lang_const(value: &str, lang: &str) -> Expression {
        // `"value"@lang` in expression position lowers to STRLANG(value, lang).
        Expression::Call {
            func: Function::StrLang,
            args: vec![
                Expression::Const(FlakeValue::String(value.to_string())),
                Expression::Const(FlakeValue::String(lang.to_string())),
            ],
        }
    }

    fn s_const(value: &str) -> Expression {
        Expression::Const(FlakeValue::String(value.to_string()))
    }

    #[test]
    fn test_strbefore_found_preserves_lang() {
        let batch = lang_batch("english", "en");
        let row = batch.row_view(0).unwrap();
        let r =
            eval_str_before::<_>(&[Expression::Var(VarId(0)), s_const("s")], &row, None).unwrap();
        assert_eq!(r, Some(string_with_lang("engli", Some(Arc::from("en")))));
    }

    #[test]
    fn test_strbefore_no_match_is_plain_empty() {
        // No match must drop arg1's language tag → plain "".
        let batch = lang_batch("日本語", "ja");
        let row = batch.row_view(0).unwrap();
        let r =
            eval_str_before::<_>(&[Expression::Var(VarId(0)), s_const("s")], &row, None).unwrap();
        assert_eq!(r, Some(ComparableValue::String(Arc::from(""))));
    }

    #[test]
    fn test_strafter_empty_substring_returns_whole_with_lang() {
        let batch = lang_batch("abc", "en");
        let row = batch.row_view(0).unwrap();
        let r = eval_str_after::<_>(&[Expression::Var(VarId(0)), s_const("")], &row, None).unwrap();
        assert_eq!(r, Some(string_with_lang("abc", Some(Arc::from("en")))));
    }

    #[test]
    fn test_strbefore_empty_substring_returns_empty_with_lang() {
        let batch = lang_batch("abc", "en");
        let row = batch.row_view(0).unwrap();
        let r =
            eval_str_before::<_>(&[Expression::Var(VarId(0)), s_const("")], &row, None).unwrap();
        assert_eq!(r, Some(string_with_lang("", Some(Arc::from("en")))));
    }

    #[test]
    fn test_strbefore_incompatible_lang_is_unbound() {
        // arg1 @en, arg2 @cy → incompatible → type error → unbound.
        let batch = lang_batch("abc", "en");
        let row = batch.row_view(0).unwrap();
        let r = eval_str_before::<_>(
            &[Expression::Var(VarId(0)), lang_const("b", "cy")],
            &row,
            None,
        )
        .unwrap();
        assert_eq!(r, None);

        // Same lang → compatible.
        let r2 = eval_str_before::<_>(
            &[Expression::Var(VarId(0)), lang_const("b", "en")],
            &row,
            None,
        )
        .unwrap();
        assert_eq!(r2, Some(string_with_lang("a", Some(Arc::from("en")))));
    }

    #[test]
    fn test_strbefore_simple_arg1_with_lang_arg2_is_unbound() {
        // arg1 simple (no lang), arg2 @en → incompatible.
        let batch = make_string_batch(); // "Hello World", no lang
        let row = batch.row_view(0).unwrap();
        let r = eval_str_before::<_>(
            &[Expression::Var(VarId(0)), lang_const("World", "en")],
            &row,
            None,
        )
        .unwrap();
        assert_eq!(r, None);
    }

    fn strdt_const(value: &str, dt_iri: &str) -> Expression {
        Expression::Call {
            func: Function::StrDt,
            args: vec![
                Expression::Const(FlakeValue::String(value.to_string())),
                Expression::Const(FlakeValue::String(dt_iri.to_string())),
            ],
        }
    }

    #[test]
    fn test_strbefore_custom_datatype_arg_is_unbound() {
        // A string with a custom (non-xsd:string) datatype is not a valid
        // STRBEFORE argument per SPARQL 1.1 → type error → unbound.
        let batch = make_string_batch();
        let row = batch.row_view(0).unwrap();
        let r = eval_str_before::<_>(
            &[strdt_const("hello", "http://example.org/dt"), s_const("l")],
            &row,
            None,
        )
        .unwrap();
        assert_eq!(r, None);

        // An explicit `xsd:string` datatype IS valid (behaves like a simple literal).
        let r2 = eval_str_before::<_>(
            &[
                strdt_const("hello", "http://www.w3.org/2001/XMLSchema#string"),
                s_const("l"),
            ],
            &row,
            None,
        )
        .unwrap();
        assert_eq!(r2, Some(ComparableValue::String(Arc::from("he"))));
    }

    #[test]
    fn test_strbefore_lang_tags_compare_case_insensitively() {
        // RDF 1.1 language tags are case-insensitive: arg1 @EN, arg2 @en are
        // compatible, and the result preserves arg1's tag verbatim.
        let batch = make_string_batch();
        let row = batch.row_view(0).unwrap();
        let r = eval_str_before::<_>(
            &[lang_const("english", "EN"), lang_const("s", "en")],
            &row,
            None,
        )
        .unwrap();
        assert_eq!(r, Some(string_with_lang("engli", Some(Arc::from("EN")))));
    }

    // #1468: a stored language-tagged literal is now carried as a lang
    // `TypedLiteral` through the eval path. The string builtins that accept a
    // plain literal with a language tag (§17.4.3) must stay transparent to it —
    // not raise a "requires string argument" type error.

    fn iri_batch(iri: &str) -> Batch {
        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let col = vec![Binding::Iri(Arc::from(iri))];
        Batch::new(schema, vec![col]).unwrap()
    }

    #[test]
    fn test_contains_accepts_stored_lang_literal() {
        let batch = lang_batch("foobar", "en");
        let row = batch.row_view(0).unwrap();
        let r =
            eval_contains::<_>(&[Expression::Var(VarId(0)), s_const("oba")], &row, None).unwrap();
        assert_eq!(r, Some(ComparableValue::Bool(true)));
    }

    #[test]
    fn test_strstarts_strends_accept_stored_lang_literal() {
        let batch = lang_batch("foobar", "en");
        let row = batch.row_view(0).unwrap();
        let starts =
            eval_str_starts::<_>(&[Expression::Var(VarId(0)), s_const("foo")], &row, None).unwrap();
        assert_eq!(starts, Some(ComparableValue::Bool(true)));
        let ends =
            eval_str_ends::<_>(&[Expression::Var(VarId(0)), s_const("bar")], &row, None).unwrap();
        assert_eq!(ends, Some(ComparableValue::Bool(true)));
    }

    #[test]
    fn test_regex_accepts_stored_lang_literal() {
        let batch = lang_batch("foobar", "en");
        let row = batch.row_view(0).unwrap();
        let r = eval_regex::<_>(&[Expression::Var(VarId(0)), s_const("o+b")], &row, None).unwrap();
        assert_eq!(r, Some(ComparableValue::Bool(true)));
    }

    #[test]
    fn test_replace_preserves_lang_on_stored_lang_literal() {
        let batch = lang_batch("foobar", "en");
        let row = batch.row_view(0).unwrap();
        let r = eval_replace::<_>(
            &[Expression::Var(VarId(0)), s_const("o+"), s_const("0")],
            &row,
            None,
        )
        .unwrap();
        // REPLACE preserves the input's language tag (§17.4.3.6).
        assert_eq!(r, Some(string_with_lang("f0bar", Some(Arc::from("en")))));
    }

    #[test]
    fn test_replace_uses_xpath_replacement_syntax() {
        let batch = lang_batch("foobar", "en");
        let row = batch.row_view(0).unwrap();
        let replace = |input: &str, pattern: &str, replacement: &str, flags: &str| {
            let args = [
                s_const(input),
                s_const(pattern),
                s_const(replacement),
                s_const(flags),
            ];
            let out = eval_replace::<_>(&args, &row, None).unwrap().unwrap();
            out.as_str().unwrap().to_string()
        };
        let date = "([0-9]+)-([0-9]+)";
        assert_eq!(replace("2026-12", date, "$2_$1", ""), "12_2026");
        assert_eq!(replace("2026-12", date, "$1x", ""), "2026x");
        assert_eq!(replace("ab", "(a)", "$10", ""), "a0b");
        assert_eq!(replace("ab", "a", "$0$0", ""), "aab");
        assert_eq!(replace("ab", "a", r"\$", ""), "$b");
        assert_eq!(replace("ab", "(a)", r"\$1", ""), "$1b");
        assert_eq!(replace("ab", "(a)", r"\\$1", ""), r"\ab");
        assert_eq!(replace("ab", "a", "$cost", ""), "$costb");
        assert_eq!(replace("ab", "(a)", r"$\$1", ""), "$$1b");
        assert_eq!(replace("ab", "(a)", "${1}x", ""), "axb");
        assert_eq!(replace("ab", "a", r"$1\$", "q"), r"$1\$b");
    }

    #[test]
    fn test_substr_preserves_lang_on_stored_lang_literal() {
        let batch = lang_batch("foobar", "en");
        let row = batch.row_view(0).unwrap();
        let r = eval_substr::<_>(
            &[
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(2)),
            ],
            &row,
            None,
        )
        .unwrap();
        assert_eq!(r, Some(string_with_lang("oobar", Some(Arc::from("en")))));
    }

    #[test]
    fn test_ucase_lcase_accept_stored_lang_literal() {
        // UCASE/LCASE read the value via `as_str` and take the tag off the
        // binding via `extract_lang_tag`, so they accept the lang variant and
        // (as before this change) preserve the tag — no type error.
        let batch = lang_batch("Foobar", "en");
        let row = batch.row_view(0).unwrap();
        let up = eval_ucase::<_>(&[Expression::Var(VarId(0))], &row, None).unwrap();
        assert_eq!(up, Some(string_with_lang("FOOBAR", Some(Arc::from("en")))));
        let down = eval_lcase::<_>(&[Expression::Var(VarId(0))], &row, None).unwrap();
        assert_eq!(
            down,
            Some(string_with_lang("foobar", Some(Arc::from("en"))))
        );
    }

    #[test]
    fn test_contains_iri_argument_stays_type_error() {
        // An IRI argument is NOT a string — the sweep must keep it a type error
        // (not silently accept it via the lang-transparent path).
        let batch = iri_batch("http://example.org/x");
        let row = batch.row_view(0).unwrap();
        let r = eval_contains::<_>(&[Expression::Var(VarId(0)), s_const("x")], &row, None);
        assert!(r.is_err());
    }

    #[test]
    fn test_contains_accepts_explicit_xsd_string() {
        // The two string choke-points must agree: STRBEFORE (str_arg_and_lang)
        // already accepted an explicit xsd:string datatype as a simple
        // literal; CONTAINS (string_arg) type-errored on the same value.
        let batch = make_string_batch();
        let row = batch.row_view(0).unwrap();
        let r = eval_contains::<_>(
            &[
                strdt_const("hello", "http://www.w3.org/2001/XMLSchema#string"),
                s_const("ell"),
            ],
            &row,
            None,
        )
        .unwrap();
        assert_eq!(r, Some(ComparableValue::Bool(true)));
        // A foreign datatype stays a type error.
        let err = eval_contains::<_>(
            &[strdt_const("hello", "http://example.org/dt"), s_const("l")],
            &row,
            None,
        );
        assert!(err.is_err(), "foreign-datatype arg must stay a type error");
    }
}
