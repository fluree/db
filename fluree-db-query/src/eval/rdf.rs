//! RDF term function implementations
//!
//! Implements SPARQL RDF term functions: DATATYPE, LANGMATCHES, SAMETERM, IRI, BNODE

use crate::binding::{Binding, RowAccess};
use crate::context::ExecutionContext;
use crate::error::{QueryError, Result};
use crate::ir::{Expression, Function};
use crate::object_binding::{
    canonical_iri_id, late_materialized_object_binding, materialized_object_binding, TermDicts,
};
use crate::parse::encode::IriEncoder;
use fluree_db_core::value_id::ObjKind;
use fluree_db_core::{DatatypeDictId, Sid};
use std::sync::Arc;
use uuid::Uuid;

use super::helpers::{check_arity, WELL_KNOWN_DATATYPES};
use super::value::ComparableValue;

/// Canonical datatype `Sid` for a reserved datatype id, resolved without
/// consulting the binary store's datatype dictionary. Returns `None` for
/// datatype ids that aren't pinned to a well-known Sid (the caller then
/// resolves those via `store.dt_sids()`).
///
/// `DATATYPE(?v)` and join probe substitution ask the same question of an
/// `EncodedLit` — what datatype is this literal? — so they share the answer.
#[inline]
pub(crate) fn reserved_datatype_sid(dt_id: DatatypeDictId) -> Option<Sid> {
    let dts = &*WELL_KNOWN_DATATYPES;
    let sid = match dt_id {
        DatatypeDictId::ID => &dts.id_type,
        DatatypeDictId::STRING => &dts.xsd_string,
        DatatypeDictId::BOOLEAN => &dts.xsd_boolean,
        DatatypeDictId::INTEGER => &dts.xsd_integer,
        DatatypeDictId::LONG => &dts.xsd_long,
        DatatypeDictId::DECIMAL => &dts.xsd_decimal,
        DatatypeDictId::DOUBLE => &dts.xsd_double,
        DatatypeDictId::FLOAT => &dts.xsd_float,
        DatatypeDictId::DATE_TIME => &dts.xsd_datetime,
        DatatypeDictId::DATE => &dts.xsd_date,
        DatatypeDictId::TIME => &dts.xsd_time,
        DatatypeDictId::LANG_STRING => &dts.rdf_lang_string,
        DatatypeDictId::JSON => &dts.rdf_json,
        DatatypeDictId::VECTOR => &dts.fluree_vector,
        DatatypeDictId::FULL_TEXT => &dts.fluree_full_text,
        _ => return None,
    };
    Some(sid.clone())
}

/// SPARQL 1.1 §17.4.2.3 `DATATYPE`: returns the datatype IRI of a literal.
///
/// The result is an IRI term (a `Sid`), not a string — so it compares equal to
/// the same datatype IRI written elsewhere in a query, e.g.
/// `FILTER(DATATYPE(?v) = xsd:decimal)` where `xsd:decimal` also lowers to a
/// `Sid`. SPARQL results render it as the full IRI; JSON-LD compacts it against
/// the active `@context`.
/// `strict` selects the SPARQL behavior for non-literal arguments: a type
/// error, evaluated as "no value" (`Ok(None)`) so a FILTER excludes the row
/// and a project-expression/BIND leaves the variable unbound (§17.2/§18.5).
/// The lenient (JSON-LD surface) mode keeps the deliberate Fluree extension:
/// `DATATYPE(<iri>)` reports the `@id` ref type. See decision D-12.
pub fn eval_datatype<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
    strict: bool,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 1, "DATATYPE")?;
    // Fast path: a bare variable reads the binding's datatype directly,
    // without materializing the value.
    if let Expression::Var(var_id) = &args[0] {
        return match row.get(*var_id) {
            Some(binding) => datatype_of_binding(binding, ctx, strict),
            None => Ok(None), // unbound variable
        };
    }
    // A term accessor binds its component the way a variable is bound, so
    // `DATATYPE(OBJECT(?t))` keeps `xsd:int` where the value path would say
    // `xsd:integer`.
    if let Expression::Call {
        func: func @ (Function::TripleSubject | Function::TriplePredicate | Function::TripleObject),
        args: inner,
    } = &args[0]
    {
        if let Some(binding) = term_component_binding(func, inner, row, ctx)? {
            return datatype_of_binding(&binding, ctx, strict);
        }
    }
    // General case: evaluate the argument expression (arithmetic, casts,
    // constants, nested builtins) and classify the resulting value.
    match args[0].eval_to_comparable(row, ctx)? {
        Some(v) => datatype_of_comparable(&v, ctx, strict),
        None => Ok(None), // evaluation error / unbound → no value
    }
}

/// Datatype of a bound value (the `DATATYPE(?var)` path).
fn datatype_of_binding(
    binding: &Binding,
    ctx: Option<&ExecutionContext<'_>>,
    strict: bool,
) -> Result<Option<ComparableValue>> {
    match binding {
        Binding::Lit {
            val: fluree_db_core::FlakeValue::TripleTerm(_),
            ..
        } => Ok(triple_term_datatype(strict)),
        Binding::EncodedLit { o_kind, .. } if *o_kind == ObjKind::TRIPLE_TERM.as_u8() => {
            Ok(triple_term_datatype(strict))
        }
        Binding::Lit { dtc, .. } => Ok(Some(ComparableValue::Sid(dtc.datatype().clone()))),
        // A NUM_BIG `dt_id` reads DECIMAL for overflow integers too; only the
        // decoded value names the datatype (issue #1329).
        Binding::EncodedLit {
            o_kind,
            o_key,
            p_id,
            dt_id,
            lang_id,
            arena_g_id,
            ..
        } if *o_kind == ObjKind::NUM_BIG.as_u8() => {
            let decoded = ctx.and_then(|c| {
                let store = c.binary_store().map(Arc::as_ref)?;
                let val =
                    c.decode_encoded_value(*o_kind, *o_key, *p_id, *dt_id, *lang_id, *arena_g_id)?;
                Some((store, val))
            });
            let Some((store, val)) = decoded else {
                return Err(QueryError::InvalidExpression(
                    "DATATYPE requires a literal or IRI argument".to_string(),
                ));
            };
            let val = val.map_err(|e| {
                QueryError::execution(format!(
                    "DATATYPE could not decode overflow numeric (o_key={o_key}, p_id={p_id}): {e}"
                ))
            })?;
            let dt_sid = store
                .resolve_dt_id_sid_for_value(*dt_id, &val)
                .ok_or_else(|| {
                    QueryError::InvalidExpression(format!(
                        "DATATYPE could not resolve datatype id {dt_id}"
                    ))
                })?;
            Ok(Some(ComparableValue::Sid(dt_sid)))
        }
        Binding::EncodedLit { dt_id, .. } => {
            let dt_id = DatatypeDictId::from_u16(*dt_id);
            if let Some(sid) = reserved_datatype_sid(dt_id) {
                return Ok(Some(ComparableValue::Sid(sid)));
            }

            let Some(store) = ctx.and_then(|c| c.binary_store().map(Arc::as_ref)) else {
                return Err(QueryError::InvalidExpression(
                    "DATATYPE requires a literal or IRI argument".to_string(),
                ));
            };
            let dt_sid = store
                .dt_sids()
                .get(dt_id.as_u16() as usize)
                .cloned()
                .ok_or_else(|| {
                    QueryError::InvalidExpression(format!(
                        "DATATYPE could not resolve datatype id {}",
                        dt_id.as_u16()
                    ))
                })?;
            Ok(Some(ComparableValue::Sid(dt_sid)))
        }
        Binding::Sid { .. }
        | Binding::IriMatch { .. }
        | Binding::Iri(_)
        | Binding::EncodedSid { .. }
        | Binding::EncodedPid { .. } => {
            if strict {
                // SPARQL §17.4.2.3: DATATYPE of a non-literal is a type error.
                Ok(None)
            } else {
                // Fluree extension (JSON-LD surface): DATATYPE of an IRI/ref
                // reports the `@id` ref type.
                Ok(Some(ComparableValue::Sid(
                    WELL_KNOWN_DATATYPES.id_type.clone(),
                )))
            }
        }
        Binding::Unbound | Binding::Poisoned => Ok(None),
        _ => Err(QueryError::InvalidExpression(
            "DATATYPE requires a literal or IRI argument".to_string(),
        )),
    }
}

/// A triple term is neither literal nor IRI: SPARQL's DATATYPE is a type
/// error; the JSON-LD surface names the term's kind, as it names `@id` for
/// an IRI.
fn triple_term_datatype(strict: bool) -> Option<ComparableValue> {
    (!strict).then(|| ComparableValue::Sid(fluree_db_core::triple_term_datatype_sid().clone()))
}

/// Datatype of a computed value (the `DATATYPE(<expr>)` path): the datatype
/// the value would carry if bound — matching storage/arithmetic tagging
/// (a plain integer result is `xsd:integer`, RDF 1.1).
fn datatype_of_comparable(
    v: &ComparableValue,
    ctx: Option<&ExecutionContext<'_>>,
    strict: bool,
) -> Result<Option<ComparableValue>> {
    use fluree_vocab::UnresolvedDatatypeConstraint;

    let dts = &*WELL_KNOWN_DATATYPES;
    let sid = match v {
        ComparableValue::Long(_) | ComparableValue::BigInt(_) => dts.xsd_integer.clone(),
        ComparableValue::Double(_) => dts.xsd_double.clone(),
        ComparableValue::Float(_) => dts.xsd_float.clone(),
        ComparableValue::Decimal(_) => dts.xsd_decimal.clone(),
        ComparableValue::Bool(_) => dts.xsd_boolean.clone(),
        ComparableValue::String(_) => dts.xsd_string.clone(),
        ComparableValue::DateTime(_) => dts.xsd_datetime.clone(),
        ComparableValue::Date(_) => dts.xsd_date.clone(),
        ComparableValue::Time(_) => dts.xsd_time.clone(),
        ComparableValue::Vector(_) => dts.fluree_vector.clone(),
        ComparableValue::GeoPoint(_) => dts.geo_wkt_literal.clone(),
        ComparableValue::TypedLiteral {
            val: fluree_db_core::FlakeValue::TripleTerm(_),
            ..
        } => return Ok(triple_term_datatype(strict)),
        ComparableValue::TypedLiteral { dtc, .. } => match dtc {
            Some(UnresolvedDatatypeConstraint::LangTag(_)) => dts.rdf_lang_string.clone(),
            Some(UnresolvedDatatypeConstraint::Explicit(iri)) => {
                // The Sid a BIND of the value carries (`to_binding`), so
                // `DATATYPE(STRDT(..))` and `DATATYPE(?bound)` are one term,
                // also for a datatype the ledger has never seen.
                match ctx {
                    Some(c) => c.active_snapshot.encode_datatype(iri),
                    None => return Ok(Some(ComparableValue::Iri(iri.clone()))),
                }
            }
            // `TypedLiteral` without a constraint carries a plain value;
            // mirror the binding conversion (`ComparableValue → Binding`),
            // which treats it as `xsd:string`.
            None => dts.xsd_string.clone(),
        },
        ComparableValue::Sid(_) | ComparableValue::Iri(_) => {
            return if strict {
                // SPARQL §17.4.2.3: DATATYPE of a non-literal is a type error.
                Ok(None)
            } else {
                Ok(Some(ComparableValue::Sid(dts.id_type.clone())))
            };
        }
    };
    Ok(Some(ComparableValue::Sid(sid)))
}

pub fn eval_lang_matches<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 2, "LANGMATCHES")?;
    let tag = args[0].eval_to_comparable(row, ctx)?;
    let range = args[1].eval_to_comparable(row, ctx)?;
    let (Some(tag), Some(range)) = (tag, range) else {
        return Ok(None);
    };
    match (tag.string_arg(), range.string_arg()) {
        (Some(t), Some(r)) => {
            let result = if r == "*" {
                !t.is_empty()
            } else {
                let t_lower = t.to_lowercase();
                let r_lower = r.to_lowercase();
                t_lower == r_lower
                    || (t_lower.starts_with(&r_lower)
                        && t_lower.chars().nth(r_lower.len()) == Some('-'))
            };
            Ok(Some(ComparableValue::Bool(result)))
        }
        _ => Err(QueryError::InvalidExpression(
            "LANGMATCHES requires string arguments".to_string(),
        )),
    }
}

pub fn eval_same_term<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 2, "SAMETERM")?;

    // Fast path: avoid decoding EncodedSid/EncodedPid to IRI strings.
    if let Some(ctx) = ctx {
        if let Some(dicts) = TermDicts::of(ctx) {
            if let Some(b) = fast_same_term_encoded_ids(args, row, ctx, dicts)? {
                return Ok(Some(ComparableValue::Bool(b)));
            }
        }
    }

    let v1 = args[0].eval_to_comparable(row, ctx)?;
    let v2 = args[1].eval_to_comparable(row, ctx)?;
    let same = match (v1, v2) {
        (Some(a), Some(b)) => {
            same_term(&a, &b) || super::compare::resource_iri_eq(&a, &b, ctx).unwrap_or(false)
        }
        _ => false,
    };
    Ok(Some(ComparableValue::Bool(same)))
}

/// Term equality of two evaluated values. Numbers are stored by value, so a
/// double is the same term as an equal double; every NaN is the one term
/// `"NaN"^^xsd:double`, which `f64` equality does not see. A stored JSON
/// value and a typed `rdf:JSON` constant of its text are one term.
fn same_term(a: &ComparableValue, b: &ComparableValue) -> bool {
    match (a, b) {
        (ComparableValue::Double(x), ComparableValue::Double(y)) => {
            x == y || (x.is_nan() && y.is_nan())
        }
        (ComparableValue::Float(x), ComparableValue::Float(y)) => {
            x == y || (x.is_nan() && y.is_nan())
        }
        _ => a == b || super::value::same_json_term(a, b),
    }
}

/// `SAMETERM` over an encoded IRI, answered by comparing ids: both sides
/// resolve through [`canonical_iri_id`], the rule every equality surface
/// keys IRIs by, so an IRI met as a predicate (`EncodedPid`), as a subject
/// or object (`EncodedSid`, a novelty id included) or decoded is one term.
/// `None` hands the call to the decoding comparison: neither side is an
/// encoded IRI, the other side is no IRI, or it is an IRI no dictionary
/// holds.
fn fast_same_term_encoded_ids<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: &ExecutionContext<'_>,
    dicts: TermDicts<'_>,
) -> Result<Option<bool>> {
    if args.len() != 2 {
        return Ok(None);
    }

    let try_side = |var_expr: &Expression, other_expr: &Expression| -> Result<Option<bool>> {
        let Expression::Var(v) = var_expr else {
            return Ok(None);
        };
        let Some(binding) = row.get(*v) else {
            return Ok(Some(false));
        };
        if !matches!(
            binding,
            Binding::EncodedSid { .. } | Binding::EncodedPid { .. }
        ) {
            return Ok(None);
        }
        let Some(lhs) = canonical_iri_id(binding, dicts) else {
            return Ok(None);
        };

        let rhs = match other_expr {
            Expression::Var(v2) => match row.get(*v2) {
                Some(
                    other @ (Binding::EncodedSid { .. }
                    | Binding::EncodedPid { .. }
                    | Binding::Sid { .. }
                    | Binding::Iri(_)
                    | Binding::IriMatch { .. }),
                ) => canonical_iri_id(other, dicts),
                _ => None,
            },
            _ => match other_expr.eval_to_comparable(row, Some(ctx))? {
                None => return Ok(Some(false)),
                Some(ComparableValue::Sid(sid)) => canonical_iri_id(&Binding::sid(sid), dicts),
                Some(ComparableValue::Iri(iri)) => canonical_iri_id(&Binding::Iri(iri), dicts),
                Some(_) => None,
            },
        };
        let Some(rhs) = rhs else {
            return Ok(None);
        };
        log_same_term_fastpath_hit_once(match binding {
            Binding::EncodedPid { .. } => "EncodedPid",
            _ => "EncodedSid",
        });
        Ok(Some(lhs == rhs))
    };

    if let Some(v) = try_side(&args[0], &args[1])? {
        return Ok(Some(v));
    }
    if let Some(v) = try_side(&args[1], &args[0])? {
        return Ok(Some(v));
    }
    Ok(None)
}

fn log_same_term_fastpath_hit_once(kind: &'static str) {
    if !tracing::enabled!(tracing::Level::DEBUG) {
        return;
    }
    static HIT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if !HIT.swap(true, std::sync::atomic::Ordering::Relaxed) {
        tracing::debug!(kind, "SAMETERM: used encoded-id fast path (logged once)");
    }
}

pub fn eval_iri<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 1, "IRI")?;
    match args[0].eval_to_comparable(row, ctx)? {
        Some(ComparableValue::String(s)) => {
            // Try to resolve the IRI string to a Sid using the execution context.
            // This is critical for FILTER comparisons like `?type = ex:Reptile`
            // where the variable binding is a Sid but the constant IRI would
            // otherwise become ComparableValue::Iri — an incomparable type pair.
            //
            // Use encode_iri_strict so unknown namespaces stay as IRI strings
            // rather than silently mapping to the EMPTY namespace (code 0).
            if let Some(sid) = ctx.and_then(|c| c.encode_iri_strict(&s)) {
                Ok(Some(ComparableValue::Sid(sid)))
            } else {
                Ok(Some(ComparableValue::Iri(s)))
            }
        }
        Some(ComparableValue::Iri(iri)) => Ok(Some(ComparableValue::Iri(iri))),
        Some(ComparableValue::Sid(sid)) => Ok(Some(ComparableValue::Sid(sid))),
        Some(_) => Ok(None),
        None => Ok(None),
    }
}

/// Commutative hash of a solution's bound values, identifying the solution
/// for `BNODE(label)`.
///
/// - Blank-node-valued bindings are skipped, so a BNODE-produced column bound
///   between two `BNODE(label)` calls on the same solution does not change
///   the solution's identity (`bnode01` binds two per-row bnodes that must
///   agree within a row). Generated bnodes reach the row either as
///   `Binding::Iri("_:…")` or, once the snapshot encodes them, as a
///   `Binding::Sid` in the blank-node namespace — both forms are excluded
///   (mirroring `eval_is_blank`).
/// - Unbound/poisoned slots are skipped for the same reason (schema widening
///   without new values must not change identity).
/// - The per-pair hashes are XOR-folded, so operator schema order is
///   irrelevant.
///
/// Runs only for `BNODE(label)` — never on general filter/bind paths.
fn solution_identity_hash<R: RowAccess>(row: &R) -> u64 {
    use fluree_db_core::SubjectId;
    use fluree_vocab::namespaces;
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    let mut acc = 0u64;
    row.for_each_binding(&mut |var, b| {
        match b {
            Binding::Unbound | Binding::Poisoned => return,
            Binding::Iri(iri) if iri.starts_with("_:") => return,
            Binding::Sid { sid, .. } if sid.namespace_code == namespaces::BLANK_NODE => return,
            Binding::IriMatch {
                iri, primary_sid, ..
            } if primary_sid.namespace_code == namespaces::BLANK_NODE
                || iri.as_ref().starts_with("_:") =>
            {
                return;
            }
            Binding::EncodedSid { s_id, .. }
                if SubjectId::from_u64(*s_id).ns_code() == namespaces::BLANK_NODE =>
            {
                return;
            }
            _ => {}
        }
        let mut h = DefaultHasher::new();
        var.hash(&mut h);
        b.hash(&mut h);
        acc ^= h.finish();
    });
    acc
}

pub fn eval_bnode<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    match args.len() {
        0 => {
            // No args: generate a fresh blank node
            Ok(Some(ComparableValue::Iri(Arc::from(format!(
                "_:fdb-{}",
                Uuid::new_v4()
            )))))
        }
        1 => {
            // Label arg (SPARQL 1.1 §17.4.2.9): the same label maps to the
            // same blank node WITHIN one solution, but to distinct blank
            // nodes ACROSS solutions. Fold the solution's identity (its bound
            // values) into the label hash.
            match args[0].eval_to_comparable(row, ctx)? {
                Some(v) => match v.as_str() {
                    Some(label) => {
                        use std::collections::hash_map::DefaultHasher;
                        use std::hash::{Hash, Hasher};
                        let mut hasher = DefaultHasher::new();
                        label.hash(&mut hasher);
                        solution_identity_hash(row).hash(&mut hasher);
                        let hash = hasher.finish();
                        Ok(Some(ComparableValue::Iri(Arc::from(format!(
                            "_:b{hash:x}"
                        )))))
                    }
                    None => Ok(None),
                },
                None => Ok(None),
            }
        }
        _ => Err(QueryError::InvalidExpression(
            "BNODE requires 0 or 1 arguments".to_string(),
        )),
    }
}

// ── SPARQL 1.2 triple-term functions ────────────────────────────────────────

/// The triple term an argument evaluates to, or `None` when it is unbound
/// or not a term (a SPARQL type error, which yields no value).
fn triple_term_arg<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
    name: &str,
) -> Result<Option<fluree_db_core::TripleTermValue>> {
    check_arity(args, 1, name)?;
    Ok(match args[0].eval_to_comparable(row, ctx)? {
        Some(ComparableValue::TypedLiteral {
            val: fluree_db_core::FlakeValue::TripleTerm(t),
            ..
        }) => Some(*t),
        _ => None,
    })
}

/// The encoded base edge behind an argument bound to a late-materialized
/// triple-term handle, with the link's `t` and the context to read it
/// through. One forward-dictionary lookup, where materializing the term
/// costs three dictionary reads and a boxed value per accessor per row.
/// `None` for any other argument, including a materialized term, which
/// takes the value path.
fn encoded_term<'c, R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&'c ExecutionContext<'_>>,
) -> Result<
    Option<(
        fluree_db_core::triple_term::TermKey,
        i64,
        &'c ExecutionContext<'c>,
    )>,
> {
    let [Expression::Var(v)] = args else {
        return Ok(None);
    };
    let Some(Binding::EncodedLit {
        o_kind, o_key, t, ..
    }) = row.get(*v)
    else {
        return Ok(None);
    };
    if *o_kind != fluree_db_core::value_id::ObjKind::TRIPLE_TERM.as_u8() {
        return Ok(None);
    }
    let Some(ctx) = ctx else {
        return Ok(None);
    };
    let Some(store) = ctx.binary_store().map(Arc::as_ref) else {
        return Ok(None);
    };
    let key = crate::binary_scan::term_key_for_handle(*o_key, store, ctx.dict_novelty())
        .map_err(|e| QueryError::from_io("resolve_term_key", e))?;
    // A provisional handle whose components no dictionary encodes takes the
    // value path through its novelty term.
    if key.is_none() && fluree_db_core::triple_term::novelty_term_index(*o_key).is_some() {
        return Ok(None);
    }
    let key = key.ok_or_else(|| {
        QueryError::Internal(format!(
            "triple-term handle {o_key:#x} has no dictionary entry"
        ))
    })?;
    Ok(Some((key, *t, ctx)))
}

/// The base edge's object as a binding, in the encoded form a scan would
/// bind it when the kind allows, else materialized with its datatype or
/// language tag.
pub(crate) fn term_object_binding(
    key: &fluree_db_core::triple_term::TermKey,
    t: i64,
    ctx: &ExecutionContext<'_>,
) -> Result<Binding> {
    let o_type = key.o_type.as_u16();
    // An arena kind's key is not the main index's, so it binds decoded.
    if !fluree_db_core::triple_term::is_lexical_term_object(key.o_type) {
        if let Some(b) = late_materialized_object_binding(
            o_type,
            key.o_key,
            key.p_id,
            t,
            fluree_db_core::list_index::NONE,
            None,
            fluree_db_core::NO_ARENA_GRAPH,
        ) {
            return Ok(b);
        }
    }
    let store = ctx
        .binary_store()
        .map(Arc::as_ref)
        .ok_or_else(|| QueryError::Internal("term object decode without a store".into()))?;
    let val = store
        .decode_term_object(key)
        .map_err(|e| QueryError::from_io("decode_term_object", e))?;
    Ok(materialized_object_binding(
        store,
        o_type,
        key.p_id,
        val,
        Some(t),
        None,
    ))
}

/// The component `SUBJECT|PREDICATE|OBJECT(arg)` names, as a binding: from
/// the dictionary key when the argument is a variable bound to a
/// late-materialized handle (one lookup, no materialization), else from the
/// term the argument evaluates to. Either way the object keeps its datatype
/// or tag, so a `BIND`, `DATATYPE` or `LANG` over it sees what a bound
/// variable would. `None` when the argument is not a term.
pub(crate) fn term_component_binding<R: RowAccess>(
    func: &Function,
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<Binding>> {
    if let Some((key, t, ctx)) = encoded_term(args, row, ctx)? {
        let binding = match func {
            Function::TripleSubject => Binding::encoded_sid(key.s_id),
            Function::TriplePredicate => Binding::EncodedPid { p_id: key.p_id },
            Function::TripleObject => term_object_binding(&key, t, ctx)?,
            _ => return Ok(None),
        };
        return Ok(Some(binding));
    }
    let name = match func {
        Function::TripleSubject => "SUBJECT",
        Function::TriplePredicate => "PREDICATE",
        Function::TripleObject => "OBJECT",
        _ => return Ok(None),
    };
    let term = match args {
        [Expression::Var(v)] => match row.get(*v) {
            Some(Binding::Lit {
                val: fluree_db_core::FlakeValue::TripleTerm(term),
                ..
            }) => term.as_ref().clone(),
            Some(Binding::EncodedLit { o_kind, o_key, .. })
                if *o_kind == fluree_db_core::value_id::ObjKind::TRIPLE_TERM.as_u8() =>
            {
                match fluree_db_core::triple_term::novelty_term_index(*o_key)
                    .zip(ctx.and_then(|c| c.dict_novelty()))
                    .and_then(|(index, dn)| dn.terms.resolve(index))
                {
                    Some(term) => term.clone(),
                    None => return Ok(None),
                }
            }
            _ => return Ok(None),
        },
        _ => match triple_term_arg(args, row, ctx, name)? {
            Some(term) => term,
            None => return Ok(None),
        },
    };
    Ok(Some(match func {
        Function::TripleSubject => Binding::sid(term.s),
        Function::TriplePredicate => Binding::sid(term.p),
        _ => Binding::term_object(&term),
    }))
}

/// One accessor: the component's binding converted exactly as a bound
/// variable is.
fn eval_term_accessor<R: RowAccess>(
    func: Function,
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
    name: &str,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 1, name)?;
    match term_component_binding(&func, args, row, ctx)? {
        Some(binding) => super::binding_to_comparable(Some(&binding), ctx),
        None => Ok(None),
    }
}

pub fn eval_triple_subject<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    eval_term_accessor(Function::TripleSubject, args, row, ctx, "SUBJECT")
}

pub fn eval_triple_predicate<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    eval_term_accessor(Function::TriplePredicate, args, row, ctx, "PREDICATE")
}

pub fn eval_triple_object<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    eval_term_accessor(Function::TripleObject, args, row, ctx, "OBJECT")
}

/// SPARQL 1.2 `TRIPLE(s, p, o)` as a binding: the triple term, or `None`
/// when a component is unbound or of the wrong kind (a subject that is not an
/// IRI or blank node, a predicate that is not an IRI). Each component keeps
/// its binding's identity, so an object keeps its datatype or language tag.
pub(crate) fn triple_binding<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<Binding>> {
    check_arity(args, 3, "TRIPLE")?;
    let mut parts = Vec::with_capacity(3);
    for arg in args {
        let binding = match arg {
            Expression::Var(v) => row.get(*v).cloned().unwrap_or(Binding::Unbound),
            other => other.try_eval_to_binding(row, ctx)?,
        };
        parts.push(materialized_component(binding, ctx)?);
    }
    let node = |b: &Binding| -> Option<Sid> {
        match b {
            Binding::Sid { sid, .. } => Some(sid.clone()),
            Binding::IriMatch { primary_sid, .. } => Some(primary_sid.clone()),
            Binding::Iri(iri) => ctx.and_then(|c| c.encode_iri(iri)),
            _ => None,
        }
    };
    let Some(s) = node(&parts[0]) else {
        return Ok(None);
    };
    let Some(p) =
        node(&parts[1]).filter(|p| p.namespace_code != fluree_vocab::namespaces::BLANK_NODE)
    else {
        return Ok(None);
    };
    let (o, dt, lang) = match &parts[2] {
        Binding::Lit { val, dtc, .. } => match dtc {
            fluree_db_core::DatatypeConstraint::Explicit(dt) => (val.clone(), dt.clone(), None),
            fluree_db_core::DatatypeConstraint::LangTag(tag) => (
                val.clone(),
                Sid::new(
                    fluree_vocab::namespaces::RDF,
                    fluree_vocab::rdf_names::LANG_STRING,
                ),
                Some(tag.to_string()),
            ),
        },
        other => match node(other) {
            Some(sid) => (
                fluree_db_core::FlakeValue::Ref(sid),
                fluree_db_core::edge::id_datatype_sid(),
                None,
            ),
            None => return Ok(None),
        },
    };
    let term = fluree_db_core::TripleTermValue { s, p, o, dt, lang };
    Ok(Some(Binding::Lit {
        val: fluree_db_core::FlakeValue::TripleTerm(Box::new(term)),
        dtc: fluree_db_core::DatatypeConstraint::Explicit(
            fluree_db_core::triple_term_datatype_sid().clone(),
        ),
        t: None,
        op: None,
        p_id: None,
    }))
}

/// A component binding in decoded form: an encoded term through the
/// dictionaries, any other encoded value through the graph view.
fn materialized_component(binding: Binding, ctx: Option<&ExecutionContext<'_>>) -> Result<Binding> {
    match &binding {
        Binding::EncodedLit { o_kind, .. }
            if *o_kind == fluree_db_core::value_id::ObjKind::TRIPLE_TERM.as_u8() =>
        {
            Ok(match super::binding_to_comparable(Some(&binding), ctx)? {
                Some(ComparableValue::TypedLiteral { val, .. }) => Binding::Lit {
                    val,
                    dtc: fluree_db_core::DatatypeConstraint::Explicit(
                        fluree_db_core::triple_term_datatype_sid().clone(),
                    ),
                    t: None,
                    op: None,
                    p_id: None,
                },
                _ => Binding::Unbound,
            })
        }
        Binding::EncodedLit { .. } | Binding::EncodedSid { .. } | Binding::EncodedPid { .. } => {
            let terms = ctx.and_then(ExecutionContext::term_view);
            Ok(crate::group_aggregate::materialize_encoded(
                &binding,
                terms.as_ref(),
            )?)
        }
        _ => Ok(binding),
    }
}

pub fn eval_triple<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    match triple_binding(args, row, ctx)? {
        Some(binding) => super::binding_to_comparable(Some(&binding), ctx),
        None => Ok(None),
    }
}

pub fn eval_is_triple<R: RowAccess>(
    args: &[Expression],
    row: &R,
    ctx: Option<&ExecutionContext<'_>>,
) -> Result<Option<ComparableValue>> {
    check_arity(args, 1, "ISTRIPLE")?;
    Ok(args[0].eval_to_comparable(row, ctx)?.map(|v| {
        ComparableValue::Bool(matches!(
            v,
            ComparableValue::TypedLiteral {
                val: fluree_db_core::FlakeValue::TripleTerm(_),
                ..
            }
        ))
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binding::Batch;
    use crate::var_registry::VarId;
    use fluree_db_core::value::FlakeValue;
    use fluree_db_core::Sid;

    #[test]
    fn eval_iri_string_without_context_returns_iri() {
        // Without an ExecutionContext, IRI() on a string returns ComparableValue::Iri
        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let col = vec![Binding::Iri(Arc::from("http://example.org/ns/Reptile"))];
        let batch = Batch::new(schema, vec![col]).unwrap();
        let row = batch.row_view(0).unwrap();

        // Evaluate IRI(?x) where ?x is an IRI string
        let args = [Expression::Const(FlakeValue::String(
            "http://unknown.org/ns/Foo".to_string(),
        ))];
        let result = eval_iri(&args, &row, None).unwrap();
        assert!(
            matches!(result, Some(ComparableValue::Iri(_))),
            "IRI of unknown namespace without context should return Iri, got: {result:?}"
        );
    }

    /// A stored JSON value and a typed `rdf:JSON` constant (which lowers to
    /// `STRDT`) of the value are one term, for `sameTerm` and `=`, however the
    /// constant spells it; another value, and a plain string, are not. So is
    /// text that is not JSON, which an import keeps as a JSON value and the
    /// constant carries as a string.
    #[test]
    fn a_stored_json_value_is_the_term_of_its_typed_constant() {
        use crate::eval::compare::{rdf_term_equal, EqOutcome};
        use crate::ir::Function;
        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let stored = |text: &str| {
            Binding::lit(
                FlakeValue::Json(text.into()),
                Sid::new(fluree_vocab::namespaces::RDF, "JSON"),
            )
        };
        let batch = Batch::new(schema, vec![vec![stored("[1,2]"), stored("not json")]]).unwrap();
        let typed = |text: &str| Expression::Call {
            func: Function::StrDt,
            args: vec![
                Expression::Const(FlakeValue::String(text.into())),
                Expression::Const(FlakeValue::String(fluree_vocab::rdf::JSON.into())),
            ],
        };
        let plain = |text: &str| Expression::Const(FlakeValue::String(text.into()));
        for (row, other, same) in [
            (0, typed("[1,2]"), true),
            (0, typed("[1, 2]"), true),
            (0, typed("[1,3]"), false),
            (0, plain("[1,2]"), false),
            (1, typed("not json"), true),
            (1, plain("not json"), false),
        ] {
            let row = batch.row_view(row).unwrap();
            let args = [Expression::Var(VarId(0)), other];
            assert_eq!(
                eval_same_term(&args, &row, None).unwrap(),
                Some(ComparableValue::Bool(same)),
                "sameTerm with {:?}",
                args[1]
            );
            let a = args[0].eval_to_comparable(&row, None).unwrap().unwrap();
            let b = args[1].eval_to_comparable(&row, None).unwrap().unwrap();
            assert_eq!(
                rdf_term_equal(&a, &b) == EqOutcome::Eq,
                same,
                "= with {b:?}"
            );
        }
    }

    #[test]
    fn eval_iri_sid_passthrough() {
        // IRI() of a Sid should return the Sid unchanged
        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let sid = Sid::new(100, "x");
        let col = vec![Binding::sid(sid.clone())];
        let batch = Batch::new(schema, vec![col]).unwrap();
        let row = batch.row_view(0).unwrap();

        let args = [Expression::Var(VarId(0))];
        let result = eval_iri(&args, &row, None).unwrap();
        assert_eq!(result, Some(ComparableValue::Sid(sid)));
    }

    #[test]
    fn eval_iri_none_returns_none() {
        // IRI() of an unbound var returns None
        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let col = vec![Binding::Unbound];
        let batch = Batch::new(schema, vec![col]).unwrap();
        let row = batch.row_view(0).unwrap();

        let args = [Expression::Var(VarId(0))];
        let result = eval_iri(&args, &row, None).unwrap();
        assert_eq!(result, None);
    }
}
