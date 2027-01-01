use crate::binding::Binding;
use fluree_db_binary_index::{BinaryIndexStore, TermView};
use fluree_db_core::dict_novelty::{DictNovelty, StringDictNovelty, SubjectDictNovelty};
use fluree_db_core::ids::DatatypeDictId;
use fluree_db_core::o_type::{DecodeKind, OType};
use fluree_db_core::value_id::{ObjKey, ObjKind};
use fluree_db_core::{DatatypeConstraint, FlakeValue, GraphId, Sid, NO_ARENA_GRAPH};
use fluree_vocab::xsd_names;
use std::sync::{Arc, OnceLock};

/// Encoded representation for an inline numeric o_type, or `None` if the type
/// has no well-known `dt_id` and must stay on the materialized path.
///
/// Returns `(o_kind, dt_id)` for `EncodedLit`. The `dt_id` is the well-known
/// `DatatypeDictId` whose registry slot maps back to exactly this o_type
/// (`resolve(o_kind, dt_id, 0) == o_type`), so `DATATYPE()` and terminal
/// materialization reconstruct the correct datatype. Restricted to the four
/// numeric types with reserved dict ids — xsd:int / xsd:short / etc. have no
/// well-known id and fall through to materialization unchanged.
fn inline_numeric_encoding(o_type: u16) -> Option<(u8, u16)> {
    let ot = OType::from_u16(o_type);
    if ot == OType::XSD_INTEGER {
        Some((ObjKind::NUM_INT.as_u8(), DatatypeDictId::INTEGER.as_u16()))
    } else if ot == OType::XSD_LONG {
        Some((ObjKind::NUM_INT.as_u8(), DatatypeDictId::LONG.as_u16()))
    } else if ot == OType::XSD_DOUBLE {
        Some((ObjKind::NUM_F64.as_u8(), DatatypeDictId::DOUBLE.as_u16()))
    } else if ot == OType::XSD_FLOAT {
        Some((ObjKind::NUM_F64.as_u8(), DatatypeDictId::FLOAT.as_u16()))
    } else {
        None
    }
}

/// Encoded representation for embedded temporal `OType`s whose `o_key` is already
/// order-preserving and whose datatype has a stable dictionary id.
fn embedded_temporal_encoding(o_type: u16) -> Option<(u8, u16)> {
    let ot = OType::from_u16(o_type);
    if ot == OType::XSD_DATE {
        Some((ObjKind::DATE.as_u8(), DatatypeDictId::DATE.as_u16()))
    } else if ot == OType::XSD_TIME {
        Some((ObjKind::TIME.as_u8(), DatatypeDictId::TIME.as_u16()))
    } else if ot == OType::XSD_DATE_TIME {
        Some((
            ObjKind::DATE_TIME.as_u8(),
            DatatypeDictId::DATE_TIME.as_u16(),
        ))
    } else {
        None
    }
}

/// Build an `EncodedLit` for an inline numeric, or `None` for types that must
/// stay materialized (see [`inline_numeric_encoding`]).
pub(crate) fn inline_numeric_encoded_lit(
    o_type: u16,
    o_key: u64,
    p_id: u32,
    o_i: u64,
    t: i64,
) -> Option<Binding> {
    inline_numeric_encoding(o_type).map(|(o_kind, dt_id)| Binding::EncodedLit {
        o_kind,
        o_key,
        p_id,
        dt_id,
        lang_id: 0,
        i_val: o_i,
        t,
        arena_g_id: NO_ARENA_GRAPH,
    })
}

/// Build a late-materialized object binding for the binary scan path.
///
/// `op` is `Some(true|false)` only in history mode (assert/retract) — it
/// then flows onto ref-valued bindings (`EncodedSid` / blank-node `Sid`)
/// alongside `t`, mirroring how literal-valued objects already carry the
/// metadata. Callers outside history mode pass `None`.
///
/// `g_id` is the graph the row was read from: an arena-backed literal (a big
/// number or a vector) carries it, since its handle names a value only in
/// that graph's arena.
pub(crate) fn late_materialized_object_binding(
    o_type: u16,
    o_key: u64,
    p_id: u32,
    t: i64,
    o_i: u64,
    op: Option<bool>,
    g_id: GraphId,
) -> Option<Binding> {
    let ot = OType::from_u16(o_type);
    match ot.decode_kind() {
        DecodeKind::IriRef => Some(Binding::EncodedSid {
            s_id: o_key,
            t: Some(t),
            op,
        }),
        DecodeKind::BlankNode => Some(Binding::Sid {
            sid: Sid::new(0, format!("_:b{o_key}")),
            t: Some(t),
            op,
            home: None,
        }),
        // Every string-dictionary datatype shares one `o_key` — the interned
        // lexical form — so the datatype is the whole of a string literal's
        // term identity, and `EncodedLit` can only carry it as a
        // `DatatypeDictId`. Only `xsd:string`, `rdf:langString` and
        // `@fulltext` have a reserved one. The other XSD string subtypes
        // (`xsd:anyURI`, `xsd:token`, `xsd:normalizedString`, `xsd:language`,
        // `xsd:base64Binary`, `xsd:hexBinary`) and every customer-defined
        // datatype are numbered per ledger, so encoding them meant borrowing
        // `xsd:string`'s id — which made `"abc"`, `"abc"^^xsd:anyURI` and
        // `"abc"^^ex:custom` one term (#1729). They stay materialized instead
        // and carry their exact datatype `Sid` on `Binding::Lit`, the same
        // rule the temporal subtypes below already follow.
        DecodeKind::StringDict => {
            let (dt_id, lang_id) = if ot.is_lang_string() {
                (DatatypeDictId::LANG_STRING.as_u16(), ot.payload())
            } else if ot == OType::FULLTEXT {
                (DatatypeDictId::FULL_TEXT.as_u16(), 0)
            } else if ot == OType::XSD_STRING {
                (DatatypeDictId::STRING.as_u16(), 0)
            } else {
                return None;
            };
            Some(Binding::EncodedLit {
                o_kind: ObjKind::LEX_ID.as_u8(),
                o_key,
                p_id,
                dt_id,
                lang_id,
                i_val: o_i,
                t,
                arena_g_id: NO_ARENA_GRAPH,
            })
        }
        DecodeKind::JsonArena => Some(Binding::EncodedLit {
            o_kind: ObjKind::JSON_ID.as_u8(),
            o_key,
            p_id,
            dt_id: DatatypeDictId::JSON.as_u16(),
            lang_id: 0,
            i_val: o_i,
            t,
            arena_g_id: NO_ARENA_GRAPH,
        }),
        DecodeKind::VectorArena => Some(Binding::EncodedLit {
            o_kind: ObjKind::VECTOR_ID.as_u8(),
            o_key,
            p_id,
            dt_id: DatatypeDictId::VECTOR.as_u16(),
            lang_id: 0,
            i_val: o_i,
            t,
            arena_g_id: g_id,
        }),
        DecodeKind::TripleTermDict => Some(Binding::EncodedLit {
            o_kind: ObjKind::TRIPLE_TERM.as_u8(),
            o_key,
            p_id,
            dt_id: 0,
            lang_id: 0,
            i_val: o_i,
            t,
            arena_g_id: NO_ARENA_GRAPH,
        }),
        // A typed `xsd:integer` or `xsd:decimal` carries its reserved
        // `dt_id`. A by-value row (`NUM_BIG_OVERFLOW`, a `main` root) holds
        // either, so it carries `NUM_BIG_BY_VALUE`, which
        // `BinaryIndexStore::resolve_dt_id_sid_for_value` resolves from the
        // decoded value. The other integer subtypes have no reserved `dt_id`
        // and stay materialized, as `xsd:int` does.
        DecodeKind::NumBigArena => {
            let dt_id = match ot {
                OType::NUM_BIG_INTEGER => DatatypeDictId::INTEGER,
                OType::NUM_BIG_DECIMAL => DatatypeDictId::DECIMAL,
                OType::NUM_BIG_OVERFLOW => DatatypeDictId::NUM_BIG_BY_VALUE,
                _ => return None,
            };
            Some(Binding::EncodedLit {
                o_kind: ObjKind::NUM_BIG.as_u8(),
                o_key,
                p_id,
                dt_id: dt_id.as_u16(),
                lang_id: 0,
                i_val: o_i,
                t,
                arena_g_id: g_id,
            })
        }
        // Inline integer/float values whose datatype has a reserved dict id:
        // keep them encoded so they hash/compare/clone as cheap ints through
        // DISTINCT and joins, with materialization deferred to projection.
        DecodeKind::I64 | DecodeKind::F64 => {
            inline_numeric_encoded_lit(o_type, o_key, p_id, o_i, t)
        }
        // Embedded temporal values are also order-preserving `o_key`s. Keep them
        // late-materialized so cyclic/path joins do not decode and re-intern them
        // for every intermediate row. Only date/time/dateTime have reserved
        // datatype dictionary ids today; the other temporal subtypes stay
        // materialized until their datatype ids are represented in EncodedLit.
        DecodeKind::Date | DecodeKind::Time | DecodeKind::DateTime => {
            embedded_temporal_encoding(o_type).map(|(o_kind, dt_id)| Binding::EncodedLit {
                o_kind,
                o_key,
                p_id,
                dt_id,
                lang_id: 0,
                i_val: o_i,
                t,
                arena_g_id: NO_ARENA_GRAPH,
            })
        }
        // Inline decimals decode cheaply from `o_key` alone (no arena, unlike
        // NUM_BIG), so we decline the encoded fast path and let the caller
        // materialize a `FlakeValue::Decimal`. That keeps them on the ordinary
        // value path for equality/aggregate surfaces, where they compare by
        // canonical BigDecimal against decoded sources (VALUES, BIND, novelty,
        // and arena-backed decimals on other roots).
        DecodeKind::Decimal => None,
        _ => None,
    }
}

/// Convert a decoded binding to the encoded form the late-materialized scan
/// path emits for the same value (the inverse of
/// [`late_materialized_object_binding`]).
///
/// Equality/hash surfaces (DISTINCT, GROUP BY keys, MINUS, COUNT(DISTINCT))
/// compare `Binding`s structurally, and `Sid`/`Lit` never equal
/// `EncodedSid`/`EncodedLit` — so a stream mixing scan output with decoded
/// producers (VALUES, UNION branches, BIND) silently overcounts or fails to
/// match. Normalizing the decoded minority to encoded form keeps those
/// surfaces hashing cheap raw IDs.
///
/// One IRI has one canonical form here, whichever form it arrives in: the
/// scan encodes an IRI as `EncodedPid` in predicate position and as
/// `EncodedSid` in subject or object position, and a decoded producer carries
/// it as `Sid`/`Iri`. The canonical form is [`canonical_iri_id`]'s. Blank
/// nodes follow the same rule: the index stores a blank node as a subject,
/// so its decoded `Sid` resolves to the id its encoded form carries.
///
/// An `Iri` or `IriMatch` neither dictionary holds has no id, and takes the
/// `Sid` the ledger codes it by: the form a decoded producer (VALUES, a block
/// over another ledger) binds the same IRI in.
///
/// Returns `None` when the binding is already canonical or has no encoded
/// equivalent: neither of [`TermDicts`]' dictionaries holds the value, or its
/// datatype stays materialized on every lane. That is sound because every
/// lane, a batched one with novelty pending included, assigns ids from those
/// two dictionaries in the same order, so a value neither holds has no
/// encoded form anywhere.
///
/// The encoded identity fields are `(o_kind, o_key, dt_id, lang_id)` —
/// `i_val`/`t`/`op` are metadata excluded from `PartialEq`/`Hash`, and `p_id`
/// only participates for NUM_BIG (which this never produces).
pub(crate) fn encoded_equivalent(binding: &Binding, dicts: TermDicts<'_>) -> Option<Binding> {
    match binding {
        Binding::Sid { t, op, .. } => Some(canonical_iri_id(binding, dicts)?.into_binding(*t, *op)),
        Binding::Iri(_) | Binding::IriMatch { .. } => {
            let sid = coded_iri(binding, dicts)?;
            Some(match dicts.decoded_iri_id(&sid) {
                Some(id) => id.into_binding(None, None),
                None => Binding::sid(sid),
            })
        }
        Binding::EncodedPid { .. } => encoded_iri_canonical(binding, dicts).flatten(),
        Binding::Lit {
            val,
            dtc,
            t,
            op: _,
            p_id,
        } => {
            let (o_kind, o_key, dt_id, lang_id) = match (val, dtc) {
                (FlakeValue::String(s), DatatypeConstraint::LangTag(tag)) => {
                    let str_id = dicts.string_id(s)?;
                    // A language tag first seen in novelty never reaches an
                    // encoded binding (the overlay keeps it raw), so the
                    // persisted table is the whole of this lookup.
                    let lang_id = dicts.store.find_lang_id(tag)?;
                    (
                        ObjKind::LEX_ID.as_u8(),
                        u64::from(str_id),
                        DatatypeDictId::LANG_STRING.as_u16(),
                        lang_id,
                    )
                }
                (FlakeValue::String(s), DatatypeConstraint::Explicit(dt)) => {
                    let dt_id = if is_xsd(dt, xsd_names::STRING) {
                        DatatypeDictId::STRING.as_u16()
                    } else if dt.namespace_code == fluree_vocab::namespaces::FLUREE_DB
                        && dt.name.as_ref() == "fullText"
                    {
                        DatatypeDictId::FULL_TEXT.as_u16()
                    } else {
                        return None;
                    };
                    let str_id = dicts.string_id(s)?;
                    (ObjKind::LEX_ID.as_u8(), u64::from(str_id), dt_id, 0)
                }
                // JSON shares the string dictionary, keyed by its serialized text.
                (FlakeValue::Json(s), _) => {
                    let str_id = dicts.string_id(s)?;
                    (
                        ObjKind::JSON_ID.as_u8(),
                        u64::from(str_id),
                        DatatypeDictId::JSON.as_u16(),
                        0,
                    )
                }
                (FlakeValue::Long(v), DatatypeConstraint::Explicit(dt)) => {
                    let dt_id = if is_xsd(dt, xsd_names::INTEGER) {
                        DatatypeDictId::INTEGER.as_u16()
                    } else if is_xsd(dt, xsd_names::LONG) {
                        DatatypeDictId::LONG.as_u16()
                    } else {
                        return None;
                    };
                    (
                        ObjKind::NUM_INT.as_u8(),
                        ObjKey::encode_i64(*v).as_u64(),
                        dt_id,
                        0,
                    )
                }
                (FlakeValue::Double(v), DatatypeConstraint::Explicit(dt)) => {
                    let dt_id = if is_xsd(dt, xsd_names::DOUBLE) {
                        DatatypeDictId::DOUBLE.as_u16()
                    } else if is_xsd(dt, xsd_names::FLOAT) {
                        DatatypeDictId::FLOAT.as_u16()
                    } else {
                        return None;
                    };
                    let key = ObjKey::encode_f64(*v);
                    (ObjKind::NUM_F64.as_u8(), key.as_u64(), dt_id, 0)
                }
                // The temporal types `embedded_temporal_encoding` keeps
                // encoded. Their keys are the canonical value itself.
                (FlakeValue::Date(d), DatatypeConstraint::Explicit(dt))
                    if is_xsd(dt, xsd_names::DATE) =>
                {
                    (
                        ObjKind::DATE.as_u8(),
                        ObjKey::encode_date(d.days_since_epoch()).as_u64(),
                        DatatypeDictId::DATE.as_u16(),
                        0,
                    )
                }
                (FlakeValue::Time(t), DatatypeConstraint::Explicit(dt))
                    if is_xsd(dt, xsd_names::TIME) =>
                {
                    (
                        ObjKind::TIME.as_u8(),
                        ObjKey::encode_time(t.micros_since_midnight()).as_u64(),
                        DatatypeDictId::TIME.as_u16(),
                        0,
                    )
                }
                (FlakeValue::DateTime(dt_val), DatatypeConstraint::Explicit(dt))
                    if is_xsd(dt, xsd_names::DATE_TIME) =>
                {
                    (
                        ObjKind::DATE_TIME.as_u8(),
                        ObjKey::encode_datetime(dt_val.epoch_micros()).as_u64(),
                        DatatypeDictId::DATE_TIME.as_u16(),
                        0,
                    )
                }
                // A link scan binds a term as its handle.
                (FlakeValue::TripleTerm(term), _) => {
                    let (_, handle) =
                        crate::binary_scan::compose_term_handle(term, dicts.store, None).ok()?;
                    (ObjKind::TRIPLE_TERM.as_u8(), handle, 0, 0)
                }
                _ => return None,
            };
            Some(Binding::EncodedLit {
                o_kind,
                o_key,
                p_id: p_id.unwrap_or(0),
                dt_id,
                lang_id,
                i_val: fluree_db_core::list_index::NONE,
                t: t.unwrap_or(0),
                arena_g_id: NO_ARENA_GRAPH,
            })
        }
        _ => None,
    }
}

/// One store's term dictionaries as a query reads them: the persisted index
/// and the novelty dictionary layered over it.
///
/// Every id a query binds comes from these two, and every lane resolves a
/// term through them in one order, the persisted dictionary first, so a term
/// has one id whichever lane met it. A scan and the batched lanes bind a
/// subject minted since the last index by its novelty id while the rows a
/// scan cannot translate, VALUES and BIND carry the same term decoded: an
/// equality surface that resolved decoded terms through the persisted
/// dictionary alone would key the two apart. The batched lanes' key lookups,
/// every equality surface and the scan's overlay translation
/// (`resolve_subject_v3`) resolve a decoded term through this.
#[derive(Clone, Copy)]
pub(crate) struct TermDicts<'a> {
    store: &'a BinaryIndexStore,
    /// Present only when initialized and non-empty, so a query with nothing
    /// pending never probes it.
    novel_subjects: Option<&'a SubjectDictNovelty>,
    novel_strings: Option<&'a StringDictNovelty>,
    /// Per persisted predicate, whether its IRI is a subject minted in
    /// novelty, each found on the predicate's first key for the holder's
    /// lifetime ([`EqualityNorm`]) instead of a novelty probe per key.
    /// `None`: probe per key.
    novel_predicate_subjects: Option<&'a NovelPredicateSubjects>,
}

/// [`TermDicts`]' per-predicate memo of novelty subject ids: one slot per
/// persisted predicate, allocated on the first predicate key that needs it
/// and filled one predicate at a time, so a query probes the novelty
/// dictionary once per predicate it meets, never once per predicate the
/// index holds.
#[derive(Default)]
pub(crate) struct NovelPredicateSubjects(OnceLock<Box<[std::sync::atomic::AtomicU64]>>);

impl NovelPredicateSubjects {
    /// A slot not yet resolved.
    const UNRESOLVED: u64 = u64::MAX;
    /// A predicate whose IRI is no novelty subject.
    const NONE: u64 = u64::MAX - 1;

    fn get(
        &self,
        store: &BinaryIndexStore,
        subjects: &SubjectDictNovelty,
        p_id: u32,
    ) -> Option<u64> {
        use std::sync::atomic::{AtomicU64, Ordering};
        let slots = self.0.get_or_init(|| {
            (0..store.p_sid_table().len())
                .map(|_| AtomicU64::new(Self::UNRESOLVED))
                .collect()
        });
        let slot = slots.get(p_id as usize)?;
        match slot.load(Ordering::Relaxed) {
            Self::NONE => None,
            Self::UNRESOLVED => {
                let sid = &store.p_sid_table()[p_id as usize];
                let found = subjects.find_subject(sid.namespace_code, &sid.name);
                match found {
                    None => slot.store(Self::NONE, Ordering::Relaxed),
                    // A subject id sits below both sentinels; one that does
                    // not is answered unmemoized.
                    Some(s_id) if s_id < Self::NONE => slot.store(s_id, Ordering::Relaxed),
                    Some(_) => {}
                }
                found
            }
            s_id => Some(s_id),
        }
    }
}

impl<'a> TermDicts<'a> {
    pub(crate) fn new(store: &'a BinaryIndexStore, novelty: Option<&'a DictNovelty>) -> Self {
        let (subjects, strings) = novelty_layers(novelty);
        Self::from_layers(store, novelty, subjects, strings)
    }

    /// With which novelty layers hold entries already known
    /// ([`novelty_layers`]), so a caller that builds this per row does not
    /// walk the layer chain each time.
    #[inline]
    fn from_layers(
        store: &'a BinaryIndexStore,
        novelty: Option<&'a DictNovelty>,
        subjects: bool,
        strings: bool,
    ) -> Self {
        Self {
            store,
            novel_subjects: novelty.filter(|_| subjects).map(|dn| &dn.subjects),
            novel_strings: novelty.filter(|_| strings).map(|dn| &dn.strings),
            novel_predicate_subjects: None,
        }
    }

    /// [`Self::new`] without asking the novelty layers whether they hold
    /// anything: for a caller that resolves one term and builds this per
    /// call, where that question costs as much as the lookup it would skip.
    #[inline]
    pub(crate) fn for_one_lookup(
        store: &'a BinaryIndexStore,
        novelty: Option<&'a DictNovelty>,
    ) -> Self {
        let novelty = novelty.filter(|dn| dn.is_initialized());
        Self::from_layers(store, novelty, true, true)
    }

    /// The execution context's dictionaries, for the lanes that resolve terms
    /// to ids. Equality surfaces use [`EqualityNorm`], which also declines
    /// cross-ledger execution.
    pub(crate) fn of(ctx: &'a crate::context::ExecutionContext<'_>) -> Option<Self> {
        Some(Self::new(
            ctx.binary_store().map(Arc::as_ref)?,
            ctx.dict_novelty().map(Arc::as_ref),
        ))
    }

    /// The dictionaries a novelty-aware graph view resolves through.
    pub(crate) fn of_view(view: &'a fluree_db_binary_index::TermView) -> Self {
        Self::new(view.store(), view.dict_novelty().map(|dn| &**dn))
    }

    /// The subject id of `(ns_code, name)`: the persisted dictionary's, else
    /// the novelty dictionary's.
    #[inline]
    pub(crate) fn subject_id(&self, ns_code: u16, name: &str) -> std::io::Result<Option<u64>> {
        if let Some(s_id) = self.store.find_subject_id_by_parts(ns_code, name)? {
            return Ok(Some(s_id));
        }
        Ok(self.novel_subject_id(ns_code, name))
    }

    #[inline]
    fn novel_subject_id(&self, ns_code: u16, name: &str) -> Option<u64> {
        self.novel_subjects?.find_subject(ns_code, name)
    }

    /// The string-dictionary id of `value`, novelty first, then persisted.
    /// `None` also when the dictionary cannot be read.
    ///
    /// The novelty dictionary holds only strings the persisted one doesn't,
    /// so the order changes no answer; a novelty string skips the persisted
    /// lookup, which for a long string hashes it to probe for a key the tree
    /// can't hold.
    #[inline]
    fn string_id(&self, value: &str) -> Option<u32> {
        if let Some(str_id) = self.novel_strings.and_then(|n| n.find_string(value)) {
            return Some(str_id);
        }
        self.store.find_string_id(value).ok().flatten()
    }

    /// [`IriId`] of persisted predicate `p_id`'s IRI.
    #[inline]
    fn predicate_iri_id(&self, p_id: u32) -> IriId {
        if let Some(s_id) = self.store.predicate_subject_id(p_id) {
            return IriId::Subject(s_id);
        }
        // A predicate IRI first used as a subject or ref object since the
        // last index has a novelty subject id.
        if let Some(subjects) = self.novel_subjects {
            let novel = match self.novel_predicate_subjects {
                Some(memo) => memo.get(self.store, subjects, p_id),
                None => self
                    .store
                    .p_sid_table()
                    .get(p_id as usize)
                    .and_then(|sid| subjects.find_subject(sid.namespace_code, &sid.name)),
            };
            if let Some(s_id) = novel {
                return IriId::Subject(s_id);
            }
        }
        IriId::Predicate(p_id)
    }

    /// [`IriId`] of a decoded IRI. The predicate table answers first: an IRI
    /// outside every predicate's namespace, or of a name length no predicate
    /// there has, is rejected without hashing, and a predicate then costs a
    /// load instead of a subject-dictionary lookup. A predicate's subject id,
    /// when it has one, still wins ([`Self::predicate_iri_id`]).
    #[inline]
    fn decoded_iri_id(&self, sid: &Sid) -> Option<IriId> {
        if let Some(p_id) = self.store.predicate_id_for_sid(sid) {
            return Some(self.predicate_iri_id(p_id));
        }
        match self
            .store
            .find_subject_id_by_parts(sid.namespace_code, &sid.name)
        {
            Ok(Some(s_id)) => Some(IriId::Subject(s_id)),
            _ => self
                .novel_subject_id(sid.namespace_code, &sid.name)
                .map(IriId::Subject),
        }
    }
}

/// Whether an initialized novelty dictionary holds subjects, and strings.
fn novelty_layers(novelty: Option<&DictNovelty>) -> (bool, bool) {
    match novelty.filter(|dn| dn.is_initialized()) {
        Some(dn) => (!dn.subjects.is_empty(), !dn.strings.is_empty()),
        None => (false, false),
    }
}

/// The id an IRI canonically keys by in one store: its subject id when the
/// IRI has one, persisted or novelty, else its persisted predicate id.
///
/// The scan encodes one IRI as `EncodedPid` where a pattern reaches it as a
/// predicate and as `EncodedSid` where it is a subject or object, and decoded
/// producers (VALUES, BIND, a scan's predicates with novelty pending) carry
/// it as `Sid`/`Iri`. Every equality surface that keys IRIs by id goes through
/// this, so the forms of one IRI key alike and no surface carries its own
/// copy of the rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IriId {
    Subject(u64),
    Predicate(u32),
}

impl IriId {
    #[inline]
    fn into_binding(self, t: Option<i64>, op: Option<bool>) -> Binding {
        match self {
            IriId::Subject(s_id) => Binding::EncodedSid { s_id, t, op },
            IriId::Predicate(p_id) => Binding::EncodedPid { p_id },
        }
    }
}

/// The canonical form of an encoded IRI, without the decoded arms of
/// [`encoded_equivalent`]: `Some(Some(b))` replaces the binding with `b`,
/// `Some(None)` keeps it, `None` when the binding is not an encoded IRI. The
/// keyed surfaces ask this first, so an all-`EncodedSid` key returns at once
/// and an `EncodedPid` key costs the store's per-predicate load.
#[inline]
pub(crate) fn encoded_iri_canonical(
    binding: &Binding,
    dicts: TermDicts<'_>,
) -> Option<Option<Binding>> {
    match binding {
        Binding::EncodedSid { .. } => Some(None),
        // Canonical already unless its IRI is also a subject.
        Binding::EncodedPid { p_id } => Some(match dicts.predicate_iri_id(*p_id) {
            id @ IriId::Subject(_) => Some(id.into_binding(None, None)),
            IriId::Predicate(_) => None,
        }),
        _ => None,
    }
}

/// [`IriId`] of an IRI-valued binding; `None` for any other binding, for an
/// IRI no dictionary holds, or when the subject dictionary cannot be read.
/// A blank node resolves like any other subject.
#[inline]
pub(crate) fn canonical_iri_id(binding: &Binding, dicts: TermDicts<'_>) -> Option<IriId> {
    match binding {
        Binding::EncodedSid { s_id, .. } => Some(IriId::Subject(*s_id)),
        Binding::EncodedPid { p_id } => Some(dicts.predicate_iri_id(*p_id)),
        Binding::Sid { sid, .. } => dicts.decoded_iri_id(sid),
        Binding::Iri(_) | Binding::IriMatch { .. } => {
            dicts.decoded_iri_id(&coded_iri(binding, dicts)?)
        }
        _ => None,
    }
}

/// The `Sid` the ledger codes a binding's IRI by, for one that carries the
/// IRI (`Iri`, `IriMatch`). An IRI no dictionary holds keys by it, so that it
/// meets the same IRI bound as a `Sid`.
#[inline]
pub(crate) fn coded_iri(binding: &Binding, dicts: TermDicts<'_>) -> Option<Sid> {
    match binding {
        Binding::Iri(iri) | Binding::IriMatch { iri, .. } => Some(dicts.store.encode_iri(iri)),
        _ => None,
    }
}

fn is_xsd(dt: &Sid, name: &str) -> bool {
    dt.namespace_code == fluree_vocab::namespaces::XSD && dt.name.as_ref() == name
}

/// Store, novelty dictionary and graph view for representation
/// normalization at equality surfaces (DISTINCT, GROUP BY, MINUS, OPTIONAL,
/// semijoin, subquery keys). The dictionaries ([`TermDicts`]) give a decoded
/// binding its encoded form; the graph view decodes arena-backed NUM_BIG
/// values to their canonical numeric form.
///
/// Present only for single-ledger binary execution — the only mode that
/// emits encoded bindings, and the only mode where one store's dictionaries
/// are authoritative for every row. Build it once per operator: the graph
/// view is not free to construct.
pub(crate) struct EqualityNorm {
    store: Arc<BinaryIndexStore>,
    novelty: Option<Arc<DictNovelty>>,
    /// Which novelty layers hold entries ([`novelty_layers`]), read once.
    novel_subjects: bool,
    novel_strings: bool,
    /// See [`TermDicts`]'s field of the same name.
    novel_predicate_subjects: NovelPredicateSubjects,
    gv: Option<fluree_db_binary_index::TermView>,
}

impl EqualityNorm {
    #[inline]
    pub(crate) fn dicts(&self) -> TermDicts<'_> {
        TermDicts {
            novel_predicate_subjects: Some(&self.novel_predicate_subjects),
            ..TermDicts::from_layers(
                &self.store,
                self.novelty.as_deref(),
                self.novel_subjects,
                self.novel_strings,
            )
        }
    }

    pub(crate) fn parts(
        norm: &Option<Self>,
    ) -> (
        Option<TermDicts<'_>>,
        Option<&fluree_db_binary_index::TermView>,
    ) {
        match norm {
            Some(n) => (Some(n.dicts()), n.gv.as_ref()),
            None => (None, None),
        }
    }
}

/// The dictionaries equality surfaces normalize through, when single-ledger
/// binary execution applies (see [`EqualityNorm`]).
pub(crate) fn equality_dicts<'a>(
    ctx: &'a crate::context::ExecutionContext<'_>,
) -> Option<TermDicts<'a>> {
    if ctx.is_multi_ledger() {
        return None;
    }
    TermDicts::of(ctx)
}

/// Build an [`EqualityNorm`] when single-ledger binary execution applies.
pub(crate) fn equality_norm(ctx: &crate::context::ExecutionContext<'_>) -> Option<EqualityNorm> {
    if ctx.is_multi_ledger() {
        return None;
    }
    let (novel_subjects, novel_strings) = novelty_layers(ctx.dict_novelty().map(Arc::as_ref));
    Some(EqualityNorm {
        store: ctx.binary_store().cloned()?,
        novelty: ctx.dict_novelty().cloned(),
        novel_subjects,
        novel_strings,
        novel_predicate_subjects: NovelPredicateSubjects::default(),
        gv: ctx.term_view(),
    })
}

/// Normalize one binding for use in an equality/hash key.
pub(crate) fn normalize_for_key(
    binding: &Binding,
    dicts: Option<TermDicts<'_>>,
    gv: Option<&fluree_db_binary_index::TermView>,
) -> Result<Binding, crate::group_aggregate::Undecodable> {
    Ok(normalize_for_key_cow(binding, dicts, gv)?.into_owned())
}

/// [`normalize_for_key`] without the clone: an already-encoded binding (the
/// common case on the indexed scan path) is returned borrowed, so a hot
/// equality surface such as `DISTINCT` can hash and probe a row without
/// copying it and only materializes the key for rows it actually keeps.
///
/// Fails closed: an arena-backed literal is keyed by its value, so one that
/// cannot be decoded (no view, or an id the view does not hold) is an error,
/// never a key by its handle.
pub(crate) fn normalize_for_key_cow<'a>(
    binding: &'a Binding,
    dicts: Option<TermDicts<'_>>,
    gv: Option<&fluree_db_binary_index::TermView>,
) -> Result<std::borrow::Cow<'a, Binding>, crate::group_aggregate::Undecodable> {
    use std::borrow::Cow;
    // An encoded subject id is its own canonical key: the commonest key pays
    // nothing else.
    if let Binding::EncodedSid { .. } = binding {
        return Ok(Cow::Borrowed(binding));
    }
    if let Some(canonical) = dicts.and_then(|d| encoded_iri_canonical(binding, d)) {
        return Ok(match canonical {
            Some(b) => Cow::Owned(b),
            None => Cow::Borrowed(binding),
        });
    }
    // Arena-backed literals (NUM_BIG, VECTOR) normalize by DECODING: handles
    // are scoped per (graph, predicate), and one predicate's arena can hold
    // one value under two handles, so the encoded form is not a canonical key
    // for one value across handles, predicates or graphs, or against decoded
    // rows (VALUES, BIND, novelty raw-merge). The decoded value compares and
    // hashes by value.
    if is_arena_encoded(binding) {
        return Ok(Cow::Owned(crate::group_aggregate::materialize_encoded(
            binding, gv,
        )?));
    }
    Ok(match dicts.and_then(|d| encoded_equivalent(binding, d)) {
        Some(encoded) => Cow::Owned(encoded),
        None => Cow::Borrowed(binding),
    })
}

/// Whether two bindings are one RDF term, across the forms one term takes:
/// encoded or decoded, and an IRI as `EncodedPid` (reached as a predicate) or
/// `EncodedSid` (a subject or object). `Binding`'s `PartialEq` compares forms
/// structurally and answers `false` across them.
///
/// Equal bindings answer at once, and two bindings of one form other than
/// arena-backed literals (whose handles one value can have several of) are
/// two terms;
/// only a pair of different forms pays for canonicalization, through the same
/// [`normalize_for_key_cow`] the keyed equality surfaces use. `norm` is the
/// caller's, built once ([`equality_norm`]).
///
/// The commonest mixed pair, an encoded subject against a decoded one (a
/// batched lane's row against a scan with novelty pending), compares by
/// decoding the encoded side instead: the graph view memoizes that per
/// subject, where encoding the decoded side costs a dictionary lookup each
/// time.
///
/// An arena-backed literal (a big number or a vector) is only comparable
/// through a graph view: its handle names a value within one graph, so with
/// none this refuses rather than answer either way. Member scans of a union
/// of graphs bind those literals decoded, so no query reaches that refusal.
pub(crate) fn same_term(
    a: &Binding,
    b: &Binding,
    norm: &Option<EqualityNorm>,
) -> crate::error::Result<bool> {
    let gv = norm.as_ref().and_then(|n| n.gv.as_ref());
    if gv.is_none() && (is_arena_encoded(a) || is_arena_encoded(b)) {
        return Err(undecodable_arena_literal(a, b));
    }
    Ok(match one_form_answer(a, b) {
        Some(same) => same,
        None => {
            if let Some(same) = gv.and_then(|gv| encoded_against_decoded_subject(a, b, gv)) {
                return Ok(same);
            }
            // Vectors compare by value through their keys: a stored one reads
            // its arena slice in place rather than decoding.
            if crate::group_aggregate::is_vector_binding(a)
                || crate::group_aggregate::is_vector_binding(b)
            {
                use crate::group_aggregate::VectorKey;
                return match (VectorKey::of_binding(a, gv)?, VectorKey::of_binding(b, gv)?) {
                    (Some(x), Some(y)) => x
                        .same_value(&y)
                        .map_err(|err| crate::error::QueryError::from_io("vector comparison", err)),
                    _ => Ok(false),
                };
            }
            let (dicts, gv) = EqualityNorm::parts(norm);
            normalize_for_key_cow(a, dicts, gv)? == normalize_for_key_cow(b, dicts, gv)?
        }
    })
}

/// The refusal [`same_term`] answers an arena-backed literal with when no
/// graph view can decode it.
#[cold]
fn undecodable_arena_literal(a: &Binding, b: &Binding) -> crate::error::QueryError {
    debug_assert!(
        false,
        "arena-backed literal compared with no graph view: {a:?} vs {b:?}"
    );
    crate::error::QueryError::Internal(format!(
        "cannot compare an arena-backed literal without a graph view to decode it: \
         {a:?} vs {b:?}"
    ))
}

/// [`same_term`] for an `EncodedSid` against a decoded `Sid`, through the
/// view's decode (the one a scan binds the decoded form with). `None` for any
/// other pair, or when the id cannot be decoded.
#[inline]
fn encoded_against_decoded_subject(
    a: &Binding,
    b: &Binding,
    gv: &fluree_db_binary_index::TermView,
) -> Option<bool> {
    let (s_id, sid) = match (a, b) {
        (Binding::EncodedSid { s_id, .. }, Binding::Sid { sid, .. })
        | (Binding::Sid { sid, .. }, Binding::EncodedSid { s_id, .. }) => (*s_id, sid),
        _ => return None,
    };
    gv.resolve_subject_sid(s_id)
        .ok()
        .map(|decoded| decoded == *sid)
}

/// [`same_term`] for a caller that holds only the context, such as an inline
/// BIND: a pair that needs no canonicalization answers at once, an IRI or
/// dictionary literal canonicalizes through the context's dictionaries, and
/// an arena-backed literal builds the context's normalization to decode it.
pub(crate) fn same_term_in(
    a: &Binding,
    b: &Binding,
    ctx: Option<&crate::context::ExecutionContext<'_>>,
) -> crate::error::Result<bool> {
    if is_arena_encoded(a) || is_arena_encoded(b) {
        return same_term(a, b, &ctx.and_then(equality_norm));
    }
    Ok(match one_form_answer(a, b) {
        Some(same) => same,
        None => {
            let dicts = ctx.and_then(equality_dicts);
            normalize_for_key_cow(a, dicts, None)? == normalize_for_key_cow(b, dicts, None)?
        }
    })
}

/// The answer [`same_term`] gives without canonicalizing: `true` for equal
/// bindings, `false` for two of one form (other than arena-backed literals),
/// `None` for a pair of forms that must be canonicalized to compare.
#[inline]
fn one_form_answer(a: &Binding, b: &Binding) -> Option<bool> {
    if a == b {
        return Some(true);
    }
    if std::mem::discriminant(a) == std::mem::discriminant(b) && !is_arena_encoded(a) {
        return Some(false);
    }
    None
}

/// True if this is an encoded literal whose key is a handle into a per-graph,
/// per-predicate arena (a big number or a vector): the handle names a value
/// only within the graph and predicate that bound it, and is not the value's
/// only handle there (the vector arena does not deduplicate), so equality
/// surfaces key it by decoded value.
#[inline]
pub(crate) fn is_arena_encoded(binding: &Binding) -> bool {
    matches!(
        binding,
        Binding::EncodedLit { o_kind, .. } if crate::binding::is_arena_kind(*o_kind)
    )
}

/// What crosses between a context and a scope derived from it (a `GRAPH`
/// scope, a `SERVICE` body) that the receiving side could not decode.
///
/// An encoded binding names a term of its store and dictionary novelty, and an
/// arena literal carries the graph it was read from, so scopes over one store
/// and novelty pass bindings on encoded, both ways. A side that could not
/// decode them gets them decoded, through the other side's view:
///
/// - a side with no [`term_view`]: a cross-ledger body, which runs with no
///   store, on the way in; an outer default graph whose members are not
///   certified to one store (they decode as they scan) on the way out;
/// - both sides, when each reads a store or novelty of its own (the ledger at
///   another time): an id of one names another term in the other.
///
/// [`term_view`]: crate::context::ExecutionContext::term_view
pub(crate) struct ScopeCrossing {
    /// Decodes what enters a scope that cannot decode it.
    enter: Option<fluree_db_binary_index::TermView>,
    /// Decodes what leaves for an outer context that cannot decode it.
    leave: Option<fluree_db_binary_index::TermView>,
}

impl ScopeCrossing {
    /// The crossing between `outer` and a `scope` derived from it.
    pub(crate) fn between(
        outer: &crate::context::ExecutionContext<'_>,
        scope: &crate::context::ExecutionContext<'_>,
    ) -> Self {
        let (outer_view, scope_view) = (outer.term_view(), scope.term_view());
        if outer_view.is_some()
            && scope_view.is_some()
            && !outer.terms().shares_ids_with(scope.terms())
        {
            return Self {
                enter: outer_view,
                leave: scope_view,
            };
        }
        let (enter, leave) = match (outer_view, scope_view) {
            (Some(outer_view), None) => (Some(outer_view), None),
            (None, Some(scope_view)) => (None, Some(scope_view)),
            _ => (None, None),
        };
        Self { enter, leave }
    }

    /// Decode the encoded bindings of a row that seeds the scope, when the
    /// scope cannot decode them.
    pub(crate) fn enter(&self, row: &mut [Binding]) -> crate::error::Result<()> {
        let Some(view) = self.enter.as_ref() else {
            return Ok(());
        };
        for binding in row.iter_mut().filter(|b| b.is_encoded()) {
            *binding = crate::group_aggregate::materialize_encoded(binding, Some(view))?;
        }
        Ok(())
    }

    /// [`Self::enter`] for a whole seeding batch.
    pub(crate) fn enter_batch(
        &self,
        batch: &crate::binding::Batch,
    ) -> crate::error::Result<crate::binding::Batch> {
        if self.enter.is_none() {
            return Ok(batch.clone());
        }
        let (schema, mut columns, len) = batch.clone().into_parts();
        for column in &mut columns {
            self.enter(column)?;
        }
        crate::binding::Batch::from_parts(schema, columns, len)
            .map_err(|e| crate::error::QueryError::Internal(e.to_string()))
    }

    /// Whether bindings leave the scope as they are: the outer context reads
    /// the scope's store, so there is nothing to decode on the way out.
    #[inline]
    pub(crate) fn leaves_unchanged(&self) -> bool {
        self.leave.is_none()
    }

    /// [`Self::leave`] for a column, or for `rows` of it. A column that
    /// leaves unchanged is cloned without visiting each binding through
    /// `leave`, as [`Self::enter_batch`] does on the way in.
    pub(crate) fn leave_column(
        &self,
        column: &[Binding],
        rows: Option<&[usize]>,
    ) -> crate::error::Result<Vec<Binding>> {
        use crate::group_aggregate::TryCollectVec;
        match (rows, self.leaves_unchanged()) {
            (None, true) => Ok(column.to_vec()),
            (Some(rows), true) => Ok(rows.iter().map(|&row| column[row].clone()).collect()),
            (None, false) => column
                .iter()
                .map(|b| self.leave(b.clone()))
                .try_collect_vec(),
            (Some(rows), false) => rows
                .iter()
                .map(|&row| self.leave(column[row].clone()))
                .try_collect_vec(),
        }
    }

    /// A batched scope's output in `schema`: the parent columns (the first
    /// `parent_len`) as they came in, and the scope's own columns leaving
    /// through [`Self::leave_column`]. When nothing decodes and `batch` holds
    /// every column, the columns are moved out of it rather than copied.
    pub(crate) fn leave_batch(
        &self,
        batch: crate::binding::Batch,
        schema: &std::sync::Arc<[crate::var_registry::VarId]>,
        parent_len: usize,
    ) -> crate::error::Result<crate::binding::Batch> {
        let moves = self.leaves_unchanged()
            && schema.iter().enumerate().all(|(i, var)| {
                // A repeated var would be dropped by `project_owned`.
                batch.column(*var).is_some() && !schema[..i].contains(var)
            });
        if moves {
            return Ok(batch.project_owned(schema));
        }
        let rows = batch.len();
        let columns = schema
            .iter()
            .enumerate()
            .map(|(i, var)| match batch.column(*var) {
                Some(col) if i < parent_len => Ok(col.to_vec()),
                Some(col) => self.leave_column(col, None),
                None => Ok(vec![Binding::Unbound; rows]),
            })
            .collect::<crate::error::Result<Vec<Vec<Binding>>>>()?;
        Ok(crate::binding::Batch::new(schema.clone(), columns)?)
    }

    /// `binding`, bound inside the scope, decoded when the outer context
    /// cannot decode it.
    pub(crate) fn leave(&self, binding: Binding) -> crate::error::Result<Binding> {
        match &self.leave {
            Some(view) if binding.is_encoded() => Ok(crate::group_aggregate::materialize_encoded(
                &binding,
                Some(view),
            )?),
            _ => Ok(binding),
        }
    }
}

/// An encoded binding's term, read through `terms`: an encoded subject or
/// predicate as its `Sid`, an encoded literal as its value with datatype or
/// language. A decoded binding is returned as it is.
///
/// The one decoder of encoded bindings: every reader that needs the term a
/// binding names — aggregates, ORDER BY, the result formatters — goes
/// through it, so an id minted since the last index decodes the same way
/// everywhere.
pub fn decode_binding(binding: &Binding, terms: &TermView) -> std::io::Result<Binding> {
    let store = terms.store();
    Ok(match binding {
        Binding::EncodedSid { s_id, .. } => Binding::sid(terms.resolve_subject_sid(*s_id)?),
        Binding::EncodedPid { p_id } => match store.resolve_predicate_iri(*p_id) {
            Some(iri) => Binding::sid(store.encode_iri(iri)),
            None => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("unknown predicate id {p_id}"),
                ))
            }
        },
        Binding::EncodedLit {
            o_kind,
            o_key,
            p_id,
            dt_id,
            lang_id,
            i_val,
            t,
            arena_g_id,
        } => match terms.decode_value_from_kind(
            *o_kind,
            *o_key,
            *p_id,
            *dt_id,
            *lang_id,
            *arena_g_id,
        )? {
            FlakeValue::Ref(sid) => Binding::sid(sid),
            val => {
                let dtc = match store
                    .decode_meta(*lang_id, *i_val)
                    .and_then(|m| m.lang.map(Arc::from))
                {
                    Some(lang) => DatatypeConstraint::LangTag(lang),
                    None => DatatypeConstraint::Explicit(
                        store
                            .resolve_dt_id_sid_for_value(*dt_id, &val)
                            .unwrap_or_else(|| Sid::new(0, "")),
                    ),
                };
                Binding::Lit {
                    val,
                    dtc,
                    t: Some(*t),
                    op: None,
                    p_id: Some(*p_id),
                }
            }
        },
        _ => binding.clone(),
    })
}

/// Build a materialized object binding for the binary scan path.
///
/// `op` mirrors the meaning in `late_materialized_object_binding`: it is
/// `Some(...)` only in history mode and is threaded onto the ref- and
/// literal-valued binding alike, so downstream `T(?v)` / `OP(?v)`
/// resolves uniformly across object types.
pub(crate) fn materialized_object_binding(
    store: &BinaryIndexStore,
    o_type: u16,
    p_id: u32,
    val: FlakeValue,
    t: Option<i64>,
    op: Option<bool>,
) -> Binding {
    match val {
        FlakeValue::Ref(sid) => Binding::Sid {
            sid,
            t,
            op,
            home: None,
        },
        other => {
            let dtc = match store.resolve_lang_tag(o_type).map(Arc::from) {
                Some(lang) => DatatypeConstraint::LangTag(lang),
                None => DatatypeConstraint::Explicit(
                    store
                        .resolve_datatype_sid_for_value(o_type, &other)
                        .unwrap_or_else(|| Sid::new(0, "")),
                ),
            };
            Binding::Lit {
                val: other,
                dtc,
                t,
                op,
                p_id: Some(p_id),
            }
        }
    }
}

/// The primary `Sid` a BM25 / vector hit names, when that is the form an
/// equality key must use. Without dictionaries (no binary store) and where
/// scans bind plain `Sid`s ([`ExecutionContext::scans_bind_sids`]), a hit's
/// `IriMatch` names the subject an ordinary scan binds as a `Sid`, yet never
/// hash-matches it (#2680); keying the hit by its `Sid` makes the two forms
/// equal. Across ledgers every reference is an `IriMatch` and its `Sid` is
/// its own ledger's, so it stays keyed by its IRI.
///
/// [`ExecutionContext::scans_bind_sids`]: crate::context::ExecutionContext::scans_bind_sids
pub(crate) fn search_hit_primary_sid<'a>(
    binding: &'a Binding,
    dicts: Option<TermDicts<'_>>,
    scans_bind_sids: bool,
) -> Option<&'a Sid> {
    match binding {
        Binding::IriMatch { primary_sid, .. } if dicts.is_none() && scans_bind_sids => {
            Some(primary_sid)
        }
        _ => None,
    }
}

/// The IRI a subject-position binding names, across its forms (`Sid`,
/// `EncodedSid`, `IriMatch`, `Iri`); `None` for anything else or when the
/// context cannot decode it.
fn subject_iri_in(b: &Binding, ctx: &crate::context::ExecutionContext<'_>) -> Option<String> {
    match b {
        Binding::Iri(iri) => Some(iri.to_string()),
        Binding::IriMatch { iri, .. } => Some(iri.to_string()),
        Binding::Sid { sid, .. } => ctx.decode_sid(sid),
        Binding::EncodedSid { s_id, .. } => ctx.resolve_subject_iri(*s_id)?.ok(),
        _ => None,
    }
}

/// Whether a value a row already binds and a term a graph-source search
/// returns are one term. A hit arrives as an `IriMatch` or `Iri`, a bound
/// value as a `Sid` or `EncodedSid`; [`same_term_in`] answers across the forms
/// it can canonicalize, and the rest compare by the IRI each names.
pub(crate) fn same_search_term_in(
    existing: &Binding,
    candidate: &Binding,
    ctx: &crate::context::ExecutionContext<'_>,
) -> crate::error::Result<bool> {
    if same_term_in(existing, candidate, Some(ctx))? {
        return Ok(true);
    }
    Ok(
        match (
            subject_iri_in(existing, ctx),
            subject_iri_in(candidate, ctx),
        ) {
            (Some(a), Some(b)) => a == b,
            _ => false,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A column leaves a scope as it is when the crossing has nothing to
    /// decode, whole or by rows. With a decoder, every encoded binding goes
    /// through it, which over an empty store fails rather than passing a
    /// store's id out to a context that can't read it; a decoded binding
    /// passes either way.
    #[test]
    fn a_column_leaves_unchanged_only_when_nothing_decodes() {
        let encoded = Binding::EncodedSid {
            s_id: 7,
            t: None,
            op: None,
        };
        let decoded = Binding::lit(
            fluree_db_core::FlakeValue::Long(1),
            fluree_db_core::Sid::new(2, "long"),
        );
        let column = vec![encoded.clone(), decoded.clone(), encoded.clone()];

        let same_store = ScopeCrossing {
            enter: None,
            leave: None,
        };
        assert!(same_store.leaves_unchanged());
        assert_eq!(same_store.leave_column(&column, None).unwrap(), column);
        assert_eq!(
            same_store.leave_column(&column, Some(&[2, 1])).unwrap(),
            vec![encoded.clone(), decoded.clone()]
        );

        let decoding = ScopeCrossing {
            enter: None,
            leave: Some(fluree_db_binary_index::TermView::new(
                std::sync::Arc::new(fluree_db_binary_index::BinaryIndexStore::empty()),
                None,
            )),
        };
        assert!(!decoding.leaves_unchanged());
        assert!(decoding.leave_column(&column, None).is_err());
        assert!(decoding.leave_column(&column, Some(&[0])).is_err());
        assert_eq!(
            decoding.leave_column(&column, Some(&[1])).unwrap(),
            vec![decoded]
        );
    }

    /// A batch that leaves a scope unchanged has its columns moved out, not
    /// copied: each output column is the input's own buffer, in the scope's
    /// order. A column the batch lacks is still bound to nothing, and with a
    /// decoder the scope's columns still go through it.
    #[test]
    fn a_batch_that_leaves_unchanged_moves_its_columns() {
        use crate::binding::Batch;
        use crate::var_registry::VarId;
        use std::sync::Arc;

        let long = |i: i64| {
            Binding::lit(
                fluree_db_core::FlakeValue::Long(i),
                fluree_db_core::Sid::new(2, "long"),
            )
        };
        let encoded = Binding::EncodedSid {
            s_id: 7,
            t: None,
            op: None,
        };
        let (p, s, o, extra) = (VarId(0), VarId(1), VarId(2), VarId(9));
        // The inner order differs from the scope's, with a column it drops.
        let inner = || {
            Batch::new(
                Arc::from(vec![s, extra, p, o]),
                vec![
                    vec![long(1), long(2)],
                    vec![long(9), long(9)],
                    vec![encoded.clone(), encoded.clone()],
                    vec![long(5), long(6)],
                ],
            )
            .unwrap()
        };
        let buffer = |b: &Batch, v| b.column(v).unwrap().as_ptr();
        let schema: Arc<[VarId]> = Arc::from(vec![p, s, o]);

        let same_store = ScopeCrossing {
            enter: None,
            leave: None,
        };
        let batch = inner();
        let before = [buffer(&batch, p), buffer(&batch, s), buffer(&batch, o)];
        let out = same_store.leave_batch(batch, &schema, 1).unwrap();
        assert_eq!(out.schema(), &schema[..]);
        assert_eq!(
            [buffer(&out, p), buffer(&out, s), buffer(&out, o)],
            before,
            "the columns are moved, not copied"
        );
        assert_eq!(out.column(s).unwrap(), &[long(1), long(2)]);

        let missing: Arc<[VarId]> = Arc::from(vec![p, s, VarId(7)]);
        let out = same_store.leave_batch(inner(), &missing, 1).unwrap();
        assert_eq!(out.schema(), &missing[..]);
        assert_eq!(
            out.column(VarId(7)).unwrap(),
            &[Binding::Unbound, Binding::Unbound]
        );

        let decoding = ScopeCrossing {
            enter: None,
            leave: Some(fluree_db_binary_index::TermView::new(
                std::sync::Arc::new(fluree_db_binary_index::BinaryIndexStore::empty()),
                None,
            )),
        };
        // The encoded `p` is a parent column, which passes as it is.
        let parent_first: Arc<[VarId]> = Arc::from(vec![p, s]);
        let out = decoding.leave_batch(inner(), &parent_first, 1).unwrap();
        assert_eq!(out.column(p).unwrap(), &[encoded.clone(), encoded.clone()]);
        // As a scope column it goes through the decoder, which over an empty
        // store fails rather than passing the store's id out.
        let scope_first: Arc<[VarId]> = Arc::from(vec![s, p]);
        assert!(decoding.leave_batch(inner(), &scope_first, 1).is_err());
    }

    #[test]
    fn late_materialized_object_binding_keeps_dates_encoded() {
        let binding = late_materialized_object_binding(
            OType::XSD_DATE.as_u16(),
            12_345,
            7,
            0,
            fluree_db_core::list_index::NONE,
            None,
            0,
        )
        .expect("xsd:date should stay encoded");

        assert!(matches!(
            binding,
            Binding::EncodedLit {
                o_kind,
                o_key: 12_345,
                p_id: 7,
                dt_id,
                ..
            } if o_kind == ObjKind::DATE.as_u8()
                && dt_id == DatatypeDictId::DATE.as_u16()
        ));
    }

    #[test]
    fn late_materialized_object_binding_declines_inline_decimal() {
        // Inline decimals decode cheaply, so the encoded fast path declines and
        // the caller materializes a FlakeValue::Decimal — they never become an
        // EncodedLit (which would need every equality surface to learn NUM_DEC).
        use fluree_db_core::value_id::ObjKey;
        let binding = late_materialized_object_binding(
            OType::XSD_DECIMAL_INLINE.as_u16(),
            ObjKey::encode_decimal(&"19.99".parse().unwrap())
                .unwrap()
                .as_u64(),
            7,
            0,
            fluree_db_core::list_index::NONE,
            None,
            0,
        );
        assert!(binding.is_none());
    }

    #[test]
    fn late_materialized_object_binding_keeps_datetime_encoded() {
        let binding = late_materialized_object_binding(
            OType::XSD_DATE_TIME.as_u16(),
            98_765,
            11,
            0,
            fluree_db_core::list_index::NONE,
            None,
            0,
        )
        .expect("xsd:dateTime should stay encoded");

        assert!(matches!(
            binding,
            Binding::EncodedLit {
                o_kind,
                o_key: 98_765,
                p_id: 11,
                dt_id,
                ..
            } if o_kind == ObjKind::DATE_TIME.as_u8()
                && dt_id == DatatypeDictId::DATE_TIME.as_u16()
        ));
    }

    /// The three string-dictionary datatypes with a reserved `DatatypeDictId`
    /// keep their encoded form, and each gets its own id — the encoded triple
    /// is the whole of the term's identity.
    #[test]
    fn late_materialized_object_binding_keeps_reserved_string_datatypes_encoded() {
        for (o_type, want_dt, want_lang) in [
            (OType::XSD_STRING, DatatypeDictId::STRING, 0),
            (OType::FULLTEXT, DatatypeDictId::FULL_TEXT, 0),
            (OType::lang_string(3), DatatypeDictId::LANG_STRING, 3),
        ] {
            let binding = late_materialized_object_binding(
                o_type.as_u16(),
                42,
                5,
                0,
                fluree_db_core::list_index::NONE,
                None,
                0,
            )
            .unwrap_or_else(|| panic!("{o_type:?} should stay encoded"));
            assert!(
                matches!(
                    binding,
                    Binding::EncodedLit { o_kind, o_key: 42, dt_id, lang_id, .. }
                        if o_kind == ObjKind::LEX_ID.as_u8()
                            && dt_id == want_dt.as_u16()
                            && lang_id == want_lang
                ),
                "{o_type:?}"
            );
        }
    }

    /// Every other string-dictionary datatype has only a per-ledger id, which
    /// `EncodedLit` cannot carry — encoding one meant borrowing `xsd:string`'s
    /// id and losing the term's identity (#1729). They stay materialized, so
    /// the caller decodes and attaches the exact datatype `Sid`.
    #[test]
    fn late_materialized_object_binding_leaves_other_string_datatypes_materialized() {
        for o_type in [
            OType::XSD_ANY_URI,
            OType::XSD_TOKEN,
            OType::XSD_NORMALIZED_STRING,
            OType::XSD_LANGUAGE,
            OType::XSD_BASE64_BINARY,
            OType::XSD_HEX_BINARY,
            OType::customer_datatype(DatatypeDictId::RESERVED_COUNT),
        ] {
            assert_eq!(
                OType::from_u16(o_type.as_u16()).decode_kind(),
                DecodeKind::StringDict,
                "{o_type:?} is expected to be a string-dictionary type"
            );
            assert!(
                late_materialized_object_binding(
                    o_type.as_u16(),
                    42,
                    5,
                    0,
                    fluree_db_core::list_index::NONE,
                    None,
                    0
                )
                .is_none(),
                "{o_type:?} must not borrow another datatype's dictionary id"
            );
        }
    }

    /// The decode lane and the probe-substitution mirror
    /// ([`crate::binding::is_string_dict_term`]) have to agree on what the
    /// string-dictionary lane is, or a literal is one term to the join and
    /// another to equality.
    #[test]
    fn the_two_string_dict_relations_agree() {
        use crate::binding::is_string_dict_term;

        for o_type in [OType::XSD_STRING, OType::FULLTEXT, OType::lang_string(1)] {
            let b = late_materialized_object_binding(
                o_type.as_u16(),
                1,
                1,
                0,
                fluree_db_core::list_index::NONE,
                None,
                0,
            )
            .unwrap_or_else(|| panic!("{o_type:?} should stay encoded"));
            assert!(is_string_dict_term(&b), "encoded {o_type:?}");
        }
        // What the decode lane declines arrives materialized, and the mirror
        // recognizes it there.
        for dt in [fluree_vocab::xsd_names::ANY_URI, "custom"] {
            let lit = Binding::lit(
                FlakeValue::String("abc".to_string()),
                Sid::new(fluree_vocab::namespaces::XSD, dt),
            );
            assert!(is_string_dict_term(&lit), "materialized {dt}");
        }
        // Numerics are outside the lane on both sides — the join stays lenient
        // across their subtypes.
        let n = late_materialized_object_binding(
            OType::XSD_INTEGER.as_u16(),
            1,
            1,
            0,
            fluree_db_core::list_index::NONE,
            None,
            0,
        )
        .expect("xsd:integer stays encoded");
        assert!(!is_string_dict_term(&n));
        assert!(!is_string_dict_term(&Binding::lit(
            FlakeValue::Long(1),
            Sid::new(
                fluree_vocab::namespaces::XSD,
                fluree_vocab::xsd_names::INTEGER
            ),
        )));
        // …including one a cast builds string-backed. `xsd:float(?o)` yields a
        // `String` value under `xsd:float`, and constraining a probe with it
        // would narrow a join that never touches the string dictionary.
        assert!(!is_string_dict_term(&Binding::lit(
            FlakeValue::String("1.5".to_string()),
            Sid::new(
                fluree_vocab::namespaces::XSD,
                fluree_vocab::xsd_names::FLOAT
            ),
        )));
    }
}
