//! Hydration formatter — materializes a Sid into a nested JSON-LD object by
//! recursively fetching its properties.
//!
//! Each hydration column carries its own root, level, and depth budget. The
//! formatter dispatches per column: a variable root reads the row's binding
//! and expands that subject; an IRI-constant root expands the named subject
//! directly; non-hydration (`Var`) columns are formatted by the regular
//! flat-binding formatters.
//!
//! # Supported Syntax
//!
//! ```json
//! // Variable-bound hydration
//! {"select": {"?person": ["*", {"ex:friend": ["*"]}]},
//!  "where": {"@id": "?person", "type": "ex:User"}}
//!
//! // With depth parameter for auto-expansion
//! {"select": {"?s": ["*"]}, "depth": 3, "where": ...}
//!
//! // IRI constant root (no WHERE needed)
//! {"select": {"ex:alice": ["*"]}}
//!
//! // Multiple hydration columns: each row is [expanded_a, expanded_b].
//! {"select": [{"?person": ["*"]}, {"?org": ["*"]}],
//!  "where": {"@id": "?person", "ex:worksFor": "?org"}}
//!
//! // Hydration columns mixed with flat variables.
//! {"select": ["?age", {"?person": ["*"]}],
//!  "where": {"@id": "?person", "ex:age": "?age"}}
//! ```
//!
//! # Output cardinality
//!
//! Solution rows generally map 1:1 to output rows, except when no column
//! depends on any solution binding (every column is an IRI-constant
//! hydration). In that case the output is independent of the row, so the
//! formatter emits a single row regardless of how many solutions the WHERE
//! produced. An empty solution set still produces no rows.
//!
//! A variable root that's unbound for a given solution renders as `null` in
//! that cell rather than dropping the entire row.

use super::config::{FormatterConfig, OutputFormat};
use super::datatype::{ill_typed_json_literal, json_document, may_print_bare};
use super::iri::IriCompactor;
use super::{FormatError, Result};
use crate::view::{LiveNodes, Shown};
use crate::QueryResult;
use fluree_db_core::comparator::IndexType;
use fluree_db_core::list_index::{self, Item, Leaf};
use fluree_db_core::query_bounds::RangeOptions;
use fluree_db_core::range::{RangeMatch, RangeTest};
use fluree_db_core::value::FlakeValue;
use fluree_db_core::{Flake, FlakeMeta, GraphDbRef, LedgerSnapshot, Sid, Tracker};
use fluree_db_policy::PolicyContext;
use fluree_db_query::binding::Binding;
use fluree_db_query::ir::{
    Column, ForwardItem, HydrationSpec, NestedModifiers, NestedOrderKey, NestedSelectSpec, Root,
};
use fluree_db_query::QueryPolicyEnforcer;
use fluree_vocab::namespaces::{BLANK_NODE, JSON_LD, RDF};
use fluree_vocab::rdf::{self, TYPE as RDF_TYPE_IRI};
use futures::future::BoxFuture;
use futures::stream::{self, StreamExt, TryStreamExt};
use futures::FutureExt;
use serde_json::{json, Value as JsonValue};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

/// Cache key: `(Sid, local_spec_hash, depth_remaining, root_canonical_iri)`.
///
/// The `local_spec_hash` is computed from the current `NestedSelectSpec`,
/// NOT any top-level spec. This serves two purposes:
/// - Different nested hydrations of the same Sid produce different entries.
/// - Multiple top-level hydration columns share entries when they land on
///   the same Sid with structurally identical levels, and stay separated
///   when their levels differ.
///
/// The leading `usize` is the active view index (`HydrationFormatter::active_idx`):
/// a `Sid` is view-local, so the same bytes can name different subjects across
/// ledgers, and the index uniquely identifies the view within a single
/// hydration's shared cache. It replaces the active ledger `Arc<str>` to avoid
/// hashing and `Arc`-cloning a string on every `format_subject` call. The
/// trailing `Option<Arc<str>>` is the root subject's canonical IRI (present
/// only for multi-ledger `IriMatch` roots). Both participate so a cross-ledger
/// query can never serve one ledger's rendering for another ledger's subject
/// (issue #1259).
type CacheKey = (usize, Sid, u64, usize, Option<Arc<str>>);

/// Per-response hydration caches, threaded through the recursive formatter.
///
/// - `results`: memoizes a subject's finished JSON so a subject reached many
///   times in one response (shared ancestors/units, multiply-referenced
///   entities) is hydrated once.
/// - `reencoded_levels`: memoizes a level re-encoded into a target ledger's dict
///   (issue #1295), keyed by `(target view index, level address)` — re-encoded
///   once per `(level, target)`, then shared via `Arc` instead of re-cloning the
///   sub-tree per crossing. The address key is stable for the response (originals
///   live in the `HydrationSpec`), only ever compared, never dereferenced.
#[derive(Default)]
struct HydrationCaches {
    results: HashMap<CacheKey, JsonValue>,
    reencoded_levels: HashMap<(usize, usize), Arc<NestedSelectSpec>>,
    /// Post-policy wildcard subject flakes, shared across rows, levels, and
    /// nested ref expansion; bulk-populated by [`prefetch_wildcard_roots`].
    /// Keyed by primary-view Sid — single-ledger only (dataset mode routes
    /// per-ledger views whose Sids share an encoding space).
    subject_flakes: HashMap<Sid, Arc<Vec<Flake>>>,
}

/// Depth bookkeeping for one hydration call.
///
/// Each hydration column carries its own budget; threading the pair as a
/// single value (instead of two parallel `usize` parameters) keeps the
/// recursive signatures small and puts the descent / expansion-gate logic
/// on the type itself.
#[derive(Copy, Clone)]
struct DepthBudget {
    /// Current recursion depth (0 at a column's root).
    current: usize,
    /// Auto-expansion budget for this column.
    max: usize,
}

impl DepthBudget {
    /// Budget at a column's root: depth 0, with the column's `max`.
    fn root(max: usize) -> Self {
        Self { current: 0, max }
    }

    /// Budget for one level of recursive descent.
    fn descend(self) -> Self {
        Self {
            current: self.current + 1,
            max: self.max,
        }
    }

    /// Levels of auto-expansion still permitted (for cache keying).
    fn remaining(self) -> usize {
        self.max.saturating_sub(self.current)
    }

    /// Whether auto-expansion (no explicit sub-spec) is still permitted at
    /// this level — i.e. there's at least one descent left in the budget.
    fn can_expand(self) -> bool {
        self.current < self.max
    }
}

/// Context for formatting a specific predicate's values.
struct PredicateContext<'a> {
    /// The predicate SID being formatted.
    pred: &'a Sid,
    /// The flakes to format.
    flakes: &'a [&'a Flake],
    /// Explicit nested selection spec for this predicate (if any).
    explicit_sub_spec: Option<&'a NestedSelectSpec>,
    /// Only ordinary rdf:type values use the @type keyword's string form.
    type_strings: bool,
}

/// Build the forward-predicate allow-list for one hydration level.
///
/// Returned to the range provider via [`RangeOptions::predicate_filter`] so
/// the SPOT-per-subject scan can skip dict touches on unselected predicates.
///
/// - `Wildcard`: returns `None` — the projection wants every predicate, so
///   no filter is applied and the legacy decode-everything path runs.
/// - `Explicit` with no `ForwardItem::Property` entries (e.g., `@id`-only or
///   reverse-only): still returns `Some(empty)`. The range provider will
///   short-circuit every base row, which is correct — no forward predicate
///   was selected.
///
/// `ForwardItem::Id` is skipped because `@id` is derived from the subject
/// Sid in the caller, not from a flake. Reverse predicates are not included
/// either — they go through `fetch_reverse_properties`, which already does
/// a single-predicate POST scan and isn't affected by this filter.
fn predicate_filter_for_level(level: &NestedSelectSpec) -> Option<Arc<[Sid]>> {
    match level {
        NestedSelectSpec::Wildcard { .. } => None,
        NestedSelectSpec::Explicit { forward, .. } => {
            let preds: Vec<Sid> = forward
                .iter()
                .filter_map(|item| match item {
                    ForwardItem::Property { predicate, .. } => Some(predicate.clone()),
                    ForwardItem::Id => None,
                })
                .collect();
            Some(Arc::from(preds))
        }
    }
}

/// Re-encode a hydration level's IMMEDIATE predicate `Sid`s from the lowering
/// (primary) dict into `target`'s dict (issue #1295). The spec is lowered once
/// against the primary dict, so its `Sid`s miss any target ledger whose codes
/// diverge, dropping predicates in non-reserved namespaces.
///
/// **Shallow**: `sub_spec`s and reverse/refinement values stay in lowering-dict
/// form and are re-encoded at their own crossing, so the decode source is ALWAYS
/// the lowering view — never `self`, which may be non-primary in a depth-N chain.
/// A predicate `target` can't encode is dropped (it can hold no such flake),
/// mirroring the subject-side `encode_iri_strict` in `expand_ref`; one of a view
/// that `is_live` is kept, as its attached source can supply it.
///
/// Mirror of the WHERE-scan's per-graph re-encode (`fluree_db_query::binary_scan`'s
/// `reencode_sid`); that one preserves an unencodable `Sid`, this one drops it —
/// keep the vocabulary in sync.
fn reencode_level_for_view(
    level: &NestedSelectSpec,
    lowering: &IriCompactor,
    target: &LedgerSnapshot,
    is_live: bool,
) -> NestedSelectSpec {
    let reencode = |sid: &Sid| -> Option<Sid> {
        let iri = lowering.decode_sid(sid).ok()?;
        match is_live {
            true => target.encode_iri(&iri),
            false => target.encode_iri_strict(&iri),
        }
    };
    let reencode_map = |m: &std::collections::HashMap<Sid, Option<Box<NestedSelectSpec>>>| {
        m.iter()
            .filter_map(|(k, v)| Some((reencode(k)?, v.clone())))
            .collect()
    };
    match level {
        NestedSelectSpec::Explicit { forward, reverse } => NestedSelectSpec::Explicit {
            forward: forward
                .iter()
                .filter_map(|item| match item {
                    ForwardItem::Id => Some(ForwardItem::Id),
                    ForwardItem::Property {
                        predicate,
                        sub_spec,
                        modifiers,
                    } => Some(ForwardItem::Property {
                        predicate: reencode(predicate)?,
                        sub_spec: sub_spec.clone(),
                        modifiers: reencode_modifiers(modifiers.as_deref(), &reencode),
                    }),
                })
                .collect(),
            reverse: reencode_map(reverse),
        },
        NestedSelectSpec::Wildcard {
            refinements,
            reverse,
        } => NestedSelectSpec::Wildcard {
            refinements: reencode_map(refinements),
            reverse: reencode_map(reverse),
        },
    }
}

/// The formatted leaves `values`, at positions `shown` of nested list
/// `list`, as the items of its top-level list: each list it holds a
/// `{"@list": [...]}` of its own. The leaves at `hidden` read as deleted.
fn nested_list_values(
    values: Vec<JsonValue>,
    list: u32,
    shown: &[i32],
    hidden: &[i32],
) -> Vec<JsonValue> {
    fn json(items: Vec<Item<JsonValue>>) -> Vec<JsonValue> {
        items
            .into_iter()
            .map(|item| match item {
                Item::Value(v) => v,
                Item::List(inner) => json!({"@list": json(inner)}),
            })
            .collect()
    }
    let mut leaves: Vec<(Option<JsonValue>, i32)> = values
        .into_iter()
        .zip(shown)
        .map(|(v, &i)| (Some(v), i))
        .chain(hidden.iter().map(|&i| (None, i)))
        .collect();
    leaves.sort_by_key(|(_, i)| *i);
    let leaves = leaves.into_iter().map(|(v, i)| (v, Leaf::of(list, i)));
    json(list_index::kept_items(leaves))
}

/// [`apply_nested_modifiers`] inside each list `value` is, and the lists in
/// it: a tree's lists are paged and ordered each on its own, as a list is.
fn apply_inner_list_modifiers(
    value: &mut JsonValue,
    modifiers: &NestedModifiers,
    compactor: &IriCompactor,
) -> Result<()> {
    let Some(items) = value.get_mut("@list").and_then(JsonValue::as_array_mut) else {
        return Ok(());
    };
    apply_nested_modifiers(items, modifiers, compactor)?;
    for inner in items {
        apply_inner_list_modifiers(inner, modifiers, compactor)?;
    }
    Ok(())
}

/// Order then page a property's materialized values.
///
/// Ordering first is what makes paging meaningful: `offset`/`limit` over an
/// unordered set would cut an arbitrary window.
///
/// A sort key reads from each value: `predicate: None` compares the values
/// themselves, and a predicate compares the named entry of each expanded object.
/// Values missing the key sort last in ascending order, so the ones that *have*
/// it are the ones a `limit` keeps.
fn apply_nested_modifiers(
    values: &mut Vec<JsonValue>,
    modifiers: &NestedModifiers,
    compactor: &IriCompactor,
) -> Result<()> {
    if modifiers.is_noop() || values.is_empty() {
        return Ok(());
    }

    if !modifiers.order.is_empty() {
        // Resolve each sort predicate to the key it appears under exactly once,
        // rather than per comparison.
        let mut keys: Vec<(Option<String>, bool)> = Vec::with_capacity(modifiers.order.len());
        for key in &modifiers.order {
            let name = match &key.predicate {
                Some(sid) => Some(compactor.compact_sid(sid)?),
                None => None,
            };
            keys.push((name, key.descending));
        }
        values.sort_by(|a, b| {
            for (name, descending) in &keys {
                let (lhs, rhs) = match name {
                    Some(key) => (a.get(key.as_str()), b.get(key.as_str())),
                    None => (Some(a), Some(b)),
                };
                let ordering = compare_sort_values(lhs, rhs);
                if ordering != std::cmp::Ordering::Equal {
                    return if *descending {
                        ordering.reverse()
                    } else {
                        ordering
                    };
                }
            }
            std::cmp::Ordering::Equal
        });
    }

    if let Some(offset) = modifiers.offset {
        if offset >= values.len() {
            values.clear();
        } else {
            values.drain(..offset);
        }
    }
    if let Some(limit) = modifiers.limit {
        values.truncate(limit);
    }
    Ok(())
}

/// Order two JSON values for a nested sort.
///
/// Numbers compare numerically, strings lexically, booleans false-before-true.
/// An expanded node compares by its `@id`, which is the only total order a node
/// has without naming a property. Anything else (arrays of objects, mixed types)
/// compares equal, leaving the surrounding sort stable rather than imposing an
/// order nobody asked for. A missing value sorts after a present one.
fn compare_sort_values(lhs: Option<&JsonValue>, rhs: Option<&JsonValue>) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let (lhs, rhs) = match (lhs, rhs) {
        (Some(a), Some(b)) => (a, b),
        (Some(_), None) => return Ordering::Less,
        (None, Some(_)) => return Ordering::Greater,
        (None, None) => return Ordering::Equal,
    };
    // A multi-valued entry is compared by its first value: the one a reader sees
    // first, and the only choice that does not need a tie-break policy.
    fn first(v: &JsonValue) -> &JsonValue {
        match v {
            JsonValue::Array(items) => items.first().unwrap_or(v),
            other => other,
        }
    }
    // A node's identity stands in for "the value itself".
    fn sortable(v: &JsonValue) -> &JsonValue {
        match v {
            JsonValue::Object(map) => map.get("@id").unwrap_or(v),
            other => other,
        }
    }
    // Integers compare exactly. `as_f64` alone misorders `xsd:long` past 2⁵³,
    // where distinct values share a float — 2⁵³ and 2⁵³+1 would tie, and the
    // sort would then order them by whichever the input happened to hold first.
    fn numbers(a: &serde_json::Number, b: &serde_json::Number) -> Ordering {
        if let (Some(a), Some(b)) = (a.as_i64(), b.as_i64()) {
            return a.cmp(&b);
        }
        if let (Some(a), Some(b)) = (a.as_u64(), b.as_u64()) {
            return a.cmp(&b);
        }
        // Anything left is a float, or a negative against a `u64` past
        // `i64::MAX`. Both are safe through `f64`: precision loss can collapse
        // neighbours, never flip a sign.
        a.as_f64()
            .partial_cmp(&b.as_f64())
            .unwrap_or(Ordering::Equal)
    }

    match (sortable(first(lhs)), sortable(first(rhs))) {
        (JsonValue::Number(a), JsonValue::Number(b)) => numbers(a, b),
        (JsonValue::String(a), JsonValue::String(b)) => a.cmp(b),
        (JsonValue::Bool(a), JsonValue::Bool(b)) => a.cmp(b),
        _ => Ordering::Equal,
    }
}

/// Re-encode a modifier block's sort predicates into the target ledger's Sid
/// space, alongside the level it belongs to.
///
/// A sort predicate the target ledger has never seen cannot order anything, so
/// the key is dropped rather than failing the query — the same choice the
/// surrounding `filter_map` makes for an unknown selection predicate.
fn reencode_modifiers(
    modifiers: Option<&NestedModifiers>,
    reencode: &impl Fn(&Sid) -> Option<Sid>,
) -> Option<Box<NestedModifiers>> {
    let modifiers = modifiers?;
    Some(Box::new(NestedModifiers {
        order: modifiers
            .order
            .iter()
            .filter_map(|key| {
                let predicate = match &key.predicate {
                    Some(sid) => Some(reencode(sid)?),
                    None => None,
                };
                Some(NestedOrderKey {
                    predicate,
                    descending: key.descending,
                })
            })
            .collect(),
        offset: modifiers.offset,
        limit: modifiers.limit,
    }))
}

/// Hash a `NestedSelectSpec` to a u64 cache key. We can't derive `Hash`
/// because the nested HashMaps don't implement it; iterate keys in sorted
/// order for determinism.
fn compute_level_hash(level: &NestedSelectSpec) -> u64 {
    use std::hash::Hasher;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    hash_level(level, &mut hasher);
    hasher.finish()
}

fn hash_level<H: std::hash::Hasher>(level: &NestedSelectSpec, hasher: &mut H) {
    use std::hash::Hash;
    match level {
        NestedSelectSpec::Wildcard {
            refinements,
            reverse,
        } => {
            0u8.hash(hasher);
            hash_selections(refinements, hasher);
            hash_selections(reverse, hasher);
        }
        NestedSelectSpec::Explicit { forward, reverse } => {
            1u8.hash(hasher);
            forward.len().hash(hasher);
            for item in forward {
                hash_forward_item(item, hasher);
            }
            hash_selections(reverse, hasher);
        }
    }
}

fn hash_forward_item<H: std::hash::Hasher>(item: &ForwardItem, hasher: &mut H) {
    use std::hash::Hash;
    match item {
        ForwardItem::Id => 0u8.hash(hasher),
        ForwardItem::Property {
            predicate,
            sub_spec,
            modifiers,
        } => {
            1u8.hash(hasher);
            predicate.hash(hasher);
            // Modifiers are part of the key: two selections that differ only in
            // `limit` produce different output and must not share a cache entry.
            match modifiers {
                None => 0u8.hash(hasher),
                Some(m) => {
                    1u8.hash(hasher);
                    m.offset.hash(hasher);
                    m.limit.hash(hasher);
                    m.order.len().hash(hasher);
                    for key in &m.order {
                        key.predicate.hash(hasher);
                        key.descending.hash(hasher);
                    }
                }
            }
            match sub_spec {
                None => 0u8.hash(hasher),
                Some(boxed) => {
                    1u8.hash(hasher);
                    hash_level(boxed, hasher);
                }
            }
        }
    }
}

fn hash_selections<H: std::hash::Hasher>(
    selections: &HashMap<Sid, Option<Box<NestedSelectSpec>>>,
    hasher: &mut H,
) {
    use std::hash::Hash;
    let mut keys: Vec<_> = selections.keys().collect();
    keys.sort();
    keys.len().hash(hasher);
    for key in keys {
        key.hash(hasher);
        match selections.get(key).unwrap() {
            None => 0u8.hash(hasher),
            Some(inner) => {
                1u8.hash(hasher);
                hash_level(inner, hasher);
            }
        }
    }
}

/// Resolve a hydration root variable's binding into a `Sid` plus its canonical
/// IRI (when known) for a single row.
///
/// The optional `Arc<str>` is the canonical IRI carried by a multi-ledger
/// `Binding::IriMatch`. It MUST be preferred over decoding the returned SID
/// against the formatter's single-snapshot namespace dict: the SID is encoded
/// in its *originating* ledger, which may differ from the ledger backing the
/// formatter, so decoding it here would silently produce the wrong IRI
/// (issue #1259). Single-ledger bindings (`Binding::Sid`) carry no canonical
/// IRI and are decoded normally.
///
/// A `Binding::Iri` is a node too: one that a graph source or an expression gave, where
/// no one ledger encodes it. It has no home ledger, so `primary` stands in for it.
///
/// Returns `Ok(None)` when the binding is unbound, poisoned, missing, or not
/// subject-shaped (a literal, say).
/// Such columns render as `null` rather than skipping the row entirely.
fn resolve_root_sid_from_binding(
    result: &QueryResult,
    primary: &LedgerSnapshot,
    binding: Option<&Binding>,
) -> Result<Option<RootRef>> {
    match binding {
        Some(b) if b.is_encoded() => {
            let materialized = super::materialize::materialize_binding(result, b)?;
            Ok(match materialized {
                Binding::Sid { sid, .. } => Some(RootRef::local(sid)),
                Binding::IriMatch {
                    primary_sid,
                    iri,
                    ledger_alias,
                } => Some(RootRef::cross_ledger(primary_sid, iri, ledger_alias)),
                _ => None,
            })
        }
        Some(Binding::Sid { sid, .. }) => Ok(Some(RootRef::local(sid.clone()))),
        Some(Binding::IriMatch {
            primary_sid,
            iri,
            ledger_alias,
        }) => Ok(Some(RootRef::cross_ledger(
            primary_sid.clone(),
            iri.clone(),
            ledger_alias.clone(),
        ))),
        Some(Binding::Iri(iri)) => Ok(primary.encode_iri(iri).map(|sid| RootRef {
            sid,
            iri: Some(Arc::clone(iri)),
            ledger_alias: None,
        })),
        Some(Binding::Unbound | Binding::Poisoned) | None => Ok(None),
        Some(
            Binding::Lit { .. }
            | Binding::Grouped(_)
            | Binding::Path { .. }
            | Binding::Rel(_)
            | Binding::List(_)
            | Binding::Map(_)
            | Binding::EncodedLit { .. }
            | Binding::EncodedSid { .. }
            | Binding::EncodedPid { .. },
        ) => Ok(None),
    }
}

/// A resolved hydration-root reference.
///
/// `sid` is the subject's SID in its originating ledger. For multi-ledger
/// (`IriMatch`) roots, `iri` is the canonical IRI (used for the `@id` and to
/// re-resolve the subject in its home ledger) and `ledger_alias` names that
/// home ledger so the formatter can route expansion to the correct view
/// (issue #1259). Single-ledger (`Sid`) roots carry neither.
struct RootRef {
    sid: Sid,
    iri: Option<Arc<str>>,
    ledger_alias: Option<Arc<str>>,
}

impl RootRef {
    fn local(sid: Sid) -> Self {
        Self {
            sid,
            iri: None,
            ledger_alias: None,
        }
    }

    fn cross_ledger(sid: Sid, iri: Arc<str>, ledger_alias: Arc<str>) -> Self {
        Self {
            sid,
            iri: Some(iri),
            ledger_alias: Some(ledger_alias),
        }
    }
}

/// Merge two JSON-LD objects describing the **same subject** seen through
/// different default-graph ledgers (RDF merge of the union). Predicates present
/// in only one are kept; predicates in both have their values unioned and
/// de-duplicated (so identical triples, including `@id` / `@type`, collapse).
fn merge_subject_objects(a: JsonValue, b: JsonValue) -> JsonValue {
    let (JsonValue::Object(mut am), JsonValue::Object(bm)) = (a, b) else {
        // Both are always objects in practice; if not, prefer the first.
        return JsonValue::Null;
    };
    for (k, bv) in bm {
        match am.remove(&k) {
            None => {
                am.insert(k, bv);
            }
            Some(av) => {
                am.insert(k, merge_values(av, bv));
            }
        }
    }
    JsonValue::Object(am)
}

/// Union two property values into a de-duplicated value: a single survivor is
/// returned bare, multiple as an array. Arrays on either side are flattened.
fn merge_values(a: JsonValue, b: JsonValue) -> JsonValue {
    let mut items: Vec<JsonValue> = Vec::new();
    collect_values(a, &mut items);
    collect_values(b, &mut items);
    let mut out: Vec<JsonValue> = Vec::with_capacity(items.len());
    for it in items {
        // Distinct lists can have identical contents. Their anonymous heads
        // in different graphs remain distinct even when their JSON matches.
        if it.get("@list").is_some() || !out.contains(&it) {
            out.push(it);
        }
    }
    if out.len() == 1 {
        out.into_iter().next().unwrap()
    } else {
        JsonValue::Array(out)
    }
}

fn collect_values(v: JsonValue, out: &mut Vec<JsonValue>) {
    match v {
        JsonValue::Array(arr) => out.extend(arr),
        other => out.push(other),
    }
}

/// Format one hydration column for one solution row.
///
/// Resolves the column's root (variable or IRI constant) into a `Sid` and
/// expands it via [`HydrationFormatter::format_subject`] using the column's
/// own level and depth budget. A variable root that's unbound for this row
/// renders as `null` rather than skipping the row entirely.
async fn format_hydration_column(
    set: &FormatterSet<'_>,
    spec: &HydrationSpec,
    result: &QueryResult,
    batch: &fluree_db_query::Batch,
    row_idx: usize,
    cache: &mut HydrationCaches,
) -> Result<JsonValue> {
    // Resolve the root. For an `IriMatch` root, `iri` is the ledger-correct
    // canonical IRI (used for the `@id`) and `ledger_alias` names its home
    // ledger so we route expansion to that view rather than decoding/scanning
    // a foreign SID against the primary view (issue #1259).
    let root = match &spec.root {
        Root::Sid(sid) => RootRef::local(sid.clone()),
        Root::Var(var_id) => {
            let primary = set.pick(None).db.snapshot;
            let Some(resolved) =
                resolve_root_sid_from_binding(result, primary, batch.get(row_idx, *var_id))?
            else {
                return Ok(JsonValue::Null);
            };
            resolved
        }
    };

    let formatter = set.pick(root.ledger_alias.as_ref());
    let mut visited = HashSet::new();

    // Multi-ledger: resolve the root across the default-graph union (same
    // machinery as nested `expand_ref`), so a subject described in several
    // default ledgers merges (RDF merge) and a root with no home-ledger
    // provenance — e.g. one bound as the object of a primary-ledger triple —
    // is still found in its home ledger rather than coming back `@id`-only.
    // The level is re-encoded per contributing view inside the resolver (#1295).
    // Single-ledger: format directly in the one view (byte-identical).
    if formatter.dataset.is_some() {
        // Canonical IRI: an `IriMatch` root carries it; a bare-`Sid` root's SID
        // is primary-dict-encoded, so decode it against the picked (primary)
        // view to recover it.
        let iri: Arc<str> = match &root.iri {
            Some(iri) => Arc::clone(iri),
            None => Arc::from(formatter.compactor.decode_sid(&root.sid)?.as_str()),
        };
        formatter
            .resolve_iri_across_union(
                iri,
                &spec.level,
                DepthBudget::root(spec.depth),
                &mut visited,
                cache,
            )
            .await
    } else {
        formatter
            .format_subject(
                &root.sid,
                root.iri,
                &spec.level,
                DepthBudget::root(spec.depth),
                &mut visited,
                cache,
            )
            .await
    }
}

/// Compact only a sole list under an explicit list-container term. Several
/// lists need an uncoerced property key; using the term would imply a list of
/// lists. Return a replacement key when the expanded predicate is needed.
fn compact_list_property(
    key: &str,
    value: &mut JsonValue,
    compactor: &IriCompactor,
) -> Option<String> {
    let entry = compactor.context().get(key)?;
    if !entry
        .container
        .as_ref()
        .is_some_and(|c| c.contains(&fluree_graph_json_ld::Container::List))
    {
        return None;
    }
    let sole = match &mut *value {
        JsonValue::Array(values) if values.len() == 1 => &mut values[0],
        value => value,
    };
    if let Some(members) = sole.as_object_mut().and_then(|o| o.remove("@list")) {
        *value = members;
        None
    } else if value
        .as_array()
        .is_some_and(|values| values.iter().any(|v| v.get("@list").is_some()))
    {
        entry.id.clone()
    } else {
        // Preserve the existing array presentation for ordinary values when
        // the query context requests a list container.
        None
    }
}

/// Async hydration formatter entry point.
///
/// This is the full hydration implementation with async database access
/// for property fetching, depth expansion, and reverse property expansion.
///
/// # Policy Support
///
/// When `policy` is `Some`, flakes are filtered according to view policies.
/// When `policy` is `None`, no filtering is applied (zero overhead).
pub async fn format_async(
    result: &QueryResult,
    db: GraphDbRef<'_>,
    compactor: &IriCompactor,
    config: &FormatterConfig,
    policy: Option<&PolicyContext>,
    tracker: Option<&Tracker>,
) -> Result<JsonValue> {
    if !result.output.has_hydration() {
        return Err(FormatError::InvalidBinding(
            "Hydration format called without any hydration columns".into(),
        ));
    }
    // Attach the tracker to the GraphDbRef so db.range calls inside the
    // formatter charge per-leaflet + per-dict-touch fuel through the
    // BinaryGraphView/BinaryCursor wiring (not just the per-flake baseline).
    let db = match tracker {
        Some(t) => db.with_tracker(t),
        None => db,
    };

    // Single-view (single-ledger) hydration: one formatter, no cross-ledger
    // routing. `FormatterSet::pick` always falls back to this primary.
    let mut formatter = HydrationFormatter::new(db, compactor, config, policy, tracker);
    formatter.live = live_nodes(result);
    let set = FormatterSet {
        formatters: vec![formatter],
        by_ledger: HashMap::new(),
        primary: 0,
    };
    run_hydration_rows(&set, result).await
}

/// Dataset-aware hydration entry point (multi-ledger).
///
/// Unlike [`format_async`], each ledger in the dataset gets its own
/// `(GraphDbRef, IriCompactor, policy)` view, and a hydration column's root is
/// routed to its **home** ledger (via the `IriMatch` provenance carried on the
/// root binding) so the subject's properties and `@id` decode against the
/// ledger that actually stores them — not the primary view's namespace dict
/// (issue #1259).
///
/// Per-ledger policy is preserved: a foreign subject is read under *its own*
/// view's policy enforcer, never the primary's.
///
/// Explicit-projection predicate `Sid`s are re-encoded into the ledger that
/// stores each subject — both for nested refs (`expand_ref`) and for a root
/// routed to a non-primary ledger (issue #1295) — so a cross-ledger projection
/// returns the same predicates a single-ledger one would, regardless of how the
/// ledgers allocated namespace codes.
///
/// Known gap: a root with no home-ledger provenance — bound as the *object* of a
/// primary-ledger triple — routes to the primary view and can come back
/// `@id`-only (a separate root-routing follow-up).
pub async fn format_async_dataset(
    result: &QueryResult,
    dataset: &crate::view::DataSetDb,
    context: &crate::ParsedContext,
    config: &FormatterConfig,
    tracker: Option<&Tracker>,
) -> Result<JsonValue> {
    if !result.output.has_hydration() {
        return Err(FormatError::InvalidBinding(
            "Hydration format called without any hydration columns".into(),
        ));
    }

    let mut ctx = DatasetCtx::build(dataset, context, config, tracker);
    ctx.live = live_nodes(result);
    let formatters: Vec<HydrationFormatter> =
        (0..ctx.views.len()).map(|i| ctx.formatter_for(i)).collect();
    let set = FormatterSet {
        formatters,
        by_ledger: ctx.by_ledger.clone(),
        primary: ctx.primary,
    };
    run_hydration_rows(&set, result).await
}

/// One ledger's hydration view: its db, namespace-aware compactor, and policy.
/// Owned by [`DatasetCtx`]; formatters borrow from it. (Ledger identity is
/// tracked by view index via [`DatasetCtx::by_ledger`], not stored per view.)
struct LedgerView<'a> {
    db: GraphDbRef<'a>,
    compactor: IriCompactor,
    policy: Option<PolicyContext>,
    /// The name of the graph, or `None` for one of the default graph.
    scope: Option<Arc<str>>,
    /// Whether a source is attached to it, so that it has the live values.
    is_live: bool,
}

/// The live values read of the nodes that `result` selects, if it names any.
fn live_nodes(result: &QueryResult) -> Option<&LiveNodes> {
    result.read_view.as_ref().and_then(|view| view.live())
}

/// Owns every dataset ledger's [`LedgerView`] and the routing metadata that
/// cross-ledger hydration needs: which views back the default-graph union and
/// which ledger maps to which view. Formatters borrow from this; it must
/// outlive them.
struct DatasetCtx<'a> {
    views: Vec<LedgerView<'a>>,
    /// `GraphDb::ledger_id` → index into `views` (matches `IriMatch.ledger_alias`).
    by_ledger: HashMap<Arc<str>, usize>,
    /// Indices of the default-graph views — the union scope for default-graph refs.
    default_indices: Vec<usize>,
    /// Primary view index (flat columns + unrouted-root fallback).
    primary: usize,
    typed: bool,
    normalize_arrays: bool,
    tracker: Option<&'a Tracker>,
    live: Option<&'a LiveNodes>,
}

impl<'a> DatasetCtx<'a> {
    fn build(
        dataset: &'a crate::view::DataSetDb,
        context: &crate::ParsedContext,
        config: &FormatterConfig,
        tracker: Option<&'a Tracker>,
    ) -> Self {
        // Default graphs first (their indices form the union scope), then named.
        let named = dataset.named_order.iter();
        let named = named.filter_map(|name| Some((Some(name), dataset.named.get(name)?)));
        let graph_views: Vec<(Option<&Arc<str>>, &crate::view::GraphDb)> = dataset
            .default
            .iter()
            .map(|view| (None, view))
            .chain(named)
            .collect();
        let default_count = dataset.default.len();

        let mut views: Vec<LedgerView<'a>> = Vec::with_capacity(graph_views.len());
        let mut by_ledger: HashMap<Arc<str>, usize> = HashMap::new();
        let mut default_indices: Vec<usize> = Vec::with_capacity(default_count);
        let mut unrestricted_default_graphs = HashSet::new();
        for (i, (scope, g)) in graph_views.into_iter().enumerate() {
            let mut view_db = g.as_graph_db_ref();
            if let Some(t) = tracker {
                view_db = view_db.with_tracker(t);
            }
            views.push(LedgerView {
                db: view_db,
                compactor: IriCompactor::new(g.snapshot.shared_namespaces(), context),
                policy: g.policy().cloned(),
                scope: scope.cloned(),
                is_live: g.attached().is_some(),
            });
            // First occurrence wins (a ledger may appear as both default and named).
            by_ledger.entry(Arc::clone(&g.ledger_id)).or_insert(i);
            // Repeating a dataset member does not introduce another graph or
            // another copy of its anonymous lists. Deduplicate unrestricted
            // views once, keeping different graphs/times and policy-filtered
            // views (which may expose different facts from the same graph).
            if i < default_count
                && (g.policy().is_some_and(|p| !p.wrapper().is_root())
                    || unrestricted_default_graphs.insert((
                        Arc::clone(&g.ledger_id),
                        view_db.g_id,
                        view_db.t,
                    )))
            {
                default_indices.push(i);
            }
        }

        let primary = dataset
            .primary()
            .and_then(|p| by_ledger.get(&p.ledger_id).copied())
            .unwrap_or(0);

        DatasetCtx {
            views,
            by_ledger,
            default_indices,
            primary,
            typed: config.format == OutputFormat::TypedJson,
            normalize_arrays: config.normalize_arrays,
            tracker,
            live: None,
        }
    }

    /// Build a formatter bound to one view, wired back to this context so it can
    /// resolve cross-ledger refs.
    fn formatter_for(&'a self, idx: usize) -> HydrationFormatter<'a> {
        let view = &self.views[idx];
        // Mirror `HydrationFormatter::new`: cache the overlay's `Novelty`
        // downcast per view.
        let novelty = view
            .db
            .overlay
            .as_any()
            .downcast_ref::<fluree_db_novelty::Novelty>();
        HydrationFormatter {
            db: view.db,
            compactor: &view.compactor,
            typed: self.typed,
            normalize_arrays: self.normalize_arrays,
            policy: view.policy.as_ref(),
            tracker: self.tracker,
            novelty,
            dataset: Some(self),
            active_idx: idx,
            live: self.live.filter(|_| view.is_live),
            scope: view.scope.clone(),
            holds_cells: std::sync::OnceLock::new(),
            hidden_leaves: std::sync::Mutex::default(),
        }
    }
}

/// A collection of per-ledger hydration formatters with root-routing.
///
/// In single-ledger mode this holds exactly one formatter and every lookup
/// falls back to it. In dataset mode it holds one formatter per ledger view,
/// and [`FormatterSet::pick`] routes a hydration root to its home ledger.
struct FormatterSet<'a> {
    formatters: Vec<HydrationFormatter<'a>>,
    /// `GraphDb::ledger_id` → index into `formatters`.
    by_ledger: HashMap<Arc<str>, usize>,
    /// Index of the primary formatter (flat columns + unrouted-root fallback).
    primary: usize,
}

impl<'a> FormatterSet<'a> {
    fn primary(&self) -> &HydrationFormatter<'a> {
        &self.formatters[self.primary]
    }

    /// Select the formatter for a root's home ledger, falling back to the
    /// primary when there is no provenance (single-ledger `Sid` roots,
    /// constant-IRI roots) or the ledger isn't in the dataset.
    fn pick(&self, ledger_alias: Option<&Arc<str>>) -> &HydrationFormatter<'a> {
        ledger_alias
            .and_then(|a| self.by_ledger.get(a))
            .map(|&i| &self.formatters[i])
            .unwrap_or_else(|| self.primary())
    }
}

/// Concurrent wildcard-root fetches in flight during [`prefetch_wildcard_roots`].
const PREFETCH_CONCURRENCY: usize = 16;

/// Bulk-fetch the top-level subjects of wildcard hydration columns before
/// the row walk. The engine has already produced the subject list, so these
/// are independent point reads — issue them with bounded concurrency in
/// subject order (leaflet locality) instead of one awaited SPOT scan per
/// row. Runs through [`HydrationFormatter::fetch_subject_properties`], so
/// policy filtering and fuel charging are identical to the on-demand path.
///
/// Single-ledger only: dataset hydration routes each root to its
/// home-ledger view, and per-ledger Sids share an encoding space, so a
/// Sid-keyed cache would be ambiguous there. Explicit (non-wildcard)
/// projections keep their narrowed per-predicate reads. Nested ref
/// expansion still fetches on demand but reads through the same cache.
async fn prefetch_wildcard_roots(
    set: &FormatterSet<'_>,
    result: &QueryResult,
    columns: &[Column],
    cache: &mut HydrationCaches,
) -> Result<()> {
    let primary = set.primary();
    if primary.dataset.is_some() || set.formatters.len() > 1 {
        return Ok(());
    }

    let mut wanted: Vec<Sid> = Vec::new();
    for column in columns {
        let Column::Hydration(spec) = column else {
            continue;
        };
        if predicate_filter_for_level(&spec.level).is_some() {
            continue;
        }
        match &spec.root {
            Root::Sid(sid) => wanted.push(sid.clone()),
            Root::Var(var_id) => {
                for batch in &result.batches {
                    for row_idx in 0..batch.len() {
                        let bound = batch.get(row_idx, *var_id);
                        let snapshot = primary.db.snapshot;
                        let Some(root) = resolve_root_sid_from_binding(result, snapshot, bound)?
                        else {
                            continue;
                        };
                        if root.ledger_alias.is_none() {
                            wanted.push(root.sid);
                        }
                    }
                }
            }
        }
    }

    wanted.sort_unstable_by(|a, b| {
        (a.namespace_code, a.name.as_ref()).cmp(&(b.namespace_code, b.name.as_ref()))
    });
    wanted.dedup();
    wanted.retain(|sid| !cache.subject_flakes.contains_key(sid));
    if wanted.is_empty() {
        return Ok(());
    }

    let fetched: Vec<(Sid, Vec<Flake>)> = stream::iter(wanted.into_iter().map(|sid| async move {
        let flakes = primary.fetch_subject_properties(&sid, None).await?;
        Ok::<_, FormatError>((sid, flakes))
    }))
    .buffer_unordered(PREFETCH_CONCURRENCY)
    .try_collect()
    .await?;

    for (sid, flakes) in fetched {
        cache.subject_flakes.insert(sid, Arc::new(flakes));
    }
    Ok(())
}

/// Shared row loop for single-view and dataset hydration.
///
/// Flat (`Column::Var`) columns are formatted with the primary view's
/// compactor — they carry `IriMatch.iri` for cross-ledger references, so the
/// dict is irrelevant. Hydration columns route to their home-ledger formatter.
async fn run_hydration_rows(set: &FormatterSet<'_>, result: &QueryResult) -> Result<JsonValue> {
    let columns = result.output.columns().ok_or_else(|| {
        FormatError::InvalidBinding("Hydration format called on non-Select output".into())
    })?;

    let primary = set.primary();
    let primary_compactor = primary.compactor;
    let typed = primary.typed;

    // Shared per-response cache, reused across all rows and hydration columns.
    // See `HydrationCaches` for the key shape and what each map memoizes.
    let mut cache = HydrationCaches::default();
    prefetch_wildcard_roots(set, result, columns, &mut cache).await?;
    let mut rows: Vec<JsonValue> = Vec::new();

    // If the underlying query produced no solutions, expansion produces no
    // rows — even when a column root is a constant Sid.
    if result.row_count() == 0 {
        return Ok(JsonValue::Array(rows));
    }

    // Single-column projections (e.g. `select: {"?x": ["*"]}`) emit a bare
    // object per row; multi-column projections emit array rows.
    let single_column = columns.len() == 1;

    // A projection is "row-independent" when no column reads any solution
    // binding — every column is a `Root::Sid` hydration. Such a projection
    // produces the same output for every solution row, so we emit a single
    // row regardless of how many solutions the WHERE clause yielded (the
    // WHERE still gates *whether* a row is emitted via row_count == 0
    // above).
    let row_dependent = columns.iter().any(|c| match c {
        Column::Var(_) => true,
        Column::Hydration(spec) => matches!(spec.root, Root::Var(_)),
    });

    'rows: for batch in &result.batches {
        for row_idx in 0..batch.len() {
            let mut row_values: Vec<JsonValue> = Vec::with_capacity(columns.len());

            for column in columns {
                let value = match column {
                    Column::Var(v) => match batch.get(row_idx, *v) {
                        Some(binding) if typed => super::typed::format_binding_with_result(
                            result,
                            binding,
                            primary_compactor,
                        )?,
                        Some(binding) => super::jsonld::format_binding_with_result(
                            result,
                            binding,
                            primary_compactor,
                        )?,
                        None => JsonValue::Null,
                    },
                    Column::Hydration(spec) => {
                        format_hydration_column(set, spec, result, batch, row_idx, &mut cache)
                            .await?
                    }
                };
                row_values.push(value);
            }

            if single_column {
                let v = row_values.into_iter().next().unwrap();
                // Skip rows where the single hydration column produced
                // `Null` — covers (a) anonymous annotation hides
                // (`format_subject` returns `Null` when the row's
                // subject is a known live annotation in the
                // BLANK_NODE namespace), and (b) unbound hydration
                // roots. In either case there's no body to emit and
                // a `null` row is more confusing than informative.
                // Multi-column projections still emit the row with
                // a `null` slot — there may be sibling columns with
                // useful bindings.
                if !v.is_null() {
                    rows.push(v);
                }
            } else {
                rows.push(JsonValue::Array(row_values));
            }

            if !row_dependent {
                break 'rows;
            }
        }
    }

    Ok(JsonValue::Array(rows))
}

/// Hydration formatter with async DB access.
///
/// The formatter is spec-agnostic: per-call the caller passes the
/// `NestedSelectSpec` level and `max_depth` budget. This lets a single
/// formatter serve multiple hydration columns in the same query.
struct HydrationFormatter<'a> {
    db: GraphDbRef<'a>,
    compactor: &'a IriCompactor,
    /// Whether to emit typed JSON (`{"@value": ..., "@type": ...}`) for all literals.
    typed: bool,
    /// Whether to always wrap property values in arrays (even single-valued).
    normalize_arrays: bool,
    /// Optional policy context for access control filtering.
    /// When None, no policy filtering is applied (zero overhead).
    policy: Option<&'a PolicyContext>,
    /// Optional execution tracker for fuel/policy tracking.
    tracker: Option<&'a Tracker>,
    /// Cached downcast of `db.overlay` to the concrete
    /// `fluree_db_novelty::Novelty` type, for the annotation gate. `None`
    /// means the overlay isn't the concrete `Novelty` type (test fakes /
    /// future overlays), which never skips an annotation lookup.
    novelty: Option<&'a fluree_db_novelty::Novelty>,
    /// Dataset context for cross-ledger reference resolution.
    ///
    /// `None` in single-ledger mode (refs stay within `db`). `Some` in dataset
    /// mode: when expansion follows a ref into another ledger, the ref's SID is
    /// decoded to its canonical IRI here, then re-encoded and expanded in the
    /// target ledger's view (issue #1259).
    dataset: Option<&'a DatasetCtx<'a>>,
    /// This formatter's index into [`DatasetCtx::views`] (0 in single-ledger mode).
    ///
    /// Also the leading component of [`CacheKey`]: a `Sid` is view-local, so the
    /// same bytes can name different subjects across ledgers. The index uniquely
    /// identifies the view within a hydration's shared cache, so one ledger's
    /// rendering is never served for another's (issue #1259).
    active_idx: usize,
    /// The live values read of the nodes that are rendered, if any were selected.
    live: Option<&'a LiveNodes>,
    /// The graph this formatter reads, as `live` has it.
    scope: Option<Arc<str>>,
    /// Whether `db` holds an `rdf:first` triple, so a blank-node value may
    /// head a list stored as its triples; read when the crawl first meets a
    /// blank-node value ([`Self::holds_cells`]).
    holds_cells: std::sync::OnceLock<bool>,
    /// The positions of the nested lists' leaves the view policy hid, by
    /// subject, predicate and list: a tree reads around them, as if they were
    /// deleted. Only their places are kept, never their values.
    hidden_leaves: std::sync::Mutex<HashMap<(Sid, Sid, u32), Vec<i32>>>,
}

impl<'a> HydrationFormatter<'a> {
    fn new(
        db: GraphDbRef<'a>,
        compactor: &'a IriCompactor,
        config: &FormatterConfig,
        policy: Option<&'a PolicyContext>,
        tracker: Option<&'a Tracker>,
    ) -> Self {
        // Cache the overlay's `Novelty` downcast once. The overlay
        // pointer is fixed for the lifetime of the formatter (one
        // hydration response), so doing the dynamic dispatch up
        // front avoids three `as_any().downcast_ref::<Novelty>()`
        // calls per ref-valued property at format time.
        let novelty = db
            .overlay
            .as_any()
            .downcast_ref::<fluree_db_novelty::Novelty>();
        Self {
            db,
            compactor,
            typed: config.format == OutputFormat::TypedJson,
            normalize_arrays: config.normalize_arrays,
            policy,
            tracker,
            novelty,
            dataset: None,
            active_idx: 0,
            live: None,
            scope: None,
            holds_cells: std::sync::OnceLock::new(),
            hidden_leaves: std::sync::Mutex::default(),
        }
    }

    /// Format a subject to a JSON-LD object
    ///
    /// # Arguments
    /// - `sid`: Subject to expand
    /// - `level`: Selection specification (what properties to include)
    /// - `depth`: Current depth and per-column max — see [`DepthBudget`].
    /// - `visited`: Cycle detection set (per-path)
    /// - `cache`: Result cache (shared across all subjects)
    ///
    /// Note: Returns BoxFuture to support recursive async calls
    fn format_subject<'b>(
        &'b self,
        sid: &'b Sid,
        root_iri: Option<Arc<str>>,
        level: &'b NestedSelectSpec,
        depth: DepthBudget,
        visited: &'b mut HashSet<Sid>,
        cache: &'b mut HydrationCaches,
    ) -> BoxFuture<'b, Result<JsonValue>> {
        async move {
            let cache_key = (
                self.active_idx,
                sid.clone(),
                compute_level_hash(level),
                depth.remaining(),
                root_iri.clone(),
            );

            // Check cache first (same Sid + spec + depth = same result)
            if let Some(cached) = cache.results.get(&cache_key) {
                return Ok(cached.clone());
            }

            // The `@id` of THIS subject: prefer the canonical IRI from a
            // multi-ledger `IriMatch` root over decoding the SID against this
            // formatter's single-snapshot dict, which would mis-decode a SID
            // that originated in a different ledger (issue #1259). The compaction
            // is a pure context operation, independent of the namespace dict.
            // `root_iri` is only ever set for the root subject; nested refs
            // (recursive calls below) pass `None` and decode their SID against
            // the ledger whose flakes produced them.
            //
            // `@id` is a node-identifier position, so compaction must go through
            // the `compact_id_*` path (`@base` + explicit prefixes only); using
            // the `@vocab`-applying path would non-conformantly shorten the IRI
            // to a bare term when it falls under `@vocab` (issue #1280).
            let id_json = |compactor: &IriCompactor| -> Result<JsonValue> {
                Ok(json!(match root_iri.as_deref() {
                    Some(iri) => compactor.compact_id_iri(iri),
                    None => compactor.compact_id_sid(sid)?,
                }))
            };

            // Cycle detection - if already in current path, return just @id
            if !visited.insert(sid.clone()) {
                return Ok(json!({ "@id": id_json(self.compactor)? }));
            }

            // Build object with sorted keys for determinism (BTreeMap)
            let mut obj: BTreeMap<String, JsonValue> = BTreeMap::new();

            // @id inclusion:
            // - Always include for nested hydrations (identity of an expanded ref)
            // - Otherwise include when wildcard or explicit @id selection
            if depth.current > 0 || level.includes_id() {
                obj.insert("@id".to_string(), id_json(self.compactor)?);
            }

            // Hide anonymous (blank-node) annotation subjects from
            // top-level subject expansion. Per the design contract,
            // generated annotation SIDs are LPG-style internal
            // occurrence ids — the user surface for reading
            // annotations is `@annotation` / `@reifies`, which goes
            // through the dedicated `inject_annotations` path that
            // strips the bnode `@id`. A wildcard subject expansion
            // landing on an annotation SID via the body's user
            // properties (e.g. `?s ex:role "Engineer"` happens to
            // bind `?s` to a blank-node annotation) would otherwise
            // leak the bnode identifier as a top-level subject.
            //
            // The check runs **before** `fetch_subject_properties`
            // so it sees the unfiltered annotation membership — a
            // policy that allows `ex:role` but hides the link would
            // strip the discriminator from the rendered flake set, and
            // we'd lose the signal. The membership probe sidesteps the
            // policy filter; annotation membership is a structural
            // property of the snapshot, not user data.
            //
            // Only fires at the top of the expansion (`depth.current
            // == 0`) — recursive ref expansion keeps the existing
            // behavior so explicit-IRI annotation subjects nested
            // under a ref-valued property still render.
            if depth.current == 0
                && sid.namespace_code == BLANK_NODE
                && self.is_live_annotation_subject(sid).await?
            {
                visited.remove(sid);
                return Ok(JsonValue::Null);
            }

            // Fetch forward properties. For Explicit projections we hand the
            // range provider a predicate allow-list so it can skip object
            // decode / dict touches / subject re-resolve on discarded rows;
            // Wildcard projections want every predicate, so the filter stays
            // None and the legacy SPOT-everything path runs unchanged.
            //
            // Single-predicate fast path: SPOT(s,p,*) narrows the cursor's
            // leaflet key-range to the (s, p) prefix directly, skipping the
            // predicate-filter machinery and the in-batch scan over the
            // subject's other predicate rows. K ≥ 2 stays on the
            // SPOT(s,*,*) + predicate_filter path because two cursor
            // descents would each pay their own INDEX_TOUCH (0.010 fuel)
            // and beat the single-scan baseline.
            //
            // Zero-predicate fast path (K = 0): an Explicit level with no
            // forward `Property` items — e.g. `["@id"]` or reverse-only —
            // skips the forward fetch entirely. Opening the cursor would
            // still pay one INDEX_TOUCH (0.010 fuel) per leaflet batch
            // even though the row loop drops every row. `@id` and reverse
            // properties are emitted by the dedicated paths further down.
            let predicate_filter = predicate_filter_for_level(level);
            let flakes: Arc<Vec<Flake>> = match predicate_filter.as_deref() {
                Some([]) => Arc::new(Vec::new()),
                Some([only]) => Arc::new(self.fetch_subject_predicate_pair(sid, only).await?),
                // Wildcard: read through the shared flake cache (bulk-filled
                // by the prefetch pass for top-level roots; nested refs and
                // repeat subjects fill it on demand). Dataset mode bypasses
                // the cache — per-ledger Sids share an encoding space.
                // Wildcard ONLY: a narrowed K ≥ 2 projection must keep its
                // predicate_filter (the filter drops rows before decode and
                // dict-touch fuel; caching the unfiltered set would silently
                // pay for every predicate).
                None if self.dataset.is_none() => match cache.subject_flakes.get(sid) {
                    Some(hit) => Arc::clone(hit),
                    None => {
                        let fetched = Arc::new(self.fetch_subject_properties(sid, None).await?);
                        cache
                            .subject_flakes
                            .insert(sid.clone(), Arc::clone(&fetched));
                        fetched
                    }
                },
                _ => Arc::new(self.fetch_subject_properties(sid, predicate_filter).await?),
            };

            let live = match self.live {
                Some(live) => live.shown(&self.scope, self.db.snapshot, sid, level, &flakes),
                None => Shown::default(),
            };

            // Group flakes by predicate, in predicate order. The order the
            // predicates are formatted in decides which path reaches a shared
            // node first, and so what its cached rendering holds (the cycle
            // cut at `visited` depends on the path): a std map, seeded at
            // random per instance, rendered the same subject differently from
            // run to run.
            let mut by_pred: BTreeMap<Sid, Vec<&Flake>> = BTreeMap::new();
            let shown = flakes.iter().enumerate();
            let shown = shown.filter(|(at, _)| !live.left_out.contains(at));
            for flake in shown.map(|(_, flake)| flake).chain(&live.added) {
                by_pred.entry(flake.p.clone()).or_default().push(flake);
            }

            // Format each predicate
            for (pred, mut pred_flakes) in by_pred {
                // The legacy `f:reifies*` bundle predicates are an internal
                // encoding of annotations, hidden here as from wildcard scans.
                if fluree_db_core::is_scan_hidden_predicate(&pred) {
                    continue;
                }

                // Returns `None` when the level is Explicit and the predicate
                // isn't listed; otherwise the sub-spec (itself `None` for
                // "select but don't recurse") and this predicate's per-value
                // modifiers. One lookup, because an Explicit level answers both
                // by scanning the same list.
                let Some((explicit_sub_spec, level_modifiers)) =
                    level.select_predicate_with_modifiers(&pred)
                else {
                    continue;
                };

                // SPOT orders by object, so collect each compact list in
                // position order. Graph is part of a list's identity.
                let has_compact = pred_flakes
                    .iter()
                    .any(|f| f.m.as_ref().and_then(FlakeMeta::place).is_some());
                if has_compact {
                    pred_flakes.sort_by_key(|f| {
                        (
                            &f.g,
                            f.m.as_ref()
                                .and_then(FlakeMeta::place)
                                .unwrap_or((u32::MAX, i32::MAX)),
                        )
                    });
                }
                let chains = self.stored_list_members(&pred_flakes).await?;
                let has_lists = has_compact || !chains.is_empty();
                let mut chains = chains.iter().peekable();
                let mut groups: Vec<(bool, Vec<&Flake>)> = Vec::new();
                let plain = if !has_lists {
                    // Reuse the predicate buffer for the common non-list case.
                    pred_flakes
                } else {
                    let mut plain = Vec::new();
                    let mut previous_list = None;
                    for (k, flake) in pred_flakes.iter().enumerate() {
                        if let Some((list, _)) = flake.m.as_ref().and_then(FlakeMeta::place) {
                            let identity = (&flake.g, list);
                            if previous_list != Some(identity) {
                                groups.push((true, Vec::new()));
                                previous_list = Some(identity);
                            }
                            groups.last_mut().expect("compact list group").1.push(flake);
                        } else if chains.peek().is_some_and(|(at, _)| *at == k) {
                            let (_, members) = chains.next().expect("stored chain");
                            groups.push((true, members.iter().collect()));
                        } else {
                            plain.push(*flake);
                        }
                    }
                    plain
                };
                // A list-valued rdf:type cannot use the @type keyword, whose
                // values must be IRI strings. Its members are ordinary refs.
                let type_strings = !has_lists;
                let mut values = Vec::new();
                for (is_list, members) in groups
                    .into_iter()
                    .chain((!plain.is_empty()).then_some((false, plain)))
                {
                    let tree = members
                        .first()
                        .and_then(|f| f.m.as_ref().and_then(FlakeMeta::place))
                        .filter(|(list, _)| is_list && list_index::is_nested(*list))
                        .map(|(list, _)| {
                            let shown: Vec<i32> = members
                                .iter()
                                .map(|f| f.m.as_ref().and_then(|m| m.i).unwrap_or_default())
                                .collect();
                            let hidden = self.hidden_leaves_of(&members[0].s, &pred, list);
                            (list, shown, hidden)
                        });
                    let pred_ctx = PredicateContext {
                        pred: &pred,
                        flakes: &members,
                        explicit_sub_spec,
                        type_strings,
                    };
                    let mut formatted = self
                        .format_predicate_values(pred_ctx, level, depth, visited, cache)
                        .await?;
                    if is_list {
                        self.fold_inner_chains(
                            &members,
                            &mut formatted,
                            &[],
                            level,
                            depth,
                            visited,
                            cache,
                        )
                        .await?;
                    }
                    let mut members = formatted;
                    if let Some((list, shown, hidden)) = tree {
                        members = nested_list_values(members, list, &shown, &hidden);
                    }
                    // Preserve member-level paging/ordering, independently
                    // inside each list, and across the ordinary values.
                    if let Some(modifiers) = level_modifiers {
                        apply_nested_modifiers(&mut members, modifiers, self.compactor)?;
                        if is_list {
                            for inner in &mut members {
                                apply_inner_list_modifiers(inner, modifiers, self.compactor)?;
                            }
                        }
                    }
                    if is_list {
                        values.push(json!({"@list": members}));
                    } else if values.is_empty() {
                        values = members;
                    } else {
                        values.extend(members);
                    }
                }

                if !values.is_empty() {
                    let mut key = self.format_predicate_key(&pred)?;
                    if has_lists && key == "@type" {
                        key = self.compactor.decode_sid(&pred)?;
                    }
                    let mut value = if values.len() == 1
                        && !self.normalize_arrays
                        && !self.force_array_for_key(&key)
                    {
                        values.pop().unwrap()
                    } else {
                        JsonValue::Array(values)
                    };
                    // Dataset values stay wrapped until the union is complete.
                    if has_lists && self.dataset.is_none() {
                        if let Some(expanded) =
                            compact_list_property(&key, &mut value, self.compactor)
                        {
                            key = expanded;
                        }
                    }
                    obj.insert(key, value);
                }
            }

            // Format reverse properties, in predicate order (as `by_pred`).
            let mut reverse: Vec<_> = level.reverse().iter().collect();
            reverse.sort_unstable_by(|a, b| a.0.cmp(b.0));
            for (rev_pred, rev_nested_opt) in reverse {
                let rev_flakes = self.fetch_reverse_properties(sid, rev_pred).await?;
                if !rev_flakes.is_empty() {
                    let values = self
                        .format_reverse_values(
                            &rev_flakes,
                            rev_nested_opt.as_deref(),
                            level,
                            depth,
                            visited,
                            cache,
                        )
                        .await?;
                    if !values.is_empty() {
                        let key = self.compactor.compact_reverse_sid(rev_pred)?;
                        if values.len() == 1
                            && !self.normalize_arrays
                            && !self.force_array_for_key(&key)
                        {
                            obj.insert(key, values.into_iter().next().unwrap());
                        } else {
                            obj.insert(key, JsonValue::Array(values));
                        }
                    }
                }
            }

            // Remove from visited (allow revisiting via different paths)
            visited.remove(sid);

            // Convert BTreeMap to JsonValue::Object
            let result = JsonValue::Object(obj.into_iter().collect());

            // Cache the result
            cache.results.insert(cache_key, result.clone());

            Ok(result)
        }
        .boxed()
    }

    /// Expand a referenced subject, routing across ledgers when needed.
    ///
    /// In single-ledger mode this is just `format_subject` against the current
    /// view. In dataset mode the ref's SID is decoded (via the current view) to
    /// its canonical IRI, then re-encoded and expanded in the target ledger(s):
    /// a ref inside a default-graph view resolves across the **whole
    /// default-graph union** (merging each contributing ledger's view of the
    /// subject under that ledger's own policy); a ref inside a named graph stays
    /// in that graph. This is what makes a ref that points into another ledger
    /// hydrate its properties instead of rendering as a bare `{"@id": ...}`
    /// (issue #1259).
    fn expand_ref<'b>(
        &'b self,
        ref_sid: &'b Sid,
        level: &'b NestedSelectSpec,
        depth: DepthBudget,
        visited: &'b mut HashSet<Sid>,
        cache: &'b mut HydrationCaches,
    ) -> BoxFuture<'b, Result<JsonValue>> {
        async move {
            if self.dataset.is_none() {
                // Single-ledger: stay in the current view.
                return self
                    .format_subject(ref_sid, None, level, depth, visited, cache)
                    .await;
            }

            // Decode against the CURRENT view (where the flake lives) to recover
            // the canonical IRI, then resolve it across the scope.
            let iri: Arc<str> = Arc::from(self.compactor.decode_sid(ref_sid)?.as_str());
            self.resolve_iri_across_union(iri, level, depth, visited, cache)
                .await
        }
        .boxed()
    }

    /// Hydrate a canonical IRI across the current scope, RDF-merging each
    /// contributing ledger's view of the subject.
    ///
    /// A subject reached from a default-graph view resolves across the **whole
    /// default-graph union** (so a subject described in several default ledgers
    /// merges — same predicate included); a subject in a named graph stays in
    /// that graph. Each contributing view re-encodes the projection level into
    /// its own dict (#1295) and reads under its own policy. Returns a bare
    /// `{"@id": …}` when no view can resolve the subject.
    ///
    /// Shared by nested-ref expansion (`expand_ref`) and root hydration
    /// (`format_hydration_column`) so both honor the same default-graph merge.
    /// Requires a dataset context; single-ledger callers format directly.
    async fn resolve_iri_across_union(
        &self,
        iri: Arc<str>,
        level: &NestedSelectSpec,
        depth: DepthBudget,
        visited: &mut HashSet<Sid>,
        cache: &mut HydrationCaches,
    ) -> Result<JsonValue> {
        let ctx = self
            .dataset
            .expect("resolve_iri_across_union requires a dataset context");

        // Scope: default-graph subjects resolve across the default-graph union;
        // a named-graph subject stays within its graph.
        let targets: Vec<usize> = if ctx.default_indices.contains(&self.active_idx) {
            ctx.default_indices.clone()
        } else {
            vec![self.active_idx]
        };

        let mut merged: Option<JsonValue> = None;
        for tidx in targets {
            let tview = &ctx.views[tidx];
            // Only a view whose namespace dict can encode the IRI can hold the
            // subject — skip the rest (no scan, no error).
            // One that an attached source describes is held by none.
            let live = ctx.live.filter(|_| tview.is_live);
            let snapshot = tview.db.snapshot;
            let tsid = match snapshot.encode_iri_strict(&iri) {
                None if live.is_some_and(|live| live.has(&tview.scope, &iri)) => {
                    snapshot.encode_iri(&iri)
                }
                tsid => tsid,
            };
            let Some(tsid) = tsid else {
                continue;
            };
            let tfmt = ctx.formatter_for(tidx);
            // Re-encode the level into this target ledger's dict (#1295). The
            // primary view (`tidx == primary`) needs none — keep the original
            // (no allocation, byte-identical). Decode source is the
            // primary/lowering view, never `self` (may be non-primary here).
            let reencoded_arc;
            let level_for_target = if tidx == ctx.primary {
                level
            } else {
                // Memoized per (target view, level address); see
                // `HydrationCaches::reencoded_levels`.
                let key = (tidx, level as *const NestedSelectSpec as usize);
                reencoded_arc = cache
                    .reencoded_levels
                    .entry(key)
                    .or_insert_with(|| {
                        Arc::new(reencode_level_for_view(
                            level,
                            &ctx.views[ctx.primary].compactor,
                            tview.db.snapshot,
                            live.is_some(),
                        ))
                    })
                    .clone();
                &*reencoded_arc
            };
            let obj = tfmt
                .format_subject(
                    &tsid,
                    Some(Arc::clone(&iri)),
                    level_for_target,
                    depth,
                    visited,
                    cache,
                )
                .await?;
            merged = Some(match merged {
                None => obj,
                Some(acc) => merge_subject_objects(acc, obj),
            });
        }

        // No view could resolve the subject → bare canonical @id.
        match merged {
            Some(JsonValue::Object(mut obj)) => {
                let mut renamed = Vec::new();
                for (key, value) in &mut obj {
                    if let Some(expanded) = compact_list_property(key, value, self.compactor) {
                        renamed.push((key.clone(), expanded));
                    }
                }
                for (key, expanded) in renamed {
                    let value = obj.remove(&key).expect("existing property");
                    obj.insert(expanded, value);
                }
                Ok(JsonValue::Object(obj))
            }
            Some(v) => Ok(v),
            None => Ok(json!({ "@id": self.compactor.compact_id_iri(&iri) })),
        }
    }

    /// Hydrate a referenced subject, dispatching cross-ledger only when needed.
    ///
    /// `expand_ref` is the cross-ledger path: it returns its own boxed future
    /// and then awaits `format_subject`'s boxed future, so a single-ledger ref
    /// crawl would allocate two boxed futures per ref. Single-ledger refs stay
    /// in the current view, so route them straight to `format_subject` (one
    /// boxed future). This helper is a plain `async fn`, so it folds into the
    /// caller's state machine and adds no allocation of its own.
    async fn expand_or_format_ref<'b>(
        &'b self,
        ref_sid: &'b Sid,
        level: &'b NestedSelectSpec,
        depth: DepthBudget,
        visited: &'b mut HashSet<Sid>,
        cache: &'b mut HydrationCaches,
    ) -> Result<JsonValue> {
        if self.dataset.is_some() {
            self.expand_ref(ref_sid, level, depth, visited, cache).await
        } else {
            self.format_subject(ref_sid, None, level, depth, visited, cache)
                .await
        }
    }

    /// Whether this compact key should always be represented as an array.
    ///
    /// JSON-LD `@container` semantics:
    /// - `@set`: always array (even for 1 value)
    /// - `@list`: always array (ordered list)
    fn force_array_for_key(&self, compact_key: &str) -> bool {
        let Some(entry) = self.compactor.context().get(compact_key) else {
            return false;
        };
        let Some(containers) = &entry.container else {
            return false;
        };
        containers.iter().any(|c| {
            matches!(
                c,
                fluree_graph_json_ld::Container::Set | fluree_graph_json_ld::Container::List
            )
        })
    }

    /// Format predicate key with @type special-casing
    fn format_predicate_key(&self, pred: &Sid) -> Result<String> {
        let expanded = self.compactor.decode_sid(pred)?;
        if expanded == RDF_TYPE_IRI {
            Ok("@type".to_string())
        } else {
            self.compactor.compact_sid(pred)
        }
    }

    /// Format values for a predicate
    async fn format_predicate_values<'b>(
        &'b self,
        pred_ctx: PredicateContext<'b>,
        parent_level: &'b NestedSelectSpec,
        depth: DepthBudget,
        visited: &'b mut HashSet<Sid>,
        cache: &'b mut HydrationCaches,
    ) -> Result<Vec<JsonValue>> {
        let expanded = self.compactor.decode_sid(pred_ctx.pred)?;
        let is_rdf_type = pred_ctx.type_strings && expanded == RDF_TYPE_IRI;

        let mut values = Vec::new();
        for flake in pred_ctx.flakes {
            match &flake.o {
                FlakeValue::TripleTerm(term) => values.push(self.format_triple_term(term)?),
                FlakeValue::Ref(ref_sid) => {
                    if is_rdf_type {
                        // @type special case: compact IRI string, not {"@id": ...}
                        values.push(json!(self.compactor.compact_sid(ref_sid)?));
                    } else {
                        // Hydration decision:
                        // 1. If explicit sub-selection exists → expand with that spec
                        // 2. Else if budget permits → auto-expand with FULL parent level
                        // 3. Else → just return {"@id": ...}
                        let sub_level = pred_ctx
                            .explicit_sub_spec
                            .or_else(|| depth.can_expand().then_some(parent_level));
                        let mut value = match sub_level {
                            Some(level) => {
                                self.expand_or_format_ref(
                                    ref_sid,
                                    level,
                                    depth.descend(),
                                    visited,
                                    cache,
                                )
                                .await?
                            }
                            None => json!({ "@id": self.compactor.compact_id_sid(ref_sid)? }),
                        };

                        // Inject `@annotation` blocks (M1b round-trip):
                        // when the edge `(flake.s, flake.p, flake.o)`
                        // carries any currently-asserted annotations,
                        // surface their bodies under the value's
                        // `@annotation` key.
                        self.inject_annotations(flake, &mut value, depth, visited, cache)
                            .await?;

                        values.push(value);
                    }
                }
                _ => {
                    // Literal value. Probe annotations first so the
                    // virtual literal renderer can force `@value`
                    // inclusion when an annotation must attach — a
                    // virtual projection like `{"ex:p": ["@type"]}`
                    // would otherwise return `{"@type": "..."}` with
                    // no `@value`, which would be structurally
                    // indistinguishable from an `@json` payload at
                    // promotion time. Probing first lets the renderer
                    // produce a fully-shaped value-object that
                    // promotion can accept without rewrapping.
                    let bodies = self
                        .lookup_annotation_bodies(flake, depth, visited, cache)
                        .await?;
                    let has_annotations = !bodies.is_empty();

                    let rendered = if let Some(nested) = pred_ctx.explicit_sub_spec {
                        self.format_literal_virtual(flake, nested, has_annotations)?
                    } else if self.typed {
                        self.format_typed_literal_value(flake)?
                    } else {
                        self.format_literal_value(flake)?
                    };

                    if !has_annotations {
                        values.push(rendered);
                    } else {
                        let mut promoted =
                            self.promote_literal_to_value_object_for_annotation(flake, rendered)?;
                        if let Some(obj) = promoted.as_object_mut() {
                            let ann_json = if bodies.len() == 1 {
                                bodies.into_iter().next().unwrap()
                            } else {
                                JsonValue::Array(bodies)
                            };
                            obj.insert("@annotation".to_string(), ann_json);
                        }
                        values.push(promoted);
                    }
                }
            }
        }
        Ok(values)
    }

    /// If the edge `(flake.s, flake.p, flake.o)` has any currently-
    /// asserted annotations, format each one and inject the result
    /// as the `@annotation` key on `value`.
    ///
    /// `value` must already be a JSON object (the rendered Ref form).
    /// When `value` is a primitive (shouldn't happen in the Ref arm
    /// today, but guarded for safety), the injection is a no-op.
    ///
    /// Anonymous annotation subjects (blank-node SIDs minted by the
    /// M1a transactor lowering) render their body without `@id`,
    /// since the synthetic blank-node IRI isn't meaningful to the
    /// user. Explicit-IRI annotations keep their `@id`.
    ///
    /// Multiple parallel annotations on the same edge produce an
    /// array under `@annotation`; a single annotation produces a
    /// bare object.
    ///
    /// **M2 read path:** uses scan-based lookups through
    /// `self.db.range`, which goes through the merged base+novelty
    /// view. This catches annotations whether they're in the
    /// novelty overlay (fresh inserts) or in indexed base storage
    /// (post-reindex), closing the M1b "novelty-only" limitation.
    /// Time-travel correctness: `db.range` respects `self.db.t`, so
    /// a historical view sees only `f:reifies*` flakes asserted at
    /// `t <= self.db.t`.
    async fn inject_annotations<'b>(
        &'b self,
        flake: &'b Flake,
        value: &mut JsonValue,
        depth: DepthBudget,
        visited: &'b mut HashSet<Sid>,
        cache: &'b mut HydrationCaches,
    ) -> Result<()> {
        let bodies = self
            .lookup_annotation_bodies(flake, depth, visited, cache)
            .await?;
        if bodies.is_empty() {
            return Ok(());
        }
        // The injection target must be a JSON object — caller (Ref
        // arm or post-promotion literal arm) guarantees that.
        let Some(obj) = value.as_object_mut() else {
            return Ok(());
        };
        let ann_json = if bodies.len() == 1 {
            bodies.into_iter().next().unwrap()
        } else {
            JsonValue::Array(bodies)
        };
        obj.insert("@annotation".to_string(), ann_json);
        Ok(())
    }

    /// Look up the rendered annotation bodies attached to `flake`'s
    /// base edge: the bodies of the reifiers whose `rdf:reifies` link
    /// names it. Returns an empty vec when the ledger has no annotations
    /// or when the edge has none.
    ///
    /// Used as the probe step by both the Ref arm (via
    /// `inject_annotations`) and the literal arm (which needs to
    /// decide whether to promote a scalar render to a value-object
    /// shape before injecting).
    ///
    /// The link probe bypasses view policy, as membership does: the
    /// base edge is already visible, and each body renders through
    /// `format_subject`, which applies policy.
    async fn lookup_annotation_bodies<'b>(
        &'b self,
        flake: &'b Flake,
        depth: DepthBudget,
        visited: &'b mut HashSet<Sid>,
        cache: &'b mut HydrationCaches,
    ) -> Result<Vec<JsonValue>> {
        if !self.may_hold_annotations() {
            return Ok(Vec::new());
        }
        fluree_db_query::term_components::require_link_index(self.db.snapshot)?;
        // A list element is never reified.
        if flake.m.as_ref().is_some_and(|m| m.i.is_some()) {
            return Ok(Vec::new());
        }
        let term = FlakeValue::TripleTerm(Box::new(fluree_db_core::TripleTermValue {
            s: flake.s.clone(),
            p: flake.p.clone(),
            o: flake.o.clone(),
            dt: flake.dt.clone(),
            lang: flake.m.as_ref().and_then(|m| m.lang.clone()),
        }));

        // Span name preserved across the refactor (was emitted by the
        // pre-refactor `inject_annotations`). External tooling
        // (`.claude/skills/trace-*`, `docs/operations/telemetry.md`)
        // tracks this span — see CLAUDE.md "When adding or renaming
        // spans".
        use tracing::Instrument;
        let span = tracing::debug_span!(
            "inject_annotations",
            edge_in_named_graph = flake.g.is_some(),
            annotation_count = tracing::field::Empty,
        );
        async {
            let links = self
                .db
                .range(
                    IndexType::Post,
                    RangeTest::Eq,
                    RangeMatch::predicate_object(fluree_db_core::rdf_reifies_sid().clone(), term),
                )
                .await
                .map_err(|e| {
                    FormatError::InvalidBinding(format!("annotation link lookup failed: {e}"))
                })?;
            let mut reifiers: Vec<Sid> = links.into_iter().map(|f| f.s).collect();
            reifiers.sort();
            reifiers.dedup();
            tracing::Span::current().record("annotation_count", reifiers.len());
            self.render_annotation_bodies(&reifiers, depth, visited, cache)
                .await
        }
        .instrument(span)
        .await
    }

    /// False only when neither the index nor novelty has ever held an
    /// annotation, so hydration of an unannotated ledger pays no probe.
    fn may_hold_annotations(&self) -> bool {
        self.db.snapshot.has_annotations
            || self
                .novelty
                .is_none_or(fluree_db_novelty::Novelty::has_annotations)
    }

    /// Render the annotation bodies of `ann_sids` through a wildcard
    /// select spec, without the reifiers' `rdf:reifies` links: a link is
    /// the attachment the body hangs from, not part of it.
    async fn render_annotation_bodies<'b>(
        &'b self,
        ann_sids: &[Sid],
        depth: DepthBudget,
        visited: &'b mut HashSet<Sid>,
        cache: &'b mut HydrationCaches,
    ) -> Result<Vec<JsonValue>> {
        let ann_level = NestedSelectSpec::Wildcard {
            refinements: HashMap::new(),
            reverse: HashMap::new(),
        };
        let link_key = self.format_predicate_key(fluree_db_core::rdf_reifies_sid())?;
        let mut bodies: Vec<JsonValue> = Vec::with_capacity(ann_sids.len());
        for ann_sid in ann_sids {
            let mut body = self
                .format_subject(ann_sid, None, &ann_level, depth.descend(), visited, cache)
                .await?;
            if let Some(map) = body.as_object_mut() {
                map.remove(&link_key);
                if ann_sid.namespace_code == BLANK_NODE {
                    map.remove("@id");
                }
            }
            bodies.push(body);
        }
        Ok(bodies)
    }

    /// Promote a rendered literal into JSON-LD value-object form so
    /// it can carry `@annotation` as a sibling key.
    ///
    /// Rules:
    /// - If `current` is already a JSON object that contains `@value`,
    ///   it's already a value-object — return as is. (Includes the
    ///   typed-literal renderer's `{"@value": ..., "@type": ...}`
    ///   output and the language-tagged form.)
    /// - Otherwise wrap: `{"@value": <current>}` plus `@language` (when
    ///   the flake carries `flake.m.lang`) or `@type` (when the
    ///   datatype is not inferable from the JSON scalar type).
    ///
    /// Critically, `@json` literals rendered as plain JSON objects
    /// (no `@value` key) take the wrap branch — we never inject
    /// `@annotation` into the payload of an `@json` literal.
    fn promote_literal_to_value_object_for_annotation(
        &self,
        flake: &Flake,
        current: JsonValue,
    ) -> Result<JsonValue> {
        if let JsonValue::Object(obj) = &current {
            if obj.contains_key("@value") {
                return Ok(current);
            }
        }
        let mut wrapper = serde_json::Map::new();
        wrapper.insert("@value".to_string(), current);
        if let Some(ref meta) = flake.m {
            if let Some(ref lang) = meta.lang {
                super::insert_language(&mut wrapper, lang);
                return Ok(JsonValue::Object(wrapper));
            }
        }
        let dt_full = self.compactor.decode_sid(&flake.dt)?;
        let dt_compact = self.compactor.compact_sid(&flake.dt)?;
        if !may_print_bare(&dt_full, &flake.o) {
            wrapper.insert("@type".to_string(), json!(dt_compact));
        }
        Ok(JsonValue::Object(wrapper))
    }

    /// Returns `true` iff `sid` is a blank node with a live `rdf:reifies`
    /// link. Bypasses view policy by design — annotation membership is a
    /// structural snapshot property, and the wildcard-hide rule must hold
    /// even when policy denies the link.
    async fn is_live_annotation_subject(&self, sid: &Sid) -> Result<bool> {
        if sid.namespace_code != BLANK_NODE || !self.may_hold_annotations() {
            return Ok(false);
        }
        fluree_db_query::term_components::require_link_index(self.db.snapshot)?;
        let links = self
            .db
            .range(
                IndexType::Spot,
                RangeTest::Eq,
                RangeMatch::subject_predicate(
                    sid.clone(),
                    fluree_db_core::rdf_reifies_sid().clone(),
                ),
            )
            .await
            .map_err(|e| {
                FormatError::InvalidBinding(format!("annotation membership probe failed: {e}"))
            })?;
        Ok(!links.is_empty())
    }

    /// Format reverse property values
    async fn format_reverse_values<'b>(
        &'b self,
        flakes: &[Flake],
        nested_spec: Option<&'b NestedSelectSpec>,
        parent_level: &'b NestedSelectSpec,
        depth: DepthBudget,
        visited: &'b mut HashSet<Sid>,
        cache: &'b mut HydrationCaches,
    ) -> Result<Vec<JsonValue>> {
        let mut values = Vec::new();
        for flake in flakes {
            // For reverse lookup, subject is the entity that points to our object
            let subject_sid = &flake.s;

            let sub_level = nested_spec.or_else(|| depth.can_expand().then_some(parent_level));
            match sub_level {
                Some(level) => values.push(
                    self.expand_or_format_ref(subject_sid, level, depth.descend(), visited, cache)
                        .await?,
                ),
                None => {
                    // No expansion - just @id
                    values.push(json!({ "@id": self.compactor.compact_id_sid(subject_sid)? }));
                }
            }
        }
        Ok(values)
    }

    /// Format a literal flake value
    /// A triple term as a JSON-LD-star embedded node; a literal object
    /// renders as this formatter renders that literal anywhere else.
    fn format_triple_term(&self, term: &fluree_db_core::TripleTermValue) -> Result<JsonValue> {
        super::triple_term_node(term, self.compactor, |_| match &term.o {
            FlakeValue::TripleTerm(inner) => self.format_triple_term(inner),
            _ => {
                let meta = term.lang.clone().map(fluree_db_core::FlakeMeta::with_lang);
                let object = Flake::new(
                    term.s.clone(),
                    term.p.clone(),
                    term.o.clone(),
                    term.dt.clone(),
                    0,
                    true,
                    meta,
                );
                if self.typed {
                    self.format_typed_literal_value(&object)
                } else {
                    self.format_literal_value(&object)
                }
            }
        })
    }

    fn format_literal_value(&self, flake: &Flake) -> Result<JsonValue> {
        let dt_full = self.compactor.decode_sid(&flake.dt)?;
        let dt_compact = self.compactor.compact_sid(&flake.dt)?;

        // Special handling for @json datatype: deserialize the JSON string.
        // Accept both Json and String variants (see jsonld.rs for rationale).
        // Text that is not JSON is written as the typed literal it is.
        if dt_full == rdf::JSON || dt_compact == "@json" {
            return match &flake.o {
                FlakeValue::Json(json_str) | FlakeValue::String(json_str) => {
                    Ok(json_document(json_str).unwrap_or_else(|| ill_typed_json_literal(json_str)))
                }
                _ => Err(FormatError::InvalidBinding(
                    "@json datatype must have FlakeValue::Json".to_string(),
                )),
            };
        }

        // Check for language tag
        if let Some(ref meta) = flake.m {
            if let Some(ref lang) = meta.lang {
                return match &flake.o {
                    FlakeValue::String(s) => Ok(super::language_tagged(json!(s), lang)),
                    FlakeValue::Null => Ok(JsonValue::Null),
                    _ => Err(FormatError::InvalidBinding(
                        "Language-tagged literals must be strings".to_string(),
                    )),
                };
            }
        }

        // Inferable datatypes can omit @type
        if may_print_bare(&dt_full, &flake.o) {
            return match &flake.o {
                FlakeValue::String(s) => Ok(JsonValue::String(s.clone())),
                FlakeValue::Long(n) => Ok(json!(n)),
                FlakeValue::Double(d) => {
                    if d.is_nan() {
                        Ok(JsonValue::String("NaN".to_string()))
                    } else if d.is_infinite() {
                        if d.is_sign_positive() {
                            Ok(JsonValue::String("INF".to_string()))
                        } else {
                            Ok(JsonValue::String("-INF".to_string()))
                        }
                    } else {
                        Ok(json!(d))
                    }
                }
                FlakeValue::Boolean(b) => Ok(json!(b)),
                FlakeValue::Vector(v) => Ok(JsonValue::Array(v.iter().map(|f| json!(f)).collect())),
                FlakeValue::Json(_) => Err(FormatError::InvalidBinding(
                    "@json should have been handled above".to_string(),
                )),
                FlakeValue::Null => Ok(JsonValue::Null),
                FlakeValue::Ref(sid) => {
                    // This shouldn't happen for literals, but handle gracefully
                    Ok(json!({ "@id": self.compactor.compact_id_sid(sid)? }))
                }
                // Extended numeric types - serialize as string
                FlakeValue::BigInt(n) => Ok(JsonValue::String(n.to_string())),
                FlakeValue::Decimal(d) => Ok(JsonValue::String(d.to_plain_string())),
                // Temporal types - serialize as original string
                FlakeValue::DateTime(dt) => Ok(JsonValue::String(dt.to_string())),
                FlakeValue::Date(d) => Ok(JsonValue::String(d.to_string())),
                FlakeValue::Time(t) => Ok(JsonValue::String(t.to_string())),
                // Additional temporal types - serialize as original string
                FlakeValue::GYear(v) => Ok(JsonValue::String(v.to_string())),
                FlakeValue::GYearMonth(v) => Ok(JsonValue::String(v.to_string())),
                FlakeValue::GMonth(v) => Ok(JsonValue::String(v.to_string())),
                FlakeValue::GDay(v) => Ok(JsonValue::String(v.to_string())),
                FlakeValue::GMonthDay(v) => Ok(JsonValue::String(v.to_string())),
                FlakeValue::YearMonthDuration(v) => Ok(JsonValue::String(v.to_string())),
                FlakeValue::DayTimeDuration(v) => Ok(JsonValue::String(v.to_string())),
                FlakeValue::Duration(v) => Ok(JsonValue::String(v.to_string())),
                FlakeValue::GeoPoint(v) => Ok(JsonValue::String(v.to_string())),
                FlakeValue::TripleTerm(_) => Ok(JsonValue::String(flake.o.to_string())),
            };
        }

        // Non-inferable datatypes include @type
        let value_json = match &flake.o {
            FlakeValue::String(s) => JsonValue::String(s.clone()),
            FlakeValue::Long(n) => json!(n),
            FlakeValue::Double(d) => {
                if d.is_nan() {
                    JsonValue::String("NaN".to_string())
                } else if d.is_infinite() {
                    if d.is_sign_positive() {
                        JsonValue::String("INF".to_string())
                    } else {
                        JsonValue::String("-INF".to_string())
                    }
                } else {
                    json!(d)
                }
            }
            FlakeValue::Boolean(b) => json!(b),
            FlakeValue::Vector(v) => JsonValue::Array(v.iter().map(|f| json!(f)).collect()),
            FlakeValue::Json(json_str) => JsonValue::String(json_str.clone()), // Fallback for non-@json context
            FlakeValue::Null => return Ok(JsonValue::Null),
            FlakeValue::Ref(sid) => {
                return Ok(json!({ "@id": self.compactor.compact_id_sid(sid)? }));
            }
            // Extended numeric types - serialize as string with @type
            FlakeValue::BigInt(n) => JsonValue::String(n.to_string()),
            FlakeValue::Decimal(d) => JsonValue::String(d.to_plain_string()),
            // Temporal types - serialize as original string with @type
            FlakeValue::DateTime(dt) => JsonValue::String(dt.to_string()),
            FlakeValue::Date(d) => JsonValue::String(d.to_string()),
            FlakeValue::Time(t) => JsonValue::String(t.to_string()),
            // Additional temporal types - serialize as original string with @type
            FlakeValue::GYear(v) => JsonValue::String(v.to_string()),
            FlakeValue::GYearMonth(v) => JsonValue::String(v.to_string()),
            FlakeValue::GMonth(v) => JsonValue::String(v.to_string()),
            FlakeValue::GDay(v) => JsonValue::String(v.to_string()),
            FlakeValue::GMonthDay(v) => JsonValue::String(v.to_string()),
            FlakeValue::YearMonthDuration(v) => JsonValue::String(v.to_string()),
            FlakeValue::DayTimeDuration(v) => JsonValue::String(v.to_string()),
            FlakeValue::Duration(v) => JsonValue::String(v.to_string()),
            FlakeValue::GeoPoint(v) => JsonValue::String(v.to_string()),
            FlakeValue::TripleTerm(_) => JsonValue::String(flake.o.to_string()),
        };

        Ok(json!({
            "@value": value_json,
            "@type": dt_compact
        }))
    }

    /// Format a literal flake value with explicit type annotations (TypedJson mode).
    ///
    /// Always emits `{"@value": ..., "@type": "..."}` for every literal, including
    /// types that would normally be inferred (xsd:string, xsd:long, etc.).
    /// Language-tagged strings use `{"@value": ..., "@language": "..."}` (no @type).
    /// `@json` values use `{"@value": <parsed>, "@type": "@json"}`.
    fn format_typed_literal_value(&self, flake: &Flake) -> Result<JsonValue> {
        let dt_full = self.compactor.decode_sid(&flake.dt)?;
        let dt_compact = self.compactor.compact_sid(&flake.dt)?;

        // @json datatype: deserialize and wrap with @type; text that is not
        // JSON as the typed literal it is.
        if dt_full == rdf::JSON || dt_compact == "@json" {
            return match &flake.o {
                FlakeValue::Json(json_str) | FlakeValue::String(json_str) => {
                    Ok(match json_document(json_str) {
                        Some(json_val) => json!({
                            "@value": json_val,
                            "@type": "@json"
                        }),
                        None => ill_typed_json_literal(json_str),
                    })
                }
                _ => Err(FormatError::InvalidBinding(
                    "@json datatype must have FlakeValue::Json".to_string(),
                )),
            };
        }

        // Language-tagged string: use @language instead of @type
        if let Some(ref meta) = flake.m {
            if let Some(ref lang) = meta.lang {
                return match &flake.o {
                    FlakeValue::String(s) => Ok(super::language_tagged(json!(s), lang)),
                    FlakeValue::Null => Ok(JsonValue::Null),
                    _ => Err(FormatError::InvalidBinding(
                        "Language-tagged literals must be strings".to_string(),
                    )),
                };
            }
        }

        // All other types: always include @type
        let value_json = match &flake.o {
            FlakeValue::String(s) => json!(s),
            FlakeValue::Long(n) => json!(n),
            FlakeValue::Double(d) => {
                if d.is_nan() {
                    json!("NaN")
                } else if d.is_infinite() {
                    if d.is_sign_positive() {
                        json!("INF")
                    } else {
                        json!("-INF")
                    }
                } else {
                    json!(d)
                }
            }
            FlakeValue::Boolean(b) => json!(b),
            FlakeValue::Vector(v) => json!(v),
            // JSON values should usually be handled by the `@json` branch above,
            // but we can still encounter `FlakeValue::Json` here (e.g., custom
            // datatypes or typed-json formatting paths). Never panic in a server
            // formatter: fall back to parsing the JSON payload, or emit the raw
            // string if it isn't valid JSON.
            FlakeValue::Json(s) => {
                serde_json::from_str::<JsonValue>(s).unwrap_or_else(|_| json!(s))
            }
            FlakeValue::Null => return Ok(JsonValue::Null),
            FlakeValue::Ref(sid) => {
                return Ok(json!({ "@id": self.compactor.compact_id_sid(sid)? }))
            }
            FlakeValue::BigInt(n) => json!(n.to_string()),
            FlakeValue::Decimal(d) => json!(d.to_plain_string()),
            FlakeValue::DateTime(dt) => json!(dt.to_string()),
            FlakeValue::Date(d) => json!(d.to_string()),
            FlakeValue::Time(t) => json!(t.to_string()),
            FlakeValue::GYear(v) => json!(v.to_string()),
            FlakeValue::GYearMonth(v) => json!(v.to_string()),
            FlakeValue::GMonth(v) => json!(v.to_string()),
            FlakeValue::GDay(v) => json!(v.to_string()),
            FlakeValue::GMonthDay(v) => json!(v.to_string()),
            FlakeValue::YearMonthDuration(v) => json!(v.to_string()),
            FlakeValue::DayTimeDuration(v) => json!(v.to_string()),
            FlakeValue::Duration(v) => json!(v.to_string()),
            FlakeValue::GeoPoint(v) => json!(v.to_string()),
            FlakeValue::TripleTerm(_) => json!(flake.o.to_string()),
        };

        Ok(json!({
            "@value": value_json,
            "@type": dt_compact
        }))
    }

    /// Format a literal as a virtual node when explicitly selected.
    ///
    /// Supports `@value`, `@type`, and `@language` selection semantics.
    fn format_literal_virtual(
        &self,
        flake: &Flake,
        spec: &NestedSelectSpec,
        force_value: bool,
    ) -> Result<JsonValue> {
        let mut want_value = force_value;
        let mut want_type = false;
        let mut want_language = false;

        match spec {
            NestedSelectSpec::Wildcard { .. } => {
                want_value = true;
                want_type = true;
                want_language = flake.m.as_ref().and_then(|m| m.lang.as_ref()).is_some();
            }
            NestedSelectSpec::Explicit { forward, .. } => {
                for item in forward {
                    if let ForwardItem::Property { predicate, .. } = item {
                        if predicate.namespace_code == JSON_LD {
                            match predicate.name.as_ref() {
                                "value" => want_value = true,
                                "type" => want_type = true,
                                "language" => want_language = true,
                                _ => {}
                            }
                        } else if self.compactor.decode_sid(predicate).ok().as_deref()
                            == Some(RDF_TYPE_IRI)
                        {
                            // `@type` lowers to the rdf:type predicate; on a
                            // literal value that means "emit the datatype".
                            want_type = true;
                        }
                    }
                }
            }
        }

        let mut obj = serde_json::Map::new();

        if want_value {
            obj.insert(
                "@value".to_string(),
                self.format_literal_plain_value(flake)?,
            );
        }

        if want_type {
            let dt_compact = self.compactor.compact_sid(&flake.dt)?;
            obj.insert("@type".to_string(), json!(dt_compact));
        }

        if want_language {
            if let Some(lang) = flake.m.as_ref().and_then(|m| m.lang.as_ref()) {
                super::insert_language(&mut obj, lang);
            }
        }

        Ok(JsonValue::Object(obj))
    }

    fn format_literal_plain_value(&self, flake: &Flake) -> Result<JsonValue> {
        let dt_full = self.compactor.decode_sid(&flake.dt)?;
        let dt_compact = self.compactor.compact_sid(&flake.dt)?;

        // The document, or text that is not JSON as that text; `@type`
        // beside it names the datatype.
        if dt_full == rdf::JSON || dt_compact == "@json" {
            return match &flake.o {
                FlakeValue::Json(json_str) | FlakeValue::String(json_str) => {
                    Ok(json_document(json_str)
                        .unwrap_or_else(|| JsonValue::String(json_str.clone())))
                }
                _ => Err(FormatError::InvalidBinding(
                    "@json datatype must have FlakeValue::Json".to_string(),
                )),
            };
        }

        match &flake.o {
            FlakeValue::String(s) => Ok(JsonValue::String(s.clone())),
            FlakeValue::Long(n) => Ok(json!(n)),
            FlakeValue::Double(d) => {
                if d.is_nan() {
                    Ok(JsonValue::String("NaN".to_string()))
                } else if d.is_infinite() {
                    if d.is_sign_positive() {
                        Ok(JsonValue::String("INF".to_string()))
                    } else {
                        Ok(JsonValue::String("-INF".to_string()))
                    }
                } else {
                    Ok(json!(d))
                }
            }
            FlakeValue::Boolean(b) => Ok(json!(b)),
            FlakeValue::Vector(v) => Ok(JsonValue::Array(v.iter().map(|f| json!(f)).collect())),
            FlakeValue::Json(_) => Err(FormatError::InvalidBinding(
                "@json should have been handled above".to_string(),
            )),
            FlakeValue::Null => Ok(JsonValue::Null),
            FlakeValue::Ref(sid) => Ok(json!({ "@id": self.compactor.compact_id_sid(sid)? })),
            FlakeValue::BigInt(n) => Ok(JsonValue::String(n.to_string())),
            FlakeValue::Decimal(d) => Ok(JsonValue::String(d.to_plain_string())),
            FlakeValue::DateTime(dt) => Ok(JsonValue::String(dt.to_string())),
            FlakeValue::Date(d) => Ok(JsonValue::String(d.to_string())),
            FlakeValue::Time(t) => Ok(JsonValue::String(t.to_string())),
            // Additional temporal types - serialize as original string
            FlakeValue::GYear(v) => Ok(JsonValue::String(v.to_string())),
            FlakeValue::GYearMonth(v) => Ok(JsonValue::String(v.to_string())),
            FlakeValue::GMonth(v) => Ok(JsonValue::String(v.to_string())),
            FlakeValue::GDay(v) => Ok(JsonValue::String(v.to_string())),
            FlakeValue::GMonthDay(v) => Ok(JsonValue::String(v.to_string())),
            FlakeValue::YearMonthDuration(v) => Ok(JsonValue::String(v.to_string())),
            FlakeValue::DayTimeDuration(v) => Ok(JsonValue::String(v.to_string())),
            FlakeValue::Duration(v) => Ok(JsonValue::String(v.to_string())),
            FlakeValue::GeoPoint(v) => Ok(JsonValue::String(v.to_string())),
            FlakeValue::TripleTerm(_) => Ok(JsonValue::String(flake.o.to_string())),
        }
    }

    /// Fetch a subject's forward flakes via the SPOT index, optionally
    /// narrowed to a projection-predicate allow-list.
    ///
    /// `predicate_filter` mirrors [`RangeOptions::predicate_filter`]: when
    /// `Some`, the range provider drops non-listed predicates **before**
    /// resolving the subject Sid, decoding the object, or charging
    /// dict-touch fuel. When `None`, behavior matches the legacy
    /// SPOT-everything path (used for `*`-wildcard projections where every
    /// predicate is wanted).
    ///
    /// When policy is set, the returned flakes are post-filtered by view
    /// policy. Per-flake / per-leaflet / per-dict-touch fuel charges happen
    /// inside `db.range_with_opts` via the `GraphDbRef` tracker.
    async fn fetch_subject_properties(
        &self,
        sid: &Sid,
        predicate_filter: Option<Arc<[Sid]>>,
    ) -> Result<Vec<Flake>> {
        let opts = RangeOptions::default();
        let opts = match predicate_filter {
            Some(allow) => opts.with_predicate_filter(allow),
            None => opts,
        };
        let flakes = self
            .db
            .range_with_opts(
                IndexType::Spot,
                RangeTest::Eq,
                RangeMatch::subject(sid.clone()),
                opts,
            )
            .await
            .map_err(|e| {
                FormatError::InvalidBinding(format!("Failed to fetch subject properties: {e}"))
            })?;

        // Policy filtering: only when policy is Some and not root.
        if let Some(policy_ctx) = self.policy {
            if !policy_ctx.wrapper().is_root() {
                return self.filter_flakes_by_policy(flakes, policy_ctx).await;
            }
        }

        Ok(flakes)
    }

    /// The members of each of `flakes` that names a list stored as an
    /// `rdf:first`/`rdf:rest` chain of plain cells (or rdf:nil), with the
    /// flake's position. A chain whose cell holds other triples is left as its
    /// head, a node, so the crawl returns them; so is a list any of whose
    /// members the view policy hides.
    async fn stored_list_members(&self, flakes: &[&Flake]) -> Result<Vec<(usize, Vec<Flake>)>> {
        let mut out = Vec::new();
        for (k, flake) in flakes.iter().enumerate() {
            // A compact member that happens to reference a chain is still
            // one member, not another owner edge to splice into this property.
            if flake.m.as_ref().and_then(FlakeMeta::place).is_some() {
                continue;
            }
            let FlakeValue::Ref(head) = &flake.o else {
                continue;
            };
            if fluree_db_core::namespaces::is_rdf_nil(head) {
                out.push((k, Vec::new()));
                continue;
            }
            if head.namespace_code != BLANK_NODE || !self.holds_cells().await? {
                continue;
            }
            let members = fluree_db_core::rdf_list::plain_chain_members(self.db, head)
                .await
                .map_err(|e| FormatError::InvalidBinding(format!("Failed to read a list: {e}")))?;
            let Some(members) = members else {
                continue;
            };
            let members = match self.policy {
                Some(policy_ctx) if !policy_ctx.wrapper().is_root() => {
                    let count = members.len();
                    let visible = self.filter_flakes_by_policy(members, policy_ctx).await?;
                    if visible.len() != count {
                        continue;
                    }
                    visible
                }
                _ => members,
            };
            out.push((k, members));
        }
        Ok(out)
    }

    /// `values`, the formatted `members` of a list, with each member that
    /// heads a list stored as its triples written as that list: a list of
    /// lists stored before nested lists were stored compactly holds its
    /// inner lists so. A list whose cell holds other triples, or any of whose
    /// members the view policy hides, stays a node, as a value heading one
    /// does, and so does one `within`
    /// already holds — a cycle through `rdf:first` — or one past a tree's
    /// depth.
    #[allow(clippy::too_many_arguments)]
    fn fold_inner_chains<'b>(
        &'b self,
        members: &'b [&'b Flake],
        values: &'b mut [JsonValue],
        within: &'b [Sid],
        level: &'b NestedSelectSpec,
        depth: DepthBudget,
        visited: &'b mut HashSet<Sid>,
        cache: &'b mut HydrationCaches,
    ) -> BoxFuture<'b, Result<()>> {
        async move {
            let first = Sid::new(
                fluree_vocab::namespaces::RDF,
                fluree_vocab::predicates::RDF_FIRST,
            );
            for (k, member) in members.iter().enumerate() {
                let FlakeValue::Ref(head) = &member.o else {
                    continue;
                };
                if head.namespace_code != BLANK_NODE
                    || within.contains(head)
                    || within.len() >= usize::from(list_index::MAX_DEPTH)
                    || !self.holds_cells().await?
                {
                    continue;
                }
                // A member the crawl has fetched whole, and whose triples hold
                // no `rdf:first`, heads no chain: skip the read.
                if cache
                    .subject_flakes
                    .get(head)
                    .is_some_and(|fetched| !fetched.iter().any(|f| f.p == first))
                {
                    continue;
                }
                let chain = fluree_db_core::rdf_list::plain_chain_members(self.db, head)
                    .await
                    .map_err(|e| {
                        FormatError::InvalidBinding(format!("Failed to read a list: {e}"))
                    })?;
                let Some(chain) = chain else {
                    continue;
                };
                let chain = match self.policy {
                    Some(policy_ctx) if !policy_ctx.wrapper().is_root() => {
                        let count = chain.len();
                        let visible = self.filter_flakes_by_policy(chain, policy_ctx).await?;
                        if visible.len() != count {
                            continue;
                        }
                        visible
                    }
                    _ => chain,
                };
                let chain: Vec<&Flake> = chain.iter().collect();
                let pred_ctx = PredicateContext {
                    pred: &first,
                    flakes: &chain,
                    explicit_sub_spec: None,
                    type_strings: false,
                };
                let mut inner = self
                    .format_predicate_values(pred_ctx, level, depth, visited, cache)
                    .await?;
                let within: Vec<Sid> = within.iter().chain([head]).cloned().collect();
                self.fold_inner_chains(&chain, &mut inner, &within, level, depth, visited, cache)
                    .await?;
                if let Some(value) = values.get_mut(k) {
                    *value = json!({ "@list": inner });
                }
            }
            Ok(())
        }
        .boxed()
    }

    /// Whether `db` holds any `rdf:first` triple, read once per response:
    /// without one, no blank node heads a list stored as its triples.
    async fn holds_cells(&self) -> Result<bool> {
        if let Some(&held) = self.holds_cells.get() {
            return Ok(held);
        }
        let first = self
            .db
            .range_with_opts(
                IndexType::Psot,
                RangeTest::Eq,
                RangeMatch {
                    p: Some(Sid::new(RDF, fluree_vocab::predicates::RDF_FIRST)),
                    ..Default::default()
                },
                RangeOptions::default().with_flake_limit(1),
            )
            .await
            .map_err(|e| FormatError::InvalidBinding(format!("Failed to read a list: {e}")))?;
        let held = !first.is_empty();
        let _ = self.holds_cells.set(held);
        Ok(held)
    }

    /// Fetch one `(subject, predicate)` pair via the SPOT index.
    ///
    /// Caller invariant: the projection's level is Explicit with exactly
    /// one forward `Property` item. This narrows the cursor's leaflet
    /// key-range to the `(s, p)` prefix — same number of cursor descents
    /// and same `INDEX_TOUCH` fuel as the SPOT(s,*,*) + `predicate_filter`
    /// path, but skips the per-row `binary_search` against the filter and
    /// the in-batch scan over the subject's other predicate rows. Worth it
    /// on fat subjects; a CPU/clarity wash on small ones.
    async fn fetch_subject_predicate_pair(&self, sid: &Sid, pred: &Sid) -> Result<Vec<Flake>> {
        let flakes = self
            .db
            .range(
                IndexType::Spot,
                RangeTest::Eq,
                RangeMatch::subject_predicate(sid.clone(), pred.clone()),
            )
            .await
            .map_err(|e| {
                FormatError::InvalidBinding(format!(
                    "Failed to fetch (subject, predicate) pair: {e}"
                ))
            })?;

        if let Some(policy_ctx) = self.policy {
            if !policy_ctx.wrapper().is_root() {
                return self.filter_flakes_by_policy(flakes, policy_ctx).await;
            }
        }

        Ok(flakes)
    }

    /// Fetch subjects that have this object via predicate (reverse lookup using POST index)
    ///
    /// When policy is set, filters flakes according to view policies.
    /// When policy is None, returns all flakes (zero overhead).
    async fn fetch_reverse_properties(&self, object_sid: &Sid, pred: &Sid) -> Result<Vec<Flake>> {
        let flakes = self
            .db
            .range(
                IndexType::Post,
                RangeTest::Eq,
                RangeMatch::predicate_object(pred.clone(), FlakeValue::Ref(object_sid.clone())),
            )
            .await
            .map_err(|e| {
                FormatError::InvalidBinding(format!("Failed to fetch reverse properties: {e}"))
            })?;

        // Policy filtering: only when policy is Some and not root
        // Zero overhead when policy is None (common case).
        // Per-flake / per-leaflet / per-dict-touch fuel charges happen inside
        // db.range via the GraphDbRef tracker — no extra charge needed here.
        if let Some(policy_ctx) = self.policy {
            if !policy_ctx.wrapper().is_root() {
                return self.filter_flakes_by_policy(flakes, policy_ctx).await;
            }
        }

        Ok(flakes)
    }

    /// Filter flakes according to view policies.
    ///
    /// Schema flakes are always allowed. Other flakes are checked against the
    /// policy context's view set via the **async** evaluator, so `f:query`
    /// policies run (the sync evaluator silently skips them). Class membership
    /// is resolved at this view's `t` via the GraphDbRef.
    async fn filter_flakes_by_policy(
        &self,
        flakes: Vec<Flake>,
        policy_ctx: &PolicyContext,
    ) -> Result<Vec<Flake>> {
        // Share the existing class cache (Arc-backed) so populated lookups carry
        // across fetches and the original policy context sees them too.
        let enforcer = QueryPolicyEnforcer::new(Arc::new(policy_ctx.clone()));

        let leaf = |f: &Flake| {
            let (list, i) = f.m.as_ref().and_then(FlakeMeta::place)?;
            list_index::is_nested(list).then(|| (f.s.clone(), f.p.clone(), list, i))
        };
        let leaves: Vec<(Sid, Sid, u32, i32)> = flakes.iter().filter_map(leaf).collect();
        let disabled = Tracker::disabled();
        let tracker = self.tracker.unwrap_or(&disabled);
        let kept = enforcer
            .filter_flakes_for_graph(
                self.db.snapshot,
                self.db.g_id,
                self.db.overlay,
                self.db.t,
                tracker,
                flakes,
            )
            .await
            .map_err(|e| FormatError::InvalidBinding(format!("policy filtering failed: {e}")))?;
        if !leaves.is_empty() {
            let shown: HashSet<(Sid, Sid, u32, i32)> = kept.iter().filter_map(leaf).collect();
            let mut hidden = self
                .hidden_leaves
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (s, p, list, i) in leaves {
                if !shown.contains(&(s.clone(), p.clone(), list, i)) {
                    hidden.entry((s, p, list)).or_default().push(i);
                }
            }
        }
        Ok(kept)
    }

    /// The positions of `s`'s nested list `list` under `p` the view policy
    /// hid.
    fn hidden_leaves_of(&self, s: &Sid, p: &Sid, list: u32) -> Vec<i32> {
        self.hidden_leaves
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&(s.clone(), p.clone(), list))
            .map(|hidden| {
                let mut hidden = hidden.clone();
                hidden.sort_unstable();
                hidden.dedup();
                hidden
            })
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Past 2⁵³ floats step by two, so consecutive `xsd:long` values share one
    /// `f64`. Comparing through `as_f64` made them tie, and a stable sort then
    /// left them in whatever order the hydration happened to produce — which is
    /// why this is pinned here rather than end to end, where the arrival order
    /// masks it.
    #[test]
    fn large_integers_compare_exactly_not_through_f64() {
        const BASE: i64 = 1 << 53;
        let n = |v: i64| JsonValue::Number(v.into());

        #[allow(clippy::cast_precision_loss)]
        {
            assert_eq!((BASE + 1) as f64, BASE as f64, "premise: they share a f64");
        }

        assert_eq!(
            compare_sort_values(Some(&n(BASE)), Some(&n(BASE + 1))),
            std::cmp::Ordering::Less
        );
        assert_eq!(
            compare_sort_values(Some(&n(BASE + 1)), Some(&n(BASE))),
            std::cmp::Ordering::Greater
        );
        assert_eq!(
            compare_sort_values(Some(&n(BASE)), Some(&n(BASE))),
            std::cmp::Ordering::Equal
        );
    }

    /// A negative against a `u64` past `i64::MAX` matches neither integer
    /// branch and falls through to `f64`, which is safe here: rounding can
    /// collapse neighbouring values, never flip a sign.
    #[test]
    fn mixed_width_integers_compare_by_value() {
        let big = JsonValue::Number(serde_json::Number::from(u64::MAX));
        let small = JsonValue::Number(serde_json::Number::from(-1i64));
        assert_eq!(
            compare_sort_values(Some(&small), Some(&big)),
            std::cmp::Ordering::Less
        );
        assert_eq!(
            compare_sort_values(Some(&big), Some(&small)),
            std::cmp::Ordering::Greater
        );
    }

    /// Floats still work, and an int/float mix falls through to the float path
    /// rather than comparing as equal.
    #[test]
    fn floats_still_compare() {
        let a = JsonValue::Number(serde_json::Number::from_f64(1.5).unwrap());
        let b = JsonValue::Number(serde_json::Number::from_f64(2.5).unwrap());
        let one = JsonValue::Number(1i64.into());
        assert_eq!(
            compare_sort_values(Some(&a), Some(&b)),
            std::cmp::Ordering::Less
        );
        assert_eq!(
            compare_sort_values(Some(&one), Some(&a)),
            std::cmp::Ordering::Less
        );
    }

    #[test]
    fn test_cache_key_different_depths() {
        let sid = Sid::new(100, "alice");
        let spec_hash = 12345u64;
        let view_a = 0usize;

        let key1: CacheKey = (view_a, sid.clone(), spec_hash, 0, None);
        let key2: CacheKey = (view_a, sid.clone(), spec_hash, 1, None);
        let key3: CacheKey = (view_a, sid.clone(), spec_hash, 0, None);
        // Same SID + spec + depth but a different canonical IRI (cross-ledger
        // collision) must NOT share a cache entry.
        let key4: CacheKey = (
            view_a,
            sid.clone(),
            spec_hash,
            0,
            Some(Arc::from("http://other.example/x")),
        );
        // Same SID + spec + depth in a DIFFERENT view (ledger) must NOT share an entry.
        let key5: CacheKey = (1usize, sid, spec_hash, 0, None);

        // Different depths should produce different keys
        assert_ne!(key1, key2);
        // Same Sid + spec + depth should be equal
        assert_eq!(key1, key3);
        // Different canonical IRI → different key
        assert_ne!(key1, key4);
        // Different active view → different key
        assert_ne!(key1, key5);
    }

    fn explicit(forward: Vec<ForwardItem>) -> NestedSelectSpec {
        NestedSelectSpec::Explicit {
            forward,
            reverse: HashMap::new(),
        }
    }

    fn wildcard() -> NestedSelectSpec {
        NestedSelectSpec::Wildcard {
            refinements: HashMap::new(),
            reverse: HashMap::new(),
        }
    }

    #[test]
    fn level_hash_distinguishes_explicit_from_wildcard() {
        let hash_empty = compute_level_hash(&explicit(vec![]));
        let hash_wildcard = compute_level_hash(&wildcard());
        assert_ne!(hash_empty, hash_wildcard);
        // Same level produces same hash.
        assert_eq!(compute_level_hash(&wildcard()), hash_wildcard);
    }

    #[test]
    fn level_hash_distinguishes_properties() {
        let pred1 = Sid::new(1, "name");
        let pred2 = Sid::new(2, "age");

        let hash1 = compute_level_hash(&explicit(vec![ForwardItem::Property {
            predicate: pred1.clone(),
            sub_spec: None,
            modifiers: None,
        }]));
        let hash2 = compute_level_hash(&explicit(vec![ForwardItem::Property {
            predicate: pred2.clone(),
            sub_spec: None,
            modifiers: None,
        }]));
        assert_ne!(hash1, hash2);

        // Sub-spec presence changes the hash.
        let hash3 = compute_level_hash(&explicit(vec![ForwardItem::Property {
            predicate: pred1.clone(),
            sub_spec: Some(Box::new(wildcard())),
            modifiers: None,
        }]));
        assert_ne!(hash1, hash3);

        // So do the per-value modifiers: two levels selecting the same
        // predicate with different `limit`s produce different output, so they
        // must not collide in the hydration result cache.
        let limited = |limit: usize| {
            compute_level_hash(&explicit(vec![ForwardItem::Property {
                predicate: pred1.clone(),
                sub_spec: None,
                modifiers: Some(Box::new(NestedModifiers {
                    order: Vec::new(),
                    offset: None,
                    limit: Some(limit),
                })),
            }]))
        };
        assert_ne!(hash1, limited(1));
        assert_ne!(limited(1), limited(2));

        // And the sort keys.
        let ordered = |descending: bool| {
            compute_level_hash(&explicit(vec![ForwardItem::Property {
                predicate: pred1.clone(),
                sub_spec: None,
                modifiers: Some(Box::new(NestedModifiers {
                    order: vec![NestedOrderKey {
                        predicate: Some(pred2.clone()),
                        descending,
                    }],
                    offset: None,
                    limit: None,
                })),
            }]))
        };
        assert_ne!(ordered(false), ordered(true));
    }

    #[test]
    fn level_hash_distinguishes_reverse() {
        let rev_pred = Sid::new(10, "friendOf");

        let hash_no_reverse = compute_level_hash(&wildcard());

        let mut reverse1 = HashMap::new();
        reverse1.insert(rev_pred.clone(), None);
        let hash_with_reverse = compute_level_hash(&NestedSelectSpec::Wildcard {
            refinements: HashMap::new(),
            reverse: reverse1,
        });
        assert_ne!(hash_no_reverse, hash_with_reverse);

        let mut reverse2 = HashMap::new();
        reverse2.insert(rev_pred, Some(Box::new(wildcard())));
        let hash_nested = compute_level_hash(&NestedSelectSpec::Wildcard {
            refinements: HashMap::new(),
            reverse: reverse2,
        });
        assert_ne!(hash_with_reverse, hash_nested);
    }
}
