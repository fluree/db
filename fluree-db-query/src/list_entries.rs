//! The list entries a CONSTRUCT writes.
//!
//! A query reads a list's members as values of the property holding it, with
//! no position. A CONSTRUCT template triple that restates a triple of its
//! WHERE ([`ConstructTemplate::mark_list_entries`]) writes the triples the
//! WHERE read, so where those are entries of a list, it writes that list.
//! [`ListEntriesOperator`], above the whole plan, binds for each solution the
//! places of the entries of the owner's lists that hold the triple's object,
//! and whether the owner also holds the object beside them. A value names
//! every entry holding it, as a delete naming it does. A triple
//! on a predicate that holds no list costs a row nothing beyond a look at
//! its predicate, and a template whose every such triple has one is not
//! wrapped at all.
//!
//! A place is bound as an integer holding its packed bits
//! ([`fluree_db_core::list_index::pack`]). A list is read from the query's
//! default graph. An owner holding lists in more than one of its graphs, like
//! every owner over a dataset spanning ledgers, binds nothing, and its
//! triples are written as values.

use crate::binary_scan::BinaryScanOperator;
use crate::binding::{Batch, Binding};
use crate::context::{ExecutionContext, PathGraph};
use crate::error::Result;
use crate::ir::{ConstructTemplate, ListEntryVars, Ref, TriplePattern};
use crate::list_view::{is_member, member_binding, ListView};
use crate::operator::{BoxedOperator, Operator};
use crate::var_registry::VarId;
use async_trait::async_trait;
use fluree_db_binary_index::TermView;
use fluree_db_core::list_index::{self, Leaf};
use fluree_db_core::range::range_with_overlay_tracked;
use fluree_db_core::{Flake, FlakeValue, IndexType, RangeMatch, RangeOptions, RangeTest, Sid};
use fluree_vocab::namespaces::XSD;
use fluree_vocab::xsd_names;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Binds the list entries of each template triple that restates a triple of
/// the WHERE (see the [module docs](self)).
pub struct ListEntriesOperator {
    child: BoxedOperator,
    /// The template triples that restate a triple of the WHERE, with the
    /// variables their list entries are bound to.
    marked: Vec<(TriplePattern, ListEntryVars)>,
    view: Arc<ListView>,
    schema: Arc<[VarId]>,
    /// Each owner's lists as this request read them; `None` for an owner with
    /// no list, or lists in several graphs.
    held: HashMap<(Sid, Sid), Option<Arc<Held>>>,
    /// The owners and values whose entries a solution has been bound to:
    /// later solutions naming them are bound to none.
    bound: HashSet<(Sid, Sid, Binding)>,
}

/// An owner's lists, and the values it holds beside them.
struct Held {
    /// The packed places of the entries holding each value, in order, each
    /// with its path when it is a nested list's: the position of the first
    /// leaf of each list it sits in below the top level.
    entries: HashMap<Binding, Vec<(u64, Vec<u32>)>>,
    beside: HashSet<Binding>,
}

impl ListEntriesOperator {
    /// `child` with the list entries of `template`'s marked triples bound,
    /// or `child` itself when none of them can match a list: each has a
    /// constant predicate holding none (`encode` names an IRI predicate).
    pub fn over(
        child: BoxedOperator,
        template: &ConstructTemplate,
        view: Arc<ListView>,
        encode: &dyn Fn(&str) -> Option<Sid>,
    ) -> BoxedOperator {
        let marked: Vec<_> = (0..template.patterns().len())
            .filter_map(|k| Some((template.patterns()[k].clone(), template.list_entries(k)?)))
            .filter(|(t, _)| match &t.p {
                Ref::Var(_) => true,
                Ref::Sid(p) => view.may_hold_lists(p),
                Ref::Iri(iri) => encode(iri).is_some_and(|p| view.may_hold_lists(&p)),
            })
            .collect();
        if marked.is_empty() {
            return child;
        }
        let mut schema = child.schema().to_vec();
        schema.extend(
            marked
                .iter()
                .flat_map(|(_, vars)| [vars.positions, vars.beside]),
        );
        Box::new(Self {
            child,
            marked,
            view,
            schema: schema.into(),
            held: HashMap::new(),
            bound: HashSet::new(),
        })
    }

    /// `batch` with the list entries of each marked template triple bound.
    async fn bind(&mut self, ctx: &ExecutionContext<'_>, batch: Batch) -> Result<Batch> {
        let len = batch.len();
        let mut added: Vec<Vec<Binding>> = Vec::new();
        let graphs = if ctx.is_multi_ledger() {
            None
        } else {
            Some(ctx.path_graphs()?)
        };
        // One decoder for the batch: the scope's terms, which read no graph's
        // index, so a default graph of several graphs decodes too.
        let terms = ctx.term_view();
        for k in 0..self.marked.len() {
            let t = self.marked[k].0.clone();
            let mut positions = Vec::with_capacity(len);
            let mut beside = Vec::with_capacity(len);
            // A predicate bound to an index id is checked on the id alone.
            let ids = t.p.as_var().and_then(|v| batch.column(v));
            for row in 0..len {
                let found = match &graphs {
                    Some(graphs) => {
                        let named = match ids.map(|ids| &ids[row]) {
                            Some(Binding::EncodedPid { p_id })
                                if !self.view.may_hold_lists_id(*p_id) =>
                            {
                                None
                            }
                            _ => self.named(ctx, terms.as_ref(), &batch, row, &t)?,
                        };
                        match named {
                            Some(named) => self.entries(ctx, graphs, named).await?,
                            None => None,
                        }
                    }
                    None => None,
                };
                match found {
                    Some((at, also)) => {
                        positions.push(Binding::List(at));
                        beside.push(if also { yes() } else { Binding::Unbound });
                    }
                    None => {
                        positions.push(Binding::Unbound);
                        beside.push(Binding::Unbound);
                    }
                }
            }
            added.push(positions);
            added.push(beside);
        }
        let (_, mut columns, _) = batch.into_parts();
        columns.extend(added);
        Ok(Batch::from_parts(Arc::clone(&self.schema), columns, len)?)
    }

    /// The owner and value row `row` names in `t`, when its predicate may
    /// hold lists. Checked before any read, so a row on any other predicate
    /// costs a look at its predicate.
    fn named(
        &self,
        ctx: &ExecutionContext<'_>,
        terms: Option<&TermView>,
        batch: &Batch,
        row: usize,
        t: &TriplePattern,
    ) -> Result<Option<(Sid, Sid, Binding)>> {
        let Some(p) = node(ctx, terms, batch, row, &t.p)? else {
            return Ok(None);
        };
        if !self.view.may_hold_lists(&p) {
            return Ok(None);
        }
        let Some(o) = t.o.as_var().and_then(|v| batch.get(row, v)) else {
            return Ok(None);
        };
        let Some(s) = node(ctx, terms, batch, row, &t.s)? else {
            return Ok(None);
        };
        Ok(Some((s, p, decoded(terms, o)?)))
    }

    /// The places of the entries of `s`'s lists on `p` holding `o`, none
    /// when an earlier solution named them, and whether the owner holds it
    /// beside them; `None` when no entry does.
    async fn entries(
        &mut self,
        ctx: &ExecutionContext<'_>,
        graphs: &[PathGraph<'_>],
        (s, p, o): (Sid, Sid, Binding),
    ) -> Result<Option<(Vec<Binding>, bool)>> {
        let held = match self.held.get(&(s.clone(), p.clone())) {
            Some(held) => held.clone(),
            None => {
                let held = read_held(ctx, graphs, &s, &p).await?.map(Arc::new);
                self.held.insert((s.clone(), p.clone()), held.clone());
                held
            }
        };
        let Some(held) = held else {
            return Ok(None);
        };
        let Some(at) = held.entries.get(&o) else {
            return Ok(None);
        };
        let beside = held.beside.contains(&o);
        if !self.bound.insert((s, p, o)) {
            return Ok(Some((Vec::new(), beside)));
        }
        let long = |v: u64| Binding::lit(FlakeValue::Long(v as i64), Sid::xsd_integer());
        let at = at
            .iter()
            .map(|(place, path)| match path.is_empty() {
                true => long(*place),
                false => Binding::List(
                    std::iter::once(long(*place))
                        .chain(path.iter().map(|&start| long(u64::from(start))))
                        .collect(),
                ),
            })
            .collect();
        Ok(Some((at, beside)))
    }
}

fn yes() -> Binding {
    Binding::lit(FlakeValue::Boolean(true), Sid::new(XSD, xsd_names::BOOLEAN))
}

/// `b` decoded through the scope's terms; an encoded binding they cannot
/// decode is refused rather than compared as encoded.
fn decoded(terms: Option<&TermView>, b: &Binding) -> Result<Binding> {
    Ok(crate::group_aggregate::materialize_encoded(b, terms)?)
}

/// The node at `r` in row `row`.
fn node(
    ctx: &ExecutionContext<'_>,
    terms: Option<&TermView>,
    batch: &Batch,
    row: usize,
    r: &Ref,
) -> Result<Option<Sid>> {
    let bound = match r {
        Ref::Var(v) => match batch.get(row, *v) {
            Some(b) => decoded(terms, b)?,
            None => return Ok(None),
        },
        Ref::Sid(sid) => return Ok(Some(sid.clone())),
        Ref::Iri(iri) => return Ok(ctx.active_snapshot.encode_iri(iri)),
    };
    Ok(match bound {
        Binding::Sid { sid, .. } => Some(sid),
        Binding::IriMatch { iri, .. } | Binding::Iri(iri) => ctx.active_snapshot.encode_iri(&iri),
        _ => None,
    })
}

/// The lists `s` holds under `p` in `graphs`, read under each graph's view
/// policy, with the values held beside them; `None` when no graph, or more
/// than one, holds a list there.
async fn read_held(
    ctx: &ExecutionContext<'_>,
    graphs: &[PathGraph<'_>],
    s: &Sid,
    p: &Sid,
) -> Result<Option<Held>> {
    let mut entries: HashMap<Binding, Vec<(u64, Vec<u32>)>> = HashMap::new();
    let mut beside = HashSet::new();
    let mut lists = 0;
    for graph in graphs {
        let flakes = range_with_overlay_tracked(
            graph.snapshot,
            graph.g_id,
            graph.overlay,
            IndexType::Spot,
            RangeTest::Eq,
            RangeMatch::new()
                .with_subject(s.clone())
                .with_predicate(p.clone()),
            RangeOptions::new().with_to_t(graph.to_t),
            Some(&ctx.tracker),
        )
        .await?;
        let flakes: Vec<_> = flakes.into_iter().filter(|f| f.op).collect();
        ctx.tracker.consume_fuel(
            flakes.len() as u64 * fluree_db_core::tracking::schedule::PER_ROW_MICRO_FUEL,
        )?;
        // Paths from every leaf of each nested list, those the policy hides
        // included, so a hidden leaf reads as deleted.
        let paths = tree_paths(&flakes);
        let flakes = BinaryScanOperator::filter_flakes_by_enforcer(
            ctx,
            graph.policy_enforcer.as_ref(),
            graph.snapshot,
            graph.overlay,
            graph.to_t,
            graph.g_id,
            flakes,
        )
        .await?;
        let (members, values): (Vec<_>, Vec<_>) = flakes.into_iter().partition(is_member);
        if !members.is_empty() {
            lists += 1;
            for member in &members {
                if let Some(m) = member.m.as_ref() {
                    let path = m
                        .place()
                        .and_then(|place| paths.get(&place))
                        .cloned()
                        .unwrap_or_default();
                    entries
                        .entry(member_binding(member))
                        .or_default()
                        .push((m.packed_place(), path));
                }
            }
        }
        beside.extend(values.iter().map(member_binding));
    }
    if lists != 1 {
        return Ok(None);
    }
    for at in entries.values_mut() {
        at.sort_unstable();
    }
    Ok(Some(Held { entries, beside }))
}

/// Each nested list leaf's path among `flakes`, by place: the position of the
/// first leaf of each list it sits in below its tree's top level. Two leaves
/// are in one inner list where their paths agree.
fn tree_paths(flakes: &[Flake]) -> HashMap<(u32, i32), Vec<u32>> {
    let mut trees: HashMap<u32, Vec<i32>> = HashMap::new();
    for (list, i) in flakes.iter().filter_map(|f| f.m.as_ref()?.place()) {
        if list_index::is_nested(list) {
            trees.entry(list).or_default().push(i);
        }
    }
    let mut out = HashMap::new();
    for (list, mut positions) in trees {
        positions.sort_unstable();
        let mut stack: Vec<u32> = Vec::new();
        for i in positions {
            let leaf = Leaf::of(list, i);
            stack.truncate(usize::from(leaf.shared()).min(stack.len()));
            while stack.len() < usize::from(leaf.depth) {
                stack.push(leaf.pos);
            }
            out.insert((list, i), stack.clone());
        }
    }
    out
}

#[async_trait]
impl Operator for ListEntriesOperator {
    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        vec![crate::plan_node::PlanChild::child(self.child.as_ref())]
    }
    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        vec![&mut self.child]
    }

    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        self.held.clear();
        self.bound.clear();
        self.child.open(ctx).await
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        match self.child.next_batch(ctx).await? {
            Some(batch) => Ok(Some(self.bind(ctx, batch).await?)),
            None => Ok(None),
        }
    }

    fn close(&mut self) {
        self.child.close();
        self.held.clear();
        self.bound.clear();
    }

    fn estimated_rows(&self) -> Option<usize> {
        self.child.estimated_rows()
    }
}
