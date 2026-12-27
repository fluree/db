//! Which subjects of a block a source has to be asked about, and which come
//! with the answers about others.
//!
//! In `?payee ex:method ?m . ?m ex:limit ?l`, the answer about a payee holds its
//! payment methods. So `?m` is *reached*: nothing outside has to bind it. That
//! is right only if every node `?m` can be is described where it is reached.
//! Otherwise the block would miss what another request says of it, and `?m` is
//! an input like `?payee`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use fluree_db_core::LedgerSnapshot;
use fluree_db_r2rml::mapping::{EdgeTo, IriForm, NodeKind};

use super::{iri_of, kind_of, Ask, Asked};
use crate::error::{QueryError, Result};
use crate::ir::triple::Term;
use crate::ir::Pattern;

/// A predicate read; `None` for any.
type Predicate = Option<Arc<str>>;

/// A triple of a block that reads a predicate of a subject.
struct Read {
    subject: Asked,
    predicate: Predicate,
    /// The edges that hold on every solution this triple is matched on.
    edges: Vec<usize>,
}

/// A triple whose object can be a subject of another.
struct Edge {
    from: Asked,
    predicate: Predicate,
    to: Asked,
}

/// What the triples of a block read, nested groups included.
#[derive(Default)]
pub(super) struct Reads {
    reads: Vec<Read>,
    edges: Vec<Edge>,
}

/// Why a subject that an edge in the block leads to is not reached by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Advice {
    /// The edge is in an `OPTIONAL`, say, and the read is not in it.
    OneGroup,
    /// It can lead to a node that another request describes.
    SecondBlock,
}

/// What a source is asked for a block.
#[derive(Debug, Default)]
pub(super) struct Asking {
    pub asks: Vec<Ask>,
    /// Whether a node that is read can be in the answers about several subjects,
    /// which may not agree on it.
    pub apart: bool,
}

impl Reads {
    pub(super) fn of(patterns: &[Pattern], snapshot: &LedgerSnapshot) -> Result<Self> {
        let mut reads = Self::default();
        reads.group(patterns, &[], snapshot)?;
        Ok(reads)
    }

    /// Read `patterns`, a group on whose solutions the edges `around` hold.
    fn group(
        &mut self,
        patterns: &[Pattern],
        around: &[usize],
        snapshot: &LedgerSnapshot,
    ) -> Result<()> {
        let mut within = around.to_vec();
        // How many edges hold once the patterns up to each have matched.
        let mut upto = Vec::with_capacity(patterns.len());
        let mut own = Vec::new();
        for pattern in patterns {
            upto.push(within.len());
            let Pattern::Triple(tp) = pattern else {
                continue;
            };
            let subject = match tp.s.as_var() {
                Some(var) => Some(Asked::Var(var)),
                None => iri_of(&tp.s, snapshot).map(Asked::Iri),
            };
            let predicate = match tp.p.as_var() {
                Some(_) => Some(None),
                None => iri_of(&tp.p, snapshot).map(Some),
            };
            // A term this ledger cannot name is one no mapping holds.
            let (Some(subject), Some(predicate)) = (subject, predicate) else {
                continue;
            };
            let object = match &tp.o {
                Term::Var(var) => Some(Asked::Var(*var)),
                Term::Sid(sid) => snapshot.decode_sid(sid).map(|iri| Asked::Iri(iri.into())),
                Term::Iri(iri) => Some(Asked::Iri(Arc::clone(iri))),
                Term::Value(_) => None,
            };
            if let Some(to) = object {
                within.push(self.edges.len());
                self.edges.push(Edge {
                    from: subject.clone(),
                    predicate: predicate.clone(),
                    to,
                });
            }
            own.push((subject, predicate));
        }
        self.reads
            .extend(own.into_iter().map(|(subject, predicate)| Read {
                subject,
                predicate,
                edges: within.clone(),
            }));
        for (pattern, upto) in patterns.iter().zip(upto) {
            match pattern {
                Pattern::Triple(_) | Pattern::Values { .. } => {}
                Pattern::Filter(expr) | Pattern::Bind { expr, .. } => {
                    let mut result = Ok(());
                    expr.for_each_embedded_patterns(&mut |inner| {
                        if result.is_ok() {
                            result = self.group(inner, &within, snapshot);
                        }
                    });
                    result?;
                }
                // Matched against what comes before it alone.
                Pattern::Optional(inner) | Pattern::Minus(inner) => {
                    self.group(inner, &within[..upto], snapshot)?;
                }
                Pattern::Exists(inner) | Pattern::NotExists(inner) => {
                    self.group(inner, &within, snapshot)?;
                }
                Pattern::Union(branches) => {
                    for branch in branches {
                        self.group(branch, &within, snapshot)?;
                    }
                }
                other => {
                    return Err(QueryError::r2rml_unsupported_pattern(format!(
                        "{} cannot be used inside a GRAPH block over a source that answers only \
                         by lookup",
                        kind_of(other)
                    )))
                }
            }
        }
        Ok(())
    }

    /// What to ask a source whose answers hold nodes of `kinds`.
    pub(super) fn asking(&self, graph_source_id: &str, kinds: &[NodeKind]) -> Result<Asking> {
        let mut subjects: BTreeMap<&Asked, Vec<&Read>> = BTreeMap::new();
        for read in &self.reads {
            // Of what the source does not map there is nothing to ask.
            if supplying(kinds, &read.predicate).next().is_some() {
                subjects.entry(&read.subject).or_default().push(read);
            }
        }
        // A subject is reached from one that is asked about or reached itself, so
        // that two that lead to each other do not both count.
        let mut settled: BTreeSet<&Asked> = BTreeSet::new();
        let mut reached: BTreeSet<&Asked> = BTreeSet::new();
        let mut open: Vec<&Asked> = Vec::new();
        for (subject, reads) in &subjects {
            match reads.iter().all(|read| self.is_led_to(read, kinds, None)) {
                true => open.push(subject),
                false => _ = settled.insert(subject),
            }
        }
        while !open.is_empty() {
            let (now, later): (Vec<&Asked>, Vec<&Asked>) = open.iter().partition(|subject| {
                let mut reads = subjects[**subject].iter();
                reads.all(|read| self.is_led_to(read, kinds, Some(&settled)))
            });
            if now.is_empty() {
                // They lead to each other alone: one has to be asked about.
                settled.insert(open.remove(0));
                continue;
            }
            settled.extend(&now);
            reached.extend(now);
            open = later;
        }

        let nested: Vec<Arc<str>> = predicates_of(
            reached.iter().flat_map(|subject| &subjects[*subject]),
            kinds,
            |_| true,
        );
        let mut asking = Asking {
            apart: is_shared(reached.iter().flat_map(|s| &subjects[*s]).copied(), kinds),
            asks: Vec::new(),
        };
        for (subject, reads) in &subjects {
            if reached.contains(subject) {
                continue;
            }
            // All of them, though a kind that cannot be asked about supplies some:
            // a subject of that kind is an error, and not one with nothing to say.
            let predicates = predicates_of(reads, kinds, |_| true);
            let advice = self.advice(subject, reads, kinds);
            if predicates_of(reads, kinds, |kind| kind.askable).is_empty() {
                return Err(only_within(graph_source_id, reads, kinds, advice));
            }
            asking.asks.push(Ask {
                subject: (*subject).clone(),
                predicates,
                nested: nested.clone(),
                advice,
            });
        }
        Ok(asking)
    }

    /// What to ask about `subject` alone, a node of the kind at `at`, if the answer
    /// holds every other node that is read, and gives it what is read of it. What other
    /// requests say of those nodes is not looked at. All that is read is one group.
    pub(super) fn held_by(&self, subject: &Asked, at: usize, kinds: &[NodeKind]) -> Option<Asking> {
        // The kinds that each node can be of, in the answer.
        let mut places: BTreeMap<&Asked, BTreeSet<usize>> = BTreeMap::new();
        let mut open = vec![(subject, at)];
        while let Some((node, place)) = open.pop() {
            if !places.entry(node).or_default().insert(place) {
                continue;
            }
            for edge in self.edges.iter().filter(|edge| edge.from == *node) {
                let to = kinds[place].edges.iter().filter(|(p, _)| edge.is_by(p));
                open.extend(to.flat_map(|(_, to)| to.within().iter().map(|to| (&edge.to, *to))));
            }
        }
        let is_given = |read: &Read| {
            let mut given = supplying(kinds, &read.predicate).map(|(place, _)| place);
            let places = places.get(&read.subject);
            places.is_some_and(|places| given.any(|place| places.contains(&place)))
        };
        if !self.reads.iter().all(is_given) {
            return None;
        }
        let (own, inside): (Vec<&Read>, Vec<&Read>) =
            self.reads.iter().partition(|read| read.subject == *subject);
        Some(Asking {
            apart: is_shared(inside.iter().copied(), kinds),
            asks: vec![Ask {
                subject: subject.clone(),
                predicates: predicates_of(&own, kinds, |_| true),
                nested: predicates_of(&inside, kinds, |_| true),
                advice: None,
            }],
        })
    }

    /// Whether an edge that holds where `read` is matched leads to its subject,
    /// and to nothing whose predicate another node would supply. With `from`,
    /// only an edge from one of those counts.
    fn is_led_to(&self, read: &Read, kinds: &[NodeKind], from: Option<&BTreeSet<&Asked>>) -> bool {
        read.edges
            .iter()
            .map(|&edge| &self.edges[edge])
            .any(|edge| {
                edge.to == read.subject
                    && from.is_none_or(|from| from.contains(&edge.from))
                    && covers(edge, &read.predicate, kinds)
            })
    }

    fn advice(&self, subject: &Asked, reads: &[&Read], kinds: &[NodeKind]) -> Option<Advice> {
        let mut leading = self
            .edges
            .iter()
            .filter(|edge| edge.to == *subject)
            .peekable();
        leading.peek()?;
        let covering = leading.any(|edge| reads.iter().all(|r| covers(edge, &r.predicate, kinds)));
        Some(match covering {
            true => Advice::OneGroup,
            false => Advice::SecondBlock,
        })
    }
}

impl Edge {
    fn is_by(&self, predicate: &str) -> bool {
        self.predicate.as_ref().is_none_or(|p| **p == *predicate)
    }
}

/// Whether a node that one of `reads` is of can be in the answers about several
/// subjects.
fn is_shared<'r>(mut reads: impl Iterator<Item = &'r Read>, kinds: &[NodeKind]) -> bool {
    reads.any(|read| supplying(kinds, &read.predicate).any(|(_, kind)| !kind.askable))
}

/// The kinds that can have a triple of `predicate`, with their places.
fn supplying<'k>(
    kinds: &'k [NodeKind],
    predicate: &'k Predicate,
) -> impl Iterator<Item = (usize, &'k NodeKind)> {
    kinds.iter().enumerate().filter(move |(_, kind)| {
        predicate
            .as_ref()
            .is_none_or(|predicate| kind.predicates.iter().any(|p| **p == **predicate))
    })
}

/// Whether each node that `edge` leads to has all its triples of `predicate` in
/// the answer that holds the edge.
fn covers(edge: &Edge, predicate: &Predicate, kinds: &[NodeKind]) -> bool {
    let targets = kinds
        .iter()
        .flat_map(|kind| kind.edges.iter().filter(|(p, _)| edge.is_by(p)));
    targets.into_iter().all(|(_, to)| {
        let iri: &IriForm = match to {
            EdgeTo::Node { place, .. } => &kinds[*place].iri,
            EdgeTo::Reference { iri, .. } => iri,
        };
        supplying(kinds, predicate)
            .all(|(place, kind)| to.within().contains(&place) || !iri.may_equal(&kind.iri))
    })
}

/// The predicates that `reads` read and that a kind which `counts` supplies.
fn predicates_of<'r>(
    reads: impl IntoIterator<Item = &'r &'r Read>,
    kinds: &[NodeKind],
    counts: impl Fn(&NodeKind) -> bool,
) -> Vec<Arc<str>> {
    let mut predicates: BTreeSet<Arc<str>> = BTreeSet::new();
    for read in reads {
        for (_, kind) in supplying(kinds, &read.predicate).filter(|(_, kind)| counts(kind)) {
            match &read.predicate {
                Some(predicate) => _ = predicates.insert(Arc::clone(predicate)),
                None => predicates.extend(kind.predicates.iter().map(|p| Arc::from(p.as_str()))),
            }
        }
    }
    predicates.into_iter().collect()
}

/// A refusal of a read that no request can answer.
fn only_within(
    graph_source_id: &str,
    reads: &[&Read],
    kinds: &[NodeKind],
    advice: Option<Advice>,
) -> QueryError {
    let read = predicates_of(reads, kinds, |_| true);
    let read: Vec<String> = read.iter().map(|p| format!("<{p}>")).collect();
    let how = match advice {
        Some(Advice::OneGroup) => {
            "Read both in one group: an OPTIONAL of its own does not see that they belong together"
        }
        _ => "Lead to it from that one in the same GRAPH block",
    };
    QueryError::InvalidQuery(format!(
        "graph source '{graph_source_id}' gives {} only of a node inside its answer about another. \
         {how}",
        read.join(", ")
    ))
}
