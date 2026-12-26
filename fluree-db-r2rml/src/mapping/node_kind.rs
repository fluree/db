//! The kinds of node that a source's answers hold, where one answer can hold
//! nodes inside others: a payee, and its payment methods.
//!
//! A query reads such a source by asking about one node, and has to know which
//! nodes come with the answer. [`IriForm::may_equal`] says whether two kinds
//! could describe one node, in which case an answer about the first is not all
//! there is to know of it.

use std::collections::HashMap;

use super::template::{template_parts, TemplatePart};
use super::term_map::IriEscape;
use crate::materialize::{expand_template_as, TemplateReverser};

/// One kind of node, and where its properties lead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeKind {
    pub iri: IriForm,
    /// The classes it is given.
    pub classes: Vec<String>,
    /// The place of the kind it is nested in, however deep: the node an answer
    /// that holds it is about. Its own place, for that node.
    pub root: usize,
    /// The predicates it can have triples of, `rdf:type` included.
    pub predicates: Vec<String>,
    /// What its properties point at, by predicate. One whose value is a literal
    /// points at nothing.
    pub edges: Vec<(String, EdgeTo)>,
    /// Whether the source can be asked about a node of this kind by its IRI.
    /// If not, one is found only in an answer about the node it is in.
    pub askable: bool,
}

/// What a property points at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeTo {
    /// The kind at this place, in the same answer.
    Node(usize),
    /// A node by its IRI alone.
    Reference {
        iri: IriForm,
        /// The kinds, by place, that this answer says all there is of if the node
        /// is one of theirs.
        within: Vec<usize>,
    },
}

/// Which IRIs a map makes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IriForm {
    OneOf(Vec<String>),
    Template(String, IriEscape),
    /// One read whole from the source.
    Any,
}

impl IriForm {
    /// Whether both can make the same IRI. `true` where that is not known.
    pub fn may_equal(&self, other: &Self) -> bool {
        let shapes = |form: &Self, escape: Escapes| -> Option<Vec<Shape>> {
            match form {
                Self::Any => None,
                Self::OneOf(iris) => {
                    Some(iris.iter().map(|iri| Shape::of_iri(iri, escape)).collect())
                }
                Self::Template(template, _) => Some(vec![Shape::of_template(template, escape)?]),
            }
        };
        let escape = |form: &Self| match form {
            Self::Template(_, escape) => Some(*escape),
            Self::OneOf(_) | Self::Any => None,
        };
        let both = [escape(self), escape(other)];
        let (Some(ours), Some(theirs)) = (shapes(self, both), shapes(other, both)) else {
            return true;
        };
        ours.iter().any(|a| theirs.iter().any(|b| a.may_equal(b)))
    }
}

impl IriForm {
    /// The IRI of this form for the node that `inner`, whose form is `form`, is
    /// nested in. `None` unless that IRI holds every value this form is made of.
    pub fn around(&self, form: &Self, inner: &str) -> Option<String> {
        let values = match form {
            Self::Template(template, escape) => {
                let read = TemplateReverser::new(template, *escape)?.reverse(inner)?;
                read.iter()
                    .map(|(k, v)| (k.clone(), Some(v.clone())))
                    .collect()
            }
            Self::OneOf(iris) => iris.iter().any(|iri| iri == inner).then(HashMap::new)?,
            Self::Any => return None,
        };
        match self {
            Self::Template(template, escape) => expand_template_as(template, *escape, &values).ok(),
            Self::OneOf(iris) => match iris.as_slice() {
                [iri] => Some(iri.clone()),
                _ => None,
            },
            Self::Any => None,
        }
    }
}

/// An IRI cut at the characters that no value holds as written, such as `/`.
/// They come from a template's text alone, so two IRIs can be one only if they
/// are cut at the same characters, and are alike between them.
struct Shape {
    cuts: String,
    pieces: Vec<Piece>,
}

/// What is between two cuts: text, with the values of placeholders in it.
#[derive(Default)]
struct Piece {
    /// The text before the first placeholder, or all of it.
    start: String,
    /// The text after the last placeholder; `None` when there is none.
    end: Option<String>,
}

type Escapes = [Option<IriEscape>; 2];

impl Shape {
    fn of_iri(iri: &str, escapes: Escapes) -> Self {
        let mut shape = Self::new();
        shape.push_text(iri, escapes);
        shape
    }

    /// `None` for a template that is not valid.
    fn of_template(template: &str, escapes: Escapes) -> Option<Self> {
        let mut shape = Self::new();
        for part in template_parts(template) {
            match part.ok()? {
                TemplatePart::Literal(text) => shape.push_text(text, escapes),
                TemplatePart::Column(_) => shape.last().end = Some(String::new()),
            }
        }
        Some(shape)
    }

    fn new() -> Self {
        Self {
            cuts: String::new(),
            pieces: vec![Piece::default()],
        }
    }

    fn last(&mut self) -> &mut Piece {
        if self.pieces.is_empty() {
            self.pieces.push(Piece::default());
        }
        let last = self.pieces.len() - 1;
        &mut self.pieces[last]
    }

    fn push_text(&mut self, text: &str, escapes: Escapes) {
        for c in text.chars() {
            // In no value of either template.
            if escapes.iter().flatten().all(|escape| escape.separates(c)) {
                self.cuts.push(c);
                self.pieces.push(Piece::default());
                continue;
            }
            let piece = self.last();
            piece.end.as_mut().unwrap_or(&mut piece.start).push(c);
        }
    }

    fn may_equal(&self, other: &Self) -> bool {
        self.cuts == other.cuts
            && self
                .pieces
                .iter()
                .zip(&other.pieces)
                .all(|(a, b)| a.may_equal(b))
    }
}

impl Piece {
    fn may_equal(&self, other: &Self) -> bool {
        let fits = |text: &str, start: &str, end: &str| {
            text.len() >= start.len() + end.len() && text.starts_with(start) && text.ends_with(end)
        };
        match (&self.end, &other.end) {
            (None, None) => self.start == other.start,
            (None, Some(end)) => fits(&self.start, &other.start, end),
            (Some(end), None) => fits(&other.start, &self.start, end),
            (Some(a), Some(b)) => {
                (self.start.starts_with(&other.start) || other.start.starts_with(&self.start))
                    && (a.ends_with(b.as_str()) || b.ends_with(a.as_str()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn template(text: &str) -> IriForm {
        IriForm::Template(text.into(), IriEscape::Unicode)
    }

    fn iri(text: &str) -> IriForm {
        IriForm::OneOf(vec![text.into()])
    }

    #[test]
    fn templates_make_one_iri_only_if_they_are_cut_alike() {
        let payee = template("http://ex/payee/{id}");
        for (other, may) in [
            (template("http://ex/payee/{x}"), true),
            (template("http://ex/payee/{id}/method/{m}"), false),
            (template("http://ex/bank/{id}"), false),
            (template("http://ex/payee/p{id}"), true),
            (template("http://ex/{kind}/{id}"), true),
            (template("http://ex/payee/{id}#x"), false),
            // A value can hold `-`.
            (template("http://ex/payee/{a}-{b}"), true),
            (iri("http://ex/payee/1"), true),
            (iri("http://ex/payee/a%2Fb"), true),
            (iri("http://ex/payee/1/method/2"), false),
            (iri("http://ex/payees"), false),
            (
                IriForm::OneOf(vec!["urn:x".into(), "http://ex/payee/1".into()]),
                true,
            ),
            (IriForm::OneOf(vec![]), false),
            (IriForm::Any, true),
        ] {
            assert_eq!(payee.may_equal(&other), may, "{other:?}");
            assert_eq!(other.may_equal(&payee), may, "{other:?}");
        }
        let suffixed = |a: &str, b: &str| template(a).may_equal(&template(b));
        assert!(!suffixed("http://ex/{a}.xml", "http://ex/{b}.json"));
        assert!(suffixed("http://ex/{a}.x", "http://ex/{b}x"));
        assert!(!suffixed("http://ex/a{a}", "http://ex/b{b}"));
        assert!(iri("urn:a").may_equal(&iri("urn:a")));
        assert!(!iri("urn:a").may_equal(&iri("urn:b")));
        assert!(!template("http://ex/ab{a}b").may_equal(&iri("http://ex/ab")));
    }
}
