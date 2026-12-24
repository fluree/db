//! `@context`: the prefixes and terms a mapping abbreviates IRIs with.

use fluree_db_core::graph_registry::validate_absolute_graph_iri;

use crate::error::{HttpSourceError, Result};
use crate::json::Json;

#[derive(Debug, Clone, Default)]
pub(crate) struct Context {
    terms: Vec<(String, String)>,
}

pub(crate) fn is_absolute_iri(iri: &str) -> bool {
    validate_absolute_graph_iri(iri).is_ok()
}

impl Context {
    pub fn parse(json: &Json) -> Result<Self> {
        let Json::Object(members) = json else {
            return Err(HttpSourceError::mapping(
                "@context",
                format!("must be an object of prefixes, not {}", json.kind()),
            ));
        };
        let mut terms = Vec::with_capacity(members.len());
        for (term, iri) in members {
            let at = format!("@context > {term}");
            if term.starts_with('@')
                || !is_absolute_iri(&format!("term:{term}"))
                || term.contains(':')
            {
                return Err(HttpSourceError::mapping(
                    at,
                    "is not a prefix; a context here only gives names to IRIs",
                ));
            }
            if term == "urn" {
                return Err(HttpSourceError::mapping(
                    at,
                    "cannot be a prefix; `urn:` starts an IRI in full",
                ));
            }
            match iri.as_str() {
                Some(iri) if is_absolute_iri(iri) => terms.push((term.clone(), iri.to_owned())),
                _ => return Err(HttpSourceError::mapping(at, "must be an absolute IRI")),
            }
        }
        Ok(Self { terms })
    }

    fn get(&self, term: &str) -> Option<&str> {
        self.terms
            .iter()
            .find(|(name, _)| name == term)
            .map(|(_, iri)| iri.as_str())
    }

    /// The IRI a prefixed name, a term or an IRI in full stands for.
    pub fn expand(&self, name: &str, at: &str) -> Result<String> {
        let iri = match self.get(name) {
            Some(iri) => iri.to_owned(),
            None => self.expand_start(name, at)?,
        };
        if is_absolute_iri(&iri) {
            return Ok(iri);
        }
        Err(HttpSourceError::mapping(
            at,
            format!("`{name}` is not an IRI"),
        ))
    }

    /// [`Self::expand`] for the text an IRI template starts with.
    pub fn expand_start(&self, start: &str, at: &str) -> Result<String> {
        let refuse = |reason: String| Err(HttpSourceError::mapping(at, reason));
        let Some((prefix, rest)) = start.split_once(':') else {
            return refuse(format!(
                "`{start}` is not an IRI, a prefixed name or a term of the @context"
            ));
        };
        if rest.starts_with("//") || prefix == "urn" {
            return Ok(start.to_owned());
        }
        match self.get(prefix) {
            Some(iri) => Ok(format!("{iri}{rest}")),
            None => refuse(format!("the @context has no prefix `{prefix}`")),
        }
    }
}
