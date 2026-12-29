//! What a request body is written in, read once from its `Content-Type`.
//!
//! Every route asks this one classifier, so a media type cannot route one way
//! on the transact endpoints and another on the query or Graph Store ones.
//! Matching is on the media type alone (the part before any `;`), ASCII
//! case-insensitive, and allocates nothing: it runs on every request.

use fluree_db_api::{RdfInput, RdfSyntax};

/// An RDF text syntax a write body may be written in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RdfBody {
    /// Turtle (`text/turtle`, `application/x-turtle`) or N-Triples
    /// (`application/n-triples`), which the Turtle parser reads as a subset.
    Turtle,
    /// TriG (`application/trig`, `application/x-trig`).
    Trig,
    /// RDF/XML (`application/rdf+xml`).
    RdfXml,
}

impl RdfBody {
    /// The format name request spans and logs carry.
    pub fn label(self) -> &'static str {
        match self {
            RdfBody::Turtle => "turtle",
            RdfBody::Trig => "trig",
            RdfBody::RdfXml => "rdfxml",
        }
    }

    /// `text` as the API reads it. Turtle and TriG share a parser, which
    /// tells them apart by the text.
    pub fn input(self, text: &str) -> RdfInput<'_> {
        let syntax = match self {
            RdfBody::Turtle | RdfBody::Trig => RdfSyntax::Turtle,
            RdfBody::RdfXml => RdfSyntax::RdfXml,
        };
        RdfInput::new(text, syntax)
    }
}

/// The syntax a request's `Content-Type` declares.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodySyntax {
    /// `application/json` or `application/ld+json`.
    JsonLd,
    /// `application/sparql-query`.
    SparqlQuery,
    /// `application/sparql-update`.
    SparqlUpdate,
    /// `application/cypher` or `application/opencypher`.
    Cypher,
    /// RDF text.
    Rdf(RdfBody),
    /// `application/jwt`: a signed request.
    Jwt,
    /// `application/x-www-form-urlencoded` (the SPARQL Protocol's form
    /// transport).
    Form,
    /// No `Content-Type`, or one not listed above. The query and transact
    /// routes read such a body as JSON, as they always have; the Graph Store
    /// refuses it.
    Unrecognized,
}

impl BodySyntax {
    /// Classify a `Content-Type` header value.
    pub fn from_content_type(content_type: Option<&str>) -> Self {
        let Some(content_type) = content_type else {
            return BodySyntax::Unrecognized;
        };
        let media = content_type.split(';').next().unwrap_or("").trim();
        let is = |m: &str| media.eq_ignore_ascii_case(m);
        if is("application/json") || is("application/ld+json") {
            BodySyntax::JsonLd
        } else if is("application/sparql-query") {
            BodySyntax::SparqlQuery
        } else if is("application/sparql-update") {
            BodySyntax::SparqlUpdate
        } else if is("application/cypher") || is("application/opencypher") {
            BodySyntax::Cypher
        } else if is("text/turtle") || is("application/x-turtle") || is("application/n-triples") {
            BodySyntax::Rdf(RdfBody::Turtle)
        } else if is("application/trig") || is("application/x-trig") {
            BodySyntax::Rdf(RdfBody::Trig)
        } else if is("application/rdf+xml") {
            BodySyntax::Rdf(RdfBody::RdfXml)
        } else if is("application/jwt") {
            BodySyntax::Jwt
        } else if is("application/x-www-form-urlencoded") {
            BodySyntax::Form
        } else {
            BodySyntax::Unrecognized
        }
    }

    /// The RDF syntax, for an RDF body.
    pub fn rdf(self) -> Option<RdfBody> {
        match self {
            BodySyntax::Rdf(rdf) => Some(rdf),
            _ => None,
        }
    }

    /// Whether the body is SPARQL text, a query or an update.
    pub fn is_sparql(self) -> bool {
        matches!(self, BodySyntax::SparqlQuery | BodySyntax::SparqlUpdate)
    }
}

#[cfg(test)]
mod tests {
    use super::{BodySyntax, RdfBody};

    fn of(ct: &str) -> BodySyntax {
        BodySyntax::from_content_type(Some(ct))
    }

    #[test]
    fn media_types_match_without_case_or_parameters() {
        assert_eq!(of("text/turtle"), BodySyntax::Rdf(RdfBody::Turtle));
        assert_eq!(
            of("Text/Turtle; charset=utf-8"),
            BodySyntax::Rdf(RdfBody::Turtle)
        );
        assert_eq!(of("application/x-turtle"), BodySyntax::Rdf(RdfBody::Turtle));
        assert_eq!(
            of("application/n-triples; charset=utf-8"),
            BodySyntax::Rdf(RdfBody::Turtle)
        );
        assert_eq!(of("APPLICATION/TRIG"), BodySyntax::Rdf(RdfBody::Trig));
        assert_eq!(of("application/x-trig"), BodySyntax::Rdf(RdfBody::Trig));
        assert_eq!(
            of("application/rdf+xml;charset=UTF-8"),
            BodySyntax::Rdf(RdfBody::RdfXml)
        );
        assert_eq!(of("application/sparql-query"), BodySyntax::SparqlQuery);
        assert_eq!(
            of("application/sparql-update; charset=utf-8"),
            BodySyntax::SparqlUpdate
        );
        assert_eq!(of("Application/OpenCypher"), BodySyntax::Cypher);
        assert_eq!(of("application/cypher"), BodySyntax::Cypher);
        assert_eq!(of("application/ld+json"), BodySyntax::JsonLd);
        assert_eq!(of("application/json; charset=utf-8"), BodySyntax::JsonLd);
        assert_eq!(of("application/jwt"), BodySyntax::Jwt);
        assert_eq!(of("application/x-www-form-urlencoded"), BodySyntax::Form);
    }

    #[test]
    fn anything_else_is_unrecognized() {
        assert_eq!(
            BodySyntax::from_content_type(None),
            BodySyntax::Unrecognized
        );
        assert_eq!(of(""), BodySyntax::Unrecognized);
        assert_eq!(of("text/plain"), BodySyntax::Unrecognized);
        assert_eq!(of("application/xml"), BodySyntax::Unrecognized);
        // A media type is matched whole, not as a substring.
        assert_eq!(of("application/sparql-query-x"), BodySyntax::Unrecognized);
    }
}
