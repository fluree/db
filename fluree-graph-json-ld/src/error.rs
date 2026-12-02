use serde_json::Value as JsonValue;
use thiserror::Error;

#[derive(Error, Debug, Clone)]
pub enum JsonLdError {
    #[error("Invalid context: {message}")]
    InvalidContext { message: String },

    #[error("Invalid IRI: {iri}")]
    InvalidIri { iri: String },

    #[error("invalid language tag {tag:?}")]
    InvalidLanguageTag { tag: String },

    #[error(
        "{value:?} has the form of a JSON-LD keyword, so it names no node; write it as an IRI"
    )]
    KeywordAsNodeReference { value: String },

    #[error(
        "Unmapped JSON-LD term '{term}': define it in @context, set @vocab, or use an absolute IRI"
    )]
    UnmappedTerm { term: String },

    #[error(
        "JSON-LD term '{term}' maps to '{iri}', which is unmapped: define '{iri}' in @context, \
         set @vocab, or use an absolute IRI"
    )]
    UnmappedTermIri { term: String, iri: String },

    #[error("Invalid IRI mapping for term '{term}'")]
    InvalidIriMapping { term: String, context: JsonValue },

    #[error("@language cannot be used for values with a specified @type")]
    LanguageWithType,

    #[error("Sequential values within sequential values not allowed at index: {idx:?}")]
    NestedSequence { idx: Vec<JsonValue> },

    #[error(
        "JSON-LD nesting exceeds the maximum depth of {}",
        crate::expand::MAX_EXPAND_DEPTH
    )]
    NestingTooDeep,

    #[error("Unexpected error: {message}")]
    Unexpected { message: String },

    #[error("invalid @graph value: {reason}")]
    InvalidGraphValue { reason: &'static str },

    #[error("invalid {keyword} value: {reason}")]
    InvalidKeywordValue {
        keyword: &'static str,
        reason: &'static str,
    },

    #[error("invalid @value at {at}: {reason}")]
    InvalidValueObject {
        /// Where the value object is: the keys, as written, and array
        /// indexes from the document's root, as a JSON array.
        at: String,
        reason: &'static str,
    },

    #[error(
        "Unresolved compact IRI '{value}': prefix '{prefix}' is not defined in @context. \
             If this is intended as an absolute IRI, use a full form (e.g. http://...) \
             or add the prefix to @context."
    )]
    UnresolvedCompactIri { value: String, prefix: String },

    #[error(
        "Unresolved compact IRI '{value}': '{prefix}' is defined in @context but is not a \
             prefix. Add \"@prefix\": true to its definition, or end its IRI with '/' or '#'."
    )]
    NotAPrefix { value: String, prefix: String },
}

pub type Result<T> = std::result::Result<T, JsonLdError>;
