//! `subject`: which subjects a mapping may be asked about.

use crate::context::Context;
use crate::error::{HttpSourceError, Result};
use crate::json::Json;
use crate::literal::{is_language_tag, typed};
use crate::template::{is_per_call, Part, Template};

/// Who decides whether a subject may be looked up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubjectRule {
    /// Any IRI that fits the `@id` template: the API itself checks the caller.
    Any,
    /// Only a subject that matches this shape in the connection's ledger, as
    /// the caller sees it.
    Shape(Shape),
}

/// What must be true of a subject. Each way it matches is one set of inputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Shape {
    pub types: Vec<String>,
    /// By predicate IRI.
    pub properties: Vec<(String, ShapeValue)>,
}

impl Shape {
    /// A property for which it takes one value and no other, itself or in a node it
    /// leads to: what tells some members of a class from the rest.
    pub fn takes_one_value(&self) -> Option<&str> {
        self.properties.iter().find_map(|(predicate, value)| {
            let is = match value {
                ShapeValue::Input(_) => false,
                ShapeValue::Term(_) => true,
                ShapeValue::Shape(shape) => shape.takes_one_value().is_some(),
            };
            is.then_some(predicate.as_str())
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShapeValue {
    /// `"{name}"`: any value, which becomes the input `name`.
    Input(String),
    /// This value.
    Term(Term),
    /// A node that matches in turn.
    Shape(Shape),
}

/// An RDF term written out in a mapping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Term {
    Iri(String),
    Literal {
        value: String,
        datatype: Option<String>,
        language: Option<String>,
    },
}

/// The members of `json`, which must be an object.
pub(crate) fn members<'a>(json: &'a Json, at: &str) -> Result<&'a [(String, Json)]> {
    match json {
        Json::Object(members) => Ok(members),
        other => Err(HttpSourceError::mapping(
            at,
            format!("must be an object, not {}", other.kind()),
        )),
    }
}

/// Refuse a member that is none of `allowed`.
pub(crate) fn only(members: &[(String, Json)], allowed: &[&str], at: &str) -> Result<()> {
    match members.iter().find(|(k, _)| !allowed.contains(&k.as_str())) {
        Some((key, _)) => Err(HttpSourceError::mapping(
            at,
            format!(
                "`{key}` is not known here; there are {}",
                allowed.join(", ")
            ),
        )),
        None => Ok(()),
    }
}

pub(crate) fn string<'a>(json: &'a Json, at: &str) -> Result<&'a str> {
    json.as_str().ok_or_else(|| {
        HttpSourceError::mapping(at, format!("must be a string, not {}", json.kind()))
    })
}

/// `@type` as class IRIs: one name or a list of them.
pub(crate) fn classes(json: &Json, context: &Context, at: &str) -> Result<Vec<String>> {
    let names = match json {
        Json::Array(names) => names.as_slice(),
        one => std::slice::from_ref(one),
    };
    names
        .iter()
        .map(|name| context.expand(string(name, at)?, at))
        .collect()
}

impl Term {
    /// A term given as text, `{"@id": …}` or `{"@value": …}`.
    pub(crate) fn parse(json: &Json, context: &Context, at: &str) -> Result<Self> {
        if let Some(text) = json.as_str() {
            return Ok(Self::Literal {
                value: constant(text, at)?,
                datatype: None,
                language: None,
            });
        }
        let object = members(json, at)?;
        let iri = |name: &Json| {
            let name = constant(string(name, at)?, at)?;
            context.expand(&name, at).map(Self::Iri)
        };
        if let Some(id) = json.get("@id") {
            only(object, &["@id"], at)?;
            return iri(id);
        }
        only(object, &["@value", "@type", "@language"], at)?;
        let Some(value) = json.get("@value") else {
            return Err(HttpSourceError::mapping(at, "needs an @id or a @value"));
        };
        if is_iri_value(json, at)? {
            return iri(value);
        }
        let (datatype, language) = datatype_and_language(json, context, at)?;
        let mut value = constant(string(value, at)?, at)?;
        if let Some(datatype) = &datatype {
            value = typed(&value, datatype).ok_or_else(|| {
                HttpSourceError::mapping(at, format!("`{value}` is not a valid <{datatype}>"))
            })?;
        }
        Ok(Self::Literal {
            value,
            datatype,
            language,
        })
    }
}

/// Whether a value's `@type` is `@id`: `{"@value": x, "@type": "@id"}` is
/// another way to write `{"@id": x}`.
pub(crate) fn is_iri_value(json: &Json, at: &str) -> Result<bool> {
    let is_iri = json.get("@type").and_then(Json::as_str) == Some("@id");
    if is_iri && (json.get("@language").is_some() || json.get("@format").is_some()) {
        return Err(HttpSourceError::mapping(
            at,
            "an IRI has no @language or @format",
        ));
    }
    Ok(is_iri)
}

/// `@type` and `@language` of a value, of which there may be one.
pub(crate) fn datatype_and_language(
    json: &Json,
    context: &Context,
    at: &str,
) -> Result<(Option<String>, Option<String>)> {
    let datatype = match json.get("@type") {
        Some(name) => Some(context.expand(string(name, at)?, at)?),
        None => None,
    };
    let language = match json.get("@language") {
        Some(tag) => Some(string(tag, at)?.to_owned()),
        None => None,
    };
    let refuse = |reason: &str| Err(HttpSourceError::mapping(at, reason));
    if datatype.as_deref() == Some(fluree_vocab::rdf::LANG_STRING) {
        return refuse("a language-tagged value is given by @language, not by its @type");
    }
    if datatype.is_some() && language.is_some() {
        return refuse("a value has an @type or an @language, not both");
    }
    if language.as_deref().is_some_and(|tag| !is_language_tag(tag)) {
        return refuse("@language is not a language tag");
    }
    Ok((datatype, language))
}

/// Text with nothing to fill in.
fn constant(text: &str, at: &str) -> Result<String> {
    let is_path = crate::path::Path::is_path(text);
    let template = Template::parse(text).map_err(|reason| HttpSourceError::mapping(at, reason))?;
    match template.as_constant() {
        Some(text) if !is_path => Ok(text.to_owned()),
        _ => {
            let hint = if is_path {
                r"; write `\$` for text that starts with one"
            } else {
                ""
            };
            Err(HttpSourceError::mapping(
                at,
                format!("must be written out, and `{text}` is read from elsewhere{hint}"),
            ))
        }
    }
}

impl SubjectRule {
    pub(crate) fn parse(json: &Json, context: &Context) -> Result<Self> {
        match json {
            Json::String(any) if any == "any" => Ok(Self::Any),
            Json::Object(_) => Shape::parse(json, context, "subject").map(Self::Shape),
            _ => Err(HttpSourceError::mapping(
                "subject",
                "must be \"any\" or a shape, such as {\"@type\": \"ex:Payee\"}",
            )),
        }
    }

    /// The inputs the shape binds, in the order written.
    pub fn inputs(&self) -> Vec<&str> {
        let mut inputs = Vec::new();
        if let Self::Shape(shape) = self {
            shape.collect_inputs(&mut inputs);
        }
        inputs
    }
}

impl Shape {
    fn parse(json: &Json, context: &Context, at: &str) -> Result<Self> {
        let mut shape = Self {
            types: Vec::new(),
            properties: Vec::new(),
        };
        for (key, value) in members(json, at)? {
            let at = format!("{at} > {key}");
            if key == "@type" {
                shape.types = classes(value, context, &at)?;
                continue;
            }
            if key.starts_with('@') {
                return Err(HttpSourceError::mapping(
                    at,
                    "is not known here; a shape has @type and properties",
                ));
            }
            let predicate = context.expand(key, &at)?;
            let value = Self::value(value, context, &at)?;
            shape.properties.push((predicate, value));
        }
        if shape.types.is_empty() && shape.properties.is_empty() {
            return Err(HttpSourceError::mapping(
                at,
                "asks for nothing; write \"any\" if every subject may be looked up",
            ));
        }
        Ok(shape)
    }

    fn value(json: &Json, context: &Context, at: &str) -> Result<ShapeValue> {
        if let Some(text) = json.as_str() {
            let template =
                Template::parse(text).map_err(|reason| HttpSourceError::mapping(at, reason))?;
            if let [Part::Input(name)] = template.parts.as_slice() {
                if is_per_call(name) {
                    return Err(HttpSourceError::mapping(
                        at,
                        format!("`{{{name}}}` comes with the call; a shape binds a value of the subject"),
                    ));
                }
                return Ok(ShapeValue::Input(name.clone()));
            }
        }
        let is_term = json.as_str().is_some()
            || json.get("@value").is_some()
            || matches!(json, Json::Object(m) if m.len() == 1 && m[0].0 == "@id");
        if is_term {
            Term::parse(json, context, at).map(ShapeValue::Term)
        } else {
            Self::parse(json, context, at).map(ShapeValue::Shape)
        }
    }

    fn collect_inputs<'a>(&'a self, inputs: &mut Vec<&'a str>) {
        for (_, value) in &self.properties {
            match value {
                ShapeValue::Input(name) => inputs.push(name),
                ShapeValue::Shape(shape) => shape.collect_inputs(inputs),
                ShapeValue::Term(_) => {}
            }
        }
    }
}
