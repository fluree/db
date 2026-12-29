//! JSON as it was written: a number keeps its text and an object its order.

use std::collections::HashSet;
use std::fmt;

use serde::de::{Deserializer, MapAccess, Visitor};
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::error::{HttpSourceError, Result};

/// Each level is read from its parent's text, so the work grows with depth.
const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Json {
    Null,
    Bool(bool),
    /// The number's own text.
    Number(String),
    String(String),
    Array(Vec<Json>),
    Object(Vec<(String, Json)>),
}

impl Json {
    /// Parse `text`. An object that names a member twice is refused, since
    /// readers disagree on which one counts.
    pub fn parse(text: &str) -> Result<Self> {
        let raw: &RawValue = serde_json::from_str(text).map_err(json_error)?;
        read(raw, MAX_DEPTH)
    }

    pub fn get(&self, name: &str) -> Option<&Json> {
        match self {
            Self::Object(members) => members.iter().find(|(k, _)| k == name).map(|(_, v)| v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s),
            _ => None,
        }
    }

    /// What it is, for a message.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool(_) => "a boolean",
            Self::Number(_) => "a number",
            Self::String(_) => "a string",
            Self::Array(_) => "an array",
            Self::Object(_) => "an object",
        }
    }

    /// The text of a string, number or boolean.
    pub fn scalar_text(&self) -> Option<&str> {
        match self {
            Self::String(s) | Self::Number(s) => Some(s),
            Self::Bool(true) => Some("true"),
            Self::Bool(false) => Some("false"),
            Self::Null | Self::Array(_) | Self::Object(_) => None,
        }
    }
}

/// Compact JSON.
impl fmt::Display for Json {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let quoted = |s: &str| serde_json::Value::from(s).to_string();
        match self {
            Self::Null => f.write_str("null"),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Number(n) => f.write_str(n),
            Self::String(s) => f.write_str(&quoted(s)),
            Self::Array(items) => {
                f.write_str("[")?;
                for (i, item) in items.iter().enumerate() {
                    let comma = if i == 0 { "" } else { "," };
                    write!(f, "{comma}{item}")?;
                }
                f.write_str("]")
            }
            Self::Object(members) => {
                f.write_str("{")?;
                for (i, (name, value)) in members.iter().enumerate() {
                    let comma = if i == 0 { "" } else { "," };
                    write!(f, "{comma}{}:{value}", quoted(name))?;
                }
                f.write_str("}")
            }
        }
    }
}

fn json_error(e: serde_json::Error) -> HttpSourceError {
    HttpSourceError::Json(e.to_string())
}

fn read(raw: &RawValue, depth: usize) -> Result<Json> {
    let text = raw.get();
    let nested = || {
        depth
            .checked_sub(1)
            .ok_or_else(|| HttpSourceError::Json(format!("nested more than {MAX_DEPTH} deep")))
    };
    Ok(match text.as_bytes().first() {
        Some(b'{') => {
            let depth = nested()?;
            let members: Members<'_> = serde_json::from_str(text).map_err(json_error)?;
            let mut seen = HashSet::new();
            let mut out = Vec::with_capacity(members.0.len());
            for (name, value) in members.0 {
                if !seen.insert(name.clone()) {
                    return Err(HttpSourceError::Json(format!(
                        "an object names `{name}` twice"
                    )));
                }
                out.push((name, read(value, depth)?));
            }
            Json::Object(out)
        }
        Some(b'[') => {
            let depth = nested()?;
            let items: Vec<&RawValue> = serde_json::from_str(text).map_err(json_error)?;
            Json::Array(
                items
                    .into_iter()
                    .map(|item| read(item, depth))
                    .collect::<Result<_>>()?,
            )
        }
        Some(b'"') => Json::String(serde_json::from_str(text).map_err(json_error)?),
        Some(b't') => Json::Bool(true),
        Some(b'f') => Json::Bool(false),
        Some(b'n') => Json::Null,
        _ => Json::Number(text.to_owned()),
    })
}

/// An object's members, repeated names included.
struct Members<'a>(Vec<(String, &'a RawValue)>);

impl<'de: 'a, 'a> Deserialize<'de> for Members<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct MembersVisitor;
        impl<'de> Visitor<'de> for MembersVisitor {
            type Value = Members<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object")
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut members = Vec::new();
                while let Some(member) = map.next_entry()? {
                    members.push(member);
                }
                Ok(Members(members))
            }
        }
        deserializer.deserialize_map(MembersVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_keep_their_text_and_objects_their_order() {
        let text =
            r#"{"b":3000.10,"a":[1e400,-0.0,12345678901234567890123],"c":{"x":null,"y":true}}"#;
        let json = Json::parse(text).unwrap();
        assert_eq!(json.get("b"), Some(&Json::Number("3000.10".into())));
        assert_eq!(json.to_string(), text);
    }

    #[test]
    fn text_is_unescaped_and_written_back_escaped() {
        let json = Json::parse(r#" { "a\u0062" : "q\"\n\u00e9" } "#).unwrap();
        assert_eq!(json.get("ab").and_then(Json::as_str), Some("q\"\né"));
        assert_eq!(json.to_string(), r#"{"ab":"q\"\né"}"#);
    }

    #[test]
    fn refuses_what_readers_disagree_on() {
        for (text, reason) in [
            (r#"{"a":1,"a":2}"#, "names `a` twice"),
            (r#"{"a":1"#, "EOF"),
            ("", "EOF"),
            ("{} {}", "trailing"),
            ("NaN", "expected"),
        ] {
            let err = Json::parse(text).unwrap_err().to_string();
            assert!(err.contains(reason), "{text}: {err}");
        }
        let deep = "[".repeat(65) + &"]".repeat(65);
        assert!(Json::parse(&deep).unwrap_err().to_string().contains("deep"));
        assert!(Json::parse(&deep[1..129]).is_ok());
    }
}
