//! The paths a mapping reads a response with: a small part of JSONPath.
//!
//! `$` is the object the path is relative to. After it come member names
//! (`.name`, or `['any name']`), array positions (`[0]`) and `[*]`, which
//! reads every element. There are no filters, slices or scripts.

use std::fmt;

use crate::error::{HttpSourceError, Result};
use crate::json::Json;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Step {
    Member(String),
    Index(usize),
    Each,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Path {
    steps: Vec<Step>,
}

/// What a path found at one place.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Hit<'a> {
    /// The place, written as a path from the response's root.
    pub at: String,
    /// `None` when a member on the way is not there.
    pub value: Option<&'a Json>,
}

impl<'a> Hit<'a> {
    /// The value, unless it is missing or `null`.
    pub fn present(&self) -> Option<&'a Json> {
        self.value.filter(|v| !matches!(v, Json::Null))
    }
}

impl Path {
    /// Whether a mapping's string is a path rather than text.
    pub fn is_path(text: &str) -> bool {
        text == "$" || text.starts_with("$.") || text.starts_with("$[")
    }

    /// The object a path is relative to.
    pub(crate) fn root() -> Self {
        Self { steps: Vec::new() }
    }

    /// Whether it is `$` alone.
    pub(crate) fn is_root(&self) -> bool {
        self.steps.is_empty()
    }

    /// Whether what it finds are the elements of an array.
    pub(crate) fn ends_in_each(&self) -> bool {
        self.steps.last() == Some(&Step::Each)
    }

    /// Whether it reads every element of an array, and so many values.
    pub fn is_many(&self) -> bool {
        self.steps.contains(&Step::Each)
    }

    pub fn parse(text: &str) -> std::result::Result<Self, String> {
        let mut rest = text
            .strip_prefix('$')
            .ok_or_else(|| format!("a path starts with `$`, and `{text}` does not"))?;
        let mut steps = Vec::new();
        while !rest.is_empty() {
            let (step, after) = if let Some(dotted) = rest.strip_prefix('.') {
                member(dotted)?
            } else if let Some(bracket) = rest.strip_prefix('[') {
                bracketed(bracket)?
            } else {
                return Err(format!("expected `.` or `[` at `{rest}`"));
            };
            steps.push(step);
            rest = after;
        }
        Ok(Self { steps })
    }

    /// What the path finds in `value`, which is at `at` in the response: one
    /// hit, or one per element for a path with `[*]`. A value of the wrong
    /// kind on the way is an error; one that is missing or `null` is not.
    pub(crate) fn find<'a>(&self, value: &'a Json, at: &str) -> Result<Vec<Hit<'a>>> {
        let mut hits = Vec::new();
        walk(&self.steps, value, at.to_owned(), &mut hits)?;
        Ok(hits)
    }
}

impl fmt::Display for Path {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("$")?;
        self.steps
            .iter()
            .try_for_each(|step| f.write_str(&step.to_string()))
    }
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Member(name) if is_plain_name(name) => write!(f, ".{name}"),
            Self::Member(name) => {
                write!(f, "['{}']", name.replace('\\', r"\\").replace('\'', r"\'"))
            }
            Self::Index(i) => write!(f, "[{i}]"),
            Self::Each => f.write_str("[*]"),
        }
    }
}

fn is_plain_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c == '_' || c.is_ascii_alphabetic() || !c.is_ascii())
        && chars.all(is_name_char)
}

fn is_name_char(c: char) -> bool {
    c == '_' || c.is_ascii_alphanumeric() || !c.is_ascii()
}

/// The member name at the start of `text`, and what follows it.
fn member(text: &str) -> std::result::Result<(Step, &str), String> {
    let end = text.find(['.', '[']).unwrap_or(text.len());
    let (name, rest) = text.split_at(end);
    if !is_plain_name(name) {
        return Err(if name.is_empty() {
            "a `.` must be followed by a member name".into()
        } else {
            format!("write the member name `{name}` as `['{name}']`")
        });
    }
    Ok((Step::Member(name.to_owned()), rest))
}

/// The step after a `[`, and what follows its `]`.
fn bracketed(text: &str) -> std::result::Result<(Step, &str), String> {
    let Some(quoted) = text.strip_prefix('\'') else {
        let (inside, rest) = text
            .split_once(']')
            .ok_or_else(|| format!("`[{text}` is never closed"))?;
        if inside == "*" {
            return Ok((Step::Each, rest));
        }
        let digits = !inside.is_empty() && inside.bytes().all(|b| b.is_ascii_digit());
        return match inside.parse() {
            Ok(i) if digits => Ok((Step::Index(i), rest)),
            _ => Err(format!(
                "`[{inside}]` is not a position, `[*]` or a quoted member name; \
                 filters and slices are not supported"
            )),
        };
    };
    let mut name = String::new();
    let mut chars = quoted.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some((_, c @ ('\\' | '\''))) => name.push(c),
                _ => return Err(r"in a quoted name, `\` must come before `\` or `'`".into()),
            },
            '\'' => {
                let rest = quoted[i + 1..]
                    .strip_prefix(']')
                    .ok_or_else(|| format!("expected `]` after `['{name}'`"))?;
                return Ok((Step::Member(name), rest));
            }
            c => name.push(c),
        }
    }
    Err(format!("`['{quoted}` is never closed"))
}

fn walk<'a>(steps: &[Step], value: &'a Json, at: String, hits: &mut Vec<Hit<'a>>) -> Result<()> {
    let Some((step, rest)) = steps.split_first() else {
        hits.push(Hit {
            at,
            value: Some(value),
        });
        return Ok(());
    };
    let next = match (step, value) {
        // Nothing further in is there either.
        (_, Json::Null) => {
            hits.push(Hit {
                at,
                value: Some(value),
            });
            return Ok(());
        }
        (Step::Member(name), Json::Object(_)) => value.get(name),
        // A position past the end reads as `null`: an API that finds nothing
        // answers a lookup with an empty list.
        (Step::Index(i), Json::Array(items)) => Some(items.get(*i).unwrap_or(&Json::Null)),
        (Step::Each, Json::Array(items)) => {
            for (i, item) in items.iter().enumerate() {
                walk(rest, item, format!("{at}[{i}]"), hits)?;
            }
            return Ok(());
        }
        (Step::Member(name), Json::Array(_)) => {
            return Err(HttpSourceError::response(
                at,
                format!(
                    "is an array, and the mapping reads the member `{name}` of it; \
                     use `[*]` to read every element, or `[0]` for the first"
                ),
            ))
        }
        (Step::Member(_), _) => return Err(wrong_kind(at, value, "an object")),
        (Step::Index(_) | Step::Each, _) => return Err(wrong_kind(at, value, "an array")),
    };
    let at = format!("{at}{step}");
    match next {
        Some(next) => walk(rest, next, at, hits),
        None => {
            hits.push(Hit { at, value: None });
            Ok(())
        }
    }
}

fn wrong_kind(at: String, value: &Json, expected: &str) -> HttpSourceError {
    HttpSourceError::response(at, format!("is {}, not {expected}", value.kind()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_is_written_back_as_it_was_read() {
        for text in [
            "$",
            "$.data",
            "$.data.items[0].name",
            "$[*].id",
            "$['first-name']",
            r"$['it\'s'].x",
            "$.été",
        ] {
            assert_eq!(Path::parse(text).unwrap().to_string(), text);
        }
        assert_eq!(Path::parse("$['plain']").unwrap().to_string(), "$.plain");
    }

    #[test]
    fn what_is_not_supported_is_refused_by_name() {
        for (text, reason) in [
            ("data", "starts with `$`"),
            ("$data", "expected `.` or `[`"),
            ("$.first-name", "`['first-name']`"),
            ("$.", "member name"),
            ("$..id", "member name"),
            ("$[?(@.a==1)]", "filters"),
            ("$[1:2]", "slices"),
            ("$[-1]", "filters"),
            ("$[+1]", "filters"),
            ("$[0", "never closed"),
            ("$['a", "never closed"),
        ] {
            let err = Path::parse(text).unwrap_err();
            assert!(err.contains(reason), "{text}: {err}");
        }
    }

    fn found(path: &str, json: &str) -> Vec<(String, Option<String>)> {
        let json = Json::parse(json).unwrap();
        Path::parse(path)
            .unwrap()
            .find(&json, "$")
            .unwrap()
            .into_iter()
            .map(|h| (h.at.clone(), h.value.map(ToString::to_string)))
            .collect()
    }

    fn hit(at: &str, value: Option<&str>) -> (String, Option<String>) {
        (at.into(), value.map(Into::into))
    }

    #[test]
    fn missing_and_null_are_told_apart_and_placed() {
        assert_eq!(
            found("$.a.b", r#"{"a":{"b":1}}"#),
            [hit("$.a.b", Some("1"))]
        );
        assert_eq!(found("$.a.b", r#"{"a":{}}"#), [hit("$.a.b", None)]);
        assert_eq!(found("$.a.b", "{}"), [hit("$.a", None)]);
        assert_eq!(found("$.a.b", r#"{"a":null}"#), [hit("$.a", Some("null"))]);
        // An empty list is how many APIs say they found nothing.
        assert_eq!(found("$[2]", "[1]"), [hit("$[2]", Some("null"))]);
        assert_eq!(found("$[*]", "[]"), []);
        assert_eq!(
            found("$.g[*].i[*]", r#"{"g":[{"i":[1,2]},{},{"i":[3]}]}"#),
            [
                hit("$.g[0].i[0]", Some("1")),
                hit("$.g[0].i[1]", Some("2")),
                hit("$.g[1].i", None),
                hit("$.g[2].i[0]", Some("3")),
            ]
        );
    }

    #[test]
    fn a_value_of_the_wrong_kind_is_an_error_that_says_where() {
        for (path, json, message) in [
            ("$.a.b", r#"{"a":[1]}"#, "`$.a`: is an array"),
            ("$.a.b", r#"{"a":"x"}"#, "`$.a`: is a string, not an object"),
            ("$.a[*]", r#"{"a":{}}"#, "`$.a`: is an object, not an array"),
            ("$.a[0]", r#"{"a":7}"#, "`$.a`: is a number, not an array"),
        ] {
            let json = Json::parse(json).unwrap();
            let err = Path::parse(path).unwrap().find(&json, "$").unwrap_err();
            assert!(err.to_string().contains(message), "{path}: {err}");
        }
    }
}
