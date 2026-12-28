//! Text with `{placeholders}`, in R2RML's template syntax: `\{`, `\}` and `\\`
//! stand for a brace or a backslash. `\$` is this format's own: text that
//! starts with a bare `$` is a path.

use fluree_db_r2rml::mapping::{template_parts, TemplatePart};

use crate::path::Path;

/// The prefix of a value the caller's request supplies.
pub(crate) const SESSION: &str = "session.";
/// The values generated for each call.
pub(crate) const GENERATED: [&str; 2] = ["new.uuid", "new.now"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Part {
    Text(String),
    /// `{name}`: an input.
    Input(String),
    /// `{$.path}`: a value from the response.
    Value(Path),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Template {
    pub parts: Vec<Part>,
}

/// As a mapping writes it.
impl std::fmt::Display for Template {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.parts.iter().try_for_each(|part| match part {
            Part::Text(text) => f.write_str(text),
            Part::Input(name) => write!(f, "{{{name}}}"),
            Part::Value(path) => write!(f, "{{{path}}}"),
        })
    }
}

impl Template {
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut parts: Vec<Part> = Vec::new();
        let pieces = between_dollars(text)
            .into_iter()
            .enumerate()
            .flat_map(|(i, run)| {
                let dollar = (i > 0).then_some(Ok(TemplatePart::Literal("$")));
                dollar.into_iter().chain(template_parts(run))
            });
        for part in pieces {
            let part = match part.map_err(|e| e.to_string())? {
                TemplatePart::Literal(more) => match parts.last_mut() {
                    Some(Part::Text(text)) => {
                        text.push_str(more);
                        continue;
                    }
                    _ => Part::Text(more.to_owned()),
                },
                TemplatePart::Column(name) if Path::is_path(&name) => {
                    let path = Path::parse(&name)?;
                    if path.is_many() {
                        return Err(format!(
                            "`{{{name}}}` would stand for many values; give the node a \
                             `@from` ending in `[*]`, and read each element with `{{$}}`"
                        ));
                    }
                    Part::Value(path)
                }
                TemplatePart::Column(name) => {
                    check_input_name(&name)?;
                    Part::Input(name.into_owned())
                }
            };
            parts.push(part);
        }
        Ok(Self { parts })
    }

    /// The text, when it has no placeholder.
    pub fn as_constant(&self) -> Option<&str> {
        match self.parts.as_slice() {
            [] => Some(""),
            [Part::Text(text)] => Some(text),
            _ => None,
        }
    }

    pub fn inputs(&self) -> impl Iterator<Item = &str> {
        self.parts.iter().filter_map(|part| match part {
            Part::Input(name) => Some(name.as_str()),
            _ => None,
        })
    }

    pub fn reads_response(&self) -> bool {
        self.parts.iter().any(|part| matches!(part, Part::Value(_)))
    }
}

/// What is before, between and after each `\$` of `text` outside a placeholder.
fn between_dollars(text: &str) -> Vec<&str> {
    let bytes = text.as_bytes();
    let mut runs = Vec::new();
    let (mut start, mut i, mut inside) = (0, 0, false);
    while let Some(byte) = bytes.get(i) {
        match byte {
            b'\\' if !inside && bytes.get(i + 1) == Some(&b'$') => {
                runs.push(&text[start..i]);
                start = i + 2;
            }
            b'{' => inside = true,
            b'}' => inside = false,
            _ => {}
        }
        // An escape is two bytes, so `\\$` is a backslash and a bare `$`.
        i += if *byte == b'\\' { 2 } else { 1 };
    }
    runs.push(&text[start..]);
    runs
}

/// Whether `name` is supplied with the call rather than by the subject.
pub(crate) fn is_per_call(name: &str) -> bool {
    name.starts_with(SESSION) || name.starts_with("new.")
}

fn check_input_name(name: &str) -> Result<(), String> {
    if name.starts_with("new.") && !GENERATED.contains(&name) {
        return Err(format!(
            "`{{{name}}}` is not a generated value; there are `{{new.uuid}}` and `{{new.now}}`"
        ));
    }
    let bare = name.strip_prefix(SESSION).unwrap_or(match name {
        n if GENERATED.contains(&n) => &n["new.".len()..],
        n => n,
    });
    let mut chars = bare.chars();
    let plain = chars
        .next()
        .is_some_and(|c| c == '_' || c.is_ascii_alphabetic())
        && chars.all(|c| c == '_' || c.is_ascii_alphanumeric());
    if plain {
        return Ok(());
    }
    Err(format!(
        "`{{{name}}}` is not an input name (letters, digits and `_`), a `session.` or `new.` \
         value, or a path (`{{$.name}}`)"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholders_are_inputs_or_paths() {
        let t = Template::parse(r"/a/{id}/\{x\}/{$.b['c d']}").unwrap();
        assert_eq!(
            t.parts,
            [
                Part::Text("/a/".into()),
                Part::Input("id".into()),
                Part::Text("/{x}/".into()),
                Part::Value(Path::parse("$.b['c d']").unwrap()),
            ]
        );
        assert_eq!(t.inputs().collect::<Vec<_>>(), ["id"]);
        assert_eq!(
            Template::parse("plain").unwrap().as_constant(),
            Some("plain")
        );
    }

    #[test]
    fn an_escaped_dollar_is_text() {
        for (text, expected) in [
            (r"\$", "$"),
            (r"\$.a", "$.a"),
            (r"US\$ and US$", "US$ and US$"),
            (r"\\$", r"\$"),
            (r"\\\$", r"\$"),
            (r"\$\{é\}\$", "${é}$"),
        ] {
            let t = Template::parse(text).unwrap();
            assert_eq!(t.as_constant(), Some(expected), "{text}");
        }
        let t = Template::parse(r"\${$.price}").unwrap();
        assert_eq!(
            t.parts,
            [
                Part::Text("$".into()),
                Part::Value(Path::parse("$.price").unwrap())
            ]
        );
        assert!(Template::parse(r"{\$.a}").is_err());
    }

    #[test]
    fn a_placeholder_that_names_nothing_is_refused() {
        for (text, reason) in [
            ("{new.uid}", "`{new.uuid}` and `{new.now}`"),
            ("{pay-id}", "not an input name"),
            ("{env.TOKEN}", "not an input name"),
            ("{session.}", "not an input name"),
            ("{$.tags[*]}", "many values"),
            ("{open", "never closed"),
            ("shut}", "escaped"),
        ] {
            let err = Template::parse(text).unwrap_err();
            assert!(err.contains(reason), "{text}: {err}");
        }
    }
}
