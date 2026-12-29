//! The `rr:template` string syntax (R2RML §7.3): `{column}` placeholders in
//! literal text, where `\{`, `\}` and `\\` stand for a literal brace or
//! backslash, inside a column name as well as outside one.
//!
//! Every reader of a template goes through [`TemplateParts`], so the
//! expansion, its reversal, the injectivity check and the column list agree on
//! what a placeholder is.

use std::borrow::Cow;
use std::fmt;

/// One piece of a template, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemplatePart<'t> {
    /// Text the expansion writes as is. An escape is its own piece, holding
    /// the character it stands for.
    Literal(&'t str),
    /// A placeholder's column name, its escapes resolved.
    Column(Cow<'t, str>),
}

/// Why a template is not valid R2RML, and where.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemplateError {
    /// The byte offset of the fault in the template as parsed.
    pub offset: usize,
    pub reason: &'static str,
    /// The template from the fault on, cut after `NEAR_CHARS` characters.
    /// It locates the fault however the template is escaped when printed,
    /// which an offset does not.
    pub near: String,
}

/// How much of the template a [`TemplateError`] quotes.
const NEAR_CHARS: usize = 24;

impl fmt::Display for TemplateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} at `{}`", self.reason, self.near)
    }
}

impl std::error::Error for TemplateError {}

/// The pieces of `template`, in order. An invalid template yields the pieces
/// before the fault, then the error, then nothing.
pub fn template_parts(template: &str) -> TemplateParts<'_> {
    TemplateParts {
        template,
        pos: 0,
        failed: false,
    }
}

/// Whether `template` is valid R2RML: every `{` opens a non-empty column
/// name closed by a `}`, and every brace or backslash outside that syntax is
/// escaped.
pub fn validate_template(template: &str) -> Result<(), TemplateError> {
    template_parts(template).try_for_each(|part| part.map(drop))
}

/// Append `text` to `out` escaped for a template, as literal text or as a
/// column name inside `{` `}`.
pub fn push_template_escaped(out: &mut String, text: &str) {
    for c in text.chars() {
        if matches!(c, '{' | '}' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
}

/// Iterator over a template's pieces; see [`template_parts`].
#[derive(Debug, Clone)]
pub struct TemplateParts<'t> {
    template: &'t str,
    pos: usize,
    failed: bool,
}

impl<'t> TemplateParts<'t> {
    fn fail(
        &mut self,
        offset: usize,
        reason: &'static str,
    ) -> Option<Result<TemplatePart<'t>, TemplateError>> {
        self.failed = true;
        let rest = &self.template[offset..];
        let near = match rest.char_indices().nth(NEAR_CHARS) {
            Some((cut, _)) => format!("{}…", &rest[..cut]),
            None => rest.to_owned(),
        };
        Some(Err(TemplateError {
            offset,
            reason,
            near,
        }))
    }

    /// The column name of the placeholder whose `{` is at `open`.
    fn column(&mut self, open: usize) -> Option<Result<TemplatePart<'t>, TemplateError>> {
        let bytes = self.template.as_bytes();
        let start = open + 1;
        let mut unescaped: Option<String> = None;
        let mut run = start;
        let mut i = start;
        while i < bytes.len() {
            match bytes[i] {
                b'}' => {
                    let name = match unescaped {
                        Some(mut name) => {
                            name.push_str(&self.template[run..i]);
                            Cow::Owned(name)
                        }
                        None => Cow::Borrowed(&self.template[start..i]),
                    };
                    if name.is_empty() {
                        return self.fail(open, "empty column name `{}`");
                    }
                    self.pos = i + 1;
                    return Some(Ok(TemplatePart::Column(name)));
                }
                b'{' => return self.fail(i, "`{` inside a column name must be escaped"),
                b'\\' => {
                    if !matches!(bytes.get(i + 1), Some(b'{' | b'}' | b'\\')) {
                        return self.fail(i, "a backslash must escape `{`, `}` or `\\`");
                    }
                    let name = unescaped.get_or_insert_with(String::new);
                    name.push_str(&self.template[run..i]);
                    name.push(bytes[i + 1] as char);
                    i += 2;
                    run = i;
                }
                _ => i += 1,
            }
        }
        self.fail(open, "`{` is never closed")
    }
}

impl<'t> Iterator for TemplateParts<'t> {
    type Item = Result<TemplatePart<'t>, TemplateError>;

    fn next(&mut self) -> Option<Self::Item> {
        // `{`, `}` and `\` are ASCII, so a byte offset at one of them is a
        // char boundary.
        let bytes = self.template.as_bytes();
        let at = self.pos;
        if self.failed || at >= bytes.len() {
            return None;
        }
        match bytes[at] {
            b'\\' => {
                if !matches!(bytes.get(at + 1), Some(b'{' | b'}' | b'\\')) {
                    return self.fail(at, "a backslash must escape `{`, `}` or `\\`");
                }
                self.pos = at + 2;
                Some(Ok(TemplatePart::Literal(&self.template[at + 1..at + 2])))
            }
            b'{' => self.column(at),
            b'}' => self.fail(at, "`}` outside a column name must be escaped"),
            _ => {
                let end = bytes[at..]
                    .iter()
                    .position(|b| matches!(b, b'{' | b'}' | b'\\'))
                    .map_or(bytes.len(), |n| at + n);
                self.pos = end;
                Some(Ok(TemplatePart::Literal(&self.template[at..end])))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts(template: &str) -> Result<Vec<(bool, String)>, TemplateError> {
        template_parts(template)
            .map(|part| {
                part.map(|part| match part {
                    TemplatePart::Literal(text) => (false, text.to_string()),
                    TemplatePart::Column(name) => (true, name.into_owned()),
                })
            })
            .collect()
    }

    fn lit(text: &str) -> (bool, String) {
        (false, text.to_string())
    }

    fn col(name: &str) -> (bool, String) {
        (true, name.to_string())
    }

    #[test]
    fn placeholders_and_literal_text() {
        assert_eq!(
            parts("http://ex/{ns}/{id}").unwrap(),
            vec![lit("http://ex/"), col("ns"), lit("/"), col("id")]
        );
        assert_eq!(parts("{a}{b}").unwrap(), vec![col("a"), col("b")]);
        assert_eq!(
            parts("no placeholders").unwrap(),
            vec![lit("no placeholders")]
        );
        assert_eq!(parts("").unwrap(), vec![]);
        assert_eq!(
            parts("http://ex/\u{e9}/{\u{65e5}}").unwrap(),
            vec![lit("http://ex/\u{e9}/"), col("\u{65e5}")]
        );
    }

    #[test]
    fn escapes_stand_for_the_character_inside_and_outside_a_column() {
        assert_eq!(
            parts(r"http://ex/\{v\}/{id}").unwrap(),
            vec![
                lit("http://ex/"),
                lit("{"),
                lit("v"),
                lit("}"),
                lit("/"),
                col("id"),
            ]
        );
        assert_eq!(
            parts(r"{id}\\x").unwrap(),
            vec![col("id"), lit("\\"), lit("x")]
        );
        assert_eq!(parts(r"{a\}b\\c\{}").unwrap(), vec![col("a}b\\c{")]);
        assert!(matches!(
            template_parts("{plain}").next(),
            Some(Ok(TemplatePart::Column(Cow::Borrowed("plain"))))
        ));
    }

    #[test]
    fn invalid_templates_name_the_fault() {
        for (template, offset, reason) in [
            ("http://ex/{id", 10, "`{` is never closed"),
            ("http://ex/{}", 10, "empty column name `{}`"),
            (
                "http://ex/{id}}",
                14,
                "`}` outside a column name must be escaped",
            ),
            (
                "http://ex/}",
                10,
                "`}` outside a column name must be escaped",
            ),
            ("{a{b}", 2, "`{` inside a column name must be escaped"),
            (
                r"http://ex/\x{id}",
                10,
                "a backslash must escape `{`, `}` or `\\`",
            ),
            (r"{a\x}", 2, "a backslash must escape `{`, `}` or `\\`"),
            ("trailing\\", 8, "a backslash must escape `{`, `}` or `\\`"),
        ] {
            let err = validate_template(template).unwrap_err();
            assert_eq!((err.offset, err.reason), (offset, reason), "{template}");
            assert_eq!(err.near, template[offset..], "{template}");
        }
        // The pieces before the fault come first, then nothing after it.
        let mut it = template_parts("a{b}c}d{e}");
        assert_eq!(it.next(), Some(Ok(TemplatePart::Literal("a"))));
        assert_eq!(
            it.next(),
            Some(Ok(TemplatePart::Column(Cow::Borrowed("b"))))
        );
        assert_eq!(it.next(), Some(Ok(TemplatePart::Literal("c"))));
        assert!(matches!(it.next(), Some(Err(_))));
        assert_eq!(it.next(), None);
    }

    #[test]
    fn the_message_quotes_the_template_from_the_fault() {
        // Escapes and non-ASCII text before the fault do not move it.
        for template in [r"http://ex/\{v\}/{id", "http://ex/\u{e9}\u{e9}/{id"] {
            assert_eq!(
                validate_template(template).unwrap_err().to_string(),
                "`{` is never closed at `{id`",
                "{template}"
            );
        }
        let long = format!("http://ex/{{id}}}}{}", "x".repeat(40));
        let err = validate_template(&long).unwrap_err();
        assert_eq!(err.near, format!("}}{}…", "x".repeat(NEAR_CHARS - 1)));
        let tail = format!("}}{}", "\u{e9}".repeat(NEAR_CHARS - 1));
        let err = validate_template(&format!("http://ex/{{id}}{tail}")).unwrap_err();
        assert_eq!(err.near, tail, "a tail of exactly NEAR_CHARS is not cut");
    }

    #[test]
    fn escaping_round_trips_through_the_parser() {
        for text in ["plain", "{", "}", "\\", r"a{b}c\d", "{{}}", "\u{e9}{x}"] {
            let mut template = String::new();
            push_template_escaped(&mut template, text);
            template.push('{');
            push_template_escaped(&mut template, text);
            template.push('}');
            let got = parts(&template).unwrap();
            let literal: String = got
                .iter()
                .take_while(|(is_col, _)| !is_col)
                .map(|(_, t)| t.as_str())
                .collect();
            assert_eq!(literal, text, "{template}");
            assert_eq!(got.last(), Some(&col(text)), "{template}");
        }
    }
}
