//! Term-level lexical rules shared by the N-Triples, N-Quads, Turtle and TriG
//! writers: string-literal and IRI escaping, and the grammar checks that decide
//! whether an IRI can be written as a prefixed name or a label as a blank node.
//!
//! Escaping is exposed three ways over one scanner: `escape_*` feeds escaped
//! segments to a callback, `push_*` appends to a `String`, and `write_*` writes
//! to an [`io::Write`]. Unescaped runs are passed through as whole slices, so a
//! clean string costs one copy and no allocation.

use std::convert::Infallible;
use std::io;

const HEX: &[u8; 16] = b"0123456789ABCDEF";

/// Escape `s` as the body of a `"…"` string literal, in canonical N-Triples
/// form (also valid Turtle, N-Quads and TriG): `"` `\` and the control
/// characters with a short escape use it (`\t \b \n \r \f`), every other C0
/// control, DEL and the noncharacters U+FFFE / U+FFFF are `\uXXXX`, and
/// everything else is written as is.
pub fn escape_string<E>(s: &str, mut put: impl FnMut(&str) -> Result<(), E>) -> Result<(), E> {
    let bytes = s.as_bytes();
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        // U+FFFE / U+FFFF are `EF BF BE` / `EF BF BF`.
        let (escape, len): (&str, usize) = match b {
            b'"' => ("\\\"", 1),
            b'\\' => ("\\\\", 1),
            b'\t' => ("\\t", 1),
            0x08 => ("\\b", 1),
            b'\n' => ("\\n", 1),
            b'\r' => ("\\r", 1),
            0x0C => ("\\f", 1),
            0x00..=0x1F | 0x7F => ("", 1),
            0xEF if bytes.get(i + 1) == Some(&0xBF) && bytes.get(i + 2) == Some(&0xBE) => {
                ("\\uFFFE", 3)
            }
            0xEF if bytes.get(i + 1) == Some(&0xBF) && bytes.get(i + 2) == Some(&0xBF) => {
                ("\\uFFFF", 3)
            }
            _ => {
                i += 1;
                continue;
            }
        };
        // Every escaped sequence starts a char, so `i` is a char boundary.
        if start < i {
            put(&s[start..i])?;
        }
        if escape.is_empty() {
            put(ascii(&uchar(b)))?;
        } else {
            put(escape)?;
        }
        i += len;
        start = i;
    }
    if start < bytes.len() {
        put(&s[start..])?;
    }
    Ok(())
}

/// Escape `iri` as the body of an `<…>` IRI reference. Characters the `IRIREF`
/// production forbids (U+0000–U+0020, `<>"{}|^` `` ` `` `\`) and the DEL/C1
/// controls, which no IRI may contain, are written as `\uXXXX`. A stored IRI
/// holding one is not a valid IRI to begin with; the escape keeps the document
/// parseable and reads back as the same IRI (percent-encoding would not).
pub fn escape_iri<E>(iri: &str, mut put: impl FnMut(&str) -> Result<(), E>) -> Result<(), E> {
    let bytes = iri.as_bytes();
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        // C1 controls are U+0080–U+009F: UTF-8 `C2 80` through `C2 9F`.
        let (width, cp) = match b {
            0x00..=0x20 | b'<' | b'>' | b'"' | b'{' | b'}' | b'|' | b'^' | b'`' | b'\\' | 0x7F => {
                (1, b)
            }
            0xC2 if matches!(bytes.get(i + 1), Some(0x80..=0x9F)) => (2, bytes[i + 1]),
            _ => {
                i += 1;
                continue;
            }
        };
        if start < i {
            put(&iri[start..i])?;
        }
        put(ascii(&uchar(cp)))?;
        i += width;
        start = i;
    }
    if start < bytes.len() {
        put(&iri[start..])?;
    }
    Ok(())
}

/// `\u00XX` for a code point below U+0100.
fn uchar(cp: u8) -> [u8; 6] {
    [
        b'\\',
        b'u',
        b'0',
        b'0',
        HEX[(cp >> 4) as usize],
        HEX[(cp & 0xF) as usize],
    ]
}

fn ascii(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).expect("escape sequences are ASCII")
}

fn infallible(r: Result<(), Infallible>) {
    r.unwrap_or_else(|never| match never {});
}

/// Append the escaped body of a string literal (no quotes).
pub fn push_string(out: &mut String, s: &str) {
    infallible(escape_string(s, |seg| {
        out.push_str(seg);
        Ok(())
    }));
}

/// Write the escaped body of a string literal (no quotes).
pub fn write_string<W: io::Write + ?Sized>(w: &mut W, s: &str) -> io::Result<()> {
    escape_string(s, |seg| w.write_all(seg.as_bytes()))
}

/// Append the escaped body of an IRI reference (no angle brackets).
pub fn push_iri(out: &mut String, iri: &str) {
    infallible(escape_iri(iri, |seg| {
        out.push_str(seg);
        Ok(())
    }));
}

/// Write the escaped body of an IRI reference (no angle brackets).
pub fn write_iri<W: io::Write + ?Sized>(w: &mut W, iri: &str) -> io::Result<()> {
    escape_iri(iri, |seg| w.write_all(seg.as_bytes()))
}

/// Escape a blank-node label (without `_:`): as is when it is a
/// `BLANK_NODE_LABEL`, else `x` and the lowercase hex of its UTF-8 bytes,
/// which is one. Nothing reverses the escape on read, so a label that needed
/// it reads back as a different label.
pub fn escape_blank_label<E>(
    label: &str,
    mut put: impl FnMut(&str) -> Result<(), E>,
) -> Result<(), E> {
    const LOWER_HEX: &[u8; 16] = b"0123456789abcdef";
    if is_blank_node_label(label) {
        return put(label);
    }
    put("x")?;
    for b in label.bytes() {
        put(ascii(&[
            LOWER_HEX[(b >> 4) as usize],
            LOWER_HEX[(b & 0xF) as usize],
        ]))?;
    }
    Ok(())
}

/// Append a blank-node label (no `_:`), escaped as [`escape_blank_label`] does.
pub fn push_blank_label(out: &mut String, label: &str) {
    infallible(escape_blank_label(label, |seg| {
        out.push_str(seg);
        Ok(())
    }));
}

/// Write a blank-node label (no `_:`), escaped as [`escape_blank_label`] does.
pub fn write_blank_label<W: io::Write + ?Sized>(w: &mut W, label: &str) -> io::Result<()> {
    escape_blank_label(label, |seg| w.write_all(seg.as_bytes()))
}

/// Append `<iri>`.
pub fn push_iri_ref(out: &mut String, iri: &str) {
    out.push('<');
    push_iri(out, iri);
    out.push('>');
}

/// Write `<iri>`.
pub fn write_iri_ref<W: io::Write + ?Sized>(w: &mut W, iri: &str) -> io::Result<()> {
    w.write_all(b"<")?;
    write_iri(w, iri)?;
    w.write_all(b">")
}

/// `PN_CHARS_BASE` from the Turtle grammar.
fn is_pn_chars_base(c: char) -> bool {
    matches!(c,
        'A'..='Z'
        | 'a'..='z'
        | '\u{00C0}'..='\u{00D6}'
        | '\u{00D8}'..='\u{00F6}'
        | '\u{00F8}'..='\u{02FF}'
        | '\u{0370}'..='\u{037D}'
        | '\u{037F}'..='\u{1FFF}'
        | '\u{200C}'..='\u{200D}'
        | '\u{2070}'..='\u{218F}'
        | '\u{2C00}'..='\u{2FEF}'
        | '\u{3001}'..='\u{D7FF}'
        | '\u{F900}'..='\u{FDCF}'
        | '\u{FDF0}'..='\u{FFFD}'
        | '\u{10000}'..='\u{EFFFF}')
}

/// `PN_CHARS_U`: `PN_CHARS_BASE` or `_`.
fn is_pn_chars_u(c: char) -> bool {
    c == '_' || is_pn_chars_base(c)
}

/// `PN_CHARS`: `PN_CHARS_U`, `-`, digits, and three combining ranges.
fn is_pn_chars(c: char) -> bool {
    is_pn_chars_u(c)
        || matches!(c,
            '-' | '0'..='9' | '\u{00B7}' | '\u{0300}'..='\u{036F}' | '\u{203F}'..='\u{2040}')
}

/// Shared shape of `PN_PREFIX`, `PN_LOCAL` and `BLANK_NODE_LABEL`: a first
/// character, then middle characters that may include `.`, and a last
/// character that may not be `.`.
fn matches_name(s: &str, first: impl Fn(char) -> bool, rest: impl Fn(char) -> bool) -> bool {
    let mut chars = s.chars();
    let Some(c) = chars.next() else {
        return false;
    };
    first(c) && !s.ends_with('.') && chars.all(|c| c == '.' || rest(c))
}

/// Whether `prefix` can name a Turtle prefix (`PN_PREFIX`); the empty prefix
/// (`:local`) is allowed.
pub fn is_pn_prefix(prefix: &str) -> bool {
    prefix.is_empty() || matches_name(prefix, is_pn_chars_base, is_pn_chars)
}

/// Whether `local` can be written, unescaped, as the local part of a prefixed
/// name (`PN_LOCAL`); the empty local name (`ex:`) is allowed.
///
/// `%XX` sequences are allowed, since Turtle keeps them verbatim. Local names
/// that need a `\` escape (`/`, `#`, `?`, `(`, …) are rejected: the caller
/// writes the full `<iri>` instead, which every parser reads the same way.
pub fn is_pn_local(local: &str) -> bool {
    if local.is_empty() {
        return true;
    }
    let bytes = local.as_bytes();
    // `%` must start a `%XX` escape; its hex digits are then ordinary name
    // characters, so validate the percent sequences and treat `%` as a name
    // character below.
    let percents_ok = bytes.iter().enumerate().all(|(i, &b)| {
        b != b'%'
            || (bytes.get(i + 1).is_some_and(u8::is_ascii_hexdigit)
                && bytes.get(i + 2).is_some_and(u8::is_ascii_hexdigit))
    });
    percents_ok
        && matches_name(
            local,
            |c| is_pn_chars_u(c) || c == ':' || c == '%' || c.is_ascii_digit(),
            |c| is_pn_chars(c) || c == ':' || c == '%',
        )
}

/// Whether `label` (without `_:`) is a valid `BLANK_NODE_LABEL`.
pub fn is_blank_node_label(label: &str) -> bool {
    matches_name(
        label,
        |c| is_pn_chars_u(c) || c.is_ascii_digit(),
        is_pn_chars,
    )
}

/// The label (without `_:`) of an anonymous node a parser or sink mints:
/// `-{kind}{n}`. A `BLANK_NODE_LABEL` can't start with `-`, so no label a
/// user writes is one and a minted node never merges with a written one.
/// `-` is legal mid-label, so a stored id holding it (`fdb-{scope}-{label}`)
/// is a `BLANK_NODE_LABEL` and serializes as written.
///
/// `kind` and `n` must keep that true: no character a label can't hold, and
/// no trailing `.`. A debug build checks every label minted.
pub fn reserved_blank_label(kind: &str, n: impl std::fmt::Display) -> String {
    let label = format!("-{kind}{n}");
    debug_assert!(
        !is_blank_node_label(&label) && is_blank_node_label(&format!("x{label}")),
        "{label} is not a reserved blank-node label"
    );
    label
}

/// Whether `tag` is a language tag proper: `[a-zA-Z]+ ('-' [a-zA-Z0-9]+)*`,
/// the first subtag letters only and no subtag empty.
pub fn is_lang_tag_body(tag: &str) -> bool {
    tag.split('-').enumerate().all(|(i, part)| {
        !part.is_empty()
            && part.chars().all(|c| c.is_ascii_alphanumeric())
            && (i > 0 || part.chars().all(|c| c.is_ascii_alphabetic()))
    })
}

/// Whether `tag` can follow `@` in Turtle or N-Triples: a [language tag
/// body](is_lang_tag_body), optionally with an RDF 1.2 base direction
/// (`--ltr` / `--rtl`). A `LANGTAG` has no escape form, so a writer given
/// anything else cannot write it without changing what the document says.
pub fn is_lang_tag(tag: &str) -> bool {
    let (body, direction) = match tag.split_once("--") {
        Some((body, direction)) => (body, Some(direction)),
        None => (tag, None),
    };
    is_lang_tag_body(body) && matches!(direction, None | Some("ltr" | "rtl"))
}

/// Whether `lexical` is a Turtle `INTEGER` (so `xsd:integer` can be written bare).
pub fn is_turtle_integer(lexical: &str) -> bool {
    let digits = lexical.strip_prefix(['+', '-']).unwrap_or(lexical);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Whether `lexical` is a Turtle `DECIMAL` (`[+-]?[0-9]*\.[0-9]+`).
pub fn is_turtle_decimal(lexical: &str) -> bool {
    let unsigned = lexical.strip_prefix(['+', '-']).unwrap_or(lexical);
    match unsigned.split_once('.') {
        Some((int, frac)) => {
            int.bytes().all(|b| b.is_ascii_digit())
                && !frac.is_empty()
                && frac.bytes().all(|b| b.is_ascii_digit())
        }
        None => false,
    }
}

/// Whether `lexical` is a Turtle `DOUBLE`: a mantissa with an exponent.
pub fn is_turtle_double(lexical: &str) -> bool {
    let unsigned = lexical.strip_prefix(['+', '-']).unwrap_or(lexical);
    let Some((mantissa, exponent)) = unsigned.split_once(['e', 'E']) else {
        return false;
    };
    let exponent = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
    let mantissa_ok = match mantissa.split_once('.') {
        Some((int, frac)) => {
            (!int.is_empty() || !frac.is_empty())
                && int.bytes().all(|b| b.is_ascii_digit())
                && frac.bytes().all(|b| b.is_ascii_digit())
        }
        None => !mantissa.is_empty() && mantissa.bytes().all(|b| b.is_ascii_digit()),
    };
    mantissa_ok && !exponent.is_empty() && exponent.bytes().all(|b| b.is_ascii_digit())
}

/// Whether `c` is an XML `NameStartChar` other than `:` (XML 1.0 5th ed.
/// §2.3, as Namespaces in XML restricts it for an `NCName`).
pub fn is_xml_name_start_char(c: char) -> bool {
    matches!(c,
        'A'..='Z' | '_' | 'a'..='z'
        | '\u{C0}'..='\u{D6}' | '\u{D8}'..='\u{F6}' | '\u{F8}'..='\u{2FF}'
        | '\u{370}'..='\u{37D}' | '\u{37F}'..='\u{1FFF}' | '\u{200C}'..='\u{200D}'
        | '\u{2070}'..='\u{218F}' | '\u{2C00}'..='\u{2FEF}' | '\u{3001}'..='\u{D7FF}'
        | '\u{F900}'..='\u{FDCF}' | '\u{FDF0}'..='\u{FFFD}' | '\u{10000}'..='\u{EFFFF}')
}

/// Whether `c` is an XML `NameChar` other than `:`.
pub fn is_xml_name_char(c: char) -> bool {
    is_xml_name_start_char(c)
        || matches!(c,
            '-' | '.' | '0'..='9' | '\u{B7}' | '\u{300}'..='\u{36F}' | '\u{203F}'..='\u{2040}')
}

/// Whether `s` is an XML `NCName`: what RDF/XML requires of an element or
/// attribute's local name, an `rdf:ID` and an `rdf:nodeID`.
pub fn is_ncname(s: &str) -> bool {
    let mut chars = s.chars();
    chars.next().is_some_and(is_xml_name_start_char) && chars.all(is_xml_name_char)
}

/// The longest suffix of `iri` that is an [`NCName`](is_ncname), as the byte
/// offset where it starts: where an RDF/XML writer splits a predicate into a
/// namespace and a local name. `None` when no suffix is an `NCName` (an IRI
/// ending in a digit run after a non-name character, such as
/// `http://example.org/p/2024`), which RDF/XML cannot write as a property.
pub fn ncname_suffix_start(iri: &str) -> Option<usize> {
    // Walk back over name characters; the suffix may then start at any name
    // start character inside that run, and the longest one starts at the
    // first such character.
    let run_start = iri
        .char_indices()
        .rev()
        .take_while(|&(_, c)| is_xml_name_char(c))
        .last()
        .map(|(i, _)| i)?;
    iri[run_start..]
        .char_indices()
        .find(|&(_, c)| is_xml_name_start_char(c))
        .map(|(i, _)| run_start + i)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn string(s: &str) -> String {
        let mut out = String::new();
        push_string(&mut out, s);
        out
    }

    fn iri(s: &str) -> String {
        let mut out = String::new();
        push_iri(&mut out, s);
        out
    }

    #[test]
    fn strings_use_canonical_escapes() {
        assert_eq!(string("plain café"), "plain café");
        assert_eq!(string(r#"a "b" \c"#), r#"a \"b\" \\c"#);
        assert_eq!(string("\t\u{8}\n\r\u{c}"), r"\t\b\n\r\f");
        assert_eq!(string("\u{0}\u{1f}\u{7f}"), r"\u0000\u001F\u007F");
        // C1 controls and non-ASCII are legal in a string literal.
        assert_eq!(string("\u{85}é😀"), "\u{85}é😀");
        // The two noncharacters are escaped; their neighbours are not.
        assert_eq!(
            string("a\u{FFFE}b\u{FFFF}\u{FFFD}\u{EFBF}"),
            "a\\uFFFEb\\uFFFF\u{FFFD}\u{EFBF}"
        );
    }

    #[test]
    fn io_and_string_forms_agree() {
        let s = "x\"y\u{1}z";
        let mut buf = Vec::new();
        write_string(&mut buf, s).unwrap();
        assert_eq!(String::from_utf8(buf).unwrap(), string(s));
    }

    #[test]
    fn iris_escape_what_iriref_forbids() {
        assert_eq!(iri("http://ex.org/a#b"), "http://ex.org/a#b");
        assert_eq!(iri("http://ex.org/a b"), r"http://ex.org/a\u0020b");
        assert_eq!(
            iri("http://ex.org/<{|}>^`\\\""),
            r"http://ex.org/\u003C\u007B\u007C\u007D\u003E\u005E\u0060\u005C\u0022"
        );
        assert_eq!(
            iri("http://ex.org/\u{7f}\u{85}"),
            r"http://ex.org/\u007F\u0085"
        );
        // Non-control non-ASCII is left alone, including other C2 sequences.
        assert_eq!(iri("http://ex.org/é\u{a0}"), "http://ex.org/é\u{a0}");
    }

    #[test]
    fn prefixed_name_parts() {
        assert!(is_pn_prefix(""));
        assert!(is_pn_prefix("ex"));
        assert!(is_pn_prefix("ex.v2"));
        assert!(!is_pn_prefix("_ex"));
        assert!(!is_pn_prefix("1ex"));
        assert!(!is_pn_prefix("ex."));

        for ok in ["", "alice", "_a", "1", "a.b", "a-b", "a:b", "a%20b", "é"] {
            assert!(is_pn_local(ok), "{ok:?}");
        }
        for bad in ["-a", ".a", "a.", "a/b", "a#b", "a%2", "a%zz", "a b", "(a)"] {
            assert!(!is_pn_local(bad), "{bad:?}");
        }
    }

    #[test]
    fn lang_tags() {
        for ok in ["en", "en-GB", "zh-Hant-TW", "x-1", "en--ltr", "ar--rtl"] {
            assert!(is_lang_tag(ok), "{ok:?}");
        }
        for bad in [
            "",
            "1en",
            "en-",
            "en_GB",
            "en--up",
            "en--ltr--rtl",
            "en . <urn:x> <urn:p> \"o\" . #",
        ] {
            assert!(!is_lang_tag(bad), "{bad:?}");
        }
    }

    #[test]
    fn blank_node_labels() {
        for ok in ["b0", "0", "fdb-01h", "_x", "a.b"] {
            assert!(is_blank_node_label(ok), "{ok:?}");
        }
        for bad in ["", "-a", ".a", "a.", "a/b", "a:b"] {
            assert!(!is_blank_node_label(bad), "{bad:?}");
        }
    }

    #[test]
    fn a_reserved_label_cannot_be_written_but_serializes_in_a_stored_id() {
        for label in [
            reserved_blank_label("b", 1),
            reserved_blank_label("b", "0-7"),
            reserved_blank_label("bnpl", 0),
            reserved_blank_label("anon", 12),
        ] {
            assert!(!is_blank_node_label(&label), "{label} can be written");
            let stored = format!("fdb-01h-0-{label}");
            assert!(is_blank_node_label(&stored), "{stored} does not serialize");
        }
    }

    /// A caller whose label would end in `.`, or hold a character a label
    /// can't, is caught where it mints rather than when the id is written.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "is not a reserved blank-node label")]
    fn a_label_that_breaks_the_rule_fails_in_a_debug_build() {
        reserved_blank_label("b", "0.");
    }

    #[test]
    fn blank_labels_escape_only_when_invalid() {
        let escaped = |label: &str| {
            let mut out = String::new();
            push_blank_label(&mut out, label);
            out
        };
        assert_eq!(escaped("fdb-0a-0--bnpl0"), "fdb-0a-0--bnpl0");
        assert_eq!(escaped("fdb-1-0-#bnpl0"), "x6664622d312d302d23626e706c30");
        let mut written = Vec::new();
        write_blank_label(&mut written, "a/b").unwrap();
        assert_eq!(written, b"x612f62");
        for label in ["fdb-1-0-#bnpl0", "a/b", "-a", "fdb-x:y"] {
            assert!(is_blank_node_label(&escaped(label)), "{label:?}");
        }
    }

    #[test]
    fn numeric_shorthands() {
        assert!(is_turtle_integer("42") && is_turtle_integer("-7") && is_turtle_integer("+0"));
        assert!(!is_turtle_integer("") && !is_turtle_integer("-") && !is_turtle_integer("1.0"));
        assert!(is_turtle_decimal("1.5") && is_turtle_decimal("-.5"));
        assert!(!is_turtle_decimal("1") && !is_turtle_decimal("1.") && !is_turtle_decimal("1.5e3"));
        assert!(is_turtle_double("1.0E6") && is_turtle_double("-2e-3") && is_turtle_double(".5E1"));
        assert!(!is_turtle_double("NaN") && !is_turtle_double("INF") && !is_turtle_double("1.5"));
        assert!(!is_turtle_double(".E1") && !is_turtle_double("1E"));
    }
    #[test]
    fn xml_names() {
        assert!(is_ncname("hasName") && is_ncname("_x") && is_ncname("näme") && is_ncname("a-b.c"));
        assert!(!is_ncname("") && !is_ncname("2024") && !is_ncname("a:b") && !is_ncname("-a"));
        fn split(iri: &str) -> Option<(&str, &str)> {
            ncname_suffix_start(iri).map(|i| iri.split_at(i))
        }
        assert_eq!(split("urn:x:hasName"), Some(("urn:x:", "hasName")));
        assert_eq!(
            split("http://example.org/2024Revenue"),
            Some(("http://example.org/2024", "Revenue"))
        );
        assert_eq!(
            split("http://example.org/näme"),
            Some(("http://example.org/", "näme"))
        );
        assert_eq!(
            split("http://example.org/a#b/c"),
            Some(("http://example.org/a#b/", "c"))
        );
        assert_eq!(split("http://example.org/p/2024"), None);
        assert_eq!(split("http://example.org/"), None);
    }
}
