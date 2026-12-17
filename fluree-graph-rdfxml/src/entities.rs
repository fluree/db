//! General entities declared in a document's internal DTD subset.
//!
//! OWL tooling writes RDF/XML with a DOCTYPE that names each namespace once
//! and refers to it everywhere after:
//!
//! ```xml
//! <!DOCTYPE rdf:RDF [ <!ENTITY owl "http://www.w3.org/2002/07/owl#" > ]>
//! ... rdf:resource="&owl;Thing" ...
//! ```
//!
//! XML parsers that skip the DTD reject every `&owl;`, so the reader keeps
//! the internal subset's general entities. Following XML 1.0 §4.5, a
//! declaration's character references are expanded when it is declared and
//! its entity references when it is used, recursively. External entities and
//! parameter entities are not read; a reference to one is an error.
//!
//! Expansion is bounded twice over: a nesting depth, and a byte budget for
//! the whole document, so a "billion laughs" DTD fails fast instead of
//! exhausting memory.

use std::cell::Cell;
use std::collections::HashMap;

/// How deeply one entity's replacement may refer to another.
pub(crate) const MAX_ENTITY_DEPTH: usize = 16;

/// The general entities a document declares, and what expanding them may
/// still cost.
pub(crate) struct Entities {
    declared: HashMap<String, String>,
    /// Bytes of replacement text still allowed for the whole document.
    budget: Cell<usize>,
}

impl Entities {
    /// No entities; `budget` bytes of replacement text for the document.
    pub(crate) fn new(budget: usize) -> Self {
        Self {
            declared: HashMap::new(),
            budget: Cell::new(budget),
        }
    }

    /// Read the general entity declarations of a DOCTYPE's content (what
    /// follows `<!DOCTYPE`). The first declaration of a name binds it (XML
    /// 1.0 §4.2).
    pub(crate) fn declare(&mut self, doctype: &str) -> Result<(), String> {
        let Some(open) = doctype.find('[') else {
            return Ok(());
        };
        let mut rest = &doctype[open + 1..];
        loop {
            rest = rest.trim_start();
            if rest.is_empty() || rest.starts_with(']') {
                return Ok(());
            }
            if let Some(after) = rest.strip_prefix("<!--") {
                let end = after.find("-->").ok_or("unterminated comment in the DTD")?;
                rest = &after[end + 3..];
            } else if let Some(after) = rest.strip_prefix("<!ENTITY") {
                rest = self.entity_declaration(after)?;
            } else if rest.starts_with("<!") || rest.starts_with("<?") {
                rest = skip_declaration(rest)?;
            } else if let Some(after) = rest.strip_prefix('%') {
                // A parameter-entity reference in the subset: skip it.
                let end = after
                    .find(';')
                    .ok_or("unterminated parameter-entity reference")?;
                rest = &after[end + 1..];
            } else {
                return Err(format!(
                    "unexpected content in the DTD: {}",
                    rest.chars().take(20).collect::<String>()
                ));
            }
        }
    }

    /// One `<!ENTITY …>` declaration (after the keyword); returns what follows it.
    fn entity_declaration<'a>(&mut self, decl: &'a str) -> Result<&'a str, String> {
        let decl = decl.trim_start();
        if let Some(after) = decl.strip_prefix('%') {
            // A parameter entity: only the DTD itself can use one.
            return skip_declaration(after);
        }
        let name_end = decl
            .find(|c: char| c.is_whitespace())
            .ok_or("entity declaration without a value")?;
        let name = &decl[..name_end];
        let rest = decl[name_end..].trim_start();
        let Some(quote) = rest.chars().next().filter(|c| *c == '"' || *c == '\'') else {
            // SYSTEM / PUBLIC: an external entity, which is never fetched.
            return skip_declaration(rest);
        };
        let body = &rest[1..];
        let end = body
            .find(quote)
            .ok_or_else(|| format!("unterminated value for entity '{name}'"))?;
        let value = expand_char_refs(&body[..end])?;
        if value.contains('<') {
            return Err(format!(
                "entity '{name}' contains markup, which this reader does not expand"
            ));
        }
        self.declared.entry(name.to_string()).or_insert(value);
        let after = body[end + 1..].trim_start();
        let close = after
            .find('>')
            .ok_or_else(|| format!("unterminated declaration of entity '{name}'"))?;
        Ok(&after[close + 1..])
    }

    /// The replacement text of `name` before its own references are expanded
    /// (the five predefined entities included), charged to the budget.
    /// `None` for an undeclared entity or an exhausted budget; [`Self::exhausted`]
    /// tells the two apart.
    pub(crate) fn get(&self, name: &str) -> Option<&str> {
        let value = match name {
            "lt" => "<",
            "gt" => ">",
            "amp" => "&",
            "apos" => "'",
            "quot" => "\"",
            _ => self.declared.get(name)?.as_str(),
        };
        match self.budget.get().checked_sub(value.len()) {
            Some(budget) => {
                self.budget.set(budget);
                Some(value)
            }
            None => {
                // Spent: every later reference fails, and says why.
                self.budget.set(0);
                None
            }
        }
    }

    /// Whether the document has used up its replacement-text budget.
    pub(crate) fn exhausted(&self) -> bool {
        self.budget.get() == 0
    }

    /// Append the text an entity reference stands for (`name` without `&`
    /// and `;`) to `out`.
    pub(crate) fn expand_into(&self, name: &str, out: &mut String) -> Result<(), String> {
        self.expand_at(name, 0, out)
    }

    fn expand_at(&self, name: &str, depth: usize, out: &mut String) -> Result<(), String> {
        if depth > MAX_ENTITY_DEPTH {
            return Err(format!(
                "entity '{name}' nests more than {MAX_ENTITY_DEPTH} deep"
            ));
        }
        if let Some(c) = char_ref(name)? {
            out.push(c);
            return Ok(());
        }
        let value = self.get(name).ok_or_else(|| self.unresolved(name))?;
        if matches!(name, "lt" | "gt" | "amp" | "apos" | "quot") {
            out.push_str(value);
            return Ok(());
        }
        let mut rest = value;
        while let Some(amp) = rest.find('&') {
            out.push_str(&rest[..amp]);
            let after = &rest[amp + 1..];
            let semi = after
                .find(';')
                .ok_or_else(|| format!("entity '{name}' holds an unterminated reference"))?;
            self.expand_at(&after[..semi], depth + 1, out)?;
            rest = &after[semi + 1..];
        }
        out.push_str(rest);
        Ok(())
    }

    /// The error for a reference [`Self::get`] could not resolve.
    pub(crate) fn unresolved(&self, name: &str) -> String {
        if self.exhausted() {
            "entity expansion exceeds the document's budget".to_string()
        } else {
            format!("undeclared entity '&{name};'")
        }
    }
}

/// The character a character reference's name (`#38`, `#x26`) stands for;
/// `None` for an entity name.
fn char_ref(name: &str) -> Result<Option<char>, String> {
    let Some(num) = name.strip_prefix('#') else {
        return Ok(None);
    };
    let code = match num.strip_prefix('x') {
        Some(hex) => u32::from_str_radix(hex, 16),
        None => num.parse(),
    }
    .map_err(|_| format!("invalid character reference '&{name};'"))?;
    char::from_u32(code)
        .filter(|&c| c != '\0')
        .map(Some)
        .ok_or_else(|| format!("invalid character reference '&{name};'"))
}

/// Expand character references in an entity value, leaving entity
/// references for expansion at use (XML 1.0 §4.5).
fn expand_char_refs(value: &str) -> Result<String, String> {
    let mut out = String::with_capacity(value.len());
    let mut rest = value;
    while let Some(start) = rest.find("&#") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 1..];
        let semi = after
            .find(';')
            .ok_or("unterminated character reference in an entity value")?;
        out.push(char_ref(&after[..semi])?.expect("starts with '#'"));
        rest = &after[semi + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Skip a markup declaration (or processing instruction) whose `<!`/`<?`
/// may already have been consumed, honoring quoted strings; returns what
/// follows its closing `>`.
fn skip_declaration(decl: &str) -> Result<&str, String> {
    let mut quote = None;
    for (i, c) in decl.char_indices() {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '"' | '\'') => quote = Some(c),
            (None, '>') => return Ok(&decl[i + 1..]),
            _ => {}
        }
    }
    Err("unterminated declaration in the DTD".to_string())
}

#[cfg(test)]
mod tests {
    use super::Entities;

    fn expand(e: &Entities, name: &str) -> Result<String, String> {
        let mut out = String::new();
        e.expand_into(name, &mut out).map(|()| out)
    }

    #[test]
    fn reads_protege_style_declarations() {
        let mut e = Entities::new(1 << 20);
        e.declare(
            r#"rdf:RDF [
                <!-- namespaces -->
                <!ENTITY owl "http://www.w3.org/2002/07/owl#" >
                <!ENTITY xsd 'http://www.w3.org/2001/XMLSchema#'>
                <!ENTITY % pe "ignored">
                <!ENTITY ext SYSTEM "http://example.org/never-fetched">
                <!ENTITY nested "&owl;Thing">
                <!ENTITY amp2 "a&#38;#38;b">
                <!ENTITY owl "http://shadowed.example/">
                <!ATTLIST x y CDATA "z>">
            ]"#,
        )
        .unwrap();
        assert_eq!(e.get("owl"), Some("http://www.w3.org/2002/07/owl#"));
        assert_eq!(
            expand(&e, "nested").unwrap(),
            "http://www.w3.org/2002/07/owl#Thing"
        );
        // `&#38;#38;` is `&#38;` once declared, `&` once used.
        assert_eq!(expand(&e, "amp2").unwrap(), "a&b");
        assert_eq!(expand(&e, "#x41").unwrap(), "A");
        assert!(expand(&e, "ext").is_err());
        assert!(expand(&e, "pe").is_err());
    }

    #[test]
    fn expansion_is_bounded() {
        let mut e = Entities::new(10_000);
        let mut dtd = String::from("[<!ENTITY a0 \"lol\">");
        for i in 1..10 {
            let prev = format!("&a{};", i - 1);
            dtd.push_str(&format!("<!ENTITY a{i} \"{}\">", prev.repeat(10)));
        }
        dtd.push(']');
        e.declare(&dtd).unwrap();
        let err = expand(&e, "a9").unwrap_err();
        assert!(err.contains("budget"), "{err}");

        let mut deep = Entities::new(1 << 20);
        deep.declare("[<!ENTITY loop \"&loop;\">]").unwrap();
        assert!(expand(&deep, "loop").unwrap_err().contains("nests"));
    }
}
