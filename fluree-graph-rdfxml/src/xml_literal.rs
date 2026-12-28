//! `rdf:parseType="Literal"` content as an `rdf:XMLLiteral` lexical form.
//!
//! The literal is the property element's content serialized as XML
//! (RDF/XML 1.2 §6.2.17): a top-level element of the literal declares every
//! namespace in scope where it appears in the document, since its meaning
//! cannot depend on the RDF/XML around it, and a nested one declares only
//! the bindings that differ from its parent's. Declarations come in document
//! order, then attributes as written; empty elements are written as
//! start/end pairs, and text and attribute values use the canonical escapes.
//!
//! The W3C suite pins this shape (`xml-canon-test001`: `<br />` under
//! `rdf:RDF` reads as `<br xmlns:rdf="…" xmlns:eg="…"></br>`); the tests that
//! expected only visibly used namespaces were withdrawn as implementation
//! dependent.

/// One prefix binding, as `(prefix, namespace)`; the empty prefix is the
/// default namespace.
pub(crate) type Binding = (String, String);

/// An attribute of a captured element: its qualified name as written and
/// its value.
pub(crate) struct CapturedAttr {
    pub qname: String,
    pub value: String,
}

/// The canonical text of a literal being read.
#[derive(Default)]
pub(crate) struct XmlLiteral {
    out: String,
    /// The bindings each open element of the literal declared.
    rendered: Vec<Vec<Binding>>,
    /// Qualified names of the open elements, for their end tags.
    open: Vec<String>,
}

impl XmlLiteral {
    /// Whether an element of the literal is open.
    pub(crate) fn depth(&self) -> usize {
        self.open.len()
    }

    /// The binding of `prefix` that the canonical output has in force.
    fn in_force(&self, prefix: &str) -> Option<&str> {
        self.rendered
            .iter()
            .rev()
            .flat_map(|scope| scope.iter())
            .find(|(p, _)| p == prefix)
            .map(|(_, ns)| ns.as_str())
    }

    /// Open an element. `in_scope` holds the bindings in force on it, in
    /// document order, and its own name's (the default namespace's, `""`
    /// when unbound, for an unprefixed name).
    pub(crate) fn start(&mut self, qname: &str, in_scope: Vec<Binding>, attrs: Vec<CapturedAttr>) {
        let mut declare: Vec<Binding> = Vec::new();
        for (prefix, ns) in in_scope {
            if prefix == "xml" || declare.iter().any(|(p, _)| *p == prefix) {
                continue;
            }
            let needed = match self.in_force(&prefix) {
                Some(current) => current != ns,
                // An unbound default namespace needs no `xmlns=""` until an
                // element of the literal has bound it.
                None => !ns.is_empty(),
            };
            if needed {
                declare.push((prefix, ns));
            }
        }

        self.out.push('<');
        self.out.push_str(qname);
        for (prefix, ns) in &declare {
            self.out.push_str(" xmlns");
            if !prefix.is_empty() {
                self.out.push(':');
                self.out.push_str(prefix);
            }
            self.out.push_str("=\"");
            escape_attr(ns, &mut self.out);
            self.out.push('"');
        }
        for attr in &attrs {
            self.out.push(' ');
            self.out.push_str(&attr.qname);
            self.out.push_str("=\"");
            escape_attr(&attr.value, &mut self.out);
            self.out.push('"');
        }
        self.out.push('>');
        self.rendered.push(declare);
        self.open.push(qname.to_string());
    }

    /// Close the innermost open element.
    pub(crate) fn end(&mut self) {
        if let Some(qname) = self.open.pop() {
            self.rendered.pop();
            self.out.push_str("</");
            self.out.push_str(&qname);
            self.out.push('>');
        }
    }

    /// Character data (already unescaped).
    pub(crate) fn text(&mut self, text: &str) {
        for c in text.chars() {
            match c {
                '&' => self.out.push_str("&amp;"),
                '<' => self.out.push_str("&lt;"),
                '>' => self.out.push_str("&gt;"),
                '\r' => self.out.push_str("&#xD;"),
                c => self.out.push(c),
            }
        }
    }

    /// A processing instruction, which canonical XML keeps.
    pub(crate) fn processing_instruction(&mut self, target: &str, content: &str) {
        self.out.push_str("<?");
        self.out.push_str(target);
        if !content.is_empty() {
            self.out.push(' ');
            self.out.push_str(content);
        }
        self.out.push_str("?>");
    }

    /// The lexical form.
    pub(crate) fn finish(self) -> String {
        self.out
    }
}

fn escape_attr(value: &str, out: &mut String) {
    for c in value.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '"' => out.push_str("&quot;"),
            '\t' => out.push_str("&#x9;"),
            '\n' => out.push_str("&#xA;"),
            '\r' => out.push_str("&#xD;"),
            c => out.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(p: &str, ns: &str) -> Binding {
        (p.to_string(), ns.to_string())
    }

    #[test]
    fn top_elements_declare_what_is_in_scope_nested_ones_what_changes() {
        let mut lit = XmlLiteral::default();
        lit.text("\n  ");
        lit.start(
            "html:h1",
            vec![
                b("rdf", "http://r/"),
                b("html", "http://h/"),
                b("html", "http://h/"),
            ],
            vec![],
        );
        lit.start(
            "b",
            vec![
                b("rdf", "http://r/"),
                b("html", "http://h/"),
                b("", "http://x/"),
            ],
            vec![],
        );
        lit.text("a<b & c>");
        lit.end();
        lit.start(
            "html:i",
            vec![b("rdf", "http://r/"), b("html", "http://h/")],
            vec![],
        );
        lit.end();
        lit.end();
        lit.start("br", vec![b("", "")], vec![]);
        lit.end();
        assert_eq!(
            lit.finish(),
            "\n  <html:h1 xmlns:rdf=\"http://r/\" xmlns:html=\"http://h/\">\
             <b xmlns=\"http://x/\">a&lt;b &amp; c&gt;</b><html:i></html:i></html:h1><br></br>"
        );
    }

    #[test]
    fn an_unbound_default_is_undeclared_only_under_a_bound_one() {
        let mut lit = XmlLiteral::default();
        lit.start("a", vec![b("", "http://x/")], vec![]);
        lit.start("c", vec![b("", "")], vec![]);
        lit.end();
        lit.end();
        assert_eq!(
            lit.finish(),
            "<a xmlns=\"http://x/\"><c xmlns=\"\"></c></a>"
        );
    }

    #[test]
    fn attributes_keep_their_order_and_canonical_escapes() {
        let mut lit = XmlLiteral::default();
        let attr = |qname: &str| CapturedAttr {
            qname: qname.into(),
            value: "v\"\n<&".into(),
        };
        lit.start(
            "z:e",
            vec![b("z", "http://z/")],
            vec![attr("z:k"), attr("plain")],
        );
        lit.end();
        assert_eq!(
            lit.finish(),
            "<z:e xmlns:z=\"http://z/\" z:k=\"v&quot;&#xA;&lt;&amp;\" plain=\"v&quot;&#xA;&lt;&amp;\"></z:e>"
        );
    }
}
