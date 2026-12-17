//! The namespace bindings in force at each element.
//!
//! An `xmlns` value is an attribute value like any other, so entity and
//! character references in it are expanded before it binds: OWL documents
//! commonly declare `xmlns:vin="&vin;"` after `<!ENTITY vin "…">`. The parser
//! hands each element's declarations here already expanded, which is why this
//! resolver exists rather than the XML reader's own, which binds the raw text.

/// The namespace the `xml` prefix is bound to, always.
pub(crate) const XML_NS: &str = "http://www.w3.org/XML/1998/namespace";

/// What a qualified name's prefix resolves to.
pub(crate) enum Resolved<'n> {
    /// The namespace IRI.
    Bound(&'n str),
    /// No prefix, and no default namespace in force (or none applies, as for
    /// an attribute).
    Unbound,
    /// A prefix no element in scope declares.
    Unknown(String),
}

#[derive(Default)]
pub(crate) struct Namespaces {
    /// `(prefix, namespace)`, outermost first; the empty prefix is the
    /// default namespace, and an empty namespace undeclares the default.
    bindings: Vec<(String, String)>,
    /// The length of `bindings` before each open element's declarations.
    marks: Vec<usize>,
}

impl Namespaces {
    /// Enter an element that declares `decls`.
    pub(crate) fn open(&mut self, decls: Vec<(String, String)>) {
        self.marks.push(self.bindings.len());
        self.bindings.extend(decls);
    }

    /// Leave the innermost element.
    pub(crate) fn close(&mut self) {
        if let Some(mark) = self.marks.pop() {
            self.bindings.truncate(mark);
        }
    }

    fn lookup(&self, prefix: &str) -> Option<&str> {
        if prefix == "xml" {
            return Some(XML_NS);
        }
        self.bindings
            .iter()
            .rev()
            .find(|(p, _)| p == prefix)
            .map(|(_, ns)| ns.as_str())
    }

    fn prefixed<'q>(&self, prefix: &'q str, local: &'q str) -> (Resolved<'_>, &'q str) {
        match self.lookup(prefix) {
            Some(ns) => (Resolved::Bound(ns), local),
            None => (Resolved::Unknown(prefix.to_string()), local),
        }
    }

    /// An element name's namespace and local name. An unprefixed name takes
    /// the default namespace.
    pub(crate) fn element<'q>(&self, qname: &'q str) -> (Resolved<'_>, &'q str) {
        match qname.split_once(':') {
            Some((prefix, local)) => self.prefixed(prefix, local),
            None => match self.lookup("") {
                Some(ns) if !ns.is_empty() => (Resolved::Bound(ns), qname),
                _ => (Resolved::Unbound, qname),
            },
        }
    }

    /// An attribute name's namespace and local name. An unprefixed attribute
    /// has no namespace; the default namespace does not apply to it.
    pub(crate) fn attribute<'q>(&self, qname: &'q str) -> (Resolved<'_>, &'q str) {
        match qname.split_once(':') {
            Some((prefix, local)) => self.prefixed(prefix, local),
            None => (Resolved::Unbound, qname),
        }
    }

    /// Every binding in force, once per prefix (the innermost), in the order
    /// the prefixes were first declared. A default undeclared by `xmlns=""`
    /// is left out.
    pub(crate) fn in_scope(&self) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = Vec::new();
        for (prefix, ns) in &self.bindings {
            match out.iter_mut().find(|(p, _)| p == prefix) {
                Some(slot) => slot.1.clone_from(ns),
                None => out.push((prefix.clone(), ns.clone())),
            }
        }
        out.retain(|(prefix, ns)| !(prefix.is_empty() && ns.is_empty()));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bound<'a>(r: &(Resolved<'a>, &str)) -> Option<&'a str> {
        match r.0 {
            Resolved::Bound(ns) => Some(ns),
            _ => None,
        }
    }

    #[test]
    fn inner_declarations_shadow_and_end_with_their_element() {
        let mut ns = Namespaces::default();
        ns.open(vec![
            (String::new(), "urn:d#".into()),
            ("a".into(), "urn:a#".into()),
        ]);
        ns.open(vec![("a".into(), "urn:inner#".into())]);
        assert_eq!(bound(&ns.element("a:x")), Some("urn:inner#"));
        assert_eq!(bound(&ns.element("x")), Some("urn:d#"));
        assert!(matches!(ns.attribute("x").0, Resolved::Unbound));
        ns.close();
        assert_eq!(bound(&ns.element("a:x")), Some("urn:a#"));
        ns.open(vec![(String::new(), String::new())]);
        assert!(matches!(ns.element("x").0, Resolved::Unbound));
        assert_eq!(ns.in_scope(), vec![("a".to_string(), "urn:a#".to_string())]);
        ns.close();
        ns.close();
        assert!(matches!(ns.element("a:x").0, Resolved::Unknown(ref p) if p == "a"));
        assert_eq!(bound(&ns.attribute("xml:lang")), Some(XML_NS));
    }
}
