//! RDF/XML writer (`application/rdf+xml`).
//!
//! RDF/XML writes each predicate as an element name: a namespace prefix and
//! an XML `NCName`. A predicate is split at a declared prefix when its
//! remainder is an `NCName`, and otherwise at its longest `NCName` suffix, so
//! the only predicates the writer refuses are those the format cannot
//! express (an IRI ending in a digit after a `/`, such as `…/p/2024`).
//!
//! What it writes reads back, with `fluree-graph-rdfxml`, to the same graph:
//!
//! - a collection (a chain of `rdf:first`/`rdf:rest` cells) whose items are
//!   all nodes as `rdf:parseType="Collection"`, and any other as its cells;
//! - a directional language tag (`ar--rtl`) as `xml:lang` plus `its:dir`;
//! - an RDF 1.2 reifier of a triple as `rdf:annotation` /
//!   `rdf:annotationNodeID`, and a triple-term value as
//!   `rdf:parseType="Triple"`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;

use fluree_graph_ir::datatype::iri as dt_iri;
use fluree_graph_ir::syntax::{is_lang_tag, is_ncname, ncname_suffix_start};
use fluree_graph_ir::{push_canonical_xsd_double, Graph, LiteralValue, Term, Triple};
use fluree_vocab::rdf;

use crate::collections::Collections;
use crate::xml_escape::{escape_attr_into, escape_text_into};
use crate::PrefixMap;

const RDF_NS: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";
const ITS_NS: &str = "http://www.w3.org/2005/11/its";

/// Why a graph cannot be written as RDF/XML.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RdfXmlUnwritable(pub String);

impl std::fmt::Display for RdfXmlUnwritable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RdfXmlUnwritable {}

type Result<T> = std::result::Result<T, RdfXmlUnwritable>;

fn unwritable<T>(message: impl Into<String>) -> Result<T> {
    Err(RdfXmlUnwritable(message.into()))
}

/// Write `graph` as an RDF/XML document. A namespace `prefixes` names is
/// declared with that prefix; the others are `ns0`, `ns1`, ….
pub fn format_rdf_xml(graph: &Graph, prefixes: &PrefixMap) -> Result<String> {
    let mut reifiers = graph.reifiers_by_triple();
    let lists = Lists::of(graph, &reifiers);
    let names = Names::of(graph, prefixes)?;

    let mut out = String::with_capacity(graph.len() * 96 + 256);
    out.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<rdf:RDF");
    for (ns, prefix) in names.declared() {
        out.push_str("\n    xmlns:");
        out.push_str(prefix);
        out.push_str("=\"");
        escape_attr_into(ns, &mut out);
        out.push('"');
    }
    if names.directional {
        out.push_str("\n    xmlns:its=\"");
        out.push_str(ITS_NS);
        out.push_str("\" its:version=\"2.0\"");
    }
    // A reader honours `its:dir` and `rdf:parseType="Triple"` only under an
    // `rdf:version`; without one the document reads as RDF 1.1.
    if names.directional || names.triple_terms {
        out.push_str("\n    rdf:version=\"1.2\"");
    }
    out.push_str(">\n");

    let triples = graph.triples();
    let mut start = 0;
    while start < triples.len() {
        let subject = triples[start].subject();
        let end = start
            + triples[start..]
                .iter()
                .take_while(|t| t.subject() == subject)
                .count();
        if !lists.cells.contains(subject) {
            out.push_str("  <rdf:Description");
            push_node_attr(subject, "about", &mut out)?;
            out.push_str(">\n");
            for triple in &triples[start..end] {
                match reifiers.remove(triple) {
                    Some(rs) => {
                        for r in rs {
                            write_property(triple, Some(r), &names, &lists, 2, &mut out)?;
                        }
                    }
                    None => write_property(triple, None, &names, &lists, 2, &mut out)?,
                }
            }
            out.push_str("  </rdf:Description>\n");
        }
        start = end;
    }
    if !reifiers.is_empty() {
        return unwritable("RDF/XML cannot express a reifier whose triple is not in the graph");
    }
    out.push_str("</rdf:RDF>\n");
    Ok(out)
}

/// The collections written as `rdf:parseType="Collection"`: chains of cells
/// whose items are all nodes, none of them another collection's head.
struct Lists<'g> {
    heads: HashMap<&'g Term, Vec<&'g Term>>,
    /// Every cell of those chains; their own triples are not written.
    cells: HashSet<&'g Term>,
}

impl<'g> Lists<'g> {
    fn of(graph: &'g Graph, reifiers: &HashMap<&'g Triple, Vec<&'g Term>>) -> Self {
        let folded = Collections::of(graph, reifiers, &HashSet::new());
        let rest: HashMap<&Term, &Term> = graph
            .triples()
            .iter()
            .filter(|t| t.predicate().as_iri() == Some(dt_iri::RDF_REST))
            .filter(|t| folded.cells.contains(t.subject()))
            .map(|t| (t.subject(), t.object()))
            .collect();
        let mut heads = HashMap::new();
        let mut cells = HashSet::new();
        for (head, items) in &folded.heads {
            let nodes = items.iter().all(|item| {
                matches!(item, Term::Iri(_) | Term::BlankNode(_))
                    && !folded.heads.contains_key(item)
            });
            if !nodes {
                continue;
            }
            let mut at = *head;
            while at.as_iri() != Some(dt_iri::RDF_NIL) {
                cells.insert(at);
                match rest.get(at) {
                    Some(next) => at = next,
                    None => break,
                }
            }
            heads.insert(*head, items.clone());
        }
        Self { heads, cells }
    }
}

/// Each predicate's element name, and the namespaces they declare.
struct Names<'g> {
    /// Predicate IRI → (prefix, local name).
    qnames: HashMap<&'g str, (String, &'g str)>,
    /// Namespace → prefix.
    prefixes: BTreeMap<String, String>,
    /// Whether a literal has a base direction, which `its:dir` carries.
    directional: bool,
    /// Whether a value is a triple term (`rdf:parseType="Triple"`).
    triple_terms: bool,
}

impl<'g> Names<'g> {
    fn of(graph: &'g Graph, declared: &PrefixMap) -> Result<Self> {
        // Declared prefixes that can name an XML namespace.
        let usable: Vec<(&str, &str)> = declared
            .iter()
            .filter(|(p, ns)| {
                is_ncname(p) && !p.to_ascii_lowercase().starts_with("xml") && !ns.is_empty()
            })
            // `rdf` names only its own namespace, and `its` is the writer's
            // for a directional literal's `its:dir`: a predicate under a
            // declared `its` would add a second `xmlns:its` to the root.
            .filter(|(p, ns)| (*p != "rdf" || *ns == RDF_NS) && *p != "its")
            .collect();
        let taken: HashSet<&str> = usable.iter().map(|(p, _)| *p).collect();
        let mut names = Names {
            qnames: HashMap::new(),
            prefixes: BTreeMap::from([(RDF_NS.to_string(), "rdf".to_string())]),
            directional: false,
            triple_terms: false,
        };
        let mut next = 0usize;
        let reified = graph.reifications().iter().map(|r| &r.triple);
        // In document order, so generated prefixes number as namespaces appear.
        for t in graph.triples().iter().chain(reified) {
            if let Term::TripleTerm(parts) = t.object() {
                names.triple_terms = true;
                names.term_triple(parts, &usable, &taken, &mut next)?;
            }
            if let Term::Literal {
                language: Some(lang),
                ..
            } = t.object()
            {
                if !is_lang_tag(lang) {
                    return unwritable(format!("language tag {lang:?} cannot be written"));
                }
                names.directional |= rdf::split_base_direction(lang).1.is_some();
            }
            let Some(iri) = t.predicate().as_iri() else {
                return unwritable("RDF/XML requires IRI predicates");
            };
            names.add(iri, &usable, &taken, &mut next)?;
        }
        Ok(names)
    }

    fn term_triple(
        &mut self,
        parts: &'g [Term; 3],
        usable: &[(&str, &str)],
        taken: &HashSet<&str>,
        next: &mut usize,
    ) -> Result<()> {
        let Some(iri) = parts[1].as_iri() else {
            return unwritable("RDF/XML requires IRI predicates");
        };
        self.add(iri, usable, taken, next)?;
        match &parts[2] {
            Term::TripleTerm(inner) => self.term_triple(inner, usable, taken, next),
            Term::Literal {
                language: Some(lang),
                ..
            } => {
                self.directional |= rdf::split_base_direction(lang).1.is_some();
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn add(
        &mut self,
        iri: &'g str,
        usable: &[(&str, &str)],
        taken: &HashSet<&str>,
        next: &mut usize,
    ) -> Result<()> {
        if self.qnames.contains_key(iri) {
            return Ok(());
        }
        // The longest declared namespace that leaves a name; else the
        // longest name the IRI ends with.
        let declared = usable
            .iter()
            .filter(|(_, ns)| {
                iri.len() > ns.len() && iri.starts_with(ns) && is_ncname(&iri[ns.len()..])
            })
            .max_by_key(|(_, ns)| ns.len());
        let (ns, local, prefix) = match declared {
            Some((prefix, ns)) => (*ns, &iri[ns.len()..], Some(*prefix)),
            None => {
                let Some(at) = ncname_suffix_start(iri).filter(|&at| at > 0) else {
                    return unwritable(format!(
                        "RDF/XML cannot write the predicate <{iri}>: no suffix of it is an XML \
                         name, so it cannot be an element name. Use Turtle, N-Triples or JSON-LD"
                    ));
                };
                (&iri[..at], &iri[at..], None)
            }
        };
        let prefix = match self.prefixes.get(ns) {
            Some(prefix) => prefix.clone(),
            None => {
                let prefix = match prefix
                    .or_else(|| usable.iter().find(|(_, n)| *n == ns).map(|(p, _)| *p))
                {
                    Some(prefix) => prefix.to_string(),
                    None => loop {
                        let candidate = format!("ns{next}");
                        *next += 1;
                        if !taken.contains(candidate.as_str()) {
                            break candidate;
                        }
                    },
                };
                self.prefixes.insert(ns.to_string(), prefix.clone());
                prefix
            }
        };
        self.qnames.insert(iri, (prefix, local));
        Ok(())
    }

    /// The namespace declarations, `rdf` first, then by prefix.
    fn declared(&self) -> Vec<(&str, &str)> {
        let mut out: Vec<(&str, &str)> = self
            .prefixes
            .iter()
            .map(|(ns, p)| (ns.as_str(), p.as_str()))
            .collect();
        out.sort_by_key(|(_, p)| (*p != "rdf", *p));
        out
    }

    fn qname(&self, iri: &str) -> Result<(&str, &str)> {
        self.qnames
            .get(iri)
            .map(|(p, l)| (p.as_str(), *l))
            .ok_or_else(|| RdfXmlUnwritable(format!("no RDF/XML name for <{iri}>")))
    }
}

fn indent(depth: usize, out: &mut String) {
    for _ in 0..depth {
        out.push_str("  ");
    }
}

/// `rdf:nodeID` takes an XML name. A label that is not one (ids minted by
/// old imports contain `/` and `:`, and a Turtle label may start with a
/// digit) is hex-encoded behind an `x`, as the Turtle and N-Triples writers
/// do.
fn push_node_id(label: &str, out: &mut String) {
    if is_ncname(label) {
        out.push_str(label);
    } else {
        out.push('x');
        for b in label.bytes() {
            let _ = write!(out, "{b:02x}");
        }
    }
}

/// ` rdf:<iri_attr>="…"` for an IRI, ` rdf:nodeID="…"` for a blank node.
fn push_node_attr(term: &Term, iri_attr: &str, out: &mut String) -> Result<()> {
    match term {
        // A stored blank node comes back as a `_:`-prefixed IRI.
        Term::Iri(iri) if iri.starts_with("_:") => {
            out.push_str(" rdf:nodeID=\"");
            push_node_id(&iri[2..], out);
        }
        Term::Iri(iri) => {
            out.push_str(" rdf:");
            out.push_str(iri_attr);
            out.push_str("=\"");
            escape_attr_into(iri, out);
        }
        Term::BlankNode(id) => {
            out.push_str(" rdf:nodeID=\"");
            push_node_id(id.as_str(), out);
        }
        Term::Literal { .. } | Term::TripleTerm(_) => {
            return unwritable("an RDF/XML node cannot be a literal or a triple term")
        }
    }
    out.push('"');
    Ok(())
}

fn write_property(
    triple: &Triple,
    reifier: Option<&Term>,
    names: &Names<'_>,
    lists: &Lists<'_>,
    depth: usize,
    out: &mut String,
) -> Result<()> {
    let p = triple.predicate().as_iri().unwrap_or_default();
    write_predicate_object(p, triple.object(), reifier, names, lists, depth, out)
}

fn write_predicate_object(
    predicate: &str,
    object: &Term,
    reifier: Option<&Term>,
    names: &Names<'_>,
    lists: &Lists<'_>,
    depth: usize,
    out: &mut String,
) -> Result<()> {
    let (prefix, local) = names.qname(predicate)?;
    indent(depth, out);
    out.push('<');
    out.push_str(prefix);
    out.push(':');
    out.push_str(local);
    if let Some(r) = reifier {
        match r {
            Term::Iri(iri) if !iri.starts_with("_:") => {
                out.push_str(" rdf:annotation=\"");
                escape_attr_into(iri, out);
                out.push('"');
            }
            Term::Iri(_) | Term::BlankNode(_) => {
                out.push_str(" rdf:annotationNodeID=\"");
                match r {
                    Term::Iri(iri) => push_node_id(&iri[2..], out),
                    Term::BlankNode(id) => push_node_id(id.as_str(), out),
                    _ => unreachable!(),
                }
                out.push('"');
            }
            Term::Literal { .. } | Term::TripleTerm(_) => {
                return unwritable("a reifier cannot be a literal or a triple term")
            }
        }
    }
    let end_tag = |out: &mut String| {
        out.push_str("</");
        out.push_str(prefix);
        out.push(':');
        out.push_str(local);
        out.push_str(">\n");
    };

    if let Some(items) = lists.heads.get(object) {
        out.push_str(" rdf:parseType=\"Collection\">\n");
        for item in items {
            indent(depth + 1, out);
            out.push_str("<rdf:Description");
            push_node_attr(item, "about", out)?;
            out.push_str("/>\n");
        }
        indent(depth, out);
        end_tag(out);
        return Ok(());
    }

    match object {
        Term::Iri(_) | Term::BlankNode(_) => {
            push_node_attr(object, "resource", out)?;
            out.push_str("/>\n");
        }
        Term::TripleTerm(parts) => {
            out.push_str(" rdf:parseType=\"Triple\">\n");
            indent(depth + 1, out);
            out.push_str("<rdf:Description");
            push_node_attr(&parts[0], "about", out)?;
            out.push_str(">\n");
            let inner = parts[1].as_iri().unwrap_or_default();
            write_predicate_object(inner, &parts[2], None, names, lists, depth + 2, out)?;
            indent(depth + 1, out);
            out.push_str("</rdf:Description>\n");
            indent(depth, out);
            end_tag(out);
        }
        Term::Literal {
            value,
            datatype,
            language,
        } => {
            if let Some(lang) = language {
                let (lang, dir) = rdf::split_base_direction(lang);
                out.push_str(" xml:lang=\"");
                escape_attr_into(lang, out);
                out.push('"');
                if let Some(dir) = dir {
                    out.push_str(" its:dir=\"");
                    escape_attr_into(dir, out);
                    out.push('"');
                }
            } else if !datatype.is_xsd_string() {
                out.push_str(" rdf:datatype=\"");
                escape_attr_into(datatype.as_iri(), out);
                out.push('"');
            }
            out.push('>');
            match value {
                LiteralValue::String(s) | LiteralValue::Json(s) => escape_text_into(s, out),
                // Numbers and booleans have nothing to escape.
                LiteralValue::Boolean(b) => out.push_str(if *b { "true" } else { "false" }),
                LiteralValue::Integer(i) => {
                    let _ = write!(out, "{i}");
                }
                LiteralValue::Double(d) => push_canonical_xsd_double(out, *d),
            }
            end_tag(out);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_graph_ir::{Datatype, GraphCollectorSink};
    use std::collections::BTreeMap;

    const EX: &str = "http://example.org/";

    fn ex(local: &str) -> Term {
        Term::iri(format!("{EX}{local}"))
    }

    fn write(graph: &Graph) -> String {
        format_rdf_xml(graph, &PrefixMap::default()).unwrap()
    }

    /// `xml` read back with the RDF/XML reader's conformant shape.
    fn read(xml: &str) -> Graph {
        let mut sink = GraphCollectorSink::new();
        let options = fluree_graph_rdfxml::RdfXmlOptions::new()
            .with_collections(fluree_graph_ir::CollectionStyle::Spine);
        fluree_graph_rdfxml::parse_with_options(xml, &mut sink, &options)
            .unwrap_or_else(|e| panic!("{e}\n{xml}"));
        sink.into_graph()
    }

    fn isomorphic(a: &Graph, b: &Graph) -> bool {
        let canon = |g: &Graph| {
            let mut ds = fluree_graph_ir::Dataset::new();
            for t in g.iter() {
                ds.add_quad(
                    t.subject().clone(),
                    t.predicate().clone(),
                    t.object().clone(),
                    None,
                );
            }
            crate::canon::canonicalize(&ds, &crate::canon::CanonicalizeOptions::default())
                .map(|c| c.nquads)
                .unwrap()
        };
        canon(a) == canon(b)
    }

    #[test]
    fn predicates_split_at_their_longest_name() {
        // #2228: each of these used to be refused.
        let mut g = Graph::new();
        g.add(Triple::new(
            Term::iri("urn:x:s"),
            Term::iri("urn:x:hasName"),
            Term::string("n"),
        ));
        g.add(Triple::new(ex("s"), ex("2024Revenue"), Term::integer(1)));
        g.add(Triple::new(ex("s"), ex("näme"), Term::string("n")));
        g.add(Triple::new(
            ex("s"),
            Term::iri("http://example.org/a#b/c"),
            ex("o"),
        ));
        let xml = write(&g);
        assert!(xml.contains("=\"http://example.org/2024\""), "{xml}");
        assert!(xml.contains(":hasName>n<"), "{xml}");
        assert!(xml.contains(":Revenue rdf:datatype="), "{xml}");
        assert!(xml.contains(":näme>"), "{xml}");
        // RDF 1.1 content announces no version.
        assert!(!xml.contains("rdf:version"), "{xml}");
        assert!(isomorphic(&g, &read(&xml)), "{xml}");
    }

    /// `its` is the writer's, for `its:dir`: a declared `its` prefix is not
    /// used, so the root declares `xmlns:its` once.
    #[test]
    fn a_declared_its_prefix_leaves_its_to_base_direction() {
        let mut g = Graph::new();
        g.add(Triple::new(
            ex("s"),
            Term::iri("http://other.example/its/p"),
            Term::lang_string("مرحبا", "ar--rtl"),
        ));
        let prefixes = PrefixMap::from_context(&serde_json::json!({
            "its": "http://other.example/its/"
        }));
        let xml = format_rdf_xml(&g, &prefixes).unwrap();
        assert_eq!(xml.matches("xmlns:its=").count(), 1, "{xml}");
        assert!(xml.contains("xml:lang=\"ar\" its:dir=\"rtl\""), "{xml}");
        assert!(isomorphic(&g, &read(&xml)), "{xml}");
    }

    #[test]
    fn refuses_only_what_the_format_cannot_name() {
        let mut g = Graph::new();
        g.add(Triple::new(
            ex("s"),
            Term::iri("http://example.org/p/2024"),
            ex("o"),
        ));
        let err = format_rdf_xml(&g, &PrefixMap::default()).unwrap_err();
        assert!(err.0.contains("http://example.org/p/2024"), "{err}");
    }

    #[test]
    fn declared_prefixes_name_their_namespaces() {
        let mut g = Graph::new();
        g.add(Triple::new(ex("s"), ex("name"), Term::string("n")));
        g.add(Triple::new(
            ex("s"),
            Term::iri("http://other.example/v"),
            Term::string("v"),
        ));
        let prefixes = PrefixMap::from_map(BTreeMap::from([
            ("ex".to_string(), EX.to_string()),
            ("ns0".to_string(), "http://unused.example/".to_string()),
        ]));
        let xml = format_rdf_xml(&g, &prefixes).unwrap();
        assert!(xml.contains("xmlns:ex=\"http://example.org/\""), "{xml}");
        assert!(xml.contains("<ex:name>n</ex:name>"), "{xml}");
        // A generated prefix never takes a declared one's name.
        assert!(xml.contains("xmlns:ns1=\"http://other.example/\""), "{xml}");
        assert!(isomorphic(&g, &read(&xml)));
    }

    #[test]
    fn collections_of_nodes_use_parse_type_collection() {
        let mut sink = GraphCollectorSink::new();
        let ttl = "@prefix ex: <http://example.org/> .\n\
                   ex:c ex:unionOf ( ex:a ex:b [ ex:p 1 ] ) ; ex:lits ( 1 2 ) ; ex:none () .";
        let options = fluree_graph_turtle::ParserOptions::conformant();
        fluree_graph_turtle::parse_with_options(ttl, &mut sink, options).unwrap();
        let g = sink.into_graph();
        let xml = write(&g);
        assert_eq!(
            xml.matches("rdf:parseType=\"Collection\"").count(),
            1,
            "{xml}"
        );
        // A list of literals keeps its cells.
        assert!(xml.contains("<rdf:first rdf:datatype="), "{xml}");
        assert!(isomorphic(&g, &read(&xml)), "{xml}");
    }

    #[test]
    fn directional_language_tags_use_its_dir() {
        let mut g = Graph::new();
        g.add(Triple::new(
            ex("s"),
            ex("label"),
            Term::lang_string("مرحبا", "ar--rtl"),
        ));
        let xml = write(&g);
        assert!(xml.contains("xml:lang=\"ar\" its:dir=\"rtl\""), "{xml}");
        assert!(xml.contains("xmlns:its="), "{xml}");
        assert!(xml.contains("rdf:version=\"1.2\""), "{xml}");
        assert!(isomorphic(&g, &read(&xml)), "{xml}");
    }

    #[test]
    fn triple_terms_and_reifiers_round_trip() {
        let mut g = Graph::new();
        g.add(Triple::new(
            ex("claim"),
            ex("states"),
            Term::triple(
                ex("a"),
                ex("knows"),
                Term::typed("2", Datatype::xsd_integer()),
            ),
        ));
        g.add(Triple::new(ex("a"), ex("knows"), ex("b")));
        g.add_reification(ex("a"), ex("knows"), ex("b"), ex("r1"));
        let xml = write(&g);
        assert!(xml.contains("rdf:parseType=\"Triple\""), "{xml}");
        assert!(xml.contains("rdf:version=\"1.2\""), "{xml}");
        assert!(
            xml.contains("rdf:annotation=\"http://example.org/r1\""),
            "{xml}"
        );
        let mut sink = GraphCollectorSink::new();
        fluree_graph_rdfxml::parse(&xml, &mut sink).unwrap();
        let back = sink.into_graph();
        assert_eq!(back.len(), 2, "{xml}");
        assert_eq!(back.reifications().len(), 1, "{xml}");
    }

    #[test]
    fn blank_node_labels_become_node_ids() {
        let mut g = Graph::new();
        g.add(Triple::new(Term::blank("0"), ex("p"), Term::iri("_:fdb-2")));
        let xml = write(&g);
        assert!(xml.contains("rdf:nodeID=\"x30\""), "{xml}");
        assert!(xml.contains("rdf:nodeID=\"fdb-2\"/>"), "{xml}");
    }
    /// Carried over from the writer this one replaced: one property element
    /// per reifier, and a legacy label (not an XML name) encoded the same way
    /// in `rdf:annotationNodeID` as in the `rdf:nodeID` that describes it.
    #[test]
    fn reifiers_use_annotation_attributes() {
        let mut g = Graph::new();
        g.add(Triple::new(ex("alice"), ex("knows"), ex("bob")));
        g.add(Triple::new(ex("alice"), ex("age"), Term::integer(42)));
        g.add_reification(ex("alice"), ex("knows"), ex("bob"), ex("claim"));
        g.add_reification(ex("alice"), ex("knows"), ex("bob"), Term::blank("r1"));
        g.add_reification(
            ex("alice"),
            ex("age"),
            Term::integer(42),
            Term::iri("_:fdb-9"),
        );
        g.canonicalize();
        let xml = write(&g);
        assert_eq!(
            xml.matches("rdf:resource=\"http://example.org/bob\"")
                .count(),
            2,
            "{xml}"
        );
        assert!(
            xml.contains(r#"rdf:annotation="http://example.org/claim""#),
            "{xml}"
        );
        assert!(xml.contains(r#"rdf:annotationNodeID="r1""#), "{xml}");
        assert!(xml.contains(r#"rdf:annotationNodeID="fdb-9""#), "{xml}");

        let mut legacy = Graph::new();
        legacy.add(Triple::new(ex("alice"), ex("knows"), ex("bob")));
        legacy.add(Triple::new(
            Term::iri("_:old/ledger:1"),
            ex("source"),
            ex("hr"),
        ));
        legacy.add_reification(
            ex("alice"),
            ex("knows"),
            ex("bob"),
            Term::iri("_:old/ledger:1"),
        );
        legacy.canonicalize();
        let xml = write(&legacy);
        assert!(
            xml.contains(r#"rdf:annotationNodeID="x6f6c642f6c65646765723a31""#),
            "{xml}"
        );
        assert!(
            xml.contains(r#"<rdf:Description rdf:nodeID="x6f6c642f6c65646765723a31">"#),
            "{xml}"
        );

        let mut orphan = Graph::new();
        orphan.add_reification(ex("a"), ex("p"), ex("b"), ex("r"));
        assert!(format_rdf_xml(&orphan, &PrefixMap::default()).is_err());
    }
}
