//! The reader on the documents OWL tooling writes, and on the ingest shape.
//!
//! Conformance to the RDF/XML grammar is the W3C suite's job
//! (`testsuite-sparql`, `rdf12_xml_reader`); these pin what that suite does
//! not: the DOCTYPE entities Protégé writes, collections as indexed list
//! items (what Turtle's `( … )` produces on ingest), and error positions.

use fluree_graph_ir::{CollectionStyle, Graph, GraphCollectorSink, Term};
use fluree_graph_rdfxml::{parse, parse_with_options, RdfXmlError, RdfXmlOptions};

const OWL: &str = "http://www.w3.org/2002/07/owl#";
const RDF: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";
const RDFS: &str = "http://www.w3.org/2000/01/rdf-schema#";

fn read(doc: &str) -> Graph {
    let mut sink = GraphCollectorSink::new();
    parse(doc, &mut sink).unwrap_or_else(|e| panic!("{e}"));
    sink.into_graph()
}

fn read_err(doc: &str) -> RdfXmlError {
    let mut sink = GraphCollectorSink::new();
    parse(doc, &mut sink).expect_err("the document is invalid")
}

fn has(graph: &Graph, s: &str, p: &str, o: &Term) -> bool {
    graph.iter().any(|t| {
        t.subject().as_iri() == Some(s) && t.predicate().as_iri() == Some(p) && t.object() == o
    })
}

/// A document shaped like a Protégé export: DOCTYPE entities, `xml:base`,
/// relative `rdf:about`, restrictions as nested anonymous nodes, and an
/// `owl:unionOf` collection.
const PROTEGE: &str = r##"<?xml version="1.0"?>
<!DOCTYPE rdf:RDF [
    <!ENTITY owl "http://www.w3.org/2002/07/owl#" >
    <!ENTITY xsd "http://www.w3.org/2001/XMLSchema#" >
    <!ENTITY rdfs "http://www.w3.org/2000/01/rdf-schema#" >
    <!ENTITY rdf "http://www.w3.org/1999/02/22-rdf-syntax-ns#" >
]>
<rdf:RDF xmlns="http://example.org/biod#"
     xml:base="http://example.org/biod"
     xmlns:rdfs="http://www.w3.org/2000/01/rdf-schema#"
     xmlns:owl="http://www.w3.org/2002/07/owl#"
     xmlns:xsd="http://www.w3.org/2001/XMLSchema#"
     xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#">
    <owl:Ontology rdf:about="http://example.org/biod"/>

    <!-- http://example.org/biod#hasCode -->
    <owl:DatatypeProperty rdf:about="#hasCode">
        <rdfs:range rdf:resource="&xsd;string"/>
        <rdfs:label xml:lang="en">has code</rdfs:label>
    </owl:DatatypeProperty>

    <owl:Class rdf:about="#VocabularyItem">
        <rdfs:subClassOf>
            <owl:Restriction>
                <owl:onProperty rdf:resource="#hasCode"/>
                <owl:cardinality rdf:datatype="&xsd;nonNegativeInteger">1</owl:cardinality>
            </owl:Restriction>
        </rdfs:subClassOf>
    </owl:Class>

    <owl:Class rdf:about="#Term">
        <owl:equivalentClass>
            <owl:Class>
                <owl:unionOf rdf:parseType="Collection">
                    <rdf:Description rdf:about="#VocabularyItem"/>
                    <rdf:Description rdf:about="&owl;Thing"/>
                </owl:unionOf>
            </owl:Class>
        </owl:equivalentClass>
    </owl:Class>

    <VocabularyItem rdf:about="#item-1">
        <hasCode>A1</hasCode>
    </VocabularyItem>
</rdf:RDF>
"##;

#[test]
fn reads_a_protege_export() {
    let g = read(PROTEGE);
    let biod = |l: &str| format!("http://example.org/biod#{l}");
    assert!(has(
        &g,
        &biod("hasCode"),
        &format!("{RDFS}range"),
        &Term::iri("http://www.w3.org/2001/XMLSchema#string")
    ));
    assert!(has(
        &g,
        &biod("hasCode"),
        &format!("{RDFS}label"),
        &Term::lang_string("has code", "en")
    ));
    assert!(has(
        &g,
        &biod("item-1"),
        &format!("{RDF}type"),
        &Term::iri(biod("VocabularyItem"))
    ));
    assert!(has(
        &g,
        &biod("item-1"),
        &biod("hasCode"),
        &Term::string("A1")
    ));
    // The union's members arrive as list items, in order, as Turtle's
    // `owl:unionOf ( :VocabularyItem owl:Thing )` does on ingest.
    let mut members: Vec<(i32, String)> = g
        .iter()
        .filter(|t| t.predicate().as_iri() == Some(&format!("{OWL}unionOf")))
        .map(|t| {
            (
                t.list_index().expect("a list item"),
                t.object().as_iri().unwrap().to_string(),
            )
        })
        .collect();
    members.sort();
    assert_eq!(
        members,
        vec![(0, biod("VocabularyItem")), (1, format!("{OWL}Thing"))]
    );
    // No rdf:first / rdf:rest cells on the ingest shape.
    assert!(!g
        .iter()
        .any(|t| t.predicate().as_iri() == Some(&format!("{RDF}first"))));
}

#[test]
fn spine_collections_are_rdf_lists() {
    let mut sink = GraphCollectorSink::new();
    let options = RdfXmlOptions::new().with_collections(CollectionStyle::Spine);
    parse_with_options(PROTEGE, &mut sink, &options).unwrap();
    let g = sink.into_graph();
    let first = format!("{RDF}first");
    assert_eq!(
        g.iter()
            .filter(|t| t.predicate().as_iri() == Some(&first))
            .count(),
        2
    );
}

#[test]
fn an_empty_collection_is_rdf_nil() {
    let g = read(
        r#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:ex="http://example.org/">
             <rdf:Description rdf:about="http://example.org/s">
               <ex:list rdf:parseType="Collection"/>
             </rdf:Description>
           </rdf:RDF>"#,
    );
    assert!(has(
        &g,
        "http://example.org/s",
        "http://example.org/list",
        &Term::iri(format!("{RDF}nil"))
    ));
}

#[test]
fn errors_name_the_line_they_were_found_on() {
    let err = read_err(
        "<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\"\n\
         \x20        xmlns:ex=\"http://example.org/\">\n\
         \x20 <rdf:Description rdf:about=\"http://example.org/s\">\n\
         \x20   <ex:p rdf:resource=\"http://example.org/o\" rdf:nodeID=\"x\"/>\n\
         \x20 </rdf:Description>\n\
         </rdf:RDF>",
    );
    assert_eq!(err.line(), 4, "{err}");
    assert!(err.to_string().contains("line 4"), "{err}");

    let malformed = read_err(
        "<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\">\n\n<oops></rdf:RDF>",
    );
    assert_eq!(malformed.line(), 3, "{malformed}");
}

#[test]
fn a_relative_reference_needs_a_base() {
    let doc = r##"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:ex="http://example.org/">
                   <rdf:Description rdf:about="#s"><ex:p>o</ex:p></rdf:Description>
                 </rdf:RDF>"##;
    let err = read_err(doc);
    assert!(err.to_string().contains("xml:base"), "{err}");

    let mut sink = GraphCollectorSink::new();
    let options = RdfXmlOptions::new().with_base("http://example.org/doc");
    parse_with_options(doc, &mut sink, &options).unwrap();
    let g = sink.into_graph();
    assert!(has(
        &g,
        "http://example.org/doc#s",
        "http://example.org/p",
        &Term::string("o")
    ));
}

#[test]
fn an_undeclared_entity_is_an_error() {
    let err = read_err(
        r#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:ex="http://example.org/">
             <rdf:Description rdf:about="&ex;s"/>
           </rdf:RDF>"#,
    );
    assert!(err.to_string().contains("ex"), "{err}");
}

#[test]
fn a_billion_laughs_dtd_fails_fast() {
    let mut dtd =
        String::from("<!DOCTYPE rdf:RDF [<!ENTITY a0 \"lollollollollollollollollollol\">");
    for i in 1..12 {
        dtd.push_str(&format!(
            "<!ENTITY a{i} \"{}\">",
            format!("&a{};", i - 1).repeat(10)
        ));
    }
    dtd.push_str("]>");
    let doc = format!(
        "{dtd}<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\" xmlns:ex=\"http://example.org/\">\
         <rdf:Description rdf:about=\"http://example.org/s\"><ex:p>&a11;</ex:p></rdf:Description></rdf:RDF>"
    );
    let started = std::time::Instant::now();
    let err = read_err(&doc);
    assert!(err.to_string().contains("budget"), "{err}");
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
}

#[test]
fn literals_follow_xml_lang_and_datatype_scoping() {
    let g = read(
        r#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:ex="http://example.org/"
                    xml:lang="en">
             <rdf:Description rdf:about="http://example.org/s" ex:attr="a">
               <ex:plain>p</ex:plain>
               <ex:fr xml:lang="fr">f</ex:fr>
               <ex:none xml:lang="">n</ex:none>
               <ex:typed rdf:datatype="http://www.w3.org/2001/XMLSchema#integer">7</ex:typed>
               <ex:esc>a &amp; b &#x41;</ex:esc>
             </rdf:Description>
           </rdf:RDF>"#,
    );
    let s = "http://example.org/s";
    assert!(has(
        &g,
        s,
        "http://example.org/attr",
        &Term::lang_string("a", "en")
    ));
    assert!(has(
        &g,
        s,
        "http://example.org/plain",
        &Term::lang_string("p", "en")
    ));
    assert!(has(
        &g,
        s,
        "http://example.org/fr",
        &Term::lang_string("f", "fr")
    ));
    assert!(has(&g, s, "http://example.org/none", &Term::string("n")));
    assert!(has(
        &g,
        s,
        "http://example.org/esc",
        &Term::lang_string("a & b A", "en")
    ));
    assert!(g.iter().any(|t| {
        t.predicate().as_iri() == Some("http://example.org/typed")
            && t.object()
                .as_literal()
                .is_some_and(|(_, dt, _)| dt.as_iri() == "http://www.w3.org/2001/XMLSchema#integer")
    }));
}

/// A document cut off before its elements close is an error, not the
/// statements read before the cut.
#[test]
fn a_truncated_document_is_an_error() {
    let head = "<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\" \
                xmlns:ex=\"http://example.org/\">\n\
                <rdf:Description rdf:about=\"http://example.org/s\"><ex:p>v</ex:p>";
    for doc in [
        head.to_string(),
        format!("{head}</rdf:Description>"),
        format!("{head}\n<ex:q>"),
    ] {
        let err = read_err(&doc);
        assert!(err.to_string().contains("truncated"), "{doc}: {err}");
        assert_eq!(err.line(), doc.lines().count(), "{doc}: {err}");
    }
    // The whole document reads.
    let g = read(&format!("{head}</rdf:Description></rdf:RDF>"));
    assert!(has(
        &g,
        "http://example.org/s",
        "http://example.org/p",
        &Term::string("v")
    ));
}

/// A namespace declared through an entity, as the OWL Guide's wine and food
/// ontologies write theirs, binds the entity's value, not the reference.
#[test]
fn namespace_declarations_expand_entities() {
    let doc = r#"<?xml version="1.0"?>
<!DOCTYPE rdf:RDF [
  <!ENTITY vin "http://example.org/wine#">
  <!ENTITY rdf "http://www.w3.org/1999/02/22-rdf-syntax-ns#">
]>
<rdf:RDF xmlns="&vin;" xmlns:vin="&vin;" xmlns:rdf="&rdf;">
  <Wine rdf:about="&vin;Merlot"><vin:color>red</vin:color></Wine>
</rdf:RDF>"#;
    let g = read(doc);
    let merlot = "http://example.org/wine#Merlot";
    assert!(
        has(
            &g,
            merlot,
            &format!("{RDF}type"),
            &Term::iri("http://example.org/wine#Wine")
        ),
        "{g:?}"
    );
    assert!(
        has(
            &g,
            merlot,
            "http://example.org/wine#color",
            &Term::string("red")
        ),
        "{g:?}"
    );
    assert_eq!(g.len(), 2, "{g:?}");

    // An entity the document never declares is an error, as in any value.
    let err = read_err(
        "<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\" \
         xmlns:ex=\"&nope;\"/>",
    );
    assert!(err.to_string().contains("nope"), "{err}");
}

/// `xml:lang` must be a language tag: a graph holding anything else could
/// not be written back out as Turtle, N-Quads, JSON-LD or RDF/XML.
#[test]
fn an_xml_lang_that_is_no_language_tag_is_an_error() {
    let doc = |lang: &str| {
        format!(
            "<rdf:RDF xmlns:rdf=\"{RDF}\" xmlns:ex=\"http://example.org/\">\n\
             <rdf:Description rdf:about=\"http://example.org/s\">\n\
             <ex:p xml:lang=\"{lang}\">v</ex:p></rdf:Description></rdf:RDF>"
        )
    };
    let err = read_err(&doc("en_US"));
    assert!(err.to_string().contains("en_US"), "{err}");
    assert_eq!(err.line(), 3, "{err}");
    let g = read(&doc("en-US"));
    assert!(has(
        &g,
        "http://example.org/s",
        "http://example.org/p",
        &Term::lang_string("v", "en-US")
    ));
}
