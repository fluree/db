//! SPARQL Service Description: the RDF a SPARQL query endpoint returns for a
//! `GET` with no query (SPARQL 1.1 Service Description §2, and the SPARQL 1.2
//! draft's versioned languages).

use super::config::{FormatterConfig, OutputFormat};
use super::{FormatError, Result};
use fluree_graph_format::{
    format_jsonld, format_ntriples, format_rdf_xml, format_turtle, JsonLdFormatConfig, PrefixMap,
};
use fluree_graph_ir::{Graph, Term};

const SD: &str = "http://www.w3.org/ns/sparql-service-description#";
const FORMATS: &str = "http://www.w3.org/ns/formats/";
const SPARQL: &str = "http://www.w3.org/ns/sparql#";
const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";

/// Result formats the query routes negotiate.
const RESULT_FORMATS: [&str; 8] = [
    "SPARQL_Results_JSON",
    "SPARQL_Results_XML",
    "SPARQL_Results_CSV",
    "SPARQL_Results_TSV",
    "JSON-LD",
    "Turtle",
    "N-Triples",
    "RDF_XML",
];

/// The service description of the SPARQL query endpoint at `endpoint` (an
/// absolute IRI), serialized as `config`'s graph format.
///
/// It claims the SPARQL query language at versions 1.0 through 1.2 (SPARQL
/// 1.2's unversioned `sd:SPARQLQuery` with `sd:supportedVersion`, plus 1.1's
/// `sd:SPARQL11Query` for older clients), the result formats above, and simple
/// entailment, since reasoning is opt-in per query. Its one `sd:feature` is
/// `sd:UnionDefaultGraph`, claimed when `union_default_graph` says a query
/// that names no dataset reads the union of the named graphs (a ledger's
/// `f:unionDefaultGraph`); Fluree has no empty named graph to claim
/// `sd:EmptyGraphs` for.
pub fn sparql_service_description(
    endpoint: &str,
    union_default_graph: bool,
    config: &FormatterConfig,
) -> Result<String> {
    let service = Term::blank("service");
    let sd = |local: &str| Term::iri(format!("{SD}{local}"));
    let mut graph = Graph::new();
    graph.add_triple(service.clone(), Term::iri(RDF_TYPE), sd("Service"));
    graph.add_triple(service.clone(), sd("endpoint"), Term::iri(endpoint));
    graph.add_triple(service.clone(), sd("supportedLanguage"), sd("SPARQLQuery"));
    graph.add_triple(
        service.clone(),
        sd("supportedLanguage"),
        sd("SPARQL11Query"),
    );
    for version in [
        "version-1.2",
        "version-1.2-basic",
        "version-1.1",
        "version-1.0",
    ] {
        graph.add_triple(
            service.clone(),
            sd("supportedVersion"),
            Term::iri(format!("{SPARQL}{version}")),
        );
    }
    for format in RESULT_FORMATS {
        graph.add_triple(
            service.clone(),
            sd("resultFormat"),
            Term::iri(format!("{FORMATS}{format}")),
        );
    }
    if union_default_graph {
        graph.add_triple(service.clone(), sd("feature"), sd("UnionDefaultGraph"));
    }
    graph.add_triple(
        service,
        sd("defaultEntailmentRegime"),
        Term::iri("http://www.w3.org/ns/entailment/Simple"),
    );
    graph.canonicalize();

    // The prefixes every graph format that declares any writes under.
    let prefixes = PrefixMap::from_context(&serde_json::json!({
        "sd": SD,
        "formats": FORMATS,
        "sparql": SPARQL
    }));
    match config.format {
        OutputFormat::JsonLd => {
            let json = format_jsonld(&graph, &JsonLdFormatConfig::new())
                .map_err(|e| FormatError::InvalidBinding(e.to_string()))?;
            Ok(serde_json::to_string(&json)?)
        }
        OutputFormat::Turtle => {
            format_turtle(&graph, &prefixes).map_err(|e| FormatError::InvalidBinding(e.to_string()))
        }
        OutputFormat::NTriples => {
            format_ntriples(&graph).map_err(|e| FormatError::InvalidBinding(e.to_string()))
        }
        OutputFormat::RdfXml => format_rdf_xml(&graph, &prefixes)
            .map_err(|e| FormatError::InvalidBinding(e.to_string())),
        other => Err(FormatError::InvalidBinding(format!(
            "a service description is an RDF graph; {other:?} is not a graph format"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describes_the_endpoint_in_every_graph_format() {
        let endpoint = "http://example.test/v1/fluree/query/db:main";
        let nt = sparql_service_description(endpoint, false, &FormatterConfig::ntriples()).unwrap();
        assert!(!nt.contains(&format!("<{SD}feature>")), "{nt}");
        for line in [
            format!("<{SD}endpoint> <{endpoint}> ."),
            format!("<{SD}supportedLanguage> <{SD}SPARQLQuery> ."),
            format!("<{SD}supportedLanguage> <{SD}SPARQL11Query> ."),
            format!("<{SD}supportedVersion> <{SPARQL}version-1.2> ."),
        ] {
            assert!(nt.lines().any(|l| l.ends_with(&line)), "{line}\n{nt}");
        }
        for config in [
            FormatterConfig::jsonld(),
            FormatterConfig::turtle(),
            FormatterConfig::rdf_xml(),
        ] {
            let doc = sparql_service_description(endpoint, false, &config).unwrap();
            assert!(doc.contains(endpoint), "{:?}\n{doc}", config.format);
            // Every format that declares prefixes declares the same ones.
            if config.format != OutputFormat::JsonLd {
                assert!(doc.contains(SD), "{:?}\n{doc}", config.format);
                assert!(!doc.contains("ns0"), "{:?}\n{doc}", config.format);
            }
        }
    }

    #[test]
    fn claims_the_union_default_graph_feature_when_asked() {
        let endpoint = "http://example.test/v1/fluree/query/db:main";
        let nt = sparql_service_description(endpoint, true, &FormatterConfig::ntriples()).unwrap();
        let line = format!("<{SD}feature> <{SD}UnionDefaultGraph> .");
        assert!(nt.lines().any(|l| l.ends_with(&line)), "{nt}");
    }
}
