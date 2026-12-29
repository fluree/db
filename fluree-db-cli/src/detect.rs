use crate::cli::RequestPolicy;
use crate::error::{CliError, CliResult};
pub use fluree_db_api::rdf::RdfFormat;
use fluree_db_api::RdfSyntax;
use std::path::Path;

/// Format for queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryFormat {
    Sparql,
    JsonLd,
}

/// The RDF format of a data file or body: the `--format` flag, else the
/// file's extension, else the text itself.
///
/// The names, aliases and extensions are [`RdfFormat`]'s, so every command
/// spells formats one way; this adds the sniffing and the N-Quads refusal.
/// A data command gets Turtle, N-Triples, TriG, JSON-LD or RDF/XML. TriG is
/// returned when it is named; a TriG body named or sniffed as Turtle stays
/// Turtle, which `insert` and `upsert` read with their graph blocks, `sync`
/// finds with [`is_trig_body`], and `validate` and `--shacl` refuse with
/// [`refuse_trig_body`].
pub fn detect_data_format(
    path: Option<&Path>,
    content: &str,
    explicit: Option<&str>,
) -> CliResult<RdfFormat> {
    let (format, spelled) = match explicit {
        Some(name) => (
            name.parse::<RdfFormat>()
                .map_err(|_| unknown_format(name))?,
            name.to_ascii_lowercase(),
        ),
        None => match path.and_then(format_of_path) {
            Some((format, ext)) => (format, ext),
            None => return Ok(sniff_data_format(content)),
        },
    };
    if format == RdfFormat::NQuads {
        // An N-Quads file would otherwise reach a parser that dies on its
        // fourth term, which tells the reader nothing. `fluree export
        // --format nquads` produces these, so feeding one straight back
        // deserves the actual answer.
        return Err(CliError::Usage(nquads_help(&spelled)));
    }
    Ok(format)
}

/// The format a file's extension names, with the extension. An outer
/// `.gz`/`.zst` is looked through, so `.ttl.gz` names what `.ttl` does (the
/// bulk-import path decompresses transparently; the insert/upsert path does
/// not, and reports a UTF-8 error for a compressed file).
pub fn format_of_path(path: &Path) -> Option<(RdfFormat, String)> {
    let ext = |p: &Path| {
        p.extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
    };
    let mut ext_of = ext(path)?;
    if matches!(ext_of.as_str(), "gz" | "zst" | "zstd") {
        ext_of = ext(Path::new(path.file_stem()?))?;
    }
    RdfFormat::from_extension(&ext_of).map(|format| (format, ext_of))
}

/// Whether `name` has an RDF data-file extension (compressed or not), for
/// the commands that read an argument naming no existing file as a typo'd
/// path rather than as inline data or a ledger.
pub fn has_data_file_extension(name: &str) -> bool {
    format_of_path(Path::new(name)).is_some()
}

/// Every spelling `--format` accepts, for the errors that list them.
const ACCEPTED_FORMATS: &str = "turtle (ttl), ntriples (nt, n-triples), trig, \
                                jsonld (json-ld, json), rdfxml (rdf-xml, rdf/xml, rdf, owl)";

fn unknown_format(name: &str) -> CliError {
    CliError::Usage(format!(
        "unknown data format '{name}'\n  {} valid formats: {ACCEPTED_FORMATS}",
        colored::Colorize::bold(colored::Colorize::cyan("help:"))
    ))
}

/// One message for both routes into the same dead end.
///
/// Still names every format the flag accepts, because a user who reached this
/// error guessed wrong once already — see
/// `the_usage_error_names_every_format_the_flag_accepts`, whose reasoning
/// applies to this branch exactly as much as to the generic one.
fn nquads_help(fmt: &str) -> String {
    let help = colored::Colorize::bold(colored::Colorize::cyan("help:"));
    format!(
        "'{fmt}' is N-Quads, which this command does not read\n  \
         {help} import it with `fluree create <ledger> --from <file>.{fmt}`, which reads \
         named graphs, or send the data as TriG\n  \
         {help} accepted formats: {ACCEPTED_FORMATS}"
    )
}

/// Refusal for a command that writes a single graph and was handed TriG.
pub fn trig_refused(command: &str) -> CliError {
    CliError::Usage(format!(
        "{command} reads one graph, and TriG carries several\n  {} use `fluree insert` or \
         `fluree upsert`, which place TriG graph blocks in their named graphs",
        colored::Colorize::bold(colored::Colorize::cyan("help:"))
    ))
}

/// Whether a body that sniffed or was named as Turtle is TriG: it has a
/// graph block (`<#txn-meta>` included). Read from tokens, so a `{` inside a
/// Turtle string literal is not a graph block and a block's contents are
/// not parsed at all. A body the locator cannot read is left to the parser
/// that stages it to report.
pub fn is_trig_body(content: &str) -> bool {
    fluree_db_transact::has_graph_blocks(content).unwrap_or(false)
}

/// [`trig_refused`] for a TriG body that reached a one-graph command as
/// Turtle, by sniffing or a `.ttl` name.
pub fn refuse_trig_body(command: &str, content: &str) -> CliResult<()> {
    if is_trig_body(content) {
        Err(trig_refused(command))
    } else {
        Ok(())
    }
}

/// The format of a body with no name or flag to go by: RDF/XML when it
/// opens like an XML document, JSON-LD when it parses as JSON, Turtle (which
/// covers N-Triples and TriG) otherwise.
///
/// JSON is told by parsing it, not by its first character. The validating pass
/// builds nothing, so a large body is not parsed into a value only to be thrown
/// away.
pub fn sniff_data_format(content: &str) -> RdfFormat {
    if looks_like_rdf_xml(content) {
        RdfFormat::RdfXml
    } else if serde_json::from_str::<serde::de::IgnoredAny>(content).is_ok() {
        RdfFormat::JsonLd
    } else {
        RdfFormat::Turtle
    }
}

/// Whether `text` opens like an XML document: past a byte-order mark,
/// whitespace and XML comments, an XML declaration or `DOCTYPE`, or a
/// start tag that carries attributes (`<rdf:RDF xmlns:rdf=…`) or is an
/// `RDF` element.
///
/// Turtle can open with `<` too, but an IRI holds no whitespace, so
/// `<urn:x> …` and `<http://…>` never read as a tag, and `<<` (a triple
/// term) has no name at all.
pub fn looks_like_rdf_xml(text: &str) -> bool {
    let mut rest = text.strip_prefix('\u{feff}').unwrap_or(text).trim_start();
    while let Some(comment) = rest.strip_prefix("<!--") {
        match comment.find("-->") {
            Some(end) => rest = comment[end + 3..].trim_start(),
            None => return false,
        }
    }
    if rest.starts_with("<?xml") || rest.starts_with("<!DOCTYPE") {
        return true;
    }
    let Some(tag) = rest.strip_prefix('<') else {
        return false;
    };
    let name_end = tag
        .find(|c: char| !(c.is_alphanumeric() || matches!(c, ':' | '_' | '-' | '.')))
        .unwrap_or(tag.len());
    let (name, after) = tag.split_at(name_end);
    match after.chars().next() {
        _ if name.is_empty() || name.starts_with(['-', '.']) => false,
        Some(c) if c.is_whitespace() => true,
        Some('>') => name == "RDF" || name.ends_with(":RDF"),
        _ => false,
    }
}

/// A write's body, read once. A JSON-LD document is parsed here, settles the
/// write's policy ([`Self::policy`]) and is then sent or committed as it is;
/// its text is not kept. RDF stays text, which the write's own entry points
/// parse ([`fluree_db_api::RdfInput`]).
pub enum WriteBody {
    JsonLd(serde_json::Value),
    Rdf { text: String, syntax: RdfSyntax },
}

impl WriteBody {
    /// `content` read as `format`. Turtle, N-Triples and TriG share the
    /// Turtle reader, which places TriG graph blocks in their graphs.
    pub fn read(format: RdfFormat, content: String) -> CliResult<Self> {
        let syntax = match format {
            RdfFormat::JsonLd => return Ok(Self::JsonLd(serde_json::from_str(&content)?)),
            RdfFormat::RdfXml => RdfSyntax::RdfXml,
            RdfFormat::Turtle | RdfFormat::NTriples | RdfFormat::TriG => RdfSyntax::Turtle,
            RdfFormat::NQuads => return Err(CliError::Usage(nquads_help("nq"))),
        };
        Ok(Self::Rdf {
            text: content,
            syntax,
        })
    }

    /// The policy the write runs under, settled before any route is chosen: the
    /// flags reconciled with what a JSON-LD body names in its own `opts`. A flag
    /// that disagrees with the body is refused, locally and remotely alike, and
    /// a body's own options apply locally as the server applies them. RDF text
    /// names no options of its own.
    pub fn policy(&self, policy: &RequestPolicy) -> CliResult<fluree_db_api::GovernanceOptions> {
        match self {
            Self::JsonLd(json) => policy
                .reconcile_jsonld(json, "the transaction")
                .map_err(CliError::Usage),
            Self::Rdf { .. } => Ok(policy.to_options()),
        }
    }
}

/// The media type a remote write sends RDF text as. Turtle, N-Triples and TriG
/// go as `text/turtle`, which every server's Turtle reader takes for all three.
pub fn rdf_media_type(syntax: RdfSyntax) -> &'static str {
    match syntax {
        RdfSyntax::Turtle => RdfFormat::Turtle.media_type(),
        RdfSyntax::RdfXml => RdfFormat::RdfXml.media_type(),
    }
}

/// Whether a server refused an RDF/XML body because it cannot read RDF/XML.
///
/// A server from before RDF/XML answers in one of three ways, all before
/// staging anything: a 415; on `/sync`, the 400 asking for JSON-LD that
/// v4.2.0 and v4.2.1 give; or, on a write endpoint that reads a content type
/// it does not know as JSON, a 400 from the JSON reader. An RDF/XML body is
/// never JSON, so a server that reads RDF/XML never gives that last answer.
pub fn server_cannot_read_rdf_xml(err: &crate::remote_client::RemoteLedgerError) -> bool {
    use crate::remote_client::RemoteLedgerError;
    match err {
        RemoteLedgerError::UnsupportedMediaType(_) => true,
        RemoteLedgerError::BadRequest(msg) => {
            msg.starts_with("Invalid JSON")
                || msg.contains("expected value at line 1 column")
                || msg.contains(
                    "sync accepts application/json (JSON-LD); convert Turtle payloads client-side",
                )
        }
        _ => false,
    }
}

/// RDF/XML as Turtle, for a server that cannot read RDF/XML. Both hold one
/// graph and the Turtle writer spells collections as `( … )`, so the server
/// stores what it would have stored from the RDF/XML.
pub fn rdf_xml_as_turtle(text: &str) -> CliResult<String> {
    use fluree_db_api::rdf;
    let dataset = rdf::parse(text, RdfFormat::RdfXml, None)
        .map_err(|e| CliError::Input(format!("invalid RDF/XML: {e}")))?;
    rdf::serialize(&dataset, RdfFormat::Turtle, &rdf::PrefixMap::default())
        .map_err(|e| CliError::Input(format!("cannot convert the RDF/XML to Turtle: {e}")))
}

/// The notice printed when [`rdf_xml_as_turtle`] stands in for a server.
pub fn note_rdf_xml_sent_as_turtle() {
    eprintln!(
        "  {} the server does not read RDF/XML, so the data was converted to Turtle and sent \
         again; upgrade the server to send RDF/XML as is.",
        colored::Colorize::bold(colored::Colorize::yellow("notice:"))
    );
}

/// Detect query format from file extension and content.
///
/// Priority: explicit flags > file extension > content sniffing.
pub fn detect_query_format(
    path: Option<&Path>,
    content: &str,
    sparql_flag: bool,
    jsonld_flag: bool,
) -> CliResult<QueryFormat> {
    if sparql_flag {
        return Ok(QueryFormat::Sparql);
    }
    if jsonld_flag {
        return Ok(QueryFormat::JsonLd);
    }

    // File extension
    if let Some(p) = path {
        if let Some(ext) = p.extension().and_then(|e| e.to_str()) {
            return match ext.to_lowercase().as_str() {
                "rq" | "sparql" => Ok(QueryFormat::Sparql),
                "json" | "jsonld" => Ok(QueryFormat::JsonLd),
                _ => sniff_query_format(content),
            };
        }
    }

    sniff_query_format(content)
}

/// Whether a query should be treated as Cypher.
///
/// Cypher is dispatched out-of-band from the SPARQL/JSON-LD `QueryFormat`
/// path because it uses a separate API method and result shape. Priority:
/// explicit `--cypher` flag > `.cypher`/`.cyp`/`.cql` extension > content
/// sniff. The sniffed lead keywords (`MATCH`/`MERGE`/`UNWIND`/`OPTIONAL`/
/// `DETACH`/`CREATE`) do not collide with any valid SPARQL query (which
/// leads with SELECT/ASK/CONSTRUCT/DESCRIBE/PREFIX/BASE) or JSON-LD (which
/// is JSON), so auto-detection never reinterprets an existing query.
pub fn detect_is_cypher(path: Option<&Path>, content: &str, cypher_flag: bool) -> bool {
    if cypher_flag {
        return true;
    }
    if let Some(p) = path {
        if let Some(ext) = p.extension().and_then(|e| e.to_str()) {
            if matches!(ext.to_lowercase().as_str(), "cypher" | "cyp" | "cql") {
                return true;
            }
        }
    }
    sniff_is_cypher(content)
}

fn sniff_is_cypher(content: &str) -> bool {
    // A JSON `{"cypher": "...", "params": {...}}` envelope is Cypher even though
    // it leads with `{` (which would otherwise sniff as JSON-LD). The server
    // accepts the same envelope under `Content-Type: application/cypher`.
    if looks_like_cypher_envelope(content) {
        return true;
    }
    let upper = content.trim_start().to_uppercase();
    const CYPHER_LEAD: [&str; 6] = [
        "MATCH ",
        "MERGE ",
        "UNWIND ",
        "OPTIONAL ",
        "DETACH ",
        "CREATE ",
    ];
    CYPHER_LEAD.iter().any(|kw| upper.starts_with(kw))
}

/// Whether `content` is a JSON `{"cypher": "...", ...}` envelope — the bundled
/// statement-plus-params form the server accepts as `application/cypher`. Used
/// so envelope bodies are not mis-sniffed as JSON-LD before the Cypher path.
pub fn looks_like_cypher_envelope(content: &str) -> bool {
    let trimmed = content.trim_start();
    if !trimmed.starts_with('{') {
        return false;
    }
    serde_json::from_str::<serde_json::Value>(trimmed)
        .ok()
        .and_then(|v| v.get("cypher").and_then(|c| c.as_str()).map(|_| ()))
        .is_some()
}

fn sniff_query_format(content: &str) -> CliResult<QueryFormat> {
    let trimmed = content.trim();

    // SPARQL keywords (case-insensitive)
    let upper = trimmed.to_uppercase();
    let sparql_keywords = ["SELECT", "ASK", "CONSTRUCT", "DESCRIBE", "PREFIX", "BASE"];
    for kw in &sparql_keywords {
        if upper.starts_with(kw) {
            return Ok(QueryFormat::Sparql);
        }
    }

    // Valid JSON → JSON-LD query (parse to confirm, not just first-char check)
    if serde_json::from_str::<serde_json::Value>(trimmed).is_ok() {
        return Ok(QueryFormat::JsonLd);
    }

    Err(CliError::Usage(format!(
        "could not detect query format\n  {} use --sparql or --jsonld to specify",
        colored::Colorize::bold(colored::Colorize::cyan("help:"))
    )))
}

#[cfg(test)]
pub(crate) mod tests {
    /// Every spelling the match arms accept is named by the error that lists
    /// them.
    ///
    /// The message advertised two of the five, so `--format ttl`, `json-ld`
    /// and `json` all worked while the only text telling a user what to type
    /// said they did not exist. A user who reached this error had already
    /// guessed wrong once; sending them to a shorter list than the code
    /// accepts is the one moment where being incomplete costs the most.
    #[test]
    fn the_usage_error_names_every_format_the_flag_accepts() {
        let accepted = [
            "turtle",
            "ttl",
            "ntriples",
            "nt",
            "n-triples",
            "trig",
            "jsonld",
            "json-ld",
            "json",
            "rdfxml",
            "rdf-xml",
            "rdf/xml",
            "rdf",
            "owl",
        ];
        for fmt in accepted {
            assert!(
                super::detect_data_format(None, "", Some(fmt)).is_ok(),
                "--format {fmt} must be accepted"
            );
        }
        // `nquads` takes the N-Quads branch, and `n3` the generic one. Both
        // are errors a user reaches by guessing, so both owe the full list.
        for guess in ["nquads", "n3"] {
            let err = match super::detect_data_format(None, "", Some(guess)) {
                Ok(_) => panic!("'{guess}' is not a data format the flag accepts"),
                Err(e) => e.to_string(),
            };
            for fmt in accepted {
                assert!(
                    err.contains(fmt),
                    "the usage error for '{guess}' must name '{fmt}'; got: {err}"
                );
            }
        }
    }

    /// An RDF/XML file is RDF/XML by its extension (`.rdf`, `.owl`, also
    /// compressed) or, with no extension to go by, by how it opens; it used
    /// to sniff as Turtle and die in the Turtle parser.
    #[test]
    fn rdf_xml_is_detected_by_flag_extension_and_content() {
        let doc = r#"<?xml version="1.0"?>
<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"/>"#;
        for name in [
            "onto.owl",
            "data.rdf",
            "ONTO.OWL",
            "data.rdf.gz",
            "onto.owl.zst",
        ] {
            assert_eq!(
                detect_data_format(Some(Path::new(name)), "", None).unwrap(),
                RdfFormat::RdfXml,
                "{name}"
            );
        }
        assert_eq!(
            detect_data_format(None, "", Some("owl")).unwrap(),
            RdfFormat::RdfXml
        );
        // No extension, or one that names no RDF format: sniffed.
        for path in [None, Some(Path::new("ontology")), Some(Path::new("x.xml"))] {
            assert_eq!(
                detect_data_format(path, doc, None).unwrap(),
                RdfFormat::RdfXml,
                "{path:?}"
            );
        }
        // The extension outranks the body, and the flag outranks both.
        assert_eq!(
            detect_data_format(Some(Path::new("x.ttl")), doc, None).unwrap(),
            RdfFormat::Turtle
        );
        assert_eq!(
            detect_data_format(Some(Path::new("x.owl")), doc, Some("ttl")).unwrap(),
            RdfFormat::Turtle
        );
        assert!(has_data_file_extension("onto.owl"));
        assert!(!has_data_file_extension("mydb:main"));
    }

    /// The RDF/XML sniff reads how an XML document opens, and nothing a
    /// Turtle, N-Triples or JSON-LD body opens with.
    #[test]
    fn the_rdf_xml_sniff_tells_xml_from_turtle() {
        for xml in [
            "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<rdf:RDF/>",
            "\u{feff}<?xml version=\"1.0\"?><rdf:RDF/>",
            "  \n<!-- generated -->\n<!-- twice -->\n<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\"/>",
            "<!DOCTYPE rdf:RDF [ <!ENTITY owl \"http://www.w3.org/2002/07/owl#\"> ]>\n<rdf:RDF/>",
            "<rdf:RDF>\n</rdf:RDF>",
            "<RDF xmlns=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\"/>",
            "<Ontology\n  xmlns=\"http://www.w3.org/2002/07/owl#\"/>",
        ] {
            assert!(looks_like_rdf_xml(xml), "{xml}");
            assert_eq!(sniff_data_format(xml), RdfFormat::RdfXml, "{xml}");
        }
        for not_xml in [
            "<http://example.org/s> <http://example.org/p> <http://example.org/o> .",
            "<urn:x> <urn:p> <urn:o> .",
            "<s> <p> <o> .",
            "<< <http://example.org/s> <http://example.org/p> 1 >> <http://example.org/q> 2 .",
            "@prefix ex: <http://example.org/> .",
            "ex:alice a ex:Person .",
            "<!-- never closed <rdf:RDF xmlns:rdf=\"x\"/>",
            "{\"@id\": \"http://example.org/s\"}",
            "",
        ] {
            assert!(!looks_like_rdf_xml(not_xml), "{not_xml}");
        }
        assert_eq!(
            sniff_data_format("{\"@id\": \"http://example.org/s\"}"),
            RdfFormat::JsonLd
        );
        assert_eq!(sniff_data_format("<s> <p> <o> ."), RdfFormat::Turtle);
    }

    /// Each body goes to the reader for its syntax, and a remote write sends
    /// it under a media type the server reads it by: the Turtle family as
    /// `text/turtle`, as always, and RDF/XML as `application/rdf+xml`.
    #[test]
    fn a_write_body_carries_its_syntax_and_media_type() {
        for (format, media) in [
            (RdfFormat::Turtle, "text/turtle"),
            (RdfFormat::NTriples, "text/turtle"),
            (RdfFormat::TriG, "text/turtle"),
            (RdfFormat::RdfXml, "application/rdf+xml"),
        ] {
            let WriteBody::Rdf { syntax, .. } = WriteBody::read(format, String::new()).unwrap()
            else {
                panic!("{format} is RDF text")
            };
            assert_eq!(rdf_media_type(syntax), media, "{format}");
            let expected = if format == RdfFormat::RdfXml {
                RdfSyntax::RdfXml
            } else {
                RdfSyntax::Turtle
            };
            assert_eq!(syntax, expected, "{format}");
        }
        assert!(matches!(
            WriteBody::read(RdfFormat::JsonLd, "{}".to_string()).unwrap(),
            WriteBody::JsonLd(_)
        ));
    }

    /// The conversion a server without RDF/XML gets keeps the graph: an
    /// `rdf:parseType="Collection"` comes out as a Turtle collection, which
    /// the server stores as list items just as it would the RDF/XML.
    #[test]
    fn rdf_xml_converts_to_turtle_with_its_collections() {
        let turtle = rdf_xml_as_turtle(OWL_UNION).expect("converts");
        assert!(
            turtle.contains("( <http://example.org/Cat> <http://example.org/Dog> )"),
            "{turtle}"
        );
        let again = fluree_db_api::rdf::parse(&turtle, RdfFormat::Turtle, None).unwrap();
        let direct = fluree_db_api::rdf::parse(OWL_UNION, RdfFormat::RdfXml, None).unwrap();
        assert_eq!(again.default.len(), direct.default.len());
        let err = rdf_xml_as_turtle("<rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\">\n<rdf:Description></rdf:RDF>")
            .expect_err("mismatched end tag");
        assert!(err.to_string().contains("line"), "{err}");
    }

    pub(crate) const OWL_UNION: &str = r#"<?xml version="1.0"?>
<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
         xmlns:owl="http://www.w3.org/2002/07/owl#">
  <owl:Class rdf:about="http://example.org/Pet">
    <owl:unionOf rdf:parseType="Collection">
      <owl:Class rdf:about="http://example.org/Cat"/>
      <owl:Class rdf:about="http://example.org/Dog"/>
    </owl:unionOf>
  </owl:Class>
</rdf:RDF>
"#;

    /// TriG is a format of its own, by flag or by extension, so each command
    /// decides what it can do with graph blocks.
    #[test]
    fn trig_is_detected_by_flag_and_extension() {
        assert_eq!(
            super::detect_data_format(None, "", Some("TriG")).unwrap(),
            super::RdfFormat::TriG
        );
        for name in ["dump.trig", "dump.trig.gz", "DUMP.TRIG"] {
            assert_eq!(
                super::detect_data_format(
                    Some(std::path::Path::new(name)),
                    "GRAPH <http://example.org/g> { }",
                    None,
                )
                .unwrap(),
                super::RdfFormat::TriG,
                "{name}"
            );
        }
    }

    /// A TriG body that sniffs as Turtle is still refused by the one-graph
    /// commands, while Turtle whose literals contain `{` or "graph" is not.
    #[test]
    fn a_trig_body_is_refused_whatever_it_was_detected_as() {
        for trig in [
            "GRAPH <http://example.org/g> { <http://example.org/s> <http://example.org/p> 1 . }",
            "<http://example.org/g> { <http://example.org/s> <http://example.org/p> 1 . }",
            "@prefix fluree: <https://ns.flur.ee/db#> .\n\
             GRAPH <#txn-meta> { fluree:commit:this <http://example.org/machine> \"m\" . }",
            // Block contents the TriG reader used to refuse (`[ ]`, a
            // collection) made the body read as "not TriG".
            "GRAPH <http://example.org/g> { <http://example.org/s> <http://example.org/p> \
             [ <http://example.org/q> ( 1 2 ) ] . }",
        ] {
            assert_eq!(
                super::detect_data_format(None, trig, None).unwrap(),
                super::RdfFormat::Turtle
            );
            let err = super::refuse_trig_body("validate", trig)
                .expect_err("graph blocks are TriG")
                .to_string();
            assert!(err.contains("validate reads one graph"), "{trig}: {err}");
        }
        for turtle in [
            "<http://example.org/s> <http://example.org/p> \"{\\\"a\\\": 1}\" .",
            "<http://example.org/s> <http://example.org/p> \"graph theory\" .",
            // Malformed either way: the Turtle parser reports it.
            "GRAPH <http://example.org/g> <http://example.org/s>",
        ] {
            assert!(
                super::refuse_trig_body("validate", turtle).is_ok(),
                "{turtle}"
            );
        }
    }

    /// An N-Quads file is not an unknown format: it is a known one no data
    /// command reads, so it gets the command that can rather than a list to
    /// guess from again.
    #[test]
    fn nquads_names_create_from() {
        for fmt in ["nq", "nquads", "n-quads"] {
            let err = super::detect_data_format(None, "", Some(fmt))
                .expect_err("N-Quads is not insertable")
                .to_string();
            assert!(
                err.contains("fluree create <ledger> --from"),
                "'{fmt}' must name the command that works; got: {err}"
            );
        }
        // And by extension, which is the route an exported file arrives by.
        let err = super::detect_data_format(
            Some(std::path::Path::new("dump.nq")),
            "<http://example.org/s> <http://example.org/p> \"o\" <http://example.org/g> .",
            None,
        )
        .expect_err("a .nq file is not insertable")
        .to_string();
        assert!(
            err.contains("fluree create <ledger> --from"),
            "a .nq path must name the command that works; got: {err}"
        );
    }

    use super::*;

    #[test]
    fn json_cypher_envelope_detected_as_cypher() {
        // A `{"cypher": ..., "params": ...}` envelope is Cypher, even though it
        // is valid JSON that would otherwise sniff as JSON-LD.
        let body = r#"{"cypher": "MATCH (n) RETURN n", "params": {}}"#;
        assert!(looks_like_cypher_envelope(body));
        assert!(detect_is_cypher(None, body, false));

        // A plain JSON-LD query object is not a Cypher envelope.
        let jsonld = r#"{"select": ["?s"], "where": {"@id": "?s"}}"#;
        assert!(!looks_like_cypher_envelope(jsonld));
        assert!(!detect_is_cypher(None, jsonld, false));

        // Leading-keyword Cypher still detected; SPARQL/JSON-LD still not.
        assert!(detect_is_cypher(None, "MATCH (n) RETURN n", false));
        assert!(!detect_is_cypher(
            None,
            "SELECT * WHERE { ?s ?p ?o }",
            false
        ));
    }
}
