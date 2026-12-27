//! The mapping format from end to end: a document compiled, its request filled
//! and a response read into triples.

use fluree_db_http::{
    check_together, ApiMapping, EdgeTo, HttpSourceError, Input, InputSource, Json, Method,
    SubjectRule, Values, Withheld,
};

const PAYEE: &str = include_str!("fixtures/payee.json");
const PAYEE_RESPONSE: &str = include_str!("fixtures/payee.response.json");
const TRANSFERS: &str = include_str!("fixtures/transfers.json");
const TRANSFERS_RESPONSE: &str = include_str!("fixtures/transfers.response.json");

fn values(pairs: &[(&str, &str)]) -> Values {
    let mut values = Values::default();
    for (name, value) in pairs {
        values.insert(*name, *value);
    }
    values
}

fn triples(mapping: &str, response: &str, inputs: &[(&str, &str)]) -> Result<Vec<String>, String> {
    let mapping = ApiMapping::compile("test", mapping).map_err(|e| e.to_string())?;
    let response = Json::parse(response).map_err(|e| e.to_string())?;
    let tables = mapping
        .read_response(&response, &values(inputs))
        .map_err(|e| e.to_string())?;
    mapping.triples(&tables).map_err(|e| e.to_string())
}

/// A mapping with `node`, asked by the id in its IRI.
fn with_node(node: &str) -> String {
    format!(
        r#"{{"version": 1,
            "@context": {{"ex": "http://ex.org/", "xsd": "http://www.w3.org/2001/XMLSchema#",
                          "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#"}},
            "subject": "any",
            "request": {{"get": "/things/{{id}}"}},
            "node": {{"@id": "ex:thing/{{id}}", {node}}}}}"#
    )
}

/// The objects of `ex:p` when a thing's mapping is `"ex:p": property`.
fn objects(property: &str, response: &str) -> Result<Vec<String>, String> {
    let lines = triples(
        &with_node(&format!(r#""ex:p": {property}"#)),
        response,
        &[("id", "1")],
    )?;
    Ok(lines
        .iter()
        .map(|line| {
            line.strip_prefix("<http://ex.org/thing/1> <http://ex.org/p> ")
                .and_then(|rest| rest.strip_suffix(" ."))
                .unwrap_or_else(|| panic!("not of ex:p: {line}"))
                .to_owned()
        })
        .collect())
}

fn compile_error(document: &str) -> String {
    match ApiMapping::compile("test", document) {
        Ok(_) => panic!("compiled: {document}"),
        Err(e) => e.to_string(),
    }
}

#[test]
fn a_payee_and_its_methods() {
    let mapping = ApiMapping::compile("payees", PAYEE).unwrap();
    let source = |name: &str, source| Input {
        name: name.into(),
        source,
    };
    assert_eq!(
        mapping.inputs(),
        [
            source("payeeId", InputSource::SubjectIri),
            source("session.customerId", InputSource::Session),
            source("new.uuid", InputSource::Generated),
        ]
    );
    assert!(matches!(mapping.subject(), SubjectRule::Shape(shape)
        if shape.types == ["https://example.org/pay#Payee"]));

    let inputs = values(&[
        ("payeeId", "8f2"),
        ("session.customerId", "42"),
        ("new.uuid", "u-1"),
    ]);
    let request = mapping.render_request(&inputs).unwrap();
    assert_eq!(request.method, Method::Get);
    assert_eq!(request.target, "/v1/payees/8f2");
    assert_eq!(
        request.headers,
        [
            ("X-Customer".to_owned(), "42".to_owned()),
            ("X-Request-Id".to_owned(), "u-1".to_owned())
        ]
    );
    assert_eq!(request.body, None);

    let response = Json::parse(PAYEE_RESPONSE).unwrap();
    let tables = mapping.read_response(&response, &inputs).unwrap();
    let rdf_type = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>";
    let p = "<https://example.org/payee/8f2>";
    let m = |id: &str| format!("<https://example.org/payee/8f2/method/{id}>");
    let ex = |name: &str| format!("<https://example.org/pay#{name}>");
    assert_eq!(
        mapping.triples(&tables).unwrap(),
        [
            format!("{p} {rdf_type} {} .", ex("Payee")),
            format!("{p} {} \"ACTIVE\" .", ex("status")),
            format!(
                "{p} {} \"2025-03-14\"^^<http://www.w3.org/2001/XMLSchema#date> .",
                ex("enrolledOn")
            ),
            format!("{p} {} {} .", ex("method"), m("m1")),
            format!("{p} {} {} .", ex("method"), m("m2")),
            format!("{} {rdf_type} {} .", m("m1"), ex("PaymentMethod")),
            format!(
                "{} {} \"3000.10\"^^<http://www.w3.org/2001/XMLSchema#decimal> .",
                m("m1"),
                ex("dailyLimit")
            ),
            format!("{} {} {} .", m("m1"), ex("delivery"), ex("BankDeposit")),
            format!("{} {rdf_type} {} .", m("m2"), ex("PaymentMethod")),
            format!("{} {} {} .", m("m2"), ex("delivery"), ex("CashPickup")),
        ]
    );
}

#[test]
fn transfers_listed_by_a_post() {
    let mapping = ApiMapping::compile("transfers", TRANSFERS).unwrap();
    assert!(!mapping.is_repeatable());
    let from_shape: Vec<_> = mapping
        .inputs()
        .iter()
        .map(|i| (i.name.as_str(), i.source))
        .collect();
    assert_eq!(
        from_shape,
        [
            ("branch", InputSource::SubjectShape),
            ("account", InputSource::SubjectShape)
        ]
    );
    let inputs = values(&[("branch", "00\"42"), ("account", "7")]);
    let request = mapping.render_request(&inputs).unwrap();
    assert_eq!(
        request.body.as_deref(),
        Some(r#"{"account":{"branch":"00\"42","number":"7"}}"#)
    );

    let response = Json::parse(TRANSFERS_RESPONSE).unwrap();
    let tables = mapping.read_response(&response, &inputs).unwrap();
    // The third has no state, and so no triple.
    assert_eq!(
        mapping.triples(&tables).unwrap(),
        [
            "<https://example.org/transfer/t%2F1> <https://example.org/pay#status> \"SENT\" .",
            "<https://example.org/transfer/17> <https://example.org/pay#status> \"HELD\" .",
        ]
    );
}

#[test]
fn a_property_reads_a_value_text_or_a_reference() {
    let xsd = |lexical: &str, name: &str| {
        format!("\"{lexical}\"^^<http://www.w3.org/2001/XMLSchema#{name}>")
    };
    for (property, response, expected) in [
        (r#""$.a""#, r#"{"a": "x"}"#, vec!["\"x\"".into()]),
        (r#""$.a""#, r#"{"a": null}"#, vec![]),
        (r#""$.a""#, "{}", vec![]),
        (r#""$.a.b""#, "{}", vec![]),
        (r#""fixed""#, "{}", vec!["\"fixed\"".into()]),
        (
            r#""no. {$.n} of {id}""#,
            r#"{"n": 7}"#,
            vec!["\"no. 7 of 1\"".into()],
        ),
        (r#""no. {$.n}""#, "{}", vec![]),
        // Many values, each once.
        (
            r#""$.a[*]""#,
            r#"{"a": ["x", null, "y", "x"]}"#,
            vec!["\"x\"".into(), "\"y\"".into()],
        ),
        (
            r#""$.a[*].b""#,
            r#"{"a": [{"b": "x"}, {}]}"#,
            vec!["\"x\"".into()],
        ),
        (r#""$.a[*]""#, r#"{"a": []}"#, vec![]),
        (r#""$.a[1]""#, r#"{"a": ["x", "y"]}"#, vec!["\"y\"".into()]),
        // A `$` that starts no path.
        (r#""\\$""#, "{}", vec!["\"$\"".into()]),
        (r#"{"@value": "\\$.a"}"#, "{}", vec!["\"$.a\"".into()]),
        (r#""\\${$.n}""#, r#"{"n": 7.50}"#, vec!["\"$7.50\"".into()]),
        (
            r#"{"@value": "$.a", "@map": {"USD": "\\$", "EUR": "€"}}"#,
            r#"{"a": "USD"}"#,
            vec!["\"$\"".into()],
        ),
        // Numbers keep their own text; what the datatype cannot write is
        // rewritten exactly.
        (
            r#"{"@value": "$.a", "@type": "xsd:decimal"}"#,
            r#"{"a": 0.10}"#,
            vec![xsd("0.10", "decimal")],
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:decimal"}"#,
            r#"{"a": 1.5E3}"#,
            vec![xsd("1500", "decimal")],
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:decimal"}"#,
            r#"{"a": "12.3400"}"#,
            vec![xsd("12.3400", "decimal")],
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:integer"}"#,
            r#"{"a": 5.0}"#,
            vec![xsd("5", "integer")],
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:integer"}"#,
            r#"{"a": 123456789012345678901234567890}"#,
            vec![xsd("123456789012345678901234567890", "integer")],
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:double"}"#,
            r#"{"a": 1.5e3}"#,
            vec![xsd("1.5e3", "double")],
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:boolean"}"#,
            r#"{"a": true}"#,
            vec![xsd("true", "boolean")],
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:string"}"#,
            r#"{"a": 10.50}"#,
            vec!["\"10.50\"".into()],
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:gYear"}"#,
            r#"{"a": 2025}"#,
            vec![xsd("2025", "gYear")],
        ),
        (
            r#"{"@value": "$.a", "@language": "fr"}"#,
            r#"{"a": "oui"}"#,
            vec!["\"oui\"@fr".into()],
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:dateTime", "@format": "epoch-seconds"}"#,
            r#"{"a": 1741917723}"#,
            vec![xsd("2025-03-14T02:02:03Z", "dateTime")],
        ),
        // References.
        (
            r#"{"@id": "ex:Fixed"}"#,
            "{}",
            vec!["<http://ex.org/Fixed>".into()],
        ),
        (
            r#"{"@id": "$.a"}"#,
            r#"{"a": "urn:x:1"}"#,
            vec!["<urn:x:1>".into()],
        ),
        (
            r#"{"@id": "$.a[*]"}"#,
            r#"{"a": ["urn:x:1", "urn:x:2"]}"#,
            vec!["<urn:x:1>".into(), "<urn:x:2>".into()],
        ),
        (
            r#"{"@id": "ex:b/{$.a}"}"#,
            r#"{"a": "p q/r"}"#,
            vec!["<http://ex.org/b/p%20q%2Fr>".into()],
        ),
        // Letters stay, whatever their script, and so does the punctuation a
        // path segment can hold.
        (
            r#"{"@id": "ex:b/{$.a}"}"#,
            r#"{"a": "José (東京)"}"#,
            vec!["<http://ex.org/b/José%20(東京)>".into()],
        ),
        (r#"{"@id": "ex:b/{$.a}"}"#, "{}", vec![]),
        (
            r#"{"@value": "$.a", "@type": "@id"}"#,
            r#"{"a": "urn:x:1"}"#,
            vec!["<urn:x:1>".into()],
        ),
        // `@type: @id` is `@id` written another way, so a prefix is expanded
        // and a value escaped all the same.
        (
            r#"{"@value": "ex:b/{$.a}", "@type": "@id"}"#,
            r#"{"a": "p q/r"}"#,
            vec!["<http://ex.org/b/p%20q%2Fr>".into()],
        ),
        (
            r#"{"@value": "ex:Fixed", "@type": "@id"}"#,
            "{}",
            vec!["<http://ex.org/Fixed>".into()],
        ),
        (
            r#"{"@value": "urn:x:1", "@type": "@id"}"#,
            "{}",
            vec!["<urn:x:1>".into()],
        ),
        // A value that is written out follows the rules of one that is read.
        (
            r#"{"@value": "1.5E3", "@type": "xsd:decimal"}"#,
            "{}",
            vec![xsd("1500", "decimal")],
        ),
        (
            r#"{"@value": "5.0", "@type": "xsd:integer"}"#,
            "{}",
            vec![xsd("5", "integer")],
        ),
        // An element that is itself the value.
        (
            r#"{"@from": "$.a[*]", "@id": "ex:tag/{$}"}"#,
            r#"{"a": ["x", "y"]}"#,
            vec![
                "<http://ex.org/tag/x>".into(),
                "<http://ex.org/tag/y>".into(),
            ],
        ),
        // One that is a row, and one that holds its own IRI.
        (
            r#"{"@from": "$.a[*]", "@id": "ex:row/{$[0]}"}"#,
            r#"{"a": [["x", 1], ["y", 2], []]}"#,
            vec![
                "<http://ex.org/row/x>".into(),
                "<http://ex.org/row/y>".into(),
            ],
        ),
        (
            r#"{"@from": "$.a[*]", "@id": "$.url"}"#,
            r#"{"a": [{"url": "urn:x:1"}, {"url": "urn:x:2"}, {}]}"#,
            vec!["<urn:x:1>".into(), "<urn:x:2>".into()],
        ),
        // The first that says something.
        (
            r#"{"@firstOf": ["$.a", "$.b"]}"#,
            r#"{"a": "one", "b": "two"}"#,
            vec!["\"one\"".into()],
        ),
        (
            r#"{"@firstOf": ["$.a.x", "$.b", "$.c"]}"#,
            r#"{"a": null, "b": "", "c": "three"}"#,
            vec!["\"three\"".into()],
        ),
        (r#"{"@firstOf": ["$.a", "$.b"]}"#, r#"{"b": ""}"#, vec![]),
        (
            r#"{"@firstOf": ["$.a", "Thing {$.b}", "Thing {id}"]}"#,
            r#"{"a": ""}"#,
            vec!["\"Thing 1\"".into()],
        ),
        (
            r#"{"@firstOf": ["$.a", "$.b", "0"], "@type": "xsd:decimal"}"#,
            r#"{"b": 0}"#,
            vec![r#""0"^^<http://www.w3.org/2001/XMLSchema#decimal>"#.into()],
        ),
        (
            r#"{"@firstOf": ["$.a", "none"], "@map": {"none": {"@id": "ex:None"}, "x": {"@id": "ex:X"}}}"#,
            "{}",
            vec!["<http://ex.org/None>".into()],
        ),
        // A code that stands for no value leaves the next to say.
        (
            r#"{"@firstOf": ["$.a", "$.b"], "@map": {"1": "one"}, "@default": null}"#,
            r#"{"a": "?", "b": "1"}"#,
            vec!["\"one\"".into()],
        ),
        // The date of a time.
        (
            r#"{"@value": "$.a", "@type": "xsd:date", "@format": "iso-date-time"}"#,
            r#"{"a": "2025-03-14T23:30:00-05:00"}"#,
            vec![r#""2025-03-14"^^<http://www.w3.org/2001/XMLSchema#date>"#.into()],
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:date", "@format": "epoch-millis"}"#,
            r#"{"a": 1741917723450}"#,
            vec![r#""2025-03-14"^^<http://www.w3.org/2001/XMLSchema#date>"#.into()],
        ),
        // Codes.
        (
            r#"{"@value": "$.a", "@map": {"1": {"@value": "ex:One", "@type": "@id"}}}"#,
            r#"{"a": 1}"#,
            vec!["<http://ex.org/One>".into()],
        ),
        (
            r#"{"@value": "$.a", "@map": {"1": "one", "true": "yes"}}"#,
            r#"{"a": 1}"#,
            vec!["\"one\"".into()],
        ),
        (
            r#"{"@value": "$.a", "@map": {"1": "one"}, "@default": null}"#,
            r#"{"a": 2}"#,
            vec![],
        ),
        (
            r#"{"@value": "$.a", "@map": {"1": {"@id": "ex:One"}}, "@default": {"@id": "ex:Other"}}"#,
            r#"{"a": 2}"#,
            vec!["<http://ex.org/Other>".into()],
        ),
    ] {
        let expected: Vec<String> = expected;
        assert_eq!(
            objects(property, response),
            Ok(expected),
            "{property} over {response}"
        );
    }
}

#[test]
fn a_first_of_that_cannot_work_is_refused() {
    for (property, message) in [
        (r#"{"@firstOf": "$.a"}"#, "must be a list, not a string"),
        (r#"{"@firstOf": ["$.a"]}"#, "for one, use @value"),
        (r#"{"@firstOf": ["$.a", 1]}"#, "must be a string"),
        (
            r#"{"@firstOf": ["$.a", "$.b[*]"]}"#,
            "`$.b[*]` reads many values",
        ),
        (
            r#"{"@firstOf": ["x", "$.a"]}"#,
            "what follows `x` is never read",
        ),
        (
            r#"{"@firstOf": ["$.a", "$.b"], "@value": "$.c"}"#,
            "a @value or a @firstOf, and not both",
        ),
        (
            r#"{"@firstOf": ["$.a", "$.b"], "@type": "@id"}"#,
            "not for an IRI",
        ),
        (
            r#"{"@firstOf": ["$.a", "none"], "@type": "xsd:decimal"}"#,
            "`none` is a string, but not a valid xsd:decimal",
        ),
        (
            r#"{"@firstOf": ["$.a", "none"], "@map": {"1": "one"}}"#,
            "`none` is not one of the codes",
        ),
    ] {
        let err = compile_error(&with_node(&format!(r#""ex:p": {property}"#)));
        assert!(err.contains(message), "{property}: {err}");
    }
}

/// Which of the mapping's nodes a query can go on to from each link, by their
/// places: the thing, its part and the part's maker.
#[test]
fn a_link_leads_to_a_node_that_is_certain_to_be_in_the_answer() {
    let mapping = |link: &str| {
        with_node(&format!(
            r#""ex:link": {link},
               "ex:part": {{
                   "@from": "$.parts[*]", "@id": "ex:thing/{{id}}/part/{{$.no}}", "ex:size": "$.size",
                   "ex:maker": {{"@from": "$.maker", "@id": "ex:maker/{{$.id}}", "ex:name": "$.name"}}
               }}"#
        ))
    };
    for (link, leads_to) in [
        (r#"{"@id": "ex:thing/{id}/part/{$.main}"}"#, vec![1]),
        (r#"{"@id": "ex:thing/{id}"}"#, vec![0]),
        // Of another thing, or of one that cannot be told from it.
        (r#"{"@id": "ex:thing/{$.of}/part/{$.main}"}"#, vec![]),
        (r#"{"@id": "ex:thing/{$.of}"}"#, vec![]),
        (r#"{"@id": "$.url"}"#, vec![]),
        // Another answer may describe it.
        (r#"{"@id": "ex:maker/{$.maker}"}"#, vec![]),
        (
            r#"{"@id": "ex:maker/{$.maker}", "@sameAnswer": true}"#,
            vec![2],
        ),
        (
            r#"{"@id": "ex:thing/{$.of}/part/{$.main}", "@sameAnswer": true}"#,
            vec![1],
        ),
        (r#"{"@id": "$.url", "@sameAnswer": true}"#, vec![1, 2]),
    ] {
        let mapping = ApiMapping::compile("test", &mapping(link)).unwrap();
        let edge = mapping.kinds()[0].edges.iter();
        let mut edge = edge.filter(|(predicate, _)| predicate == "http://ex.org/link");
        match edge.next() {
            Some((_, EdgeTo::Reference { within, .. })) => assert_eq!(*within, leads_to, "{link}"),
            other => panic!("{link}: {other:?}"),
        }
    }
    for (link, message) in [
        (
            r#"{"@id": "ex:shop/{$.shop}", "@sameAnswer": true}"#,
            "`node > ex:link`: @sameAnswer is for the IRI of a node nested in this mapping",
        ),
        // An answer is read for the thing asked about and for no other.
        (
            r#"{"@id": "ex:thing/{$.of}", "@sameAnswer": true}"#,
            "and none has such an IRI",
        ),
        (
            r#"{"@id": "ex:maker/{$.maker}", "@sameAnswer": false}"#,
            "can only be true",
        ),
        (
            r#"{"@id": "ex:maker/{$.maker}", "@sameAnswer": true, "ex:a": "$.a"}"#,
            "is not known here",
        ),
    ] {
        let err = compile_error(&mapping(link));
        assert!(err.contains(message), "{link}: {err}");
    }
}

/// The same from a node that is nested there: itself, and wherever else the answer
/// describes such nodes. The thing is the first kind here, the nested node the second,
/// then the part and its maker.
#[test]
fn a_nested_node_is_described_wherever_its_answer_describes_such_nodes() {
    for (id, leads_to) in [
        ("ex:maker/{$.id}", vec![1, 3]),
        ("ex:thing/{id}/part/{$.id}", vec![1, 2]),
        ("ex:shop/{$.id}", vec![1]),
        // A request of its own describes another thing.
        ("ex:thing/{$.id}", vec![1]),
    ] {
        let mapping = with_node(&format!(
            r#""ex:link": {{"@from": "$.link", "@id": "{id}", "ex:a": "$.a"}},
               "ex:part": {{
                   "@from": "$.parts[*]", "@id": "ex:thing/{{id}}/part/{{$.no}}", "ex:size": "$.size",
                   "ex:maker": {{"@from": "$.maker", "@id": "ex:maker/{{$.id}}", "ex:name": "$.name"}}
               }}"#
        ));
        let mapping = ApiMapping::compile("test", &mapping).unwrap();
        let mut edges = mapping.kinds()[0].edges.iter();
        let edge = edges.find(|(predicate, _)| predicate == "http://ex.org/link");
        assert_eq!(edge.map(|(_, to)| to.within()), Some(&*leads_to), "{id}");
    }
}

/// The place and the kind of value are named, and the value is not.
#[test]
fn a_response_that_does_not_fit_says_where() {
    for (property, response, message) in [
        (
            r#""$.a""#,
            r#"{"a": 77}"#,
            "`$.a`: is a number, and the mapping gives it no @type",
        ),
        (r#""$.a""#, r#"{"a": true}"#, "such as xsd:boolean"),
        (
            r#""$.a""#,
            r#"{"a": ["x"]}"#,
            "`$.a`: is an array, where the mapping reads a value; end the path in `[*]`",
        ),
        (
            r#""$.a""#,
            r#"{"a": {}}"#,
            "`$.a`: is an object, where the mapping reads a value",
        ),
        (
            r#""$.a.b""#,
            r#"{"a": "secret"}"#,
            "`$.a`: is a string, not an object",
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:date"}"#,
            r#"{"a": "03/14/2025"}"#,
            "`$.a`: is a string, but not a valid xsd:date",
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:integer"}"#,
            r#"{"a": 5.5}"#,
            "`$.a`: is a number, but not a valid xsd:integer",
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:byte"}"#,
            r#"{"a": 300}"#,
            "not a valid xsd:byte",
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:decimal"}"#,
            r#"{"a": 1e999999999}"#,
            "not a valid xsd:decimal",
        ),
        // Its scale is `i64::MIN`, which has no absolute value.
        (
            r#"{"@value": "$.a", "@type": "xsd:decimal"}"#,
            r#"{"a": 1e9223372036854775808}"#,
            "not a valid xsd:decimal",
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:decimal"}"#,
            r#"{"a": "1_000"}"#,
            "not a valid xsd:decimal",
        ),
        (
            r#"{"@value": "$.a[*]", "@type": "xsd:date", "@format": "MM/dd/yyyy"}"#,
            r#"{"a": ["03/14/2025", "2025-03-14"]}"#,
            "`$.a[1]`: is not written as `MM/dd/yyyy`",
        ),
        // One that is there and does not fit is not passed over.
        (
            r#"{"@firstOf": ["$.a", "$.b"], "@type": "xsd:decimal"}"#,
            r#"{"a": "secret", "b": 1}"#,
            "`$.a`: is a string, but not a valid xsd:decimal",
        ),
        (
            r#"{"@value": "$.a", "@type": "xsd:date", "@format": "iso-date-time"}"#,
            r#"{"a": "2025-03-14"}"#,
            "`$.a`: is not written as `iso-date-time`",
        ),
        (
            r#"{"@id": "$.a"}"#,
            r#"{"a": "/relative"}"#,
            "`$.a`: is a string, but not an absolute IRI",
        ),
        (
            r#"{"@value": "$.a.b", "@map": {"1": "one"}}"#,
            r#"{"a": {"b": "secret"}}"#,
            "`$.a.b`: is a code the @map does not list",
        ),
    ] {
        let err = objects(property, response).unwrap_err();
        assert!(err.contains(message), "{property} over {response}: {err}");
        assert!(!err.contains("secret"), "{err}");
    }

    // The mapping's author has to know which code to add.
    let mapping = with_node(r#""ex:p": {"@value": "$.a", "@map": {"1": "one"}}"#);
    let err = ApiMapping::compile("test", &mapping)
        .unwrap()
        .read_response(
            &Json::parse(r#"{"a": "WIRE"}"#).unwrap(),
            &values(&[("id", "1")]),
        )
        .unwrap_err();
    assert_eq!(
        err,
        HttpSourceError::UnknownCode {
            at: "$.a".into(),
            code: Withheld("WIRE".into())
        }
    );
    assert!(!format!("{err:?}").contains("WIRE"), "{err:?}");
}

/// A trace prints what `Debug` does, and these hold a caller's keys and session.
#[test]
fn debug_leaves_out_the_values_of_a_request() {
    let mapping = ApiMapping::compile(
        "test",
        r#"{"version": 1, "subject": "any",
            "request": {"post": "/v1/{id}", "query": {"q": "{session.q}"},
                        "headers": {"X-Customer": "{session.h}"}, "body": {"b": "{session.b}"}},
            "node": {"@id": "http://ex.org/{id}"}}"#,
    )
    .unwrap();
    let values = values(&[
        ("id", "secret-1"),
        ("session.q", "secret-2"),
        ("session.h", "secret-3"),
        ("session.b", "secret-4"),
    ]);
    let request = mapping.render_request(&values).unwrap();
    for (shown, names) in [
        (format!("{values:?}"), ["session.h", "id"]),
        (format!("{request:?}"), ["Post", "X-Customer"]),
    ] {
        assert!(!shown.contains("secret"), "{shown}");
        for name in names {
            assert!(shown.contains(name), "{shown}");
        }
    }
}

/// Some APIs answer 200 and say in the body that it went wrong. Read for its
/// nodes, such an answer would say that there are none.
#[test]
fn a_response_that_reports_a_failure_is_an_error() {
    let mapping = |failure: &str| {
        with_node(r#""@from": "$.info", "ex:p": "$.a""#)
            .replace("\"node\"", &format!("\"failure\": {failure}, \"node\""))
    };
    let read = |failure: &str, response: &str| triples(&mapping(failure), response, &[("id", "1")]);
    let both = r#"["$.fault", "$.errors[*].message"]"#;
    for (failure, response, at) in [
        (
            r#""$.fault""#,
            r#"{"fault": {"code": "E-17"}, "info": null}"#,
            "$.fault",
        ),
        (r#""$.fault""#, r#"{"fault": "E-17"}"#, "$.fault"),
        (
            r#""$.fault""#,
            r#"{"fault": true, "info": {"a": "x"}}"#,
            "$.fault",
        ),
        (
            r#""$.fault""#,
            r#"{"fault": 0, "info": {"a": "x"}}"#,
            "$.fault",
        ),
        (
            both,
            r#"{"errors": [{}, {"message": "E-17"}], "info": {"a": "x"}}"#,
            "$.errors[1].message",
        ),
    ] {
        let error = read(failure, response).unwrap_err();
        assert!(
            error.contains(&format!("at `{at}`: the API reports a failure")),
            "{response}: {error}"
        );
        assert!(!error.contains("E-17"), "{error}");
    }
    for nothing in [
        "{}",
        r#"{"fault": null}"#,
        r#"{"fault": false}"#,
        r#"{"fault": ""}"#,
        r#"{"fault": []}"#,
        r#"{"fault": {}, "errors": []}"#,
    ] {
        let response = nothing
            .replacen('{', r#"{"info": {"a": "x"}, "#, 1)
            .replace(", }", "}");
        assert_eq!(read(both, &response).unwrap().len(), 1, "{response}");
    }
    let mapping = ApiMapping::compile("test", &mapping(both)).unwrap();
    let response = Json::parse(r#"{"fault": "E-17"}"#).unwrap();
    let error = mapping
        .read_response(&response, &values(&[("id", "1")]))
        .unwrap_err();
    assert!(!format!("{error:?}").contains("E-17"), "{error:?}");
    for (failure, reason) in [
        (r#""fault""#, "must be a path"),
        (r#""$""#, "there in every response"),
        (r#""$.a b""#, "`['a b']`"),
        ("true", "must be a string"),
    ] {
        let error = compile_error(
            &with_node(r#""ex:p": "$.a""#)
                .replace("\"node\"", &format!("\"failure\": {failure}, \"node\"")),
        );
        assert!(
            error.contains("at `failure`") && error.contains(reason),
            "{error}"
        );
    }
}

/// Each of these is how some API writes that there is no such node. One that
/// reads nothing of it would be there all the same.
#[test]
fn a_node_is_built_from_an_object() {
    let child = r#"{"@from": "$.c", "@id": "ex:sub", "@type": "ex:Item"}"#;
    assert_eq!(objects(child, r#"{"c": null}"#), Ok(vec![]));
    assert_eq!(objects(child, "{}"), Ok(vec![]));
    for (value, message) in [
        ("[]", "is an array, where the mapping builds one node"),
        ("[{}]", "end the @from in `[*]`"),
        ("false", "is a boolean, where the mapping builds a node"),
        ("0", "is a number, where"),
        ("\"\"", "is a string, where"),
    ] {
        let err = objects(child, &format!(r#"{{"c": {value}}}"#)).unwrap_err();
        assert!(err.contains("`$.c`") && err.contains(message), "{err}");
    }
    // The elements are objects, but what the path reads of them is not.
    let inner = r#"{"@from": "$.c[*].d", "@id": "ex:sub/{$[0]}"}"#;
    let err = objects(inner, r#"{"c": [{"d": ["x"]}]}"#).unwrap_err();
    assert!(err.contains("`$.c[0].d`: is an array"), "{err}");

    // The whole response, too.
    let root = with_node(r#""@type": "ex:Item""#);
    let err = triples(&root, "[]", &[("id", "1")]).unwrap_err();
    assert!(err.contains("`$`: is an array"), "{err}");
}

/// A node may be built from a value or a row that it reads, and the nodes
/// within it from the same one.
#[test]
fn a_node_may_be_built_from_a_value_it_reads() {
    for (child, response, expected) in [
        (
            r#"{"@from": "$.c", "@id": "ex:sub",
                "ex:p": {"@id": "ex:tag/{$}", "@type": "ex:Tag"}}"#,
            r#"{"c": "x"}"#,
            ["sub", "tag/x"],
        ),
        (
            r#"{"@from": "$.c[*]", "@id": "ex:row/{$[0]}",
                "ex:p": {"@id": "ex:owner/{$[1]}", "@type": "ex:Owner"}}"#,
            r#"{"c": [["a", "b"]]}"#,
            ["row/a", "owner/b"],
        ),
    ] {
        let mapping = with_node(&format!(r#""ex:p": {child}"#));
        let lines = triples(&mapping, response, &[("id", "1")]).unwrap();
        for iri in expected {
            let edge = format!("<http://ex.org/p> <http://ex.org/{iri}> .");
            assert!(lines.iter().any(|line| line.ends_with(&edge)), "{lines:?}");
        }
    }
}

#[test]
fn a_root_that_is_missing_is_an_error_and_a_null_one_is_empty() {
    let mapping = with_node(r#""@from": "$.data", "ex:p": "$.a""#);
    let read = |response: &str| triples(&mapping, response, &[("id", "1")]);
    let err = read(r#"{"error": "gone"}"#).unwrap_err();
    assert!(err.contains("`$.data`: is not there"), "{err}");
    assert_eq!(read(r#"{"data": null}"#), Ok(vec![]));

    // How many APIs say that a lookup found nothing.
    let first = with_node(r#""@from": "$.data[0]", "ex:p": "$.a""#);
    let read = |response: &str| triples(&first, response, &[("id", "1")]);
    assert_eq!(read(r#"{"data": []}"#), Ok(vec![]));
    assert_eq!(read(r#"{"data": [{"a": "x"}]}"#).unwrap().len(), 1);
    assert!(read("{}").unwrap_err().contains("`$.data`: is not there"));

    let list = with_node(r#""ex:p": "$.a""#).replace(
        r#""@id": "ex:thing/{id}""#,
        r#""@from": "$.items[*]", "@id": "ex:thing/{id}/{$.n}""#,
    );
    let read = |response: &str| triples(&list, response, &[("id", "1")]);
    assert!(read("{}").unwrap_err().contains("`$.items`: is not there"));
    assert_eq!(read(r#"{"items": []}"#), Ok(vec![]));
    // No node without a value for its IRI.
    assert_eq!(
        read(r#"{"items": [{"a": "x"}, {"n": 2, "a": "y"}]}"#),
        Ok(vec![
            "<http://ex.org/thing/1/2> <http://ex.org/p> \"y\" .".into()
        ])
    );
}

/// Two levels down, `$.id` is three different values, and each node's IRI and
/// edge use the right one.
#[test]
fn nested_nodes_keep_their_ancestors_keys_apart() {
    let mapping = with_node(
        r#""ex:order": {
             "@from": "$.orders[*]", "@id": "ex:order/{$.id}",
             "ex:line": {
               "@from": "$.lines[*]", "@id": "ex:order/{$.id}/line",
               "ex:tag": "$.tags[*]"
             },
             "ex:address": { "@from": "$.address", "@id": "ex:address/{$.id}", "ex:city": "$.city" }
           }"#,
    );
    // The line's own IRI: `$.id` is the line's, not the order's.
    let response = r#"{"id": 0, "orders": [
        {"id": "A", "lines": [{"id": 1, "tags": ["x", "y"]}, {"id": 2, "tags": []}],
         "address": {"id": 9, "city": "Oslo"}},
        {"id": "B", "lines": [], "address": null}]}"#;
    let t = |s: &str, p: &str, o: &str| format!("<http://ex.org/{s}> <http://ex.org/{p}> {o} .");
    let iri = |o: &str| format!("<http://ex.org/{o}>");
    assert_eq!(
        triples(&mapping, response, &[("id", "1")]).unwrap(),
        [
            t("thing/1", "order", &iri("order/A")),
            t("thing/1", "order", &iri("order/B")),
            t("order/A", "line", &iri("order/1/line")),
            t("order/A", "line", &iri("order/2/line")),
            t("order/1/line", "tag", "\"x\""),
            t("order/1/line", "tag", "\"y\""),
            t("order/A", "address", &iri("address/9")),
            t("address/9", "city", "\"Oslo\""),
        ]
    );
}

/// A property may be spelled like an input, like a path, or like the way to
/// another property. Each still reads its own value.
#[test]
fn properties_inputs_and_paths_of_one_name_stay_apart() {
    let mapping = r#"{"version": 1,
        "@context": {"ex": "http://ex.org/", "id": "http://ex.org/id", "$.n": "http://ex.org/n",
                     "b": "http://ex.org/b"},
        "subject": "any", "request": {"get": "/{id}"},
        "node": {"@id": "ex:{id}/{$.n}", "id": "$.id", "$.n": "$.other",
                 "ex:a/b": "$.outer[*]",
                 "ex:a": {"@from": "$.a", "@id": "ex:in", "b": "$.inner[*]"}}}"#;
    let response = r#"{"id": "I", "n": 1, "other": "N", "outer": ["o"], "a": {"inner": ["i"]}}"#;
    let t = |s: &str, p: &str, o: &str| format!("<http://ex.org/{s}> <http://ex.org/{p}> {o} .");
    assert_eq!(
        triples(mapping, response, &[("id", "k")]).unwrap(),
        [
            t("k/1", "id", "\"I\""),
            t("k/1", "n", "\"N\""),
            t("k/1", "a/b", "\"o\""),
            t("k/1", "a", "<http://ex.org/in>"),
            t("in", "b", "\"i\""),
        ]
    );
    for term in ["a b", "a:b", "@a", "a>b"] {
        let spaced = mapping.replace("\"b\": \"http", &format!("\"{term}\": \"http"));
        let err = compile_error(&spaced);
        assert!(err.contains("is not a prefix"), "{term}: {err}");
    }
}

#[test]
fn a_value_cannot_leave_its_place_in_the_request() {
    let mapping = ApiMapping::compile(
        "test",
        r#"{"version": 1, "subject": "any",
            "request": {"post": "/v1/{id}/x", "query": {"q": "{id}", "all": ["a b", "{id}"]},
                        "headers": {"X-Id": "<{id}>"}, "body": [{"k\"": "{id}", "n": 1.0}, null]},
            "node": {"@id": "http://ex.org/{id}"}}"#,
    )
    .unwrap();
    let render = |id: &str| mapping.render_request(&values(&[("id", id)]));

    let request = render("a/b?c&d=é\"").unwrap_err();
    assert!(request.to_string().contains("printable ASCII"), "{request}");
    let request = render("a/..b?c&d=%\"").unwrap();
    assert_eq!(
        request.target,
        "/v1/a%2F..b%3Fc%26d%3D%25%22/x?q=a%2F..b%3Fc%26d%3D%25%22&all=a%20b&all=a%2F..b%3Fc%26d%3D%25%22"
    );
    assert_eq!(request.headers[0].1, "<a/..b?c&d=%\">");
    assert_eq!(
        request.body.as_deref(),
        Some(r#"[{"k\"":"a/..b?c&d=%\"","n":1.0},null]"#)
    );

    // Another resource, also for a gateway that decodes `%2F` or `%5C` before
    // it resolves `..`.
    for id in ["..", ".", "a/../b", "../b", "a/..", "a/./b", r"a\..\b"] {
        let err = render(id).unwrap_err().to_string();
        assert!(err.contains("`id` makes the path segment"), "{id}: {err}");
    }
    // An escape is taken once, so an escaped `..` in a value is a name.
    let half = |id: &str| {
        let text = r#"{"version": 1, "subject": "any", "request": {"get": "/v1/%2e{id}"},
                       "node": {"@id": "http://ex.org/{id}"}}"#;
        let mapping = ApiMapping::compile("test", text).unwrap();
        mapping.render_request(&values(&[("id", id)]))
    };
    assert_eq!(half("%2e").unwrap().target, "/v1/%2e%252e");
    // The mapping's part of a segment may be an escaped dot of its own.
    let err = half(".").unwrap_err().to_string();
    assert!(err.contains("`id` makes the path segment"), "{err}");
    let err = render("a\r\nX-Admin: 1").unwrap_err().to_string();
    assert!(
        err.contains("line break") && !err.contains("Admin"),
        "{err}"
    );
    let err = mapping.render_request(&Values::default()).unwrap_err();
    assert_eq!(err.to_string(), "request: no value for the input `id`");
}

/// Every method's address would be one node, with the values of all of them.
#[test]
fn a_node_within_many_needs_an_id_of_its_own() {
    let within = |inner: &str| {
        with_node(&format!(
            r#""ex:method": {{"@from": "$.methods[*]", "@id": "ex:method/{{$.id}}",
                              "ex:in": {inner}}}"#
        ))
    };
    for inner in [
        r#"{"@from": "$.address", "@id": "ex:item/{id}/address", "ex:city": "$.city"}"#,
        r#"{"@id": "ex:item", "ex:city": "in {$.city}"}"#,
        r#"{"@id": "ex:item", "ex:tag": "$.tags[*]"}"#,
        r#"{"@id": "ex:item", "ex:to": {"@from": "$.to", "@id": "ex:to/{$.id}"}}"#,
        // Two levels down.
        r#"{"@from": "$.a", "@id": "ex:a/{$.id}",
            "ex:b": {"@from": "$.b", "@id": "ex:b", "ex:c": "$.c"}}"#,
    ] {
        let err = compile_error(&within(inner));
        assert!(
            err.contains("read with `[*]`") && err.contains("is the same IRI for each"),
            "{inner}: {err}"
        );
    }
    for inner in [
        r#"{"@from": "$.address", "@id": "ex:address/{$.id}", "ex:city": "$.city"}"#,
        r#"{"@from": "$.address", "@id": "$.url", "ex:city": "$.city"}"#,
        // The same node each time, with the same triples.
        r#"{"@id": "ex:publisher", "@type": "ex:Publisher", "ex:name": "Us",
            "ex:of": "thing {id}"}"#,
    ] {
        if let Err(e) = ApiMapping::compile("test", &within(inner)) {
            panic!("{inner}: {e}");
        }
    }
    // Not within many: there is one address.
    let one = r#""ex:in": {"@from": "$.address", "@id": "ex:item/{id}/address", "ex:c": "$.c"}"#;
    assert!(ApiMapping::compile("test", &with_node(one)).is_ok());
}

/// An API may read `?id=` as no filter at all, and answer about anything.
#[test]
fn an_empty_input_is_refused_wherever_it_goes() {
    for request in [
        r#"{"get": "/v1/{id}"}"#,
        r#"{"get": "/v1/x{id}"}"#,
        r#"{"get": "/v1", "query": {"id": "{id}"}}"#,
        r#"{"get": "/v1", "query": {"q": ["a", "id:{id}"]}}"#,
        r#"{"get": "/v1", "headers": {"X-Id": "{id}"}}"#,
        r#"{"post": "/v1", "body": {"where": [{"id": "{id}"}]}}"#,
    ] {
        let mapping = ApiMapping::compile(
            "test",
            &format!(
                r#"{{"version": 1, "subject": "any", "request": {request},
                    "node": {{"@id": "http://ex.org/{{id}}"}}}}"#
            ),
        )
        .unwrap();
        assert!(mapping.render_request(&values(&[("id", "1")])).is_ok());
        let err = mapping
            .render_request(&values(&[("id", "")]))
            .expect_err(request);
        assert!(
            err.to_string().contains("`id` is empty"),
            "{request}: {err}"
        );
    }
}

#[test]
fn a_mapping_that_cannot_work_is_refused_when_it_is_read() {
    let base = |subject: &str, request: &str, node: &str| {
        format!(
            r#"{{"version": 1, "@context": {{"ex": "http://ex.org/"}},
                 "subject": {subject}, "request": {request}, "node": {node}}}"#
        )
    };
    let get = r#"{"get": "/p/{id}"}"#;
    let node = r#"{"@id": "ex:p/{id}", "ex:a": "$.a"}"#;
    for (document, message) in [
        // The document.
        ("[]".to_owned(), "must be an object, not an array"),
        (r#"{"version": 2}"#.to_owned(), "`version`: must be 1"),
        (r#"{"version": "1"}"#.to_owned(), "`version`: must be 1"),
        (r#"{"version": 1}"#.to_owned(), "needs `subject`"),
        (
            base(r#""any""#, get, node).replace("\"node\"", "\"nodes\""),
            "`nodes` is not known here",
        ),
        (base(r#""all""#, get, node), "must be \"any\" or a shape"),
        (base("{}", get, node), "asks for nothing"),
        // Inputs.
        (
            base(r#""any""#, r#"{"get": "/p/{id}/{other}"}"#, node),
            "nothing supplies `{other}`",
        ),
        (
            base(r#""any""#, r#"{"get": "/p"}"#, node),
            "the request never uses `{id}`",
        ),
        (
            base(r#"{"ex:b": "{branch}"}"#, get, node),
            "the request never uses `{branch}`",
        ),
        (
            base(r#"{"ex:b": "{id}"}"#, get, node),
            "`{id}` is bound here and by the node's @id",
        ),
        (
            base(
                r#"{"ex:b": "{b}", "ex:c": "{b}"}"#,
                r#"{"get": "/{id}/{b}"}"#,
                node,
            ),
            "`{b}` is bound twice",
        ),
        (
            base(r#"{"ex:b": "{session.x}"}"#, get, node),
            "comes with the call",
        ),
        (
            base(r#""any""#, get, r#"{"@id": "ex:p/{id}", "ex:a": "{nope}"}"#),
            "nothing supplies `{nope}`",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "ex:a": "{session.x}"}"#,
            ),
            "cannot be part of a value",
        ),
        (
            base(r#""any""#, get, r#"{"@id": "ex:p/{session.x}"}"#),
            "cannot be part of an IRI",
        ),
        // IRIs that a subject cannot be looked up by.
        (
            base(
                r#""any""#,
                r#"{"get": "/{a}/{b}"}"#,
                r#"{"@id": "ex:{a}-{b}"}"#,
            ),
            "cannot be read back",
        ),
        (
            base(
                r#""any""#,
                r#"{"get": "/{a}/{b}"}"#,
                r#"{"@id": "ex:{a}é{b}"}"#,
            ),
            "cannot be read back",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "@from": "$.x[*]"}"#,
            ),
            "the same IRI for each",
        ),
        (
            base(r#""any""#, get, r#"{"@id": "p/{id}"}"#),
            "is not an IRI, a prefixed name",
        ),
        (
            base(r#""any""#, get, r#"{"@id": "exx:p/{id}"}"#),
            "no prefix `exx`",
        ),
        (
            base(r#""any""#, get, r#"{"@id": "{$.url}"}"#),
            "give its path alone",
        ),
        (
            base(r#""any""#, get, r#"{"@id": "ex:a b/{id}"}"#),
            "does not make an IRI",
        ),
        // The node.
        (
            base(r#""any""#, get, r#"{"ex:a": "$.a"}"#),
            "a node needs an @id",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "ex:n": {"@type": "ex:N"}}"#,
            ),
            "`node > ex:n`: a node needs an @id",
        ),
        (
            base(r#""any""#, get, r#"{"@id": "ex:p/{id}", "@graph": []}"#),
            "a node has @from, @id, @type",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "ex:a": "$.a", "http://ex.org/a": "$.b"}"#,
            ),
            "has this property twice",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "ex:a": "$.first-name"}"#,
            ),
            "`['first-name']`",
        ),
        (
            base(r#""any""#, get, r#"{"@id": "ex:p/{id}", "ex:a": 5}"#),
            "not a number",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "ex:a": {"@value": "$.a", "@typ": "x"}}"#,
            ),
            "`@typ` is not known here",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "ex:a": {"@value": "$.a", "@format": "MM/dd/yyyy"}}"#,
            ),
            "@format is for an @type",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "ex:a": {"@value": "$.a", "@map": {"x": "y", "z": {"@id": "ex:z"}}}}"#,
            ),
            "the same kind of term",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "ex:a": {"@value": "$.a", "@map": {}}}"#,
            ),
            "has no codes",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "ex:a": {"@value": "$.a", "@map": {}, "@default": "b"}}"#,
            ),
            "has no codes",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "ex:a": {"@value": "$.a", "@type": "@id", "@language": "en"}}"#,
            ),
            "an IRI has no @language",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "ex:a": {"@value": "a", "@language": "123"}}"#,
            ),
            "is not a language tag",
        ),
        (
            base(
                r#"{"ex:n": {"@value": "1_000", "@type": "http://www.w3.org/2001/XMLSchema#decimal"}}"#,
                get,
                node,
            ),
            "`1_000` is not a valid",
        ),
        (
            base(
                r#""any""#,
                get,
                r#"{"@id": "ex:p/{id}", "ex:a": {"@value": "$.a", "@default": null}}"#,
            ),
            "@default is for a code",
        ),
        // The request.
        (
            base(r#""any""#, r#"{"put": "/p/{id}"}"#, node),
            "`put` is not known here",
        ),
        (
            base(r#""any""#, r#"{"get": "/p/{id}", "post": "/p"}"#, node),
            "only one of them",
        ),
        (
            base(r#""any""#, r#"{"get": "https://evil.example/{id}"}"#, node),
            "must start with `/`",
        ),
        (
            base(r#""any""#, r#"{"get": "//evil.example/{id}"}"#, node),
            "has an empty segment",
        ),
        (
            base(r#""any""#, r#"{"get": "/a/../{id}"}"#, node),
            "`.` or `..` segment",
        ),
        // A URL parser takes these for `..` too.
        (
            base(r#""any""#, r#"{"get": "/a/%2e%2E/{id}"}"#, node),
            "`.` or `..` segment",
        ),
        (
            base(r#""any""#, r#"{"get": "/a/.%2e/{id}"}"#, node),
            "`.` or `..` segment",
        ),
        // With a value of `2e`, this would be a dot.
        (
            base(r#""any""#, r#"{"get": "/a/%{id}"}"#, node),
            "a `%` in a path starts an escape",
        ),
        (
            base(r#""any""#, r#"{"get": "/100%25/%zz/{id}"}"#, node),
            "a `%` in a path starts an escape",
        ),
        (
            base(r#""any""#, r#"{"get": "/p?id={id}"}"#, node),
            "a query goes under `query`",
        ),
        (
            base(r#""any""#, r#"{"get": "/p q/{id}"}"#, node),
            "must be percent-encoded",
        ),
        (
            base(r#""any""#, r#"{"get": "/p/{id}", "body": {}}"#, node),
            "a `get` has no body",
        ),
        (
            base(
                r#""any""#,
                r#"{"get": "/p/{id}", "repeatable": true}"#,
                node,
            ),
            "on a `post`",
        ),
        (
            base(r#""any""#, r#"{"get": "/p/{$.id}"}"#, node),
            "reads the response",
        ),
        (
            base(
                r#""any""#,
                r#"{"get": "/p/{id}", "query": {"{id}": "x"}}"#,
                node,
            ),
            "`request > query > {id}`: a name is sent as it is written",
        ),
        (
            base(
                r#""any""#,
                r#"{"post": "/p/{id}", "body": {"in": [{"a{id}": "x"}]}}"#,
                node,
            ),
            "`request > body > in > a{id}`: a name is sent as it is written",
        ),
        (
            base(r#""any""#, get, node).replace("\"ex\":", "\"urn\": \"http://u.org/\", \"ex\":"),
            "`@context > urn`: cannot be a prefix",
        ),
        (
            base(
                r#""any""#,
                r#"{"get": "/p/{id}", "headers": {"X A": "x"}}"#,
                node,
            ),
            "is not a header name",
        ),
        (
            base(
                r#""any""#,
                r#"{"get": "/p/{id}", "headers": {"X-A": "x\ny"}}"#,
                node,
            ),
            "has a line break",
        ),
        (
            base(
                r#""any""#,
                r#"{"get": "/p/{id}", "headers": {"X-A": "1", "x-a": "2"}}"#,
                node,
            ),
            "is given twice",
        ),
    ] {
        let err = compile_error(&document);
        assert!(
            err.contains(message),
            "expected `{message}`:\n{err}\n{document}"
        );
    }
}

/// However it is spelled: names of headers have no case.
#[test]
fn headers_that_are_not_the_mappings_to_set_are_refused() {
    let with_header = |name: &str| {
        format!(
            r#"{{"version": 1, "subject": "any",
                "request": {{"get": "/p/{{id}}", "headers": {{"{name}": "x"}}}},
                "node": {{"@id": "http://ex.org/{{id}}"}}}}"#
        )
    };
    for name in [
        "Authorization",
        "authorization",
        "Proxy-Authorization",
        "Cookie",
        "Host",
        "Connection",
        "Content-Length",
        "Content-Type",
        "Expect",
        "Keep-Alive",
        "Proxy-Connection",
        "TE",
        "Trailer",
        "Transfer-Encoding",
        "Upgrade",
    ] {
        let err = compile_error(&with_header(name));
        assert!(
            err.contains("credentials belong to the connection"),
            "{name}: {err}"
        );
    }
    assert!(ApiMapping::compile("test", &with_header("X-Customer")).is_ok());
}

#[test]
fn each_property_of_a_node_comes_from_one_mapping() {
    let mapping = |name: &str, id: &str, property: &str| {
        let document = format!(
            r#"{{"version": 1, "@context": {{"ex": "http://ex.org/"}}, "subject": "any",
                 "request": {{"get": "/{name}/{{k}}"}}, "node": {{"@id": "{id}", {property}}}}}"#
        );
        ApiMapping::compile(name, &document).unwrap()
    };
    let a = mapping("a", "ex:p/{k}", r#""@type": "ex:P", "ex:x": "$.x""#);
    let other_property = mapping("b", "ex:p/{k}", r#""ex:y": "$.y""#);
    let other_nodes = mapping("c", "ex:q/{k}", r#""ex:x": "$.x""#);
    assert_eq!(
        check_together(&[a.clone(), other_property, other_nodes]),
        Ok(())
    );

    let clash = |b: ApiMapping| check_together(&[a.clone(), b]).unwrap_err().to_string();
    let same = clash(mapping("d", "ex:p/{k}", r#""ex:x": "$.z""#));
    assert!(
        same.contains("both supply <http://ex.org/x> of the nodes `http://ex.org/p/{}`"),
        "{same}"
    );
    let class = clash(mapping("e", "ex:p/{k}", r#""@type": "ex:Q""#));
    assert!(class.contains("rdf-syntax-ns#type"), "{class}");
    let nested = clash(mapping(
        "f",
        "ex:q/{k}",
        r#""ex:p": {"@from": "$.p", "@id": "ex:p/{$.id}", "ex:x": "$.x"}"#,
    ));
    assert!(nested.contains("<http://ex.org/x>"), "{nested}");
    assert!(clash(a.clone()).contains("the same name"));
}
