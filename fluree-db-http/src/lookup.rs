//! What a mapping needs beyond its document to be asked about one subject: the
//! inputs in the subject's IRI, whether it supplies a property, and which calls
//! are the same call.

use std::collections::{HashMap, HashSet};

use fluree_db_r2rml::mapping::{constant_prefix, TriplesMap};
use fluree_db_r2rml::materialize::{expand_template_as, TemplateReverser};

use crate::compile::{predicates_of, ApiMapping, InputSource, INPUT, IRI_ESCAPE};
use crate::error::Result;
use crate::request::{RenderedRequest, Values};
use crate::template::GENERATED;

/// Equal for two requests only if they are the same request, but for the values
/// generated for each call.
///
/// It is the request filled twice, with a character for each generated value
/// that differs between the two. No other character does, so text that merely
/// looks like a generated value is never taken for one.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RequestIdentity([RenderedRequest; 2]);

impl ApiMapping {
    /// The map of the subjects a request is made for: those of the node the
    /// response is read into.
    fn subjects(&self) -> &TriplesMap {
        &self.triples_maps()[0]
    }

    /// The IRI template of the subjects it can be asked about, as the mapping
    /// writes it.
    pub fn subject_template(&self) -> String {
        let subject = &self.subjects().subject_map;
        subject
            .template
            .as_deref()
            .or(subject.constant.as_deref())
            .unwrap_or_default()
            .replace(INPUT, "")
    }

    /// The request's inputs that `subject`, an IRI, holds, or `None` for one that
    /// its `@id` does not make. One that spells a value another way than the template
    /// does (`%31` for `1`) is another IRI, and no node has it. `None` too for a
    /// key that a request cannot ask about, such as an empty one: no answer
    /// could be about it, and one such IRI in a ledger would otherwise fail every
    /// query that reaches it.
    pub fn values_for(&self, subject: &str) -> Option<Values> {
        let map = &self.subjects().subject_map;
        let Some(template) = map.template.as_deref() else {
            // An `@id` that is a whole IRI of the response could be any.
            let could_be = map.constant.as_deref().is_none_or(|iri| iri == subject);
            return could_be.then(Values::default);
        };
        let Some(reverser) = TemplateReverser::new(template, IRI_ESCAPE) else {
            // It holds no input, or it would have been refused. What it makes is
            // compared with `subject` once there is a response.
            return subject
                .starts_with(constant_prefix(template))
                .then(Values::default);
        };
        let read = reverser.reverse(subject)?;
        let columns = read.iter().map(|(k, v)| (k.clone(), Some(v.clone())));
        if expand_template_as(template, IRI_ESCAPE, &columns.collect()).ok()? != subject {
            return None;
        }
        let mut values = Values::default();
        for (column, value) in read {
            if let Some(name) = column.strip_prefix(INPUT) {
                values.insert(name, value);
            }
        }
        (!self.is_misdirected(&values)).then_some(values)
    }

    /// The IRI of the root node with these key cells, by column.
    pub(crate) fn subject_of(&self, keys: &HashMap<String, Option<String>>) -> Option<String> {
        let map = &self.subjects().subject_map;
        if let Some(column) = &map.column {
            return keys.get(column)?.clone();
        }
        match &map.template {
            Some(template) => expand_template_as(template, IRI_ESCAPE, keys).ok(),
            None => map.constant.clone(),
        }
    }

    /// Whether its nodes can have a triple of `predicate`.
    pub fn supplies(&self, predicate: &str) -> bool {
        self.triples_maps()
            .iter()
            .any(|map| predicates_of(map).contains(&predicate))
    }

    /// The columns that hold what `predicates` read, by table, and the keys of
    /// every node.
    pub(crate) fn columns_for(&self, predicates: &[&str]) -> HashSet<(&str, &str)> {
        let mut columns = HashSet::new();
        for map in self.triples_maps() {
            let Some(table) = map.table_name() else {
                continue;
            };
            let read = map.predicate_object_maps.iter().filter(|pom| {
                pom.predicate_map
                    .as_constant()
                    .is_some_and(|p| predicates.contains(&p))
            });
            let read = read.flat_map(|pom| pom.object_map.referenced_columns());
            columns.extend(
                map.subject_columns()
                    .into_iter()
                    .chain(read)
                    .map(|c| (table, c)),
            );
        }
        columns
    }

    /// Which request `values` make.
    pub fn request_identity(&self, values: &Values) -> Result<RequestIdentity> {
        let filled = |stand_ins: [&str; 2]| {
            let mut values = values.clone();
            for (name, stand_in) in GENERATED.into_iter().zip(stand_ins) {
                values.insert(name, stand_in);
            }
            self.render_request(&values)
        };
        Ok(RequestIdentity([filled(["0", "0"])?, filled(["1", "2"])?]))
    }

    /// Why a query cannot use this mapping yet, although it is a valid one.
    pub fn not_queryable(&self) -> Option<&'static str> {
        let from = |source| self.inputs().iter().any(|input| input.source == source);
        if from(InputSource::Session) {
            return Some("its request uses a `session.` value");
        }
        if !self.root.children.is_empty() {
            return Some("it has a node nested in another");
        }
        None
    }
}

impl Values {
    /// The values made for each call: `new.uuid` and `new.now`.
    pub fn generated() -> [(&'static str, String); 2] {
        let [uuid, now] = GENERATED;
        [
            (uuid, uuid::Uuid::new_v4().to_string()),
            (
                now,
                chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            ),
        ]
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use crate::json::Json;
    use crate::request::Values;
    use crate::ApiMapping;

    fn mapping(node: &str, request: &str) -> ApiMapping {
        let text = format!(
            r#"{{"version": 1, "@context": {{"ex": "http://ex/"}}, "subject": "any",
                "request": {request}, "node": {node}}}"#
        );
        ApiMapping::compile("m", &text).unwrap()
    }

    fn payee() -> ApiMapping {
        mapping(
            r#"{"@id": "http://ex/payee/{id}", "@type": "ex:Payee", "ex:status": "$.status",
                "ex:tag": "$.tags[*]", "ex:age": "$.age"}"#,
            r#"{"get": "/payees/{id}", "headers": {"X-Id": "{new.uuid}"}}"#,
        )
    }

    #[test]
    fn a_subject_gives_the_inputs_in_its_iri() {
        let id = |iri: &str| {
            payee()
                .values_for(iri)
                .map(|v| v.get("id").unwrap().to_owned())
        };
        assert_eq!(id("http://ex/payee/8f2").as_deref(), Some("8f2"));
        assert_eq!(id("http://ex/payee/a%2Fb").as_deref(), Some("a/b"));
        assert_eq!(id("http://ex/other/8f2"), None);
        assert_eq!(id("http://ex/payee/José").as_deref(), Some("José"));
        assert_eq!(id("http://ex/payee/東京").as_deref(), Some("東京"));
        assert_eq!(
            id("http://ex/payee/ann@x.com").as_deref(),
            Some("ann@x.com")
        );
        assert_eq!(id("http://ex/payee/Jos%C3%A9"), None, "nor `José`");
        assert_eq!(
            id("http://ex/payee/%31"),
            None,
            "not how the mapping writes `1`"
        );
        assert_eq!(payee().subject_template(), "http://ex/payee/{id}");
    }

    #[test]
    fn one_request_whatever_is_generated_for_it() {
        let mapping = payee();
        let one = mapping.values_for("http://ex/payee/1").unwrap();
        let two = mapping.values_for("http://ex/payee/2").unwrap();
        let identity = |values| mapping.request_identity(values).unwrap();
        assert_eq!(identity(&one), identity(&one));
        assert_ne!(identity(&one), identity(&two));
        let mut again = one.clone();
        for (name, value) in Values::generated() {
            again.insert(name, value);
        }
        assert_eq!(identity(&one), identity(&again));
    }

    /// Whatever a request is filled with in a generated value's place, it is
    /// told from it.
    #[test]
    fn text_is_never_taken_for_a_generated_value() {
        let node = r#"{"@id": "http://ex/p/{id}", "ex:a": "$.a"}"#;
        let headers = |value: &str| {
            let request = format!(r#"{{"get": "/p/{{id}}", "headers": {{"X-Id": "{value}"}}}}"#);
            let mapping = mapping(node, &request);
            let values = mapping.values_for("http://ex/p/0").unwrap();
            mapping.request_identity(&values).unwrap()
        };
        let written = [
            "{new.uuid}",
            "{new.now}",
            "new.uuid",
            "new.now",
            "0",
            "1",
            "2",
            "",
            "{id}",
            "{new.uuid}{id}",
            "{id}{new.uuid}",
            "{new.uuid}{new.now}",
        ];
        for (i, one) in written.iter().enumerate() {
            for other in &written[..i] {
                // `{id}` is `0` here.
                let alike = [one, other].iter().all(|text| ["0", "{id}"].contains(text));
                assert_eq!(headers(one) == headers(other), alike, "{one} {other}");
            }
        }
    }

    /// Wherever the request puts it, and whatever else it needs.
    #[test]
    fn a_key_no_request_can_ask_about_is_no_subject_of_it() {
        let node = r#"{"@id": "http://ex/p/{id}", "ex:a": "$.a"}"#;
        let asks = |request: &str, key: &str| {
            let subject = format!("http://ex/p/{key}");
            mapping(node, request).values_for(&subject).is_some()
        };
        let path = r#"{"get": "/p/{id}/{new.uuid}"}"#;
        let query = r#"{"get": "/p", "query": {"id": "{id}"}}"#;
        for request in [path, query] {
            assert!(!asks(request, ""), "{request}");
            assert!(asks(request, "1") && asks(request, "a%2F..b"), "{request}");
        }
        for dots in [".", "..", "a%2F..%2Fb"] {
            assert!(!asks(path, dots), "{dots}");
            assert!(asks(query, dots), "{dots}");
        }
    }

    /// A query is not failed by a property it does not read.
    #[test]
    fn only_what_is_read_is_checked() {
        let mapping = payee();
        let mut values = Values::default();
        values.insert("id", "1");
        let response = Json::parse(r#"{"status": "OPEN", "tags": ["a", "b"], "age": 7}"#).unwrap();
        assert!(mapping.read_response(&response, &values).is_err(), "age");
        let rows = |predicates: &[&str]| {
            let subjects = HashSet::from(["http://ex/payee/1"]);
            let tables = mapping
                .read_answer(&response, &values, predicates, &subjects)
                .unwrap();
            mapping.triples(&tables).unwrap()
        };
        assert_eq!(
            rows(&["http://ex/status"]),
            [
                "<http://ex/payee/1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://ex/Payee> .",
                "<http://ex/payee/1> <http://ex/status> \"OPEN\" .",
            ]
        );
        assert_eq!(rows(&["http://ex/tag"]).len(), 3);
        assert!(mapping.supplies("http://ex/tag") && !mapping.supplies("http://ex/other"));
    }

    /// An API may list more than it was asked for. What it says of the rest is
    /// not read, so it is neither shown nor able to fail the query.
    #[test]
    fn only_the_subjects_asked_about_are_read() {
        let response = Json::parse(
            r#"[{"id": 1, "of": "a", "a": "x", "url": "http://u/1"},
                {"id": 2, "of": "b", "a": {"not": "text"}, "url": "http://u/2"},
                {"of": "c", "a": "no id"},
                {"id": 3, "of": "a", "a": "y", "url": "http://u/3"}]"#,
        )
        .unwrap();
        let mut values = Values::default();
        values.insert("k", "K");
        let read = |id: &str, subjects: &[&str]| {
            let node = format!(r#"{{"@from": "$[*]", "@id": "{id}", "ex:a": "$.a"}}"#);
            let mapping = mapping(&node, r#"{"get": "/l/{new.uuid}"}"#);
            for subject in subjects {
                assert!(mapping.values_for(subject).is_some(), "{id}: {subject}");
            }
            let subjects = subjects.iter().copied().collect();
            let tables = mapping
                .read_answer(&response, &values, &["http://ex/a"], &subjects)
                .unwrap();
            let triples = mapping.triples(&tables).unwrap();
            let subject = |t: &String| t.split(' ').next().unwrap().to_owned();
            triples.iter().map(subject).collect::<Vec<_>>()
        };
        for (id, one, three, other) in [
            (
                "http://ex/{$.id}",
                "http://ex/1",
                "http://ex/3",
                "http://ex/9",
            ),
            // One that cannot be read back is compared as it is made.
            (
                "http://ex/{$.id}-{$.of}",
                "http://ex/1-a",
                "http://ex/3-a",
                "http://ex/9",
            ),
            ("$.url", "http://u/1", "http://u/3", "http://ex/9"),
        ] {
            let iri = |iri: &str| format!("<{iri}>");
            assert_eq!(read(id, &[one, other]), [iri(one)], "{id}");
            assert_eq!(read(id, &[one, three]), [iri(one), iri(three)], "{id}");
            assert_eq!(read(id, &[other]), [""; 0], "{id}");
        }
    }

    #[test]
    fn a_mapping_no_query_can_use_yet_says_why() {
        assert_eq!(payee().not_queryable(), None);
        for (node, request, reason) in [
            (
                r#"{"@id": "http://ex/p/{id}", "ex:a": "$.a"}"#,
                r#"{"get": "/p/{id}", "headers": {"X-C": "{session.customer}"}}"#,
                "session.",
            ),
            (
                r#"{"@id": "http://ex/p/{id}", "ex:a": {"@id": "http://ex/a/{$.a}", "ex:b": "$.b"}}"#,
                r#"{"get": "/p/{id}"}"#,
                "nested",
            ),
        ] {
            let why = mapping(node, request).not_queryable();
            assert!(why.is_some_and(|w| w.contains(reason)), "{reason}: {why:?}");
        }
    }
}
