//! The published JSON Schema accepts what the compiler does, and refuses the
//! mistakes a schema can see.

use std::cell::RefCell;
use std::collections::HashMap;

use fluree_db_http::{ApiMapping, MAPPING_SCHEMA};
use regex::Regex;
use serde_json::{json, Value};

/// Whether `text` matches one of the schema's few patterns, each compiled once.
fn matches(pattern: &str, text: &str) -> bool {
    thread_local!(static COMPILED: RefCell<HashMap<String, Regex>> = RefCell::default());
    COMPILED.with_borrow_mut(|compiled| {
        compiled
            .entry(pattern.to_owned())
            .or_insert_with(|| Regex::new(pattern).unwrap())
            .is_match(text)
    })
}

/// The part of JSON Schema the published one uses. A keyword outside it
/// panics, so the schema cannot come to rely on something unchecked.
fn valid(schema: &Value, value: &Value, root: &Value) -> bool {
    let Value::Object(keywords) = schema else {
        return schema
            .as_bool()
            .expect("a schema is an object or a boolean");
    };
    let object = value.as_object();
    let known = |name: &str| {
        let named = keywords
            .get("properties")
            .is_some_and(|p| p.get(name).is_some());
        let matched = keywords
            .get("patternProperties")
            .and_then(Value::as_object)
            .is_some_and(|p| p.keys().any(|p| matches(p, name)));
        named || matched
    };
    let all = |schemas: &Value| -> Vec<bool> {
        let schemas = schemas.as_array().unwrap();
        schemas.iter().map(|s| valid(s, value, root)).collect()
    };
    keywords
        .iter()
        .all(|(keyword, arg)| match keyword.as_str() {
            "$schema" | "title" | "description" | "$defs" => true,
            "$ref" => {
                let pointer = arg.as_str().unwrap().strip_prefix('#').unwrap();
                valid(root.pointer(pointer).expect(pointer), value, root)
            }
            "type" => match arg.as_str().unwrap() {
                "object" => value.is_object(),
                "array" => value.is_array(),
                "string" => value.is_string(),
                "boolean" => value.is_boolean(),
                "null" => value.is_null(),
                other => panic!("type {other}"),
            },
            "const" => value == arg,
            "oneOf" => all(arg).iter().filter(|ok| **ok).count() == 1,
            "allOf" => all(arg).iter().all(|ok| *ok),
            "not" => !valid(arg, value, root),
            "required" => object.is_none_or(|o| {
                let names = arg.as_array().unwrap();
                names.iter().all(|n| o.contains_key(n.as_str().unwrap()))
            }),
            "minItems" => value
                .as_array()
                .is_none_or(|items| items.len() as u64 >= arg.as_u64().unwrap()),
            "minProperties" => object.is_none_or(|o| o.len() as u64 >= arg.as_u64().unwrap()),
            "minLength" => value
                .as_str()
                .is_none_or(|s| s.chars().count() as u64 >= arg.as_u64().unwrap()),
            "pattern" => value
                .as_str()
                .is_none_or(|s| matches(arg.as_str().unwrap(), s)),
            "items" => value
                .as_array()
                .is_none_or(|items| items.iter().all(|item| valid(arg, item, root))),
            "propertyNames" => object.is_none_or(|o| o.keys().all(|k| valid(arg, &json!(k), root))),
            "properties" => object.is_none_or(|o| {
                let named = arg.as_object().unwrap();
                o.iter()
                    .all(|(k, v)| named.get(k).is_none_or(|s| valid(s, v, root)))
            }),
            "patternProperties" => object.is_none_or(|o| {
                arg.as_object().unwrap().iter().all(|(pattern, s)| {
                    o.iter()
                        .filter(|(k, _)| matches(pattern, k))
                        .all(|(_, v)| valid(s, v, root))
                })
            }),
            "additionalProperties" => object.is_none_or(|o| {
                o.iter()
                    .filter(|(k, _)| !known(k))
                    .all(|(_, v)| valid(arg, v, root))
            }),
            other => panic!("the test does not check `{other}`"),
        })
}

fn schema() -> Value {
    serde_json::from_str(MAPPING_SCHEMA).expect("the schema is JSON")
}

/// Uses each part of the format at least once.
fn everything() -> Value {
    json!({
        "$schema": "api-mapping.v1.schema.json",
        "version": 1,
        "@context": { "ex": "http://ex.org/", "status": "http://ex.org/status",
                      "xsd": "http://www.w3.org/2001/XMLSchema#" },
        "subject": {
            "@type": ["ex:A", "ex:B"],
            "ex:region": "north",
            "ex:kind": { "@id": "ex:K" },
            "ex:level": { "@value": "3", "@type": "xsd:integer" },
            "ex:account": { "ex:number": "{account}" }
        },
        "request": {
            "post": "/v1/{id}/search",
            "query": { "a": "{account}", "b": ["1", "2"] },
            "headers": { "X-Request-Id": "{new.uuid}", "X-Now": "{new.now}" },
            "body": { "who": "{session.user}", "n": 1.50, "deep": [true, null, "x"] },
            "repeatable": true
        },
        "failure": ["$.fault", "$.results[*].errors"],
        "node": {
            "@from": "$.items[0]",
            "@id": "ex:item/{id}",
            "@type": "ex:Item",
            "status": "$.status",
            "ex:label": "Item {$.n}",
            "ex:fixed": "yes",
            "ex:tag": "$.tags[*]",
            "ex:name": { "@value": "$.name", "@language": "en" },
            "ex:on": { "@value": "$.on", "@type": "xsd:date", "@format": "MM/dd/yyyy" },
            "ex:since": { "@value": "$.at", "@type": "xsd:date", "@format": "iso-date-time" },
            "ex:alias": { "@firstOf": ["$.alias", "$.name", "none"] },
            "ex:url": { "@value": "$.url", "@type": "@id" },
            "ex:owner": { "@id": "ex:person/{$.owner}" },
            "ex:main": { "@id": "ex:item/{$.of}/part/{$.main}", "@sameAnswer": true },
            "ex:code": { "@value": "$.code", "@map": { "A": { "@id": "ex:Active" } }, "@default": null },
            "ex:level": { "@value": "$.level", "@map": { "1": { "@value": "1", "@type": "xsd:integer" } },
                          "@default": { "@value": "0", "@type": "xsd:integer" } },
            "ex:part": {
                "@from": "$.parts[*]", "@id": "ex:item/{id}/part/{$.id}", "@type": ["ex:Part"],
                "ex:maker": { "@from": "$.maker", "@id": "$.uri", "ex:name": "$.name" }
            }
        }
    })
}

#[test]
fn the_schema_accepts_what_compiles() {
    let schema = schema();
    for document in [
        include_str!("fixtures/payee.json"),
        include_str!("fixtures/transfers.json"),
        &everything().to_string(),
    ] {
        ApiMapping::compile("test", document).unwrap_or_else(|e| panic!("{e}\n{document}"));
        let document: Value = serde_json::from_str(document).unwrap();
        assert!(valid(&schema, &document, &schema), "{document:#}");
    }
}

#[test]
fn the_schema_refuses_the_mistakes_it_can_see() {
    let schema = schema();
    let breakages: [(&str, Value); 30] = [
        ("/version", json!(2)),
        ("/version", json!("1")),
        ("/$schema", json!(1)),
        ("/@context", json!({ "ex:": "http://ex.org/" })),
        ("/subject", json!("all")),
        ("/subject", json!({})),
        ("/subject", json!({ "@id": "ex:x" })),
        ("/request", json!({ "query": {} })),
        ("/request", json!({ "get": "/a", "post": "/b" })),
        ("/request", json!({ "put": "/a" })),
        ("/request/post", json!("v1/{id}")),
        ("/request/post", json!("/v1?id={id}")),
        ("/request/headers", json!({ "X-A": 1 })),
        ("/failure", json!("fault")),
        ("/failure", json!(["$"])),
        ("/node", json!({ "ex:a": "$.a" })),
        ("/node/@from", json!("items")),
        ("/node/ex:fixed", json!(5)),
        ("/node/ex:part", json!({ "ex:a": "$.a" })),
        ("/node/ex:part", json!({ "@id": "ex:a", "@graph": [] })),
        ("/node/ex:code", json!({ "@value": "$.a", "@map": {} })),
        (
            "/node/ex:code",
            json!({ "@value": "$.a", "@map": {}, "@default": "x" }),
        ),
        (
            "/node/ex:code",
            json!({ "@value": "$.a", "@typ": "xsd:date" }),
        ),
        ("/node/ex:code", json!({ "@value": "$.a", "@id": "ex:a" })),
        ("/node/ex:main/@sameAnswer", json!(false)),
        (
            "/node/ex:main",
            json!({ "@id": "ex:item/{id}/part/1", "@sameAnswer": true, "ex:a": "$.a" }),
        ),
        ("/node/ex:code", json!({ "@firstOf": "$.a" })),
        ("/node/ex:code", json!({ "@firstOf": ["$.a"] })),
        ("/node/ex:code", json!({ "@firstOf": ["$.a", 1] })),
        (
            "/node/ex:code",
            json!({ "@value": "$.a", "@firstOf": ["$.a", "$.b"] }),
        ),
    ];
    for (at, value) in breakages {
        let mut document = everything();
        *document.pointer_mut(at).expect(at) = value;
        let text = document.to_string();
        assert!(!valid(&schema, &document, &schema), "accepted {at}: {text}");
        assert!(
            ApiMapping::compile("test", &text).is_err(),
            "compiled {at}: {text}"
        );
    }
}

/// Every place in `document`, as a JSON pointer.
fn places(document: &Value, at: &str, out: &mut Vec<String>) {
    out.push(at.to_owned());
    let mut each = |key: &str, value: &Value| {
        let key = key.replace('~', "~0").replace('/', "~1");
        places(value, &format!("{at}/{key}"), out);
    };
    match document {
        Value::Object(members) => members.iter().for_each(|(k, v)| each(k, v)),
        Value::Array(items) => (0..).zip(items).for_each(|(i, v)| each(&format!("{i}"), v)),
        _ => {}
    }
}

/// Puts other values in each place and other members in each object. An editor
/// must not mark as wrong what the compiler takes.
#[test]
fn whatever_compiles_fits_the_schema() {
    let schema = schema();
    let values = [
        json!(null),
        json!(true),
        json!(1),
        json!(""),
        json!("1"),
        json!("x"),
        json!("ex:x"),
        json!("@id"),
        json!("{id}"),
        json!("$.a"),
        json!("$.a[*]"),
        json!([]),
        json!(["ex:x"]),
        json!({}),
        json!({ "@id": "ex:x" }),
        json!({ "@value": "x" }),
        json!({ "@value": "$.a" }),
        json!({ "x": "ex:x" }),
        json!(["$.a", "$.b"]),
        json!({ "@firstOf": ["$.a", "$.b"] }),
    ];
    let names = [
        "",
        "x",
        "ex:x",
        "@id",
        "@sameAnswer",
        "@type",
        "@value",
        "@firstOf",
        "@language",
        "@format",
        "@map",
        "@default",
        "@from",
        "$schema",
        "query",
        "headers",
        "body",
    ];
    let mut at = Vec::new();
    places(&everything(), "", &mut at);
    let mut changed = Vec::new();
    for at in &at {
        let place = everything().pointer(at).expect(at).clone();
        let mut put = |value: Value| {
            let mut document = everything();
            *document.pointer_mut(at).expect(at) = value;
            changed.push(document);
        };
        for value in &values {
            put(value.clone());
            if let Value::Object(members) = &place {
                for name in names {
                    let mut members = members.clone();
                    members.insert(name.into(), value.clone());
                    put(members.into());
                }
            }
        }
    }
    let compiled: Vec<&Value> = changed
        .iter()
        .filter(|d| ApiMapping::compile("test", &d.to_string()).is_ok())
        .collect();
    assert!(compiled.len() > 500, "only {} compiled", compiled.len());
    for document in compiled {
        assert!(valid(&schema, document, &schema), "{document}");
    }
}
