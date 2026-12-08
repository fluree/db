"""RDF documents to and from quads: fluree.parse(), fluree.serialize(), and
quads written to a ledger."""

import json
import pickle
from decimal import Decimal

import pytest

import fluree
from fluree import IRI, BlankNode, InvalidRequestError, LangString, Literal, Quad, Triple

EX = "http://example.org/"
REIFIES = IRI("http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies")
XSD = "http://www.w3.org/2001/XMLSchema#"
PREFIXES = f"PREFIX ex: <{EX}>\nPREFIX xsd: <{XSD}>\n"


def ex(name):
    return IRI(EX + name)


def test_jsonld_unmapped_terms_and_context_direction():
    doc = {"@context": {"@language": "ar", "@direction": "rtl", "p": EX + "p"},
           "@id": EX + "s", "p": "مرحبا"}
    expected = [Quad(ex("s"), ex("p"), LangString("مرحبا", "ar", "rtl"))]
    assert fluree.parse(doc, reject_unmapped_terms=True) == expected
    doc["typo"] = []
    assert fluree.parse(doc) == expected
    with pytest.raises(InvalidRequestError, match="Unmapped JSON-LD term 'typo'"):
        fluree.parse(doc, reject_unmapped_terms=True)


def test_jsonld_context_urls_require_an_explicit_vocab_in_strict_mode():
    expected = [Quad(ex("s"), ex("name"), "Ann")]
    for ctx in [EX.rstrip("/"), [None, EX], {"@vocab": EX}]:
        doc = {"@context": ctx, "@id": EX + "s", "name": "Ann"}
        assert fluree.parse(doc) == expected
        if isinstance(ctx, dict):
            assert fluree.parse(doc, reject_unmapped_terms=True) == expected
        else:
            with pytest.raises(InvalidRequestError, match="string @context"):
                fluree.parse(doc, reject_unmapped_terms=True)
    for doc in [
        {"@id": EX + "s", EX + "child": {"@context": EX, "name": "Ann"}},
        {"@context": {"unused": {"@id": EX + "unused", "@context": EX}}},
    ]:
        with pytest.raises(InvalidRequestError, match="string @context"):
            fluree.parse(doc, reject_unmapped_terms=True)


def test_strict_jsonld_rejects_the_same_bad_terms_on_parse_and_write():
    p = EX + "p"
    node = {"@id": EX + "s", EX + "valid": 1}
    cases = [
        ({"@id": EX + "bad id"}, "bad id"),
        ({"@context": {"@base": EX}, "@id": "bad id/../ok"}, "bad id"),
        ({"@context": {"@base": EX + "bad base"}, "@id": "ok"}, "bad base"),
        ({EX + "bad%xx": []}, "bad%xx"),
        ({p: {"@id": EX + "bad ref"}}, "bad ref"),
        ({"@type": EX + "bad class"}, "bad class"),
        ({"@id": EX + "bad graph", "@graph": [{p: 1}]}, "bad graph"),
        ({"@context": {"ref": {"@id": p, "@type": "@id"}}, "ref": "relative"}, "relative"),
        ({p: {"@value": "x", "@type": "relative"}}, "relative"),
        ({p: {"@value": "x", "@type": "_:dt"}}, "_:dt"),
        ({p: {"@value": "x", "@type": EX + "bad%"}}, "bad%"),
        ({p: {"@value": "x", "@type": "unmapped:dt"}}, "unmapped"),
        ({"@context": {"p": {"@id": p, "@type": "unmapped:dt"}}, "p": "x"}, "unmapped"),
        ({"@context": {"kind": "@type"}, p: {"@value": "x", "kind": "relative"}}, "relative"),
        ({"@context": {"p": {"@id": p, "@context": {"kind": "@type"}}},
          "p": {"@value": "x", "kind": "relative"}}, "relative"),
        ({"@context": {"p": {"@id": p, "@type": "relative"}}, "p": [1, True]}, "relative"),
        ({p: {"@value": "x", "@language": "not a lang"}}, "language tag"),
        ({p: {"@value": "x", "@language": 42}}, "@language"),
        ({p: {"@value": 42, "@language": "en"}}, "language"),
        ({"@context": {"@language": "en-123456789"}, p: "x"}, "language tag"),
        ({"@context": {"p": {"@id": p, "@language": False}}, "p": "x"}, "@language"),
        ({"@context": {"p": {"@id": p, "@container": "@language"}}, "p": {"x-": "x"}},
         "language tag"),
    ]
    opts = {"rejectUnmappedTerms": True}
    with fluree.connect(":memory:") as conn:
        ledger = conn.create("badterms")
        for fields, error in cases:
            doc = {**node, **fields}
            with pytest.raises(InvalidRequestError, match=error):
                fluree.parse(doc, reject_unmapped_terms=True)
            for write in (ledger.insert, ledger.upsert):
                with pytest.raises(InvalidRequestError, match=error):
                    write({**doc, "opts": opts})
            with pytest.raises(InvalidRequestError, match=error):
                ledger.update({"insert": doc, "opts": opts})
        assert not ledger.query({"select": "?v", "where": {"@id": EX + "s", EX + "valid": "?v"}})


def test_strict_jsonld_preserves_valid_terms_and_opaque_json():
    ctx = {"@base": EX, "p": {"@id": EX + "p", "@type": "custom"},
           "label": EX + "label", "json": {"@id": EX + "json", "@type": "@json"}}
    doc = {"@context": ctx, "@id": "café%20noir", "p": "x",
           "label": {"@language": "zh-Hant-TW", "@direction": "ltr", "@value": "茶"},
           "json": {"@id": "bad id", "@language": "not a lang"}}
    quads = fluree.parse(doc, reject_unmapped_terms=True)
    assert Quad(ex("café%20noir"), ex("p"), Literal("x", EX + "custom")) in quads
    assert Quad(ex("café%20noir"), ex("label"), LangString("茶", "zh-Hant-TW", "ltr")) in quads
    with fluree.connect(":memory:") as conn:
        ledger = conn.create("goodterms")
        ledger.insert({**doc, "opts": {"rejectUnmappedTerms": True}})
        query = {"select": "?s", "where": {"@id": "?s", EX + "p": {"@value": "x", "@type": EX + "custom"}}}
        assert ledger.query(query) == [EX + "café%20noir"]

        # A mapped datatype may itself use an opaque scheme.
        opaque = {"@context": {"ns": "custom:", "p": {"@id": EX + "p", "@type": "ns:kind"}},
                  "@id": EX + "item", "p": "x"}
        assert fluree.parse(opaque, reject_unmapped_terms=True) == [
            Quad(ex("item"), ex("p"), Literal("x", "custom:kind"))]
        ledger.insert({**opaque, "opts": {"rejectUnmappedTerms": True}})


def test_invalid_rdf_language_tag_fails_on_default_read_and_write():
    doc = {"@id": EX + "s", EX + "p": {"@value": "x", "@language": "not a lang"}}
    with pytest.raises(InvalidRequestError, match="invalid language tag"):
        fluree.parse(doc)
    with fluree.connect(":memory:") as conn:
        ledger = conn.create("invalidlang")
        with pytest.raises(InvalidRequestError, match="invalid language tag"):
            ledger.insert(doc)


@pytest.mark.parametrize("strict", [False, True])
def test_jsonld_import_is_rejected_at_each_context_boundary(strict):
    imported = {"@import": EX + "remote"}
    for ctx in [imported, [None, imported],
                {"unused": {"@id": EX + "unused", "@context": imported}},
                {"unused": {"@id": EX + "unused", **imported}}]:
        with pytest.raises(InvalidRequestError, match="@import"):
            fluree.parse({"@context": ctx, "@id": EX + "s"}, reject_unmapped_terms=strict)
    payload = {"@context": imported}
    doc = {"@context": {"data": {"@id": EX + "data", "@type": "@json"}},
           "@id": EX + "s", "data": payload}
    assert len(fluree.parse(doc, reject_unmapped_terms=strict)) == 1


def test_jsonld_property_names_and_prefixes_have_distinct_roles():
    ctx = {"name": "http://schema.org/name",
           "ns": {"@id": EX + "field", "@prefix": True, "@type": "@id"}}
    quads = fluree.parse({"@context": ctx, "@id": EX + "s", "name:x": "v", "ns:x": "v"})
    assert set(quads) == {Quad(ex("s"), IRI("name:x"), "v"), Quad(ex("s"), ex("fieldx"), "v")}


def test_jsonld_serializer_preserves_a_non_delimited_namespace():
    quads = [Quad(ex("s"), ex("fieldx"), 3)]
    doc = json.loads(fluree.serialize(quads, "jsonld", prefixes={"p": EX + "field"}))
    assert doc["@context"]["p"] == {"@id": EX + "field", "@prefix": True}
    assert fluree.parse(doc) == quads


def test_directional_jsonld_query_matches_only_the_written_language_and_direction():
    with fluree.connect(":memory:") as conn:
        ledger = conn.create("direction")
        for label, direction in [("a", "rtl"), ("b", "ltr"), ("c", None)]:
            ledger.insert({"@context": {"@vocab": EX, "@language": "ar", "@direction": direction},
                           "@id": EX + label, "title": "مرحبا"})
        query = {"@context": {"@language": "ar", "@direction": "rtl"},
                 "select": "?s", "where": {"@id": "?s", EX + "title": "مرحبا"}}
        assert ledger.query(query) == [EX + "a"]
        with pytest.raises(InvalidRequestError, match="Unmapped JSON-LD term 'typo'"):
            ledger.insert({"@id": EX + "d", EX + "title": "ok", "typo": 1,
                           "opts": {"rejectUnmappedTerms": True}})
        assert not list(ledger.query({"select": ["?v"], "where": {"@id": EX + "d", EX + "title": "?v"}}))


def test_jsonld_literal_aliases_and_none_in_reads_writes_and_queries():
    ctx = {"p": {"@id": EX + "p", "@type": "@none"}, "text": "@value", "lang": "@language"}
    docs = [{"@context": ctx, "@id": EX + label, "p": value}
            for label, value in [("fr", {"text": "01", "lang": "fr"}),
                                 ("en", {"@value": "01", "lang": "en"}),
                                 ("str", "01"), ("num", 1)]]
    assert [fluree.parse(doc)[0].object for doc in docs] == [
        LangString("01", "fr"), LangString("01", "en"), "01", 1]
    with fluree.connect(":memory:") as conn:
        ledger = conn.create("literal-aliases")
        for doc in docs:
            ledger.insert(doc)

        def subjects(value, context=ctx):
            return ledger.query({"@context": context, "select": "?s",
                                 "where": {"@id": "?s", "p": value}})

        assert subjects({"text": "01", "lang": "fr"}) == [EX + "fr"]
        assert subjects("01", {**ctx, "@language": "en"}) == [EX + "en"]
        assert subjects(1) == [EX + "num"]


def test_every_format_reads_the_same_quads():
    triples = [Quad(ex("a"), ex("p"), ex("b")), Quad(ex("a"), ex("name"), "A")]
    texts = {
        "turtle": PREFIXES + 'ex:a ex:p ex:b ; ex:name "A" .',
        "ntriples": f'<{EX}a> <{EX}p> <{EX}b> .\n<{EX}a> <{EX}name> "A" .\n',
    }
    for format, text in texts.items():
        assert set(fluree.parse(text, format)) == set(triples), format

    quads = [*triples, Quad(ex("a"), ex("p"), ex("c"), ex("g"))]
    texts = {
        "trig": PREFIXES + 'ex:a ex:p ex:b ; ex:name "A" . ex:g { ex:a ex:p ex:c }',
        "nquads": texts["ntriples"] + f"<{EX}a> <{EX}p> <{EX}c> <{EX}g> .\n",
    }
    for format, text in texts.items():
        assert set(fluree.parse(text, format)) == set(quads), format


def test_rdf_1_2_reads_whole():
    quads = fluree.parse(
        PREFIXES
        + """
        ex:alice ex:knows ex:bob {| ex:since 2020 |} .
        ex:claim <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( ex:carol ex:age 30 )>> .
        ex:doc ex:says <<( ex:dave ex:says <<( ex:eve ex:age 7 )>> )>> .
        """,
        "turtle",
    )
    knows = Triple(ex("alice"), ex("knows"), ex("bob"))
    links = {q.object: q.subject for q in quads if q.predicate == REIFIES}
    assert set(links) == {knows, Triple(ex("carol"), ex("age"), 30)}
    reifier = links[knows]
    assert isinstance(reifier, BlankNode)
    assert Quad(reifier, ex("since"), 2020) in quads
    # The annotation asserts its triple; the claim does not.
    assert Quad(ex("alice"), ex("knows"), ex("bob")) in quads
    assert not any(q.subject == ex("carol") for q in quads)
    nested = next(q.object for q in quads if q.predicate == ex("says"))
    assert nested.object == Triple(ex("eve"), ex("age"), 7)


def test_blank_nodes_keep_their_labels_and_anonymous_ones_get_fresh_ones():
    quads = fluree.parse(PREFIXES + "_:b1 ex:p [ ex:q ex:r ] .", "turtle")
    subjects = {q.subject for q in quads}
    assert BlankNode("b1") in subjects
    (anonymous,) = subjects - {BlankNode("b1")}
    assert isinstance(anonymous, BlankNode) and anonymous != "b1"
    # Fresh labels are ones every format writes as they are.
    assert not anonymous.startswith("-")
    assert set(fluree.parse(fluree.serialize(quads, "ntriples"), "ntriples")) == set(quads)


def test_a_collection_reads_as_its_rdf_list():
    rdf = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
    quads = fluree.parse(PREFIXES + "ex:s ex:list ( 1 2 ) .", "turtle")
    by_predicate = {}
    for q in quads:
        by_predicate.setdefault(q.predicate[len(rdf) :] if q.predicate.startswith(rdf) else "list", []).append(q)
    assert sorted(q.object for q in by_predicate["first"]) == [1, 2]
    assert len(by_predicate["rest"]) == 2 and len(by_predicate["list"]) == 1


@pytest.mark.parametrize("compact", [False, True], ids=["explicit", "list-container"])
def test_nested_jsonld_lists_preserve_the_rdf_graph(compact, tmp_path):
    text = {"@value": "a", "@language": "fr"}
    row = [text, text, {"@id": EX + "b"}]
    if compact:
        term = {"@id": EX + "items", "@container": "@list"}
        value = [row, [], [[3]], 7]
    else:
        term = EX + "items"
        value = {"@list": [{"@list": row}, {"@list": []}, {"@list": [{"@list": [3]}]}, 7]}
    graph = {"@id": EX + "g", "@graph": [{"@id": EX + "s", "items": value}]}
    context = {"items": term}
    doc = {"@context": context, "@graph": [graph]}
    pattern = 'ex:s ex:items ( ("a"@fr "a"@fr ex:b) () ((3)) 7 )'
    expected = fluree.canonicalize(fluree.parse(PREFIXES + f"ex:g {{ {pattern} }}", "trig"))
    assert fluree.canonicalize(fluree.parse(doc)) == expected

    def check(ledger):
        stored = fluree.parse(ledger.export(format="nquads", all_graphs=True), "nquads")
        assert fluree.canonicalize(stored) == expected
        # The deeply nested 3 is also a direct value of the compact property's index.
        assert ledger.query(PREFIXES + "ASK { GRAPH ex:g { ex:s ex:items 3 } }")

    with fluree.connect(tmp_path / "db") as conn:
        ledger = conn.create("nested-lists")
        ledger.insert(doc)
        check(ledger)
        ledger.reindex()
        check(ledger)
    with fluree.connect(tmp_path / "db") as conn:
        ledger = conn.ledger("nested-lists")
        check(ledger)
        # Same leaves in the same order, but the 3 is nested one level less.
        other = 'ex:s ex:items ( ("a"@fr "a"@fr ex:b) () (3) 7 )'
        ledger.update(PREFIXES + f"DELETE WHERE {{ GRAPH ex:g {{ {other} }} }}")
        check(ledger)
        ledger.update({"@context": context, "delete": graph})
        assert not fluree.parse(ledger.export(format="nquads", all_graphs=True), "nquads")

        source = tmp_path / "source"
        source.mkdir()
        (source / "lists.jsonld").write_text(json.dumps(doc))
        imported = conn.create("imported", source=source)
        check(imported)
        imported.update(PREFIXES + f"DELETE WHERE {{ GRAPH ex:g {{ {pattern} }} }}")
        assert not fluree.parse(imported.export(format="nquads", all_graphs=True), "nquads")


def test_a_ledger_of_rdf_lists_stores_each_list_as_its_cells(tmp_path):
    rdf = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
    with fluree.connect(tmp_path / "db") as conn:
        ledger = conn.create("rdf-lists", lists="rdf")
        assert ledger.info()["dataModel"]["listStorage"] == "rdf"
        ledger.update(PREFIXES + "INSERT DATA { ex:s ex:p ( 1 2 ) }")
        assert ledger.query(PREFIXES + f"ASK {{ ex:s ex:p ?head . ?head <{rdf}first> 1 }}")
        assert conn.create("compact-lists").info()["dataModel"]["listStorage"] == "compact"
        with pytest.raises(InvalidRequestError):
            conn.create("shared-lists", lists="shared")
        source = tmp_path / "source"
        source.mkdir()
        (source / "data.ttl").write_text(f"<{EX}s> <{EX}p> ( 1 2 ) .")
        with pytest.raises(InvalidRequestError):
            conn.create("imported-rdf-lists", source=source, lists="rdf")


def test_literals_are_python_values():
    quads = fluree.parse(
        PREFIXES
        + """ex:s ex:int 42 ; ex:dec 1.50 ; ex:dbl 1.5e0 ; ex:bool true ;
              ex:lang "hi"@en--ltr ; ex:other "x"^^ex:custom ; ex:lead "01"^^xsd:integer .""",
        "turtle",
    )
    values = {q.predicate[len(EX) :]: q.object for q in quads}
    assert values["int"] == 42 and type(values["int"]) is int
    assert values["dec"] == Decimal("1.50")
    assert values["dbl"] == 1.5 and type(values["dbl"]) is float
    assert values["bool"] is True
    assert values["lang"] == LangString("hi", "en--ltr")
    assert values["other"] == Literal("x", EX + "custom")
    assert values["lead"] == 1


def test_lexical_literals_keep_their_spelling():
    doc = (
        f'<{EX}s> <{EX}int> "01"^^<{XSD}integer> .\n'
        f'<{EX}s> <{EX}dbl> "1.0E0"^^<{XSD}double> .\n'
        f'<{EX}s> <{EX}bool> "1"^^<{XSD}boolean> .\n'
        f'<{EX}s> <{EX}when> "2020-01-01T00:00:00.000Z"^^<{XSD}dateTime> .\n'
        f'<{EX}s> <{EX}str> "x" .\n'
        f'<{EX}s> <{EX}lang> "y"@en .\n'
        f'<{EX}s> <{EX}says> <<( <{EX}a> <{EX}b> "+2"^^<{XSD}integer> )>> .\n'
    )
    quads = fluree.parse(doc, "ntriples", literals="lexical")
    values = {q.predicate[len(EX) :]: q.object for q in quads}
    assert values["int"] == Literal("01", XSD + "integer")
    assert values["bool"] == Literal("1", XSD + "boolean")
    assert values["str"] == "x" and type(values["str"]) is str
    assert values["lang"] == LangString("y", "en")
    assert values["says"].object == Literal("+2", XSD + "integer")
    assert fluree.serialize(quads, "ntriples") == doc
    turtle = fluree.serialize(quads, "turtle")
    assert fluree.parse(turtle, "turtle", literals="lexical") == quads, turtle

    assert fluree.parse(doc, "ntriples")[0].object == 1
    with pytest.raises(InvalidRequestError, match="literals="):
        fluree.parse(doc, "ntriples", literals="exact")


def test_serialize_round_trips_every_format():
    default = [
        Quad(ex("a"), ex("p"), ex("b")),
        Quad(ex("a"), ex("v"), Decimal("2.5")),
        Quad(BlankNode("r"), IRI(REIFIES), Triple(ex("a"), ex("p"), ex("b"))),
        Quad(BlankNode("r"), ex("since"), 2020),
        Quad(ex("doc"), ex("says"), Triple(ex("c"), ex("p"), LangString("x", "fr"))),
    ]
    named = [*default, Quad(ex("a"), ex("p"), ex("c"), ex("g")), Quad(ex("a"), ex("p"), 1, BlankNode("g2"))]
    for format, quads in [
        ("ntriples", default),
        ("turtle", default),
        ("nquads", named),
        ("trig", named),
        ("jsonld", named),
    ]:
        text = fluree.serialize(quads, format, prefixes={"ex": EX})
        assert set(fluree.parse(text, format)) == set(quads), f"{format}:\n{text}"


def test_json_ld_reads_as_a_dict_a_path_or_text(tmp_path):
    doc = {
        "@context": {"ex": EX},
        "@graph": [
            {"@id": "ex:g", "@graph": [{"@id": "ex:a", "ex:age": {"@value": 3, "@annotation": {"ex:by": "x"}}}]},
            {"@id": "ex:claim", "@reifies": {"@id": "ex:c", "ex:p": {"@id": "ex:d"}}},
        ],
    }
    quads = fluree.parse(doc)
    assert Quad(ex("a"), ex("age"), 3, ex("g")) in quads
    reifier = next(q.subject for q in quads if q.object == Triple(ex("a"), ex("age"), 3))
    assert Quad(reifier, ex("by"), "x", ex("g")) in quads
    assert Quad(ex("claim"), IRI(REIFIES), Triple(ex("c"), ex("p"), ex("d"))) in quads

    path = tmp_path / "data.jsonld"
    path.write_text(fluree.serialize(quads, "jsonld", prefixes={"ex": EX}))
    assert '"ex": "http://example.org/"' in path.read_text()
    assert set(fluree.parse(path)) == set(quads)
    with pytest.raises(InvalidRequestError, match="JSON-LD, not turtle"):
        fluree.parse(doc, "turtle")
    with pytest.raises(InvalidRequestError, match="line 1"):
        fluree.parse('{"@id": ', "jsonld")


def test_a_reification_of_an_asserted_triple_is_written_as_an_annotation():
    quads = fluree.parse(PREFIXES + "ex:a ex:p ex:b {| ex:since 2020 |} .", "turtle")
    text = fluree.serialize(quads, "turtle", prefixes={"ex": EX})
    assert "ex:a ex:p ex:b ~ " in text, text


def test_a_float_keeps_its_short_form():
    text = f'<{EX}s> <{EX}p> "0.9957"^^<{XSD}double> .\n'
    assert fluree.serialize(fluree.parse(text, "ntriples"), "ntriples") == text


def test_turtle_and_n_triples_hold_the_default_graph_only():
    quads = [Quad(ex("a"), ex("p"), ex("b"), ex("g"))]
    for format in ("turtle", "ntriples"):
        with pytest.raises(InvalidRequestError, match="named graphs"):
            fluree.serialize(quads, format)


def test_tuples_serialize_as_quads():
    text = fluree.serialize([(EX + "a", EX + "p", "x"), (EX + "a", EX + "p", 1, EX + "g")], "nquads")
    assert set(fluree.parse(text, "nquads")) == {
        Quad(ex("a"), ex("p"), "x"),
        Quad(ex("a"), ex("p"), 1, ex("g")),
    }
    with pytest.raises(TypeError):
        fluree.serialize([(EX + "a", EX + "p")], "nquads")


def test_a_path_gives_the_format_and_text_needs_one(tmp_path):
    path = tmp_path / "data.nq"
    path.write_text(f"<{EX}a> <{EX}p> <{EX}b> <{EX}g> .\n")
    assert fluree.parse(path) == [Quad(ex("a"), ex("p"), ex("b"), ex("g"))]
    with pytest.raises(InvalidRequestError, match="format="):
        fluree.parse(f"<{EX}a> <{EX}p> <{EX}b> .")
    with pytest.raises(InvalidRequestError, match="format of"):
        fluree.parse(tmp_path / "data.xml")


def test_an_error_names_its_line_and_column():
    with pytest.raises(InvalidRequestError, match="line 2, column 1"):
        fluree.parse(f"<{EX}a> <{EX}p> <{EX}b> .\n<a> <{EX}p> <{EX}b> .\n", "ntriples")


def test_base_resolves_relative_iris():
    quads = fluree.parse("<a> <p> <b> .", "turtle", base=EX)
    assert quads == [Quad(ex("a"), ex("p"), ex("b"))]


def test_quads_write_to_a_ledger():
    quads = fluree.parse(
        PREFIXES
        + """ex:alice ex:knows ex:bob {| ex:since 2020 |} .
             ex:claim <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> <<( ex:carol ex:age 30 )>> .
             ex:g { ex:dave ex:likes ex:eve }""",
        "trig",
    )
    with fluree.connect(":memory:") as conn:
        ledger = conn.create("quads")
        ledger.insert(quads)
        assert ledger.query(PREFIXES + "ASK { ex:carol ex:age 30 }") is False
        claimed = ledger.query(PREFIXES + f"SELECT ?t WHERE {{ ex:claim <{REIFIES}> ?t }}")
        assert claimed.single().t == Triple(ex("carol"), ex("age"), 30)
        stored = fluree.parse(ledger.export(format="nquads", all_graphs=True), "nquads")
        assert len(stored) == len(quads)
        assert Quad(ex("dave"), ex("likes"), ex("eve"), ex("g")) in stored
        with pytest.raises(InvalidRequestError, match="quads"):
            ledger.insert(quads, format="jsonld")


RDF_XML = f"""<?xml version="1.0"?>
<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:ex="{EX}">
  <rdf:Description rdf:about="{EX}s">
    <ex:name>S</ex:name>
    <ex:members rdf:parseType="Collection">
      <rdf:Description rdf:about="{EX}a"/>
      <rdf:Description rdf:about="{EX}b"/>
    </ex:members>
  </rdf:Description>
</rdf:RDF>
"""


def test_rdf_xml_text_and_files_write_to_a_ledger(tmp_path):
    """RDF/XML is written as its text, by ``format="rdfxml"``, or as a
    ``.owl`` or ``.rdf`` file; insert, upsert and sync all take it, and a
    collection is stored as a list."""
    owl = tmp_path / "onto.owl"
    owl.write_text(RDF_XML)
    with fluree.connect(":memory:") as conn:
        for name, write in [
            ("text", lambda ledger: ledger.insert(RDF_XML, format="rdfxml")),
            ("owl", lambda ledger: ledger.upsert(owl)),
            ("sync", lambda ledger: ledger.sync(owl, graph=EX + "g")),
        ]:
            ledger = conn.create(name)
            write(ledger)
            where = f"GRAPH <{EX}g> {{ ex:s ex:members ?o }}" if name == "sync" else "ex:s ex:members ?o"
            members = ledger.query(PREFIXES + f"SELECT ?o WHERE {{ {where} }}")
            assert {row.o for row in members} == {ex("a"), ex("b")}, name
        with pytest.raises(fluree.FlureeError, match="line"):
            conn.create("bad").insert("<rdf:RDF>\n<oops/>", format="rdfxml")


def test_a_collection_writes_to_a_ledger_as_its_text_does():
    """Quads holding a collection write to a ledger as the document's own
    ``( … )`` does: as a list, whose members JSON-LD and SPARQL read as
    values of the predicate, and which the list walk
    ``ex:list/rdf:rest*/rdf:first`` reaches member by member."""
    doc = PREFIXES + "ex:s ex:list ( 1 2 ) . ex:g { ex:s ex:list ( ex:a ex:b ) }"
    context = {"ex": EX}
    with fluree.connect(":memory:") as conn:
        text, quads = conn.create("text"), conn.create("quads")
        text.insert(doc, format="trig")
        quads.insert(fluree.parse(doc, "trig"))
        for ledger in (text, quads):
            members = ledger.query({"@context": context, "select": "?o", "where": {"@id": "ex:s", "ex:list": "?o"}})
            assert sorted(members) == [1, 2]
            in_g = ledger.query(
                {
                    "@context": context,
                    "select": "?o",
                    "where": [["graph", EX + "g", {"@id": "ex:s", "ex:list": "?o"}]],
                }
            )
            assert sorted(in_g) == ["ex:a", "ex:b"]
            items = ledger.query(PREFIXES + "SELECT ?o WHERE { ex:s ex:list ?o }")
            assert sorted(row.o for row in items) == [1, 2]
            walked = ledger.query(
                PREFIXES
                + "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>\n"
                + "SELECT ?o WHERE { ex:s ex:list/rdf:rest*/rdf:first ?o }"
            )
            assert sorted(row.o for row in walked) == [1, 2]
        text_out, quads_out = (
            fluree.parse(ledger.export(format="nquads", all_graphs=True), "nquads") for ledger in (text, quads)
        )
        assert _shape(quads_out) == _shape(text_out)


RDF_TYPE = IRI("http://www.w3.org/1999/02/22-rdf-syntax-ns#type")
G = ex("g")


def _reifies(reifier, *triple, graph=None):
    return Quad(reifier, IRI(REIFIES), Triple(*triple), graph)


LEDGER_ROUND_TRIPS = {
    "annotation in a named graph": [
        Quad(ex("a"), ex("knows"), ex("b"), G),
        _reifies(BlankNode("r"), ex("a"), ex("knows"), ex("b"), graph=G),
        Quad(BlankNode("r"), ex("since"), 2020, G),
    ],
    "unasserted reification in a named graph": [
        _reifies(ex("claim"), ex("c"), ex("age"), 30, graph=G),
        Quad(ex("claim"), ex("by"), ex("d"), G),
    ],
    "annotated language-tagged literal": [
        Quad(ex("a"), ex("name"), LangString("Al", "en"), G),
        _reifies(ex("r"), ex("a"), ex("name"), LangString("Al", "en"), graph=G),
    ],
    "two reifiers of one triple": [
        Quad(ex("a"), ex("knows"), ex("b")),
        _reifies(ex("r1"), ex("a"), ex("knows"), ex("b")),
        _reifies(ex("r2"), ex("a"), ex("knows"), ex("b")),
    ],
    "annotated rdf:type": [
        Quad(ex("a"), RDF_TYPE, ex("Person")),
        _reifies(ex("r"), ex("a"), RDF_TYPE, ex("Person")),
    ],
    "nested triple terms in a named graph": [
        Quad(ex("doc"), ex("says"), Triple(ex("c"), ex("p"), Triple(ex("e"), ex("q"), "x")), G),
    ],
    "strings that need escaping": [
        Quad(ex("s"), ex("v"), 'quote " backslash \\ newline \n tab \t return \r', G),
        Quad(ex("s"), ex("w"), "'''single''' and \"\"\"double\"\"\" triples, trailing \\"),
        Quad(ex("s"), ex("u"), "é 𝄞 \u0000 \u007f"),
    ],
    "literals": [
        Quad(ex("s"), ex("dir"), LangString("مرحبا", "ar--rtl")),
        Quad(ex("s"), ex("dec"), Decimal("1.5")),
        Quad(ex("s"), ex("big"), 123456789012345678901234567890),
        Quad(ex("s"), ex("dbl"), 0.1),
        Quad(ex("s"), ex("custom"), Literal("x y", EX + "dt")),
        Quad(ex("s"), ex("bool"), False),
    ],
    "non-ASCII IRIs": [Quad(IRI(EX + "é"), ex("p"), IRI(EX + "𝄞"), IRI(EX + "ü"))],
    "blank nodes in a named graph": [
        Quad(BlankNode("x"), ex("p"), BlankNode("y"), G),
        Quad(BlankNode("y"), ex("q"), 1, G),
    ],
    "one triple in two graphs": [Quad(ex("a"), ex("p"), ex("b")), Quad(ex("a"), ex("p"), ex("b"), G)],
}


def _shape(quads):
    """The quads with every blank node alike, for comparing across the
    relabeling a ledger does."""

    def term(t):
        if isinstance(t, BlankNode):
            return "_:"
        if isinstance(t, Triple):
            return ("<<", term(t.subject), term(t.predicate), term(t.object))
        return (type(t).__name__, t)

    return sorted(repr(tuple(term(t) for t in q)) for q in quads)


@pytest.mark.parametrize("quads", LEDGER_ROUND_TRIPS.values(), ids=LEDGER_ROUND_TRIPS.keys())
def test_quads_come_back_out_of_a_ledger_as_they_went_in(quads):
    with fluree.connect(":memory:") as conn:
        ledger = conn.create("quads")
        ledger.insert(quads)
        stored = fluree.parse(ledger.export(format="nquads", all_graphs=True), "nquads")
        assert _shape(stored) == _shape(quads)


def test_a_ledger_refuses_a_blank_node_graph_name():
    with fluree.connect(":memory:") as conn:
        ledger = conn.create("quads")
        with pytest.raises(InvalidRequestError, match="IRIs, not blank nodes"):
            ledger.insert([Quad(ex("a"), ex("p"), ex("b"), BlankNode("g"))])


def test_a_quad_takes_plain_strings_as_iris():
    quad = Quad(EX + "s", EX + "p", "text", EX + "g")
    assert type(quad.subject) is IRI and type(quad.predicate) is IRI and type(quad.graph) is IRI
    assert type(quad.object) is str
    subject, predicate, value, graph = quad
    assert (subject, value) == (ex("s"), "text")
    assert Quad(EX + "s", EX + "p", 1).graph is None
    assert pickle.loads(pickle.dumps(quad)) == quad and hash(quad) == hash(Quad(*quad))
    for args in [(1, EX + "p", 1), (EX + "s", BlankNode("p"), 1), (EX + "s", EX + "p", 1, 5)]:
        with pytest.raises(TypeError):
            Quad(*args)


def test_terms_compare_as_rdf_terms_do():
    # An IRI, a blank node, a plain string and each tagged string are five
    # terms, though their text is one.
    terms = [ex("Paris"), BlankNode(EX + "Paris"), EX + "Paris", LangString(EX + "Paris", "fr"), LangString(EX + "Paris", "en")]
    assert len(set(terms)) == 5
    assert ex("x") != EX + "x" and EX + "x" != ex("x")
    assert ex("x") == IRI(EX + "x") and hash(ex("x")) == hash(IRI(EX + "x"))
    assert LangString("chat", "FR") == LangString("chat", "fr")
    assert LangString("chat", "fr") != "chat"
    assert ex("x") < ex("y") and ex("x").startswith("http:")
    # Five quads stay five, and value-mode literals stay apart by kind.
    assert len({Quad(ex("s"), ex("p"), term) for term in terms}) == 5
    assert len({Quad(ex("s"), ex("p"), value) for value in [1, True, 1.0, Decimal(1)]}) == 4
    assert len({Quad(ex("s"), ex("p"), {"a": [1]}), Quad(ex("s"), ex("p"), {"a": [1]})}) == 1


def test_parsed_terms_keep_their_kinds_in_a_set():
    doc = f'{PREFIXES}ex:s ex:p ex:o, "{EX}o", "fund", "fund"@en .'
    assert len(set(fluree.parse(doc, "turtle"))) == 4


def test_an_iri_and_a_datatype_are_checked():
    for text in ["not an iri", "relative/path", "", "http://e/a b", "http://e/<x>"]:
        with pytest.raises(ValueError):
            IRI(text)
    with pytest.raises(ValueError):
        Literal("x", "notadatatype")
    with pytest.raises(ValueError):
        Quad("relative", EX + "p", 1)
    assert IRI("urn:isbn:0451450523") == IRI("urn:isbn:0451450523")


def test_a_direction_is_its_own_field():
    rtl = LangString("مرحبا", "ar", "rtl")
    assert (rtl.language, rtl.direction) == ("ar", "rtl")
    assert LangString("مرحبا", "ar--rtl") == rtl and rtl != LangString("مرحبا", "ar")
    with pytest.raises(ValueError):
        LangString("x", "ar", "up")
    assert pickle.loads(pickle.dumps(rtl)) == rtl
    (quad,) = fluree.parse(f'{PREFIXES}ex:s ex:p "مرحبا"@ar--rtl .', "turtle")
    assert quad.object == rtl
    (quad,) = fluree.parse({"@id": EX + "s", EX + "p": {"@value": "مرحبا", "@language": "ar", "@direction": "rtl"}}, "jsonld")
    assert quad.object == rtl
    written = fluree.serialize([quad], "jsonld")
    assert '"@direction": "rtl"' in written and '"@language": "ar"' in written


def test_ntriples_writes_a_term_or_a_quad():
    assert fluree.ntriples(ex("x")) == f"<{EX}x>"
    assert fluree.ntriples(BlankNode("b0")) == "_:b0"
    assert fluree.ntriples("say \"hi\"") == '"say \\"hi\\""'
    assert fluree.ntriples(LangString("chat", "fr")) == '"chat"@fr'
    assert fluree.ntriples(1) == f'"1"^^<{XSD}integer>'
    assert fluree.ntriples(Triple(ex("a"), ex("p"), ex("b"))) == f"<<( <{EX}a> <{EX}p> <{EX}b> )>>"
    quad = Quad(ex("s"), ex("p"), "v", ex("g"))
    assert str(quad) == f'<{EX}s> <{EX}p> "v" <{EX}g> .'
    assert str(quad) == fluree.serialize([quad], "nquads").strip()


def test_bytes_parse_as_utf8_text():
    doc = f'{PREFIXES}ex:s ex:p "é" .'
    assert fluree.parse(doc.encode(), "turtle") == fluree.parse(doc, "turtle")
    assert fluree.parse(b"\xef\xbb\xbf" + doc.encode(), "turtle") == fluree.parse(doc, "turtle")
    with pytest.raises(InvalidRequestError, match="not UTF-8"):
        fluree.parse(b"\xff\xfe", "turtle")


def test_quads_come_in_document_order():
    trig = f"{PREFIXES}ex:g1 {{ ex:a ex:p ex:b }}\nex:a ex:p ex:c .\nex:g2 {{ ex:d ex:p ex:e }}"
    assert [(q.subject, q.graph) for q in fluree.parse(trig, "trig")] == [
        (ex("a"), ex("g1")), (ex("a"), None), (ex("d"), ex("g2"))
    ]
    doc = {"@context": {"@vocab": EX}, "@id": EX + "a", "p": {"@id": EX + "b", "q": "x"}, "t": "z"}
    assert [(q.subject, q.predicate) for q in fluree.parse(doc)] == [
        (ex("a"), ex("p")), (ex("b"), ex("q")), (ex("a"), ex("t"))
    ]


def test_a_parse_keeps_the_prefixes_declared():
    doc = f"PREFIX ex: <{EX}>\n@prefix dc: <http://purl.org/dc/terms/> .\nex:s dc:title 'x' .\nPREFIX ex: <http://b.example/>\nex:t dc:title 'y' ."
    quads = fluree.parse(doc, "turtle")
    assert isinstance(quads, list) and isinstance(quads, fluree.Quads)
    assert quads.prefixes == {"ex": "http://b.example/", "dc": "http://purl.org/dc/terms/"}
    assert fluree.parse(f"<{EX}s> <{EX}p> <{EX}o> .", "ntriples").prefixes == {}


def test_serialize_keeps_graph_order_and_gathers_subjects():
    quads = [
        Quad(ex("a"), ex("p"), ex("b"), ex("g2")),
        Quad(ex("z"), ex("p"), ex("y")),
        Quad(ex("c"), ex("p"), ex("d"), ex("g1")),
        Quad(ex("a"), ex("q"), ex("e"), ex("g2")),
        Quad(ex("a"), ex("p"), ex("h"), ex("g2")),
    ]
    trig = fluree.serialize(quads, "trig", prefixes={"ex": EX})
    assert trig.index("GRAPH ex:g2") < trig.index("ex:z ex:p ex:y") < trig.index("GRAPH ex:g1")
    assert "ex:a ex:p ex:b, ex:h ;\n        ex:q ex:e ." in trig
    assert set(fluree.parse(trig, "trig")) == set(quads)


def test_n_quads_are_written_a_line_per_quad_in_the_order_given():
    quads = [
        Quad(ex("a"), ex("p"), ex("b"), ex("g2")),
        Quad(ex("z"), ex("p"), ex("y")),
        Quad(ex("r"), REIFIES, Triple(ex("a"), ex("p"), ex("b")), ex("g1")),
        Quad(ex("a"), ex("q"), "x", ex("g2")),
        Quad(ex("c"), ex("p"), ex("d"), ex("g1")),
    ]
    text = fluree.serialize(quads, "nquads")
    assert text == (
        f"<{EX}a> <{EX}p> <{EX}b> <{EX}g2> .\n"
        f"<{EX}z> <{EX}p> <{EX}y> .\n"
        f"<{EX}r> <{REIFIES}> <<( <{EX}a> <{EX}p> <{EX}b> )>> <{EX}g1> .\n"
        f'<{EX}a> <{EX}q> "x" <{EX}g2> .\n'
        f"<{EX}c> <{EX}p> <{EX}d> <{EX}g1> .\n"
    )
    # Read and written again, the document is the same text.
    assert list(fluree.parse(text, "nquads")) == quads
    assert fluree.serialize(fluree.parse(text, "nquads"), "nquads") == text
    triples = [Quad(ex("b"), ex("p"), 2), Quad(ex("a"), ex("p"), 1), Quad(ex("b"), ex("q"), 3)]
    assert [line.split()[0] for line in fluree.serialize(triples, "ntriples").splitlines()] == [
        f"<{EX}b>",
        f"<{EX}a>",
        f"<{EX}b>",
    ]


def test_a_json_ld_number_is_read_by_its_value():
    doc = f'{{"@id": "{EX}s", "{EX}p": [1, 1.0, 1e3, 2.5, {{"@value": 2, "@type": "{XSD}double"}}]}}'
    values = [q.object for q in fluree.parse(doc, "jsonld")]
    assert values == [1, 1, 1000, 2.5, 2.0]
    assert [type(v) for v in values] == [int, int, int, float, float]
    lexical = [q.object for q in fluree.parse(doc, "jsonld", literals="lexical")]
    assert lexical == [
        Literal("1", XSD + "integer"),
        Literal("1", XSD + "integer"),
        Literal("1000", XSD + "integer"),
        Literal("2.5E0", XSD + "double"),
        Literal("2.0E0", XSD + "double"),
    ]
    # A dict is the JSON-LD it serializes to, so a Python 1.0 is the integer too.
    (quad,) = fluree.parse({"@id": EX + "s", EX + "p": 1.0}, "jsonld")
    assert quad.object == 1 and type(quad.object) is int
    # Every digit of a fraction is kept.
    (quad,) = fluree.parse(f'{{"@id": "{EX}s", "{EX}p": 0.9452706955539223}}', "jsonld")
    assert quad.object == 0.9452706955539223


def test_a_whole_float_written_as_json_ld_reads_back_a_float():
    quads = [Quad(ex("s"), ex("p"), 1.0), Quad(ex("s"), ex("p"), 2.5), Quad(ex("s"), ex("p"), 3)]
    for expanded in (False, True):
        text = fluree.serialize(quads, "jsonld", expanded=expanded)
        again = fluree.parse(text, "jsonld")
        assert sorted((q.object, type(q.object).__name__) for q in again) == [(1.0, "float"), (2.5, "float"), (3, "int")]


def test_a_blank_prefix_keeps_two_parses_apart():
    doc = {"@id": EX + "s", EX + "p": {EX + "q": {"@list": [1]}}, EX + "r": {"@id": "_:mine"}}

    def blank_nodes(quads):
        return {t for q in quads for t in (q.subject, q.object) if isinstance(t, BlankNode)}

    one, other = fluree.parse(doc, "jsonld"), fluree.parse(doc, "jsonld")
    assert blank_nodes(one) == blank_nodes(other) == {BlankNode("b1"), BlankNode("b2"), BlankNode("mine")}
    first, second = fluree.parse(doc, "jsonld", blank_prefix="a"), fluree.parse(doc, "jsonld", blank_prefix="z")
    assert blank_nodes(first) == {BlankNode("a1"), BlankNode("a2"), BlankNode("mine")}
    assert blank_nodes(first) & blank_nodes(second) == {BlankNode("mine")}
    turtle = fluree.parse(PREFIXES + "[] ex:p [ ex:q ex:r ] .", "turtle", blank_prefix="t")
    assert blank_nodes(turtle) == {BlankNode("t1"), BlankNode("t2")}
    with pytest.raises(InvalidRequestError, match="cannot begin a blank node label"):
        fluree.parse(doc, "jsonld", blank_prefix="-")


def test_serialize_writes_expanded_json_ld():
    quads = [Quad(ex("a"), ex("n"), 1), Quad(ex("a"), ex("r"), ex("b"))]
    expanded = json.loads(fluree.serialize(quads, "jsonld", expanded=True))
    assert expanded == [{"@id": EX + "a", EX + "n": [{"@value": 1}], EX + "r": [{"@id": EX + "b"}]}]
    assert set(fluree.parse(expanded)) == set(quads)
    with pytest.raises(InvalidRequestError, match="expanded"):
        fluree.serialize(quads, "turtle", expanded=True)
