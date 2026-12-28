"""RDF documents to and from quads, with no ledger involved."""

from __future__ import annotations

import json
import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any, TypeGuard
from typing import Literal as _Literal

from fluree import _fluree as native
from fluree._terms import BlankNode, Quad, to_lexical, to_python, trusted_quad, trusted_triple
from fluree.errors import InvalidRequestError

RdfFormat = _Literal["turtle", "trig", "ntriples", "nquads", "jsonld", "rdfxml"]

_SUFFIXES: dict[str, RdfFormat] = {
    ".ttl": "turtle",
    ".trig": "trig",
    ".nt": "ntriples",
    ".nq": "nquads",
    ".jsonld": "jsonld",
    ".json": "jsonld",
    ".rdf": "rdfxml",
    ".owl": "rdfxml",
}


class Quads(list):  # type: ignore[type-arg]
    """The quads :func:`parse` reads, in the order the document writes them:
    a ``list`` of :class:`Quad`, with the document's ``prefixes``."""

    prefixes: dict[str, str]
    """The prefixes a Turtle or TriG document declares, ``{"ex":
    "http://example.org/"}``, in the order declared; a prefix declared again
    holds its last IRI. An RDF/XML document's are the ``xmlns:`` prefixes its
    root element declares. Other formats declare none."""

    def __init__(self, quads: Iterable[Quad] = (), prefixes: dict[str, str] | None = None) -> None:
        super().__init__(quads)
        self.prefixes = {} if prefixes is None else prefixes


def parse(
    data: str | bytes | os.PathLike[str] | dict[str, Any] | list[Any],
    format: RdfFormat | None = None,
    *,
    base: str | None = None,
    literals: _Literal["value", "lexical"] = "value",
    blank_prefix: str | None = None,
    reject_unmapped_terms: bool = False,
) -> Quads:
    """The quads of an RDF document: Turtle, TriG, N-Triples, N-Quads,
    JSON-LD or RDF/XML, in the order the document writes them, as a
    :class:`Quads` list whose ``prefixes`` are the prefixes the document
    declares (see :attr:`Quads.prefixes`). A JSON-LD node's statement comes before those of a node
    nested in it, and a list's cells stand where the list does.

    ``data`` is the document's text (a ``str``, or UTF-8 ``bytes`` such as
    a request body), with its ``format`` given; a path,
    whose extension (``.ttl``, ``.trig``, ``.nt``, ``.nq``, ``.jsonld``,
    ``.json``, ``.rdf``, ``.owl``) gives the format when ``format`` does not;
    or a JSON-LD document as a dict or list. Turtle, TriG, JSON-LD and
    RDF/XML resolve relative IRIs against ``base`` (RDF/XML after any
    ``xml:base``).

    With ``reject_unmapped_terms=True``, a JSON-LD property or class must
    resolve during expansion, even if the property holds an empty array.
    Expanded IRIs and language tags must be well-formed, and a literal datatype
    must resolve. This also rejects string contexts. Use an inline context with an explicit
    ``@vocab``. By default a string context supplies the vocabulary. Both modes
    reject ``@import``.

    RDF 1.2 is read whole: a triple term is a :class:`Triple`, and an
    annotation or reified triple is the quad ``(reifier, rdf:reifies,
    Triple(...))``, with the annotated triple as a quad of its own. In
    JSON-LD these are ``@annotation`` on a value, a node's ``@reifies``, and
    ``{"@id": {"@id": s, p: o}}``; a named graph is a node's ``@graph``.

    Literals are Python values, as query results are, so a number's
    spelling is not kept (``"01"`` reads as ``1``); with
    ``literals="lexical"`` every typed literal but a plain string is a
    :class:`Literal` with its lexical form, and :func:`serialize` writes it
    back as it was. A JSON-LD number takes the datatype JSON-LD gives it, by
    its value: ``xsd:double`` with a fractional part (or from 10^21),
    ``xsd:integer`` otherwise, so ``1.0`` reads as the integer ``1``; give it
    a ``@type`` to say otherwise.

    Blank nodes keep the document's labels; an anonymous one (``[]``, a
    collection, an annotation, a JSON-LD node with no ``@id``) is labeled
    ``b1``, ``b2``, … in every parse. To put the quads of two parses together
    without two anonymous nodes becoming one, give each parse its own
    ``blank_prefix``: the labels are then ``{blank_prefix}1``,
    ``{blank_prefix}2``, …. Malformed input raises
    :class:`InvalidRequestError` naming the line and column.
    """
    if isinstance(data, (bytes, bytearray, memoryview)):
        try:
            data = bytes(data).decode("utf-8-sig")
        except UnicodeDecodeError as e:
            raise InvalidRequestError(f"the document is not UTF-8: {e}") from None
    if isinstance(data, (dict, list)):
        if format not in (None, "jsonld"):
            raise InvalidRequestError(f"a dict or list is JSON-LD, not {format}")
        data, format = json.dumps(data), "jsonld"
    elif isinstance(data, os.PathLike):
        path = Path(data)
        if format is None:
            format = _SUFFIXES.get(path.suffix.lower())
            if format is None:
                raise InvalidRequestError(f"cannot tell the format of {path.name}; pass format=")
        data = path.read_text(encoding="utf-8")
    elif format is None:
        raise InvalidRequestError("pass format= (turtle, trig, ntriples, nquads, jsonld or rdfxml)")
    if literals not in ("value", "lexical"):
        raise InvalidRequestError(f"literals= is 'value' or 'lexical', not {literals!r}")
    literal = to_python if literals == "value" else to_lexical

    def value(term: Any) -> Any:
        if type(term) is not tuple:
            return term
        if term[0] == "triple":
            return trusted_triple(term[1], term[2], value(term[3]))
        return literal(term)

    quads, prefixes = native.parse_rdf(data, format, base, blank_prefix, reject_unmapped_terms)
    return Quads((trusted_quad(s, p, value(o), g) for s, p, o, g in quads), dict(prefixes))


def serialize(
    quads: Iterable[Quad | tuple[Any, ...]],
    format: RdfFormat,
    *,
    prefixes: dict[str, str] | None = None,
    expanded: bool = False,
) -> str:
    """Write quads as an RDF document: Turtle, TriG, N-Triples, N-Quads,
    JSON-LD or RDF/XML.

    Each item is a :class:`Quad`, or a ``(subject, predicate, object)`` or
    ``(subject, predicate, object, graph)`` tuple. Turtle, N-Triples and
    RDF/XML hold the default graph only; a quad in a named graph needs TriG,
    N-Quads or JSON-LD. Turtle and TriG declare ``prefixes``
    (``{"ex": "http://example.org/"}``) and write IRIs with them, RDF/XML
    declares them as the root's ``xmlns:`` namespaces, and JSON-LD makes them
    its ``@context``. A quad ``(r, rdf:reifies, Triple(...))`` is
    written as an annotation where the format has one.

    The quads' order is kept. N-Triples and N-Quads write one line per quad,
    in the order given. In the other formats graphs come in the order the
    quads first name them, the default graph among them, and in Turtle and
    TriG each subject's statements are written together, with ``;`` and
    ``,``, subjects in the order they first appear. ``expanded=True`` writes
    JSON-LD in expanded form (the ``json-ld#expanded`` profile): full IRIs,
    no context, every value in an array.
    """
    items = [q if type(q) is Quad else _quad(q) for q in quads]
    return native.serialize_rdf(items, format, prefixes, expanded)


def _quad(item: Quad | tuple[Any, ...]) -> Quad:
    if isinstance(item, Quad):
        return item
    if isinstance(item, tuple) and len(item) in (3, 4):
        return Quad(*item)
    raise TypeError(f"a quad is a Quad or a 3- or 4-tuple, not {item!r}")


def ledger_trig(quads: list[Quad]) -> str:
    """``quads`` as the TriG a ledger write takes. A ledger names its graphs
    with IRIs, so a blank-node graph name is refused here, naming the quad."""
    for quad in quads:
        if isinstance(quad.graph, BlankNode):
            raise InvalidRequestError(f"a ledger's named graphs are IRIs, not blank nodes: {quad!r}")
    return serialize(quads, "trig")


def is_quads(data: Any) -> TypeGuard[list[Quad]]:
    """Whether ``data`` is a list of quads rather than JSON-LD."""
    return isinstance(data, list) and bool(data) and all(isinstance(q, Quad) for q in data)
