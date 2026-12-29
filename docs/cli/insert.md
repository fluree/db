# fluree insert

Insert data into a ledger.

## Usage

```bash
fluree insert [LEDGER] [DATA] [OPTIONS]
```

## Arguments

| Arguments | Behavior |
|-----------|----------|
| (none) | Active ledger; provide data via `-e`, `-f`, or stdin |
| `<arg>` | Auto-detected: if it looks like data (JSON, Turtle, RDF/XML), uses it inline with the active ledger; if it's an existing file, reads from it; if it holds whitespace, it is inline data (no ledger name does); otherwise it is a ledger name |
| `<ledger> <data>` | Specified ledger + inline data |

## Options

| Option | Description |
|--------|-------------|
| `-l, --ledger <LEDGER>` | Ledger name (defaults to active ledger); explicit alternative to the positional ledger argument |
| `-e, --expr <EXPR>` | Inline data expression (alternative to positional) |
| `-f, --file <FILE>` | Read data from a file |
| `-m, --message <MSG>` | Commit message |
| `--format <FORMAT>` | Data format: `turtle` (`ttl`), `ntriples` (`nt`), `trig`, `jsonld` or `rdfxml` (`rdf`, `owl`); auto-detected if omitted |
| `--remote <NAME>` | Execute against a remote server (by remote name, e.g., `origin`) |

## Description

Inserts RDF data into a ledger. Supports Turtle, N-Triples, TriG, JSON-LD and RDF/XML. TriG `GRAPH <iri> { ... }` blocks (and the compact `<iri> { ... }` form) land in their named graphs, and a `GRAPH <#txn-meta> { ... }` block becomes commit metadata. Data can come from:
- A positional argument (inline data)
- `-e` flag (inline expression)
- `-f` flag (file)
- Standard input (pipe)

Stdin is read only when it is piped. If nothing arrives on it within two
seconds (neither data nor its end), the command prints
`notice: waiting for input on stdin` to stderr, so a script or agent that
left stdin open without writing to it sees why the command is waiting.

## Examples

```bash
# Insert inline Turtle
fluree insert '@prefix ex: <http://example.org/> .
ex:alice a ex:Person ; ex:name "Alice" .'

# Insert inline JSON-LD
fluree insert '{"@id": "ex:bob", "ex:name": "Bob"}'

# Insert from file
fluree insert -f data.ttl

# Insert a TriG file: its graph blocks land in their named graphs
fluree insert -f dataset.trig

# Insert an OWL ontology saved as RDF/XML
fluree insert -f ontology.owl

# Insert with commit message
fluree insert -f data.ttl -m "Added initial users"

# Insert into specific ledger
fluree insert production '<http://example.org/x> a <http://example.org/Thing> .'

# Pipe from stdin
cat data.ttl | fluree insert
```

## Output

```
Committed t=1 (42 flakes)
```

With verbose mode:
```
Committed t=1 (42 flakes)
Commit ID: bafybeig...
```

## Data Format Detection

The format comes from `--format` when given, then from the file extension, then from the content:
- `.ttl` → Turtle, `.nt` → N-Triples (a subset of Turtle, read by the same parser)
- `.trig` → TriG
- `.json` or `.jsonld` → JSON-LD
- `.rdf` or `.owl` → RDF/XML
- An outer `.gz` / `.zst` is looked through (`.ttl.gz` names Turtle), though only [`create --from`](create.md) decompresses
- No extension (or one that names no RDF format), or inline or piped data: content that opens like an XML document (`<?xml`, `<!DOCTYPE`, or a start tag such as `<rdf:RDF xmlns:…>`, after any comments) is RDF/XML, content that parses as JSON is JSON-LD, and anything else is Turtle

Turtle input that turns out to contain graph blocks is read as TriG, so a TriG body needs no flag. Override detection with `--format` and any name from the table of options.

RDF/XML holds the default graph only. An `rdf:parseType="Collection"` (such as an `owl:unionOf` list) is stored as a list, as Turtle's `( … )` is, and a malformed document is refused with the line and column of the problem. With `--remote`, RDF/XML is sent as `application/rdf+xml`; a server that predates RDF/XML refuses that media type, and for that server the CLI converts the document to Turtle (the same graph), sends it again and prints a notice.

N-Quads (`.nq`) is not read by `insert`; import it into a new ledger with `fluree create <ledger> --from <file>.nq`.

## See Also

- [upsert](upsert.md) - Insert or update existing data
- [update](update.md) - Full WHERE/DELETE/INSERT updates
- [query](query.md) - Query the inserted data
- [export](export.md) - Export all data
