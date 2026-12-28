# Crates

The Rust workspace of Fluree DB. Each folder is one crate, named after its package, and a new crate added here joins the workspace on its own.

[`docs/reference/crate-map.md`](../docs/reference/crate-map.md) describes most of them in detail. This page is where to start reading.

| Area | Start with | Also |
| --- | --- | --- |
| **Entry points** | [`fluree-db-cli`](fluree-db-cli) (the `fluree` binary), [`fluree-db-server`](fluree-db-server) (HTTP) | [`fluree-db-bolt`](fluree-db-bolt), [`fluree-db-mcp`](fluree-db-mcp), [`fluree-db-python`](fluree-db-python), [`fluree-db-wasm`](fluree-db-wasm) |
| **Library API** | [`fluree-db-api`](fluree-db-api): open a ledger, query it, commit to it | |
| **Queries** | [`fluree-db-query`](fluree-db-query): the query representation, planner, operators, and JSON-LD queries | [`fluree-db-sparql`](fluree-db-sparql), [`fluree-db-cypher`](fluree-db-cypher) and [`fluree-db-graphql`](fluree-db-graphql) translate their languages into it |
| **Writes** | [`fluree-db-transact`](fluree-db-transact): stage and commit | [`fluree-db-novelty`](fluree-db-novelty) holds commits not yet indexed; [`fluree-db-ledger`](fluree-db-ledger) reads them with the index |
| **Indexes** | [`fluree-db-indexer`](fluree-db-indexer): build them | [`fluree-db-binary-index`](fluree-db-binary-index) is the file format and its readers |
| **Rules on data** | [`fluree-db-policy`](fluree-db-policy), [`fluree-db-shacl`](fluree-db-shacl) | [`fluree-db-reasoner`](fluree-db-reasoner) |
| **Storage and names** | [`fluree-db-connection`](fluree-db-connection), [`fluree-db-nameservice`](fluree-db-nameservice) | [`fluree-db-storage-aws`](fluree-db-storage-aws), [`fluree-db-storage-ipfs`](fluree-db-storage-ipfs), [`fluree-db-consensus`](fluree-db-consensus) for clusters |
| **Outside data** | [`fluree-db-iceberg`](fluree-db-iceberg), [`fluree-db-delta`](fluree-db-delta), [`fluree-db-sql`](fluree-db-sql), [`fluree-db-http`](fluree-db-http) | [`fluree-db-r2rml`](fluree-db-r2rml) maps it to RDF |
| **RDF formats** | [`fluree-graph-ir`](fluree-graph-ir) | [`fluree-graph-turtle`](fluree-graph-turtle), [`fluree-graph-json-ld`](fluree-graph-json-ld), [`fluree-graph-rdfxml`](fluree-graph-rdfxml), [`fluree-graph-format`](fluree-graph-format) |
| **Foundation** | [`fluree-db-core`](fluree-db-core): flakes, ids, index order, content addressing | [`fluree-vocab`](fluree-vocab) |

`fluree-db-redaction` is a workspace member too, but stays at the repository root: the erasure prover's guest compiles it at that path.
