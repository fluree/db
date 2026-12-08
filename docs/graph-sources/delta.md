# Delta Lake Tables

Fluree queries [Delta Lake](https://delta.io/) tables in place. An
[R2RML mapping](r2rml.md) turns table rows into RDF, and the mapped source is
queried like any other graph — SPARQL or JSON-LD, joined with ledgers and other
graph sources, under the same [access policy](iceberg.md#access-policy) as
every mapped source. Tables are only ever read.

The server and CLI include Delta support by default (the `delta` build
feature). A program embedding `fluree-db-api` enables that crate's `delta`
feature to get it.

## What is read

The reader follows the [Delta protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md)
through Delta Kernel, so a query sees exactly the table's logical rows:

- the transaction log and its checkpoints decide which data files are live;
- **deletion vectors** remove rows without the file being rewritten;
- **column mapping** resolves logical column names to physical Parquet
  columns, across renames, drops and re-adds;
- **partition values** are injected as columns;
- a table that requires a reader feature the reader does not implement is
  refused, never read partially.

Reading the Parquet files of a Delta directory directly would get all of these
wrong, which is why a Delta table is not addressed as a folder of files.

## Registering a source

A Delta source names its tables by **path**, or — for Databricks — by their
name in [Unity Catalog](#unity-catalog). By path, each `rr:tableName` in the
mapping resolves to:

1. its explicit `tables` entry, if there is one; otherwise
2. a directory under `root`, with the name's dots as path separators —
   `dbo.orders` → `<root>/dbo/orders`. A segment in double quotes is one
   directory whose name may hold a dot, written as in SQL (`""` is a quote
   inside it): a Spark or Hive warehouse keeps each database in a
   `<name>.db` folder, so `"sales.db".orders` → `<root>/sales.db/orders`. In
   Turtle the quotes are escaped: `rr:tableName "\"sales.db\".orders"`.

A location is one of:

| Store | Location |
|-------|----------|
| Amazon S3 (and S3-compatible) | `s3://bucket/prefix` |
| Azure Data Lake Storage Gen2 | `abfss://<container>@<account>.dfs.core.windows.net/<path>` |
| Microsoft Fabric OneLake | `abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<item>/<path>` — a lakehouse's tables are under `<item>/Tables`, so with that as `root`, `dbo.orders` names `Tables/dbo/orders` |
| Local filesystem | `file:///…` or an absolute path under [`FLUREE_ICEBERG_LOCAL_ROOTS`](iceberg.md#enabling-local-tables), the allowlist Iceberg local tables use. A Delta log that names a data file outside it is refused at read |

An Azure location must name its storage host in full; other `abfss://` forms
are refused, so a stored location cannot direct credentials elsewhere.

### CLI

```bash
fluree delta map sales --root s3://lake/Tables --r2rml mappings/sales.ttl
```

See [`fluree delta`](../cli/delta.md).

### HTTP API

```http
POST /v1/fluree/delta/map
Content-Type: application/json

{
  "name": "sales",
  "root": "s3://lake/Tables",
  "tables": { "orders": "s3://lake/raw/orders_v2" },
  "r2rml": "@prefix rr: <http://www.w3.org/ns/r2rml#> . …",
  "s3_region": "us-east-1"
}
```

Optional fields: `branch`, `r2rml_type`, `s3_endpoint`, `s3_path_style`,
`azure_tenant_id`, `azure_client_id`, `azure_client_secret_env` /
`azure_client_secret` or `azure_client_certificate_env` /
`azure_client_certificate`, the [Unity Catalog](#unity-catalog) fields, `model`,
`default_allow`, and the [latest-by-key](#materialization) fields
`delete_column`, `delete_values` (a `null` entry matches a NULL value) and
`order_by`. `fluree delta map` does not set the latest-by-key fields; send them
to `/delta/map` directly. The response reports the stored mapping, the mapped
table names, `table_versions` (the current Delta version of each table that
opened with every column its maps reference) and `table_warnings` (a table that
could not be read, or a mapped column it lacks; the source is registered
regardless).

### Rust API

```rust
use fluree_db_api::DeltaCreateConfig;

let config = DeltaCreateConfig::new("sales", "s3://lake/Tables", mapping_turtle);
let created = fluree.create_delta_graph_source(config).await?;
```

### Credentials

Credentials belong to the process that **reads** the tables — the server, or a
CLI running locally.

For creating an identity and granting it access on ADLS Gen2, OneLake or
Databricks, step by step, see
[Connecting to lakehouse platforms](lakehouse-platforms.md). Azure means the
public cloud; see [Limitations](#limitations).

**S3.** `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (and
`AWS_SESSION_TOKEN`) from the environment, a web-identity token, or the
container / instance role. Shared-config profiles (`AWS_PROFILE`, SSO) are not
read; export the profile's credentials into the environment instead. Nothing
is stored on the graph source.

**Azure.** With no Azure options, the ambient chain: the `AZURE_*` environment
variables (`AZURE_CLIENT_ID` + `AZURE_CLIENT_SECRET` + `AZURE_TENANT_ID`,
`AZURE_STORAGE_ACCOUNT_KEY`, a SAS token, `AZURE_FEDERATED_TOKEN_FILE` for
workload identity), else the managed identity of the host. To name a service
principal per source, give its tenant id, client id and secret:

```json
{
  "name": "fabric-sales",
  "root": "abfss://<workspace-id>@onelake.dfs.fabric.microsoft.com/<lakehouse-id>/Tables",
  "azure_tenant_id": "…",
  "azure_client_id": "…",
  "azure_client_secret_env": "FABRIC_CLIENT_SECRET",
  "r2rml": "…"
}
```

`azure_client_secret_env` names an environment variable of the reading
process, so the secret is never stored; a server accepts only names listed in
[`FLUREE_GRAPH_SOURCE_SECRET_ENV_VARS`](../operations/configuration.md#iceberg--r2rml-graph-source-tuning).
`azure_client_secret` is a literal that is stored with the graph source. An embedding application can instead
supply a secret reference, resolved through its `SecretResolver`. Tokens are
requested for the storage audience and refreshed automatically.

A principal in a tenant that issues no client secrets signs in with a
certificate instead: `azure_client_certificate_env` / `azure_client_certificate`
(`--azure-client-certificate-env` / `--azure-client-certificate-file`) hold one
PEM text with the certificate registered on the app and its **unencrypted RSA**
private key (`openssl pkcs12 -in cert.pfx -nodes -clcerts` turns a Key Vault `.pfx` into
it). Fluree signs a client assertion with the key (PS256, with the certificate's
`x5t#S256` thumbprint) and sends Entra only the assertion. A server never takes
the certificate literally, since the key would leave its holder and be stored
there: name a server environment variable (`azure_client_certificate_env`), or,
embedding Fluree, pass a secret reference resolved by its `SecretResolver` or a
literal to the Rust API. The tenant must be
named, by id or domain, not `common` or `organizations`. Give a secret or a
certificate, never both. The bundle may carry the issuers' certificates too;
the one issued for the key is used. An encrypted key, an EC key, an RSA key under
2048 bits, or a bundle without the key's certificate is refused: when the source
is mapped for a literal, and at the first read for a variable or a reference. An
embedding application can run `check_client_certificate_pem` on PEM text it takes
from a user, without signing in.

What the identity needs:

- **ADLS Gen2**: the *Storage Blob Data Reader* role on the storage account or
  container. A new role assignment can take a minute or two to take effect; until
  then reads fail with 403.
- **OneLake**: a workspace role that includes OneLake data access. *Viewer*
  does not — a Viewer principal authenticates and is then refused with
  `403 … not authorized … for workspace`. *Contributor* (or a OneLake data
  access role granting read on the lakehouse) works. No tenant-wide setting is
  required for a service principal to read OneLake files.

In a schema-enabled lakehouse tables live under `Tables/<schema>/<table>`, so
with `<item>/Tables` as the root they are mapped as `rr:tableName "dbo.orders"`;
in a lakehouse without schemas they are `Tables/<table>` and mapped by bare
name.

### Listing a root

`Fluree::browse_delta_root(root, schema, io)` lists the Delta tables under a
root as a source under it names them: a folder holding a `_delta_log` is a
table, `schema.table` one folder down or a bare name directly under the root,
and the folders holding tables are the schemas. A folder whose name holds a
`.` is named in double quotes, so a warehouse's `sales.db` folder is the schema
`"sales.db"` and its tables are `"sales.db".orders`. With a `schema` (named as
the listing names it), only that folder's tables. Folders whose names begin
with `_` or `.` are passed over. Each listed table's `path` gives its folders
beneath the root. It reads with the same credentials a table under the root is
read with, and stops at a fixed number of folders (`truncated` says so). It
walks two levels: a table deeper than that is still mapped by its dotted name
(`a.b.c` is `<root>/a/b/c`) but is not listed, and `truncated` does not count
it.

Only the root, and the schema asked for, must list. A folder beneath them that
does not, as when a lake grants its reader each table but not the folders
around them, is listed with the store's reason in `unreadable` rather than
failing the listing; what it holds is unknown, so it is not offered as a
schema. A table in such a folder is still read by its name.

Access control on the tables themselves (OneLake security roles, row- or
column-level rules defined in Fabric) is enforced by Azure against that
identity, not re-implemented here; use a model ledger's
[access policy](iceberg.md#access-policy) to govern what Fluree users see.

### Unity Catalog

With a Databricks workspace as `unity_uri` (`--unity-uri`), a table without a
`tables` entry is named as Databricks names it, `catalog.schema.table`. Unity
Catalog says where it lives and issues the credentials that read it, so managed
tables — whose storage path Unity owns — are reachable, and the reading process
needs no storage credentials of its own.

```json
{
  "name": "dbx-sales",
  "unity_uri": "https://<workspace>.cloud.databricks.com",
  "unity_catalog": "main",
  "oauth2_client_id": "<application-id>",
  "oauth2_client_secret_env": "DATABRICKS_CLIENT_SECRET",
  "s3_region": "us-east-1",
  "r2rml": "…"
}
```

- **Names.** `unity_catalog` and `unity_schema` complete a shorter name: with
  the config above, `rr:tableName "sales.orders"` is `main.sales.orders`. A
  `tables` entry is still read by path with the process's own credentials, so
  one source can mix the two. `root` and `unity_uri` exclude each other.
- **Auth.** A service principal (`oauth2_client_id` and its secret), whose
  token is requested and renewed automatically, or a personal access token
  (`auth_bearer_env` / `auth_bearer`), which is not. The token URL and scope
  default to the workspace's own endpoint and `all-apis`. A secret is given as
  a literal, stored with the source, or as the name of an environment variable
  of the reading process; a server accepts only names listed in
  [`FLUREE_GRAPH_SOURCE_SECRET_ENV_VARS`](../operations/configuration.md#iceberg--r2rml-graph-source-tuning).
  The catalog and storage fields may also be given structured, as the stored
  config spells them (`unity`, `io`); see
  [`delta/map`](../api/endpoints.md#post-api_base_urldeltamap).
- **Credentials.** Unity issues them per table, scoped to that table's path,
  for an hour. Each table's are kept until a few minutes before they expire
  and then requested again; concurrent queries share one request. The table's
  log and footer caches are unaffected by the change of credentials.
- **Region.** Unity does not name an S3 bucket's region: give `s3_region`, or
  set `AWS_REGION`.
- **What is read.** Delta tables with files of their own that Unity will issue
  credentials for. A view, a table in another format, a table the principal
  cannot see, and a table Unity refuses — today that includes every table with
  a **row filter or column mask**, which it enforces only in its own compute,
  whoever asks — are reported by name — as a `table_warnings` entry at
  registration and as the error of a query that touches them. A location on
  the local filesystem is never followed, whatever
  `FLUREE_ICEBERG_LOCAL_ROOTS` allows.
- **Freshness of placement.** Where a name points is looked up when its table
  handle is first opened, and again when the handle is rebuilt
  (`FLUREE_ICEBERG_REST_CLIENT_TTL_SECS`, default 15 minutes); a table dropped
  and recreated elsewhere is read at its old location until then. With the
  default, credentials are in practice replaced with the handle; renewal
  within a handle serves a longer setting and scans that outlast a set.

Setting up the workspace side — external data access, the service principal
and its four privileges — is walked through in
[Connecting to lakehouse platforms](lakehouse-platforms.md#databricks-tables-through-unity-catalog).

### From a catalog to a mapping

Five read-only operations lead up to `delta map` on Unity Catalog. None
registers anything. Each is a CLI command and an HTTP endpoint taking the same
connection fields as `delta map`.

| Step | CLI | HTTP | What it does |
|---|---|---|---|
| Browse | `fluree delta browse` | `POST /delta/catalog/browse` | Lists catalogs, a catalog's schemas and tables, or a schema's tables |
| Preview | `fluree delta preview <table>` | `POST /delta/catalog/preview` | A table's columns, their mapped datatypes, and its declared keys |
| Verify | `fluree delta verify <table>` | `POST /delta/catalog/verify` | Reads the table's log, and stats its first data file, with the credentials Unity issues for it |
| Generate | `fluree delta generate <table>…` | `POST /delta/r2rml/generate` | Writes an R2RML mapping from Unity's record of the tables |
| Validate | `fluree delta validate --r2rml <file>` | `POST /delta/r2rml/validate` | Checks a mapping against the tables it names |

```bash
export DATABRICKS_TOKEN=…
unity=(--unity-uri https://<workspace>.cloud.databricks.com --auth-bearer-env DATABRICKS_TOKEN)

fluree delta browse   "${unity[@]}" --unity-catalog main
fluree delta preview  main.sales.orders "${unity[@]}"
fluree delta verify   main.sales.orders "${unity[@]}" --s3-region us-east-1
fluree delta generate main.sales.orders main.sales.customers "${unity[@]}" \
    --base-namespace https://example.org/sales# -o sales.ttl
fluree delta validate --r2rml sales.ttl "${unity[@]}" --s3-region us-east-1
fluree delta map sales --r2rml sales.ttl "${unity[@]}" --s3-region us-east-1
```

- **Browse** reaches as far as `unity_catalog` and `unity_schema` do. Each
  table carries Unity's type and format. One this reader cannot read — a view,
  a table in another format — says so, and a table with a row filter is
  marked, since Unity may issue no credentials for it. A catalog-wide listing
  leaves out `information_schema`; name it as the schema to list it.
- **Preview** reads only Unity's record of the table, none of its files. A
  column whose type a mapping cannot address (nested, `variant`) is shown as
  such; a column mask is shown on its column.
- **Verify** takes the steps a query's first touch of the table takes: place
  it, obtain credentials, read its log. It reports the table's location,
  current version and data file count, or the catalog's or the store's reason.
  The CLI exits non-zero when the table cannot be read.
- **Generate** names each table `catalog.schema.table`, so the mapping
  registers with no catalog or schema defaults. A primary key declared in
  Unity becomes the subject; a declared single-column foreign key becomes an
  `rr:parentTriplesMap` join to its parent, when the parent is among the
  tables. Where no key is declared the generator chooses one — by the
  `<table>_id` / `<table>_key` naming convention, else from the columns that
  cannot be null — and says what it chose and why. Every such decision, and
  every column it passed over, is a diagnostic: on standard error from the CLI,
  in `diagnostics` from the endpoint. `--subject-key table=col[,col]` and
  `--class-name table=Name` (`per_table_overrides`) settle a table's key and
  class by hand. Unity does not enforce the keys it records, so a generated
  subject is as unique as the declared key really is.
- **Validate** takes the options of `delta map` — so it serves sources by path
  as well — and reads each mapped table's own log. It reports a table that
  cannot be read, a column the table lacks, a column spelled in another case,
  a join between columns of different types, a subject column that may be
  null, and a mapped column of a type the reader cannot carry, which would
  fail every query on its table. The CLI exits non-zero on an error.

## Mapping

The mapping is ordinary [R2RML](r2rml.md) with `rr:tableName` logical tables.
`rr:sqlQuery` is refused at registration: there is no SQL engine behind a
Delta source.

```turtle
@prefix rr:  <http://www.w3.org/ns/r2rml#> .
@prefix ex:  <http://example.org/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<#Order> a rr:TriplesMap ;
    rr:logicalTable [ rr:tableName "dbo.orders" ] ;
    rr:subjectMap [ rr:template "http://example.org/order/{order_id}" ; rr:class ex:Order ] ;
    rr:predicateObjectMap [
        rr:predicate ex:total ;
        rr:objectMap [ rr:column "amount" ; rr:datatype xsd:decimal ]
    ] .
```

### Column types

| Delta type | Read as |
|------------|---------|
| `boolean` | boolean |
| `byte`, `short`, `integer` | 32-bit integer |
| `long` | 64-bit integer |
| `float`, `double` | floating point |
| `decimal(p,s)` | decimal (precision ≤ 38) |
| `string` | string |
| `binary` | bytes |
| `date` | date |
| `timestamp` | UTC instant |
| `timestamp_ntz` | wall-clock date-time (no zone) |

A column of any other type (`array`, `map`, `struct`, `variant`) cannot be
mapped; registration warns when a mapping references one. The table's other
columns are unaffected, because a scan projects only the columns the mapping
references.

## Querying

```json
{
  "@context": { "ex": "http://example.org/" },
  "from": "sales:main",
  "select": ["?order", "?total"],
  "where": { "@id": "?order", "ex:total": "?total" }
}
```

```sparql
PREFIX ex: <http://example.org/>
SELECT ?order ?total
FROM <sales:main>
WHERE { ?order ex:total ?total }
```

Within one query, each table is read at **one version**: the version resolved
the first time the query touches the table serves every later scan and count,
so a commit landing mid-query cannot split the result across two versions. Two
tables of one source are each consistent, but are not a cross-table snapshot —
Delta has no such thing.

### Row order and paging

A query with no `ORDER BY` has no defined row order; SPARQL leaves it open. Over
a Delta source:

- A query with a `LIMIT` or `OFFSET` anywhere in it, sub-queries included, reads
  the table in a fixed order: data files smallest first (by path among files of
  one size), and each file's row groups and rows as the file holds them. Run
  again over the same version, it returns the same rows in the same order, so
  pages fetched with `LIMIT n OFFSET k×n` partition the answer: no row is
  skipped or repeated. It starts with one row group and reads further ahead as
  the rows are taken, so a small `LIMIT` is answered from the first row group
  or two.
- A query with no `LIMIT` or `OFFSET` streams rows as the reads finish, so its
  row order can differ from one run to the next. The rows are the same.
- The fixed order has a cost where the whole table is read before the `LIMIT`
  applies, as in a grouped query: reads still run side by side, but a row
  group read ahead of its turn is held until the rows before it have been
  taken, and at most 256 MiB of decoded rows are held so. Past that, the reads
  behind wait. An aggregate with no `GROUP BY` that is the same in any row
  order (a `COUNT`, or a `SUM` or `AVG` of an integer or decimal column) is
  the exception: it answers with one row, which no `LIMIT` changes, so its
  table is read as the reads finish.
- Pages hold together only while the version does: a commit between two page
  requests changes the files, and with them the order. For paging that must
  survive table changes, order by a unique key (`ORDER BY ?id`), or pin the
  version ([Time travel](#time-travel)).

## Performance

**Declare the table's keys.** A Delta table reports no key of its own, so a
map is proven to mint each subject from one row only by an `f:key` on its
logical table (see
[R2RML → Declaring a Table's Keys](r2rml.md#declaring-a-tables-keys-fkey)).
Without one, queries over the map remove repeated solutions as they read: a
`COUNT` reads the table rather than the log's row counts, a same-subject star
runs one scan per predicate, and an `ORDER BY … LIMIT` reads every file.
`fluree delta map`, `fluree delta validate` and `fluree delta generate` (and
their HTTP routes) name each such map with a `keylessMap` advisory. See
[R2RML → A map with no key](r2rml.md#a-map-with-no-key-most-likely-after-an-upgrade).

Only the columns a query's mapped predicates use are decoded, and a table's
data is read in parallel: by default one data file or row group per core, at
most 32 (`FLUREE_DELTA_SCAN_CONCURRENCY` changes it). The row groups of one
file are read side by side, so a table of a few large files uses the same
cores as one of many small files. Each row group being read holds its
projected column chunks in memory, so the same setting bounds a scan's peak
memory; lower it on a host with many cores and a tight memory limit.

**Filter pushdown.** A comparison the query places on a mapped column — a
`FILTER` with `=`, `<`, `<=`, `>`, `>=` or `IN`, a `VALUES` block, a constant
object, or a bound subject whose template names the column — is pushed into
the scan, where it acts at three grains. Each data file's partition values and
min/max statistics are checked first, and a file that cannot hold a matching
row is never opened. Inside a file that is opened, the Parquet footer's
row-group statistics and page index are checked the same way, and only the row
groups and pages that may hold a match are fetched and decoded. Within those,
the filtered columns are decoded first and the remaining columns only for the
rows that pass, so a selective filter on a wide read decodes little more than
its own column; no RDF term is built for a row the filter rejects. File skipping depends on
how the table is laid out: a filter on a partition column, or on a column the
writer clusters or sorts by, skips most of the table, while a filter on a
column whose values are spread across every file skips nothing and is left to
the row filter. Pruning inside a file compares integers, decimals, floats,
doubles, dates, strings and timestamps stored as 64-bit microseconds; a timestamp a writer
stored in the legacy 96-bit form carries no usable bounds. A file with a
deletion vector is pruned the same way, and the rows its vector removes are
left out of what is decoded.

A comparison is pushed only when its value has the column's own type — an
integer against an integer column, a string against a string column, a zoned
`xsd:dateTime` against `timestamp` and an unzoned one against `timestamp_ntz`.
A number is pushed only where the mapping's `rr:datatype` holds every cell's
value, since the query compares the mapped terms and the scan compares cells:

| Column | Pushed when mapped as | Against |
|---|---|---|
| `decimal(p,s)` | `xsd:decimal` | an integer or a decimal |
| `float` | `xsd:float` or `xsd:double` | any number |
| `double` | `xsd:double` | any number |
| an integer | `xsd:float`, `xsd:double` | an integer below 2^24 (`xsd:float`) or 2^53 (`xsd:double`) |
| an integer | anything else | an integer |

A mapping that rounds what the column holds — a decimal as `xsd:double` or
`xsd:float`, a `double` as `xsd:float` — pushes a bound slightly past the
value, because cells either side of the value can be one term: files, row
groups and rows well clear of it are skipped, and the query engine decides the
rows next to it. A large integer mapped as `xsd:float` or `xsd:double` leaves
the comparison to the query engine, and so does any other expression. An aggregate over the table (`COUNT`, `SUM`, `AVG`,
`MIN`, `MAX`, grouped or not) folds the rows the scan passes on straight from
their columns, and compares a number there on the column's own values
wherever the mapping's `rr:datatype` holds them exactly, so no RDF term is
built for a row at all. A constant object (`?s ex:weight 100`) is matched
by the text of the value, so it is pushed for an integer, string, boolean or
date column and left to the query engine on a decimal or a float one. A decimal or float comparison skips row groups and
pages by each file's own footer and never a whole file by the log's
statistics, so the first such query over a table opens every file's footer,
which is then kept (see **Footers** below). The same holds for a column whose
type was widened, other than from one integer type to another: a file written
before the change logged its bounds at the type the column had.

An aggregate over one table (`COUNT`, `SUM`, `MIN`, `MAX`, `AVG`, with or
without `GROUP BY`) pushes its filter the same way. So does an aggregate that
joins tables, for a filter or a constant on the table it aggregates over; one
on a table it joins to is applied after that table is read.

**`ORDER BY … LIMIT`.** A query that orders one table's rows by a mapped
column and keeps the first few does not read the whole table. The scan takes
the data files in the order of the minimum and maximum each file's log entry
records for the column, and the row groups of a file in the order of their
footer statistics; it reads the most promising first and stops when nothing
left unread can hold a row better than those it has. A partition column is
ordered by the value the log gives each file, so the files of the first
partitions are read and the rest are not opened. The engine still sorts
what the scan returns, so a second sort key and ties are exact. Rows that tie
on every sort key stay in the order the scan returns them. That order is fixed
by the table version and the column and direction ordered by, and does not
change with how many rows are asked for, so pages fetched with one `ORDER BY`
and `LIMIT n OFFSET k×n` neither repeat a row nor skip one. How much is
skipped depends on the layout: a table written in the column's order (events
by time, say) is answered from a row group or two, and one whose values are
spread across every file is read whole.

It applies when the map has an `f:key`, the query places no filter or
constant on the table and joins it to no other, and the first sort key is a
column mapped with a datatype that keeps its values apart and in their order:
a 64-bit integer column as `xsd:integer`, `xsd:long` or `xsd:decimal` (a
32-bit one also as `xsd:int`), a decimal column as `xsd:decimal`, a date as
`xsd:date`, a timestamp as `xsd:dateTime`, a string as a string. Anything else
is sorted by the engine after a full read: a `float` or `double` column, an
integer or decimal column mapped as `xsd:double` or `xsd:float` (two values
can then round to one number, and the next sort key decides between them), an
integer column mapped as a narrower or sign-restricted type such as
`xsd:short` or `xsd:nonNegativeInteger` (a value outside the type's range is
not a number to the engine), and an integer column mapped with no datatype
(its values sort as text). Ascending order also needs the column to hold no
null, since an unbound value sorts first: either the schema declares it `NOT
NULL` or every file's logged null count for it is zero. Where the log records
no statistics for the column (collection turned off, a column past the
table's `delta.dataSkippingNumIndexedCols`, or a decimal), every file's
footer is read to order its row groups. The footers a scan holds open while
it orders row groups stay within `FLUREE_DELTA_FOOTER_CACHE_MB`, whatever the
log records: past it a file's row groups are remembered by their bounds
alone, and its footer is read again when the scan comes to them. A timestamp stored
in the legacy
96-bit form has no footer statistics, so the scan skips whole files by the
log's but not row groups within one.

**Info.** A Delta source's `info` has the shape an Iceberg source's has: its
classes and properties come from the mapping, and `source.table-row-counts`
from each table's latest log, without opening a data file: each file's rows,
less the rows the log records its deletion vector as removing. Tables are read
concurrently within `FLUREE_ICEBERG_INFO_COUNT_BUDGET_MS`
(default 10 s; `0` skips reading the tables: no counts and no `source.snapshot`);
one that fails or overruns has no count, and the rest of `info` is unchanged.
`source.snapshot` is the table's version when the source reads one table, and
`null` otherwise.

**Counts.** `COUNT` of a whole mapped table, with no filter or grouping, is
answered from the row counts recorded in the transaction log without opening a
data file — provided a key proves each row mints its own solution, every file
records a count, and statistics show no null in the columns the count depends
on. The rows a deletion vector removes are taken off by the count the log
records for it, so the vector is not read either. A `COUNT` of the rows of one
partition is answered the same way, from that partition's files alone, where
every condition is an equality on a partition column of strings, integers or
dates with a value of the column's own type, and the column is mapped as a
plain literal (no `rr:language`). The mapped term must pass the condition
exactly when the partition's value does:

- `FILTER(?r = "west")` compares the term, so a string needs no `rr:datatype`
  or `xsd:string`; an integer needs an integer datatype wide enough to hold
  the value (`xsd:integer`, `xsd:long`, or `xsd:int`, `xsd:short`, `xsd:byte`
  for a value in range); a date needs `xsd:date`. An integer or date column
  mapped with no datatype is a string term, which no number or date equals.
- A constant object (`?s ex:region "west"`, `?s ex:year 2024`) is matched by
  the term's text, so it is counted under those datatypes or none.

A null partition is counted for no value.
Otherwise the table is scanned.

**Footers.** A data file never changes, so its Parquet footer (with its page
index) is read once and kept — up to `FLUREE_DELTA_FOOTER_CACHE_MB` across all
tables (default 128, `0` keeps none). A repeat query fetches only the pages it
needs.

**What a scan read.** Each scan of a table logs one line at `info` when it
ends, `Delta table scan finished`, with the data files the log's statistics
did not rule out (`files`), the row groups and rows it decoded (`row_groups`,
`rows_decoded`), the rows left for the query engine after the scan's own
filter (`rows_passed_on`), and the bytes it took from the store and from the
on-disk cache (`bytes_from_source`, `bytes_from_disk`). The byte counts are the table's, so two scans of one table
running together each report the other's reads too.

**Data files.** A data file never changes either, so the column data a query
reads from a table in object storage is kept on the server's local disk and
read from there afterwards: a repeat query, or another query over the same
columns, fetches no data. What is kept is the column chunk (one column of one
row group), so a query over five columns of a wide table keeps those five and
no more. A chunk is kept whole when a query reads at least half of it; a query
whose filter narrows a chunk to a few pages fetches those pages and keeps each
of them, so the same pages are not fetched again. Entries
share the server's on-disk cache and its one size limit
([`--disk-cache-max-mb`](../operations/configuration.md), `0` turns it off)
with index data and Iceberg data files, and are evicted oldest first when it
fills. One query keeps at most a quarter of that limit, so a scan of a table
larger than the cache does not push out everything else in it; the rest of
its data is fetched without being kept, and the next query keeps the next
share. An entry is read only by the graph source that fetched it, under the
credentials it was fetched with. Tables on the local filesystem are read in
place.

**The transaction log.** Every query that does not pin a version checks the
table's log for new commits, so it always reads the table's current version.
It does not read the log again from the start: the server remembers the last
version it read of each table, with that version's list of data files, and
reads only the commits added since. A repeat query of an unchanged table costs
one listing of the log directory and one metadata request, and reads nothing; the four most recently used
pinned versions of a table are remembered the same way. A table that is
deleted and written again under the same path is noticed and read afresh.
File lists are held up to a process-wide `FLUREE_DELTA_LOG_CACHE_MB` (default
256; a table whose list does not fit is planned from its log on every query,
and `0` turns the memory off). What is remembered belongs to the table's
shared handle, which is rebuilt every
[`FLUREE_ICEBERG_REST_CLIENT_TTL_SECS`](../operations/configuration.md#iceberg--r2rml-graph-source-tuning)
(default 15 minutes) so that a rotated secret takes effect; the first query
after that reads the log from its last checkpoint again.

## Time travel

An alias with a time specification reads every table of the source at the
state that specification selects, for the whole query.

| Selector | Selects |
| --- | --- |
| `@snapshot:<n>` | Delta table version `n` |
| `@time:<timestamp>` | The latest version committed at or before that instant (RFC 3339). An instant after the latest commit selects the latest version |

`@iso:` is an alias of `@time:`, and `@recorded:` a synonym: a Delta commit
carries one time.

```json
{ "from": "sales:main@snapshot:840", "select": ["?total"], "where": { "ex:total": "?total" } }
```

```sparql
SELECT ?total FROM <sales:main@time:2026-03-01T00:00:00Z> WHERE { ?o ex:total ?total }
```

```bash
fluree query sales --at snapshot:840 --sparql '…'
```

In Rust: `fluree.graph_at(alias, TimeSpec::AtSnapshot(840))` /
`TimeSpec::AtTime(iso)`.

**Which commit time.** A table written with in-commit timestamps
(`delta.enableInCommitTimestamps`) resolves instants against the times recorded
in its log. Any other table resolves them against the **modification times of
its log files**, as the protocol specifies — which a copied or restored table
does not preserve. Pin such a table by version.

**Schema.** Columns resolve against the schema of the selected version; the
R2RML mapping is always the source's current one. A pin to a version that lacks
a mapped column is an error naming the column. With column mapping, a column
dropped and later re-added under the same name is a new column: old versions
read the old values, new versions do not resurrect them.

**Errors, never a fallback.** A selection the table cannot satisfy fails:

- `@snapshot:` with a version the table never had, or one whose log entries
  have been cleaned up → `snapshot <n> not found for table '…'`.
- `@time:` before the oldest version the log can still reconstruct →
  `no snapshot of table '…' at or before <requested>; the oldest retained
  snapshot is <time>`.
- A version whose log still replays but whose **data files were removed** (by
  `VACUUM`) resolves, and then fails when the scan reaches the missing file.
  Log retention and data-file retention are separate settings on a Delta
  table; history is readable only as far back as both reach. A scan reaches
  storage only for what the server's on-disk cache does not hold, so for a
  while after a `VACUUM` a query over columns read before it can still answer
  for the removed version, correctly, while one over other columns of the
  same files fails. The cache is not a retention guarantee in either
  direction: entries are evicted by size, and a removed file's entries are
  not purged when the table drops it.

`@t:` and `@commit:` name Fluree ledger states and are rejected. Naming one
source at two different states in one query is rejected, as for
[Iceberg sources](iceberg.md#time-travel).

## Materialization

A Delta source materializes into a native ledger as an Iceberg source does,
through the same endpoints: one pass with `POST /iceberg/materialize`, or kept
in sync with `POST /iceberg/track`. See
[Iceberg → Materialization](iceberg.md#materialization-into-a-native-ledger)
for the endpoints, templated targets and the shared state ledger.

The first pass reads each table's latest version whole. Every later pass reads
what changed since the version the last one applied, from the table's
**change data feed**, so a table must have `delta.enableChangeDataFeed = true`
for its updates and deletes to reach the target. The feed is off by default.
Without it, every pass after a change reads the table whole, so on a large
table each such pass can reach `FLUREE_MATERIALIZE_MEMORY_BUDGET_MB` or the
target's novelty ceiling, and logs the `warn` described below. Inserted rows
and an update's new values assert their triples; deleted rows and an update's
old values retract theirs. How a key's changes combine depends on the source's
options:

- **Additive** (the default): each triple takes its latest change in the
  window. An update replaces the values it changes and keeps the rest, a
  deleted row's triples are removed, and a row inserted and deleted between
  two passes never lands. A triple the deleted row shares with another row or
  source, such as a common class, is removed too: a statement does not record
  which rows asserted it. A mapping with blank-node objects is refused in this
  mode before anything loads: a delete names the triples it removes, and a
  blank node's label names a new node in every transaction. Map them to IRIs,
  or use latest-by-key.
- **Latest-by-key** (`delete_column` and `delete_values`, or `order_by`, set on
  [`/delta/map`](../api/endpoints.md#post-api_base_urldeltamap)): a key's
  latest change replaces its subject whole. Changes are ordered by version;
  `order_by` orders a key's rows within one version. A delete, or an update
  that moves a row to another subject, graph or target ledger, removes a row
  but not necessarily its key, so the pass reads such a key back from the
  table as of the version it ends on. The key's latest remaining row, by
  `order_by`, replaces the subject, and a key with no row left is removed. A
  table that keeps several revisions per key can therefore prune superseded
  revisions without losing the key.

A pass applies at most `FLUREE_MATERIALIZE_MAX_ROWS_PER_PASS` changed rows (by
default derived from the novelty ceiling; see
[Configuration](../operations/configuration.md)). It stops at a commit boundary,
records the last version it applied, and the next pass continues from there. A
read pinned to a version is not bounded, and neither is a whole read: the first
pass, one with `"force_full": true`, or the fallback below.

When the change feed cannot serve a window, the pass reads the latest version
whole instead and logs why at `warn`: the feed was off for part of the window,
the schema changed inside it, or log retention has removed its start. A whole
read upserts what the table holds but cannot see what it no longer holds, so
rows deleted inside that window stay in the target. Most such windows are
caught before any rows are read. A version inside one that fails only when it
is read, such as one whose change file has been removed, fails that pass; the
server remembers it until restart, and the next pass reads the table whole.

From Rust, `FlureeR2rmlProvider::current_snapshot_id` returns a table's latest
version, and `scan_for_materialize_stream` reads the changes after a version,
or the version it is given whole. A scan whose `change_feed` is set yields
change rows, which carry `_change_type` and `_commit_version` and can retract,
and one whose `stopped_at` is set ends at that version. `rows_at_version`
reads a version's rows narrowed by key filters, as latest-by-key reads a key
back.

## Limitations

- **Storage**: S3 (and S3-compatible endpoints), ADLS Gen2, OneLake and the
  local filesystem. Azure sovereign clouds (Azure Government, Azure China) are
  not addressable: storage hosts are the public cloud's, and a service
  principal signs in, with a secret or a certificate, at the public cloud's
  Entra (`login.microsoftonline.com`).
- **`ORDER BY … LIMIT`** on a `float` or `double` column reads the whole
  table; see [Performance](#performance).
- **`fluree materialize`**, the bulk twin builder, reads Iceberg sources only.
  Materialization into a native ledger is [available](#materialization).
- **Nested types** cannot be mapped.
- **Catalogs**: Unity Catalog is the catalog that is browsed and generated
  from. Tables addressed by path have no catalog to list; a mapping over them
  can still be [validated](#from-a-catalog-to-a-mapping).
- **Generated mappings** join on declared single-column foreign keys. A
  foreign key over several columns is reported and left as plain values.

## Related Documentation

- [`fluree delta`](../cli/delta.md)
- [Connecting to lakehouse platforms](lakehouse-platforms.md) — ADLS Gen2, OneLake and Databricks, step by step
- [R2RML](r2rml.md)
- [Iceberg / Parquet](iceberg.md) — access policy, local-table allowlist
- [Time travel](../concepts/time-travel.md)
