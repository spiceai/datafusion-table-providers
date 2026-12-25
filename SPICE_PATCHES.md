# Spice patches

What this fork carries on top of
[datafusion-contrib/datafusion-table-providers](https://github.com/datafusion-contrib/datafusion-table-providers),
from the merge base `20b4ae44` to `79416d03`, the head of `spiceai-55` this file describes.

**Loss** says how a missing patch shows: `silent` compiles and changes what a query does, `query
failure` fails some queries with an error, `build` breaks the build of spiceai/spiceai. **Guard**
is the test in spiceai/spiceai that fails when the patch is missing, as defined in
[`docs/dev/fork_patches.md`](https://github.com/spiceai/spiceai/blob/trunk/docs/dev/fork_patches.md);
`GAP` means there is none, and `no ledger row` means that file does not list the patch yet. A loss
marked "unverified, by reading" was judged from the code, not by removing the patch. **Upstream**
compares with upstream at `1205087` (2026-12-16).

| Status | Commits | Meaning |
|---|---|---|
| present | 305 | The change is in this line. |
| upstreamed | 6 | Upstream has the change too. |
| superseded | 25 | A dependency pin or lockfile that a later pin replaces. |

## Why this line does not merge upstream

From 0.16.0, upstream is one crate for each backend, and its `datafusion-table-providers` crate
has no `federation` or `*-federation` feature. Spice builds with `adbc-federation`,
`mysql-federation` and `postgres-federation`.

## Shared SQL

In `core/src/sql/sql_provider_datafusion/` and `core/src/util/`.

| Patch | Commits | Loss | Guard in spiceai/spiceai | Upstream |
|---|---|---|---|---|
| A source can name the functions it cannot run. Such a call stays in DataFusion, also inside another expression, a subquery or a pushed filter | `3e4ffad`, `0968284`, `eb4d166`, `c18641f`, `f4f864d`, `a529a65`, `cce3ac2`, `cfd0269`, `7479044` (#484, #491, #640) | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API | not proposed |
| A source can refuse a scalar function by the shape of the call, not only by name | `0d24a54` (#61) | build, then silent if the API stays | `crates/data-connectors/connector-adbc/src/lib.rs::function_support_tests::bigquery_refuses_the_json_call_shapes_its_dialect_cannot_translate`, `::an_untranslatable_predicate_is_left_above_the_federated_scan` | not proposed |
| A source can refuse an aggregate or window call by its shape | `ea4fff5` (#70) | silent (query failure) | `crates/data-connectors/connector-adbc/src/lib.rs::bigquery_refuses_only_the_filtered_aggregate_shapes_it_cannot_rewrite`, `::bigquery_refuses_a_filtered_window_call` | not proposed |
| A source can refuse an expression such as `ILIKE` in a federated plan, a scan filter and a physical filter | `461e5f8` (#75) | silent (query failure, wrong rows) | `crates/runtime-datafusion/src/function_support.rs::tests::bigquery_refuses_only_case_insensitive_like_expressions`; `crates/data-connectors/connector-adbc/src/lib.rs::function_support_tests::bigquery_refuses_case_insensitive_like_but_keeps_like`, `::bigquery_catalog_refuses_case_insensitive_like_but_keeps_like`, `::bigquery_ilike_stays_local_before_limit_on_every_registration_path`, `::bigquery_ilike_residuals_preserve_boolean_and_projection_boundaries`, `::bigquery_supported_like_and_comparison_still_push_down` | not proposed |
| A scan decides which filters the source takes from the full table schema, not the projected one | `40773b1` (#101) | silent (unverified, by reading) | `crates/data_components/src/function_support.rs::scan_filter_capability_uses_full_source_schema` (named in the ledger's text; no row of its own) | not proposed |
| Result columns keep the nullability of their position, and plans that MySQL or DuckDB answers differently stay local: `FULL JOIN`, computed `HAVING`, `NULLS FIRST` and `NULLS LAST`, nested unions | `20e64bb` (#102) | silent (unverified, by reading) | `test/spicescript/federated-result-columns.yaml`, `test/spicescript/mysql-null-ordering.yaml` (named in the ledger's text; no row of its own) | not proposed |
| A SQL scan writes only the filters the source accepts and applies the others above the scan | `104d328` (#132) | silent (wrong rows) or query failure | GAP: covered by the fork's tests only. A guard scans a `SqlTable` handed a filter its `FunctionSupport` refuses and checks that the filter stays out of the SQL | not proposed |
| Whether a scan takes a filter is decided by the same code that writes the filter as SQL | `45266a7` (#637) | silent (unverified, by reading) | GAP: no ledger row | not proposed |
| A federated `SqlTable` scan takes a sort when its own scan does | `201f519` (#91) | silent (slower, query failure) | `crates/data_components/src/federation.rs::tests::scan_pushdown::a_sort_above_a_refused_projection_reaches_the_source` | not proposed |
| A SQL scan that takes a sort reports it as exact, so DataFusion drops its own sort; the other backends' scans take sorts, limits and filters too | `4e8b2b0`, `0d137fb` (#615) | silent (unverified, by reading) | GAP: no ledger row | in upstream, which reports the sort as inexact |
| A provider can keep a sort, or a physical filter, out of the SQL of its scan, as ScyllaDB must | `81e86bb`, `8367fc6` (#43) | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API | not proposed |
| Pushed filters, sorts and limits are added to the SQL outside string literals and quoted names | `68b91c9` (#127) | query failure | `test/spicescript/postgres-dml.yaml`, the query for `note = 'speed LIMIT 50'` | not proposed |
| A scan names its table with every part of the name | `8df0611` (#643) | silent (unverified, by reading) | GAP: no ledger row | not proposed |
| A name is not quoted when the dialect has no quote character | `ddf69d5`, `1871dfd`, `fe07493`, `f01b47d`, `ca2771f` | silent (query failure) (unverified, by reading) | GAP: no ledger row | not proposed |
| Expressions are written as SQL for a named engine (`expr::Engine`), with `LIKE`, `ILIKE` and `Utf8View` text | `4b83af8`, `3fa4769`, `6229783` | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API | not proposed |
| Text and column names in `UPDATE` and `DELETE` are escaped, and a qualified column is written as the column it names | `8deb069` (#40) | silent (wrong data) (unverified, by reading) | GAP: no ledger row | not proposed |
| A date literal is written in the unit and width of its type, also after 2038 | `d03c86c` (#60) | silent (wrong data) (unverified, by reading) | GAP: no ledger row | not proposed |
| An `UPDATE`, `DELETE` or truncate names its table by the quoted, qualified name | `efb4393` (#44) | silent (wrong data) (unverified, by reading) | GAP: no ledger row | not proposed |
| Names and text are escaped in `CREATE TABLE`, `INSERT` and catalog queries, and a table is looked up by its exact name | `d13acce`, `ef23f02`, `6181aaf`, `406a705`, `34f6b2f`, `bd929d8` (#45) | silent (query failure) (unverified, by reading) | GAP: no ledger row | not proposed |
| Rows that repeat a key within one batch can be checked by options (`UpsertOptions`); the writers use the defaults | `aff86e7`, `69eb05e` (#423) | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API | not proposed |
| `InsertOp::Replace` is refused unless the write has an upsert target | `e2daa43`, `1191861` | silent (wrong data) (unverified, by reading) | GAP: no ledger row | not proposed |
| PostgreSQL, SQLite and DuckDB tables take `UPDATE` and `DELETE` from DataFusion | `410a62d`, `5f5449f`, `7c22581`, `28475e5`, `ee6d387`, `b94f261`, `bc6ed69`, `5af02d3` (#629) | silent (query failure) (unverified, by reading) | GAP: no ledger row | in upstream in its own form (0.13.1, 0.15.0) |
| Fields can be nested into one JSON column by a schema projection | `3ff7d0c` (#25) | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API | in upstream (0.13.1) |
| Table constraints pass from the factory to the read provider | `c253333` (#420) | silent (unverified, by reading) | GAP: no ledger row | in upstream in its own form (0.13.1) |
| MySQL and PostgreSQL columns take the nullability the source declares, and stay nullable where it is not known | `4818276` (#490) | silent (unverified, by reading) | GAP: no ledger row | not proposed |
| Blocking driver calls, pool checkouts and connection checks leave the async runtime free | `500f623`, `2229003` (#450, #22) | silent (stalls) (unverified, by reading) | GAP: no ledger row | in upstream in its own form (0.13.1) |
| `SqlExec` can be cloned when its connection types cannot | `44dba2c` | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API | in upstream (0.11.0) |

## ADBC

In `core/src/adbc/` and `core/src/sql/db_connection_pool/adbcpool.rs`.

| Patch | Commits | Loss | Guard in spiceai/spiceai | Upstream |
|---|---|---|---|---|
| ADBC tables are federated, in the dialect of their driver | `d2968ed`, `de767a2` (#584) | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API | not proposed |
| An ADBC factory carries optimizer rules to run before federation | `4a0c194` (#64) | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API | not proposed |
| Dropping a result stream cancels the ADBC query and returns its connection to the pool | `1744622`, `daa91fe` (#65, #121) | silent | `crates/data-connectors/connector-adbc/tests/adbc_cancellation.rs::dropping_the_stream_cancels_the_query_and_frees_the_pool_connection` | not proposed |
| The schema query keeps a statement's own `WITH` at the top level, and function arguments keep their schemas | `a3b8dbd` (#71) | silent (query failure) | `test/scripts/bigquery_pushdown.py::recursive-cte-joined-to-a-table`; it covers the `WITH` half | not proposed |
| The schema of a `SELECT` is read without a CTE around it when it can be, so two output columns can share a name | `eb278af` (#146) | silent (query failure) (unverified, by reading) | GAP: no ledger row | not proposed |
| PostgreSQL sessions run in UTC, and timestamps in a named zone are sent by the PostgreSQL connector's rule | `79416d0` (#148) | silent (wrong rows) (unverified, by reading) | GAP: no ledger row | not proposed |

## MySQL

In `core/src/mysql/`, `mysqlpool.rs`, `mysqlconn.rs` and `arrow_sql_gen/mysql.rs`.

| Patch | Commits | Loss | Guard in spiceai/spiceai | Upstream |
|---|---|---|---|---|
| The session time zone can be set | `0af0b11` (#387) | silent (unverified, by reading) | GAP: no ledger row | not proposed |
| A zero date reads as NULL or as an error, by option; date columns are nullable when it reads as NULL | `faaaf61` (#633) | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API | not proposed |
| Values move out of the row instead of being copied when rows turn into Arrow | `c5bcad1` (#94) | silent (perf) (unverified, by reading) | GAP: no ledger row | not proposed |
| An unsigned integer column reads in the Arrow type that holds it | `451a637` (#30) | silent (unverified, by reading) | GAP: no ledger row | in upstream (0.11.1) |
| Result columns keep the order the query returns them in | `d7fae5f` (#632) | silent (unverified, by reading) | GAP: no ledger row | upstream reorders them to the projected schema |
| A column type with no Arrow form is an error, not a panic | `12321c0` (#29) | silent (panic) (unverified, by reading) | GAP: no ledger row | in upstream (0.13.1) |
| The caller can set pool options on both connection paths | `a48894d` (#107) | build; silent if the signature stays | `test/spicescript/mysql-connection-pool.yaml` | not proposed |
| The pool reports which server each new connection reached, once | `0894768`, `d323656` (#108, #113) | build; silent if the signature stays | `crates/runtime/tests/mysql/pool.rs::each_connection_is_logged_once_across_servers`; `test/spicescript/mysql-connection-pool.yaml` | not proposed |
| A new pool gives its test connection to the first checkout | `d323656` (#113) | silent (an extra connection per pool) | `crates/runtime/tests/mysql/pool.rs::a_new_pool_opens_one_connection_for_its_first_statement` | not proposed |
| Double quotes in SQL reach MySQL unchanged, and a sort on a nullable column stays local when the dialect cannot write the NULL order | `314a8e0` (#126) | silent (wrong data, wrong order) | `test/spicescript/mysql-literals.yaml`; `crates/data-connectors/connector-scylladb/src/scylladb/mod.rs::tests::a_sort_on_a_nullable_column_stays_local_for_cql`, `::a_default_sql_table_absorbs_the_sort_into_its_query` | not proposed |

## PostgreSQL

In `core/src/postgres/`, `postgrespool.rs`, `postgresconn.rs`, `arrow_sql_gen/postgres.rs` and `core/src/util/`.

| Patch | Commits | Loss | Guard in spiceai/spiceai | Upstream |
|---|---|---|---|---|
| `sslrootcert` can hold the certificate text | `62152be` (#634) | silent (connection failure) (unverified, by reading) | GAP: no ledger row | not proposed |
| The pool keeps a minimum of idle connections when asked | `e751fb3` (#451) | silent (perf) (unverified, by reading) | GAP: no ledger row | not proposed |
| A `name` column reads as text | `4cf111b` (#441) | silent (load failure) (unverified, by reading) | GAP: no ledger row | not proposed |
| Redshift tables, external tables and datashares have schemas, with `SUPER`, Hive types, long type definitions and arrays of structs | `2e0bdfd`, `cc38905`, `ba1703d`, `80ad24d`, `5e5edf5`, `17ef6ee`, `d723341`, `a62a11a`, `2d0b4cc`, `93ae6f0`, `e16b98e`, `106e39e`, `b746ab9` (#409, #18) | silent (load failure) (unverified, by reading) | GAP: no ledger row | in upstream (0.11.1) |
| Partitioned and foreign tables take their schema from the catalog, also when empty | `fe0b78f`, `8cd9b11` (#587) | silent (load failure) (unverified, by reading) | GAP: no ledger row | partitioned tables in upstream in its own form (0.14.0) |
| A database error shows the server's own message | `b14722c`, `cf87f90`, `6381067` | silent (error text) (unverified, by reading) | GAP: no ledger row | in upstream (0.11.1) |
| The pool finds out once whether the server is PostgreSQL or Redshift, from `pg_catalog` | `5d3afab`, `ea5e675`, `3a4de41`, `c91e6fb`, `d810d28`, `7b9db5d`, `a309a54`, `e408d07` | silent (load failure, perf) (unverified, by reading) | GAP: no ledger row | not proposed |
| The schemas of named tables are read in one query, and a provider can be built from a known schema | `0c4cbbd`, `1a9b266`, `fafe7a0`, `59539bd` | build (unverified, by reading) | GAP: no ledger row; the compiler catches the loss of the API | a known schema can be given in upstream (0.15.0) |
| A `NUMERIC` value reads at a fixed scale and is rounded to it, and a result column takes the type the plan expects | `f2dad23`, `5fd82a5`, `14fdd18` (#53, #74) | silent (wrong data, query failure) (unverified, by reading) | GAP: no ledger row | the undeclared scale is in upstream in its own form (0.13.1) |
| An inserted timestamp keeps its fraction | `96c361a` (#73) | silent (wrong data) (unverified, by reading) | GAP: no ledger row | not proposed |
| `UPDATE` and `DELETE` write timestamp and date literals as PostgreSQL reads them, to the microsecond | `98d3ef3` (#123) | silent (wrong data) | `test/spicescript/postgres-dml.yaml`, the `UPDATE` on `ev` whose bound is `T+1us` | not proposed |
| A timestamp bound finer than a microsecond compares exactly, and a `SET` value is cut to the microsecond | `b0464de` (#128) | query failure | `test/spicescript/postgres-dml.yaml`, the `DELETE` and `SET` on `ev` at `T+1.5us` | not proposed |
| Every session runs in UTC | `d9f3e75` (#139) | silent (wrong rows) (unverified, by reading) | GAP: no ledger row | not proposed |
| A checkout fails as soon as a connection attempt fails, but waits when the server is only out of slots | `d16fabe`, `709a3b0` (#140, #144) | silent (slow or failed queries) (unverified, by reading) | GAP: no ledger row | not proposed |
| Timestamps in a named zone, and text with an offset, give the rows DataFusion gives, in scans and in `UPDATE` and `DELETE` | `5010428`, `26bd0f9` (#145, #147) | silent (wrong rows, wrong data) (unverified, by reading) | GAP: no ledger row | not proposed |

## MongoDB

In `core/src/mongodb/`.

| Patch | Commits | Loss | Guard in spiceai/spiceai | Upstream |
|---|---|---|---|---|
| A filter is pushed down only where MongoDB keeps the rows SQL keeps, and the scan claims no sort order | `10b7fe7` (#77) | silent (wrong rows); query failure | `crates/runtime/tests/mongo/pushdown_roundtrip.rs::mongodb_pushdown_round_trips` | not proposed |
| The schema merges the fields of the sampled documents, and an empty collection with no declared schema is an error | `4771490`, `16c57a7`, `e4b25b3`, `7c58b33`, `3c85c59`, `a407f79`, `81d3e2f` | silent (unverified, by reading) | GAP: no ledger row | in upstream in part |

## SQLite

In `core/src/sqlite/`, `sqliteconn.rs` and `arrow_sql_gen/sqlite.rs`. spiceai/spiceai uses this part for its own metadata, not for datasets.

| Patch | Commits | Loss | Guard in spiceai/spiceai | Upstream |
|---|---|---|---|---|
| An error SQLite raises while it returns rows fails the query | `39c9f36` (#87) | silent (wrong rows) | GAP: not reachable, only the removed SQLite accelerator used it; drop it at the next re-cut | not proposed |
| A timestamp moves by an interval through `datetime()` and a date through `date()` | `f103fe8` (#88) | silent (wrong rows) | GAP: not reachable, only the removed SQLite accelerator used it; drop it at the next re-cut | not proposed |
| A plan with `UNNEST` runs in DataFusion | `60bc359` (#105) | silent (wrong rows) | GAP: not reachable, only the removed SQLite accelerator used it; drop it at the next re-cut | not proposed |
| Nested columns are stored as JSON text, and lists and structs of more item types are accepted | `d9ad89e` (#90) | silent (load failure) | GAP: not reachable, only the removed SQLite accelerator used it; drop it at the next re-cut | not proposed |
| `BETWEEN` on decimals can be made exact by an option | `15d2c7c`, `02913e8`, `cc5fd4d` (#333) | silent (unverified, by reading) | GAP: no ledger row; not reachable, only the removed SQLite accelerator used it | not proposed |
| Decimals of every width and dates are written without losing digits | `b9e3c14`, `97b38f9`, `7d4fa6d`, `d17957b`, `f03cf45`, `df8eeb1`, `c9363be` (#503, #504, #517) | silent (unverified, by reading) | GAP: no ledger row; not reachable, only the removed SQLite accelerator used it | not proposed |
| Inserts use prepared statements by default | `8ab7fc6` (#452) | silent (unverified, by reading) | GAP: no ledger row; not reachable, only the removed SQLite accelerator used it | in upstream, off by default |
| A whole number that SQLite returns as `REAL` reads into an integer column | `430b46c` | silent (unverified, by reading) | GAP: no ledger row; not reachable, only the removed SQLite accelerator used it | in upstream (0.13.1) |

## DuckDB

In `core/src/duckdb/`, `duckdbpool.rs`, `duckdbconn.rs` and `expr.rs`. spiceai/spiceai reaches DuckDB through ADBC and does not build this feature.

| Patch | Commits | Loss | Guard in spiceai/spiceai | Upstream |
|---|---|---|---|---|
| A timestamp comparison with a literal keeps full precision and converts an operand only when its type needs it | `418a42a`, `99e33a1`, `fd6df64`, `d9da7cd`, `e2460dd`, `67fd601`, `150f699`, `5066ca1`, `6b4861a` (#439, #36, #37, #50, #93) | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build the `duckdb` feature | not proposed |
| A full refresh can write a new file and swap it in, with checkpoints, safe replacement and attached files, and a cached pool can be dropped | `e56eed6`, `5d04d71`, `72d5c6a`, `08d5aef`, `a2749cc`, `db41382`, `517dc54`, `eeb4ef3`, `062a3d2`, `896356c`, `97ecd00` (#58, #635) | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build the `duckdb` feature | the swap is in upstream (0.13.1) |
| An upsert keeps the last copy of a key that one write repeats | `87c2cba` (#89) | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build the `duckdb` feature | not proposed |
| Writes can run a completion hook, `ANALYZE` and view creation, with predefined schemas and indexes | `c2307be`, `7334e39`, `0939c87`, `9f00304`, `8a1e010`, `83696e0`, `b9eb6d1`, `7735a6c`, `c4d7a72`, `330a4d7` (#390, #399, #455, #471, #474, #475, #489, #544) | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build the `duckdb` feature | in upstream in part (0.13.1) |
| The pool size can be set | `8af9446` (#473) | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build the `duckdb` feature | in upstream (0.13.1) |
| `DuckSqlExec` is public, takes SQL prepared elsewhere and carries table indexes | `7aa0539`, `4532e89`, `4a9f784`, `5f08643`, `a88dd15`, `7752b0e` (#485, #493, #507, #69) | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build the `duckdb` feature | not proposed |
| Attached databases are checked and attached more safely | `8b2d747`, `ec122b0` (#509, #492) | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build the `duckdb` feature | in upstream in part |
| Indexes with chosen name prefixes are left out of the index check | `cdc5b25`, `b9da221`, `ba40254`, `167a481`, `662c9a5` | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build the `duckdb` feature | in upstream (0.13.1) |
| `UPDATE` and `DELETE` work on a table behind a view, and a long filter does not overflow the stack | `915f038`, `8df86df` (#639) | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build the `duckdb` feature | not proposed |
| Results have the types the plan expects, and the read provider shows the types DuckDB stored | `040aa83`, `846d4de`, `29f6608`, `f4d0ec8` (#650, #652, #653) | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build the `duckdb` feature | not proposed |
| Catalog queries look only in the current database and schema | `8a7dd9b`, `323b55d`, `8c61ae3`, `4182053`, `a2ea7a7`, `034ae81`, `c79b4bc` | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build the `duckdb` feature | not proposed |
| Primary key columns are quoted in `CREATE TABLE` | `88a4049` (#103) | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build the `duckdb` feature | not proposed |

## ClickHouse and Python

In `core/src/clickhouse/` and `python/`. spiceai/spiceai builds neither.

| Patch | Commits | Loss | Guard in spiceai/spiceai | Upstream |
|---|---|---|---|---|
| A parameterized ClickHouse view is read with its arguments written into the SQL once, when the table is built | `604f28f` | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build this part | not proposed |
| The Python providers take the session of the caller | `c724667` (#565) | silent (unverified, by reading) | GAP: no ledger row; not reachable, spiceai/spiceai does not build this part | not proposed |

## Commits with no patch of their own

Every other commit in the range: work the upstream base or a later upstream release has, version moves, tests and layout.

| Group | Commits |
|---|---|
| Already in the upstream base, or taken from upstream after it | 23: `b53cfc3`, `1713e9a`, `c8b6ea3`, `d855e2b`, `c371d52`, `fc6e1a5`, `d2cfe46`, `a27df49`, `d2f7815`, `fa78877`, `3c139e8`, `a3aafc7`, `d8c104e`, `c9ebd28`, `9fa10f2`, `e0e0b50`, `aee1967`, `9be1867`, `dac278b`, `4a8f0d2`, `9b285c3`, `e016531`, `4547bee` |
| Reverted or replaced later on this line, or taken from datafusion-federation by its pin | 5: `de6c050`, `f290514`, `373b121`, `408e2c5`, `466acff` |
| Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles | 74: `f60653b`, `ab8b8d6`, `dddeb8c`, `11ab0db`, `d53510e`, `2f3389a`, `347a765`, `b7b77e7`, `3437d01`, `fd797a4`, `4955a32`, `6686e84`, `ec6121d`, `2ce74fc`, `f14bd11`, `cc2c9fc`, `d191d66`, `edf2352`, `0908ef9`, `42b1ee6`, `425e4ad`, `eb54de9`, `8c6224f`, `f8b5137`, `5d8b2b9`, `25887f8`, `8cff524`, `df93942`, `801510b`, `759b567`, `4aa8dc9`, `9748420`, `8a3e91c`, `559a49b`, `ad7acd6`, `a4935f2`, `64da4a7`, `6bfccf8`, `fe0336a`, `246441e`, `b798c39`, `4fbd5d7`, `f998a9c`, `be0837e`, `4af8542`, `9955a7b`, `748c058`, `98238d5`, `9ad6168`, `3d3d77f`, `eda1411`, `caf9b7d`, `1512f78`, `ae32853`, `b10ae96`, `6524ca1`, `1eac806`, `7d00d73`, `4b3c0fa`, `a449f20`, `a31579f`, `c7dd057`, `fdbfe7b`, `4f91963`, `465926a`, `1c5b915`, `b4a8635`, `ef2e590`, `54d9010`, `937f2db`, `4a29207`, `bd6e935`, `9d30d58`, `d16a4c8` |
| Tests, CI, lint, formatting and layout | 29: `d06df49`, `4175967`, `3b1f364`, `6c08f16`, `50e8a47`, `55a58cc`, `4bd5255`, `cc8bb3a`, `e0d51f8`, `90dc6e4`, `586d305`, `aab9f91`, `ec51984`, `519c7c2`, `767551b`, `7a0b899`, `c03a7a3`, `d460470`, `e2c036f`, `459f4ae`, `d4b8b73`, `f91741e`, `8702bba`, `4825c37`, `a0a59b4`, `0f3e1d0`, `b20bad9`, `e201b9b`, `42d6203` |

## Every commit

The note names the section above that covers the commit.

| Commit | Date | Change | Status | Note |
|---|---|---|---|---|
| `79416d0` | 2026-12-20 | fix(adbc): run PostgreSQL sessions in UTC and send zoned times by the zone rule (#148) | present | ADBC |
| `42d6203` | 2026-12-20 | ci: pin every action to a full commit SHA (#149) | present | Tests, CI, lint, formatting and layout |
| `26bd0f9` | 2026-12-18 | fix(postgres): time zones in UPDATE and DELETE filters, text only PostgreSQL reads as a time, and hours without an offset lookup (#147) | present | PostgreSQL |
| `eb278af` | 2026-12-17 | fix(adbc): read the schema of a SELECT without the CTE wrapper (#146) | present | ADBC |
| `5010428` | 2026-12-17 | fix(postgres): answer zoned timestamps and offset text as DataFusion does (#145) | present | PostgreSQL |
| `709a3b0` | 2026-12-17 | fix(postgres): wait for a connection when the server is only out of slots (#144) | present | PostgreSQL |
| `d9f3e75` | 2026-12-15 | fix(postgres): pin session TimeZone to UTC on every pooled connection (#139) | present | PostgreSQL |
| `d16fabe` | 2026-12-15 | fix(postgres): fail every pool checkout as soon as its connection attempt fails, with no retry backoff (#140) | present | PostgreSQL |
| `d16a4c8` | 2026-11-30 | chore(deps): pin datafusion-federation with the sort pushdown and DISTINCT ON fixes (#133) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `104d328` | 2026-11-30 | fix: keep a filter the pushdown check refuses out of the scan SQL (#132) | present | Shared SQL |
| `b0464de` | 2026-11-23 | fix(postgres): write a sub-microsecond timestamp bound and SET value instead of refusing them (#128) | present | PostgreSQL |
| `68b91c9` | 2026-11-23 | fix(sql): add pushed-down filters, sorts and limits outside literals and quoted names (#127) | present | Shared SQL |
| `314a8e0` | 2026-11-20 | fix(mysql): send double quotes in SQL to MySQL unchanged (#126) | present | MySQL |
| `98d3ef3` | 2026-11-16 | fix(postgres): write UPDATE and DELETE timestamp and date literals exactly as PostgreSQL reads them (#123) | present | PostgreSQL |
| `daa91fe` | 2026-11-13 | build(adbc): require ADBC 0.25 and cancel through the statement's cancel handle | present | ADBC |
| `9d30d58` | 2026-11-09 | build: pin datafusion-federation at c5f1094 for the grouping-set unproject fix (#120) | superseded | a later pin on this line replaces it |
| `60bc359` | 2026-11-09 | fix(sqlite): run a plan with an UNNEST in DataFusion rather than in SQLite (#105) | present | SQLite |
| `d323656` | 2026-10-29 | feat(mysql): report each new connection from mysql_async's after_connect, and reuse the test connection (#113) | present | MySQL |
| `88a4049` | 2026-10-29 | fix(duckdb): quote primary key columns in CREATE TABLE (#103) | present | DuckDB |
| `0894768` | 2026-10-29 | feat(mysql): report the server each pooled connection reached (#108) | present | MySQL |
| `a48894d` | 2026-10-29 | feat(mysql): let the caller set pool options on both connection paths (#107) | present | MySQL |
| `bd6e935` | 2026-10-27 | Update federation for DISTINCT ON schema and filter correctness (#106) | superseded | a later pin on this line replaces it |
| `20e64bb` | 2026-10-27 | Preserve result-column nullability and local execution boundaries (#102) | present | Shared SQL |
| `40773b1` | 2026-10-27 | Resolve scan filter capabilities against the full source schema (#101) | present | Shared SQL |
| `4a29207` | 2026-10-26 | build: pin duckdb-rs at the merged spiceai-1.4.4 commit | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `937f2db` | 2026-10-26 | Bump duckdb-rs for the Brotli decoder fix (CVE-2026-111497) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `6b4861a` | 2026-10-18 | fix(duckdb): compare a naive µs/ns timestamp with a literal at full precision, not the millisecond (refs spiceai/spiceai#13146) (#93) | present | DuckDB |
| `d9ad89e` | 2026-10-09 | fix(sqlite): store every nested column as the JSON text Arrow encodes, and accept a list of any item type | present | SQLite |
| `87c2cba` | 2026-10-18 | fix(duckdb): an upsert keeps the last copy of a key a write repeats (#89) | present | DuckDB |
| `f103fe8` | 2026-10-18 | fix(sqlite): shift a timestamp by an interval through datetime(), choosing date() by the operand's type (#88) | present | SQLite |
| `39c9f36` | 2026-10-08 | fix(sqlite): return the error SQLite raises mid-query instead of ending the rows early | present | SQLite |
| `c5bcad1` | 2026-10-18 | perf(mysql): move values out of rows when converting to Arrow (#94) | present | MySQL |
| `54d9010` | 2026-10-15 | build: pin datafusion-federation at spiceai/datafusion-federation#94 (#92) | superseded | a later pin on this line replaces it |
| `201f519` | 2026-10-12 | feat(federation): let a SqlTable's federated scan take a sort (#91) | present | Shared SQL |
| `ef2e590` | 2026-10-08 | build: pin datafusion-federation at spiceai/datafusion-federation#90 (#85) | superseded | a later pin on this line replaces it |
| `b4a8635` | 2026-10-07 | build: pin datafusion-federation at the empty-projection placeholder fix (#86) | superseded | a later pin on this line replaces it |
| `1c5b915` | 2026-10-06 | build: pin duckdb-rs at the spiceai-1.4.4 merge and move to Rust 1.98.1 (#83) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `465926a` | 2026-10-01 | Pin arrow-rs and DataFusion at their landed spiceai merges (#82) | superseded | a later pin on this line replaces it |
| `4f91963` | 2026-10-01 | fix(python): align the datafusion dependency with the DataFusion 55 upgrade (#81) | superseded | a later pin on this line replaces it |
| `fdbfe7b` | 2026-09-30 | build: pin DataFusion at d98ae645 and datafusion-federation at 9ca84a39 | superseded | a later pin on this line replaces it |
| `c7dd057` | 2026-09-30 | build: run the tests against the Spice ADBC fork | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `a31579f` | 2026-09-30 | build: run the tests against the Spice DataFusion fork | superseded | a later pin on this line replaces it |
| `a449f20` | 2026-09-30 | build: resolve r2d2_adbc against adbc_core 0.24 | superseded | a later pin on this line replaces it |
| `4b3c0fa` | 2026-09-29 | build: regenerate Cargo.lock against the pushed fork revisions | superseded | a later pin on this line replaces it |
| `7d00d73` | 2026-09-29 | build: pin arrow-rs at db730b42 (spiceai-59-patches, adds FlightSqlServiceClient::do_get_flight_data) | superseded | a later pin on this line replaces it |
| `e201b9b` | 2026-09-29 | chore: fix clippy lints in tests | present | Tests, CI, lint, formatting and layout |
| `7479044` | 2026-09-29 | test(sqlite): keep a function the FunctionSupport refuses out of the SQL sent to SQLite | present | Shared SQL |
| `1eac806` | 2026-09-29 | refactor: migrate to the DataFusion 55 APIs | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `6524ca1` | 2026-09-29 | build: move to DataFusion 55 and arrow 59 | superseded | a later pin on this line replaces it |
| `10b7fe7` | 2026-09-26 | fix(mongodb): push down only filters MongoDB evaluates as SQL does, and stop claiming a sort order (#77) | present | MongoDB |
| `14fdd18` | 2026-09-20 | fix(postgres): read a NUMERIC result column into the type the plan expects (refs spiceai/spiceai#13785) (#74) | present | PostgreSQL |
| `b10ae96` | 2026-09-19 | chore(deps): bump spiceai/duckdb-rs to 76655d2f (#76) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `461e5f8` | 2026-09-15 | feat(federation): support expression-aware pushdown policies (#75) | present | Shared SQL |
| `96c361a` | 2026-09-08 | fix(postgres): preserve timestamp fractions in InsertBuilder (#73) | present | PostgreSQL |
| `ae32853` | 2026-09-07 | fix(deps): carry complete recursive CTE federation (#72) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `a3b8dbd` | 2026-09-06 | fix(sql): preserve recursive queries and function argument schemas (#71) | present | ADBC |
| `ea4fff5` | 2026-09-04 | feat(federation): let a backend refuse an aggregate call by its shape (#70) | present | Shared SQL |
| `7752b0e` | 2026-09-04 | fix(duckdb): pass table indexes into DuckSqlExec (#69) | present | DuckDB |
| `1512f78` | 2026-09-02 | chore(deps): move the datafusion-federation pin (#67) | superseded | a later pin on this line replaces it |
| `1744622` | 2026-09-02 | fix(adbc): cancel an abandoned query and give its pooled connection back (#65) | present | ADBC |
| `4a0c194` | 2026-09-01 | feat(adbc): carry provider-scoped federation optimizer rules (#64) | present | ADBC |
| `d03c86c` | 2026-08-31 | fix(sql): render a date literal in the unit and the width the type calls for (fixes spiceai/spiceai#13476) (#60) | present | Shared SQL |
| `caf9b7d` | 2026-08-30 | Repoint duckdb-rs pin at the fixed duckdb-sources commit | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `b20bad9` | 2026-08-29 | Re-record the EXPLAIN ANALYZE snapshots for DuckDB 1.4.4 | present | Tests, CI, lint, formatting and layout |
| `eda1411` | 2026-08-29 | Update duckdb-rs to e55a90a | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `0f3e1d0` | 2026-08-29 | Run the DuckDB integration tests in release in CI | present | Tests, CI, lint, formatting and layout |
| `a0a59b4` | 2026-08-29 | Trim the soak's comments to what the code cannot say | present | Tests, CI, lint, formatting and layout |
| `4825c37` | 2026-08-29 | Update test | present | Tests, CI, lint, formatting and layout |
| `8702bba` | 2026-08-28 | Enable the soak in release, skip it in debug | present | Tests, CI, lint, formatting and layout |
| `f91741e` | 2026-08-28 | Make the engine's Out of Memory Error the primary failure | present | Tests, CI, lint, formatting and layout |
| `d4b8b73` | 2026-08-28 | Default to the calibrated workload, and gate the soak | present | Tests, CI, lint, formatting and layout |
| `459f4ae` | 2026-08-28 | Model concurrent query load instead of a second table | present | Tests, CI, lint, formatting and layout |
| `e2c036f` | 2026-08-28 | Let a high cadence actually disable an arm | present | Tests, CI, lint, formatting and layout |
| `d460470` | 2026-08-28 | Report DuckDB's own memory accounting per cycle | present | Tests, CI, lint, formatting and layout |
| `c03a7a3` | 2026-08-28 | Add a memory-stability stress test for upsert + retention + view refresh | present | Tests, CI, lint, formatting and layout |
| `3d3d77f` | 2026-08-28 | Point duckdb at the DuckDB 1.4.4 build | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `f4d0ec8` | 2026-08-26 | Pass the query schema to Statement::stream_arrow | present | DuckDB |
| `0d24a54` | 2026-08-28 | feat(federation): let a backend refuse a call shape its dialect cannot translate (#61) | present | Shared SQL |
| `896356c` | 2026-08-25 | fix(duckdb): eliminate query failures during DuckDB file swaps #58 | present | DuckDB |
| `7a0b899` | 2026-08-25 | style: apply rustfmt to arrow_sql_gen::postgres | present | Tests, CI, lint, formatting and layout |
| `5066ca1` | 2026-08-24 | refactor(duckdb): let the timestamp arm name its unit, not a scale factor | present | DuckDB |
| `150f699` | 2026-08-24 | fix(duckdb): decline the two microsecond counts DuckDB reserves as infinity | present | DuckDB |
| `67fd601` | 2026-08-24 | test(duckdb): pin the timestamp literal to the microsecond it names | present | DuckDB |
| `e2460dd` | 2026-08-24 | fix(duckdb): render a timestamp literal through microseconds, not a double | present | DuckDB |
| `767551b` | 2026-08-24 | style: apply cargo fmt to arrow_sql_gen::postgres | present | Tests, CI, lint, formatting and layout |
| `d9da7cd` | 2026-08-24 | fix(duckdb): normalize a timestamp operand only when its type needs it (fixes spiceai/spiceai#12574) (#50) | present | DuckDB |
| `062a3d2` | 2026-08-22 | test(duckdb): add concurrent regression for the file-swap attach race | present | DuckDB |
| `eeb4ef3` | 2026-08-22 | fix(duckdb): re-attach cross-database files after a file swap | present | DuckDB |
| `5fd82a5` | 2026-08-21 | fix(postgres): round a NUMERIC value to the column's scale instead of refusing it | present | PostgreSQL |
| `f2dad23` | 2026-08-21 | fix(postgres): give an undeclared NUMERIC a fixed scale, not the first row's (#53) | present | PostgreSQL |
| `1191861` | 2026-08-20 | fix: require OnConflict::Upsert specifically for InsertOp::Replace | present | Shared SQL |
| `e2daa43` | 2026-08-20 | feat: make InsertOp::Replace require an on_conflict target | present | Shared SQL |
| `59539bd` | 2026-08-10 | feat(postgres): resolve the named relations, not the namespace | present | PostgreSQL |
| `efb4393` | 2026-08-10 | fix(sql): name the DML table by its quoted, qualified reference (fixes spiceai/spiceai#12579, spiceai/spiceai#12669) (#44) | present | Shared SQL |
| `fd6df64` | 2026-08-10 | fix(duckdb): decide the timestamp operand by Expr shape, and keep nested grouping (#37) | present | DuckDB |
| `bd929d8` | 2026-08-10 | fix(sql): escape identifiers and literals in the DDL, insert and catalog-lookup statements (fixes spiceai/spiceai#12670) (#45) | present | Shared SQL |
| `fafe7a0` | 2026-08-10 | feat(postgres): build a table provider from an already-resolved schema | present | PostgreSQL |
| `e408d07` | 2026-08-10 | feat(postgres): keep get_variant for existing callers | present | PostgreSQL |
| `a309a54` | 2026-08-09 | fix(postgres): resolve the version function from pg_catalog, not the search path | present | PostgreSQL |
| `7b9db5d` | 2026-08-09 | test(postgres): detect a non-default variant, so its propagation is observable | present | PostgreSQL |
| `d810d28` | 2026-08-09 | chore: drop the tokio sync feature the removed OnceCell needed | present | PostgreSQL |
| `c91e6fb` | 2026-08-09 | refactor(postgres): detect the server variant when the pool is built | present | PostgreSQL |
| `3a4de41` | 2026-08-09 | test(postgres): show that concurrent cold callers share one version() query | present | PostgreSQL |
| `1a9b266` | 2026-08-09 | test(postgres): compare the two schema paths under every unsupported_type_action | present | PostgreSQL |
| `ea5e675` | 2026-08-09 | fix(postgres): share one variant lookup between concurrent callers, and test the pool wiring itself | present | PostgreSQL |
| `0c4cbbd` | 2026-08-09 | perf(postgres): resolve a whole schema's columns in one query | present | PostgreSQL |
| `5d3afab` | 2026-08-08 | perf(postgres): detect the server variant once per pool, not once per table | present | PostgreSQL |
| `c79b4bc` | 2026-08-06 | refactor(duckdb): share the other-schema decoy fixture between its two tests | present | DuckDB |
| `034ae81` | 2026-08-06 | test(duckdb): stage the create-statement decoy in another schema of the same database | present | DuckDB |
| `a2ea7a7` | 2026-08-06 | test(duckdb): read the create statement back from a session on an attached catalog | present | DuckDB |
| `4182053` | 2026-08-06 | fix(duckdb): scope the catalog lookups to the database a bare name resolves in | present | DuckDB |
| `34f6b2f` | 2026-08-06 | refactor(sqlite): name the table-as-a-string-literal rendering the catalog lookups share | present | Shared SQL |
| `8c61ae3` | 2026-08-06 | test(duckdb): drive the constraints fallback, not the pragma, in the tests written for it | present | DuckDB |
| `323b55d` | 2026-08-06 | perf(duckdb): keep the constant-time primary-key lookup for names the pragma can address | present | DuckDB |
| `8a7dd9b` | 2026-08-06 | test(duckdb): build the primary-key fixture by hand, so it carries non-PK constraints | present | DuckDB |
| `406a705` | 2026-08-06 | fix(sql): look a table up by name without re-parsing it as an identifier | present | Shared SQL |
| `6181aaf` | 2026-08-06 | refactor: add RelationName::as_str and point the pragma limitation at its issue | present | Shared SQL |
| `ef23f02` | 2026-08-06 | fix(sql): escape the table name in the Postgres, MySQL and DuckDB catalog probes | present | Shared SQL |
| `d13acce` | 2026-08-06 | fix(sql): escape identifiers in the DDL, insert and catalog-lookup statements | present | Shared SQL |
| `8deb069` | 2026-08-06 | fix(sql): render a qualified column as the column it names, not as one flat identifier (#40) | present | Shared SQL |
| `8367fc6` | 2026-08-06 | fix(sql): let a provider keep a sort out of the SQL it cannot order (#43) | present | Shared SQL |
| `9ad6168` | 2026-08-05 | fix(python): align the datafusion dependency with the DataFusion 54 upgrade | superseded | a later pin on this line replaces it |
| `8cd9b11` | 2026-08-05 | fix(postgres): resolve foreign table schemas from the catalog, not a data query | present | PostgreSQL |
| `519c7c2` | 2026-08-05 | fix(tests): repair the integration suite against bollard 0.20 and guard it in CI | present | Tests, CI, lint, formatting and layout |
| `99e33a1` | 2026-08-05 | fix(duckdb): only normalize timestamps in comparisons, not connectives (#36) | present | DuckDB |
| `98238d5` | 2026-07-28 | Update duckdb to spiceai-1.5.5 (DuckDB v1.5.5) (#35) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `517dc54` | 2026-07-28 | fix(duckdb): don't let a file swap clobber an out-of-band replacement, and re-resolve replaced attachments | present | DuckDB |
| `db41382` | 2026-07-28 | review: doc stall bound, invalid-value message, WAL cleanup in test | present | DuckDB |
| `a2749cc` | 2026-07-28 | review: log escalation reason as a separate debug trace | present | DuckDB |
| `08d5aef` | 2026-07-28 | review: log the CHECKPOINT error that triggered FORCE CHECKPOINT escalation | present | DuckDB |
| `72d5c6a` | 2026-07-28 | test(duckdb): tighten growth bound to 16MB | present | DuckDB |
| `5d04d71` | 2026-07-28 | feat(duckdb): optional checkpoint after overwrite to bound database file growth | present | DuckDB |
| `e56eed6` | 2026-07-28 | feat(duckdb): swap-based overwrite for file-backed instances | present | DuckDB |
| `3b1f364` | 2026-07-17 | linting | present | Tests, CI, lint, formatting and layout |
| `430b46c` | 2026-07-17 | fix(sqlite): decode integral REAL values into integer columns | present | SQLite |
| `12321c0` | 2026-07-07 | fix(mysql): return graceful error for unsupported column types instead of panicking (#29) | present | MySQL |
| `451a637` | 2026-07-06 | fix(MySQL): handle unsigned integer types (#601) (#30) | present | MySQL |
| `cfd0269` | 2026-07-05 | fix: Deny filter pushdown of unsupported functions | present | Shared SQL |
| `cc5fd4d` | 2026-07-04 | fix(sqlite): evaluate BETWEEN bound arithmetic with decimal_add/decimal_sub, not REAL + and - | present | SQLite |
| `3ff7d0c` | 2026-07-02 | Generic JSON Nesting (#25) | present | Shared SQL |
| `6381067` | 2026-07-02 | fix: Clone DbError inner | present | PostgreSQL |
| `cf87f90` | 2026-07-02 | fix: Remove maybe_source_err generic | present | PostgreSQL |
| `b14722c` | 2026-07-02 | fix: Read Postgres DB source error when available | present | PostgreSQL |
| `b746ab9` | 2026-06-29 | review: Address comments: | present | PostgreSQL |
| `106e39e` | 2026-06-29 | chore: fmt | present | PostgreSQL |
| `e16b98e` | 2026-06-29 | fix: Support redshift table columns with huge data type definitions | present | PostgreSQL |
| `cce3ac2` | 2026-06-24 | review: Address comment | present | Shared SQL |
| `a529a65` | 2026-06-24 | fix: Ensure FunctionSupport is pushed down to SqlTable | present | Shared SQL |
| `2229003` | 2026-06-24 | fix: offload blocking DB driver calls off the async runtime (#22) | present | Shared SQL |
| `93ae6f0` | 2026-06-24 | review: Address comments | present | PostgreSQL |
| `2d0b4cc` | 2026-06-24 | fix: Support reading arrays of structs in native postgres | present | PostgreSQL |
| `a62a11a` | 2026-06-24 | fix: Properly parse SUPER types over pgwire | present | PostgreSQL |
| `d723341` | 2026-06-24 | fix: Support more complex hive types | present | PostgreSQL |
| `80ad24d` | 2026-06-22 | chore: Update error message | present | PostgreSQL |
| `5e5edf5` | 2026-06-22 | fix: Update Redshift inference queries to use svv_all_* views | present | PostgreSQL |
| `17ef6ee` | 2026-06-22 | fix: Support svv_external_columns and best-effort external type parsing | present | PostgreSQL |
| `ba1703d` | 2026-06-18 | Merge pull request #18: redshift-datashare-inference | present | PostgreSQL |
| `748c058` | 2026-06-17 | Upgrade to DataFusion 54 | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `c18641f` | 2026-06-15 | Properly handle denied function list in ADBC Connection | present | Shared SQL |
| `9955a7b` | 2026-06-09 | Update rusqlite to 0.40 | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `e016531` | 2026-04-19 | Upgrade to DataFusion 53 (#559) | upstreamed | upstream 00d1b28; this line keeps its own later form |
| `4547bee` | 2026-06-05 | Update hickory-resolver to 0.26 on spiceai-52 (port #647) (#662) | present | Already in the upstream base, or taken from upstream after it |
| `4af8542` | 2026-06-03 | Bump spiceai duckdb-rs fork to 7648ff8c (vendored vss; fix Windows build) (#660) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `be0837e` | 2026-06-02 | Bump spiceai duckdb-rs fork to b1cf1723 (DuckDB version pinned to v1.5.3) (#659) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `f998a9c` | 2026-06-02 | Bump spiceai duckdb-rs fork to a33cc3c3 (statically-linked VSS / HNSW) (#658) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `81d3e2f` | 2026-06-01 | Fix | present | MongoDB |
| `a407f79` | 2026-06-01 | Lint | present | MongoDB |
| `3c85c59` | 2026-06-01 | Fix | present | MongoDB |
| `4771490` | 2026-06-01 | Add schema merging for mongodb | present | MongoDB |
| `7c58b33` | 2026-06-01 | Lint | present | MongoDB |
| `e4b25b3` | 2026-06-01 | Refactor | present | MongoDB |
| `16c57a7` | 2026-06-01 | Return error when mongodb table is empty | present | MongoDB |
| `4fbd5d7` | 2026-06-01 | Upgrade DuckDB to v1.5.3 (#656) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `466acff` | 2026-05-22 | fix(federation): handle EXISTS/NOT EXISTS subqueries in federation analyzer (#655) | present | Reverted or replaced later on this line, or taken from datafusion-federation by its pin |
| `8df86df` | 2026-05-22 | Fix duckdb stackoverflow for deletes | present | DuckDB |
| `29f6608` | 2026-05-21 | fix(DuckDB): replace `cast_batch_to_schema` with federation's `try_cast_to` (#653) | present | DuckDB |
| `846d4de` | 2026-05-21 | fix(duckdb): cast query_arrow results to projected_schema (#652) | present | DuckDB |
| `040aa83` | 2026-05-20 | fix(duckdb): use actual DuckDB schema for read provider (#650) | present | DuckDB |
| `b798c39` | 2026-05-11 | Upgrade to DuckDB 1.5.2 (#645) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `81e86bb` | 2026-05-10 | Add allow_physical_filter_pushdown flag to SqlExec and SqlTable | present | Shared SQL |
| `8df0611` | 2026-05-08 | fix: Respect multi-part table references in `scan_to_sql` (#643) | present | Shared SQL |
| `f4f864d` | 2026-05-05 | Fix federation pushing denied functions inside subqueries to remote engines (#640) | present | Shared SQL |
| `97ecd00` | 2026-05-03 | feat(duckdb,sqlite): add invalidate_instance for snapshot-driven cache invalidation (#635) | present | DuckDB |
| `915f038` | 2026-05-01 | Fix DuckDB DELETE/UPDATE on view-backed tables (#639) | present | DuckDB |
| `45266a7` | 2026-04-29 | fix: Align SqlTable::supports_filters_pushdown with scan_to_sql by using Unparser (#637) | present | Shared SQL |
| `662c9a5` | 2026-04-29 | fix: manually implement PartialEq for TableDefinition | present | DuckDB |
| `167a481` | 2026-04-29 | fix: manually impl Clone for TableDefinition to handle Mutex field | present | DuckDB |
| `ba40254` | 2026-04-29 | fix(duckdb): make ignored_index_prefixes mutable after construction | present | DuckDB |
| `b9da221` | 2026-04-29 | fix(duckdb): add ignored_index_prefixes to TableDefinition for drift check | present | DuckDB |
| `cdc5b25` | 2026-04-29 | fix(duckdb): exclude Spice-managed HNSW indexes from index drift check | present | DuckDB |
| `62152be` | 2026-04-28 | feat(postgres): support inline PEM sslrootcert (#634) | present | PostgreSQL |
| `faaaf61` | 2026-04-28 | feat(mysql): add MysqlZeroDateBehavior + nullability widening for date types (#633) | present | MySQL |
| `d7fae5f` | 2026-04-27 | Revert "fix: reorder MySQL result columns to match projected schema (#568)" (#632) | present | MySQL |
| `5af02d3` | 2026-04-24 | Properly handle DML (#629) | present | Shared SQL |
| `0d137fb` | 2026-04-16 | Revert SortOrderPushdownResult::Inexact change | present | Shared SQL |
| `9b285c3` | 2026-04-16 | Fixes for sort/limit pushdown + mongo timestamp (#619) | upstreamed | upstream 285b317; this line keeps its own later form |
| `246441e` | 2026-04-17 | Bump datafusion-federation to 42245bdd58ee3d7da8276e83d85fb1c52aec916e (#618) | superseded | a later pin on this line replaces it |
| `ca2771f` | 2026-04-16 | clippy | present | Shared SQL |
| `fe07493` | 2026-04-16 | fix for clickhouse | present | Shared SQL |
| `f01b47d` | 2026-04-16 | clippy | present | Shared SQL |
| `1871dfd` | 2026-04-16 | fix test | present | Shared SQL |
| `ddf69d5` | 2026-04-16 | 'char::default()'  is a bad identifier | present | Shared SQL |
| `fe0336a` | 2026-04-16 | Bump datafusion-federation to f7fd1d68 | superseded | a later pin on this line replaces it |
| `4e8b2b0` | 2026-04-15 | Add comprehensive pushdown support for all SQL providers (#615) | upstreamed | upstream 30d973a; this line keeps its own later form |
| `4a8f0d2` | 2026-04-15 | Bump odbc-api from 19.1.0 to 24.1.1 (#611) | upstreamed | upstream cb25620; this line keeps its own later form |
| `dac278b` | 2026-04-15 | ci: cache Docker images and switch MySQL to Docker Hub | upstreamed | upstream 0642723; this line keeps its own later form |
| `9be1867` | 2026-04-15 | Add comprehensive MongoDB pushdown support and Arrow type coverage (#613) | upstreamed | upstream 4143196; this line keeps its own later form |
| `6bfccf8` | 2026-04-15 | updates from datafusion-federation | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `aee1967` | 2026-04-13 | MongoDB: upgrade crate, add SRV support, re-enable Python bindings (#602) | present | Already in the upstream base, or taken from upstream after it |
| `64da4a7` | 2026-04-09 | Upgrade DataFusion to v52.5 and datafusion-federation to spiceai-52.5 | superseded | a later pin on this line replaces it |
| `408e2c5` | 2026-04-02 | fix(try_cast_to): report error on overflow instead of silent NULL (#592) | present | Reverted or replaced later on this line, or taken from datafusion-federation by its pin |
| `a4935f2` | 2026-03-30 | Fix | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `ad7acd6` | 2026-03-30 | Update Cargo.lock | superseded | a later pin on this line replaces it |
| `559a49b` | 2026-03-27 | Upgrade datafusion-federation | superseded | a later pin on this line replaces it |
| `fe0b78f` | 2026-03-27 | fix(PostgreSQL): fix schema discovery for PostgreSQL partitioned tables (#587) | present | PostgreSQL |
| `bc6ed69` | 2026-03-26 | Fix test | present | Shared SQL |
| `ee6d387` | 2026-03-26 | Fix | present | Shared SQL |
| `b94f261` | 2026-03-26 | Fix | present | Shared SQL |
| `d2968ed` | 2026-03-26 | Add federation support for ADBC connector (#584) | present | ADBC |
| `8a3e91c` | 2026-03-26 | Update Rust toolchain version to 1.91.1 (#585) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `28475e5` | 2026-03-25 | Fix | present | Shared SQL |
| `7c22581` | 2026-03-25 | Refactor to use Update/Deletion Sink | present | Shared SQL |
| `5f5449f` | 2026-03-25 | Fix | present | Shared SQL |
| `aab9f91` | 2026-03-25 | Fix | present | Tests, CI, lint, formatting and layout |
| `410a62d` | 2026-03-25 | Native DF DML | present | Shared SQL |
| `6229783` | 2026-03-20 | Improve filter pushdown for SQL engine tables | present | Shared SQL |
| `de767a2` | 2026-03-17 | Properly propagate BigQuery dialect | present | ADBC |
| `9748420` | 2026-03-16 | Update SQLExecutor::execute to match new datafusion-federation trait signature | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `4aa8dc9` | 2026-03-16 | Update datafusion-federation to latest spiceai-52 | superseded | a later pin on this line replaces it |
| `ec51984` | 2026-03-13 | fix: remove unused XidFromSql struct and fix formatting | present | Tests, CI, lint, formatting and layout |
| `c724667` | 2026-03-12 | Upgrade DataFusion and Arrow dependencies to version 52.3.0 and 57.1.0 (#565) | present | ClickHouse and Python |
| `cc38905` | 2026-03-02 | fix: Restore Redshift schema inference support lost in DF52 upgrade | present | PostgreSQL |
| `759b567` | 2026-02-12 | chore: bump DataFusion and deps from v51 to v52 | superseded | a later pin on this line replaces it |
| `330a4d7` | 2026-02-04 | Properly handle tables/views in `insert_append` (#544) | present | DuckDB |
| `801510b` | 2026-02-02 | feat: Update DuckDB to 1.4.4 (#540) (#541) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `df93942` | 2026-02-02 | feat: Update DuckDB to 1.4.4 (#540) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `8cff524` | 2026-01-19 | fix DuckDB to use quoted version | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `25887f8` | 2026-01-19 | Upgrade to DuckDB v1.4.3 with fixed extensions | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `5d8b2b9` | 2026-01-19 | Upgrade to DuckDB v1.4.3 (#530) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `f8b5137` | 2026-01-19 | use DuckDB commit from 1.4.2 with Arrow 57 upgrade | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `8c6224f` | 2026-01-13 | Lockfile updates | superseded | a later pin on this line replaces it |
| `586d305` | 2026-01-12 | Updates | present | Tests, CI, lint, formatting and layout |
| `90dc6e4` | 2026-01-12 | Update tests and snapshots | present | Tests, CI, lint, formatting and layout |
| `e0d51f8` | 2026-01-12 | Formatting | present | Tests, CI, lint, formatting and layout |
| `c4d7a72` | 2026-01-10 | feat: Add spice-specific APIs for DF51 upgrade | present | DuckDB |
| `7735a6c` | 2026-01-09 | Port spiceai features (WriteCompletionHandler, ViewCreator, etc.) to spiceai-51 branch | present | DuckDB |
| `69eb05e` | 2026-01-09 | Add UpsertOptions struct for cayenne compatibility | present | Shared SQL |
| `44dba2c` | 2026-01-09 | Use manual Clone impl for SqlExec and DuckSqlExec to not require T: Clone, P: Clone | present | Shared SQL |
| `eb54de9` | 2026-01-09 | Use full duckdb-rs revision to match Spice workspace | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `4b83af8` | 2026-01-09 | Restore expr module with to_sql and Engine from spiceai branch | present | Shared SQL |
| `eb4d166` | 2026-01-09 | Make expr module public and add supported_functions from spiceai branch | present | Shared SQL |
| `425e4ad` | 2026-01-09 | Update duckdb-rs to spiceai-57 with register_arrow_scan_view | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `42b1ee6` | 2026-01-09 | Update duckdb to spiceai-57 git fork for arrow 57 | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `0908ef9` | 2026-01-09 | Fix AstAnalyzer API for MySQL and SQLite federation | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `edf2352` | 2026-01-09 | Update to use datafusion-federation spiceai-51 with AstAnalyzerRule API | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `5f08643` | 2026-01-08 | Add SpiceAI DuckSqlExec extensions (indexes, optimized_sql, with_optimized_sql) | present | DuckDB |
| `a88dd15` | 2026-01-08 | Make sql_table module public | present | DuckDB |
| `e0e0b50` | 2026-01-08 | Add MongoDB support to v0.9.2 (DF51) | present | Already in the upstream base, or taken from upstream after it |
| `c9363be` | 2025-12-18 | Fix SQLite Decimal and Date32/64 insertion/retrieval (#517) | present | SQLite |
| `4a9f784` | 2025-12-05 | update equivalence properties when rewriting schema (#507) | present | DuckDB |
| `8b2d747` | 2025-12-05 | fix: make DuckDB attachments logic more robust (#509) | present | DuckDB |
| `373b121` | 2025-12-05 | Fix SQLite insertion of String Lists to be proper JSON arrays (#510) | present | Reverted or replaced later on this line, or taken from datafusion-federation by its pin |
| `df8eeb1` | 2025-11-28 | Properly handle decoding decimals from SQLite using the decimal extension (#504) | present | SQLite |
| `f03cf45` | 2025-11-25 | Add missing timestamp and rust_decimal (#503) | present | SQLite |
| `b9e3c14` | 2025-11-25 | Add roundtrip test and fix Decimal support | present | SQLite |
| `2ce74fc` | 2025-11-24 | Use workspace versions | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `d17957b` | 2025-11-24 | Add back bundled-decimal | present | SQLite |
| `ec6121d` | 2025-11-23 | Upgrade rusqlite to v0.37 & tokio-rusqlite to v0.7 (#495) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `604f28f` | 2025-11-23 | Updates | present | ClickHouse and Python |
| `cc8bb3a` | 2025-11-23 | Fix tests | present | Tests, CI, lint, formatting and layout |
| `4bd5255` | 2025-11-23 | Fix lint | present | Tests, CI, lint, formatting and layout |
| `02913e8` | 2025-11-23 | Fix | present | SQLite |
| `f14bd11` | 2025-11-23 | Fix | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `cc2c9fc` | 2025-11-22 | Fix build | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `d191d66` | 2025-11-22 | Fixes | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `9fa10f2` | 2025-11-21 | Migrate trust_dns_resolver to hickory_resolver (#494) | present | Already in the upstream base, or taken from upstream after it |
| `4532e89` | 2025-11-19 | [DuckSqlExec]: Allow optimized_sql to override schema (#493) | present | DuckDB |
| `ec122b0` | 2025-11-17 | Replace warn with debug trace for unexpected attachment configuration (#492) | present | DuckDB |
| `0968284` | 2025-11-17 | Readd federation and recursively check children of `Expr` for `FunctionSupport` (#491) | present | Shared SQL |
| `4818276` | 2025-11-17 | Fix the nullability inference for fields in the PostgreSQL and MySQL providers (#490) | present | Shared SQL |
| `55a58cc` | 2025-11-14 | Fix tests and lint | present | Tests, CI, lint, formatting and layout |
| `b9eb6d1` | 2025-11-11 | DuckDBTableFactory::with_indexes (#489) | present | DuckDB |
| `6686e84` | 2025-11-11 | #487 + lint (#488) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `3e4ffad` | 2025-11-08 | [SpiceAI] Enable function federation support in SQL tables (#484) | present | Shared SQL |
| `7aa0539` | 2025-11-07 | [spiceai] Expose `DuckSqlExec` (#485) | present | DuckDB |
| `7d4fa6d` | 2025-10-29 | fix: Upgrade to Datafusion v50 (#480) | present | SQLite |
| `83696e0` | 2025-10-27 | DuckDB: add support for `recompute_statistics_on_write` param (#475) | present | DuckDB |
| `8a1e010` | 2025-10-26 | DuckDB: include ANALYZE statement after write to update query optimizer statistics (#474) | present | DuckDB |
| `8af9446` | 2025-10-26 | Make DuckDB Connection pool size configurable via `connection_pool_size` param (#473) | present | DuckDB |
| `9f00304` | 2025-10-24 | DuckDB pre-commit hook (#471) | present | DuckDB |
| `50e8a47` | 2025-10-20 | Add license to core/Cargo.toml (#472) | present | Tests, CI, lint, formatting and layout |
| `0939c87` | 2025-10-20 | Support predefined schemas for DuckDBTableFactory and make DuckDB TableManager public (#455) | present | DuckDB |
| `3fa4769` | 2025-10-20 | Fix filter, projections, and limit | present | Shared SQL |
| `6c08f16` | 2025-10-19 | Bump astral-sh/setup-uv from 5 to 7 (#461) | present | Tests, CI, lint, formatting and layout |
| `c9ebd28` | 2025-10-19 | Fix MongoDB | present | Already in the upstream base, or taken from upstream after it |
| `97b38f9` | 2025-10-19 | Formatting | present | SQLite |
| `4175967` | 2025-10-19 | Use core directory to help with future main merges (#457) | present | Tests, CI, lint, formatting and layout |
| `8ab7fc6` | 2025-10-09 | feat: [sqlite] Batch insert using prepared statements (#452) | present | SQLite |
| `e751fb3` | 2025-10-02 | Add `connection_pool_min_idle` to PostgreSQL (#451) | present | PostgreSQL |
| `500f623` | 2025-10-02 | Use non-blocking connection check for verify_ns_lookup_and_tcp_connect (#450) | present | Shared SQL |
| `4cf111b` | 2025-09-22 | Add Postgres "Name" type support (#441) | present | PostgreSQL |
| `d8c104e` | 2025-09-22 | Improve the read performance of Postgres' Decimals (#443) | present | Already in the upstream base, or taken from upstream after it |
| `4955a32` | 2025-09-22 | Check in Cargo.lock (#442) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `fd797a4` | 2025-09-22 | Update DF in `spiceai` branch (#440) | superseded | a later pin on this line replaces it |
| `418a42a` | 2025-09-20 | Use DuckDBDialect (#439) | present | DuckDB |
| `3437d01` | 2025-09-12 | Upgrade `spiceai` branch to Datafusion 49 (#435) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `a3aafc7` | 2025-09-08 | Rename MongoDB params for consistency (#434) | present | Already in the upstream base, or taken from upstream after it |
| `3c139e8` | 2025-08-29 | Use dialect-specific quote style for projection in 'SqlExec' (#431) | present | Already in the upstream base, or taken from upstream after it |
| `fa78877` | 2025-08-28 | Sort MongoDB fields for consistent schema (#432) | present | Already in the upstream base, or taken from upstream after it |
| `b7b77e7` | 2025-08-25 | Update DF, federation, and arrow (#424) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `aff86e7` | 2025-08-25 | Add controls for upsert behavior to modify batches to remove duplicates and/or pick the latest row on constraint violations that occur within a batch (#423) | present | Shared SQL |
| `f290514` | 2025-08-19 | Revert "Update to DF 48 (#410)" (#421) | present | Reverted or replaced later on this line, or taken from datafusion-federation by its pin |
| `c253333` | 2025-08-19 | fix: Passthrough constaints from TableProviderFactory (#420) | present | Shared SQL |
| `de6c050` | 2025-08-15 | Update to DF 48 (#410) | present | Reverted or replaced later on this line, or taken from datafusion-federation by its pin |
| `d2f7815` | 2025-08-14 | Several improvements for MongoDB (#416) | present | Already in the upstream base, or taken from upstream after it |
| `2e0bdfd` | 2025-07-31 | Support Redshift schema inference (#409) | present | PostgreSQL |
| `a27df49` | 2025-07-24 | Add readonly table provider for MongoDB (#386) | present | Already in the upstream base, or taken from upstream after it |
| `d06df49` | 2025-07-24 | Split CI tests for each feature separately [spiceai branch] (#404) | present | Tests, CI, lint, formatting and layout |
| `347a765` | 2025-07-21 | update spiceai-1.3.2 (#400) | superseded | a later pin on this line replaces it |
| `7334e39` | 2025-07-22 | Use DuckDB with fixed index scan (#399) | present | DuckDB |
| `2f3389a` | 2025-07-15 | Upgrade DuckDB to 1.3.2 (#391) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `c2307be` | 2025-07-14 | Re-order the columns in the auto-created DuckDB view to have the indexed column first (#390) | present | DuckDB |
| `0af0b11` | 2025-07-11 | Enable session time zone override for MySQL (#387) | present | MySQL |
| `d2cfe46` | 2025-06-02 | Allow custom DuckDB settings to be defined by library users (#362) | present | Already in the upstream base, or taken from upstream after it |
| `d53510e` | 2025-05-30 | Upgrade to datafusion-federation 0.4.2 (#360) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `11ab0db` | 2025-05-27 | Upgrade to DataFusion 47 and Arrow 55 (#355) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `dddeb8c` | 2025-05-16 | Upgrade to DataFusion 46 (#346) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `fc6e1a5` | 2025-05-15 | Make DuckDB database attachments logic more robust (#344) | present | Already in the upstream base, or taken from upstream after it |
| `ab8b8d6` | 2025-05-14 | Relax chrono version (#343) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
| `c371d52` | 2025-05-12 | Don't display bb8 Postgres pool errors by default (#336) | present | Already in the upstream base, or taken from upstream after it |
| `d855e2b` | 2025-05-12 | MySQL: Set the `character_set_results`/`character_set_client`/`character_set_connection` session variables on connection setup (#334) | present | Already in the upstream base, or taken from upstream after it |
| `c8b6ea3` | 2025-05-11 | Add application_name parameter to postgres options (#335) | present | Already in the upstream base, or taken from upstream after it |
| `15d2c7c` | 2025-05-09 | fix: Add option for SQLite for perform decimal_cmp instead of BETWEEN (#333) | present | SQLite |
| `1713e9a` | 2025-04-20 | DuckDB: don't use ArrowVTab while creating the table (more types support) (#319) | present | Already in the upstream base, or taken from upstream after it |
| `b53cfc3` | 2025-04-19 | Postgres: Make json/jsonb schema type and data type consistent (Utf8) (#317) | present | Already in the upstream base, or taken from upstream after it |
| `f60653b` | 2025-04-10 | Upgrade DF to 45 and Arrow to 54 (#310) | present | Moves to a new DataFusion, Arrow, ADBC, DuckDB or SQLite version, dependency pins and lockfiles |
