# Spice patches

What this fork carries on top of
[datafusion-contrib/datafusion-table-providers](https://github.com/datafusion-contrib/datafusion-table-providers),
from the merge base `20b4ae44` to `79416d03`, the commit `spiceai-56` was cut from.

| Status | Commits | Meaning |
|---|---|---|
| present | 303 | The change is in this line. |
| upstreamed | 6 | Upstream has the change too. |
| superseded | 26 | A dependency pin or lockfile that a later pin replaces. |
| dropped | 1 | Removed on this line, with the reason beside it. |

## Why this line does not merge upstream

From 0.16.0, upstream is one crate for each backend, and its `datafusion-table-providers` crate
has no `federation` or `*-federation` feature. Spice builds with `adbc-federation`,
`mysql-federation` and `postgres-federation`. So this line moves to DataFusion 56 and Arrow 60 by
itself, and takes the API changes from upstream's own move
([#773](https://github.com/datafusion-contrib/datafusion-table-providers/pull/773)).

## Added for DataFusion 56

| Change | What breaks without it | Test |
|---|---|---|
| `x AT TIME ZONE 'zone'`, which DataFusion plans as `timezone(zone, x)`, is sent to PostgreSQL as an offset lookup, or stays local | PostgreSQL applies its own time zone release, or the query stays local | `zoned_timestamps_match_datafusion`, `at_time_zone_is_sent_as_the_local_time` |
| The PostgreSQL writer passes on which filters a scan takes | An `UPDATE` or `DELETE` that repeats an expression fails with `column "__common_expr_1" does not exist` | `an_update_or_delete_in_a_named_zone_changes_the_rows_postgres_names` |
| `ASOF JOIN` and `MATERIALIZED` CTEs run in DataFusion | The query fails: no engine here reads the SQL | `an_asof_join_runs_in_datafusion`, `a_materialized_cte_runs_in_datafusion` |
| A local time stays local where PostgreSQL would read it another way: as text, in seconds, next to an instant, or next to a part of a microsecond | A scan returns other rows, and a `DELETE` removes them | `at_time_zone_is_sent_as_the_local_time`, `the_text_of_a_local_time_is_refused` |
| `AT TIME ZONE` runs in DataFusion for every engine but PostgreSQL | The query fails: `no such function: timezone` on SQLite | `at_time_zone_runs_in_datafusion` |
| An offset is found in text for a date with spaces around it, which Arrow 60 trims | The offset is ignored, and the filter names another day | the `timestamp_text` tests |

The `duckdb` features do not build on this line: `duckdb-rs` has no Arrow 60 release line.

## Every commit

| Commit | Date | Change | Status | Note |
|---|---|---|---|---|
| `79416d0` | 2026-12-20 | fix(adbc): run PostgreSQL sessions in UTC and send zoned times by the zone rule (#148) | present |  |
| `42d6203` | 2026-12-20 | ci: pin every action to a full commit SHA (#149) | present |  |
| `26bd0f9` | 2026-12-18 | fix(postgres): time zones in UPDATE and DELETE filters, text only PostgreSQL reads as a time, and hours without an offset lookup (#147) | present |  |
| `eb278af` | 2026-12-17 | fix(adbc): read the schema of a SELECT without the CTE wrapper (#146) | present |  |
| `5010428` | 2026-12-17 | fix(postgres): answer zoned timestamps and offset text as DataFusion does (#145) | present |  |
| `709a3b0` | 2026-12-17 | fix(postgres): wait for a connection when the server is only out of slots (#144) | present |  |
| `d9f3e75` | 2026-12-15 | fix(postgres): pin session TimeZone to UTC on every pooled connection (#139) | present |  |
| `d16fabe` | 2026-12-15 | fix(postgres): fail every pool checkout as soon as its connection attempt fails, with no retry backoff (#140) | present |  |
| `d16a4c8` | 2026-11-30 | chore(deps): pin datafusion-federation with the sort pushdown and DISTINCT ON fixes (#133) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `104d328` | 2026-11-30 | fix: keep a filter the pushdown check refuses out of the scan SQL (#132) | present |  |
| `b0464de` | 2026-11-23 | fix(postgres): write a sub-microsecond timestamp bound and SET value instead of refusing them (#128) | present |  |
| `68b91c9` | 2026-11-23 | fix(sql): add pushed-down filters, sorts and limits outside literals and quoted names (#127) | present |  |
| `314a8e0` | 2026-11-20 | fix(mysql): send double quotes in SQL to MySQL unchanged (#126) | present |  |
| `98d3ef3` | 2026-11-16 | fix(postgres): write UPDATE and DELETE timestamp and date literals exactly as PostgreSQL reads them (#123) | present |  |
| `daa91fe` | 2026-11-13 | build(adbc): require ADBC 0.25 and cancel through the statement's cancel handle | present |  |
| `9d30d58` | 2026-11-09 | build: pin datafusion-federation at c5f1094 for the grouping-set unproject fix (#120) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `60bc359` | 2026-11-09 | fix(sqlite): run a plan with an UNNEST in DataFusion rather than in SQLite (#105) | present |  |
| `d323656` | 2026-10-29 | feat(mysql): report each new connection from mysql_async's after_connect, and reuse the test connection (#113) | present |  |
| `88a4049` | 2026-10-29 | fix(duckdb): quote primary key columns in CREATE TABLE (#103) | present |  |
| `0894768` | 2026-10-29 | feat(mysql): report the server each pooled connection reached (#108) | present |  |
| `a48894d` | 2026-10-29 | feat(mysql): let the caller set pool options on both connection paths (#107) | present |  |
| `bd6e935` | 2026-10-27 | Update federation for DISTINCT ON schema and filter correctness (#106) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `20e64bb` | 2026-10-27 | Preserve result-column nullability and local execution boundaries (#102) | present |  |
| `40773b1` | 2026-10-27 | Resolve scan filter capabilities against the full source schema (#101) | present |  |
| `4a29207` | 2026-10-26 | build: pin duckdb-rs at the merged spiceai-1.4.4 commit | present |  |
| `937f2db` | 2026-10-26 | Bump duckdb-rs for the Brotli decoder fix (CVE-2026-111497) | present |  |
| `6b4861a` | 2026-10-18 | fix(duckdb): compare a naive µs/ns timestamp with a literal at full precision, not the millisecond (refs spiceai/spiceai#13146) (#93) | present |  |
| `d9ad89e` | 2026-10-09 | fix(sqlite): store every nested column as the JSON text Arrow encodes, and accept a list of any item type | present |  |
| `87c2cba` | 2026-10-18 | fix(duckdb): an upsert keeps the last copy of a key a write repeats (#89) | present |  |
| `f103fe8` | 2026-10-18 | fix(sqlite): shift a timestamp by an interval through datetime(), choosing date() by the operand's type (#88) | present |  |
| `39c9f36` | 2026-10-08 | fix(sqlite): return the error SQLite raises mid-query instead of ending the rows early | present |  |
| `c5bcad1` | 2026-10-18 | perf(mysql): move values out of rows when converting to Arrow (#94) | present |  |
| `54d9010` | 2026-10-15 | build: pin datafusion-federation at spiceai/datafusion-federation#94 (#92) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `201f519` | 2026-10-12 | feat(federation): let a SqlTable's federated scan take a sort (#91) | present |  |
| `ef2e590` | 2026-10-08 | build: pin datafusion-federation at spiceai/datafusion-federation#90 (#85) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `b4a8635` | 2026-10-07 | build: pin datafusion-federation at the empty-projection placeholder fix (#86) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `1c5b915` | 2026-10-06 | build: pin duckdb-rs at the spiceai-1.4.4 merge and move to Rust 1.98.1 (#83) | present |  |
| `465926a` | 2026-10-01 | Pin arrow-rs and DataFusion at their landed spiceai merges (#82) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `4f91963` | 2026-10-01 | fix(python): align the datafusion dependency with the DataFusion 55 upgrade (#81) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `fdbfe7b` | 2026-09-30 | build: pin DataFusion at d98ae645 and datafusion-federation at 9ca84a39 | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `c7dd057` | 2026-09-30 | build: run the tests against the Spice ADBC fork | dropped | crates.io ADBC 0.25 accepts Arrow 60, which the fork existed to allow |
| `a31579f` | 2026-09-30 | build: run the tests against the Spice DataFusion fork | superseded | the pin moves with the DataFusion fork line |
| `a449f20` | 2026-09-30 | build: resolve r2d2_adbc against adbc_core 0.24 | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `4b3c0fa` | 2026-09-29 | build: regenerate Cargo.lock against the pushed fork revisions | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `7d00d73` | 2026-09-29 | build: pin arrow-rs at db730b42 (spiceai-59-patches, adds FlightSqlServiceClient::do_get_flight_data) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `e201b9b` | 2026-09-29 | chore: fix clippy lints in tests | present |  |
| `7479044` | 2026-09-29 | test(sqlite): keep a function the FunctionSupport refuses out of the SQL sent to SQLite | present |  |
| `1eac806` | 2026-09-29 | refactor: migrate to the DataFusion 55 APIs | present |  |
| `6524ca1` | 2026-09-29 | build: move to DataFusion 55 and arrow 59 | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `10b7fe7` | 2026-09-26 | fix(mongodb): push down only filters MongoDB evaluates as SQL does, and stop claiming a sort order (#77) | present |  |
| `14fdd18` | 2026-09-20 | fix(postgres): read a NUMERIC result column into the type the plan expects (refs spiceai/spiceai#13785) (#74) | present |  |
| `b10ae96` | 2026-09-19 | chore(deps): bump spiceai/duckdb-rs to 76655d2f (#76) | present |  |
| `461e5f8` | 2026-09-15 | feat(federation): support expression-aware pushdown policies (#75) | present |  |
| `96c361a` | 2026-09-08 | fix(postgres): preserve timestamp fractions in InsertBuilder (#73) | present |  |
| `ae32853` | 2026-09-07 | fix(deps): carry complete recursive CTE federation (#72) | present |  |
| `a3b8dbd` | 2026-09-06 | fix(sql): preserve recursive queries and function argument schemas (#71) | present |  |
| `ea4fff5` | 2026-09-04 | feat(federation): let a backend refuse an aggregate call by its shape (#70) | present |  |
| `7752b0e` | 2026-09-04 | fix(duckdb): pass table indexes into DuckSqlExec (#69) | present |  |
| `1512f78` | 2026-09-02 | chore(deps): move the datafusion-federation pin (#67) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `1744622` | 2026-09-02 | fix(adbc): cancel an abandoned query and give its pooled connection back (#65) | present |  |
| `4a0c194` | 2026-09-01 | feat(adbc): carry provider-scoped federation optimizer rules (#64) | present |  |
| `d03c86c` | 2026-08-31 | fix(sql): render a date literal in the unit and the width the type calls for (fixes spiceai/spiceai#13476) (#60) | present |  |
| `caf9b7d` | 2026-08-30 | Repoint duckdb-rs pin at the fixed duckdb-sources commit | present |  |
| `b20bad9` | 2026-08-29 | Re-record the EXPLAIN ANALYZE snapshots for DuckDB 1.4.4 | present |  |
| `eda1411` | 2026-08-29 | Update duckdb-rs to e55a90a | present |  |
| `0f3e1d0` | 2026-08-29 | Run the DuckDB integration tests in release in CI | present |  |
| `a0a59b4` | 2026-08-29 | Trim the soak's comments to what the code cannot say | present |  |
| `4825c37` | 2026-08-29 | Update test | present |  |
| `8702bba` | 2026-08-28 | Enable the soak in release, skip it in debug | present |  |
| `f91741e` | 2026-08-28 | Make the engine's Out of Memory Error the primary failure | present |  |
| `d4b8b73` | 2026-08-28 | Default to the calibrated workload, and gate the soak | present |  |
| `459f4ae` | 2026-08-28 | Model concurrent query load instead of a second table | present |  |
| `e2c036f` | 2026-08-28 | Let a high cadence actually disable an arm | present |  |
| `d460470` | 2026-08-28 | Report DuckDB's own memory accounting per cycle | present |  |
| `c03a7a3` | 2026-08-28 | Add a memory-stability stress test for upsert + retention + view refresh | present |  |
| `3d3d77f` | 2026-08-28 | Point duckdb at the DuckDB 1.4.4 build | present |  |
| `f4d0ec8` | 2026-08-26 | Pass the query schema to Statement::stream_arrow | present |  |
| `0d24a54` | 2026-08-28 | feat(federation): let a backend refuse a call shape its dialect cannot translate (#61) | present |  |
| `896356c` | 2026-08-25 | fix(duckdb): eliminate query failures during DuckDB file swaps #58 | present |  |
| `7a0b899` | 2026-08-25 | style: apply rustfmt to arrow_sql_gen::postgres | present |  |
| `5066ca1` | 2026-08-24 | refactor(duckdb): let the timestamp arm name its unit, not a scale factor | present |  |
| `150f699` | 2026-08-24 | fix(duckdb): decline the two microsecond counts DuckDB reserves as infinity | present |  |
| `67fd601` | 2026-08-24 | test(duckdb): pin the timestamp literal to the microsecond it names | present |  |
| `e2460dd` | 2026-08-24 | fix(duckdb): render a timestamp literal through microseconds, not a double | present |  |
| `767551b` | 2026-08-24 | style: apply cargo fmt to arrow_sql_gen::postgres | present |  |
| `d9da7cd` | 2026-08-24 | fix(duckdb): normalize a timestamp operand only when its type needs it (fixes spiceai/spiceai#12574) (#50) | present |  |
| `062a3d2` | 2026-08-22 | test(duckdb): add concurrent regression for the file-swap attach race | present |  |
| `eeb4ef3` | 2026-08-22 | fix(duckdb): re-attach cross-database files after a file swap | present |  |
| `5fd82a5` | 2026-08-21 | fix(postgres): round a NUMERIC value to the column's scale instead of refusing it | present |  |
| `f2dad23` | 2026-08-21 | fix(postgres): give an undeclared NUMERIC a fixed scale, not the first row's (#53) | present |  |
| `1191861` | 2026-08-20 | fix: require OnConflict::Upsert specifically for InsertOp::Replace | present |  |
| `e2daa43` | 2026-08-20 | feat: make InsertOp::Replace require an on_conflict target | present |  |
| `59539bd` | 2026-08-10 | feat(postgres): resolve the named relations, not the namespace | present |  |
| `efb4393` | 2026-08-10 | fix(sql): name the DML table by its quoted, qualified reference (fixes spiceai/spiceai#12579, spiceai/spiceai#12669) (#44) | present |  |
| `fd6df64` | 2026-08-10 | fix(duckdb): decide the timestamp operand by Expr shape, and keep nested grouping (#37) | present |  |
| `bd929d8` | 2026-08-10 | fix(sql): escape identifiers and literals in the DDL, insert and catalog-lookup statements (fixes spiceai/spiceai#12670) (#45) | present |  |
| `fafe7a0` | 2026-08-10 | feat(postgres): build a table provider from an already-resolved schema | present |  |
| `e408d07` | 2026-08-10 | feat(postgres): keep get_variant for existing callers | present |  |
| `a309a54` | 2026-08-09 | fix(postgres): resolve the version function from pg_catalog, not the search path | present |  |
| `7b9db5d` | 2026-08-09 | test(postgres): detect a non-default variant, so its propagation is observable | present |  |
| `d810d28` | 2026-08-09 | chore: drop the tokio sync feature the removed OnceCell needed | present |  |
| `c91e6fb` | 2026-08-09 | refactor(postgres): detect the server variant when the pool is built | present |  |
| `3a4de41` | 2026-08-09 | test(postgres): show that concurrent cold callers share one version() query | present |  |
| `1a9b266` | 2026-08-09 | test(postgres): compare the two schema paths under every unsupported_type_action | present |  |
| `ea5e675` | 2026-08-09 | fix(postgres): share one variant lookup between concurrent callers, and test the pool wiring itself | present |  |
| `0c4cbbd` | 2026-08-09 | perf(postgres): resolve a whole schema's columns in one query | present |  |
| `5d3afab` | 2026-08-08 | perf(postgres): detect the server variant once per pool, not once per table | present |  |
| `c79b4bc` | 2026-08-06 | refactor(duckdb): share the other-schema decoy fixture between its two tests | present |  |
| `034ae81` | 2026-08-06 | test(duckdb): stage the create-statement decoy in another schema of the same database | present |  |
| `a2ea7a7` | 2026-08-06 | test(duckdb): read the create statement back from a session on an attached catalog | present |  |
| `4182053` | 2026-08-06 | fix(duckdb): scope the catalog lookups to the database a bare name resolves in | present |  |
| `34f6b2f` | 2026-08-06 | refactor(sqlite): name the table-as-a-string-literal rendering the catalog lookups share | present |  |
| `8c61ae3` | 2026-08-06 | test(duckdb): drive the constraints fallback, not the pragma, in the tests written for it | present |  |
| `323b55d` | 2026-08-06 | perf(duckdb): keep the constant-time primary-key lookup for names the pragma can address | present |  |
| `8a7dd9b` | 2026-08-06 | test(duckdb): build the primary-key fixture by hand, so it carries non-PK constraints | present |  |
| `406a705` | 2026-08-06 | fix(sql): look a table up by name without re-parsing it as an identifier | present |  |
| `6181aaf` | 2026-08-06 | refactor: add RelationName::as_str and point the pragma limitation at its issue | present |  |
| `ef23f02` | 2026-08-06 | fix(sql): escape the table name in the Postgres, MySQL and DuckDB catalog probes | present |  |
| `d13acce` | 2026-08-06 | fix(sql): escape identifiers in the DDL, insert and catalog-lookup statements | present |  |
| `8deb069` | 2026-08-06 | fix(sql): render a qualified column as the column it names, not as one flat identifier (#40) | present |  |
| `8367fc6` | 2026-08-06 | fix(sql): let a provider keep a sort out of the SQL it cannot order (#43) | present |  |
| `9ad6168` | 2026-08-05 | fix(python): align the datafusion dependency with the DataFusion 54 upgrade | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `8cd9b11` | 2026-08-05 | fix(postgres): resolve foreign table schemas from the catalog, not a data query | present |  |
| `519c7c2` | 2026-08-05 | fix(tests): repair the integration suite against bollard 0.20 and guard it in CI | present |  |
| `99e33a1` | 2026-08-05 | fix(duckdb): only normalize timestamps in comparisons, not connectives (#36) | present |  |
| `98238d5` | 2026-07-28 | Update duckdb to spiceai-1.5.5 (DuckDB v1.5.5) (#35) | present |  |
| `517dc54` | 2026-07-28 | fix(duckdb): don't let a file swap clobber an out-of-band replacement, and re-resolve replaced attachments | present |  |
| `db41382` | 2026-07-28 | review: doc stall bound, invalid-value message, WAL cleanup in test | present |  |
| `a2749cc` | 2026-07-28 | review: log escalation reason as a separate debug trace | present |  |
| `08d5aef` | 2026-07-28 | review: log the CHECKPOINT error that triggered FORCE CHECKPOINT escalation | present |  |
| `72d5c6a` | 2026-07-28 | test(duckdb): tighten growth bound to 16MB | present |  |
| `5d04d71` | 2026-07-28 | feat(duckdb): optional checkpoint after overwrite to bound database file growth | present |  |
| `e56eed6` | 2026-07-28 | feat(duckdb): swap-based overwrite for file-backed instances | present |  |
| `3b1f364` | 2026-07-17 | linting | present |  |
| `430b46c` | 2026-07-17 | fix(sqlite): decode integral REAL values into integer columns | present |  |
| `12321c0` | 2026-07-07 | fix(mysql): return graceful error for unsupported column types instead of panicking (#29) | present |  |
| `451a637` | 2026-07-06 | fix(MySQL): handle unsigned integer types (#601) (#30) | present |  |
| `cfd0269` | 2026-07-05 | fix: Deny filter pushdown of unsupported functions | present |  |
| `cc5fd4d` | 2026-07-04 | fix(sqlite): evaluate BETWEEN bound arithmetic with decimal_add/decimal_sub, not REAL + and - | present |  |
| `3ff7d0c` | 2026-07-02 | Generic JSON Nesting (#25) | present |  |
| `6381067` | 2026-07-02 | fix: Clone DbError inner | present |  |
| `cf87f90` | 2026-07-02 | fix: Remove maybe_source_err generic | present |  |
| `b14722c` | 2026-07-02 | fix: Read Postgres DB source error when available | present |  |
| `b746ab9` | 2026-06-29 | review: Address comments: | present |  |
| `106e39e` | 2026-06-29 | chore: fmt | present |  |
| `e16b98e` | 2026-06-29 | fix: Support redshift table columns with huge data type definitions | present |  |
| `cce3ac2` | 2026-06-24 | review: Address comment | present |  |
| `a529a65` | 2026-06-24 | fix: Ensure FunctionSupport is pushed down to SqlTable | present |  |
| `2229003` | 2026-06-24 | fix: offload blocking DB driver calls off the async runtime (#22) | present |  |
| `93ae6f0` | 2026-06-24 | review: Address comments | present |  |
| `2d0b4cc` | 2026-06-24 | fix: Support reading arrays of structs in native postgres | present |  |
| `a62a11a` | 2026-06-24 | fix: Properly parse SUPER types over pgwire | present |  |
| `d723341` | 2026-06-24 | fix: Support more complex hive types | present |  |
| `80ad24d` | 2026-06-22 | chore: Update error message | present |  |
| `5e5edf5` | 2026-06-22 | fix: Update Redshift inference queries to use svv_all_* views | present |  |
| `17ef6ee` | 2026-06-22 | fix: Support svv_external_columns and best-effort external type parsing | present |  |
| `ba1703d` | 2026-06-18 | Merge pull request #18 from spiceai/peasee/260618-redshift-datashare-inference | present |  |
| `748c058` | 2026-06-17 | Upgrade to DataFusion 54 | present |  |
| `c18641f` | 2026-06-15 | Properly handle denied function list in ADBC Connection | present |  |
| `9955a7b` | 2026-06-09 | Update rusqlite to 0.40 | present |  |
| `e016531` | 2026-04-19 | Upgrade to DataFusion 53 (#559) | upstreamed | upstream 00d1b28; this line keeps its own later form |
| `4547bee` | 2026-06-05 | Update hickory-resolver to 0.26 on spiceai-52 (port #647) (#662) | present |  |
| `4af8542` | 2026-06-03 | Bump spiceai duckdb-rs fork to 7648ff8c (vendored vss; fix Windows build) (#660) | present |  |
| `be0837e` | 2026-06-02 | Bump spiceai duckdb-rs fork to b1cf1723 (DuckDB version pinned to v1.5.3) (#659) | present |  |
| `f998a9c` | 2026-06-02 | Bump spiceai duckdb-rs fork to a33cc3c3 (statically-linked VSS / HNSW) (#658) | present |  |
| `81d3e2f` | 2026-06-01 | Fix | present |  |
| `a407f79` | 2026-06-01 | Lint | present |  |
| `3c85c59` | 2026-06-01 | Fix | present |  |
| `4771490` | 2026-06-01 | Add schema merging for mongodb | present |  |
| `7c58b33` | 2026-06-01 | Lint | present |  |
| `e4b25b3` | 2026-06-01 | Refactor | present |  |
| `16c57a7` | 2026-06-01 | Return error when mongodb table is empty | present |  |
| `4fbd5d7` | 2026-06-01 | Upgrade DuckDB to v1.5.3 (#656) | present |  |
| `466acff` | 2026-05-22 | fix(federation): handle EXISTS/NOT EXISTS subqueries in federation analyzer (#655) | present |  |
| `8df86df` | 2026-05-22 | Fix duckdb stackoverflow for deletes | present |  |
| `29f6608` | 2026-05-21 | fix(DuckDB): replace `cast_batch_to_schema` with federation's `try_cast_to` (#653) | present |  |
| `846d4de` | 2026-05-21 | fix(duckdb): cast query_arrow results to projected_schema (#652) | present |  |
| `040aa83` | 2026-05-20 | fix(duckdb): use actual DuckDB schema for read provider (#650) | present |  |
| `b798c39` | 2026-05-11 | Upgrade to DuckDB 1.5.2 (#645) | present |  |
| `81e86bb` | 2026-05-10 | Add allow_physical_filter_pushdown flag to SqlExec and SqlTable | present |  |
| `8df0611` | 2026-05-08 | fix: Respect multi-part table references in `scan_to_sql` (#643) | present |  |
| `f4f864d` | 2026-05-05 | Fix federation pushing denied functions inside subqueries to remote engines (#640) | present |  |
| `97ecd00` | 2026-05-03 | feat(duckdb,sqlite): add invalidate_instance for snapshot-driven cache invalidation (#635) | present |  |
| `915f038` | 2026-05-01 | Fix DuckDB DELETE/UPDATE on view-backed tables (#639) | present |  |
| `45266a7` | 2026-04-29 | fix: Align SqlTable::supports_filters_pushdown with scan_to_sql by using Unparser (#637) | present |  |
| `662c9a5` | 2026-04-29 | fix: manually implement PartialEq for TableDefinition | present |  |
| `167a481` | 2026-04-29 | fix: manually impl Clone for TableDefinition to handle Mutex field | present |  |
| `ba40254` | 2026-04-29 | fix(duckdb): make ignored_index_prefixes mutable after construction | present |  |
| `b9da221` | 2026-04-29 | fix(duckdb): add ignored_index_prefixes to TableDefinition for drift check | present |  |
| `cdc5b25` | 2026-04-29 | fix(duckdb): exclude Spice-managed HNSW indexes from index drift check | present |  |
| `62152be` | 2026-04-28 | feat(postgres): support inline PEM sslrootcert (#634) | present |  |
| `faaaf61` | 2026-04-28 | feat(mysql): add MysqlZeroDateBehavior + nullability widening for date types (#633) | present |  |
| `d7fae5f` | 2026-04-27 | Revert "fix: reorder MySQL result columns to match projected schema (#568)" (#632) | present |  |
| `5af02d3` | 2026-04-24 | Properly handle DML (#629) | present |  |
| `0d137fb` | 2026-04-16 | Revert SortOrderPushdownResult::Inexact change | present |  |
| `9b285c3` | 2026-04-16 | Fixes for sort/limit pushdown + mongo timestamp (#619) | upstreamed | upstream 285b317; this line keeps its own later form |
| `246441e` | 2026-04-17 | Bump datafusion-federation to 42245bdd58ee3d7da8276e83d85fb1c52aec916e (#618) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `ca2771f` | 2026-04-16 | clippy | present |  |
| `fe07493` | 2026-04-16 | fix for clickhouse | present |  |
| `f01b47d` | 2026-04-16 | clippy | present |  |
| `1871dfd` | 2026-04-16 | fix test | present |  |
| `ddf69d5` | 2026-04-16 | 'char::default()'  is a bad identifier | present |  |
| `fe0336a` | 2026-04-16 | Bump datafusion-federation to f7fd1d68 | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `4e8b2b0` | 2026-04-15 | Add comprehensive pushdown support for all SQL providers (#615) | upstreamed | upstream 30d973a; this line keeps its own later form |
| `4a8f0d2` | 2026-04-15 | Bump odbc-api from 19.1.0 to 24.1.1 (#611) | upstreamed | upstream cb25620; this line keeps its own later form |
| `dac278b` | 2026-04-15 | ci: cache Docker images and switch MySQL to Docker Hub | upstreamed | upstream 0642723; this line keeps its own later form |
| `9be1867` | 2026-04-15 | Add comprehensive MongoDB pushdown support and Arrow type coverage (#613) | upstreamed | upstream 4143196; this line keeps its own later form |
| `6bfccf8` | 2026-04-15 | updates from datafusion-federation | present |  |
| `aee1967` | 2026-04-13 | MongoDB: upgrade crate, add SRV support, re-enable Python bindings (#602) | present |  |
| `64da4a7` | 2026-04-09 | Upgrade DataFusion to v52.5 and datafusion-federation to spiceai-52.5 | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `408e2c5` | 2026-04-02 | fix(try_cast_to): report error on overflow instead of silent NULL (#592) | present |  |
| `a4935f2` | 2026-03-30 | Fix | present |  |
| `ad7acd6` | 2026-03-30 | Update Cargo.lock | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `559a49b` | 2026-03-27 | Upgrade datafusion-federation | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `fe0b78f` | 2026-03-27 | fix(PostgreSQL): fix schema discovery for PostgreSQL partitioned tables (#587) | present |  |
| `bc6ed69` | 2026-03-26 | Fix test | present |  |
| `ee6d387` | 2026-03-26 | Fix | present |  |
| `b94f261` | 2026-03-26 | Fix | present |  |
| `d2968ed` | 2026-03-26 | Add federation support for ADBC connector (#584) | present |  |
| `8a3e91c` | 2026-03-26 | Update Rust toolchain version to 1.91.1 (#585) | present |  |
| `28475e5` | 2026-03-25 | Fix | present |  |
| `7c22581` | 2026-03-25 | Refactor to use Update/Deletion Sink | present |  |
| `5f5449f` | 2026-03-25 | Fix | present |  |
| `aab9f91` | 2026-03-25 | Fix | present |  |
| `410a62d` | 2026-03-25 | Native DF DML | present |  |
| `6229783` | 2026-03-20 | Improve filter pushdown for SQL engine tables | present |  |
| `de767a2` | 2026-03-17 | Properly propagate BigQuery dialect | present |  |
| `9748420` | 2026-03-16 | Update SQLExecutor::execute to match new datafusion-federation trait signature | present |  |
| `4aa8dc9` | 2026-03-16 | Update datafusion-federation to latest spiceai-52 | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `ec51984` | 2026-03-13 | fix: remove unused XidFromSql struct and fix formatting | present |  |
| `c724667` | 2026-03-12 | Upgrade DataFusion and Arrow dependencies to version 52.3.0 and 57.1.0 (#565) | present |  |
| `cc38905` | 2026-03-02 | fix: Restore Redshift schema inference support lost in DF52 upgrade | present |  |
| `759b567` | 2026-02-12 | chore: bump DataFusion and deps from v51 to v52 | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `330a4d7` | 2026-02-04 | Properly handle tables/views in `insert_append` (#544) | present |  |
| `801510b` | 2026-02-02 | feat: Update DuckDB to 1.4.4 (#540) (#541) | present |  |
| `df93942` | 2026-02-02 | feat: Update DuckDB to 1.4.4 (#540) | present |  |
| `8cff524` | 2026-01-19 | fix DuckDB to use quoted version | present |  |
| `25887f8` | 2026-01-19 | Upgrade to DuckDB v1.4.3 with fixed extensions | present |  |
| `5d8b2b9` | 2026-01-19 | Upgrade to DuckDB v1.4.3 (#530) | present |  |
| `f8b5137` | 2026-01-19 | use DuckDB commit from 1.4.2 with Arrow 57 upgrade | present |  |
| `8c6224f` | 2026-01-13 | Lockfile updates | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `586d305` | 2026-01-12 | Updates | present |  |
| `90dc6e4` | 2026-01-12 | Update tests and snapshots | present |  |
| `e0d51f8` | 2026-01-12 | Formatting | present |  |
| `c4d7a72` | 2026-01-10 | feat: Add spice-specific APIs for DF51 upgrade | present |  |
| `7735a6c` | 2026-01-09 | Port spiceai features (WriteCompletionHandler, ViewCreator, etc.) to spiceai-51 branch | present |  |
| `69eb05e` | 2026-01-09 | Add UpsertOptions struct for cayenne compatibility | present |  |
| `44dba2c` | 2026-01-09 | Use manual Clone impl for SqlExec and DuckSqlExec to not require T: Clone, P: Clone | present |  |
| `eb54de9` | 2026-01-09 | Use full duckdb-rs revision to match Spice workspace | present |  |
| `4b83af8` | 2026-01-09 | Restore expr module with to_sql and Engine from spiceai branch | present |  |
| `eb4d166` | 2026-01-09 | Make expr module public and add supported_functions from spiceai branch | present |  |
| `425e4ad` | 2026-01-09 | Update duckdb-rs to spiceai-57 with register_arrow_scan_view | present |  |
| `42b1ee6` | 2026-01-09 | Update duckdb to spiceai-57 git fork for arrow 57 | present |  |
| `0908ef9` | 2026-01-09 | Fix AstAnalyzer API for MySQL and SQLite federation | present |  |
| `edf2352` | 2026-01-09 | Update to use datafusion-federation spiceai-51 with AstAnalyzerRule API | present |  |
| `5f08643` | 2026-01-08 | Add SpiceAI DuckSqlExec extensions (indexes, optimized_sql, with_optimized_sql) | present |  |
| `a88dd15` | 2026-01-08 | Make sql_table module public | present |  |
| `e0e0b50` | 2026-01-08 | Add MongoDB support to v0.9.2 (DF51) | present |  |
| `c9363be` | 2025-12-18 | Fix SQLite Decimal and Date32/64 insertion/retrieval (#517) | present |  |
| `4a9f784` | 2025-12-05 | update equivalence properties when rewriting schema (#507) | present |  |
| `8b2d747` | 2025-12-05 | fix: make DuckDB attachments logic more robust (#509) | present |  |
| `373b121` | 2025-12-05 | Fix SQLite insertion of String Lists to be proper JSON arrays (#510) | present |  |
| `df8eeb1` | 2025-11-28 | Properly handle decoding decimals from SQLite using the decimal extension (#504) | present |  |
| `f03cf45` | 2025-11-25 | Add missing timestamp and rust_decimal (#503) | present |  |
| `b9e3c14` | 2025-11-25 | Add roundtrip test and fix Decimal support | present |  |
| `2ce74fc` | 2025-11-24 | Use workspace versions | present |  |
| `d17957b` | 2025-11-24 | Add back bundled-decimal | present |  |
| `ec6121d` | 2025-11-23 | Upgrade rusqlite to v0.37 & tokio-rusqlite to v0.7 (#495) | present |  |
| `604f28f` | 2025-11-23 | Updates | present |  |
| `cc8bb3a` | 2025-11-23 | Fix tests | present |  |
| `4bd5255` | 2025-11-23 | Fix lint | present |  |
| `02913e8` | 2025-11-23 | Fix | present |  |
| `f14bd11` | 2025-11-23 | Fix | present |  |
| `cc2c9fc` | 2025-11-22 | Fix build | present |  |
| `d191d66` | 2025-11-22 | Fixes | present |  |
| `9fa10f2` | 2025-11-21 | Migrate trust_dns_resolver to hickory_resolver (#494) | present |  |
| `4532e89` | 2025-11-19 | [DuckSqlExec]: Allow optimized_sql to override schema (#493) | present |  |
| `ec122b0` | 2025-11-17 | Replace warn with debug trace for unexpected attachment configuration (#492) | present |  |
| `0968284` | 2025-11-17 | Readd federation and recursively check children of `Expr` for `FunctionSupport` (#491) | present |  |
| `4818276` | 2025-11-17 | Fix the nullability inference for fields in the PostgreSQL and MySQL providers (#490) | present |  |
| `55a58cc` | 2025-11-14 | Fix tests and lint | present |  |
| `b9eb6d1` | 2025-11-11 | DuckDBTableFactory::with_indexes (#489) | present |  |
| `6686e84` | 2025-11-11 | #487 + lint (#488) | present |  |
| `3e4ffad` | 2025-11-08 | [SpiceAI] Enable function federation support in SQL tables (#484) | present |  |
| `7aa0539` | 2025-11-07 | [spiceai] Expose `DuckSqlExec` (#485) | present |  |
| `7d4fa6d` | 2025-10-29 | fix: Upgrade to Datafusion v50 (#480) | present |  |
| `83696e0` | 2025-10-27 | DuckDB: add support for `recompute_statistics_on_write` param (#475) | present |  |
| `8a1e010` | 2025-10-26 | DuckDB: include ANALYZE statement after write to update query optimizer statistics (#474) | present |  |
| `8af9446` | 2025-10-26 | Make DuckDB Connection pool size configurable via `connection_pool_size` param (#473) | present |  |
| `9f00304` | 2025-10-24 | DuckDB pre-commit hook (#471) | present |  |
| `50e8a47` | 2025-10-20 | Add license to core/Cargo.toml (#472) | present |  |
| `0939c87` | 2025-10-20 | Support predefined schemas for DuckDBTableFactory and make DuckDB TableManager public (#455) | present |  |
| `3fa4769` | 2025-10-20 | Fix filter, projections, and limit | present |  |
| `6c08f16` | 2025-10-19 | Bump astral-sh/setup-uv from 5 to 7 (#461) | present |  |
| `c9ebd28` | 2025-10-19 | Fix MongoDB | present |  |
| `97b38f9` | 2025-10-19 | Formatting | present |  |
| `4175967` | 2025-10-19 | Use core directory to help with future main merges (#457) | present |  |
| `8ab7fc6` | 2025-10-09 | feat: [sqlite] Batch insert using prepared statements (#452) | present |  |
| `e751fb3` | 2025-10-02 | Add `connection_pool_min_idle` to PostgreSQL (#451) | present |  |
| `500f623` | 2025-10-02 | Use non-blocking connection check for verify_ns_lookup_and_tcp_connect (#450) | present |  |
| `4cf111b` | 2025-09-22 | Add Postgres "Name" type support (#441) | present |  |
| `d8c104e` | 2025-09-22 | Improve the read performance of Postgres' Decimals (#443) | present |  |
| `4955a32` | 2025-09-22 | Check in Cargo.lock (#442) | present |  |
| `fd797a4` | 2025-09-22 | Update DF in `spiceai` branch (#440) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `418a42a` | 2025-09-20 | Use DuckDBDialect (#439) | present |  |
| `3437d01` | 2025-09-12 | Upgrade `spiceai` branch to Datafusion 49 (#435) | present |  |
| `a3aafc7` | 2025-09-08 | Rename MongoDB params for consistency (#434) | present |  |
| `3c139e8` | 2025-08-29 | Use dialect-specific quote style for projection in 'SqlExec' (#431) | present |  |
| `fa78877` | 2025-08-28 | Sort MongoDB fields for consistent schema (#432) | present |  |
| `b7b77e7` | 2025-08-25 | Update DF, federation, and arrow (#424) | present |  |
| `aff86e7` | 2025-08-25 | Add controls for upsert behavior to modify batches to remove duplicates and/or pick the latest row on constraint violations that occur within a batch (#423) | present |  |
| `f290514` | 2025-08-19 | Revert "Update to DF 48 (#410)" (#421) | present |  |
| `c253333` | 2025-08-19 | fix: Passthrough constaints from TableProviderFactory (#420) | present |  |
| `de6c050` | 2025-08-15 | Update to DF 48 (#410) | present |  |
| `d2f7815` | 2025-08-14 | Several improvements for MongoDB (#416) | present |  |
| `2e0bdfd` | 2025-07-31 | Support Redshift schema inference (#409) | present |  |
| `a27df49` | 2025-07-24 | Add readonly table provider for MongoDB (#386) | present |  |
| `d06df49` | 2025-07-24 | Split CI tests for each feature separately [spiceai branch] (#404) | present |  |
| `347a765` | 2025-07-21 | update spiceai-1.3.2 (#400) | superseded | dependency pin replaced by the DataFusion 56 / Arrow 60 set |
| `7334e39` | 2025-07-22 | Use DuckDB with fixed index scan (#399) | present |  |
| `2f3389a` | 2025-07-15 | Upgrade DuckDB to 1.3.2 (#391) | present |  |
| `c2307be` | 2025-07-14 | Re-order the columns in the auto-created DuckDB view to have the indexed column first (#390) | present |  |
| `0af0b11` | 2025-07-11 | Enable session time zone override for MySQL (#387) | present |  |
| `d2cfe46` | 2025-06-02 | Allow custom DuckDB settings to be defined by library users (#362) | present |  |
| `d53510e` | 2025-05-30 | Upgrade to datafusion-federation 0.4.2 (#360) | present |  |
| `11ab0db` | 2025-05-27 | Upgrade to DataFusion 47 and Arrow 55 (#355) | present |  |
| `dddeb8c` | 2025-05-16 | Upgrade to DataFusion 46 (#346) | present |  |
| `fc6e1a5` | 2025-05-15 | Make DuckDB database attachments logic more robust (#344) | present |  |
| `ab8b8d6` | 2025-05-14 | Relax chrono version (#343) | present |  |
| `c371d52` | 2025-05-12 | Don't display bb8 Postgres pool errors by default (#336) | present |  |
| `d855e2b` | 2025-05-12 | MySQL: Set the `character_set_results`/`character_set_client`/`character_set_connection` session variables on connection setup (#334) | present |  |
| `c8b6ea3` | 2025-05-11 | Add application_name parameter to postgres options (#335) | present |  |
| `15d2c7c` | 2025-05-09 | fix: Add option for SQLite for perform decimal_cmp instead of BETWEEN (#333) | present |  |
| `1713e9a` | 2025-04-20 | DuckDB: don't use ArrowVTab while creating the table (more types support) (#319) | present |  |
| `b53cfc3` | 2025-04-19 | Postgres: Make json/jsonb schema type and data type consistent (Utf8) (#317) | present |  |
| `f60653b` | 2025-04-10 | Upgrade DF to 45 and Arrow to 54 (#310) | present |  |
