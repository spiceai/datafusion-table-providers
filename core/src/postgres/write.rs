use std::{fmt, sync::Arc};

use arrow::datatypes::SchemaRef;
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use datafusion::{
    catalog::Session,
    common::TableReference,
    common::{
        not_impl_err, tree_node::TreeNode, Constraints, DFSchema, DataFusionError, SchemaExt,
    },
    datasource::{
        sink::{DataSink, DataSinkExec},
        TableProvider, TableType,
    },
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{dml::InsertOp, Expr, TableProviderFilterPushDown},
    physical_plan::{metrics::MetricsSet, DisplayAs, DisplayFormatType, ExecutionPlan},
    scalar::ScalarValue,
    sql::unparser::{dialect::PostgreSqlDialect, Unparser},
};
use futures::StreamExt;
use snafu::prelude::*;

use crate::util::{
    constraints::{self},
    count_exec::make_count_exec,
    dml::{
        assignments_to_sql, delete_statement_returning_count, filters_to_sql, update_statement,
        DeletionExec, DeletionSink, UpdateExec, UpdateSink,
    },
    on_conflict::OnConflict,
    retriable_error::check_and_mark_retriable_error,
    zoned_timestamps::{named_zone, WriteFilter, ZonedTimestamps},
};

use crate::postgres::Postgres;
use crate::sql::sql_provider_datafusion::expr::{self, Engine};

use super::to_datafusion_error;

#[derive(Debug, Clone)]
pub struct PostgresTableWriter {
    pub read_provider: Arc<dyn TableProvider>,
    postgres: Arc<Postgres>,
    on_conflict: Option<OnConflict>,
}

impl PostgresTableWriter {
    pub fn create(
        read_provider: Arc<dyn TableProvider>,
        postgres: Postgres,
        on_conflict: Option<OnConflict>,
    ) -> Arc<Self> {
        Arc::new(Self {
            read_provider,
            postgres: Arc::new(postgres),
            on_conflict,
        })
    }

    pub fn postgres(&self) -> Arc<Postgres> {
        Arc::clone(&self.postgres)
    }

    /// [`where_clause`] for this table and its server.
    fn where_clause(&self, filters: &[Expr]) -> datafusion::error::Result<Option<String>> {
        let zoned_timestamps = self.postgres.pool.zoned_timestamps();
        where_clause(&zoned_timestamps, &self.schema(), filters)
    }
}

/// The `WHERE` clause of an `UPDATE` or a `DELETE` with `filters` on a table with `schema`,
/// or `None` without any filter.
///
/// A filter that names a time zone, or holds text for the server to read as a time, is
/// written in the form a scan sends for it, which the server answers as `DataFusion` does in
/// the pool's sessions. A scan keeps a filter without such a form local. The statement runs
/// on the server alone, so it is refused instead: written as it is, it would change the rows
/// of another hour or day than the one it names.
fn where_clause(
    zoned_timestamps: &ZonedTimestamps,
    schema: &SchemaRef,
    filters: &[Expr],
) -> datafusion::error::Result<Option<String>> {
    if filters.is_empty() {
        return Ok(None);
    }
    let schema = DFSchema::try_from(Arc::clone(schema))?;
    let unparser = Unparser::new(&PostgreSqlDialect {});
    let mut parts = Vec::with_capacity(filters.len());
    for filter in filters {
        let part = match zoned_timestamps.rewrite_write_filter(filter, &schema) {
            WriteFilter::Unchanged => {
                filters_to_sql(std::slice::from_ref(filter), Some(Engine::Postgres))?
            }
            WriteFilter::Rewritten(form) => {
                // `PostgreSQL` rounds a constant between two microseconds, which moves a bound
                // onto the rows of the next one.
                if holds_a_part_of_a_microsecond(&form) {
                    return Err(refusal(expr::Error::PartOfAMicrosecondInWrite {
                        expr: filter.to_string(),
                    }));
                }
                unparser.expr_to_sql(&form)?.to_string()
            }
            WriteFilter::Refused => {
                let expr = filter.to_string();
                return Err(refusal(match named_zone(filter) {
                    Some(zone) => expr::Error::TimeZoneInWrite {
                        expr,
                        zone: zone.to_string(),
                    },
                    None => expr::Error::TimeInWriteFilter { expr },
                }));
            }
        };
        parts.push(part);
    }
    Ok(Some(match parts.as_slice() {
        [only] => only.clone(),
        // `AND` binds tighter than `OR`, and a filter can be a disjunction.
        _ => parts
            .iter()
            .map(|part| format!("({part})"))
            .collect::<Vec<String>>()
            .join(" AND "),
    }))
}

fn refusal(error: expr::Error) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

/// Whether a timestamp constant in `expr` is not a whole number of microseconds, which is
/// all that `PostgreSQL` holds.
fn holds_a_part_of_a_microsecond(expr: &Expr) -> bool {
    expr.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::Literal(ScalarValue::TimestampNanosecond(Some(nanos), _), _)
                if nanos % 1_000 != 0
        ))
    })
    .unwrap_or(true)
}

#[async_trait]
impl TableProvider for PostgresTableWriter {
    fn schema(&self) -> SchemaRef {
        self.read_provider.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn constraints(&self) -> Option<&Constraints> {
        Some(self.postgres.constraints())
    }

    /// An `UPDATE` or a `DELETE` takes its filters from the optimized plan. One left above the
    /// scan can name a column of the plan's own there, such as `__common_expr_1` for a repeated
    /// expression, which the table does not have. One in the scan names the table's columns.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        self.read_provider.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        self.read_provider
            .scan(state, projection, filters, limit)
            .await
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        op: InsertOp,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        // `InsertOp::Replace` promises an atomic per-row upsert (no delete leg).
        // Postgres delivers that only with an `ON CONFLICT (...) DO UPDATE`,
        // i.e. `OnConflict::Upsert`. A missing `on_conflict` (plain append) or a
        // `DoNothing`/`DoNothingAll` (leaves the existing row unchanged) does
        // NOT replace, so refuse rather than silently accept a non-replacing
        // write.
        if matches!(op, InsertOp::Replace)
            && !matches!(self.on_conflict, Some(OnConflict::Upsert(_)))
        {
            return not_impl_err!(
                "InsertOp::Replace requires an on_conflict upsert target on the Postgres writer"
            );
        }
        Ok(Arc::new(DataSinkExec::new(
            input,
            Arc::new(PostgresDataSink::new(
                Arc::clone(&self.postgres),
                op,
                self.on_conflict.clone(),
                self.schema(),
            )),
            None,
        )) as _)
    }

    async fn delete_from(
        &self,
        _state: &dyn Session,
        filters: Vec<Expr>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let sql_where = self.where_clause(&filters)?;
        let table = self.postgres.table_reference().clone();
        let postgres = self.postgres();

        Ok(Arc::new(DeletionExec::new(Arc::new(
            PostgresDeletionSink {
                postgres,
                table,
                sql_where,
            },
        ))))
    }

    async fn update(
        &self,
        _state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        if assignments.is_empty() {
            return make_count_exec(0);
        }

        let assignments: Vec<(String, Expr)> = assignments
            .into_iter()
            .map(|(column, value)| (column, expr::truncate_postgres_set_value(value)))
            .collect();
        let set_clause = assignments_to_sql(&assignments, Some(Engine::Postgres))?;
        let postgres = self.postgres();

        let sql_where = self.where_clause(&filters)?;
        let sql = update_statement(
            self.postgres.table_reference(),
            &set_clause,
            sql_where.as_deref(),
        );

        Ok(Arc::new(UpdateExec::new(Arc::new(PostgresUpdateSink {
            postgres,
            sql,
        }))))
    }
}

struct PostgresDeletionSink {
    postgres: Arc<Postgres>,
    table: TableReference,
    sql_where: Option<String>,
}

#[async_trait]
impl DeletionSink for PostgresDeletionSink {
    #[expect(clippy::cast_sign_loss)]
    async fn delete_from(&self) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        let mut db_conn = self.postgres.connect().await?;
        let pg_conn = Postgres::postgres_conn(&mut db_conn)?;
        let tx = pg_conn.conn.transaction().await?;

        let sql = delete_statement_returning_count(&self.table, self.sql_where.as_deref());
        let row = tx.query_one(&sql, &[]).await?;
        let deleted: i64 = row.get(0);
        tx.commit().await?;

        Ok(deleted as u64)
    }
}

struct PostgresUpdateSink {
    postgres: Arc<Postgres>,
    sql: String,
}

#[async_trait]
impl UpdateSink for PostgresUpdateSink {
    async fn execute_update(&self) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        let mut db_conn = self.postgres.connect().await?;
        let pg_conn = Postgres::postgres_conn(&mut db_conn)?;
        let tx = pg_conn.conn.transaction().await?;

        let count = tx.execute(&self.sql, &[]).await?;
        tx.commit().await?;

        Ok(count)
    }
}

#[derive(Clone)]
struct PostgresDataSink {
    postgres: Arc<Postgres>,
    overwrite: InsertOp,
    on_conflict: Option<OnConflict>,
    schema: SchemaRef,
}

#[async_trait]
impl DataSink for PostgresDataSink {
    fn metrics(&self) -> Option<MetricsSet> {
        None
    }

    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        mut data: SendableRecordBatchStream,
        _context: &Arc<TaskContext>,
    ) -> datafusion::common::Result<u64> {
        let mut num_rows = 0;

        let mut db_conn = self.postgres.connect().await.map_err(to_datafusion_error)?;
        let postgres_conn = Postgres::postgres_conn(&mut db_conn).map_err(to_datafusion_error)?;

        let tx = postgres_conn
            .conn
            .transaction()
            .await
            .context(super::UnableToBeginTransactionSnafu)
            .map_err(to_datafusion_error)?;

        if matches!(self.overwrite, InsertOp::Overwrite) {
            self.postgres
                .delete_all_table_data(&tx)
                .await
                .map_err(to_datafusion_error)?;
        }

        let postgres_fields = self
            .postgres
            .schema
            .fields
            .iter()
            .map(|f| {
                Arc::new(Field::new(
                    f.name(),
                    if f.data_type() == &DataType::LargeUtf8 {
                        DataType::Utf8
                    } else {
                        f.data_type().clone()
                    },
                    f.is_nullable(),
                ))
            })
            .collect::<Vec<_>>();

        let postgres_schema = Arc::new(Schema::new(postgres_fields));

        while let Some(batch) = data.next().await {
            let batch = batch.map_err(check_and_mark_retriable_error)?;

            // for the purposes of PostgreSQL, LargeUtf8 is equivalent to Utf8
            // because Postgres physically cannot store anything larger than 1Gb in text (VARCHAR)
            // normalize LargeUtf8 fields to Utf8 for both the incoming batch, and Postgres if it happens to specify any
            let batch_fields = batch
                .schema_ref()
                .fields()
                .iter()
                .map(|f| {
                    Arc::new(Field::new(
                        f.name(),
                        if f.data_type() == &DataType::LargeUtf8 {
                            DataType::Utf8
                        } else {
                            f.data_type().clone()
                        },
                        f.is_nullable(),
                    ))
                })
                .collect::<Vec<_>>();
            let batch_schema = Arc::new(Schema::new(batch_fields));

            if !Arc::clone(&postgres_schema).equivalent_names_and_types(&batch_schema) {
                return Err(to_datafusion_error(super::Error::SchemaValidationError {
                    table_name: self.postgres.table.to_string(),
                }));
            }

            let batch_num_rows = batch.num_rows();

            if batch_num_rows == 0 {
                continue;
            };

            num_rows += batch_num_rows as u64;

            constraints::validate_batch_with_constraints(
                vec![batch.clone()],
                self.postgres.constraints(),
                &crate::util::constraints::UpsertOptions::default(),
            )
            .await
            .context(super::ConstraintViolationSnafu)
            .map_err(to_datafusion_error)?;

            self.postgres
                .insert_batch(&tx, batch, self.on_conflict.clone())
                .await
                .map_err(to_datafusion_error)?;
        }

        tx.commit()
            .await
            .context(super::UnableToCommitPostgresTransactionSnafu)
            .map_err(to_datafusion_error)?;

        Ok(num_rows)
    }
}

impl PostgresDataSink {
    fn new(
        postgres: Arc<Postgres>,
        overwrite: InsertOp,
        on_conflict: Option<OnConflict>,
        schema: SchemaRef,
    ) -> Self {
        Self {
            postgres,
            overwrite,
            on_conflict,
            schema,
        }
    }
}

impl std::fmt::Debug for PostgresDataSink {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "PostgresDataSink")
    }
}

impl DisplayAs for PostgresDataSink {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        write!(f, "PostgresDataSink")
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::TimeUnit;
    use datafusion::{
        logical_expr::{expr::ScalarFunction, Cast},
        prelude::{col, lit},
    };

    use super::*;

    fn schema() -> SchemaRef {
        let utc = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("ts", utc, true),
            Field::new("nts", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
            Field::new("txt", DataType::Utf8, true),
        ]))
    }

    /// `ts AT TIME ZONE '<zone>'`.
    fn ts_in(zone: &str) -> Expr {
        let zoned = DataType::Timestamp(TimeUnit::Nanosecond, Some(zone.into()));
        Expr::Cast(Cast::new(Box::new(col("ts")), zoned))
    }

    /// `extract(hour FROM <time>)`.
    fn hour(time: Expr) -> Expr {
        Expr::ScalarFunction(ScalarFunction {
            func: datafusion::functions::datetime::date_part(),
            args: vec![lit("hour"), time],
        })
    }

    fn written(zoned_timestamps: &ZonedTimestamps, filters: &[Expr]) -> Result<String, String> {
        where_clause(zoned_timestamps, &schema(), filters)
            .map(|clause| clause.expect("a clause"))
            .map_err(|e| e.to_string())
    }

    /// The server reads `+09:00` as nine hours behind UTC, so the text of a local time that is
    /// read back as a date must not reach it as it was written.
    #[test]
    fn the_text_of_a_local_time_is_refused() {
        let local = Expr::ScalarFunction(ScalarFunction {
            func: datafusion::functions::datetime::timezone(),
            args: vec![lit("+09:00"), col("ts")],
        });
        for local in [local, ts_in("+09:00")] {
            let text = Expr::Cast(Cast::new(Box::new(local), DataType::Utf8));
            let date = Expr::Cast(Cast::new(Box::new(text), DataType::Date32));
            let filter = date.eq(Expr::Literal(ScalarValue::Date32(Some(20_454)), None));
            written(&ZonedTimestamps::postgres(), &[filter]).expect_err("must be refused");
        }
    }

    /// The offsets of the zone go with the statement, as they do with a scan, and a filter
    /// without a zone is written as it was. The time zone database has Kathmandu at +5:41:16
    /// until 1920, at +5:30 until 1986, and at +5:45 since.
    #[test]
    fn a_filter_in_a_named_zone_is_written_with_the_offsets_of_the_zone() {
        let postgres = ZonedTimestamps::postgres();
        let local = "timezone(make_interval(0, 0, 0, 0, 0, 0, \
                     (ARRAY[20476, 19800, 20700])[width_bucket(\"ts\", \
                     '{-infinity,\"1919-12-31 18:18:44+00\",\"1985-12-31 18:30:00+00\"}')]), \"ts\")";
        let midnight = hour(ts_in("Asia/Kathmandu")).eq(lit(0));
        assert_eq!(
            written(&postgres, std::slice::from_ref(&midnight)),
            Ok(format!("(date_part('hour', {local}) = 0)"))
        );
        let first = col("id").eq(lit(1_i64));
        assert_eq!(
            written(&postgres, &[first.clone(), midnight.clone()]),
            Ok(format!(
                "(\"id\" = 1) AND ((date_part('hour', {local}) = 0))"
            ))
        );
        assert_eq!(
            written(&postgres, &[first.clone().or(midnight)]),
            Ok(format!(
                "((\"id\" = 1) OR (date_part('hour', {local}) = 0))"
            ))
        );
        assert_eq!(written(&postgres, &[first]), Ok("\"id\" = 1".to_string()));
        assert_eq!(
            where_clause(&postgres, &schema(), &[]).expect("no filter"),
            None
        );
    }

    /// What has no exact form is refused, in words that say what to write instead.
    #[test]
    fn a_filter_without_an_exact_form_is_refused() {
        let postgres = ZonedTimestamps::postgres();
        let seoul = ts_in("Asia/Seoul");
        let text = Expr::Cast(Cast::new(Box::new(seoul.clone()), DataType::Utf8));
        assert_eq!(
            written(&postgres, &[text.like(lit("2026-03-05%"))]),
            Err(
                "External error: Cannot write CAST(CAST(ts AS Timestamp(ns, \"Asia/Seoul\")) AS \
                 Utf8) LIKE Utf8(\"2026-03-05%\") in an UPDATE or DELETE statement for \
                 PostgreSQL: it converts a timestamp to the time zone 'Asia/Seoul' in a way the \
                 statement cannot carry exactly. A WHERE clause can apply `extract`, \
                 `date_trunc` or a cast to a date to the converted timestamp, or compare the \
                 column with times that have a UTC offset, for example \
                 `ts >= TIMESTAMPTZ '2026-03-05T00:00:00+09:00'`. A SET value cannot convert a \
                 timestamp to a time zone other than UTC"
                    .to_string()
            )
        );

        // 2026-03-05 00:00:00.0000007 UTC.
        let between =
            ScalarValue::TimestampNanosecond(Some(1_772_668_800_000_000_700), Some("UTC".into()));
        let rounded = hour(seoul.clone())
            .eq(lit(0))
            .or(col("ts").lt_eq(lit(between)));
        assert_eq!(
            written(&postgres, &[rounded]),
            Err(
                "External error: Cannot write date_part(Utf8(\"hour\"), CAST(ts AS \
                 Timestamp(ns, \"Asia/Seoul\"))) = Int32(0) OR ts <= \
                 TimestampNanosecond(1772668800000000700, Some(\"UTC\")) in an UPDATE or DELETE \
                 statement for PostgreSQL: next to a timestamp in a time zone, it holds a time \
                 with a part of a microsecond, which PostgreSQL rounds. Write the time to the \
                 microsecond, for example `TIMESTAMPTZ '2026-03-05T00:00:00.000001Z'`"
                    .to_string()
            )
        );

        // Text that `PostgreSQL` alone reads as a time, cast to a type it ignores the offset
        // for. `DataFusion` has no time to send in its place.
        let unread = Expr::Cast(Cast::new(
            Box::new(lit("2026-03-05 12:00:00 AM +09:00")),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        ));
        assert_eq!(
            written(&postgres, &[col("ts").lt(unread)]),
            Err(
                "External error: Cannot write ts < CAST(Utf8(\"2026-03-05 12:00:00 AM +09:00\") \
                 AS Timestamp(ns)) in an UPDATE or DELETE statement for PostgreSQL: PostgreSQL \
                 would read a time in it as another time, and the statement could change other \
                 rows than the ones it names. Write each time as a typed constant with a UTC \
                 offset, for example `TIMESTAMPTZ '2026-03-05T00:00:00+09:00'`"
                    .to_string()
            )
        );
        // Cast to the type of the column, the offset counts for `PostgreSQL` too.
        let read_there = Expr::Cast(Cast::new(
            Box::new(lit("2026-03-05 12:00:00 AM +09:00")),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        ));
        assert_eq!(
            written(&postgres, &[col("ts").lt(read_there)]),
            Ok("\"ts\" < CAST('2026-03-05 12:00:00 AM +09:00' AS TIMESTAMPTZ)".to_string())
        );

        // A server that is not known to be `PostgreSQL` gets no offsets, and no zone.
        let other = ZonedTimestamps::default();
        let error = written(&other, &[hour(seoul).eq(lit(0))]).expect_err("refused");
        assert!(
            error.contains("it converts a timestamp to the time zone 'Asia/Seoul'"),
            "{error}"
        );
        assert_eq!(
            written(&other, &[col("id").eq(lit(1_i64))]),
            Ok("\"id\" = 1".to_string())
        );
    }
}
