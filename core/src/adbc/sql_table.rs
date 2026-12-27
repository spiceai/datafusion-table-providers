// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::sql::db_connection_pool::DbConnectionPool;
use crate::util::supported_functions::FunctionSupport;
use crate::util::zoned_timestamps::ZonedTimestamps;
#[cfg(feature = "adbc-federation")]
use datafusion::optimizer::OptimizerRule;

use async_trait::async_trait;
use futures::TryStreamExt;

use crate::sql::sql_provider_datafusion::{
    get_stream, plan_sql_scan, to_execution_error, Result as SqlResult, SqlExec, SqlTable,
};
use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::{
    arrow::datatypes::SchemaRef,
    common::TableReference,
    config::ConfigOptions,
    datasource::TableProvider,
    error::{DataFusionError, Result as DataFusionResult},
    execution::TaskContext,
    logical_expr::{Expr, TableProviderFilterPushDown, TableType},
    physical_expr::PhysicalSortExpr,
    physical_plan::{
        filter_pushdown::{ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation},
        sort_pushdown::SortOrderPushdownResult,
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    },
    sql::unparser::dialect::{Dialect, PostgreSqlDialect},
};

pub struct AdbcDBTable<T: 'static, P: 'static> {
    pub(crate) base_table: SqlTable<T, P>,
    #[cfg(feature = "adbc-federation")]
    pub(crate) pre_federation_optimizer_rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>,
}

impl<T, P> std::fmt::Debug for AdbcDBTable<T, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("AdbcDBTable")
            .field("base_table", &self.base_table)
            .finish()
    }
}

impl<T, P> AdbcDBTable<T, P> {
    /// A table that sends the engine only the timestamps in a named zone that
    /// `zoned_timestamps` allows, in the form it gives them, as
    /// [`SqlTable::with_zoned_timestamps`] does; `None` sends every one as the dialect writes
    /// it. The rule answers as `DataFusion` does only on a connection whose session is in UTC,
    /// so take it from the pool that runs its sessions so:
    /// [`ADBCPool::zoned_timestamps`](crate::sql::db_connection_pool::adbcpool::ADBCPool::zoned_timestamps).
    ///
    /// The rule of a `PostgreSQL` server ([`ZonedTimestamps::is_postgres`]) writes
    /// `PostgreSQL`'s SQL, such as an `ARRAY[…]` of a zone's offsets, so a table given that
    /// rule and no `dialect` writes in the `PostgreSQL` dialect, as the `PostgreSQL` table
    /// does. Any other table without a `dialect`, such as one on a server that only speaks
    /// `PostgreSQL`'s protocol, writes in the dialect of an unknown engine
    /// ([`UnknownEngineDialect`](crate::sql::sql_provider_datafusion::UnknownEngineDialect)).
    pub fn new_with_schema(
        pool: &Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
        schema: impl Into<SchemaRef>,
        table_reference: impl Into<TableReference>,
        dialect: Option<Arc<dyn Dialect + Send + Sync>>,
        zoned_timestamps: Option<ZonedTimestamps>,
        #[cfg(feature = "adbc-federation")] function_support: Option<FunctionSupport>,
        #[cfg(feature = "adbc-federation")] pre_federation_optimizer_rules: Vec<
            Arc<dyn OptimizerRule + Send + Sync>,
        >,
    ) -> Self {
        let mut base_table = SqlTable::new_with_schema("adbc", pool, schema, table_reference, None);

        let dialect = dialect.or_else(|| {
            zoned_timestamps
                .as_ref()
                .filter(|rule| rule.is_postgres())
                .map(|_| Arc::new(PostgreSqlDialect {}) as Arc<dyn Dialect + Send + Sync>)
        });
        if let Some(d) = dialect {
            base_table = base_table.with_dialect(d);
        }
        base_table = base_table.with_zoned_timestamps(zoned_timestamps);

        #[cfg(feature = "adbc-federation")]
        let base_table = base_table.with_function_support(function_support);

        Self {
            base_table,
            #[cfg(feature = "adbc-federation")]
            pre_federation_optimizer_rules,
        }
    }

    fn create_physical_plan(
        &self,
        projection: Option<&[usize]>,
        schema: &SchemaRef,
        sql: String,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(AdbcSqlExec::new(
            projection,
            schema,
            self.base_table.clone_pool(),
            sql,
            self.base_table.dialect_arc(),
            self.base_table.function_support(),
            self.base_table.zoned_timestamps(),
        )?))
    }
}

#[async_trait]
impl<T, P> TableProvider for AdbcDBTable<T, P> {
    fn schema(&self) -> SchemaRef {
        self.base_table.schema()
    }

    fn table_type(&self) -> TableType {
        self.base_table.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        // Filter pushdown — including the function-support policy — is handled by
        // the base `SqlTable`.
        self.base_table.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        plan_sql_scan(
            self,
            state,
            projection,
            filters,
            limit,
            |projection, filters, limit| {
                let sql = self.base_table.scan_to_sql(projection, filters, limit)?;
                self.create_physical_plan(projection, &self.schema(), sql)
            },
        )
    }
}

#[derive(Clone)]
struct AdbcSqlExec<T, P> {
    base_exec: SqlExec<T, P>,
}

impl<T, P> AdbcSqlExec<T, P> {
    fn new(
        projection: Option<&[usize]>,
        schema: &SchemaRef,
        pool: Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
        sql: String,
        dialect: Arc<dyn Dialect + Send + Sync>,
        function_support: Option<FunctionSupport>,
        zoned_timestamps: Option<ZonedTimestamps>,
    ) -> DataFusionResult<Self> {
        let base_exec = SqlExec::new(projection, schema, pool, sql, dialect)?
            .with_function_support(function_support)
            .with_zoned_timestamps(zoned_timestamps);
        Ok(Self { base_exec })
    }

    fn sql(&self) -> SqlResult<String> {
        let sql = self.base_exec.sql()?;
        Ok(sql)
    }
}

impl<T, P> std::fmt::Debug for AdbcSqlExec<T, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "AdbcSqlExec sql={}", self.sql().unwrap_or_default())
    }
}

impl<T, P> DisplayAs for AdbcSqlExec<T, P> {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "AdbcSqlExec sql={}", self.sql().unwrap_or_default())
    }
}

impl<T: 'static, P: 'static> ExecutionPlan for AdbcSqlExec<T, P> {
    fn name(&self) -> &'static str {
        "AdbcSqlExec"
    }

    fn schema(&self) -> SchemaRef {
        self.base_exec.schema()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.base_exec.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.base_exec.children()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::common::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::common::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        self.base_exec.apply_expressions(f)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DataFusionResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        match self.base_exec.try_pushdown_sort(order)? {
            SortOrderPushdownResult::Exact { inner } => {
                let base_exec = inner
                    .downcast_ref::<SqlExec<T, P>>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Failed to downcast SqlExec in sort pushdown".to_string(),
                        )
                    })?
                    .clone();
                Ok(SortOrderPushdownResult::Exact {
                    inner: Arc::new(AdbcSqlExec { base_exec }),
                })
            }
            SortOrderPushdownResult::Inexact { inner } => {
                let base_exec = inner
                    .downcast_ref::<SqlExec<T, P>>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Failed to downcast SqlExec in sort pushdown".to_string(),
                        )
                    })?
                    .clone();
                Ok(SortOrderPushdownResult::Inexact {
                    inner: Arc::new(AdbcSqlExec { base_exec }),
                })
            }
            SortOrderPushdownResult::Unsupported => Ok(SortOrderPushdownResult::Unsupported),
        }
    }

    fn limit_behavior(&self) -> datafusion::physical_plan::LimitBehavior {
        datafusion::physical_plan::LimitBehavior::CopyToChildren
    }

    fn fetch(&self) -> Option<usize> {
        self.base_exec.fetch()
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let base_exec = self
            .base_exec
            .with_fetch(limit)?
            .downcast_ref::<SqlExec<T, P>>()?
            .clone();
        Some(Arc::new(AdbcSqlExec { base_exec }))
    }

    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        config: &ConfigOptions,
    ) -> DataFusionResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let result =
            self.base_exec
                .handle_child_pushdown_result(phase, child_pushdown_result, config)?;
        let updated_node = result
            .updated_node
            .map(|node| {
                let base_exec = node
                    .downcast_ref::<SqlExec<T, P>>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Failed to downcast SqlExec in filter pushdown".to_string(),
                        )
                    })?
                    .clone();
                Ok::<_, DataFusionError>(
                    Arc::new(AdbcSqlExec { base_exec }) as Arc<dyn ExecutionPlan>
                )
            })
            .transpose()?;
        Ok(FilterPushdownPropagation {
            filters: result.filters,
            updated_node,
        })
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let sql = self.sql().map_err(to_execution_error)?;
        tracing::debug!("AdbcSqlExec sql: {sql}");

        let schema = self.schema();

        let fut = get_stream(self.base_exec.clone_pool(), sql, Arc::clone(&schema));

        let stream = futures::stream::once(fut).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::error::Error;
    use std::sync::Arc;

    use async_trait::async_trait;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::common::TableReference;
    use datafusion::datasource::TableProvider;
    use datafusion::logical_expr::{cast, col, lit, TableProviderFilterPushDown};
    use datafusion::sql::unparser::dialect::{Dialect, PostgreSqlDialect};

    use super::AdbcDBTable;
    use crate::sql::db_connection_pool::{
        dbconnection::DbConnection, DbConnectionPool, JoinPushDown,
    };
    use crate::util::zoned_timestamps::ZonedTimestamps;

    struct MockConn {}

    impl DbConnection<(), &'static dyn ToString> for MockConn {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }
    }

    struct MockDBPool {}

    #[async_trait]
    impl DbConnectionPool<(), &'static dyn ToString> for MockDBPool {
        async fn connect(
            &self,
        ) -> Result<Box<dyn DbConnection<(), &'static dyn ToString>>, Box<dyn Error + Send + Sync>>
        {
            Ok(Box::new(MockConn {}))
        }

        fn join_push_down(&self) -> JoinPushDown {
            JoinPushDown::Disallow
        }
    }

    /// An ADBC table to `PostgreSQL` sends a time in a named zone, and text with an offset,
    /// as the `PostgreSQL` table does once it has the rule of its zoned timestamps, in a scan
    /// and in a federated plan. Without the rule it sends both as the dialect writes them.
    #[test]
    fn an_adbc_table_sends_zoned_times_as_the_postgres_table_does() {
        let timestamp =
            |zone: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, zone.map(Arc::from));
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", timestamp(Some("UTC")), true),
            Field::new("nts", timestamp(None), true),
        ]));
        let pool = Arc::new(MockDBPool {})
            as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
        let table = |zoned: Option<ZonedTimestamps>| {
            AdbcDBTable::new_with_schema(
                &pool,
                Arc::clone(&schema),
                TableReference::bare("users"),
                Some(Arc::new(PostgreSqlDialect {})),
                zoned,
                #[cfg(feature = "adbc-federation")]
                None,
                #[cfg(feature = "adbc-federation")]
                vec![],
            )
        };
        let postgres = table(Some(ZonedTimestamps::postgres()));
        let unruled = table(None);

        let zoned = cast(col("users.ts"), timestamp(Some("Asia/Seoul"))).gt_eq(lit("2026-12-05"));
        let with_offset = col("users.nts").lt(lit("2026-12-05T00:00:00+09:00"));
        for (table, filter, expected) in [
            (
                &postgres,
                &zoned,
                "\"ts\" >= CAST('2026-12-04T15:00:00+00:00' AS TIMESTAMP WITH TIME ZONE)",
            ),
            (&postgres, &with_offset, "\"nts\" < '2026-12-04 15:00:00'"),
            (
                &unruled,
                &with_offset,
                "\"nts\" < '2026-12-05T00:00:00+09:00'",
            ),
        ] {
            let support = table.supports_filters_pushdown(&[filter]).expect("support");
            assert_eq!(support, [TableProviderFilterPushDown::Exact], "{filter}");
            let sql = table
                .base_table
                .scan_to_sql(None, std::slice::from_ref(filter), None)
                .expect("a filter that is supported");
            assert!(sql.contains(expected), "{filter}: {sql}");
        }

        // The federated plan: the table's pre-federation rules rewrite it, the table accepts
        // the rewritten plan, and the SQL it would send carries the instant, not the zone.
        #[cfg(feature = "adbc-federation")]
        for (zoned_timestamps, expected) in [
            (
                Some(ZonedTimestamps::postgres()),
                "\"users\".\"ts\" >= CAST('2026-12-04T15:00:00+00:00' AS TIMESTAMP WITH TIME ZONE)",
            ),
            (
                None,
                "\"users\".\"ts\" AT TIME ZONE 'Asia/Seoul' >= '2026-12-05'",
            ),
        ] {
            use datafusion::datasource::provider_as_source;
            use datafusion::logical_expr::LogicalPlanBuilder;
            use datafusion::optimizer::{Optimizer, OptimizerContext};
            use datafusion::sql::unparser::Unparser;
            use datafusion_federation::sql::SQLExecutor;

            let table = Arc::new(table(zoned_timestamps));
            let plan = LogicalPlanBuilder::scan(
                "users",
                provider_as_source(Arc::clone(&table) as Arc<dyn TableProvider>),
                None,
            )
            .and_then(|plan| plan.filter(zoned.clone()))
            .and_then(LogicalPlanBuilder::build)
            .expect("plan the scan");
            let plan = Optimizer::with_rules(table.pre_federation_optimizer_rules())
                .optimize(plan, &OptimizerContext::new(), |_, _| {})
                .expect("rewrite the plan");
            assert!(table.can_execute_plan(&plan), "{plan}");
            let sql = Unparser::new(&PostgreSqlDialect {})
                .plan_to_sql(&plan)
                .expect("unparse the plan")
                .to_string();
            assert!(sql.contains(expected), "{sql}");
        }
    }

    /// The driver of a table without a dialect can be for any engine.
    #[cfg(feature = "adbc-federation")]
    #[test]
    fn array_comparison_without_a_dialect_is_not_federated() {
        use crate::sql::sql_provider_datafusion::federation::test_plans;

        let pool = Arc::new(MockDBPool {})
            as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
        let table = AdbcDBTable::new_with_schema(
            &pool,
            test_plans::schema(),
            TableReference::bare("t"),
            None,
            None,
            None,
            vec![],
        );
        test_plans::assert_is_not_taken_for_datafusion(&table, "adbc");
    }

    /// A table given the rule of `PostgreSQL`'s zoned timestamps and no dialect, as Spice
    /// builds an ADBC table on the `PostgreSQL` driver, writes the rule's SQL as the
    /// `PostgreSQL` table does, in a scan and in a federated plan. The local hour in a zone
    /// whose offset has changed is read through an `ARRAY[…]` of its offsets, which
    /// `DataFusion`'s default dialect writes as `[…]`, a syntax error to `PostgreSQL`. A table
    /// without the rule and without a dialect keeps the default dialect.
    #[test]
    fn a_table_with_the_postgres_rule_and_no_dialect_writes_postgres_sql() {
        use datafusion::functions::expr_fn::date_part;

        let timestamp =
            |zone: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, zone.map(Arc::from));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            timestamp(Some("UTC")),
            true,
        )]));
        let pool = Arc::new(MockDBPool {})
            as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
        let table = |dialect: Option<Arc<dyn Dialect + Send + Sync>>,
                     zoned: Option<ZonedTimestamps>| {
            AdbcDBTable::new_with_schema(
                &pool,
                Arc::clone(&schema),
                TableReference::bare("users"),
                dialect,
                zoned,
                #[cfg(feature = "adbc-federation")]
                None,
                #[cfg(feature = "adbc-federation")]
                vec![],
            )
        };
        let unset = table(None, Some(ZonedTimestamps::postgres()));
        let postgres = table(
            Some(Arc::new(PostgreSqlDialect {})),
            Some(ZonedTimestamps::postgres()),
        );
        // A table without the rule, or with the rule of a server that only speaks
        // PostgreSQL's protocol, keeps the default dialect.
        for (name, zoned) in [
            ("no rule", None),
            ("the default rule", Some(ZonedTimestamps::default())),
            (
                "CockroachDB's rule",
                Some(ZonedTimestamps::for_server(
                    "CockroachDB CCL v23.1.11 (x86_64-pc-linux-gnu, built 2023/09/27 01:53:43, go1.19.10)",
                )),
            ),
            (
                "Redshift's rule",
                Some(ZonedTimestamps::for_server(
                    "PostgreSQL 8.0.2 on i686-pc-linux-gnu, compiled by GCC gcc (GCC) 3.4.2 20041017 (Red Hat 3.4.2-6.fc3), Redshift 1.0.77467",
                )),
            ),
        ] {
            assert!(
                !table(None, zoned)
                    .base_table
                    .dialect_arc()
                    .use_array_keyword_for_array_literals(),
                "{name}"
            );
        }

        let hour_in_new_york = date_part(
            lit("hour"),
            cast(col("users.ts"), timestamp(Some("America/New_York"))),
        )
        .eq(lit(0));
        let scan_sql = |table: &AdbcDBTable<(), &'static dyn ToString>| {
            assert_eq!(
                table
                    .supports_filters_pushdown(&[&hour_in_new_york])
                    .expect("support"),
                [TableProviderFilterPushDown::Exact]
            );
            table
                .base_table
                .scan_to_sql(None, std::slice::from_ref(&hour_in_new_york), None)
                .expect("a filter that is supported")
        };
        let sql = scan_sql(&unset);
        assert!(sql.contains("ARRAY["), "{sql}");
        assert_eq!(sql, scan_sql(&postgres));

        // The federated plan is written in the dialect the table gives its executor.
        #[cfg(feature = "adbc-federation")]
        {
            use datafusion::datasource::provider_as_source;
            use datafusion::logical_expr::LogicalPlanBuilder;
            use datafusion::optimizer::{Optimizer, OptimizerContext};
            use datafusion::sql::unparser::Unparser;
            use datafusion_federation::sql::SQLExecutor;

            let federated_sql = |table: AdbcDBTable<(), &'static dyn ToString>| {
                let table = Arc::new(table);
                let plan = LogicalPlanBuilder::scan(
                    "users",
                    provider_as_source(Arc::clone(&table) as Arc<dyn TableProvider>),
                    None,
                )
                .and_then(|plan| plan.filter(hour_in_new_york.clone()))
                .and_then(LogicalPlanBuilder::build)
                .expect("plan the scan");
                let plan = Optimizer::with_rules(table.pre_federation_optimizer_rules())
                    .optimize(plan, &OptimizerContext::new(), |_, _| {})
                    .expect("rewrite the plan");
                assert!(table.can_execute_plan(&plan), "{plan}");
                Unparser::new(SQLExecutor::dialect(table.as_ref()).as_ref())
                    .plan_to_sql(&plan)
                    .expect("unparse the plan")
                    .to_string()
            };
            let sql = federated_sql(table(None, Some(ZonedTimestamps::postgres())));
            assert!(sql.contains("ARRAY["), "{sql}");
            assert_eq!(
                sql,
                federated_sql(table(
                    Some(Arc::new(PostgreSqlDialect {})),
                    Some(ZonedTimestamps::postgres())
                ))
            );
        }
    }
}
