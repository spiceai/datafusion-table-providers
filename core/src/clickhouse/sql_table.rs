use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::sql::unparser::dialect::Dialect;
use datafusion::sql::unparser::Unparser;
use std::fmt;
use std::fmt::Display;
use std::sync::Arc;

use datafusion::{
    arrow::datatypes::SchemaRef,
    datasource::TableProvider,
    error::Result as DataFusionResult,
    logical_expr::{Expr, TableProviderFilterPushDown, TableType},
};

use crate::sql::sql_provider_datafusion::{expr, plan_sql_scan, project_schema_safe, SqlExec};
use crate::util::zoned_timestamps::holds_at_time_zone;

use super::ClickHouseTable;

impl ClickHouseTable {
    fn build_sql(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<String> {
        let projected_schema = project_schema_safe(&self.schema, projection)?;

        let dialect: &dyn Dialect = &*self.dialect;

        let quote_identifier = |identifier: &str| match dialect.identifier_quote_style(identifier) {
            Some(quote) => format!("{quote}{identifier}{quote}"),
            None => identifier.to_string(),
        };

        let columns = projected_schema
            .fields()
            .iter()
            .map(|f| quote_identifier(f.name()))
            .collect::<Vec<_>>()
            .join(", ");

        let limit_expr = match limit {
            Some(limit) => format!("LIMIT {limit}"),
            None => String::new(),
        };

        let where_expr = if filters.is_empty() {
            String::new()
        } else {
            let unparser = Unparser::new(dialect);
            let filter_expr = filters
                .iter()
                .map(|f| unparser.expr_to_sql(f).map(|s| s.to_string()))
                .collect::<Result<Vec<String>, _>>()?;
            format!("WHERE {}", filter_expr.join(" AND "))
        };

        // Use table_expr (which handles parameterized views) instead of table_reference
        let table_expr = &self.table_expr;

        Ok(format!(
            "SELECT {columns} FROM {table_expr} {where_expr} {limit_expr}"
        ))
    }
}

#[async_trait]
impl TableProvider for ClickHouseTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        // `build_sql` writes the filters with this, so what it refuses is not pushed.
        let unparser = Unparser::new(self.dialect.as_ref());
        let filter_push_down: Vec<TableProviderFilterPushDown> = filters
            .iter()
            .map(|f| match expr::to_sql_with_engine(f, None) {
                Ok(_) if !holds_at_time_zone(f) && unparser.expr_to_sql(f).is_ok() => {
                    TableProviderFilterPushDown::Exact
                }
                _ => TableProviderFilterPushDown::Unsupported,
            })
            .collect();
        Ok(filter_push_down)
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
            |projection, sql_filters, limit| {
                let sql = self.build_sql(projection, sql_filters, limit)?;
                let exec = SqlExec::new(
                    projection,
                    &self.schema(),
                    self.pool.clone(),
                    sql,
                    Arc::clone(&self.dialect),
                )?;
                // This exec has no function support of its own, so physical filter pushdown
                // would write the filters kept out of its SQL back into it.
                let all_in_sql = sql_filters.len() == filters.len();
                Ok(Arc::new(
                    exec.with_allow_physical_filter_pushdown(all_in_sql),
                ))
            },
        )
    }
}

impl Display for ClickHouseTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ClickHouseTable {}", self.table_reference)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clickhouse::Arg;
    use crate::sql::db_connection_pool::{clickhousepool::ClickHouseConnectionPool, JoinPushDown};
    use clickhouse::Client;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::Constraints;
    use datafusion::common::TableReference;

    fn new_clickhouse_table(args: Option<Vec<(String, Arg)>>) -> ClickHouseTable {
        let pool = Arc::new(ClickHouseConnectionPool {
            client: Client::default(),
            join_push_down: JoinPushDown::AllowedFor("test".to_string()),
        });

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt32, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("revenue", DataType::Decimal128(18, 2), false),
        ]));

        ClickHouseTable::new(
            TableReference::parse_str("companies_param_view"),
            args,
            pool,
            schema,
            Constraints::default(),
        )
    }

    /// `ClickHouse` has another `timezone` function, which gives the name of a zone.
    #[test]
    fn at_time_zone_runs_in_datafusion() {
        use datafusion::{
            datasource::provider_as_source,
            logical_expr::LogicalPlanBuilder,
            prelude::{cast, col, lit},
        };
        use datafusion_federation::sql::SQLExecutor;

        let table = Arc::new(new_clickhouse_table(None));
        let time = cast(
            col("name"),
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Second, None),
        );
        let local = datafusion::functions::datetime::timezone().call(vec![lit("UTC"), time]);
        let provider: Arc<dyn TableProvider> = Arc::<ClickHouseTable>::clone(&table);
        for (filter, is_sent) in [
            (local.is_not_null(), false),
            (col("id").eq(lit(1_u32)), true),
        ] {
            let pushed =
                TableProvider::supports_filters_pushdown(&*table, &[&filter]).expect("asked");
            assert_eq!(pushed == [TableProviderFilterPushDown::Exact], is_sent);
            let plan =
                LogicalPlanBuilder::scan("t", provider_as_source(Arc::clone(&provider)), None)
                    .and_then(|scan| scan.filter(filter))
                    .and_then(LogicalPlanBuilder::build)
                    .expect("plan");
            assert_eq!(table.can_execute_plan(&plan), is_sent, "{plan}");
        }
    }

    /// `ClickHouse` has no `= ANY` over an array, and is not `DataFusion`.
    #[cfg(feature = "clickhouse-federation")]
    #[test]
    fn array_comparison_runs_in_datafusion() {
        use crate::sql::sql_provider_datafusion::federation::test_plans;

        let mut table = new_clickhouse_table(None);
        table.schema = test_plans::schema();
        test_plans::assert_is_not_taken_for_datafusion(&table, "clickhouse");

        // A filter that the scan accepts is one that it can write.
        let filter = test_plans::eq_any();
        let pushed = TableProvider::supports_filters_pushdown(&table, &[&filter]).expect("asked");
        assert_eq!(
            pushed == [TableProviderFilterPushDown::Exact],
            table.build_sql(None, &[filter], None).is_ok()
        );
    }

    #[test]
    fn test_build_sql_for_parameterized_view_has_no_nul_bytes() {
        let table = new_clickhouse_table(Some(vec![(
            "name".to_string(),
            Arg::String("Gizmo Corp.".to_string()),
        )]));

        let sql = table
            .build_sql(Some(&vec![0, 1, 2]), &[], None)
            .expect("build sql for parameterized view");

        assert!(
            !sql.contains('\0'),
            "ClickHouse SQL should not contain NUL bytes: {sql:?}"
        );
        assert!(
            sql.contains("FROM companies_param_view(name='Gizmo Corp.')"),
            "expected parameterized view expression in SQL: {sql}"
        );
    }

    #[test]
    fn test_build_sql_for_regular_table_has_no_nul_bytes() {
        let table = new_clickhouse_table(None);

        let sql = table
            .build_sql(Some(&vec![0, 2]), &[], Some(10))
            .expect("build sql for regular table");

        assert!(
            !sql.contains('\0'),
            "ClickHouse SQL should not contain NUL bytes: {sql:?}"
        );
        assert!(
            sql.contains("SELECT id") && sql.contains("revenue"),
            "expected projected columns in SQL: {sql}"
        );
    }
}
