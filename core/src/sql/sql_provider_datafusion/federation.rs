use crate::sql::db_connection_pool::{dbconnection::get_schema, JoinPushDown};
use async_trait::async_trait;
use datafusion::physical_expr::PhysicalExpr;
use datafusion_federation::sql::{
    RemoteTableRef, SQLExecutor, SQLFederationProvider, SQLTableSource,
};
use datafusion_federation::{FederatedTableProviderAdaptor, FederatedTableSource};
use futures::TryStreamExt;
use snafu::prelude::*;
use std::sync::Arc;

use crate::sql::sql_provider_datafusion::{
    get_stream, to_execution_error, SqlTable, UnableToGetSchemaSnafu,
};
use crate::util::supported_functions::contains_unsupported_functions;
use crate::util::zoned_timestamps::{holds_at_time_zone, ZonedTimestamps};
use datafusion::{
    arrow::datatypes::SchemaRef,
    common::{
        tree_node::{TreeNode, TreeNodeRecursion},
        TableReference,
    },
    error::{DataFusionError, Result as DataFusionResult},
    logical_expr::{Expr, LogicalPlan},
    optimizer::OptimizerRule,
    physical_plan::{stream::RecordBatchStreamAdapter, SendableRecordBatchStream},
    scalar::ScalarValue,
    sql::unparser::{dialect::Dialect, Unparser},
};

impl<T, P> SqlTable<T, P> {
    fn create_federated_table_source(self: Arc<Self>) -> Arc<dyn FederatedTableSource> {
        let table_reference = self.table_reference.clone();
        let schema = Arc::clone(&self.schema);
        let fed_provider = Arc::new(SQLFederationProvider::new(self));
        Arc::new(SQLTableSource::new_with_schema(
            fed_provider,
            RemoteTableRef::from(table_reference),
            schema,
        ))
    }

    /// Creates a federated table provider.
    ///
    /// # Errors
    ///
    /// This function currently never returns an error, but the Result type is kept for API compatibility.
    pub fn create_federated_table_provider(
        self: Arc<Self>,
    ) -> DataFusionResult<FederatedTableProviderAdaptor> {
        let table_source = Self::create_federated_table_source(Arc::clone(&self));
        Ok(FederatedTableProviderAdaptor::new_with_provider(
            table_source,
            self,
        ))
    }
}

#[async_trait]
impl<T, P> SQLExecutor for SqlTable<T, P> {
    fn name(&self) -> &str {
        self.name
    }

    fn compute_context(&self) -> Option<String> {
        match self.pool.join_push_down() {
            JoinPushDown::AllowedFor(context) => Some(context),
            // Don't return None here - it will cause incorrect federation with other providers of the same name that also have a compute_context of None.
            // Instead return a random string that will never match any other provider's context.
            JoinPushDown::Disallow => Some(format!("{}", std::ptr::from_ref(self) as usize)),
        }
    }

    /// The same dialect as the table's own scan, see [`SqlTable::dialect_arc`].
    fn dialect(&self) -> Arc<dyn Dialect> {
        self.dialect_arc()
    }

    fn can_execute_plan(&self, plan: &LogicalPlan) -> bool {
        // Default to not federating the plan if a [`FunctionSupport`] policy is
        // configured and the plan contains an unsupported function; otherwise
        // allow federation. Functions that can't be federated are left for
        // DataFusion to execute locally instead of being unparsed into remote SQL.
        //
        // Fail safe: if the support check itself errors, treat the plan as
        // containing unsupported functions (i.e. do not federate) so we never
        // unparse a plan the remote can't handle.
        //
        // The unparser is asked last, as it is the only check that writes SQL.
        !contains_what_only_datafusion_runs(plan)
            && self.function_support.as_ref().is_none_or(|func_supp| {
                !contains_unsupported_functions(plan, func_supp).unwrap_or(true)
            })
            && self
                .zoned_timestamps
                .as_ref()
                .is_none_or(|zoned| zoned.supports_plan(plan))
            && !holds_refused_array(plan, self.dialect().as_ref())
    }

    /// Runs on a whole candidate plan before [`Self::can_execute_plan`] sees it.
    fn pre_federation_optimizer_rules(&self) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
        self.zoned_timestamps
            .iter()
            .map(ZonedTimestamps::optimizer_rule)
            .collect()
    }

    /// Uses the same switch as the scan's own sort pushdown
    /// ([`SqlTable::with_allow_physical_sort_pushdown`]): an engine that orders
    /// rows as `DataFusion` would for one does so for the other.
    fn supports_sort_pushdown(&self) -> bool {
        self.allow_physical_sort_pushdown
    }

    fn execute(
        &self,
        query: &str,
        schema: SchemaRef,
        _filters: &[Arc<dyn PhysicalExpr>],
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let fut = get_stream(
            Arc::clone(&self.pool),
            query.to_string(),
            Arc::clone(&schema),
        );

        let stream = futures::stream::once(fut).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    async fn table_names(&self) -> DataFusionResult<Vec<String>> {
        Err(DataFusionError::NotImplemented(
            "table inference not implemented".to_string(),
        ))
    }

    async fn get_table_schema(&self, table_name: &str) -> DataFusionResult<SchemaRef> {
        let conn = self.pool.connect().await.map_err(to_execution_error)?;
        get_schema(conn, &TableReference::from(table_name))
            .await
            .context(UnableToGetSchemaSnafu)
            .map_err(to_execution_error)
    }
}

/// Whether `plan` holds something with no SQL that every engine reads: an `ASOF JOIN` has
/// another syntax in each engine that has one, the unparser refuses a `MATERIALIZED` CTE, and
/// for an `AT TIME ZONE` see [`holds_at_time_zone`].
///
/// A plan that cannot be walked counts as holding one, so it is not sent.
pub(crate) fn contains_what_only_datafusion_runs(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let walked = plan.apply_with_subqueries(|node| {
        found = matches!(
            node,
            LogicalPlan::AsOfJoin(_) | LogicalPlan::MaterializedCte(_)
        ) || node.expressions().iter().any(holds_at_time_zone);
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found || walked.is_err()
}

/// How each refusal of an array by the unparser starts. The `DataFusion` fork keeps this text
/// for this check and can change only what follows it.
const ARRAY_REFUSAL: &str = "= ANY or <> ALL over an array";

/// Whether the unparser can refuse `expr` with [`ARRAY_REFUSAL`]. This only selects the plans
/// that are worth writing as SQL to find out.
///
/// The list is that of the calls of `array_refusal` in `datafusion/sql/src/unparser` of the
/// `DataFusion` fork, and has to follow them when the pin moves. It was taken from revision
/// `a306d72166799ddefc08d7eb0374a71d1b88e60f`; the pinned revision can be older and refuse less. Refused in some engine
/// without a comparison beside them are `generate_series`, an empty array, and `array_has` and
/// `array_length` of a volatile argument. Every other refusal needs an `= ANY` or `<> ALL` over
/// an array in the plan, and both are calls of `array_eq_any`.
fn can_be_refused(expr: &Expr) -> bool {
    match expr {
        Expr::ScalarFunction(f) => match f.func.name() {
            "array_eq_any" | "array_has" | "array_length" | "generate_series" => true,
            "make_array" => f.args.is_empty(),
            _ => false,
        },
        // It can be empty or hold an empty array, and `UNNEST` of a NULL one is written as empty.
        Expr::Literal(value, _) => matches!(
            value,
            ScalarValue::List(_)
                | ScalarValue::LargeList(_)
                | ScalarValue::FixedSizeList(_)
                | ScalarValue::ListView(_)
                | ScalarValue::LargeListView(_)
        ),
        _ => false,
    }
}

/// Whether `plan` holds an array, or a comparison with one, that the unparser refuses to
/// write for `dialect`. A [`SQLExecutor`] calls this in its
/// [`can_execute_plan`](SQLExecutor::can_execute_plan) and does not federate such a plan, so
/// that `DataFusion` runs it. If it is federated, the query fails when its SQL is written.
///
/// Pass the dialect that the plan is written with, the one of [`SQLExecutor::dialect`]: with
/// another one the answer is about other SQL. `DefaultDialect` stands for `DataFusion` itself,
/// so an executor for any other engine without a dialect of its own uses
/// [`UnknownEngineDialect`](super::UnknownEngineDialect) for both.
///
/// The unparser decides this from the whole plan, so no check of one call can. Writing the SQL
/// is not cheap, so only a plan with a function or literal that the unparser can refuse is
/// written. Those are taken from the places where the unparser of the `DataFusion` fork
/// refuses an array. A refusal is known by the start of its message,
/// `= ANY or <> ALL over an array`, which the fork keeps for this check.
///
/// Other failures to write SQL do not count: the federation also asks about a node that has
/// no SQL on its own, such as an `Unnest`, and has it inside the plan above.
///
/// ```
/// use datafusion::error::{DataFusionError, Result};
/// use datafusion::logical_expr::{col, create_udf, Expr, LogicalPlanBuilder, Volatility};
/// use datafusion::sql::{sqlparser::ast, unparser::{dialect::Dialect, Unparser}};
/// use datafusion_table_providers::sql::sql_provider_datafusion::{
///     federation::holds_refused_array, UnknownEngineDialect,
/// };
/// # use datafusion::arrow::datatypes::DataType::Int64;
///
/// /// Refuses `generate_series`, as the dialect of `PostgreSQL` does.
/// struct NoSeries;
///
/// impl Dialect for NoSeries {
///     fn identifier_quote_style(&self, _: &str) -> Option<char> {
///         None
///     }
///
///     fn scalar_function_to_sql_overrides(
///         &self,
///         _: &Unparser,
///         name: &str,
///         _: &[Expr],
///     ) -> Result<Option<ast::Expr>> {
///         match name {
///             "generate_series" => Err(DataFusionError::NotImplemented(
///                 "= ANY or <> ALL over an array, or generate_series as an array".to_string(),
///             )),
///             _ => Ok(None),
///         }
///     }
/// }
///
/// # let run = std::sync::Arc::new(|_: &[_]| unreachable!());
/// # let series = create_udf("generate_series", vec![Int64], Int64, Volatility::Immutable, run);
/// let x = LogicalPlanBuilder::values(vec![vec![datafusion::logical_expr::lit(1_i64)]])?;
/// let plain = x.clone().project(vec![col("column1")])?.build()?;
/// let with_series = x.project(vec![series.call(vec![col("column1")])])?.build()?;
///
/// assert!(holds_refused_array(&with_series, &NoSeries));
/// assert!(!holds_refused_array(&plain, &NoSeries));
/// // The answer is that of the dialect.
/// assert!(!holds_refused_array(&with_series, &UnknownEngineDialect {}));
/// # Ok::<(), DataFusionError>(())
/// ```
pub fn holds_refused_array(plan: &LogicalPlan, dialect: &dyn Dialect) -> bool {
    let mut found = false;
    let walked = plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            found = expr.exists(|e| Ok(can_be_refused(e)))?;
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    (found || walked.is_err())
        && Unparser::new(dialect)
            .plan_to_sql(plan)
            .is_err_and(|e| e.to_string().contains(ARRAY_REFUSAL))
}

/// Plans that the tests of each executor share.
#[cfg(test)]
pub(crate) mod test_plans {
    use datafusion::{
        arrow::datatypes::{DataType, Field, Schema},
        logical_expr::{
            builder::LogicalTableSource, col, lit, ColumnarValue, LogicalPlanBuilder, Volatility,
        },
        prelude::create_udf,
    };

    use super::*;

    /// `x = ANY (a)`. The pinned `DataFusion` need not have `array_eq_any`.
    pub(crate) fn eq_any() -> Expr {
        create_udf(
            "array_eq_any",
            vec![DataType::new_list(DataType::Int64, true), DataType::Int64],
            DataType::Boolean,
            Volatility::Immutable,
            Arc::new(|_: &[ColumnarValue]| Err(DataFusionError::Internal("not run".to_string()))),
        )
        .call(vec![col("a"), col("x")])
    }

    pub(crate) fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("a", DataType::new_list(DataType::Int64, true), true),
        ]))
    }

    fn filtered(predicate: Expr) -> LogicalPlan {
        LogicalPlanBuilder::scan("t", Arc::new(LogicalTableSource::new(schema())), None)
            .and_then(|scan| scan.filter(predicate))
            .and_then(LogicalPlanBuilder::build)
            .expect("plan")
    }

    /// A dialect that says nothing about its engine's arrays.
    struct Silent;

    impl Dialect for Silent {
        fn identifier_quote_style(&self, _identifier: &str) -> Option<char> {
            None
        }
    }

    /// `DataFusion` refuses an array comparison for a dialect that says nothing about arrays,
    /// from the revision of the fork that has the refusal. `executor` has to do the same, and
    /// to federate a plan without one.
    pub(crate) fn assert_is_not_taken_for_datafusion(executor: &dyn SQLExecutor, name: &str) {
        let any = filtered(eq_any());
        assert_eq!(
            executor.can_execute_plan(&any),
            !holds_refused_array(&any, &Silent),
            "{name}: {any}"
        );
        let plain = filtered(col("x").gt(lit(1_i64)));
        assert!(executor.can_execute_plan(&plain), "{name}: {plain}");
    }
}

#[cfg(test)]
mod tests {
    use std::{any::Any, error::Error};

    use datafusion::{
        arrow::datatypes::{DataType, Field, Schema},
        common::DFSchema,
        logical_expr::{
            builder::LogicalTableSource, col, exists, lit, ColumnarValue, LogicalPlanBuilder,
            ScalarUDF, Volatility,
        },
        prelude::create_udf,
        sql::{sqlparser::ast, unparser::dialect::DefaultDialect},
    };

    use crate::{
        sql::{
            db_connection_pool::{dbconnection::DbConnection, DbConnectionPool, JoinPushDown},
            sql_provider_datafusion::expr::Engine,
        },
        util::supported_functions::FunctionSupport,
    };

    use super::*;

    struct MockConn;

    impl DbConnection<(), &'static dyn ToString> for MockConn {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }
    }

    struct MockDBPool;

    #[async_trait]
    impl DbConnectionPool<(), &'static dyn ToString> for MockDBPool {
        async fn connect(
            &self,
        ) -> Result<Box<dyn DbConnection<(), &'static dyn ToString>>, Box<dyn Error + Send + Sync>>
        {
            Ok(Box::new(MockConn))
        }

        fn join_push_down(&self) -> JoinPushDown {
            JoinPushDown::Disallow
        }
    }

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Utf8, true),
        ]))
    }

    fn test_table() -> SqlTable<(), &'static dyn ToString> {
        let pool = Arc::new(MockDBPool)
            as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
        let support = FunctionSupport::new(None, None, None).with_expression_support(Arc::new(
            |expr: &Expr, _: Option<&DFSchema>| {
                !matches!(expr, Expr::Like(like) if like.case_insensitive)
            },
        ));

        SqlTable::new_with_schema("test", &pool, schema(), "test", None)
            .with_function_support(Some(support))
    }

    fn scan_plan() -> LogicalPlan {
        let source = Arc::new(LogicalTableSource::new(schema()))
            as Arc<dyn datafusion::logical_expr::TableSource>;
        LogicalPlanBuilder::scan("test", source, None)
            .expect("scan")
            .build()
            .expect("build")
    }

    fn filter_plan(predicate: Expr) -> LogicalPlan {
        LogicalPlanBuilder::from(scan_plan())
            .filter(predicate)
            .expect("filter")
            .build()
            .expect("build")
    }

    #[test]
    fn case_insensitive_like_filter_is_not_federated() {
        let plan = filter_plan(col("val").ilike(lit("u%")));

        assert!(!SQLExecutor::can_execute_plan(&test_table(), &plan));
    }

    #[test]
    fn negated_case_insensitive_like_filter_is_not_federated() {
        let plan = filter_plan(col("val").not_ilike(lit("u%")));

        assert!(!SQLExecutor::can_execute_plan(&test_table(), &plan));
    }

    #[test]
    fn case_insensitive_like_projection_is_not_federated() {
        let plan = LogicalPlanBuilder::from(scan_plan())
            .project(vec![col("val").ilike(lit("u%")).alias("matched")])
            .expect("project")
            .build()
            .expect("build");

        assert!(!SQLExecutor::can_execute_plan(&test_table(), &plan));
    }

    #[test]
    fn ordinary_like_is_still_federated() {
        let plan = filter_plan(col("val").like(lit("u%")));

        assert!(SQLExecutor::can_execute_plan(&test_table(), &plan));
    }

    /// A call of the given name. The pinned `DataFusion` need not have `array_eq_any`.
    fn call(name: &str) -> Expr {
        let udf: ScalarUDF = create_udf(
            name,
            vec![DataType::Utf8],
            DataType::Boolean,
            Volatility::Immutable,
            Arc::new(|_: &[ColumnarValue]| Err(DataFusionError::Internal("not run".to_string()))),
        );
        udf.call(vec![col("val")])
    }

    /// A dialect that fails with `error` on calls of `name`. The pinned `DataFusion` does
    /// not refuse any array itself.
    struct Refusing {
        name: &'static str,
        error: &'static str,
    }

    impl Dialect for Refusing {
        fn identifier_quote_style(&self, _identifier: &str) -> Option<char> {
            None
        }

        fn scalar_function_to_sql_overrides(
            &self,
            _unparser: &Unparser,
            func_name: &str,
            _args: &[Expr],
        ) -> DataFusionResult<Option<ast::Expr>> {
            if func_name == self.name {
                return Err(DataFusionError::NotImplemented(self.error.to_string()));
            }
            Ok(None)
        }
    }

    fn table_refusing(
        name: &'static str,
        error: &'static str,
    ) -> SqlTable<(), &'static dyn ToString> {
        test_table().with_dialect(Arc::new(Refusing { name, error }))
    }

    const REFUSED: &str = "= ANY or <> ALL over an array of arrays";
    const REFUSED_FOR_ORIGIN: &str = "= ANY or <> ALL over an array that is made with array_has, \
        which can return another array in the engine that this SQL is for";

    #[test]
    fn array_comparison_the_unparser_refuses_is_not_federated() {
        let filter = filter_plan(call("array_eq_any"));
        let negated = filter_plan(!call("array_eq_any"));
        let in_subquery = filter_plan(exists(Arc::new(filter.clone())));

        for error in [REFUSED, REFUSED_FOR_ORIGIN] {
            let table = table_refusing("array_eq_any", error);
            for plan in [&filter, &negated, &in_subquery] {
                assert!(
                    !SQLExecutor::can_execute_plan(&table, plan),
                    "{error}: {plan}"
                );
            }
        }
    }

    #[test]
    fn array_comparison_the_unparser_writes_is_federated() {
        let plan = filter_plan(call("array_eq_any"));
        let table = test_table().with_dialect(Arc::new(DefaultDialect {}));

        assert!(SQLExecutor::can_execute_plan(&table, &plan));
    }

    #[test]
    fn array_with_no_sql_for_another_reason_is_federated() {
        let plan = filter_plan(call("generate_series"));
        let table = table_refusing("generate_series", "Unsupported operator: Unnest");

        assert!(SQLExecutor::can_execute_plan(&table, &plan));
    }

    /// What the unparser refuses for `PostgreSQL` without a comparison beside it.
    #[test]
    fn array_the_unparser_refuses_without_a_comparison_is_not_federated() {
        const REFUSED_ALONE: &str = "= ANY or <> ALL over an array, or generate_series as an \
            array in PostgreSQL, which returns a row for each element";

        for name in ["generate_series", "array_has", "array_length"] {
            let table = table_refusing(name, REFUSED_ALONE);
            let refused = filter_plan(call(name));
            assert!(
                !SQLExecutor::can_execute_plan(&table, &refused),
                "{refused}"
            );
            let plain = filter_plan(col("id").gt(lit(1)));
            assert!(SQLExecutor::can_execute_plan(&table, &plain), "{plain}");
        }
    }

    /// The simplifier makes a literal of `[]`, and another array literal can hold one.
    #[test]
    fn empty_array_can_be_refused() {
        let element = DataType::Int32;
        let empty = ScalarValue::List(ScalarValue::new_list_nullable(&[], &element));
        let make_array = |args: Vec<Expr>| {
            let types = vec![DataType::Int32; args.len()];
            create_udf(
                "make_array",
                types,
                DataType::new_list(DataType::Int32, true),
                Volatility::Immutable,
                Arc::new(|_: &[ColumnarValue]| {
                    Err(DataFusionError::Internal("not run".to_string()))
                }),
            )
            .call(args)
        };

        assert!(can_be_refused(&lit(empty)));
        assert!(can_be_refused(&make_array(vec![])));
        assert!(!can_be_refused(&make_array(vec![col("id")])));
        assert!(!can_be_refused(&lit(1)));
    }

    /// No engine is `DataFusion` unless the table is told so.
    #[test]
    fn array_comparison_for_an_engine_without_a_dialect_is_not_federated() {
        let pool = Arc::new(MockDBPool)
            as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
        for engine in [None, Some(Engine::Spark), Some(Engine::ODBC)] {
            let table = SqlTable::new_with_schema("t", &pool, test_plans::schema(), "t", engine);
            test_plans::assert_is_not_taken_for_datafusion(&table, &format!("{engine:?}"));
            if let Some(engine) = engine {
                test_plans::assert_is_not_taken_for_datafusion(
                    &table.with_dialect(engine.dialect()),
                    &format!("the dialect of {engine:?}"),
                );
            }
        }
    }

    /// Only a plan with something the unparser can refuse is asked about.
    #[test]
    fn plan_without_an_array_comparison_is_federated() {
        let plan = filter_plan(call("another_function"));

        assert!(SQLExecutor::can_execute_plan(
            &table_refusing("another_function", REFUSED),
            &plan
        ));
    }

    /// A federated scan takes a sort exactly when the table's own scan does: an
    /// engine whose `ORDER BY` the table keeps away from its scan (`ScyllaDB`
    /// turns the switch off) must not receive one through federation either.
    #[test]
    fn federated_sort_pushdown_follows_the_scans_switch() {
        assert!(SQLExecutor::supports_sort_pushdown(&test_table()));
        assert!(!SQLExecutor::supports_sort_pushdown(
            &test_table().with_allow_physical_sort_pushdown(false)
        ));
    }
}
