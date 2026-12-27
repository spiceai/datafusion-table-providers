//! # SQL DataFusion TableProvider
//!
//! This module implements a SQL TableProvider for DataFusion.
//!
//! This is used as a fallback if the `datafusion-federation` optimizer is not enabled.

use crate::{
    sql::db_connection_pool::{
        self,
        dbconnection::{get_schema, query_arrow},
        DbConnectionPool,
    },
    util::{
        supported_functions::FunctionSupport,
        zoned_timestamps::{holds_at_time_zone, ZonedTimestamps},
    },
};
use async_trait::async_trait;
use datafusion::{
    catalog::Session,
    common::{Constraints, DFSchema},
    sql::sqlparser::{
        dialect::GenericDialect,
        keywords::Keyword,
        tokenizer::{Token, Tokenizer, Whitespace},
    },
    sql::unparser::{
        dialect::{DefaultDialect, Dialect},
        Unparser,
    },
};
use expr::Engine;
use futures::TryStreamExt;
use snafu::prelude::*;
use std::fmt::Display;
use std::{fmt, sync::Arc};

use datafusion::{
    arrow::datatypes::SchemaRef,
    common::TableReference,
    config::ConfigOptions,
    datasource::TableProvider,
    error::{DataFusionError, Result as DataFusionResult},
    execution::TaskContext,
    logical_expr::{Expr, TableProviderFilterPushDown, TableType},
    physical_expr::{EquivalenceProperties, PhysicalSortExpr},
    physical_plan::{
        execution_plan::{Boundedness, EmissionType},
        filter_pushdown::{
            ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
        },
        sort_pushdown::SortOrderPushdownResult,
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        SendableRecordBatchStream,
    },
};

pub mod expr;
#[cfg(feature = "federation")]
pub mod federation;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Unable to get a DB connection from the pool: {source}"))]
    UnableToGetConnectionFromPool { source: db_connection_pool::Error },

    #[snafu(display("Unable to get schema: {source}"))]
    UnableToGetSchema {
        source: db_connection_pool::dbconnection::Error,
    },

    #[snafu(display("Unable to generate SQL: {source}"))]
    UnableToGenerateSQL { source: expr::Error },

    #[snafu(display("Unable to generate SQL: {source}"))]
    UnableToGenerateSQLDataFusion { source: DataFusionError },
}

impl From<Error> for DataFusionError {
    fn from(e: Error) -> Self {
        DataFusionError::External(Box::new(e))
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub struct SqlTable<T: 'static, P: 'static> {
    name: &'static str,
    pool: Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
    schema: SchemaRef,
    pub table_reference: TableReference,
    engine: Option<Engine>,
    pub(crate) dialect: Option<Arc<dyn Dialect + Send + Sync>>,
    constraints: Option<Constraints>,
    pub(crate) function_support: Option<FunctionSupport>,
    zoned_timestamps: Option<ZonedTimestamps>,
    allow_physical_filter_pushdown: bool,
    allow_physical_sort_pushdown: bool,
}

impl<T, P> std::fmt::Debug for SqlTable<T, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlTable")
            .field("name", &self.name)
            .field("table_reference", &self.table_reference)
            .field("schema", &self.schema)
            .field("engine", &self.engine)
            .field("dialect", &self.dialect.is_some())
            .field("constraints", &self.constraints)
            .field("function_support", &self.function_support)
            .finish_non_exhaustive()
    }
}

impl<T, P> SqlTable<T, P> {
    /// Creates a new SQL table.
    ///
    /// # Errors
    ///
    /// Returns an error if the schema cannot be retrieved from the database.
    pub async fn new(
        name: &'static str,
        pool: &Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
        table_reference: impl Into<TableReference>,
        engine: Option<expr::Engine>,
    ) -> Result<Self> {
        let table_reference = table_reference.into();
        let conn = pool
            .connect()
            .await
            .context(UnableToGetConnectionFromPoolSnafu)?;

        let schema = get_schema(conn, &table_reference)
            .await
            .context(UnableToGetSchemaSnafu)?;

        Ok(Self::new_with_schema(
            name,
            pool,
            schema,
            table_reference,
            engine,
        ))
    }

    pub fn new_with_schema(
        name: &'static str,
        pool: &Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
        schema: impl Into<SchemaRef>,
        table_reference: impl Into<TableReference>,
        engine: Option<expr::Engine>,
    ) -> Self {
        Self {
            name,
            pool: Arc::clone(pool),
            schema: schema.into(),
            table_reference: table_reference.into(),
            dialect: pool.dialect(),
            constraints: None,
            function_support: None,
            // `PostgreSQL` has no timestamp with a zone of its own, so nothing that names one
            // is sent unless the caller says how. This takes sessions in UTC, which
            // `PostgresConnectionPool` sets: they compare a `timestamp` with a `timestamptz`.
            zoned_timestamps: matches!(engine, Some(Engine::Postgres))
                .then(ZonedTimestamps::default),
            engine,
            allow_physical_filter_pushdown: true,
            allow_physical_sort_pushdown: true,
        }
    }

    #[must_use]
    pub fn with_function_support(mut self, function_support: Option<FunctionSupport>) -> Self {
        self.function_support = function_support;
        self
    }

    /// Sends the engine only the timestamps in a named zone that `zoned_timestamps` allows,
    /// in the form it gives them. `None` sends every one as the dialect writes it.
    #[must_use]
    pub fn with_zoned_timestamps(mut self, zoned_timestamps: Option<ZonedTimestamps>) -> Self {
        self.zoned_timestamps = zoned_timestamps;
        self
    }

    /// The form of a scan filter to write in SQL, or `None` to keep it local.
    fn filter_to_push(&self, filter: &Expr) -> Option<Expr> {
        let filter = match &self.zoned_timestamps {
            Some(zoned) => {
                zoned.rewrite_filter(filter, &DFSchema::try_from(self.schema()).ok()?)?
            }
            None => filter.clone(),
        };
        (!holds_at_time_zone(&filter)).then_some(filter)
    }

    #[must_use]
    pub fn with_constraints_opt(mut self, constraints: Option<Constraints>) -> Self {
        self.constraints = constraints;
        self
    }

    #[must_use]
    pub fn with_constraints(mut self, constraints: Constraints) -> Self {
        self.constraints = Some(constraints);
        self
    }

    /// Disables physical-level filter pushdown on the underlying `SqlExec`.
    ///
    /// When set to `false`, physical filters (`FilterExec` predicates) will NOT
    /// be absorbed into the generated SQL. This is required for databases with
    /// limited query-language support (e.g. ScyllaDB/CQL) where the logical-level
    /// `TableProvider::supports_filters_pushdown` intentionally rejects filters.
    #[must_use]
    pub fn with_allow_physical_filter_pushdown(mut self, allow: bool) -> Self {
        self.allow_physical_filter_pushdown = allow;
        self
    }

    /// Disables physical-level sort pushdown on the underlying `SqlExec`.
    ///
    /// When set to `false`, a `SortExec` above the scan will NOT be absorbed into
    /// the generated SQL as an `ORDER BY`, and the sort is performed by DataFusion
    /// instead. This is required for query languages that cannot order an arbitrary
    /// scan: CQL (ScyllaDB/Cassandra) accepts `ORDER BY` only when the partition key
    /// is restricted by `=` or `IN`, and rejects the statement otherwise.
    #[must_use]
    pub fn with_allow_physical_sort_pushdown(mut self, allow: bool) -> Self {
        self.allow_physical_sort_pushdown = allow;
        self
    }

    pub fn scan_to_sql(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<String> {
        let projected_schema = project_schema_safe(&self.schema, projection)
            .context(UnableToGenerateSQLDataFusionSnafu)?;

        let dialect = self.dialect_arc();

        // Only quote when dialect has identifier. Note: `char::default()` is '\0' (which we don't want).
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
            let unparser = Unparser::new(dialect.as_ref());
            let filter_expr = filters
                .iter()
                .map(|f| {
                    let filter = self.filter_to_push(f).ok_or_else(|| {
                        DataFusionError::Plan(format!("The source cannot evaluate the filter {f}"))
                    })?;
                    unparser.expr_to_sql(&filter).map(|s| s.to_string())
                })
                .collect::<std::result::Result<Vec<String>, DataFusionError>>()
                .context(UnableToGenerateSQLDataFusionSnafu)?;
            format!("WHERE {}", filter_expr.join(" AND "))
        };

        let table_expr = match &self.table_reference {
            TableReference::Full {
                catalog,
                schema,
                table,
            } => format!(
                "{}.{}.{}",
                quote_identifier(catalog),
                quote_identifier(schema),
                quote_identifier(table)
            ),
            TableReference::Partial { schema, table } => {
                format!("{}.{}", quote_identifier(schema), quote_identifier(table))
            }
            TableReference::Bare { table } => quote_identifier(table),
        };

        let mut sql = format!("SELECT {columns} FROM {table_expr}");
        if !where_expr.is_empty() {
            sql.push(' ');
            sql.push_str(&where_expr);
        }
        if !limit_expr.is_empty() {
            sql.push(' ');
            sql.push_str(&limit_expr);
        }

        Ok(sql)
    }

    fn create_physical_plan(
        &self,
        projection: Option<&[usize]>,
        sql: String,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let exec = SqlExec::new(
            projection,
            &self.schema(),
            Arc::clone(&self.pool),
            sql,
            self.dialect_arc(),
        )?
        .with_function_support(self.function_support.clone())
        .with_zoned_timestamps(self.zoned_timestamps.clone())
        .with_allow_physical_filter_pushdown(self.allow_physical_filter_pushdown)
        .with_allow_physical_sort_pushdown(self.allow_physical_sort_pushdown);
        Ok(Arc::new(exec))
    }

    #[must_use]
    pub fn with_dialect(self, dialect: Arc<dyn Dialect + Send + Sync>) -> Self {
        Self {
            dialect: Some(dialect),
            ..self
        }
    }

    #[must_use]
    pub fn name(&self) -> &'static str {
        self.name
    }

    #[must_use]
    pub fn clone_pool(&self) -> Arc<dyn DbConnectionPool<T, P> + Send + Sync> {
        Arc::clone(&self.pool)
    }

    #[cfg(any(
        feature = "adbc",
        feature = "duckdb",
        feature = "mysql",
        feature = "sqlite"
    ))]
    pub(crate) fn function_support(&self) -> Option<FunctionSupport> {
        self.function_support.clone()
    }

    /// See [`Self::with_zoned_timestamps`].
    #[cfg(feature = "adbc")]
    pub(crate) fn zoned_timestamps(&self) -> Option<ZonedTimestamps> {
        self.zoned_timestamps.clone()
    }

    /// Returns a cloneable Arc of the dialect for passing to SqlExec, [`UnknownEngineDialect`]
    /// if the table and its pool have none.
    pub fn dialect_arc(&self) -> Arc<dyn Dialect + Send + Sync> {
        match &self.dialect {
            Some(dialect) => Arc::clone(dialect),
            None => Arc::new(UnknownEngineDialect {}),
        }
    }
}

/// The dialect for an engine that has none of its own here. It writes the SQL of
/// [`DefaultDialect`], but does not say that the engine is `DataFusion`: `DefaultDialect`
/// allows every `= ANY` and `<> ALL` over an array, and another engine can have another result
/// for one, or no such comparison.
///
/// Everything but the quoting is left to the defaults of [`Dialect`], which claim nothing
/// about the engine. Give a table [`DefaultDialect`] only when `DataFusion` runs its SQL.
#[derive(Debug, Default, Clone, Copy)]
pub struct UnknownEngineDialect {}

impl Dialect for UnknownEngineDialect {
    fn identifier_quote_style(&self, identifier: &str) -> Option<char> {
        DefaultDialect {}.identifier_quote_style(identifier)
    }
}

#[async_trait]
impl<T, P> TableProvider for SqlTable<T, P> {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn constraints(&self) -> Option<&Constraints> {
        self.constraints.as_ref()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        let dialect = self.dialect_arc();
        let unparser = Unparser::new(dialect.as_ref());

        // A filter here resolves against the table's own schema, which is also
        // what carries the source-declared column metadata a per-call check may
        // need. `None` would be safe but pessimistic: a check that refuses on an
        // unknown type would drop every such filter from the pushdown.
        let scope = datafusion::common::DFSchema::try_from(self.schema()).ok();

        let filter_push_down: Vec<TableProviderFilterPushDown> = filters
            .iter()
            .map(|f| {
                // Expressions containing subqueries or outer references must not be
                // pushed down. Subqueries are handled at the plan level and may
                // reference tables in other databases not accessible from this
                // connection. Outer references refer to columns from an enclosing
                // query that the table provider cannot resolve.
                if expr::expr_contains_subquery_or_outer_ref(f).unwrap_or(true) {
                    return TableProviderFilterPushDown::Unsupported;
                }
                // Respect the configured function-support policy. A filter that
                // references a scalar/aggregate/window function the target engine
                // cannot execute must not be pushed down.
                if self
                    .function_support
                    .as_ref()
                    .is_some_and(|func_support| !func_support.supports(f, scope.as_ref()))
                {
                    return TableProviderFilterPushDown::Unsupported;
                }
                // Use the same Unparser that scan_to_sql() uses for actual SQL
                // generation, so the capability check matches what can really
                // be converted to SQL for the target dialect.
                match self
                    .filter_to_push(f)
                    .map(|filter| unparser.expr_to_sql(&filter))
                {
                    Some(Ok(_)) => TableProviderFilterPushDown::Exact,
                    _ => TableProviderFilterPushDown::Unsupported,
                }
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
            |projection, filters, limit| {
                let sql = self.scan_to_sql(projection, filters, limit)?;
                self.create_physical_plan(projection, sql)
            },
        )
    }
}

/// Plans a scan of `provider` whose SQL holds only the filters `provider` accepts as
/// `Exact` pushdown.
///
/// `plan_sql` plans the SQL scan for a projection, filters and limit. When `provider`
/// refuses some of `filters`, `plan_sql` gets no projection, the accepted filters and no
/// limit, and the refused filters, `projection` and `limit` are applied above its plan.
///
/// A scan can be handed filters its caller never offered to
/// [`TableProvider::supports_filters_pushdown`], or ones the optimizer changed after it
/// did (constant folding runs on a scan's filters). A filter the check refuses must not
/// be written into the SQL, because the engine may read it differently.
pub fn plan_sql_scan(
    provider: &dyn TableProvider,
    state: &dyn Session,
    projection: Option<&[usize]>,
    filters: &[Expr],
    limit: Option<usize>,
    plan_sql: impl FnOnce(
        Option<&[usize]>,
        &[Expr],
        Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>>,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let (in_sql, local) = split_scan_filters(provider, filters)?;
    if local.is_empty() {
        return plan_sql(projection, filters, limit);
    }
    let plan = plan_sql(None, &in_sql, None)?;
    apply_local_filters(state, plan, &provider.schema(), projection, &local, limit)
}

/// Splits a scan's `filters` into the ones `provider` accepts as `Exact` pushdown and the
/// rest.
fn split_scan_filters(
    provider: &dyn TableProvider,
    filters: &[Expr],
) -> DataFusionResult<(Vec<Expr>, Vec<Expr>)> {
    let support = provider.supports_filters_pushdown(&filters.iter().collect::<Vec<_>>())?;
    if support.len() != filters.len() {
        return Err(DataFusionError::Internal(format!(
            "pushdown support answered for {} of {} scan filters",
            support.len(),
            filters.len()
        )));
    }
    let mut in_sql = Vec::new();
    let mut local = Vec::new();
    for (filter, support) in filters.iter().zip(support) {
        if support == TableProviderFilterPushDown::Exact {
            in_sql.push(filter.clone());
        } else {
            local.push(filter.clone());
        }
    }
    Ok((in_sql, local))
}

/// Applies `local` filters to `plan`, a scan of every column of `schema`, then the scan's
/// `projection` and `limit`.
fn apply_local_filters(
    state: &dyn Session,
    plan: Arc<dyn ExecutionPlan>,
    schema: &SchemaRef,
    projection: Option<&[usize]>,
    local: &[Expr],
    limit: Option<usize>,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let mut plan = plan;
    // A scan's filters can name a column with its table; the scanned schema has none.
    let local = datafusion::logical_expr::expr_rewriter::unnormalize_cols(local.iter().cloned());
    if let Some(predicate) = datafusion::logical_expr::utils::conjunction(local) {
        let df_schema = datafusion::common::DFSchema::try_from(Arc::clone(schema))?;
        let predicate = state.create_physical_expr(predicate, &df_schema)?;
        plan = Arc::new(datafusion::physical_plan::filter::FilterExec::try_new(
            predicate, plan,
        )?);
    }
    if let Some(projection) = projection {
        let columns = projection
            .iter()
            .map(|&index| {
                let field = schema.fields().get(index).ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "projection index {index} is out of range for a table with {} columns",
                        schema.fields().len()
                    ))
                })?;
                let column: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
                    datafusion::physical_expr::expressions::Column::new(field.name(), index),
                );
                Ok((column, field.name().clone()))
            })
            .collect::<DataFusionResult<Vec<_>>>()?;
        plan = Arc::new(
            datafusion::physical_plan::projection::ProjectionExec::try_new(columns, plan)?,
        );
    }
    if let Some(limit) = limit {
        plan = Arc::new(datafusion::physical_plan::limit::GlobalLimitExec::new(
            Arc::new(
                datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec::new(plan),
            ),
            0,
            Some(limit),
        ));
    }
    Ok(plan)
}

impl<T, P> Display for SqlTable<T, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SqlTable {}", self.name)
    }
}

pub fn project_schema_safe(
    schema: &SchemaRef,
    projection: Option<&[usize]>,
) -> DataFusionResult<SchemaRef> {
    let schema = match projection {
        Some(columns) => {
            if columns.is_empty() {
                Arc::clone(schema)
            } else {
                Arc::new(schema.project(columns)?)
            }
        }
        None => Arc::clone(schema),
    };
    Ok(schema)
}

pub struct SqlExec<T, P> {
    projected_schema: SchemaRef,
    pool: Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
    sql: String,
    properties: Arc<PlanProperties>,
    dialect: Arc<dyn Dialect + Send + Sync>,
    function_support: Option<FunctionSupport>,
    zoned_timestamps: Option<ZonedTimestamps>,
    allow_physical_filter_pushdown: bool,
    allow_physical_sort_pushdown: bool,
}

impl<T, P> Clone for SqlExec<T, P> {
    fn clone(&self) -> Self {
        Self {
            projected_schema: Arc::clone(&self.projected_schema),
            pool: Arc::clone(&self.pool),
            sql: self.sql.clone(),
            properties: self.properties.clone(),
            dialect: Arc::clone(&self.dialect),
            function_support: self.function_support.clone(),
            zoned_timestamps: self.zoned_timestamps.clone(),
            allow_physical_filter_pushdown: self.allow_physical_filter_pushdown,
            allow_physical_sort_pushdown: self.allow_physical_sort_pushdown,
        }
    }
}

impl<T, P> SqlExec<T, P> {
    pub fn new(
        projection: Option<&[usize]>,
        schema: &SchemaRef,
        pool: Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
        sql: String,
        dialect: Arc<dyn Dialect + Send + Sync>,
    ) -> DataFusionResult<Self> {
        let projected_schema = project_schema_safe(schema, projection)?;

        Ok(Self {
            projected_schema: Arc::clone(&projected_schema),
            pool,
            sql,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(projected_schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            dialect,
            function_support: None,
            zoned_timestamps: None,
            allow_physical_filter_pushdown: true,
            allow_physical_sort_pushdown: true,
        })
    }

    /// Applies the same expression and function policy used for logical filter
    /// admission to physical filters before they are absorbed into remote SQL.
    #[must_use]
    pub fn with_function_support(mut self, function_support: Option<FunctionSupport>) -> Self {
        self.function_support = function_support;
        self
    }

    /// See [`SqlTable::with_zoned_timestamps`].
    #[must_use]
    pub fn with_zoned_timestamps(mut self, zoned_timestamps: Option<ZonedTimestamps>) -> Self {
        self.zoned_timestamps = zoned_timestamps;
        self
    }

    /// Disables physical-level filter pushdown (`handle_child_pushdown_result`).
    ///
    /// When set to `false`, this `SqlExec` will reject all physical filter
    /// pushdown requests, keeping filters as `FilterExec` nodes above the scan.
    /// This is required for databases with limited SQL/query-language support
    /// (e.g. ScyllaDB/CQL) where the logical-level `TableProvider::supports_filters_pushdown`
    /// intentionally rejects certain filters.
    #[must_use]
    pub fn with_allow_physical_filter_pushdown(mut self, allow: bool) -> Self {
        self.allow_physical_filter_pushdown = allow;
        self
    }

    /// Returns whether physical-level filter pushdown is enabled.
    #[must_use]
    pub fn allow_physical_filter_pushdown(&self) -> bool {
        self.allow_physical_filter_pushdown
    }

    /// Disables physical-level sort pushdown (`try_pushdown_sort`).
    ///
    /// When set to `false`, this `SqlExec` will reject sort pushdown requests, so
    /// the `SortExec` above it is kept and DataFusion performs the sort. This is
    /// required for query languages that cannot order an arbitrary scan: CQL
    /// (ScyllaDB/Cassandra) accepts `ORDER BY` only when the partition key is
    /// restricted by `=` or `IN`, and rejects the statement otherwise.
    #[must_use]
    pub fn with_allow_physical_sort_pushdown(mut self, allow: bool) -> Self {
        self.allow_physical_sort_pushdown = allow;
        self
    }

    /// Returns whether physical-level sort pushdown is enabled.
    #[must_use]
    pub fn allow_physical_sort_pushdown(&self) -> bool {
        self.allow_physical_sort_pushdown
    }

    #[must_use]
    pub fn clone_pool(&self) -> Arc<dyn DbConnectionPool<T, P> + Send + Sync> {
        Arc::clone(&self.pool)
    }

    pub fn sql(&self) -> Result<String> {
        Ok(self.sql.clone())
    }

    fn dialect(&self) -> &(dyn Dialect + Send + Sync) {
        self.dialect.as_ref()
    }
}

impl<T, P> std::fmt::Debug for SqlExec<T, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let sql = self.sql().unwrap_or_default();
        write!(f, "SqlExec sql={sql}")
    }
}

impl<T, P> DisplayAs for SqlExec<T, P> {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> std::fmt::Result {
        let sql = self.sql().unwrap_or_default();
        write!(f, "SqlExec sql={sql}")
    }
}

/// Convert a `PhysicalExpr` to a logical `Expr` for use with the Unparser.
/// Returns `None` if the expression cannot be safely converted.
fn physical_expr_to_logical_expr(
    expr: &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
) -> Option<Expr> {
    use datafusion::physical_expr::expressions::{
        BinaryExpr, CastExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, Literal, NegativeExpr,
        NotExpr,
    };

    if let Some(col) = expr.downcast_ref::<Column>() {
        return Some(Expr::Column(datafusion::common::Column::new_unqualified(
            col.name(),
        )));
    }

    if let Some(lit) = expr.downcast_ref::<Literal>() {
        return Some(Expr::Literal(lit.value().clone(), None));
    }

    if let Some(bin) = expr.downcast_ref::<BinaryExpr>() {
        let left = physical_expr_to_logical_expr(bin.left())?;
        let right = physical_expr_to_logical_expr(bin.right())?;
        return Some(Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(
            Box::new(left),
            *bin.op(),
            Box::new(right),
        )));
    }

    if let Some(not) = expr.downcast_ref::<NotExpr>() {
        let inner = physical_expr_to_logical_expr(not.arg())?;
        return Some(Expr::Not(Box::new(inner)));
    }

    if let Some(is_null) = expr.downcast_ref::<IsNullExpr>() {
        let inner = physical_expr_to_logical_expr(is_null.arg())?;
        return Some(Expr::IsNull(Box::new(inner)));
    }

    if let Some(is_not_null) = expr.downcast_ref::<IsNotNullExpr>() {
        let inner = physical_expr_to_logical_expr(is_not_null.arg())?;
        return Some(Expr::IsNotNull(Box::new(inner)));
    }

    if let Some(neg) = expr.downcast_ref::<NegativeExpr>() {
        let inner = physical_expr_to_logical_expr(neg.arg())?;
        return Some(Expr::Negative(Box::new(inner)));
    }

    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        let inner = physical_expr_to_logical_expr(cast.expr())?;
        return Some(Expr::Cast(datafusion::logical_expr::Cast::new(
            Box::new(inner),
            cast.cast_type().clone(),
        )));
    }

    if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
        let value = physical_expr_to_logical_expr(in_list.expr())?;
        let list: Option<Vec<Expr>> = in_list
            .list()
            .iter()
            .map(physical_expr_to_logical_expr)
            .collect();
        let list = list?;
        return Some(Expr::InList(datafusion::logical_expr::expr::InList::new(
            Box::new(value),
            list,
            in_list.negated(),
        )));
    }

    None
}

/// Convert a `PhysicalExpr` to a SQL string fragment for filter pushdown,
/// using the Unparser with the given dialect for correct identifier quoting
/// and operator support.
/// Returns `None` if the expression cannot be safely converted.
fn physical_expr_to_sql(
    expr: &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
    dialect: &dyn Dialect,
    function_support: Option<&FunctionSupport>,
    zoned_timestamps: Option<&ZonedTimestamps>,
    schema: &SchemaRef,
) -> Option<String> {
    let logical_expr = physical_expr_to_logical_expr(expr)?;
    if function_support.is_some_and(|support| !support.supports(&logical_expr, None)) {
        return None;
    }
    let logical_expr = match zoned_timestamps {
        Some(zoned) => {
            let schema = DFSchema::try_from(Arc::clone(schema)).ok()?;
            zoned.rewrite_filter(&logical_expr, &schema)?
        }
        None => logical_expr,
    };
    let unparser = Unparser::new(dialect);
    unparser
        .expr_to_sql(&logical_expr)
        .ok()
        .map(|e| e.to_string())
}

/// The top-level clause keywords of a query that [`SqlTable::scan_to_sql`] built and [`SqlExec`]
/// extended (`WHERE`, `GROUP`, `HAVING`, `ORDER`, `LIMIT`), with the byte offset of each. A keyword
/// inside a string literal, a quoted name or parentheses is not a clause, so the offsets come from
/// the tokenizer. `None` if the query does not tokenize, or if it holds a backslash: some engines
/// read `\'` inside a literal as a quote and others as the end of the literal, so the tokenizer
/// cannot tell where such a literal ends. Also `None` if the tokenizer finds a comment: the SQL
/// written here holds none, and engines differ on where a comment starts (`--x` is a comment for
/// most of them and two minus signs for MySQL).
fn clause_keywords(sql: &str) -> Option<Vec<(Keyword, usize)>> {
    if sql.contains('\\') {
        return None;
    }
    let tokens = Tokenizer::new(&GenericDialect {}, sql)
        .tokenize_with_location()
        .ok()?;
    let line_starts: Vec<usize> = std::iter::once(0)
        .chain(sql.match_indices('\n').map(|(at, _)| at + 1))
        .collect();
    let mut depth = 0usize;
    let mut clauses = Vec::new();
    for token in tokens {
        match &token.token {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            Token::Whitespace(
                Whitespace::SingleLineComment { .. } | Whitespace::MultiLineComment(_),
            ) => return None,
            Token::Word(word)
                if depth == 0
                    && word.quote_style.is_none()
                    && matches!(
                        word.keyword,
                        Keyword::WHERE
                            | Keyword::GROUP
                            | Keyword::HAVING
                            | Keyword::ORDER
                            | Keyword::LIMIT
                    ) =>
            {
                let start = token.span.start;
                let line_start =
                    *line_starts.get(usize::try_from(start.line).ok()?.checked_sub(1)?)?;
                let column = usize::try_from(start.column).ok()?.checked_sub(1)?;
                let (at, _) = sql[line_start..].char_indices().nth(column)?;
                clauses.push((word.keyword, line_start + at));
            }
            _ => {}
        }
    }
    Some(clauses)
}

/// Joins `head` and `tail` with one space, without doubling the space `head` may end with.
fn join_clause(head: &str, middle: &str, tail: &str) -> String {
    if tail.is_empty() {
        format!("{}{middle}", head.trim_end())
    } else {
        format!("{}{middle} {tail}", head.trim_end())
    }
}

/// Inserts additional WHERE conditions into a SQL string: appended with `AND` to an existing
/// `WHERE`, or as a new `WHERE` before `GROUP BY`, `HAVING`, `ORDER BY` or `LIMIT`. `None` if the
/// query does not tokenize.
fn insert_where_clause(sql: &str, conditions: &str) -> Option<String> {
    let clauses = clause_keywords(sql)?;
    let next_after = |from: usize| {
        clauses
            .iter()
            .find(|(keyword, at)| *at > from && *keyword != Keyword::WHERE)
            .map_or(sql.len(), |(_, at)| *at)
    };
    Some(
        match clauses
            .iter()
            .find(|(keyword, _)| *keyword == Keyword::WHERE)
        {
            Some((_, where_at)) => {
                let (head, tail) = sql.split_at(next_after(*where_at));
                join_clause(head, &format!(" AND ({conditions})"), tail)
            }
            None => {
                let (head, tail) = sql.split_at(next_after(0));
                join_clause(head, &format!(" WHERE {conditions}"), tail)
            }
        },
    )
}

/// The byte offset of the query's top-level `LIMIT`, `None` if it has none or does not tokenize.
fn limit_offset(sql: &str) -> Option<Option<usize>> {
    clause_keywords(sql).map(|clauses| {
        clauses
            .iter()
            .rev()
            .find(|(keyword, _)| *keyword == Keyword::LIMIT)
            .map(|(_, at)| *at)
    })
}

impl<T: 'static, P: 'static> ExecutionPlan for SqlExec<T, P> {
    fn name(&self) -> &'static str {
        "SqlExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        ) -> datafusion::common::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::common::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn limit_behavior(&self) -> datafusion::physical_plan::LimitBehavior {
        datafusion::physical_plan::LimitBehavior::CopyToChildren
    }

    fn fetch(&self) -> Option<usize> {
        let limit_at = limit_offset(&self.sql)??;
        self.sql[limit_at + "LIMIT".len()..]
            .trim()
            .parse::<usize>()
            .ok()
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DataFusionResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        // A dialect that cannot write `NULLS FIRST/LAST` leaves the NULL order to the database,
        // which may differ from the one asked for, so a sort on a nullable column stays local.
        if !self.dialect.supports_nulls_first_in_sort()
            && order.iter().any(|key| {
                key.expr
                    .nullable(self.projected_schema.as_ref())
                    .unwrap_or(true)
            })
        {
            return Ok(SortOrderPushdownResult::Unsupported);
        }
        self.push_order_by(order)
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let limit = limit?;

        let sql = &self.sql;

        // Replace existing LIMIT or append one
        let new_sql = match limit_offset(sql)? {
            Some(limit_at) => format!("{} LIMIT {limit}", sql[..limit_at].trim_end()),
            None => format!("{sql} LIMIT {limit}"),
        };

        Some(Arc::new(Self {
            projected_schema: Arc::clone(&self.projected_schema),
            pool: Arc::clone(&self.pool),
            sql: new_sql,
            properties: self.properties.clone(),
            dialect: Arc::clone(&self.dialect),
            function_support: self.function_support.clone(),
            zoned_timestamps: self.zoned_timestamps.clone(),
            allow_physical_filter_pushdown: self.allow_physical_filter_pushdown,
            allow_physical_sort_pushdown: self.allow_physical_sort_pushdown,
        }))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> DataFusionResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        if !self.allow_physical_filter_pushdown {
            let filter_results = child_pushdown_result
                .parent_filters
                .iter()
                .map(|_| PushedDown::No)
                .collect::<Vec<_>>();
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                filter_results,
            ));
        }

        let mut accepted_filters = Vec::new();
        let mut filter_results = Vec::with_capacity(child_pushdown_result.parent_filters.len());
        let mut any_accepted = false;

        for parent_filter in &child_pushdown_result.parent_filters {
            match physical_expr_to_sql(
                &parent_filter.filter,
                self.dialect(),
                self.function_support.as_ref(),
                self.zoned_timestamps.as_ref(),
                &self.projected_schema,
            ) {
                Some(sql_fragment) => {
                    accepted_filters.push(sql_fragment);
                    filter_results.push(PushedDown::Yes);
                    any_accepted = true;
                }
                None => {
                    filter_results.push(PushedDown::No);
                }
            }
        }

        if !any_accepted {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                filter_results,
            ));
        }

        let where_clause = accepted_filters.join(" AND ");

        // Insert WHERE conditions into the SQL. A query that does not tokenize keeps its filters
        // above the scan.
        let Some(new_sql) = insert_where_clause(&self.sql, &where_clause) else {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                filter_results.iter().map(|_| PushedDown::No).collect(),
            ));
        };

        let new_exec = Self {
            projected_schema: Arc::clone(&self.projected_schema),
            pool: Arc::clone(&self.pool),
            sql: new_sql,
            properties: self.properties.clone(),
            dialect: Arc::clone(&self.dialect),
            function_support: self.function_support.clone(),
            zoned_timestamps: self.zoned_timestamps.clone(),
            allow_physical_filter_pushdown: self.allow_physical_filter_pushdown,
            allow_physical_sort_pushdown: self.allow_physical_sort_pushdown,
        };

        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(filter_results)
                .with_updated_node(Arc::new(new_exec) as Arc<dyn ExecutionPlan>),
        )
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let sql = self.sql().map_err(to_execution_error)?;
        tracing::debug!("SqlExec sql: {sql}");

        let schema = self.schema();

        let fut = get_stream(Arc::clone(&self.pool), sql, Arc::clone(&schema));

        let stream = futures::stream::once(fut).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

impl<T: 'static, P: 'static> SqlExec<T, P> {
    /// Adds `order` to the SQL as `ORDER BY`. The caller decides whether the database returns
    /// NULLs where `order` asks for them.
    pub(crate) fn push_order_by(
        &self,
        order: &[PhysicalSortExpr],
    ) -> DataFusionResult<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        use datafusion::logical_expr::expr::Sort;
        use datafusion::physical_expr::expressions::Column;

        if !self.allow_physical_sort_pushdown || order.is_empty() {
            return Ok(SortOrderPushdownResult::Unsupported);
        }

        let unparser = Unparser::new(self.dialect());

        // Build ORDER BY clause from physical sort expressions using the Unparser
        let mut order_by_parts = Vec::with_capacity(order.len());
        for sort_expr in order {
            let Some(col) = sort_expr.expr.downcast_ref::<Column>() else {
                return Ok(SortOrderPushdownResult::Unsupported);
            };
            let logical_sort = Sort::new(
                Expr::Column(datafusion::common::Column::new_unqualified(col.name())),
                !sort_expr.options.descending,
                sort_expr.options.nulls_first,
            );
            let order_by_expr = unparser.sort_to_sql(&logical_sort).map_err(|e| {
                DataFusionError::Internal(format!("Failed to unparse sort expression: {e}"))
            })?;
            order_by_parts.push(order_by_expr.to_string());
        }

        let order_by_clause = format!("ORDER BY {}", order_by_parts.join(", "));

        // Insert ORDER BY before LIMIT (if present) or at the end
        let sql = &self.sql;
        let Some(limit_at) = limit_offset(sql) else {
            return Ok(SortOrderPushdownResult::Unsupported);
        };
        let new_sql = match limit_at {
            Some(limit_at) => {
                let (head, tail) = sql.split_at(limit_at);
                join_clause(head, &format!(" {order_by_clause}"), tail)
            }
            None => format!("{sql} {order_by_clause}"),
        };

        let mut new_exec = Self {
            projected_schema: Arc::clone(&self.projected_schema),
            pool: Arc::clone(&self.pool),
            sql: new_sql,
            properties: self.properties.clone(),
            dialect: Arc::clone(&self.dialect),
            function_support: self.function_support.clone(),
            zoned_timestamps: self.zoned_timestamps.clone(),
            allow_physical_filter_pushdown: self.allow_physical_filter_pushdown,
            allow_physical_sort_pushdown: self.allow_physical_sort_pushdown,
        };

        // Update equivalence properties to reflect the output ordering
        let eq_properties = EquivalenceProperties::new_with_orderings(
            Arc::clone(&self.projected_schema),
            vec![order.to_vec()],
        );
        new_exec.properties =
            Arc::new(PlanProperties::clone(&new_exec.properties).with_eq_properties(eq_properties));

        Ok(SortOrderPushdownResult::Exact {
            inner: Arc::new(new_exec),
        })
    }
}

pub async fn get_stream<T: 'static, P: 'static>(
    pool: Arc<dyn DbConnectionPool<T, P> + Send + Sync>,
    sql: String,
    projected_schema: SchemaRef,
) -> DataFusionResult<SendableRecordBatchStream> {
    let conn = pool.connect().await.map_err(to_execution_error)?;

    query_arrow(conn, sql, Some(projected_schema))
        .await
        .map_err(to_execution_error)
}

#[allow(clippy::needless_pass_by_value)]
pub fn to_execution_error(
    e: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> DataFusionError {
    DataFusionError::Execution(format!("{}", e.into()).to_string())
}

#[cfg(test)]
mod tests {
    use std::{error::Error, sync::Arc};

    use datafusion::common::TableReference;
    use datafusion::execution::context::SessionContext;
    use tracing::{level_filters::LevelFilter, subscriber::DefaultGuard, Dispatch};

    use crate::sql::sql_provider_datafusion::SqlTable;

    fn setup_tracing() -> DefaultGuard {
        let subscriber: tracing_subscriber::FmtSubscriber = tracing_subscriber::fmt()
            .with_max_level(LevelFilter::DEBUG)
            .finish();

        let dispatch = Dispatch::new(subscriber);
        tracing::dispatcher::set_default(&dispatch)
    }

    mod sql_table_plan_to_sql_tests {
        use std::any::Any;

        use async_trait::async_trait;
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use datafusion::sql::unparser::dialect::{Dialect, SqliteDialect};
        use datafusion::{
            common::TableReference,
            logical_expr::{col, lit},
        };

        use crate::sql::db_connection_pool::{
            dbconnection::DbConnection, DbConnectionPool, JoinPushDown,
        };

        use super::*;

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
            ) -> Result<
                Box<dyn DbConnection<(), &'static dyn ToString>>,
                Box<dyn Error + Send + Sync>,
            > {
                Ok(Box::new(MockConn {}))
            }

            fn join_push_down(&self) -> JoinPushDown {
                JoinPushDown::Disallow
            }
        }

        fn new_sql_table(
            table_reference: &'static str,
            dialect: Option<Arc<dyn Dialect + Send + Sync>>,
        ) -> Result<SqlTable<(), &'static dyn ToString>, Box<dyn Error + Send + Sync>> {
            let fields = vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("age", DataType::Int16, false),
                Field::new(
                    "createdDate",
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    false,
                ),
                Field::new("userId", DataType::LargeUtf8, false),
                Field::new("active", DataType::Boolean, false),
                Field::new("5e48", DataType::LargeUtf8, false),
            ];
            let schema = Arc::new(Schema::new(fields));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            let table_ref = TableReference::parse_str(table_reference);

            let sql_table =
                SqlTable::new_with_schema(table_reference, &pool, schema, table_ref, None);
            if let Some(dialect) = dialect {
                Ok(sql_table.with_dialect(dialect))
            } else {
                Ok(sql_table)
            }
        }

        /// A scan keeps a filter its own pushdown check refuses out of the SQL, even when
        /// the caller never asked the check, and applies it above the scan.
        #[tokio::test]
        async fn scan_keeps_a_refused_filter_out_of_the_sql(
        ) -> Result<(), Box<dyn Error + Send + Sync>> {
            use crate::sql::sql_provider_datafusion::SqlExec;
            use crate::util::supported_functions::{ExpressionSupport, FunctionSupport};
            use datafusion::datasource::TableProvider;
            use datafusion::execution::context::SessionContext;
            use datafusion::logical_expr::Expr;
            use datafusion::physical_plan::ExecutionPlan;
            use datafusion::scalar::ScalarValue;

            fn sql_of(plan: &Arc<dyn ExecutionPlan>) -> Option<String> {
                let any: &dyn Any = plan.as_ref();
                if let Some(exec) = any.downcast_ref::<SqlExec<(), &'static dyn ToString>>() {
                    return exec.sql().ok();
                }
                plan.children().into_iter().find_map(sql_of)
            }

            let refuse_backslash: ExpressionSupport = Arc::new(
                |expr, _| !matches!(expr, Expr::Literal(ScalarValue::Utf8(Some(s)), _) if s.contains('\\')),
            );
            let table = new_sql_table("users", Some(Arc::new(SqliteDialect {})))?
                .with_function_support(Some(
                    FunctionSupport::new(None, None, None)
                        .with_expression_support(refuse_backslash),
                ));
            let state = SessionContext::new().state();
            let filters = [col("name").eq(lit("a\\'b")), col("age").gt(lit(3_i16))];

            let plan = table
                .scan(&state, Some(&vec![1]), &filters, Some(5))
                .await?;
            let sql = sql_of(&plan).expect("the plan reads through a SqlExec");
            assert_eq!(
                sql,
                "SELECT `name`, `age`, `createdDate`, `userId`, `active`, `5e48` FROM `users` WHERE (`age` > 3)"
            );
            let shown = datafusion::physical_plan::displayable(plan.as_ref())
                .indent(true)
                .to_string();
            assert!(shown.contains("FilterExec: name@0 = a\\'b"), "{shown}");
            assert!(
                shown.contains("GlobalLimitExec: skip=0, fetch=5"),
                "{shown}"
            );
            let names: Vec<_> = plan
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            assert_eq!(names, ["age"]);

            let plan = table
                .scan(&state, Some(&vec![1]), &filters[1..], Some(5))
                .await?;
            assert_eq!(
                sql_of(&plan).as_deref(),
                Some("SELECT `age` FROM `users` WHERE (`age` > 3) LIMIT 5")
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_sql_to_string() -> Result<(), Box<dyn Error + Send + Sync>> {
            let sql_table = new_sql_table("users", Some(Arc::new(SqliteDialect {})))?;
            let result = sql_table.scan_to_sql(Some(&vec![0]), &[], None).unwrap();
            assert_eq!(result, "SELECT `name` FROM `users`");
            Ok(())
        }

        #[tokio::test]
        async fn test_sql_to_string_default_dialect_has_no_nul(
        ) -> Result<(), Box<dyn Error + Send + Sync>> {
            // Pick identifiers that should never be quoted by `DefaultDialect`.
            let schema = Arc::new(Schema::new(vec![Field::new(
                "zz_safe_identifier",
                DataType::Utf8,
                false,
            )]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            let table_ref = TableReference::parse_str("zz_users");
            let sql_table = SqlTable::new_with_schema("users", &pool, schema, table_ref, None);

            let result = sql_table.scan_to_sql(Some(&vec![0]), &[], None).unwrap();
            assert_eq!(result, "SELECT zz_safe_identifier FROM zz_users");
            assert!(!result.contains('\0'));
            Ok(())
        }

        #[tokio::test]
        async fn test_sql_to_string_with_filters_and_limit(
        ) -> Result<(), Box<dyn Error + Send + Sync>> {
            let filters = vec![col("age").gt_eq(lit(30)).and(col("name").eq(lit("x")))];
            let sql_table = new_sql_table("users", Some(Arc::new(SqliteDialect {})))?;
            let result = sql_table
                .scan_to_sql(Some(&vec![0, 1]), &filters, Some(3))
                .unwrap();
            assert_eq!(
                result,
                "SELECT `name`, `age` FROM `users` WHERE ((`age` >= 30) AND (`name` = 'x')) LIMIT 3"
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_scan_to_sql_full_table_reference() -> Result<(), Box<dyn Error + Send + Sync>>
        {
            let sql_table = new_sql_table(
                "my_catalog.my_schema.users",
                Some(Arc::new(SqliteDialect {})),
            )?;
            let result = sql_table.scan_to_sql(Some(&vec![0]), &[], None).unwrap();
            assert_eq!(
                result,
                "SELECT `name` FROM `my_catalog`.`my_schema`.`users`"
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_scan_to_sql_partial_table_reference(
        ) -> Result<(), Box<dyn Error + Send + Sync>> {
            let sql_table = new_sql_table("my_schema.users", Some(Arc::new(SqliteDialect {})))?;
            let result = sql_table.scan_to_sql(Some(&vec![0]), &[], None).unwrap();
            assert_eq!(result, "SELECT `name` FROM `my_schema`.`users`");
            Ok(())
        }

        #[tokio::test]
        async fn test_scan_to_sql_bare_table_reference() -> Result<(), Box<dyn Error + Send + Sync>>
        {
            let sql_table = new_sql_table("users", Some(Arc::new(SqliteDialect {})))?;
            let result = sql_table.scan_to_sql(Some(&vec![0]), &[], None).unwrap();
            assert_eq!(result, "SELECT `name` FROM `users`");
            Ok(())
        }
    }

    mod supports_filters_pushdown_tests {
        use std::any::Any;
        use std::error::Error;
        use std::sync::Arc;

        use async_trait::async_trait;
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use datafusion::common::DFSchema;
        use datafusion::common::TableReference;
        use datafusion::datasource::TableProvider;
        use datafusion::logical_expr::expr::ScalarFunction;
        use datafusion::logical_expr::{
            cast, col, create_udf, lit, ColumnarValue, Expr, ScalarUDF,
            TableProviderFilterPushDown, Volatility,
        };
        use datafusion::sql::unparser::dialect::{PostgreSqlDialect, SqliteDialect};

        use crate::sql::db_connection_pool::{
            dbconnection::DbConnection, DbConnectionPool, JoinPushDown,
        };
        use crate::sql::sql_provider_datafusion::{expr::Engine, SqlTable};
        use crate::util::supported_functions::{FunctionRestriction, FunctionSupport};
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
            ) -> Result<
                Box<dyn DbConnection<(), &'static dyn ToString>>,
                Box<dyn Error + Send + Sync>,
            > {
                Ok(Box::new(MockConn {}))
            }

            fn join_push_down(&self) -> JoinPushDown {
                JoinPushDown::Disallow
            }
        }

        /// Builds a table whose support policy refuses `denied_fn` and
        /// case-insensitive `LIKE` expressions.
        fn test_table() -> SqlTable<(), &'static dyn ToString> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("age", DataType::Int16, false),
            ]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            let function_support = FunctionSupport::new(
                Some(FunctionRestriction::Deny(vec!["denied_fn".to_string()])),
                None,
                None,
            )
            .with_expression_support(Arc::new(|expr: &Expr, _: Option<&DFSchema>| {
                !matches!(expr, Expr::Like(like) if like.case_insensitive)
            }));
            SqlTable::new_with_schema("users", &pool, schema, TableReference::bare("users"), None)
                .with_dialect(Arc::new(SqliteDialect {}))
                .with_function_support(Some(function_support))
        }

        /// A call to the denied scalar function: `denied_fn(name)`.
        fn denied_call() -> Expr {
            let udf: Arc<ScalarUDF> = Arc::new(create_udf(
                "denied_fn",
                vec![DataType::Utf8],
                DataType::Utf8,
                Volatility::Immutable,
                Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
            ));
            Expr::ScalarFunction(ScalarFunction::new_udf(udf, vec![col("name")]))
        }

        #[test]
        fn a_postgres_table_sends_a_time_as_its_instant_or_not_at_all() {
            let timestamp =
                |zone: Option<&str>| DataType::Timestamp(TimeUnit::Nanosecond, zone.map(Arc::from));
            let schema = Arc::new(Schema::new(vec![
                Field::new("ts", timestamp(Some("UTC")), true),
                Field::new("nts", timestamp(None), true),
            ]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            let users = || TableReference::bare("users");
            let engine = Some(Engine::Postgres);
            // Without a word on which zoned timestamps the server has, none is sent.
            let table = || {
                SqlTable::new_with_schema("users", &pool, Arc::clone(&schema), users(), engine)
                    .with_dialect(Arc::new(PostgreSqlDialect {}))
            };
            let strict = table();
            let postgres = table().with_zoned_timestamps(Some(ZonedTimestamps::postgres()));

            let in_seoul = cast(col("users.ts"), timestamp(Some("Asia/Seoul")));
            let zoned = in_seoul.gt_eq(lit("2026-12-05"));
            let with_offset = col("users.nts").lt(lit("2026-12-05T00:00:00+09:00"));
            // `PostgreSQL` would round it.
            let finer = col("users.nts").lt(lit("2026-12-05T00:00:00.0000005+09:00"));
            for (table, filter, expected) in [
                (&postgres, &finer, None),
                (&strict, &finer, None),
                (
                    &postgres,
                    &zoned,
                    Some("\"ts\" >= CAST('2026-12-04T15:00:00+00:00' AS TIMESTAMP WITH TIME ZONE)"),
                ),
                (&strict, &zoned, None),
                (
                    &postgres,
                    &with_offset,
                    Some("\"nts\" < '2026-12-04 15:00:00'"),
                ),
                (
                    &strict,
                    &with_offset,
                    Some("\"nts\" < '2026-12-04 15:00:00'"),
                ),
            ] {
                let support = table.supports_filters_pushdown(&[filter]).expect("support");
                let sql = table.scan_to_sql(None, std::slice::from_ref(filter), None);
                match expected {
                    Some(expected) => {
                        assert_eq!(support, [TableProviderFilterPushDown::Exact]);
                        let sql = sql.expect("a filter that is supported");
                        assert!(sql.contains(expected), "{sql}");
                    }
                    None => {
                        assert_eq!(support, [TableProviderFilterPushDown::Unsupported]);
                        assert!(sql.is_err());
                    }
                }
            }
        }

        fn assert_pushdown(filter: Expr, expected: TableProviderFilterPushDown) {
            let table = test_table();
            let result = table
                .supports_filters_pushdown(&[&filter])
                .expect("supports_filters_pushdown should succeed");
            assert_eq!(result, vec![expected]);
        }

        #[test]
        fn allowed_filter_is_pushed_down() {
            assert_pushdown(col("age").gt(lit(30)), TableProviderFilterPushDown::Exact);
        }

        #[test]
        fn denied_function_alone_is_not_pushed_down() {
            assert_pushdown(
                denied_call().eq(lit("x")),
                TableProviderFilterPushDown::Unsupported,
            );
        }

        #[test]
        fn case_insensitive_like_is_not_pushed_down() {
            assert_pushdown(
                col("name").ilike(lit("u%")),
                TableProviderFilterPushDown::Unsupported,
            );
        }

        #[test]
        fn negated_case_insensitive_like_is_not_pushed_down() {
            assert_pushdown(
                col("name").not_ilike(lit("u%")),
                TableProviderFilterPushDown::Unsupported,
            );
        }

        #[test]
        fn case_insensitive_like_nested_in_a_filter_is_not_pushed_down() {
            assert_pushdown(
                col("age").gt(lit(30)).or(col("name").ilike(lit("u%"))),
                TableProviderFilterPushDown::Unsupported,
            );
        }

        #[test]
        fn ordinary_like_is_still_pushed_down() {
            assert_pushdown(
                col("name").like(lit("u%")),
                TableProviderFilterPushDown::Exact,
            );
        }

        #[test]
        fn denied_function_in_and_is_not_pushed_down() {
            let filter = col("age").gt(lit(30)).and(denied_call().eq(lit("x")));
            assert_pushdown(filter, TableProviderFilterPushDown::Unsupported);
        }

        #[test]
        fn denied_function_in_or_is_not_pushed_down() {
            let filter = col("age").gt(lit(30)).or(denied_call().eq(lit("x")));
            assert_pushdown(filter, TableProviderFilterPushDown::Unsupported);
        }

        #[test]
        fn denied_function_nested_deeply_is_not_pushed_down() {
            // (age > 30 AND name = 'a') OR (age < 5 AND denied_fn(name) = 'x')
            let filter = col("age")
                .gt(lit(30))
                .and(col("name").eq(lit("a")))
                .or(col("age").lt(lit(5)).and(denied_call().eq(lit("x"))));
            assert_pushdown(filter, TableProviderFilterPushDown::Unsupported);
        }

        #[test]
        fn denied_function_negated_is_not_pushed_down() {
            let filter = !denied_call().eq(lit("x"));
            assert_pushdown(filter, TableProviderFilterPushDown::Unsupported);
        }

        #[test]
        fn complex_allowed_expression_is_pushed_down() {
            // A nested AND/OR of only allowed expressions stays Exact.
            let filter = col("age")
                .gt(lit(30))
                .and(col("name").eq(lit("a")).or(col("age").lt(lit(5))));
            assert_pushdown(filter, TableProviderFilterPushDown::Exact);
        }

        #[test]
        fn mixed_filters_are_evaluated_independently() {
            // Each filter in the slice is judged on its own merits.
            let table = test_table();
            let allowed = col("age").gt(lit(30));
            let denied = denied_call().eq(lit("x"));
            let result = table
                .supports_filters_pushdown(&[&allowed, &denied])
                .expect("supports_filters_pushdown should succeed");
            assert_eq!(
                result,
                vec![
                    TableProviderFilterPushDown::Exact,
                    TableProviderFilterPushDown::Unsupported,
                ]
            );
        }
    }

    mod sort_pushdown_tests {
        use crate::sql::sql_provider_datafusion::{SqlExec, SqlTable};
        use crate::util::supported_functions::FunctionSupport;
        use arrow::compute::SortOptions;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::config::ConfigOptions;
        use datafusion::common::TableReference;
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{binary, col, lit, Column};
        use datafusion::physical_expr::PhysicalSortExpr;
        use datafusion::physical_plan::filter_pushdown::{
            ChildFilterPushdownResult, ChildPushdownResult, FilterPushdownPhase, PushedDown,
        };
        use datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::sql::unparser::dialect::DefaultDialect;
        use std::sync::Arc;

        use crate::sql::db_connection_pool::{
            dbconnection::DbConnection, DbConnectionPool, JoinPushDown,
        };

        struct MockConn {}

        impl DbConnection<(), &'static dyn ToString> for MockConn {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }

            fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
                self
            }
        }

        struct MockDBPool {}

        #[async_trait::async_trait]
        impl DbConnectionPool<(), &'static dyn ToString> for MockDBPool {
            async fn connect(
                &self,
            ) -> Result<
                Box<dyn DbConnection<(), &'static dyn ToString>>,
                Box<dyn std::error::Error + Send + Sync>,
            > {
                Ok(Box::new(MockConn {}))
            }

            fn join_push_down(&self) -> JoinPushDown {
                JoinPushDown::Disallow
            }
        }

        fn make_exec(sql: &str) -> SqlExec<(), &'static dyn ToString> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("age", DataType::Int16, false),
            ]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            SqlExec::new(
                None,
                &schema,
                pool,
                sql.to_string(),
                Arc::new(DefaultDialect {}),
            )
            .unwrap()
        }

        #[test]
        fn test_sort_pushdown_single_column_asc() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"");
            let order = vec![PhysicalSortExpr {
                expr: Arc::new(Column::new("name", 0)),
                options: SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            }];

            match exec.try_pushdown_sort(&order).unwrap() {
                SortOrderPushdownResult::Exact { inner } => {
                    let sql_exec = inner
                        .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                        .unwrap();
                    assert_eq!(
                        sql_exec.sql().unwrap(),
                        "SELECT \"name\", \"age\" FROM \"users\" ORDER BY \"name\" ASC NULLS FIRST"
                    );
                }
                other => panic!("Expected Exact, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_desc_nulls_last() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"");
            let order = vec![PhysicalSortExpr {
                expr: Arc::new(Column::new("age", 1)),
                options: SortOptions {
                    descending: true,
                    nulls_first: false,
                },
            }];

            match exec.try_pushdown_sort(&order).unwrap() {
                SortOrderPushdownResult::Exact { inner } => {
                    let sql_exec = inner
                        .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                        .unwrap();
                    assert_eq!(
                        sql_exec.sql().unwrap(),
                        "SELECT \"name\", \"age\" FROM \"users\" ORDER BY age DESC NULLS LAST"
                    );
                }
                other => panic!("Expected Exact, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_multiple_columns() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"");
            let order = vec![
                PhysicalSortExpr {
                    expr: Arc::new(Column::new("age", 1)),
                    options: SortOptions {
                        descending: true,
                        nulls_first: true,
                    },
                },
                PhysicalSortExpr {
                    expr: Arc::new(Column::new("name", 0)),
                    options: SortOptions {
                        descending: false,
                        nulls_first: false,
                    },
                },
            ];

            match exec.try_pushdown_sort(&order).unwrap() {
                SortOrderPushdownResult::Exact { inner } => {
                    let sql_exec = inner
                        .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                        .unwrap();
                    assert_eq!(
                        sql_exec.sql().unwrap(),
                        "SELECT \"name\", \"age\" FROM \"users\" ORDER BY age DESC NULLS FIRST, \"name\" ASC NULLS LAST"
                    );
                }
                other => panic!("Expected Exact, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_with_limit() {
            let exec =
                make_exec("SELECT \"name\", \"age\" FROM \"users\" WHERE \"age\" > 30 LIMIT 10");
            let order = vec![PhysicalSortExpr {
                expr: Arc::new(Column::new("name", 0)),
                options: SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            }];

            match exec.try_pushdown_sort(&order).unwrap() {
                SortOrderPushdownResult::Exact { inner } => {
                    let sql_exec = inner
                        .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                        .unwrap();
                    assert_eq!(
                        sql_exec.sql().unwrap(),
                        "SELECT \"name\", \"age\" FROM \"users\" WHERE \"age\" > 30 ORDER BY \"name\" ASC NULLS FIRST LIMIT 10"
                    );
                }
                other => panic!("Expected Exact, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_empty_order_returns_unsupported() {
            let exec = make_exec("SELECT \"name\" FROM \"users\"");
            match exec.try_pushdown_sort(&[]).unwrap() {
                SortOrderPushdownResult::Unsupported => {}
                other => panic!("Expected Unsupported, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_updates_output_ordering() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"");
            let order = vec![PhysicalSortExpr {
                expr: Arc::new(Column::new("name", 0)),
                options: SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            }];

            match exec.try_pushdown_sort(&order).unwrap() {
                SortOrderPushdownResult::Exact { inner } => {
                    let orderings = inner.properties().output_ordering();
                    assert!(orderings.is_some(), "Output ordering should be set");
                    let output_order = orderings.unwrap();
                    assert_eq!(output_order.len(), 1);
                }
                other => panic!("Expected Exact, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_is_allowed_by_default() {
            assert!(
                make_exec("SELECT \"name\" FROM \"users\"").allow_physical_sort_pushdown(),
                "sort pushdown must stay on unless a provider opts out"
            );
        }

        #[test]
        fn test_sort_pushdown_disabled_returns_unsupported() {
            // ScyllaDB/CQL: `ORDER BY` is rejected unless the partition key is
            // restricted by `=`/`IN`, so the sort must stay above the scan.
            // https://github.com/spiceai/spiceai/issues/10775
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"")
                .with_allow_physical_sort_pushdown(false);

            match exec.try_pushdown_sort(&order_by_name()).unwrap() {
                SortOrderPushdownResult::Unsupported => {}
                other => panic!("Expected Unsupported, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_disabled_sort_pushdown_survives_limit_pushdown() {
            // LimitPushdown runs before PushdownSort, so the node the sort rule sees
            // is the one `with_fetch` produced, not the one the table built.
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"")
                .with_allow_physical_sort_pushdown(false);
            let with_limit = exec.with_fetch(Some(10)).expect("with_fetch should apply");

            match with_limit.try_pushdown_sort(&order_by_name()).unwrap() {
                SortOrderPushdownResult::Unsupported => {}
                other => panic!("Expected Unsupported, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_disabled_sort_pushdown_survives_filter_pushdown() {
            // FilterPushdown runs before PushdownSort, so the node the sort rule sees
            // can be the one a filter rewrite produced.
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"")
                .with_allow_physical_sort_pushdown(false);
            let schema = exec.schema();
            let predicate = binary(
                col("age", &schema).expect("column should resolve"),
                Operator::Gt,
                lit(30i16),
                &schema,
            )
            .expect("predicate should build");

            let propagation = exec
                .handle_child_pushdown_result(
                    FilterPushdownPhase::Pre,
                    ChildPushdownResult {
                        parent_filters: vec![ChildFilterPushdownResult {
                            filter: predicate,
                            child_results: vec![PushedDown::Yes],
                        }],
                        self_filters: vec![],
                    },
                    &ConfigOptions::default(),
                )
                .expect("filter pushdown should succeed");
            let rewritten = propagation
                .updated_node
                .expect("the filter should be absorbed into the SQL");

            match rewritten.try_pushdown_sort(&order_by_name()).unwrap() {
                SortOrderPushdownResult::Unsupported => {}
                other => panic!("Expected Unsupported, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_disabled_sort_pushdown_survives_clone() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"")
                .with_allow_physical_sort_pushdown(false);

            match exec.clone().try_pushdown_sort(&order_by_name()).unwrap() {
                SortOrderPushdownResult::Unsupported => {}
                other => panic!("Expected Unsupported, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_limit_and_sort_pushdown_skip_a_limit_word_inside_a_literal() {
            let sql = "SELECT \"name\", \"age\" FROM \"users\" WHERE \"name\" = 'speed LIMIT 50'";
            let exec = make_exec(sql);
            assert_eq!(exec.fetch(), None);

            let limited = exec.with_fetch(Some(5)).expect("a limit to be pushed");
            let limited = limited
                .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                .unwrap();
            assert_eq!(limited.sql().unwrap(), format!("{sql} LIMIT 5"));
            assert_eq!(limited.fetch(), Some(5));

            match limited.try_pushdown_sort(&order_by_name()).unwrap() {
                SortOrderPushdownResult::Exact { inner } => {
                    let sorted = inner
                        .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                        .unwrap();
                    assert_eq!(
                        sorted.sql().unwrap(),
                        format!("{sql} ORDER BY \"name\" ASC NULLS FIRST LIMIT 5")
                    );
                }
                other => panic!("Expected Exact, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_skips_a_limit_word_when_the_query_has_no_limit() {
            let sql = "SELECT \"name\", \"age\" FROM \"users\" WHERE \"name\" = 'x LIMIT 5'";
            let exec = make_exec(sql);
            assert_eq!(exec.fetch(), None);
            match exec.try_pushdown_sort(&order_by_name()).unwrap() {
                SortOrderPushdownResult::Exact { inner } => {
                    let sorted = inner
                        .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                        .unwrap();
                    assert_eq!(
                        sorted.sql().unwrap(),
                        format!("{sql} ORDER BY \"name\" ASC NULLS FIRST")
                    );
                }
                other => panic!("Expected Exact, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sql_that_cannot_be_edited_takes_no_pushdown() {
            for sql in [
                "SELECT \"name\", \"age\" FROM \"users\" WHERE \"name\" = 'a\\'",
                "SELECT \"name\", \"age\" FROM \"users\" WHERE \"name\" = 'a",
                "SELECT \"name\", \"age\" FROM \"users\" WHERE (--\"age\" > 0) LIMIT 3",
            ] {
                let exec = make_exec(sql);
                assert!(exec.with_fetch(Some(5)).is_none(), "{sql}: limit");
                assert!(
                    matches!(
                        exec.try_pushdown_sort(&order_by_name()).unwrap(),
                        SortOrderPushdownResult::Unsupported
                    ),
                    "{sql}: sort"
                );
                let schema = exec.schema();
                let predicate = binary(
                    col("age", &schema).expect("column should resolve"),
                    Operator::Gt,
                    lit(30i16),
                    &schema,
                )
                .expect("predicate should build");
                let propagation = exec
                    .handle_child_pushdown_result(
                        FilterPushdownPhase::Pre,
                        ChildPushdownResult {
                            parent_filters: vec![ChildFilterPushdownResult {
                                filter: predicate,
                                child_results: vec![PushedDown::Yes],
                            }],
                            self_filters: vec![],
                        },
                        &ConfigOptions::default(),
                    )
                    .expect("filter pushdown should succeed");
                assert!(propagation.updated_node.is_none(), "{sql}: filter node");
                assert!(
                    propagation
                        .filters
                        .iter()
                        .all(|filter| matches!(filter, PushedDown::No)),
                    "{sql}: filters"
                );
            }
        }

        #[test]
        fn test_table_threads_sort_pushdown_setting_into_its_plan() {
            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("age", DataType::Int16, false),
            ]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            let table = SqlTable::new_with_schema(
                "mock",
                &pool,
                Arc::clone(&schema),
                TableReference::bare("users"),
                None,
            )
            .with_allow_physical_sort_pushdown(false);

            let plan = table
                .create_physical_plan(None, "SELECT \"name\", \"age\" FROM \"users\"".to_string())
                .expect("physical plan should be created");
            let exec = plan
                .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                .expect("plan should be a SqlExec");

            assert!(!exec.allow_physical_sort_pushdown());
            match exec.try_pushdown_sort(&order_by_name()).unwrap() {
                SortOrderPushdownResult::Unsupported => {}
                other => panic!("Expected Unsupported, got {:?}", sort_result_name(&other)),
            }
        }

        #[test]
        fn test_sort_pushdown_keeps_a_nullable_key_local_when_the_dialect_cannot_write_the_null_order(
        ) {
            use datafusion::sql::unparser::dialect::MySqlDialect;

            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, true),
                Field::new("age", DataType::Int16, false),
            ]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            let exec = SqlExec::new(
                None,
                &schema,
                pool,
                "SELECT `name`, `age` FROM `users`".to_string(),
                Arc::new(MySqlDialect {}),
            )
            .unwrap();
            let ascending = |column: &str, index: usize| {
                vec![PhysicalSortExpr {
                    expr: Arc::new(Column::new(column, index)),
                    options: SortOptions {
                        descending: false,
                        nulls_first: false,
                    },
                }]
            };

            assert!(matches!(
                exec.try_pushdown_sort(&ascending("name", 0)).unwrap(),
                SortOrderPushdownResult::Unsupported
            ));
            assert!(matches!(
                exec.try_pushdown_sort(&ascending("age", 1)).unwrap(),
                SortOrderPushdownResult::Exact { .. }
            ));
        }

        #[test]
        fn test_table_takes_the_dialect_of_its_pool() {
            use datafusion::sql::unparser::dialect::{Dialect, MySqlDialect};

            struct MySqlDialectPool {}

            #[async_trait::async_trait]
            impl DbConnectionPool<(), &'static dyn ToString> for MySqlDialectPool {
                async fn connect(
                    &self,
                ) -> Result<
                    Box<dyn DbConnection<(), &'static dyn ToString>>,
                    Box<dyn std::error::Error + Send + Sync>,
                > {
                    Ok(Box::new(MockConn {}))
                }

                fn join_push_down(&self) -> JoinPushDown {
                    JoinPushDown::Disallow
                }

                fn dialect(&self) -> Option<Arc<dyn Dialect + Send + Sync>> {
                    Some(Arc::new(MySqlDialect {}))
                }
            }

            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("Age", DataType::Int16, false),
            ]));
            let pool = Arc::new(MySqlDialectPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            let table = SqlTable::new_with_schema(
                "mock",
                &pool,
                schema,
                TableReference::bare("users"),
                None,
            );

            assert_eq!(
                table.scan_to_sql(None, &[], None).unwrap(),
                "SELECT `name`, `Age` FROM `users`"
            );
        }

        #[test]
        fn test_table_threads_expression_support_into_physical_filter_pushdown() {
            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("age", DataType::Int16, false),
            ]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            let support = FunctionSupport::new(None, None, None).with_expression_support(Arc::new(
                |expr, _| {
                    !matches!(
                        expr,
                        datafusion::logical_expr::Expr::BinaryExpr(binary)
                            if binary.op == Operator::Gt
                    )
                },
            ));
            let table = SqlTable::new_with_schema(
                "mock",
                &pool,
                Arc::clone(&schema),
                TableReference::bare("users"),
                None,
            )
            .with_function_support(Some(support));
            let plan = table
                .create_physical_plan(None, "SELECT \"name\", \"age\" FROM \"users\"".to_string())
                .expect("physical plan should be created");
            let exec = plan
                .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                .expect("plan should be a SqlExec");

            let denied = binary(
                col("age", &schema).expect("column should resolve"),
                Operator::Gt,
                lit(30i16),
                &schema,
            )
            .expect("predicate should build");
            let denied_result = exec
                .handle_child_pushdown_result(
                    FilterPushdownPhase::Pre,
                    ChildPushdownResult {
                        parent_filters: vec![ChildFilterPushdownResult {
                            filter: denied,
                            child_results: vec![PushedDown::Yes],
                        }],
                        self_filters: vec![],
                    },
                    &ConfigOptions::default(),
                )
                .expect("filter pushdown should succeed");
            assert!(matches!(denied_result.filters.as_slice(), [PushedDown::No]));
            assert!(denied_result.updated_node.is_none());

            let allowed = binary(
                col("age", &schema).expect("column should resolve"),
                Operator::Eq,
                lit(30i16),
                &schema,
            )
            .expect("predicate should build");
            let allowed_result = exec
                .handle_child_pushdown_result(
                    FilterPushdownPhase::Pre,
                    ChildPushdownResult {
                        parent_filters: vec![ChildFilterPushdownResult {
                            filter: allowed,
                            child_results: vec![PushedDown::Yes],
                        }],
                        self_filters: vec![],
                    },
                    &ConfigOptions::default(),
                )
                .expect("filter pushdown should succeed");
            assert!(matches!(
                allowed_result.filters.as_slice(),
                [PushedDown::Yes]
            ));
            let rewritten = allowed_result
                .updated_node
                .expect("the allowed filter should be absorbed into SQL");
            let rewritten = rewritten
                .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                .expect("updated plan should be a SqlExec");
            assert_eq!(
                rewritten.sql().expect("SQL should be available"),
                "SELECT \"name\", \"age\" FROM \"users\" WHERE (age = 30)"
            );
        }

        fn order_by_name() -> Vec<PhysicalSortExpr> {
            vec![PhysicalSortExpr {
                expr: Arc::new(Column::new("name", 0)),
                options: SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            }]
        }

        fn sort_result_name(
            result: &SortOrderPushdownResult<Arc<dyn ExecutionPlan>>,
        ) -> &'static str {
            match result {
                SortOrderPushdownResult::Exact { .. } => "Exact",
                SortOrderPushdownResult::Inexact { .. } => "Inexact",
                SortOrderPushdownResult::Unsupported => "Unsupported",
            }
        }
    }

    mod with_fetch_tests {
        use crate::sql::sql_provider_datafusion::SqlExec;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::sql::unparser::dialect::DefaultDialect;
        use std::sync::Arc;

        use crate::sql::db_connection_pool::{
            dbconnection::DbConnection, DbConnectionPool, JoinPushDown,
        };

        struct MockConn {}

        impl DbConnection<(), &'static dyn ToString> for MockConn {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }

            fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
                self
            }
        }

        struct MockDBPool {}

        #[async_trait::async_trait]
        impl DbConnectionPool<(), &'static dyn ToString> for MockDBPool {
            async fn connect(
                &self,
            ) -> Result<
                Box<dyn DbConnection<(), &'static dyn ToString>>,
                Box<dyn std::error::Error + Send + Sync>,
            > {
                Ok(Box::new(MockConn {}))
            }

            fn join_push_down(&self) -> JoinPushDown {
                JoinPushDown::Disallow
            }
        }

        fn make_exec(sql: &str) -> SqlExec<(), &'static dyn ToString> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("age", DataType::Int16, false),
            ]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            SqlExec::new(
                None,
                &schema,
                pool,
                sql.to_string(),
                Arc::new(DefaultDialect {}),
            )
            .unwrap()
        }

        #[test]
        fn test_with_fetch_appends_limit() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\"");
            let result = exec.with_fetch(Some(10)).unwrap();
            let sql_exec = result
                .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                .unwrap();
            assert_eq!(
                sql_exec.sql().unwrap(),
                "SELECT \"name\", \"age\" FROM \"users\" LIMIT 10"
            );
        }

        #[test]
        fn test_with_fetch_replaces_existing_limit() {
            let exec = make_exec("SELECT \"name\", \"age\" FROM \"users\" LIMIT 100");
            let result = exec.with_fetch(Some(5)).unwrap();
            let sql_exec = result
                .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                .unwrap();
            assert_eq!(
                sql_exec.sql().unwrap(),
                "SELECT \"name\", \"age\" FROM \"users\" LIMIT 5"
            );
        }

        #[test]
        fn test_with_fetch_none_returns_none() {
            let exec = make_exec("SELECT \"name\" FROM \"users\"");
            assert!(exec.with_fetch(None).is_none());
        }

        #[test]
        fn test_with_fetch_preserves_order_by() {
            let exec = make_exec(
                "SELECT \"name\", \"age\" FROM \"users\" ORDER BY \"name\" ASC NULLS FIRST LIMIT 50",
            );
            let result = exec.with_fetch(Some(10)).unwrap();
            let sql_exec = result
                .downcast_ref::<SqlExec<(), &'static dyn ToString>>()
                .unwrap();
            assert_eq!(
                sql_exec.sql().unwrap(),
                "SELECT \"name\", \"age\" FROM \"users\" ORDER BY \"name\" ASC NULLS FIRST LIMIT 10"
            );
        }
    }

    #[test]
    fn test_references() {
        let table_ref = TableReference::bare("test");
        assert_eq!(format!("{table_ref}"), "test");
    }

    // XXX move this to duckdb mod??
    #[cfg(feature = "duckdb")]
    mod duckdb_tests {
        use super::*;
        use crate::sql::db_connection_pool::dbconnection::duckdbconn::{
            DuckDBSyncParameter, DuckDbConnection,
        };
        use crate::sql::db_connection_pool::{duckdbpool::DuckDbConnectionPool, DbConnectionPool};
        use duckdb::DuckdbConnectionManager;

        #[tokio::test]
        async fn test_duckdb_table() -> Result<(), Box<dyn Error + Send + Sync>> {
            let t = setup_tracing();
            let ctx = SessionContext::new();
            let pool: Arc<
                dyn DbConnectionPool<
                        r2d2::PooledConnection<DuckdbConnectionManager>,
                        Box<dyn DuckDBSyncParameter>,
                    > + Send
                    + Sync,
            > = Arc::new(DuckDbConnectionPool::new_memory()?)
                as Arc<
                    dyn DbConnectionPool<
                            r2d2::PooledConnection<DuckdbConnectionManager>,
                            Box<dyn DuckDBSyncParameter>,
                        > + Send
                        + Sync,
                >;
            let conn = pool.connect().await?;
            let db_conn = conn
                .as_any()
                .downcast_ref::<DuckDbConnection>()
                .expect("Unable to downcast to DuckDbConnection");
            db_conn.conn.execute_batch(
                "CREATE TABLE test (a INTEGER, b VARCHAR); INSERT INTO test VALUES (3, 'bar');",
            )?;
            let duckdb_table = SqlTable::new("duckdb", &pool, "test", None).await?;
            ctx.register_table("test_datafusion", Arc::new(duckdb_table))?;
            let sql = "SELECT * FROM test_datafusion limit 1";
            let df = ctx.sql(sql).await?;
            df.show().await?;
            drop(t);
            Ok(())
        }

        #[tokio::test]
        async fn test_duckdb_table_filter() -> Result<(), Box<dyn Error + Send + Sync>> {
            let t = setup_tracing();
            let ctx = SessionContext::new();
            let pool: Arc<
                dyn DbConnectionPool<
                        r2d2::PooledConnection<DuckdbConnectionManager>,
                        Box<dyn DuckDBSyncParameter>,
                    > + Send
                    + Sync,
            > = Arc::new(DuckDbConnectionPool::new_memory()?)
                as Arc<
                    dyn DbConnectionPool<
                            r2d2::PooledConnection<DuckdbConnectionManager>,
                            Box<dyn DuckDBSyncParameter>,
                        > + Send
                        + Sync,
                >;
            let conn = pool.connect().await?;
            let db_conn = conn
                .as_any()
                .downcast_ref::<DuckDbConnection>()
                .expect("Unable to downcast to DuckDbConnection");
            db_conn.conn.execute_batch(
                "CREATE TABLE test (a INTEGER, b VARCHAR); INSERT INTO test VALUES (3, 'bar');",
            )?;
            let duckdb_table = SqlTable::new("duckdb", &pool, "test", None).await?;
            ctx.register_table("test_datafusion", Arc::new(duckdb_table))?;
            let sql = "SELECT * FROM test_datafusion where a > 1 and b = 'bar' limit 1";
            let df = ctx.sql(sql).await?;
            df.show().await?;
            drop(t);
            Ok(())
        }
    }

    mod fetch_tests {
        use crate::sql::sql_provider_datafusion::SqlExec;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::sql::unparser::dialect::DefaultDialect;
        use std::sync::Arc;

        use crate::sql::db_connection_pool::{
            dbconnection::DbConnection, DbConnectionPool, JoinPushDown,
        };

        struct MockConn {}
        impl DbConnection<(), &'static dyn ToString> for MockConn {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
                self
            }
        }
        struct MockDBPool {}
        #[async_trait::async_trait]
        impl DbConnectionPool<(), &'static dyn ToString> for MockDBPool {
            async fn connect(
                &self,
            ) -> Result<
                Box<dyn DbConnection<(), &'static dyn ToString>>,
                Box<dyn std::error::Error + Send + Sync>,
            > {
                Ok(Box::new(MockConn {}))
            }
            fn join_push_down(&self) -> JoinPushDown {
                JoinPushDown::Disallow
            }
        }

        fn make_exec(sql: &str) -> SqlExec<(), &'static dyn ToString> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Utf8, false),
            ]));
            let pool = Arc::new(MockDBPool {})
                as Arc<dyn DbConnectionPool<(), &'static dyn ToString> + Send + Sync>;
            SqlExec::new(
                None,
                &schema,
                pool,
                sql.to_string(),
                Arc::new(DefaultDialect {}),
            )
            .unwrap()
        }

        #[test]
        fn test_fetch_returns_none_when_no_limit() {
            let exec = make_exec("SELECT * FROM t");
            assert_eq!(exec.fetch(), None);
        }

        #[test]
        fn test_fetch_returns_limit_value() {
            let exec = make_exec("SELECT * FROM t LIMIT 42");
            assert_eq!(exec.fetch(), Some(42));
        }

        #[test]
        fn test_fetch_reads_the_limit_after_a_non_ascii_literal() {
            // `ŉ` is two bytes and its uppercase form three.
            let exec = make_exec("SELECT * FROM t WHERE \"name\" = 'ŉ' LIMIT 5");
            assert_eq!(exec.fetch(), Some(5));
        }

        #[test]
        fn test_fetch_with_order_by_and_limit() {
            let exec = make_exec("SELECT * FROM t ORDER BY a LIMIT 10");
            assert_eq!(exec.fetch(), Some(10));
        }

        #[test]
        fn test_limit_behavior() {
            let exec = make_exec("SELECT * FROM t");
            assert_eq!(
                exec.limit_behavior(),
                datafusion::physical_plan::LimitBehavior::CopyToChildren
            );
        }
    }

    mod physical_expr_to_sql_tests {
        use super::super::*;
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{
            BinaryExpr, Column, IsNotNullExpr, IsNullExpr, Literal, NotExpr,
        };
        use datafusion::scalar::ScalarValue;
        use datafusion::sql::unparser::dialect::DefaultDialect;

        fn col(name: &str) -> Arc<dyn datafusion::physical_plan::PhysicalExpr> {
            Arc::new(Column::new(name, 0))
        }

        fn lit_i32(v: i32) -> Arc<dyn datafusion::physical_plan::PhysicalExpr> {
            Arc::new(Literal::new(ScalarValue::Int32(Some(v))))
        }

        fn lit_str(s: &str) -> Arc<dyn datafusion::physical_plan::PhysicalExpr> {
            Arc::new(Literal::new(ScalarValue::Utf8(Some(s.to_string()))))
        }

        fn default_dialect() -> &'static dyn Dialect {
            &DefaultDialect {}
        }

        /// No filter here names a zone.
        fn physical_expr_to_sql(
            expr: &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            dialect: &dyn Dialect,
            function_support: Option<&FunctionSupport>,
        ) -> Option<String> {
            let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
            super::super::physical_expr_to_sql(expr, dialect, function_support, None, &schema)
        }

        #[test]
        fn a_zoned_filter_is_sent_as_its_instant_or_not_at_all() {
            use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
            use datafusion::physical_expr::expressions::CastExpr;
            use datafusion::sql::unparser::dialect::PostgreSqlDialect;

            let in_zone =
                |zone: &str| DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from(zone)));
            let schema = Arc::new(Schema::new(vec![Field::new("ts", in_zone("UTC"), true)]));
            // 2026-12-06 00:00 in Seoul, which is 15:00 of the day before in UTC.
            let bound = ScalarValue::TimestampNanosecond(
                Some(1_796_482_800_000_000_000),
                Some(Arc::from("Asia/Seoul")),
            );
            let filter: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(BinaryExpr::new(
                    Arc::new(CastExpr::new(col("ts"), in_zone("Asia/Seoul"), None)),
                    Operator::GtEq,
                    Arc::new(Literal::new(bound)),
                ));
            let sent = |zoned: ZonedTimestamps| {
                super::super::physical_expr_to_sql(
                    &filter,
                    &PostgreSqlDialect {},
                    None,
                    Some(&zoned),
                    &schema,
                )
            };
            assert_eq!(
                sent(ZonedTimestamps::postgres()).as_deref(),
                Some("(\"ts\" >= CAST('2026-12-05T15:00:00+00:00' AS TIMESTAMP WITH TIME ZONE))")
            );
            assert_eq!(sent(ZonedTimestamps::default()), None);
        }

        #[test]
        fn test_column() {
            let result = physical_expr_to_sql(&col("name"), default_dialect(), None);
            assert_eq!(result, Some("\"name\"".to_string()));
        }

        #[test]
        fn test_literal_int() {
            let result = physical_expr_to_sql(&lit_i32(42), default_dialect(), None);
            assert_eq!(result, Some("42".to_string()));
        }

        #[test]
        fn test_literal_string() {
            let result = physical_expr_to_sql(&lit_str("hello"), default_dialect(), None);
            assert_eq!(result, Some("'hello'".to_string()));
        }

        #[test]
        fn test_literal_string_with_quote() {
            let result = physical_expr_to_sql(&lit_str("it's"), default_dialect(), None);
            assert_eq!(result, Some("'it''s'".to_string()));
        }

        #[test]
        fn test_literal_null() {
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(Literal::new(ScalarValue::Null));
            let result = physical_expr_to_sql(&expr, default_dialect(), None);
            assert_eq!(result, Some("NULL".to_string()));
        }

        #[test]
        fn test_binary_eq() {
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(BinaryExpr::new(col("age"), Operator::Gt, lit_i32(30)));
            let result = physical_expr_to_sql(&expr, default_dialect(), None);
            assert_eq!(result, Some("(age > 30)".to_string()));
        }

        #[test]
        fn test_and_expression() {
            let left: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(BinaryExpr::new(col("a"), Operator::Gt, lit_i32(1)));
            let right: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(BinaryExpr::new(col("b"), Operator::Eq, lit_str("x")));
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(BinaryExpr::new(left, Operator::And, right));
            let result = physical_expr_to_sql(&expr, default_dialect(), None);
            assert_eq!(result, Some("((a > 1) AND (b = 'x'))".to_string()));
        }

        #[test]
        fn test_is_null() {
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(IsNullExpr::new(col("x")));
            let result = physical_expr_to_sql(&expr, default_dialect(), None);
            assert_eq!(result, Some("x IS NULL".to_string()));
        }

        #[test]
        fn test_is_not_null() {
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(IsNotNullExpr::new(col("x")));
            let result = physical_expr_to_sql(&expr, default_dialect(), None);
            assert_eq!(result, Some("x IS NOT NULL".to_string()));
        }

        #[test]
        fn test_not() {
            let inner: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(BinaryExpr::new(col("active"), Operator::Eq, lit_i32(1)));
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(NotExpr::new(inner));
            let result = physical_expr_to_sql(&expr, default_dialect(), None);
            assert_eq!(result, Some("NOT (active = 1)".to_string()));
        }

        #[test]
        fn test_literal_bool() {
            let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                Arc::new(Literal::new(ScalarValue::Boolean(Some(true))));
            let result = physical_expr_to_sql(&expr, default_dialect(), None);
            assert_eq!(result, Some("true".to_string()));
        }
    }

    mod insert_where_clause_tests {
        use super::super::insert_where_clause;

        #[test]
        fn test_no_existing_where() {
            let sql = "SELECT * FROM t";
            let result = insert_where_clause(sql, "\"a\" > 1").unwrap();
            assert_eq!(result, "SELECT * FROM t WHERE \"a\" > 1");
        }

        #[test]
        fn test_existing_where() {
            let sql = "SELECT * FROM t WHERE \"b\" = 2";
            let result = insert_where_clause(sql, "\"a\" > 1").unwrap();
            assert_eq!(result, "SELECT * FROM t WHERE \"b\" = 2 AND (\"a\" > 1)");
        }

        #[test]
        fn test_no_where_with_order_by() {
            let sql = "SELECT * FROM t ORDER BY a";
            let result = insert_where_clause(sql, "\"x\" = 1").unwrap();
            assert_eq!(result, "SELECT * FROM t WHERE \"x\" = 1 ORDER BY a");
        }

        #[test]
        fn test_no_where_with_limit() {
            let sql = "SELECT * FROM t LIMIT 10";
            let result = insert_where_clause(sql, "\"x\" = 1").unwrap();
            assert_eq!(result, "SELECT * FROM t WHERE \"x\" = 1 LIMIT 10");
        }

        #[test]
        fn test_existing_where_with_order_by_and_limit() {
            let sql = "SELECT * FROM t WHERE \"a\" = 1 ORDER BY b LIMIT 5";
            let result = insert_where_clause(sql, "\"c\" > 3").unwrap();
            assert_eq!(
                result,
                "SELECT * FROM t WHERE \"a\" = 1 AND (\"c\" > 3) ORDER BY b LIMIT 5"
            );
        }

        #[test]
        fn test_clause_words_in_literals_and_quoted_names_are_not_clauses() {
            let sql = "SELECT \"a LIMIT b\" FROM t WHERE (\"name\" = 'x ORDER BY y LIMIT 1 GROUP BY z HAVING w')";
            assert_eq!(
                insert_where_clause(sql, "\"c\" > 3").unwrap(),
                format!("{sql} AND (\"c\" > 3)")
            );
            assert_eq!(
                insert_where_clause("SELECT \"a LIMIT b\" FROM t", "\"c\" > 3").unwrap(),
                "SELECT \"a LIMIT b\" FROM t WHERE \"c\" > 3"
            );
            let sql = "SELECT `a WHERE b` FROM t LIMIT 2";
            assert_eq!(
                insert_where_clause(sql, "`c` > 3").unwrap(),
                "SELECT `a WHERE b` FROM t WHERE `c` > 3 LIMIT 2"
            );
        }

        #[test]
        fn test_clause_words_in_a_bare_literal_are_not_clauses() {
            let sql = "SELECT * FROM t WHERE \"name\" = 'x ORDER BY y LIMIT 1'";
            assert_eq!(
                insert_where_clause(sql, "\"c\" > 3").unwrap(),
                format!("{sql} AND (\"c\" > 3)")
            );
        }

        #[test]
        fn test_clause_words_inside_parentheses_are_not_clauses() {
            let sql =
                "SELECT * FROM t WHERE (\"a\" IN (SELECT \"b\" FROM u ORDER BY \"b\" LIMIT 3))";
            assert_eq!(
                insert_where_clause(sql, "\"c\" > 3").unwrap(),
                format!("{sql} AND (\"c\" > 3)")
            );
        }

        #[test]
        fn test_a_query_with_a_backslash_takes_no_condition() {
            assert_eq!(
                insert_where_clause(
                    "SELECT * FROM t WHERE \"name\" = 'a\\' LIMIT 3",
                    "\"c\" > 3"
                ),
                None
            );
        }

        #[test]
        fn test_offsets_after_a_multi_line_non_ascii_literal() {
            assert_eq!(
                insert_where_clause(
                    "SELECT * FROM t WHERE \"name\" = 'é\nü' LIMIT 3",
                    "\"c\" > 3"
                )
                .unwrap(),
                "SELECT * FROM t WHERE \"name\" = 'é\nü' AND (\"c\" > 3) LIMIT 3"
            );
        }

        #[test]
        fn test_a_query_that_does_not_tokenize_takes_no_condition() {
            assert_eq!(
                insert_where_clause("SELECT * FROM t WHERE \"a\" = 'x", "\"c\" > 3"),
                None
            );
        }

        #[test]
        fn test_no_where_with_order_by_and_limit() {
            let sql = "SELECT * FROM t ORDER BY b LIMIT 5";
            let result = insert_where_clause(sql, "\"c\" > 3").unwrap();
            assert_eq!(result, "SELECT * FROM t WHERE \"c\" > 3 ORDER BY b LIMIT 5");
        }
    }
}
