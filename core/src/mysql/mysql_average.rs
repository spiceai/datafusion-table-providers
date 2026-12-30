//! Sends `avg` of an integer to MySQL as the average of a decimal with digits to spare.
//!
//! DataFusion averages integers as `Float64`. MySQL averages them as a `DECIMAL` with
//! `div_precision_increment` (4) decimals, so the average of a one and 49,999 zeros is `0.0000`
//! there. A statement is federated before DataFusion's type coercion, so nothing has cast the
//! argument yet.
//!
//! `avg(i)` is sent as `avg(CAST(i AS DECIMAL(36,16))) * 1E0`. Averaging a `DOUBLE` instead would
//! lose what MySQL's exact average keeps: a sum past 2^53, and the incremental evaluation of a
//! moving window. The product makes the result the `DOUBLE` that the rest of the statement expects.
//!
//! Only the plan knows an argument's type, and only the SQL can hold a product where the plan has
//! an aggregate, so the plan marks the argument and [`MySQLAverageVisitor`] rewrites the marked call.

use std::ops::ControlFlow;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{exec_err, DFSchema};
use datafusion::error::Result;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    create_udf, Expr, ExprSchemable, Extension, LogicalPlan, ScalarUDF, Volatility,
};
use datafusion::sql::sqlparser::ast::{
    self, BinaryOperator, CastKind, ExactNumberInfo, FunctionArg, FunctionArgExpr,
    FunctionArguments, VisitorMut,
};
use datafusion_federation::FederatedPlanNode;

const AVERAGED_INTEGER_MARKER: &str = "__mysql_averaged_integer";

/// Returns `Float64`, the type DataFusion averages an integer as.
static AVERAGED_INTEGER: LazyLock<ScalarUDF> = LazyLock::new(|| {
    create_udf(
        AVERAGED_INTEGER_MARKER,
        vec![DataType::Float64],
        DataType::Float64,
        Volatility::Immutable,
        Arc::new(|_| exec_err!("{AVERAGED_INTEGER_MARKER} is only written as SQL")),
    )
});

/// Marks the argument of every `avg` of an integer in a federated statement, and keeps the names
/// and types of its columns.
///
/// # Errors
///
/// Returns an error if the plan cannot be rebuilt around a marked expression.
pub(crate) fn mark_averaged_integers(plan: LogicalPlan) -> Result<LogicalPlan> {
    let LogicalPlan::Extension(extension) = &plan else {
        return mark_plan(plan);
    };
    let Some(node) = extension.node.as_any().downcast_ref::<FederatedPlanNode>() else {
        return Ok(plan);
    };
    Ok(LogicalPlan::Extension(Extension {
        node: Arc::new(FederatedPlanNode::new_with_query_type(
            mark_plan(node.plan().clone())?,
            Arc::clone(node.planner()),
            node.query_type(),
        )),
    }))
}

fn mark_plan(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| {
        let input = match &node {
            LogicalPlan::Aggregate(aggregate) => &aggregate.input,
            LogicalPlan::Window(window) => &window.input,
            _ => return Ok(Transformed::no(node)),
        };
        let schema = Arc::clone(input.schema());
        let names = NamePreserver::new_for_projection();
        node.map_expressions(|expr| {
            let name = names.save(&expr);
            Ok(expr
                .transform_up(|expr| Ok(mark_average(expr, &schema)))?
                .update_data(|expr| name.restore(expr)))
        })
    })
    .map(|plan| plan.data)
}

fn mark_average(mut expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    let args = match &mut expr {
        Expr::AggregateFunction(call) if call.func.name() == "avg" => &mut call.params.args,
        Expr::WindowFunction(call) if call.fun.name() == "avg" => &mut call.params.args,
        _ => return Transformed::no(expr),
    };
    let [arg] = args.as_mut_slice() else {
        return Transformed::no(expr);
    };
    if !arg
        .get_type(schema)
        .is_ok_and(|data_type| data_type.is_integer())
    {
        return Transformed::no(expr);
    }
    *arg = AVERAGED_INTEGER.call(vec![std::mem::take(arg)]);
    Transformed::yes(expr)
}

/// Writes each `avg` whose argument [`mark_averaged_integers`] marked.
#[derive(Default)]
pub(crate) struct MySQLAverageVisitor {}

impl VisitorMut for MySQLAverageVisitor {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<Self::Break> {
        let ast::Expr::Function(call) = expr else {
            return ControlFlow::Continue(());
        };
        let Some(argument) = only_argument(call) else {
            return ControlFlow::Continue(());
        };
        let ast::Expr::Function(marker) = argument else {
            return ControlFlow::Continue(());
        };
        if marker.name.to_string() != AVERAGED_INTEGER_MARKER {
            return ControlFlow::Continue(());
        }
        let Some(integer) = only_argument(marker) else {
            return ControlFlow::Continue(());
        };
        // `DECIMAL(36,16)` holds every `BIGINT UNSIGNED`, and gives the average 20 decimals.
        *argument = ast::Expr::Cast {
            kind: CastKind::Cast,
            expr: Box::new(integer.clone()),
            data_type: ast::DataType::Decimal(ExactNumberInfo::PrecisionAndScale(36, 16)),
            format: None,
        };
        *expr = ast::Expr::Nested(Box::new(ast::Expr::BinaryOp {
            left: Box::new(expr.clone()),
            op: BinaryOperator::Multiply,
            right: Box::new(ast::Expr::value(ast::Value::Number("1E0".into(), false))),
        }));
        ControlFlow::Continue(())
    }
}

fn only_argument(call: &mut ast::Function) -> Option<&mut ast::Expr> {
    let FunctionArguments::List(list) = &mut call.args else {
        return None;
    };
    match list.args.as_mut_slice() {
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))] => Some(argument),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;
    use datafusion::sql::sqlparser::ast::VisitMut;
    use datafusion::sql::unparser::{dialect::MySqlDialect, Unparser};

    async fn mysql_sql(ctx: &SessionContext, query: &str) -> String {
        let plan = ctx
            .sql(query)
            .await
            .expect("query to plan")
            .into_unoptimized_plan();
        let schema = Arc::clone(plan.schema());
        let marked = mark_averaged_integers(plan)
            .and_then(LogicalPlan::recompute_schema)
            .expect("plan to be marked");
        assert_eq!(marked.schema(), &schema, "{query}");
        let mut statement = Unparser::new(&MySqlDialect {})
            .plan_to_sql(&marked)
            .expect("plan to unparse");
        let _ = statement.visit(&mut MySQLAverageVisitor::default());
        statement.to_string()
    }

    #[tokio::test]
    async fn only_the_average_of_an_integer_is_rewritten() {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE t (g INT, i INT, u BIGINT UNSIGNED, f DOUBLE, d DECIMAL(12, 3))")
            .await
            .expect("table to plan")
            .collect()
            .await
            .expect("table to be created");
        let average = "(avg(CAST(`t`.`i` AS DECIMAL(36,16))) * 1E0)";
        for (select, expected) in [
            ("avg(i)", average),
            ("avg(u)", "(avg(CAST(`t`.`u` AS DECIMAL(36,16))) * 1E0)"),
            (
                "avg(i + 1)",
                "(avg(CAST((`t`.`i` + 1) AS DECIMAL(36,16))) * 1E0)",
            ),
            (
                "avg(DISTINCT i)",
                "(avg(DISTINCT CAST(`t`.`i` AS DECIMAL(36,16))) * 1E0)",
            ),
            (
                "avg(i) OVER ()",
                "(avg(CAST(`t`.`i` AS DECIMAL(36,16))) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) * 1E0)",
            ),
            ("avg(CAST(i AS DOUBLE))", "avg(CAST(`t`.`i` AS DOUBLE))"),
            ("avg(f)", "avg(`t`.`f`)"),
            ("avg(d)", "avg(`t`.`d`)"),
            ("sum(i)", "sum(`t`.`i`)"),
        ] {
            let sql = mysql_sql(&ctx, &format!("SELECT {select} FROM t")).await;
            assert!(sql.contains(expected), "{select}: {sql}");
        }
        for (query, averages) in [
            ("SELECT avg(i) * avg(i) * avg(i) * avg(i) FROM t", 4),
            (
                "SELECT g FROM t WHERE f > (SELECT avg(i) FROM t) GROUP BY g HAVING avg(i) > 1",
                2,
            ),
        ] {
            let sql = mysql_sql(&ctx, query).await;
            assert_eq!(sql.matches(average).count(), averages, "{sql}");
        }
    }
}
