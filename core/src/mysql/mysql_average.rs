//! Sends `avg` of an integer to MySQL as the average of a `DOUBLE`.
//!
//! DataFusion averages integers as `Float64`. MySQL averages them as a `DECIMAL` with
//! `div_precision_increment` (4) decimals, so the average of a one and 49,999 zeros is `0.0000`
//! there. A statement is federated before DataFusion's type coercion, so nothing has cast the
//! argument yet.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::DFSchema;
use datafusion::error::Result;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{lit, Expr, ExprSchemable, Extension, LogicalPlan};
use datafusion_federation::FederatedPlanNode;

/// Rewrites `avg(i)` to `avg(i * 1E0)` for every integer `i` in a federated statement, and keeps
/// the names of its columns. MySQL before 8.0.17 has no `CAST(… AS DOUBLE)`.
///
/// # Errors
///
/// Returns an error if the plan cannot be rebuilt around a rewritten expression.
pub(crate) fn average_integers_as_doubles(plan: LogicalPlan) -> Result<LogicalPlan> {
    let LogicalPlan::Extension(extension) = &plan else {
        return rewrite_averages(plan);
    };
    let Some(node) = extension.node.as_any().downcast_ref::<FederatedPlanNode>() else {
        return Ok(plan);
    };
    Ok(LogicalPlan::Extension(Extension {
        node: Arc::new(FederatedPlanNode::new_with_query_type(
            rewrite_averages(node.plan().clone())?,
            Arc::clone(node.planner()),
            node.query_type(),
        )),
    }))
}

fn rewrite_averages(plan: LogicalPlan) -> Result<LogicalPlan> {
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
                .transform_up(|expr| Ok(average_as_double(expr, &schema)))?
                .update_data(|expr| name.restore(expr)))
        })
    })
    .map(|plan| plan.data)
}

fn average_as_double(mut expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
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
    *arg = std::mem::take(arg) * lit(1.0_f64);
    Transformed::yes(expr)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;
    use datafusion::sql::unparser::{dialect::MySqlDialect, Unparser};

    #[tokio::test]
    async fn only_the_average_of_an_integer_is_rewritten() {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE t (g INT, i INT, u BIGINT UNSIGNED, f DOUBLE, d DECIMAL(12, 3))")
            .await
            .expect("table to plan")
            .collect()
            .await
            .expect("table to be created");
        for (select, expected) in [
            ("avg(i)", "avg((`t`.`i` * 1E0))"),
            ("avg(u)", "avg((`t`.`u` * 1E0))"),
            ("avg(i + 1)", "avg(((`t`.`i` + 1) * 1E0))"),
            ("avg(DISTINCT i)", "avg(DISTINCT (`t`.`i` * 1E0))"),
            ("avg(i) OVER ()", "avg((`t`.`i` * 1E0)) OVER"),
            ("avg(f)", "avg(`t`.`f`)"),
            ("avg(d)", "avg(`t`.`d`)"),
            ("sum(i)", "sum(`t`.`i`)"),
        ] {
            let plan = ctx
                .sql(&format!("SELECT {select} FROM t"))
                .await
                .expect("query to plan")
                .into_unoptimized_plan();
            let schema = Arc::clone(plan.schema());
            let rewritten = average_integers_as_doubles(plan).expect("plan to be rewritten");
            assert_eq!(rewritten.schema(), &schema, "{select}");
            let sql = Unparser::new(&MySqlDialect {})
                .plan_to_sql(&rewritten)
                .expect("plan to unparse")
                .to_string();
            assert!(sql.contains(expected), "{select}: {sql}");
        }
        let subquery = ctx
            .sql("SELECT g FROM t WHERE f > (SELECT avg(i) FROM t) GROUP BY g HAVING avg(i) > 1")
            .await
            .expect("query to plan")
            .into_unoptimized_plan();
        let sql = Unparser::new(&MySqlDialect {})
            .plan_to_sql(&average_integers_as_doubles(subquery).expect("plan to be rewritten"))
            .expect("plan to unparse")
            .to_string();
        assert_eq!(sql.matches("avg((`t`.`i` * 1E0))").count(), 2, "{sql}");
    }
}
