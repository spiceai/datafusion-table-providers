//! Constants written as text with an offset from UTC.
//!
//! `DataFusion` reads `'2026-12-05 00:00:00+09:00'` as 15:00 of the day before, in UTC, for a
//! `timestamp` and a `date` too, and it types `TIMESTAMPTZ '…'` as a `timestamp`. `PostgreSQL`
//! applies the offset only for a `timestamptz`. For the other two it ignores the offset and
//! takes the day and the time as written. So a plan is sent with the text of what `DataFusion`
//! reads.

use datafusion::{
    arrow::datatypes::{DataType, Date32Type, TimeUnit},
    common::{
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
        DFSchema, Result, ScalarValue,
    },
    logical_expr::{Case, Expr, ExprSchemable, LogicalPlan, Operator},
};

use super::{supported_functions::expression_scope, zoned_timestamps::in_place_of_text};

/// The functions that read text next to a timestamp as one.
const ONE_TYPE: [&str; 5] = ["coalesce", "date_bin", "greatest", "least", "nullif"];

/// `plan` with the offset of every constant the engine would ignore applied to it.
pub(super) fn apply_offsets(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    if !has_an_offset(&plan)? {
        return Ok(Transformed::no(plan));
    }
    plan.transform_down_with_subqueries(|node| {
        let schema = expression_scope(&node);
        // The columns of the other nodes are named after their expressions.
        let keeps_names = !matches!(
            node,
            LogicalPlan::Filter(_)
                | LogicalPlan::Join(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::TableScan(_)
        );
        node.map_expressions(|expr| match &schema {
            Some(schema) => apply_offsets_in(expr, schema, keeps_names),
            None => apply_offsets_in(expr, &DFSchema::empty(), keeps_names),
        })
    })
}

/// Whether [`apply_offsets`] has nothing left to do in `plan`.
pub(super) fn offsets_are_applied(plan: &LogicalPlan) -> Result<bool> {
    Ok(!has_an_offset(plan)? || !apply_offsets(plan.clone())?.transformed)
}

/// Whether any text in `plan` is a time with an offset, whatever it is used for.
fn has_an_offset(plan: &LogicalPlan) -> Result<bool> {
    let timestamp = DataType::Timestamp(TimeUnit::Nanosecond, None);
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            found = expr.exists(|expr| Ok(text_in_utc(expr, &timestamp).is_some()))?;
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    Ok(found)
}

/// [`apply_offsets`] for one expression over the columns of `schema`. `keeps_names` is for one
/// that a column is named after.
pub(super) fn apply_offsets_in(
    expr: Expr,
    schema: &DFSchema,
    keeps_names: bool,
) -> Result<Transformed<Expr>> {
    expr.transform_down(|mut expr| {
        let changed = match &mut expr {
            Expr::Cast(cast) if ignores_offsets(cast.field.data_type()) => {
                apply_offset(&mut cast.expr, cast.field.data_type(), keeps_names)
            }
            Expr::TryCast(cast) if ignores_offsets(cast.field.data_type()) => {
                apply_offset(&mut cast.expr, cast.field.data_type(), keeps_names)
            }
            Expr::BinaryExpr(binary) if is_comparison(binary.op) => apply_offsets_beside(
                vec![&mut *binary.left, &mut *binary.right],
                schema,
                keeps_names,
            ),
            Expr::Between(between) => apply_offsets_beside(
                vec![&mut *between.expr, &mut *between.low, &mut *between.high],
                schema,
                keeps_names,
            ),
            Expr::InList(in_list) => apply_offsets_beside(
                std::iter::once(&mut *in_list.expr)
                    .chain(&mut in_list.list)
                    .collect(),
                schema,
                keeps_names,
            ),
            Expr::Case(Case {
                expr: value,
                when_then_expr,
                else_expr,
            }) => {
                let (whens, thens): (Vec<_>, Vec<_>) = when_then_expr
                    .iter_mut()
                    .map(|(when, then)| (&mut **when, &mut **then))
                    .unzip();
                // Without a value, each `WHEN` is a condition of its own.
                let compared = match value {
                    Some(value) => std::iter::once(&mut **value).chain(whens).collect(),
                    None => vec![],
                };
                let results = thens.into_iter().chain(else_expr.as_deref_mut()).collect();
                let in_compared = apply_offsets_beside(compared, schema, keeps_names);
                apply_offsets_beside(results, schema, keeps_names) || in_compared
            }
            Expr::ScalarFunction(function) if ONE_TYPE.contains(&function.func.name()) => {
                apply_offsets_beside(function.args.iter_mut().collect(), schema, keeps_names)
            }
            _ => false,
        };
        Ok(if changed {
            Transformed::yes(expr)
        } else {
            Transformed::no(expr)
        })
    })
}

/// Applies the offsets of the constants among `operands`, which both engines read in the type
/// of the others.
fn apply_offsets_beside(operands: Vec<&mut Expr>, schema: &DFSchema, keeps_names: bool) -> bool {
    let types = operands.iter().filter_map(|operand| {
        let data_type = operand.get_type(schema).ok()?;
        ignores_offsets(&data_type).then_some(data_type)
    });
    // A date next to a timestamp is compared as one.
    let Some(data_type) = types.max_by_key(|data_type| *data_type != DataType::Date32) else {
        return false;
    };
    operands.into_iter().fold(false, |changed, operand| {
        apply_offset(operand, &data_type, keeps_names) || changed
    })
}

/// Replaces `expr` if it is text whose offset the engine ignores when it reads a `data_type`.
fn apply_offset(expr: &mut Expr, data_type: &DataType, keeps_names: bool) -> bool {
    let Some(text) = text_in_utc(expr, data_type) else {
        return false;
    };
    *expr = if keeps_names {
        in_place_of_text(expr.schema_name().to_string(), text)
    } else {
        Expr::Literal(text, None)
    };
    true
}

/// What `DataFusion` reads as a `data_type` in `expr`, if that is text with more than a day and
/// a time in it: the same without an offset.
fn text_in_utc(expr: &Expr, data_type: &DataType) -> Option<ScalarValue> {
    let Expr::Literal(value, _) = expr else {
        return None;
    };
    let text = value.try_as_str()??;
    let is_plain = |c: char| c.is_ascii_digit() || matches!(c, ':' | '.' | ' ' | 'T' | 't');
    // After the year and the month, where a `-` is no offset.
    if text.chars().skip(8).all(is_plain) {
        return None;
    }
    let read = |data_type: &DataType| {
        ScalarValue::Utf8(Some(text.to_string()))
            .cast_to(data_type)
            .ok()
    };
    let in_utc = if *data_type == DataType::Date32 {
        match read(data_type)? {
            ScalarValue::Date32(Some(days)) => Date32Type::to_naive_date_opt(days)?.to_string(),
            _ => return None,
        }
    } else {
        // Microseconds reach further than nanoseconds.
        let time = [TimeUnit::Nanosecond, TimeUnit::Microsecond]
            .iter()
            .find_map(|unit| read(&DataType::Timestamp(*unit, None)))?;
        match time {
            ScalarValue::TimestampNanosecond(Some(nanos), _) => {
                chrono::DateTime::from_timestamp_nanos(nanos)
            }
            ScalarValue::TimestampMicrosecond(Some(micros), _) => {
                chrono::DateTime::from_timestamp_micros(micros)?
            }
            _ => return None,
        }
        .naive_utc()
        .to_string()
    };
    // `PostgreSQL` writes the year 10000 without a sign, and the years before 1 as BC. Those
    // are too early for `DataFusion` to hold in nanoseconds, so it reads no such text itself.
    let in_utc = in_utc.trim_start_matches('+');
    if in_utc.starts_with('-') || in_utc.starts_with("0000") {
        return None;
    }
    ScalarValue::Utf8(Some(in_utc.to_string()))
        .cast_to(&value.data_type())
        .ok()
}

/// Whether `PostgreSQL` ignores an offset in text it reads as a `data_type`.
fn ignores_offsets(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(_, None) | DataType::Date32)
}

fn is_comparison(op: Operator) -> bool {
    matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_offset_is_applied_to_the_day_and_the_time() {
        let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let text = |text: &str| Expr::Literal(ScalarValue::Utf8(Some(text.to_string())), None);
        for (written, as_timestamp, as_date) in [
            // The next day in Seoul, and the day before in Newfoundland.
            (
                "2026-12-05T00:00:00+09:00",
                "2026-12-04 15:00:00",
                "2026-12-04",
            ),
            (
                "2026-12-04 21:00:00-03:30",
                "2026-12-05 00:30:00",
                "2026-12-05",
            ),
            (
                "2026-12-05 00:00:00 +09",
                "2026-12-04 15:00:00",
                "2026-12-04",
            ),
            ("2026-12-05T00:00:00Z", "2026-12-05 00:00:00", "2026-12-05"),
            (
                "2026-12-05T00:00:00.123456+0900",
                "2026-12-04 15:00:00.123456",
                "2026-12-04",
            ),
            // Winter time, then summer time.
            (
                "2026-12-05 00:00:00 America/New_York",
                "2026-12-05 05:00:00",
                "2026-12-05",
            ),
            (
                "2026-07-05 22:00:00 America/New_York",
                "2026-07-06 02:00:00",
                "2026-07-06",
            ),
            // Past what nanoseconds hold.
            (
                "9999-12-31T23:00:00-05:00",
                "10000-01-01 04:00:00",
                "10000-01-01",
            ),
            (
                "1500-01-01T00:00:00+01:00",
                "1499-12-31 23:00:00",
                "1499-12-31",
            ),
        ] {
            let in_utc = |data_type| text_in_utc(&text(written), data_type);
            let expected = |text: &str| Some(ScalarValue::Utf8(Some(text.to_string())));
            assert_eq!(in_utc(&timestamp), expected(as_timestamp), "{written}");
            assert_eq!(in_utc(&DataType::Date32), expected(as_date), "{written}");
        }
        for same in [
            "2026-12-05",
            "2026-12-05 00:00:00",
            "2026-12-05T00:00:00.123456",
            "20261205",
            "0001-01-01T00:00:00+09:00",
            "infinity",
            "now",
            "2026-12-05 and more",
            "%2026-12-05 00:00:00+09:00%",
            "",
        ] {
            assert_eq!(text_in_utc(&text(same), &timestamp), None, "{same}");
        }
        let kept = Expr::Literal(
            ScalarValue::Utf8View(Some("2026-12-05T00:00:00+09:00".to_string())),
            None,
        );
        assert_eq!(
            text_in_utc(&kept, &timestamp),
            Some(ScalarValue::Utf8View(Some(
                "2026-12-04 15:00:00".to_string()
            )))
        );
    }
}
