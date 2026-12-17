//! Constants written as text with an offset from UTC.
//!
//! `DataFusion` reads `'2026-12-05 00:00:00+09:00'` as 15:00 of the day before, in UTC, for a
//! `timestamp` and a `date` too, and it types `TIMESTAMPTZ '…'` as a `timestamp`. `PostgreSQL`
//! applies the offset only for a `timestamptz`. For the other two it ignores the offset and
//! takes the day and the time as written. So a plan is sent with the text of what `DataFusion`
//! reads.

use chrono::Datelike;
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

/// A plan or an expression, with the offset applied of each constant the engine would ignore
/// it in.
pub(super) struct Applied<T> {
    pub result: Transformed<T>,
    /// Whether a constant is left that the engine reads as another time.
    pub incomplete: bool,
}

/// Applies the offsets in `plan`.
pub(super) fn apply_offsets(plan: LogicalPlan) -> Result<Applied<LogicalPlan>> {
    let mut incomplete = false;
    if !has_an_offset(&plan)? {
        return Ok(Applied {
            result: Transformed::no(plan),
            incomplete,
        });
    }
    let result = plan.transform_down_with_subqueries(|node| {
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
        node.map_expressions(|expr| {
            let before = keeps_names.then(|| (expr.clone(), expr.schema_name().to_string()));
            let applied = match &schema {
                Some(schema) => apply_offsets_in(expr, schema, keeps_names),
                None => apply_offsets_in(expr, &DFSchema::empty(), keeps_names),
            }?;
            incomplete |= applied.incomplete;
            match before {
                // The name of an aggregate holds the text of its `FILTER`.
                Some((expr, name)) if applied.result.data.schema_name().to_string() != name => {
                    incomplete = true;
                    Ok(Transformed::no(expr))
                }
                _ => Ok(applied.result),
            }
        })
    })?;
    Ok(Applied { result, incomplete })
}

/// Whether [`apply_offsets`] has nothing left to do in `plan`, and left nothing.
pub(super) fn offsets_are_applied(plan: &LogicalPlan) -> Result<bool> {
    if !has_an_offset(plan)? {
        return Ok(true);
    }
    let applied = apply_offsets(plan.clone())?;
    Ok(!applied.result.transformed && !applied.incomplete)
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

/// Applies the offsets in one expression over the columns of `schema`. `keeps_names` is for
/// one that a column is named after.
pub(super) fn apply_offsets_in(
    expr: Expr,
    schema: &DFSchema,
    keeps_names: bool,
) -> Result<Applied<Expr>> {
    let mut offsets = Offsets {
        schema,
        keeps_names,
        incomplete: false,
    };
    let result = expr.transform_down(|mut expr| {
        Ok(if offsets.apply_under(&mut expr) {
            Transformed::yes(expr)
        } else {
            Transformed::no(expr)
        })
    })?;
    Ok(Applied {
        result,
        incomplete: offsets.incomplete,
    })
}

struct Offsets<'a> {
    schema: &'a DFSchema,
    keeps_names: bool,
    incomplete: bool,
}

impl Offsets<'_> {
    /// Applies the offsets of the constants that are operands of `expr`, and returns whether
    /// there are any.
    fn apply_under(&mut self, expr: &mut Expr) -> bool {
        match expr {
            Expr::Cast(cast) if ignores_offsets(cast.field.data_type()) => {
                self.apply(&mut cast.expr, cast.field.data_type())
            }
            Expr::TryCast(cast) if ignores_offsets(cast.field.data_type()) => {
                self.apply(&mut cast.expr, cast.field.data_type())
            }
            Expr::BinaryExpr(binary) if is_comparison(binary.op) => {
                self.apply_beside(vec![&mut *binary.left, &mut *binary.right])
            }
            Expr::Between(between) => self.apply_beside(vec![
                &mut *between.expr,
                &mut *between.low,
                &mut *between.high,
            ]),
            Expr::InList(in_list) => self.apply_beside(
                std::iter::once(&mut *in_list.expr)
                    .chain(&mut in_list.list)
                    .collect(),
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
                let in_compared = self.apply_beside(compared);
                self.apply_beside(results) || in_compared
            }
            Expr::ScalarFunction(function) if ONE_TYPE.contains(&function.func.name()) => {
                self.apply_beside(function.args.iter_mut().collect())
            }
            _ => false,
        }
    }

    /// Applies the offsets of the constants among `operands`, which both engines read in the
    /// type of the others.
    fn apply_beside(&mut self, operands: Vec<&mut Expr>) -> bool {
        let types = operands.iter().filter_map(|operand| {
            let data_type = operand.get_type(self.schema).ok()?;
            ignores_offsets(&data_type).then_some(data_type)
        });
        // A date next to a timestamp is compared as one.
        let Some(data_type) = types.max_by_key(|data_type| *data_type != DataType::Date32) else {
            return false;
        };
        operands.into_iter().fold(false, |changed, operand| {
            self.apply(operand, &data_type) || changed
        })
    }

    /// Replaces `expr` if it is text whose offset the engine ignores when it reads a
    /// `data_type`.
    fn apply(&mut self, expr: &mut Expr, data_type: &DataType) -> bool {
        let Some(text) = text_in_utc(expr, data_type) else {
            return false;
        };
        let Some(text) = text else {
            self.incomplete = true;
            return false;
        };
        *expr = if self.keeps_names {
            in_place_of_text(expr.schema_name().to_string(), text)
        } else {
            Expr::Literal(text, None)
        };
        true
    }
}

/// What `DataFusion` reads as a `data_type` in `expr`, if that is text with more than a day and
/// a time in it: the same without an offset, or `None` if `PostgreSQL` cannot hold that.
fn text_in_utc(expr: &Expr, data_type: &DataType) -> Option<Option<ScalarValue>> {
    let Expr::Literal(value, _) = expr else {
        return None;
    };
    let text = value.try_as_str()??;
    if !text.starts_with(|c: char| c.is_ascii_digit()) {
        return None;
    }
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
    let (time, format) = if *data_type == DataType::Date32 {
        match read(data_type)? {
            ScalarValue::Date32(Some(days)) => {
                let day = Date32Type::to_naive_date_opt(days)?;
                (day.and_time(chrono::NaiveTime::MIN), "%m-%d")
            }
            _ => return None,
        }
    } else {
        // Microseconds reach further than nanoseconds.
        let time = [TimeUnit::Nanosecond, TimeUnit::Microsecond]
            .iter()
            .find_map(|unit| read(&DataType::Timestamp(*unit, None)))?;
        let time = match time {
            // `PostgreSQL` would round it to a microsecond.
            ScalarValue::TimestampNanosecond(Some(nanos), _) if nanos % 1_000 != 0 => {
                return Some(None)
            }
            ScalarValue::TimestampNanosecond(Some(nanos), _) => {
                chrono::DateTime::from_timestamp_nanos(nanos)
            }
            ScalarValue::TimestampMicrosecond(Some(micros), _) => {
                chrono::DateTime::from_timestamp_micros(micros)?
            }
            _ => return None,
        };
        (time.naive_utc(), "%m-%d %H:%M:%S%.f")
    };
    // `PostgreSQL` has no year 0: the one before 1 is 1 BC.
    let (year, rest) = (time.year(), time.format(format));
    let in_utc = if year > 0 {
        format!("{year:04}-{rest}")
    } else {
        format!("{:04}-{rest} BC", 1 - year)
    };
    let in_utc = ScalarValue::Utf8(Some(in_utc));
    Some(Some(in_utc.cast_to(&value.data_type()).ok()?))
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
            ("0001-01-01T00:00:00Z", "0001-01-01 00:00:00", "0001-01-01"),
            (
                "0001-01-01T00:00:00+09:00",
                "0001-12-31 15:00:00 BC",
                "0001-12-31 BC",
            ),
            (
                "1500-01-01T00:00:00+01:00",
                "1499-12-31 23:00:00",
                "1499-12-31",
            ),
        ] {
            let in_utc = |data_type| text_in_utc(&text(written), data_type);
            let expected = |text: &str| Some(Some(ScalarValue::Utf8(Some(text.to_string()))));
            assert_eq!(in_utc(&timestamp), expected(as_timestamp), "{written}");
            assert_eq!(in_utc(&DataType::Date32), expected(as_date), "{written}");
        }
        for same in [
            "2026-12-05",
            "2026-12-05 00:00:00",
            "2026-12-05T00:00:00.123456",
            "20261205",
            "infinity",
            "now",
            "2026-12-05 and more",
            "%2026-12-05 00:00:00+09:00%",
            "",
        ] {
            assert_eq!(text_in_utc(&text(same), &timestamp), None, "{same}");
        }
        // `PostgreSQL` would round it.
        let finer = text("2026-12-05T00:00:00.0000005+09:00");
        assert_eq!(text_in_utc(&finer, &timestamp), Some(None));
        let kept = Expr::Literal(
            ScalarValue::Utf8View(Some("2026-12-05T00:00:00+09:00".to_string())),
            None,
        );
        assert_eq!(
            text_in_utc(&kept, &timestamp),
            Some(Some(ScalarValue::Utf8View(Some(
                "2026-12-04 15:00:00".to_string()
            ))))
        );
    }
}
