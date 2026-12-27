//! Text with an offset from UTC that is read as a timestamp or a date.
//!
//! `DataFusion` reads `'2026-12-05 00:00:00+09:00'` as 15:00 of the day before, in UTC, for a
//! `timestamp` and a `date` too, and it types `TIMESTAMPTZ '…'` as a `timestamp`. `PostgreSQL`
//! applies the offset only for a `timestamptz`. For the other two it ignores the offset and
//! takes the day and the time as written. So a constant is sent as the text of what
//! `DataFusion` reads, and any other text is made a `timestamptz` first, which a session in UTC
//! reads as `DataFusion` does.
//!
//! `PostgreSQL` also reads text that `DataFusion` does not, such as
//! `'2026-12-05 12:00:00 AM +09:00'`. There is then nothing of `DataFusion`'s to send in its
//! place, and the plan cannot tell `TIMESTAMPTZ '…'` from `TIMESTAMP '…'`, so a cast of such a
//! constant to a `timestamp` or a `date` stays local, where it fails as it does on any other
//! table. Only [`WITHOUT_A_ZONE`] is sent as written. So is such text without a type, which
//! is compared as written: `PostgreSQL` reads it as the type of the column beside it.
//!
//! A cast to whole seconds or milliseconds stays local: the unparser leaves out the precision.

use chrono::Datelike;
use datafusion::{
    arrow::datatypes::{DataType, Date32Type, TimeUnit},
    common::{
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
        DFSchema, Result, ScalarValue,
    },
    logical_expr::{
        expr::{InSubquery, SetComparison},
        Case, Cast, Expr, ExprSchemable, LogicalPlan, Operator, TryCast, Union,
    },
};

use super::{
    supported_functions::expression_scope,
    zoned_timestamps::{in_place_of_text, instant_of_text, text_in_place},
};

/// The functions that read text next to a timestamp as one.
const ONE_TYPE: [&str; 5] = ["coalesce", "date_bin", "greatest", "least", "nullif"];

/// The text that `PostgreSQL` reads as a time and `DataFusion` does not read, and that is known
/// to hold no offset and no zone for `PostgreSQL` to ignore.
const WITHOUT_A_ZONE: [&str; 2] = ["infinity", "-infinity"];

/// A plan or an expression, with the offsets applied that the engine would ignore.
pub(super) struct Applied<T> {
    pub result: Transformed<T>,
    /// Whether something is left that the engine reads as another time.
    pub incomplete: bool,
}

/// Applies the offsets in `plan`. Only `is_postgres` can be sent the cast of text that is no
/// constant.
pub(super) fn apply_offsets(plan: LogicalPlan, is_postgres: bool) -> Result<Applied<LogicalPlan>> {
    let mut incomplete = false;
    if !may_hold_an_offset(&plan)? {
        debug_assert!(
            leaves_every_expression(&plan, is_postgres),
            "an offset to apply in {plan}"
        );
        return Ok(Applied {
            result: Transformed::no(plan),
            incomplete,
        });
    }
    let result = plan.transform_down_with_subqueries(|node| {
        if let LogicalPlan::Union(union) = &node {
            incomplete |= mixes_text_and_time(union);
        }
        let schema = expression_scope(&node);
        let keeps_names = keeps_names(&node);
        node.map_expressions(|expr| {
            if !may_hold_an_offset_in(&expr)? {
                debug_assert!(
                    leaves_as_it_is(&expr, schema.as_deref(), keeps_names, is_postgres),
                    "an offset to apply in {expr}"
                );
                return Ok(Transformed::no(expr));
            }
            let before = keeps_names.then(|| (expr.clone(), expr.schema_name().to_string()));
            let applied = match &schema {
                Some(schema) => apply_offsets_in(expr, schema, keeps_names, is_postgres),
                None => apply_offsets_in(expr, &DFSchema::empty(), keeps_names, is_postgres),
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
pub(super) fn offsets_are_applied(plan: &LogicalPlan, is_postgres: bool) -> Result<bool> {
    if !may_hold_an_offset(plan)? {
        debug_assert!(
            leaves_every_expression(plan, is_postgres),
            "an offset to apply in {plan}"
        );
        return Ok(true);
    }
    let applied = apply_offsets(plan.clone(), is_postgres)?;
    Ok(!applied.result.transformed && !applied.incomplete)
}

/// Whether the expressions of `node` name its columns, as those of a projection or an
/// aggregate do. The columns of the other nodes are named after their expressions.
fn keeps_names(node: &LogicalPlan) -> bool {
    !matches!(
        node,
        LogicalPlan::Filter(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::TableScan(_)
    )
}

/// Whether a column is text in one arm, where a constant is read in the type of the others.
fn mixes_text_and_time(union: &Union) -> bool {
    (0..union.schema.fields().len()).any(|column| {
        let has = |is: fn(&DataType) -> bool| {
            let mut arms = union.inputs.iter().map(|arm| arm.schema().fields());
            arms.any(|fields| fields.get(column).is_some_and(|f| is(f.data_type())))
        };
        has(is_text) && has(ignores_offsets)
    })
}

/// Whether there is anything in `plan` for [`Offsets`] to look at.
fn may_hold_an_offset(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            found = may_hold_an_offset_in(expr)?;
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    Ok(found)
}

/// Whether there is anything in `expr` for [`Offsets`] to look at: a cast it may have to
/// change or to refuse, or text with an offset. Without one, [`Offsets`] changes nothing and
/// leaves nothing.
fn may_hold_an_offset_in(expr: &Expr) -> Result<bool> {
    expr.exists(|expr| {
        Ok(match expr {
            Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
                is_coarse(field.data_type())
                    || (ignores_offsets(field.data_type())
                        && (!is_constant(expr) || !is_read(expr, field.data_type())))
            }
            expr => has_an_offset(expr),
        })
    })
}

/// Whether `expr` is text with an offset that `DataFusion` reads as a timestamp or as a date.
/// A date is read past leading spaces and a timestamp is not, so both are tried.
fn has_an_offset(expr: &Expr) -> bool {
    [
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        DataType::Date32,
    ]
    .iter()
    .any(|data_type| text_in_utc(expr, data_type).is_some())
}

/// Applies the offsets in one expression over the columns of `schema`. `keeps_names` is for
/// one that a column is named after.
pub(super) fn apply_offsets_in(
    expr: Expr,
    schema: &DFSchema,
    keeps_names: bool,
    is_postgres: bool,
) -> Result<Applied<Expr>> {
    // Most expressions hold no time at all, and are passed on without being rebuilt.
    if !may_hold_an_offset_in(&expr)? {
        debug_assert!(
            leaves_as_it_is(&expr, Some(schema), keeps_names, is_postgres),
            "an offset to apply in {expr}"
        );
        return Ok(Applied {
            result: Transformed::no(expr),
            incomplete: false,
        });
    }
    apply_each_offset_in(expr, schema, keeps_names, is_postgres)
}

/// Whether the whole pass of [`Offsets`] changes nothing in `expr` and leaves nothing. Debug
/// builds check with it each expression that [`may_hold_an_offset_in`] lets skip the pass.
fn leaves_as_it_is(
    expr: &Expr,
    schema: Option<&DFSchema>,
    keeps_names: bool,
    is_postgres: bool,
) -> bool {
    let empty = DFSchema::empty();
    apply_each_offset_in(
        expr.clone(),
        schema.unwrap_or(&empty),
        keeps_names,
        is_postgres,
    )
    .is_ok_and(|applied| !applied.result.transformed && !applied.incomplete)
}

/// [`leaves_as_it_is`] for each expression of `plan` and of its subqueries. Debug builds check
/// with it each plan that [`may_hold_an_offset`] lets skip the pass.
fn leaves_every_expression(plan: &LogicalPlan, is_postgres: bool) -> bool {
    let mut leaves = true;
    // The closures never fail.
    let _ = plan.apply_with_subqueries(|node| {
        let schema = expression_scope(node);
        let keeps_names = keeps_names(node);
        node.apply_expressions(|expr| {
            leaves = leaves_as_it_is(expr, schema.as_deref(), keeps_names, is_postgres);
            Ok(if leaves {
                TreeNodeRecursion::Continue
            } else {
                TreeNodeRecursion::Stop
            })
        })
    });
    leaves
}

/// [`apply_offsets_in`], for an expression that may hold one.
fn apply_each_offset_in(
    expr: Expr,
    schema: &DFSchema,
    keeps_names: bool,
    is_postgres: bool,
) -> Result<Applied<Expr>> {
    let mut offsets = Offsets {
        schema,
        keeps_names,
        is_postgres,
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
    is_postgres: bool,
    incomplete: bool,
}

impl Offsets<'_> {
    /// Applies the offsets of the constants that are operands of `expr`, and returns whether
    /// there are any.
    fn apply_under(&mut self, expr: &mut Expr) -> bool {
        match expr {
            Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
                self.apply_in_cast(expr, field.data_type())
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
            expr => {
                self.incomplete |= self.may_ignore_an_offset(expr);
                false
            }
        }
    }

    /// Applies the offsets of `expr`, which is cast to `data_type`.
    fn apply_in_cast(&mut self, expr: &mut Expr, data_type: &DataType) -> bool {
        if !ignores_offsets(data_type) && !is_coarse(data_type) {
            return false;
        }
        let Ok(from) = expr.get_type(self.schema) else {
            self.incomplete = true;
            return false;
        };
        let is_exact = match from {
            DataType::Timestamp(from, _) => {
                !matches!(data_type, DataType::Timestamp(to, _) if *to < from)
            }
            ref from => !is_text(from),
        };
        if is_coarse(data_type) && !is_exact {
            self.incomplete = true;
            return false;
        }
        if !is_text(&from) || !ignores_offsets(data_type) {
            return false;
        }
        if is_constant(expr) {
            // What only `PostgreSQL` reads may hold an offset, which it would ignore here.
            if !is_read(expr, data_type) {
                self.incomplete = true;
                return false;
            }
            return self.apply(expr, data_type);
        }
        if !self.is_postgres {
            self.incomplete = true;
            return false;
        }
        *expr = instant_of_text(std::mem::take(expr));
        true
    }

    /// Whether an operand of `expr`, which is none of the kinds above, is a constant with an
    /// offset next to a type the offset is ignored for.
    fn may_ignore_an_offset(&self, expr: &Expr) -> bool {
        let ignores = |expr: &Expr| {
            expr.get_type(self.schema)
                .map_or(true, |data_type| ignores_offsets(&data_type))
        };
        let in_subquery = match expr {
            Expr::InSubquery(InSubquery { subquery, .. })
            | Expr::SetComparison(SetComparison { subquery, .. }) => subquery
                .subquery
                .schema()
                .fields()
                .iter()
                .any(|field| ignores_offsets(field.data_type())),
            _ => false,
        };
        let (mut is_constant, mut is_ignored) = (false, in_subquery);
        // The closure never fails.
        let _ = expr.apply_children(|child| {
            is_constant |= has_an_offset(child);
            is_ignored |= ignores(child);
            Ok(TreeNodeRecursion::Continue)
        });
        is_constant && (is_ignored || ignores(expr))
    }

    /// Applies the offsets of the constants among `operands`, which both engines read in the
    /// type of the others.
    fn apply_beside(&mut self, operands: Vec<&mut Expr>) -> bool {
        let types: Vec<_> = operands
            .iter()
            .filter_map(|operand| operand.get_type(self.schema).ok())
            .collect();
        let Some(data_type) = types.iter().find(|data_type| ignores_offsets(data_type)) else {
            return false;
        };
        // `DataFusion` compares all of them as timestamps, and `PostgreSQL` each pair on its own.
        let has = |is: fn(&DataType) -> bool| types.iter().any(is);
        if has(|of| *of == DataType::Date32) && has(|of| matches!(of, DataType::Timestamp(..))) {
            self.incomplete |= operands.iter().any(|operand| has_an_offset(operand));
            return false;
        }
        let mut changed = false;
        for operand in operands {
            changed |= self.apply(operand, data_type);
        }
        changed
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
    let written = text.trim_ascii_start();
    if !written.starts_with(|c: char| c.is_ascii_digit()) {
        return None;
    }
    let is_plain = |c: char| c.is_ascii_digit() || matches!(c, ':' | '.' | ' ' | 'T' | 't');
    // After the year and the month, where a `-` is no offset.
    if written.chars().skip(8).all(is_plain) {
        return None;
    }
    let (time, format) = if *data_type == DataType::Date32 {
        match read(text, data_type)? {
            ScalarValue::Date32(Some(days)) => {
                let day = Date32Type::to_naive_date_opt(days)?;
                (day.and_time(chrono::NaiveTime::MIN), "%m-%d")
            }
            _ => return None,
        }
    } else {
        let time = match read(text, data_type)? {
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

/// What `DataFusion` reads in `text` as a `data_type`: a day, or else a timestamp.
fn read(text: &str, data_type: &DataType) -> Option<ScalarValue> {
    let read = |data_type: &DataType| {
        ScalarValue::Utf8(Some(text.to_string()))
            .cast_to(data_type)
            .ok()
    };
    if *data_type == DataType::Date32 {
        return read(data_type);
    }
    // Microseconds reach further than nanoseconds.
    [TimeUnit::Nanosecond, TimeUnit::Microsecond]
        .iter()
        .find_map(|unit| read(&DataType::Timestamp(*unit, None)))
}

/// Whether the constant `expr`, which is cast to `data_type`, is one that `DataFusion` reads
/// too, or one of [`WITHOUT_A_ZONE`]. Anything that is not text is.
fn is_read(expr: &Expr, data_type: &DataType) -> bool {
    let Expr::Literal(value, _) = expr else {
        return true;
    };
    let value = match value {
        ScalarValue::Dictionary(_, value) => value.as_ref(),
        value => value,
    };
    let Some(Some(text)) = value.try_as_str() else {
        return true;
    };
    WITHOUT_A_ZONE
        .iter()
        .any(|known| text.trim().eq_ignore_ascii_case(known))
        || read(text, data_type).is_some()
}

/// Whether `PostgreSQL` ignores an offset in text it reads as a `data_type`.
fn ignores_offsets(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(_, None) | DataType::Date32)
}

/// Whether a timestamp loses digits that `PostgreSQL` holds in a cast to `data_type`.
fn is_coarse(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, _)
    )
}

/// Whether `expr` is a constant, or stands in for one.
fn is_constant(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(..) => true,
        Expr::ScalarFunction(function) => text_in_place(function).is_some(),
        _ => false,
    }
}

fn is_text(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
        DataType::Dictionary(_, value) => is_text(value),
        _ => false,
    }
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
        // `DataFusion` reads a date past leading spaces, but not a timestamp.
        let spaced = " 2026-12-05T00:00:00+09:00";
        assert_eq!(read(spaced, &timestamp), None);
        assert_eq!(text_in_utc(&text(spaced), &timestamp), None);
        assert_eq!(
            text_in_utc(&text(spaced), &DataType::Date32),
            Some(Some(ScalarValue::Utf8(Some("2026-12-04".to_string()))))
        );
        assert!(has_an_offset(&text(spaced)));
        // Past those, what `DataFusion` reads starts with a digit, so nothing that it reads with
        // an offset is left as written for another start.
        for unread in ["+2026-12-05T00:00:00+09:00", "Dec 5 2026 00:00:00 +09:00"] {
            assert_eq!(read(unread, &timestamp), None, "{unread}");
            assert_eq!(read(unread, &DataType::Date32), None, "{unread}");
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
