//! Which timestamps in a named time zone an engine without such a type can answer.
//!
//! `DataFusion` has a timestamp type that names a zone: `ts` cast to `Timestamp(_, 'Asia/Seoul')`
//! is the same instant as `ts`, and remembers the zone for the functions that need a local time.
//! `PostgreSQL` has no such type. In both engines, `ts AT TIME ZONE 'Asia/Seoul'` turns an
//! instant into a zone-less local time and a zone-less time into an instant. `DataFusion` plans
//! it as a call of `timezone('Asia/Seoul', ts)`, and types the second result in the zone.
//!
//! [`ZonedTimestamps`] closes that gap with one invariant:
//!
//! > In the SQL sent to the engine, an expression `DataFusion` types as a timestamp in a zone
//! > is always the **instant**, as a `timestamptz`. A local time exists only between a
//! > `timezone(offset, instant)` and the function that reads it.
//!
//! Equality, order, grouping, joins and `NULL` tests on such a value are then the same
//! operation on the same 64-bit instant in both engines, so they need no argument about
//! daylight saving. Only the expressions that read or write a local time do, and they are
//! those in [`Rewriter::scalar_function`], [`Rewriter::at_time_zone`] and [`Rewriter::cast`].
//!
//! The SQL names no zone. The engine has its own copy of the time zone database, of another
//! release, and each server behind one address can have a different one. So the SQL carries
//! the zone's offsets as `DataFusion` has them, and the engine only looks them up. It costs
//! text, up to 12 KB for a zone with daylight saving each time a local time is read or
//! written.
//!
//! The rule also applies the offset of a constant such as `TIMESTAMPTZ '… 00:00:00+09:00'`,
//! for every `PostgreSQL` table: see [`apply_offsets`].
//!
//! It is an allow-list. [`ZonedTimestamps::optimizer_rule`] rewrites the expressions it
//! knows, and [`ZonedTimestamps::supports_plan`] accepts a plan only when nothing is left to
//! rewrite, so the check and the SQL cannot disagree. An expression or plan node that is not
//! listed keeps the plan local.

use std::{
    cell::OnceCell,
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex},
};

use chrono::{Datelike, NaiveDateTime, NaiveTime, Offset, TimeZone, Utc};
use datafusion::{
    arrow::{
        array::timezone::Tz,
        datatypes::{DataType, Field, FieldRef, IntervalUnit, TimeUnit},
    },
    common::{
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
        DFSchema, ExprSchema, Result, ScalarValue,
    },
    error::DataFusionError,
    logical_expr::{
        expr::{
            AggregateFunction, AggregateFunctionParams, Alias, InList, ScalarFunction,
            WindowFunction,
        },
        expr_rewriter::unnormalize_col,
        type_coercion::binary::BinaryTypeCoercer,
        Between, BinaryExpr, Case, Cast, ColumnarValue, Distinct, Expr, ExprSchemable, JoinType,
        LogicalPlan, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
        Signature, TryCast, Volatility, WindowFrameBound, WindowFrameUnits,
    },
    optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule},
};

use super::{
    supported_functions::expression_scope,
    timestamp_text::{apply_offsets, apply_offsets_in, offsets_are_applied},
};

/// `timezone(offset, value)`: `PostgreSQL`'s function behind `AT TIME ZONE`.
const TIMEZONE: &str = "timezone";
/// `coalesce(value)`: the value itself. It carries `DataFusion`'s type and column name for an
/// instant the engine has as a plain `timestamptz`.
const SAME_INSTANT: &str = "coalesce";
const INSTANT_OF_TEXT: &str = "timestamptz";

/// `width_bucket(value, thresholds)`: how many of the sorted thresholds are not above it.
const LOOKUP: &str = "width_bucket";

/// A call of a function without a name, which is its argument in parentheses. `PostgreSQL`
/// takes a subscript of an array constructor only in parentheses, and the unparser adds none.
const PARENTHESES: &str = "";

/// The units `date_trunc` truncates the local time to.
const LOCAL_UNITS: [&str; 6] = ["hour", "day", "week", "month", "quarter", "year"];

/// The units `DataFusion` truncates the instant to, whatever the zone.
const INSTANT_UNITS: [&str; 2] = ["second", "minute"];

/// The `date_part` fields that name a whole local field, spelled as both engines read them.
/// `second` and finer are left out (`DataFusion` drops the fraction) and so is `epoch`, which
/// `PostgreSQL` reads from the local time.
const LOCAL_FIELDS: [&str; 11] = [
    "minute", "hour", "day", "dow", "isodow", "doy", "week", "month", "quarter", "year", "isoyear",
];

/// A change of a zone's offset from UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OffsetChange {
    /// The first instant of the new offset, in seconds since the epoch.
    pub at: i64,
    /// Seconds east of UTC before the change.
    pub before: i32,
    /// Seconds east of UTC from the change on.
    pub after: i32,
}

/// The seconds east of UTC of `zone` at `at`, in the zone table `DataFusion` uses.
pub(crate) fn offset_at(zone: Tz, at: i64) -> Option<i32> {
    Some(
        Utc.timestamp_opt(at, 0)
            .single()?
            .with_timezone(&zone)
            .offset()
            .fix()
            .local_minus_utc(),
    )
}

/// Years the offset changes are read for. The first change is in 1845, and the zone
/// table `DataFusion` uses ends in 2099.
const FIRST_YEAR: i32 = 1840;
const LAST_YEAR: i32 = 2101;

/// Every change of `zone`'s offset, in order.
#[must_use]
pub fn offset_changes(zone: Tz) -> Vec<OffsetChange> {
    // Two changes closer than this that cancel out would be missed. The zone table holds
    // none: `every_offset_change_is_found` scans the zones with the shortest stays.
    const STEP: i64 = 5 * 86_400;
    let year = |year| {
        Utc.with_ymd_and_hms(year, 1, 1, 0, 0, 0)
            .single()
            .map_or(0, |time| time.timestamp())
    };
    let mut changes = vec![];
    let mut at = year(FIRST_YEAR);
    let Some(mut offset) = offset_at(zone, at) else {
        return changes;
    };
    while at < year(LAST_YEAR) {
        let next = at + STEP;
        if offset_at(zone, next) == Some(offset) {
            at = next;
            continue;
        }
        let (mut same, mut changed) = (at, next);
        while changed - same > 1 {
            let middle = same + (changed - same) / 2;
            if offset_at(zone, middle) == Some(offset) {
                same = middle;
            } else {
                changed = middle;
            }
        }
        let Some(after) = offset_at(zone, changed) else {
            return changes;
        };
        changes.push(OffsetChange {
            at: changed,
            before: offset,
            after,
        });
        (at, offset) = (changed, after);
    }
    changes
}

/// How the local times that start one unit (its midnights, for a day) map to instants.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Starts {
    /// Each one is a single instant, or is skipped.
    Single,
    /// Some happen twice.
    Repeated,
    /// Some are skipped, and so is the time three hours before, where `DataFusion` gives
    /// `NULL`.
    Unlike,
}

/// What the rule needs to know of a zone, in the zone table `DataFusion` uses.
///
/// The SQL carries the zone's offsets instead of its name, so the engine's own table, its
/// release and the server that answers do not matter.
#[derive(Clone, Debug)]
struct ZoneFacts {
    /// For each of [`LOCAL_UNITS`].
    starts: [Starts; LOCAL_UNITS.len()],
    /// The offsets in seconds, the one before the first change first.
    offsets: Vec<i32>,
    /// Where each offset begins, as an instant and as the local time that instant has from
    /// then on. Both are the text of a `PostgreSQL` array.
    since: String,
    since_local: String,
    /// `None` for a zone with one offset, whose hours need no lookup.
    steady_hours: Option<SteadyHours>,
}

/// The time from which the hours of a zone start when those of one fixed offset do, so that an
/// instant there is truncated to its hour without a lookup of the zone's offset.
///
/// From `since` on, every offset of the zone differs from `offset` by whole hours, and every
/// change of offset is at the start of an hour. The hour of an instant then starts at the same
/// instant in the zone and at `offset`, and no change lies between the two, so the start has
/// the instant's own offset: it is the start `DataFusion` gives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SteadyHours {
    /// In seconds since the epoch, the start of an hour. `None` if it holds for every instant.
    since: Option<i64>,
    /// In seconds, less than an hour.
    offset: i32,
}

impl SteadyHours {
    fn of(changes: &[OffsetChange]) -> Option<Self> {
        const HOUR: i64 = 3_600;
        let offset = changes.last()?.after.rem_euclid(3_600);
        let unlike = changes.iter().rev().find(|change| {
            change.before.rem_euclid(3_600) != offset
                || change.after.rem_euclid(3_600) != offset
                || (change.at + i64::from(offset)).rem_euclid(HOUR) != 0
        });
        Some(Self {
            // The first hour that starts with the newest offset that is unlike the rest.
            since: unlike
                .map(|change| change.at + (-(change.at + i64::from(offset))).rem_euclid(HOUR)),
            offset,
        })
    }
}

impl ZoneFacts {
    /// The facts of a zone by name. Finding its offset changes takes about a millisecond, so
    /// they are kept for the process.
    fn of(zone: &str) -> Option<Arc<Self>> {
        static KNOWN: LazyLock<Mutex<HashMap<String, Arc<ZoneFacts>>>> =
            LazyLock::new(Mutex::default);
        let known = || KNOWN.lock().ok()?.get(zone).cloned();
        known().or_else(|| {
            let parsed = zone.parse().ok()?;
            let facts = Arc::new(Self::new(offset_at(parsed, 0)?, &offset_changes(parsed)));
            if let Ok(mut known) = KNOWN.lock() {
                known.insert(zone.to_string(), Arc::clone(&facts));
            }
            Some(facts)
        })
    }

    /// Reads the facts from a zone's offset changes, or from its only offset.
    fn new(only: i32, changes: &[OffsetChange]) -> Self {
        let offsets = std::iter::once(changes.first().map_or(only, |change| change.before))
            .chain(changes.iter().map(|change| change.after))
            .collect();
        let since = |local: bool| {
            let times = changes.iter().filter_map(|change| {
                let offset = if local { i64::from(change.after) } else { 0 };
                let time = chrono::DateTime::from_timestamp(change.at + offset, 0)?;
                Some(format!(
                    ",\"{}{}\"",
                    time.format("%Y-%m-%d %H:%M:%S"),
                    if local { "" } else { "+00" }
                ))
            });
            format!("{{-infinity{}}}", times.collect::<String>())
        };
        let facts = |starts| Self {
            starts,
            offsets,
            since: since(false),
            since_local: since(true),
            steady_hours: SteadyHours::of(changes),
        };
        // The lookup of a local time needs them in order.
        let in_order = changes.windows(2).all(|pair| {
            pair[0].at + i64::from(pair[0].after) < pair[1].at + i64::from(pair[1].after)
        });
        if !in_order {
            return facts([Starts::Unlike; LOCAL_UNITS.len()]);
        }
        let mut starts = [Starts::Single; LOCAL_UNITS.len()];
        for change in changes {
            if skips_too_much(change) {
                return facts([Starts::Unlike; LOCAL_UNITS.len()]);
            }
            for hour in repeated_hours(change) {
                for (unit, facts) in LOCAL_UNITS.iter().zip(&mut starts) {
                    if starts_a_unit(unit, hour) {
                        *facts = Starts::Repeated;
                    }
                }
            }
        }
        facts(starts)
    }

    /// The offset in force at `time`, in seconds. `since` is [`Self::since`] for an instant
    /// and [`Self::since_local`] for a local time.
    ///
    /// `(ARRAY[…])[width_bucket(time, '{-infinity,…}')]`, a binary search on two constants.
    fn offset_at(&self, time: Expr, since: &str) -> Expr {
        if let [only] = self.offsets.as_slice() {
            int(*only)
        } else {
            let offsets: Vec<_> = self
                .offsets
                .iter()
                .map(|offset| ScalarValue::Int32(Some(*offset)))
                .collect();
            let offsets = ScalarValue::new_list_nullable(&offsets, &DataType::Int32);
            let offsets = Expr::Literal(ScalarValue::List(offsets), None);
            let since = Expr::Literal(ScalarValue::Utf8(Some(since.to_string())), None);
            let place = remote(LOOKUP, Returns::Other(DataType::Int32), vec![time, since]);
            let offsets = remote(
                PARENTHESES,
                Returns::Other(DataType::new_list(DataType::Int32, true)),
                vec![offsets],
            );
            remote(
                "array_element",
                Returns::Other(DataType::Int32),
                vec![offsets, place],
            )
        }
    }
}

fn int(value: i32) -> Expr {
    Expr::Literal(ScalarValue::Int32(Some(value)), None)
}

/// `seconds` as an interval.
fn interval(seconds: Expr) -> Expr {
    let mut args = vec![int(0); 6];
    args.push(seconds);
    remote(
        "make_interval",
        Returns::Other(DataType::Interval(IntervalUnit::MonthDayNano)),
        args,
    )
}

/// `expr`, which reads or writes a local time, if it may repeat the value it does so for.
///
/// The SQL names that value once to look up the offset and again to apply it, so it has to be
/// the same in every place: see [`is_steady`]. And a local time of a local time of a local
/// time repeats what it is made of each time, with up to 12 KB of offsets in every copy.
fn repeatable(expr: Expr) -> std::result::Result<Expr, Refused> {
    const MOST_LOOKUPS: usize = 48;
    let mut lookups = 0;
    let walked = expr.apply(|node| {
        if let Expr::ScalarFunction(function) = node {
            lookups += usize::from(is_marker(function) && function.func.name() == LOOKUP);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    if walked.is_err() || lookups > MOST_LOOKUPS || !is_steady(&expr) {
        return Err(Refused);
    }
    Ok(expr)
}

/// Whether `expr` has the same value wherever one statement repeats it. A volatile function
/// does not, and a subquery with a `LIMIT` may not.
fn is_steady(expr: &Expr) -> bool {
    expr.exists(|node| {
        Ok(node.is_volatile_node()
            || matches!(
                node,
                Expr::ScalarSubquery(_)
                    | Expr::InSubquery(_)
                    | Expr::Exists(_)
                    | Expr::SetComparison(_)
            ))
    })
    .is_ok_and(|unsteady| !unsteady)
}

/// Whether every column that reaches `node` is steady.
///
/// The SQL can hold what a column is made of in place of its name: the unparser writes out an
/// aggregate or a window function wherever a plan names its column, and the engine may do so
/// for a derived table. Nodes that only choose or order rows make no column.
fn has_steady_inputs(node: &LogicalPlan) -> bool {
    let mut steady = true;
    let walked = node.inputs().into_iter().try_for_each(|input| {
        input
            .apply(|node| {
                if !matches!(
                    node,
                    LogicalPlan::Filter(_)
                        | LogicalPlan::Sort(_)
                        | LogicalPlan::Limit(_)
                        | LogicalPlan::Join(_)
                        | LogicalPlan::TableScan(_)
                ) {
                    node.apply_expressions(|expr| {
                        steady &= is_steady(expr);
                        Ok(TreeNodeRecursion::Continue)
                    })?;
                }
                Ok(if steady {
                    TreeNodeRecursion::Continue
                } else {
                    TreeNodeRecursion::Stop
                })
            })
            .map(|_| ())
    });
    walked.is_ok() && steady
}

/// Whether `change` skips the start of a local hour or day together with the time three hours
/// before it, and that hour or day still has times after the change.
fn skips_too_much(change: &OffsetChange) -> bool {
    let (first, end) = (
        change.at + i64::from(change.before),
        change.at + i64::from(change.after),
    );
    [3_600, 86_400].into_iter().any(|unit| {
        let start = end - end.rem_euclid(unit);
        start < end && start - 3 * 3_600 >= first
    })
}

/// Who builds `PostgreSQL` packages and says so in their version.
const PACKAGERS: [&str; 3] = ["Debian", "Homebrew", "Ubuntu"];

/// Whether `version` has exactly the form `PostgreSQL`'s build gives it:
///
/// `PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on <platform>, compiled by <compiler>, 64-bit`
///
/// Engines that start theirs the same way add their name to the release, in parentheses or at
/// the end. From 10, because older ones are not tested.
fn is_postgres(version: &str) -> bool {
    let Some((release, rest)) = version
        .strip_prefix("PostgreSQL ")
        .and_then(|rest| rest.split_once(' '))
    else {
        return false;
    };
    let Some((Ok(major), Ok(_))) = release
        .split_once('.')
        .map(|(major, minor)| (major.parse::<u16>(), minor.parse::<u16>()))
    else {
        return false;
    };
    let rest = match rest.strip_prefix('(').map(|rest| rest.split_once(") ")) {
        None => rest,
        Some(Some((package, rest)))
            if package
                .split(' ')
                .next()
                .is_some_and(|packager| PACKAGERS.contains(&packager)) =>
        {
            rest
        }
        Some(_) => return false,
    };
    major >= 10
        && rest
            .strip_prefix("on ")
            .and_then(|rest| rest.split_once(", compiled by "))
            .is_some_and(|(platform, compiler)| {
                !platform.contains(' ')
                    && (compiler.ends_with(", 64-bit") || compiler.ends_with(", 32-bit"))
            })
}

/// The whole local hours that happen on both sides of `change`.
fn repeated_hours(change: &OffsetChange) -> Vec<NaiveDateTime> {
    let first = change.at + i64::from(change.after);
    let end = change.at + i64::from(change.before);
    let hour = first + (-first).rem_euclid(3_600);
    (hour..end)
        .step_by(3_600)
        .filter_map(|local| Some(chrono::DateTime::from_timestamp(local, 0)?.naive_utc()))
        .collect()
}

/// Whether a `unit` starts at `hour`.
fn starts_a_unit(unit: &str, hour: NaiveDateTime) -> bool {
    unit == "hour"
        || hour.time() == NaiveTime::MIN
            && match unit {
                "day" => true,
                "week" => hour.weekday().num_days_from_monday() == 0,
                "month" => hour.day() == 1,
                "quarter" => hour.day() == 1 && hour.month0().is_multiple_of(3),
                "year" => hour.ordinal() == 1,
                _ => false,
            }
}

/// What [`ZonedTimestamps::rewrite_write_filter`] makes of the filter of an `UPDATE` or a
/// `DELETE`.
#[derive(Clone, Debug, PartialEq)]
pub enum WriteFilter {
    /// The engine reads every time in the filter as `DataFusion` does: it is written as it is.
    Unchanged,
    /// The filter in the form the engine answers as `DataFusion` would, which is the SQL of a
    /// scan with the same filter.
    Rewritten(Expr),
    /// The filter has no such form.
    Refused,
}

/// The timestamps in a named zone that an engine can answer exactly as `DataFusion` does.
///
/// The default allows none, and keeps every expression that names a zone local.
#[derive(Clone, Debug, Default)]
pub struct ZonedTimestamps {
    allowed: bool,
}

impl ZonedTimestamps {
    /// For an engine with `PostgreSQL`'s `timestamptz`, `timezone(interval, …)`,
    /// `make_interval` and `width_bucket(…, array)`, whose sessions are in UTC.
    #[must_use]
    pub fn postgres() -> Self {
        Self { allowed: true }
    }

    /// For the server whose `version()` is `version`: as [`Self::postgres`] if that is certain
    /// to be `PostgreSQL` itself, and none otherwise. Many engines speak its protocol, and some
    /// start their version with its name.
    #[must_use]
    pub fn for_server(version: &str) -> Self {
        Self {
            allowed: is_postgres(version),
        }
    }

    /// Whether the engine is certain to be `PostgreSQL` itself ([`Self::postgres`]), so the
    /// rule sends an expression that names a zone, in `PostgreSQL`'s SQL. The default, and
    /// the rule for a server that only speaks `PostgreSQL`'s protocol, send none.
    #[must_use]
    pub fn is_postgres(&self) -> bool {
        self.allowed
    }

    /// The rule that writes a candidate plan in terms the engine shares, to run before
    /// [`Self::supports_plan`]. It leaves what it does not know unchanged.
    #[must_use]
    pub fn optimizer_rule(&self) -> Arc<dyn OptimizerRule + Send + Sync> {
        Arc::new(RewriteZonedTimestamps(self.clone()))
    }

    /// Whether the engine answers `plan` as `DataFusion` would, as far as its timestamps in a
    /// named zone go. `false` for a plan [`Self::optimizer_rule`] has not rewritten.
    #[must_use]
    pub fn supports_plan(&self, plan: &LogicalPlan) -> bool {
        offsets_are_applied(plan, self.allowed).unwrap_or(false)
            && match mentions_a_zone(plan) {
                Ok(false) => true,
                Ok(true) => self.is_rewritten(plan).unwrap_or(false),
                Err(_) => false,
            }
    }

    /// The form of a scan filter the engine answers as `DataFusion` would, or `None` to keep
    /// the filter local. `schema` is that of the scanned table.
    #[must_use]
    pub fn rewrite_filter(&self, filter: &Expr, schema: &DFSchema) -> Option<Expr> {
        self.filter_form(filter, schema).map(|(form, _)| form)
    }

    /// The form of the filter of an `UPDATE` or a `DELETE` that the engine answers as
    /// `DataFusion` would. `schema` is that of the table the statement changes.
    ///
    /// A scan keeps a filter without such a form local. A statement that changes rows runs
    /// nowhere else, so its writer has to refuse one.
    #[must_use]
    pub fn rewrite_write_filter(&self, filter: &Expr, schema: &DFSchema) -> WriteFilter {
        match self.filter_form(filter, schema) {
            Some((form, true)) => WriteFilter::Rewritten(form),
            Some((_, false)) => WriteFilter::Unchanged,
            None => WriteFilter::Refused,
        }
    }

    /// [`Self::rewrite_filter`], and whether the form differs from the filter in more than
    /// the qualifiers of its columns.
    fn filter_form(&self, filter: &Expr, schema: &DFSchema) -> Option<(Expr, bool)> {
        // The optimizer offers a filter with the table's alias on its columns, which the
        // table does not know. A scan reads one table, so the name alone finds the column.
        let unqualified = unnormalize_col(filter.clone());
        let applied = apply_offsets_in(unqualified, schema, false, self.allowed).ok()?;
        if applied.incomplete {
            return None;
        }
        let offsets_applied = applied.result.transformed;
        let unqualified = applied.result.data;
        let zoned_column = schema
            .fields()
            .iter()
            .any(|field| holds_a_zone(field.data_type()));
        if !zoned_column && !mentions_a_zone_itself(&unqualified, &|| schema).ok()? {
            return Some(if offsets_applied {
                (unqualified, true)
            } else {
                (filter.clone(), false)
            });
        }
        self.rewriter(schema, None)
            .rewrite(unqualified, Use::Key)
            .ok()
            .filter(|rewritten| rewritten.zone.is_none())
            .map(|rewritten| (rewritten.expr, rewritten.changed || offsets_applied))
    }

    /// A rewriter for the expressions of `node`, or of a filter on a table, in `schema`.
    fn rewriter<'a>(&'a self, schema: &'a DFSchema, node: Option<&'a LogicalPlan>) -> Rewriter<'a> {
        Rewriter {
            allowed: self.allowed,
            schema,
            keeps_names: false,
            node,
            steady_inputs: OnceCell::new(),
            local_inputs: OnceCell::new(),
        }
    }

    /// Whether every node of `plan` is one the rule knows, with nothing left to rewrite.
    fn is_rewritten(&self, plan: &LogicalPlan) -> Result<bool> {
        let mut supported = true;
        plan.apply(|node| {
            supported = supports_node(node)
                && match self.rewrite_node(node) {
                    Ok(Some(rewritten)) => !rewritten.transformed,
                    _ => false,
                };
            Ok(if supported {
                TreeNodeRecursion::Continue
            } else {
                TreeNodeRecursion::Stop
            })
        })?;
        Ok(supported)
    }

    /// Rewrites one node's expressions. `None` when one of them has to stay local.
    fn rewrite_node(&self, node: &LogicalPlan) -> Result<Option<Transformed<LogicalPlan>>> {
        if let LogicalPlan::Join(join) = node {
            return Ok(self.rewrite_join(node, join.clone()));
        }
        let Some(schema) = expression_scope(node) else {
            // A node without inputs has nothing in a zone, or it is not one the rule knows.
            return Ok(Some(Transformed::no(node.clone())));
        };
        let mut rewriter = self.rewriter(&schema, Some(node));
        let kept = match node {
            LogicalPlan::Projection(_) => Kept::WithAlias,
            LogicalPlan::Aggregate(_) | LogicalPlan::Window(_) => Kept::AsIs,
            _ => Kept::Unused,
        };
        rewriter.keeps_names = matches!(kept, Kept::AsIs);
        let usage = match node {
            LogicalPlan::Sort(_) | LogicalPlan::Filter(_) | LogicalPlan::TableScan(_) => Use::Key,
            _ => Use::Value,
        };
        let mut refused = false;
        let rewritten = node.clone().map_expressions(|expr| {
            if refused {
                return Ok(Transformed::no(expr));
            }
            let name = match kept {
                Kept::Unused => None,
                _ => Some(expr.schema_name().to_string()),
            };
            let Ok(rewritten) = rewriter.rewrite(expr.clone(), usage) else {
                refused = true;
                return Ok(Transformed::no(expr));
            };
            if !rewritten.changed {
                return Ok(Transformed::no(rewritten.expr));
            }
            match name {
                Some(name) if rewritten.expr.schema_name().to_string() != name => {
                    if matches!(kept, Kept::WithAlias) {
                        Ok(Transformed::yes(rewritten.expr.alias(name)))
                    } else {
                        refused = true;
                        Ok(Transformed::no(expr))
                    }
                }
                _ => Ok(Transformed::yes(rewritten.expr)),
            }
        })?;
        Ok((!refused).then_some(rewritten))
    }

    /// Rewrites a join. Each pair of keys resolves against its own side, and both have to be
    /// instants: a local time equals an instant only in one zone.
    fn rewrite_join(
        &self,
        node: &LogicalPlan,
        mut join: datafusion::logical_expr::Join,
    ) -> Option<Transformed<LogicalPlan>> {
        let mut changed = false;
        let (left, right) = (
            self.rewriter(join.left.schema(), Some(node)),
            self.rewriter(join.right.schema(), Some(node)),
        );
        let mut on = Vec::with_capacity(join.on.len());
        for (l, r) in &join.on {
            let l = left.rewrite(l.clone(), Use::Key).ok()?;
            let r = right.rewrite(r.clone(), Use::Key).ok()?;
            if (l.zone.is_some() || r.zone.is_some())
                && !(left.is_instant(&l) && right.is_instant(&r))
            {
                return None;
            }
            let is_local =
                left.is_local_time_or_start(&l.expr) || right.is_local_time_or_start(&r.expr);
            if is_local && (left.is_instant(&l) || right.is_instant(&r)) {
                return None;
            }
            changed |= l.changed || r.changed;
            on.push((l.expr, r.expr));
        }
        let filter = match join.filter {
            Some(filter) => {
                let schema = join.left.schema().join(join.right.schema()).ok()?;
                let filter = self
                    .rewriter(&schema, Some(node))
                    .rewrite(filter, Use::Key)
                    .ok()?;
                changed |= filter.changed;
                Some(filter.expr)
            }
            None => None,
        };
        join.on = on;
        join.filter = filter;
        let join = LogicalPlan::Join(join);
        Some(if changed {
            Transformed::yes(join)
        } else {
            Transformed::no(join)
        })
    }
}

/// Whether a node's output names come from its expressions, and how a new name is undone.
#[derive(Clone, Copy)]
enum Kept {
    /// The node has no output named after the expression.
    Unused,
    /// An alias keeps the name.
    WithAlias,
    /// An alias would end up inside `GROUP BY` or `OVER`.
    AsIs,
}

/// The node kinds the rule knows. Each passes its input's timestamps on unchanged, compares
/// them, or orders them.
fn supports_node(node: &LogicalPlan) -> bool {
    match node {
        LogicalPlan::Projection(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::Aggregate(_)
        | LogicalPlan::Window(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::EmptyRelation(_)
        | LogicalPlan::Distinct(Distinct::All(_))
        // A table can be declared with a column in a zone. It is a `timestamptz`, the instant.
        | LogicalPlan::TableScan(_) => true,
        // Equal types on each side, so no arm is cast on the way out.
        LogicalPlan::Union(union) => union.inputs.iter().all(|input| {
            input.schema().fields().len() == union.schema.fields().len()
                && input
                    .schema()
                    .fields()
                    .iter()
                    .zip(union.schema.fields())
                    .all(|(arm, out)| arm.data_type() == out.data_type())
        }),
        // `INTERSECT` and `EXCEPT` are planned as semi and anti joins, which the unparser
        // writes with names that do not exist.
        LogicalPlan::Join(join) => matches!(
            join.join_type,
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
        ),
        _ => false,
    }
}

/// Whether values of a type are, or contain, timestamps in a zone other than UTC.
fn holds_a_zone(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::ListView(item)
        | DataType::LargeListView(item)
        | DataType::FixedSizeList(item, _)
        | DataType::Map(item, _)
        | DataType::RunEndEncoded(_, item) => holds_a_zone(item.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| holds_a_zone(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| holds_a_zone(field.data_type())),
        DataType::Dictionary(_, value) => holds_a_zone(value),
        _ => zone_of(data_type).is_some(),
    }
}

/// The zone of a timestamp type, unless it is UTC.
fn zone_of(data_type: &DataType) -> Option<&Arc<str>> {
    match data_type {
        DataType::Timestamp(_, Some(zone)) if !is_utc(zone) => Some(zone),
        _ => None,
    }
}

/// Whether a zone name is one of the names of UTC that the Arrow types here carry.
pub(crate) fn is_utc(zone: &str) -> bool {
    ["utc", "z", "+00:00", "etc/utc"]
        .iter()
        .any(|name| zone.eq_ignore_ascii_case(name))
}

/// The first zone other than UTC that a cast, a constant or an `AT TIME ZONE` of `expr` names.
pub(crate) fn named_zone(expr: &Expr) -> Option<Arc<str>> {
    let mut zone = None;
    let _ = expr.apply(|node| {
        zone = match node {
            Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => {
                zone_of(field.data_type()).cloned()
            }
            Expr::Literal(value, _) => zone_of(&value.data_type()).cloned(),
            Expr::ScalarFunction(function) if is_at_time_zone(function) => at_zone(function)
                .filter(|zone| !is_utc(zone))
                .map(Arc::from),
            _ => None,
        };
        Ok(if zone.is_some() {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    zone
}

/// Whether `function` is `DataFusion`'s own `timezone(zone, value)`, which
/// `value AT TIME ZONE 'zone'` is planned as, and not a [`TIMEZONE`] this rule wrote.
pub(crate) fn is_at_time_zone(function: &ScalarFunction) -> bool {
    function.func.name() == TIMEZONE && !is_marker(function)
}

/// Whether `expr` holds an `AT TIME ZONE` that this rule did not rewrite. Few engines have the
/// function `DataFusion` plans it as, and those have their own time zone database, so it is not
/// sent. What cannot be walked counts as holding one.
pub(crate) fn holds_at_time_zone(expr: &Expr) -> bool {
    expr.exists(|expr| {
        Ok(matches!(expr, Expr::ScalarFunction(function) if is_at_time_zone(function)))
    })
    .unwrap_or(true)
}

/// The zone that a call for which [`is_at_time_zone`] holds names, if it is a constant.
pub(crate) fn at_zone(function: &ScalarFunction) -> Option<&str> {
    match function.args.first()? {
        Expr::Literal(zone, _) => zone.try_as_str().flatten(),
        _ => None,
    }
}

/// Whether an expression of `node` or of a node below it makes a local time of an instant.
/// What cannot be walked counts as making one.
fn makes_a_local_time(node: &LogicalPlan) -> bool {
    let is_made = |expr: &Expr| {
        Ok(match expr {
            Expr::ScalarFunction(function) => is_at_time_zone(function) || is_made_local(function),
            _ => false,
        })
    };
    node.exists(|node| {
        let exprs = node.expressions();
        Ok(exprs
            .iter()
            .any(|expr| expr.exists(is_made).unwrap_or(true)))
    })
    .unwrap_or(true)
}

/// Whether `function` is the local time that this rule made of an instant.
fn is_made_local(function: &ScalarFunction) -> bool {
    function
        .func
        .inner()
        .downcast_ref::<RemoteFunction>()
        .is_some_and(|remote| {
            remote.sql_name == TIMEZONE
                && matches!(remote.returns, Returns::Timestamp { zone: None, .. })
        })
}

fn is_instant_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(_, Some(_)))
}

/// Whether a timestamp in a zone other than UTC appears anywhere in `plan`, its subqueries
/// included.
fn mentions_a_zone(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        found = node
            .schema()
            .fields()
            .iter()
            .any(|field| holds_a_zone(field.data_type()));
        if !found {
            // Only the type of a function is looked up in the columns the node reads.
            let scope = OnceCell::new();
            let scope = || -> &DFSchema {
                scope.get_or_init(|| {
                    expression_scope(node).unwrap_or_else(|| Arc::new(DFSchema::empty()))
                })
            };
            node.apply_expressions(|expr| {
                found = mentions_a_zone_itself(expr, &scope)?;
                Ok(if found {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })?;
        }
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

/// Whether `expr` makes a timestamp in a zone other than UTC out of the columns of `schema`.
/// A column of such a type is found in the schema it comes from.
fn mentions_a_zone_itself<'a>(expr: &Expr, schema: &dyn Fn() -> &'a DFSchema) -> Result<bool> {
    expr.exists(|node| {
        Ok(match node {
            Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => {
                holds_a_zone(field.data_type())
            }
            Expr::Literal(value, _) => holds_a_zone(&value.data_type()),
            Expr::OuterReferenceColumn(field, _) | Expr::ScalarVariable(field, _) => {
                holds_a_zone(field.data_type())
            }
            Expr::Placeholder(placeholder) => placeholder
                .field
                .as_ref()
                .is_some_and(|field| holds_a_zone(field.data_type())),
            // The zone can be in the function's text, or in the session it was made for. One
            // whose type is not known gets the closer look.
            Expr::ScalarFunction(function) => {
                is_marker(function) && !replaces_text(function)
                    // The local time of an instant has no zone in its type.
                    || is_at_time_zone(function)
                    || node
                        .get_type(schema())
                        .map_or(true, |data_type| holds_a_zone(&data_type))
            }
            _ => false,
        })
    })
}

#[derive(Debug)]
struct RewriteZonedTimestamps(ZonedTimestamps);

impl OptimizerRule for RewriteZonedTimestamps {
    fn name(&self) -> &str {
        "rewrite_zoned_timestamps"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        apply_offsets(plan, self.0.allowed)?
            .result
            .transform_data(|plan| {
                if !mentions_a_zone(&plan)? {
                    return Ok(Transformed::no(plan));
                }
                plan.transform_down(|node| {
                    Ok(self
                        .0
                        .rewrite_node(&node)?
                        .unwrap_or_else(|| Transformed::no(node)))
                })
            })
    }
}

/// What the value of an expression is for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Use {
    /// Compared or ordered, so only the instant counts and its type and name do not.
    Key,
    /// Part of an output, whose type and name have to stay.
    Value,
}

/// The expression has no form the engine answers as `DataFusion` would.
struct Refused;

struct Rewritten {
    expr: Expr,
    /// The zone of the value, if it is a timestamp in one other than UTC.
    zone: Option<Arc<str>>,
    changed: bool,
}

struct Rewriter<'a> {
    allowed: bool,
    schema: &'a DFSchema,
    /// Whether an output is named after the whole expression and cannot be given an alias, so
    /// that a constant has to keep its name too.
    keeps_names: bool,
    /// The plan node the expressions are of. `None` for a filter on a table.
    node: Option<&'a LogicalPlan>,
    /// [`has_steady_inputs`] of `node`, worked out when an expression first asks.
    steady_inputs: OnceCell<bool>,
    /// Whether an input of `node` makes a local time, worked out when an expression first asks.
    local_inputs: OnceCell<bool>,
}

impl Rewriter<'_> {
    /// [`repeatable`], for an expression whose columns come from the inputs of `self.node`.
    fn repeatable(&self, expr: Expr) -> std::result::Result<Expr, Refused> {
        let steady = self
            .steady_inputs
            .get_or_init(|| self.node.is_none_or(has_steady_inputs));
        if !steady {
            return Err(Refused);
        }
        repeatable(expr)
    }

    /// Rewrites `expr` from the leaves up, so each node is looked at once.
    fn rewrite(&self, expr: Expr, usage: Use) -> std::result::Result<Rewritten, Refused> {
        let plain = |expr| {
            Ok(Rewritten {
                expr,
                zone: None,
                changed: false,
            })
        };
        match expr {
            Expr::Literal(ref value, _) => match zone_of(&value.data_type()) {
                Some(zone) => self.constant_in_zone(value, zone, &expr, usage),
                None if holds_a_zone(&value.data_type()) => Err(Refused),
                None => plain(expr),
            },
            Expr::Column(ref column) => {
                let field = self.schema.field_from_column(column).map_err(|_| Refused)?;
                let zone = zone_of(field.data_type()).cloned();
                if zone.is_none() && holds_a_zone(field.data_type()) {
                    return Err(Refused);
                }
                Ok(Rewritten {
                    expr,
                    zone,
                    changed: false,
                })
            }
            Expr::Alias(Alias {
                expr,
                relation,
                name,
                metadata,
            }) => {
                let inner = self.rewrite(*expr, usage)?;
                Ok(Rewritten {
                    expr: Expr::Alias(Alias {
                        expr: Box::new(inner.expr),
                        relation,
                        name,
                        metadata,
                    }),
                    ..inner
                })
            }
            Expr::Cast(cast) => self.cast(cast, usage),
            Expr::ScalarFunction(function) => self.scalar_function(function, usage),
            Expr::BinaryExpr(binary) if is_logical(binary.op) => self.logical(binary),
            Expr::BinaryExpr(binary) => self.binary(binary),
            Expr::Between(between) => self.between(between),
            Expr::InList(list) => self.in_list(list),
            Expr::Case(case) => self.case(case),
            Expr::IsNull(inner) => self.null_test(*inner, usage, Expr::IsNull),
            Expr::IsNotNull(inner) => self.null_test(*inner, usage, Expr::IsNotNull),
            Expr::AggregateFunction(aggregate) => self.aggregate(aggregate),
            Expr::WindowFunction(window) => self.window(*window),
            // A subquery is not rewritten, so it must not mention a zone.
            Expr::ScalarSubquery(ref subquery) => {
                if mentions_a_zone(&subquery.subquery).unwrap_or(true) {
                    return Err(Refused);
                }
                plain(expr)
            }
            Expr::Exists(ref exists) => {
                if mentions_a_zone(&exists.subquery.subquery).unwrap_or(true) {
                    return Err(Refused);
                }
                plain(expr)
            }
            Expr::InSubquery(ref in_subquery) => {
                if mentions_a_zone(&in_subquery.subquery.subquery).unwrap_or(true) {
                    return Err(Refused);
                }
                self.children(expr)
            }
            Expr::SetComparison(_) | Expr::OuterReferenceColumn(..) => Err(Refused),
            expr => self.children(expr),
        }
    }

    /// Any other expression: its children are rewritten as values. Neither they nor the
    /// expression itself may be a timestamp in a zone, because nothing is known about what
    /// the engine does with it. The same goes for a local time made of one.
    fn children(&self, expr: Expr) -> std::result::Result<Rewritten, Refused> {
        let mut changed = false;
        let mut reads_a_local_time = false;
        let mut refused = false;
        let expr = expr
            .map_children(|child| {
                if refused {
                    return Ok(Transformed::no(child));
                }
                match self.rewrite(child, Use::Value) {
                    Ok(child) if child.zone.is_none() => {
                        changed |= child.changed;
                        reads_a_local_time |= self.is_local_time(&child.expr);
                        Ok(Transformed::yes(child.expr))
                    }
                    _ => {
                        refused = true;
                        Err(DataFusionError::Plan("refused".to_string()))
                    }
                }
            })
            .map_err(|_| Refused)?
            .data;
        if holds_a_zone(&self.data_type(&expr)?) || reads_a_local_time {
            return Err(Refused);
        }
        Ok(Rewritten {
            expr,
            zone: None,
            changed,
        })
    }

    fn data_type(&self, expr: &Expr) -> std::result::Result<DataType, Refused> {
        expr.get_type(self.schema).map_err(|_| Refused)
    }

    fn is_instant(&self, value: &Rewritten) -> bool {
        value.zone.is_some()
            || self
                .data_type(&value.expr)
                .is_ok_and(|data_type| is_instant_type(&data_type))
    }

    fn is_utc(&self, expr: &Expr) -> std::result::Result<bool, Refused> {
        let data_type = self.data_type(expr)?;
        Ok(is_instant_type(&data_type) && zone_of(&data_type).is_none())
    }

    /// Whether `expr` is a local time made of an instant, here or by an input of `self.node`.
    fn is_local_time(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Alias(alias) => self.is_local_time(&alias.expr),
            // Its type does not tell it from another zone-less time.
            Expr::Column(_) => {
                self.data_type(expr)
                    .map_or(true, |of| matches!(of, DataType::Timestamp(_, None)))
                    && *self.local_inputs.get_or_init(|| {
                        self.node
                            .is_some_and(|node| node.inputs().into_iter().any(makes_a_local_time))
                    })
            }
            Expr::Cast(Cast { expr, field }) => {
                matches!(field.data_type(), DataType::Timestamp(_, None))
                    && self.is_local_time(expr)
            }
            Expr::ScalarFunction(function) => is_made_local(function),
            // These give one of their operands unchanged.
            Expr::Case(case) => case
                .when_then_expr
                .iter()
                .map(|(_, then)| then)
                .chain(&case.else_expr)
                .any(|result| self.is_local_time(result)),
            Expr::AggregateFunction(aggregate) => {
                matches!(aggregate.func.name(), "min" | "max")
                    && aggregate
                        .params
                        .args
                        .iter()
                        .any(|arg| self.is_local_time(arg))
            }
            _ => false,
        }
    }

    /// [`Self::is_local_time`], or the start of a unit of one.
    fn is_local_time_or_start(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Alias(alias) => self.is_local_time_or_start(&alias.expr),
            Expr::ScalarFunction(function) if function.func.name() == "date_trunc" => function
                .args
                .iter()
                .any(|arg| self.is_local_time_or_start(arg)),
            expr => self.is_local_time(expr),
        }
    }

    /// Whether both engines compare `operands` with each other alike, as far as a local time
    /// among them goes. `DataFusion` compares one with an instant in the zone of its session,
    /// which the engine's session does not have, and `PostgreSQL` rounds a constant to a
    /// microsecond.
    fn compares_local_times(&self, operands: &[&Expr]) -> std::result::Result<(), Refused> {
        if !operands
            .iter()
            .any(|expr| self.is_local_time_or_start(expr))
        {
            return Ok(());
        }
        for operand in operands {
            if is_instant_type(&self.data_type(operand)?) {
                return Err(Refused);
            }
            // Nothing about `NULL` depends on the zone or is rounded.
            if matches!(operand, Expr::Literal(value, _) if value.is_null()) {
                continue;
            }
            if let Some(value) = constant(operand)? {
                let local = DataType::Timestamp(TimeUnit::Nanosecond, None);
                match value.cast_to(&local).map_err(|_| Refused)? {
                    ScalarValue::TimestampNanosecond(Some(nanos), _) if nanos % 1_000 == 0 => {}
                    _ => return Err(Refused),
                }
            }
        }
        Ok(())
    }

    fn facts(&self, zone: &str) -> std::result::Result<Arc<ZoneFacts>, Refused> {
        if !self.allowed {
            return Err(Refused);
        }
        ZoneFacts::of(zone).ok_or(Refused)
    }

    /// `CAST(value AS Timestamp(_, zone))` of an instant is that instant: both types hold it
    /// as UTC. `CAST(value AS DATE)` of a value in a zone is its local date.
    ///
    /// A zone-less value cast to a zone is refused unless it is a constant. It is a local time,
    /// and only the start of a unit of one is turned back into an instant here.
    fn cast(&self, cast: Cast, usage: Use) -> std::result::Result<Rewritten, Refused> {
        if let Some(zone) = zone_of(cast.field.data_type()).cloned() {
            let expr = Expr::Cast(cast.clone());
            if let Some(value) = constant(&expr)? {
                return self.constant_in_zone(&value, &zone, &expr, usage);
            }
            self.facts(&zone)?;
            let name = cast.expr.schema_name().to_string();
            let inner = self.rewrite(*cast.expr, Use::Key)?;
            if !self.is_instant(&inner) {
                return Err(Refused);
            }
            return Ok(Rewritten {
                expr: match usage {
                    Use::Key => inner.expr,
                    Use::Value => same_instant(&zone, name, inner.expr),
                },
                zone: Some(zone),
                changed: true,
            });
        }
        if holds_a_zone(cast.field.data_type()) {
            return Err(Refused);
        }
        let name = cast.expr.schema_name().to_string();
        let reads_instant = matches!(
            cast.field.data_type(),
            DataType::Date32 | DataType::Timestamp(_, Some(_))
        );
        let usage = if reads_instant { Use::Key } else { Use::Value };
        let inner = self.rewrite(*cast.expr, usage)?;
        if self.is_local_time_or_start(&inner.expr) {
            // A comparison casts it to the finer unit of the other side, which loses nothing.
            let is_listed = match (self.data_type(&inner.expr)?, cast.field.data_type()) {
                (_, DataType::Date32) => true,
                (DataType::Timestamp(from, _), DataType::Timestamp(to, None)) => *to >= from,
                _ => false,
            };
            if !is_listed {
                return Err(Refused);
            }
        }
        let (expr, changed) = match (inner.zone, cast.field.data_type()) {
            (None, _) => (inner.expr, inner.changed),
            (Some(zone), DataType::Date32) => {
                let date = local_time(&*self.facts(&zone)?, name, inner.expr);
                (self.repeatable(date)?, true)
            }
            // Back to UTC, which is the same instant again.
            (Some(_), DataType::Timestamp(_, Some(utc))) => {
                return Ok(Rewritten {
                    expr: if self.is_utc(&inner.expr)? {
                        inner.expr
                    } else {
                        same_instant(utc, name, inner.expr)
                    },
                    zone: None,
                    changed: true,
                });
            }
            (Some(_), _) => return Err(Refused),
        };
        Ok(Rewritten {
            expr: Expr::Cast(Cast {
                expr: Box::new(expr),
                field: cast.field,
            }),
            zone: None,
            changed,
        })
    }

    fn scalar_function(
        &self,
        function: ScalarFunction,
        usage: Use,
    ) -> std::result::Result<Rewritten, Refused> {
        if is_marker(&function) {
            return self.marker(function, usage);
        }
        if is_at_time_zone(&function) {
            return self.at_time_zone(function, usage);
        }
        let name = Expr::ScalarFunction(function.clone())
            .schema_name()
            .to_string();
        let ScalarFunction { func, args } = function;
        let mut changed = false;
        let mut zones = Vec::with_capacity(args.len());
        let mut names = Vec::with_capacity(args.len());
        let mut rewritten = Vec::with_capacity(args.len());
        for arg in args {
            names.push(arg.schema_name().to_string());
            let arg = self.rewrite(arg, Use::Key)?;
            changed |= arg.changed;
            zones.push(arg.zone);
            rewritten.push(arg.expr);
        }
        if zones.iter().all(Option::is_none) {
            // The engines read some fields of a local time differently, and nothing is known of
            // a function that is not listed.
            if rewritten.iter().any(|arg| self.is_local_time(arg))
                && !reads_a_listed_field(&func, &rewritten)
            {
                return Err(Refused);
            }
            let expr = Expr::ScalarFunction(ScalarFunction::new_udf(func, rewritten));
            if holds_a_zone(&self.data_type(&expr)?) {
                return Err(Refused);
            }
            return Ok(Rewritten {
                expr,
                zone: None,
                changed,
            });
        }
        let ([None, Some(zone)], [Expr::Literal(unit, _), _]) =
            (zones.as_slice(), rewritten.as_slice())
        else {
            return Err(Refused);
        };
        let facts = self.facts(zone)?;
        let unit = unit
            .try_as_str()
            .flatten()
            .ok_or(Refused)?
            .to_ascii_lowercase();
        let zone = Arc::clone(zone);
        let value = rewritten.pop().ok_or(Refused)?;
        let value_name = names.pop().ok_or(Refused)?;
        let unit_arg = rewritten.pop().ok_or(Refused)?;
        match func.name() {
            // A local time holds the same calendar fields in both engines.
            "date_part" if LOCAL_FIELDS.contains(&unit.as_str()) => Ok(Rewritten {
                expr: self.repeatable(Expr::ScalarFunction(ScalarFunction::new_udf(
                    func,
                    vec![unit_arg, local_time(&facts, value_name, value)],
                )))?,
                zone: None,
                changed: true,
            }),
            "date_trunc" if INSTANT_UNITS.contains(&unit.as_str()) => Ok(Rewritten {
                expr: same_instant(
                    &zone,
                    name,
                    Expr::ScalarFunction(ScalarFunction::new_udf(func, vec![unit_arg, value])),
                ),
                zone: Some(zone),
                changed: true,
            }),
            "date_trunc" => {
                let unit = LOCAL_UNITS
                    .iter()
                    .position(|known| *known == unit)
                    .ok_or(Refused)?;
                let start = Expr::ScalarFunction(ScalarFunction::new_udf(
                    Arc::clone(&func),
                    vec![
                        unit_arg.clone(),
                        local_time(&facts, value_name.clone(), value.clone()),
                    ],
                ));
                let second = |name| instant_of(&facts, &zone, name, start.clone());
                // Where the zone's hours are those of one offset, the start needs no lookup.
                let steady = facts
                    .steady_hours
                    .filter(|_| LOCAL_UNITS[unit] == "hour")
                    .and_then(|steady| {
                        let offset = || interval(int(steady.offset));
                        let local = marker(
                            TIMEZONE,
                            None,
                            value_name.clone(),
                            vec![offset(), value.clone()],
                        );
                        let start = Expr::ScalarFunction(ScalarFunction::new_udf(
                            Arc::clone(&func),
                            vec![unit_arg.clone(), local],
                        ));
                        let start = marker(
                            TIMEZONE,
                            Some(Arc::clone(&zone)),
                            name.clone(),
                            vec![offset(), start],
                        );
                        match steady.since {
                            Some(since) => Some((Some(is_from(&zone, &value, since)?), start)),
                            None => Some((None, start)),
                        }
                    });
                let mut starts = vec![];
                let otherwise = match (facts.starts[unit], &steady) {
                    (Starts::Unlike, _) => return Err(Refused),
                    (_, Some((None, _))) => None,
                    (Starts::Single, _) => Some(second(name.clone())),
                    // The start that has the value's own offset, if one has, or else the
                    // second one.
                    (Starts::Repeated, _) => {
                        let offset = facts.offset_at(value, &facts.since);
                        let first = marker(
                            TIMEZONE,
                            Some(Arc::clone(&zone)),
                            name.clone(),
                            vec![interval(offset.clone()), start.clone()],
                        );
                        let has_own_offset = binary_expr(
                            facts.offset_at(first.clone(), &facts.since),
                            Operator::Eq,
                            offset,
                        );
                        starts.push((Box::new(has_own_offset), Box::new(first)));
                        Some(second(name.clone()))
                    }
                };
                let expr = match (steady, otherwise) {
                    (Some((None, steady)), _) => steady,
                    (steady, Some(otherwise)) => {
                        if let Some((Some(is_steady), steady)) = steady {
                            starts.insert(0, (Box::new(is_steady), Box::new(steady)));
                        }
                        if starts.is_empty() {
                            otherwise
                        } else {
                            let start = Case::new(None, starts, Some(Box::new(otherwise)));
                            same_instant(&zone, name, Expr::Case(start))
                        }
                    }
                    (_, None) => return Err(Refused),
                };
                let expr = self.repeatable(expr)?;
                Ok(Rewritten {
                    expr,
                    zone: Some(zone),
                    changed: true,
                })
            }
            _ => Err(Refused),
        }
    }

    /// `value AT TIME ZONE 'zone'`. Of an instant it is the local time, which is looked up as
    /// for a function that reads one. Of anything else it is the cast to a timestamp in the
    /// zone, which [`Self::cast`] refuses unless it is a constant.
    fn at_time_zone(
        &self,
        function: ScalarFunction,
        usage: Use,
    ) -> std::result::Result<Rewritten, Refused> {
        if !self.allowed {
            return Err(Refused);
        }
        let zone = at_zone(&function).ok_or(Refused)?.to_string();
        // `DataFusion` fails on a name it does not know. `Z` is a name of UTC only in a type.
        zone.parse::<Tz>().map_err(|_| Refused)?;
        let expr = Expr::ScalarFunction(function.clone());
        let name = expr.schema_name().to_string();
        let returns = self.data_type(&expr)?;
        let [_, value] = <[Expr; 2]>::try_from(function.args).map_err(|_| Refused)?;
        if !is_instant_type(&returns) {
            let inner = self.rewrite(value, Use::Key)?;
            if !self.is_instant(&inner) {
                return Err(Refused);
            }
            let local = if is_utc(&zone) {
                marker(TIMEZONE, None, name, vec![zone_literal("UTC"), inner.expr])
            } else {
                self.repeatable(local_time(&*self.facts(&zone)?, name, inner.expr))?
            };
            return Ok(Rewritten {
                expr: local,
                zone: None,
                changed: true,
            });
        }
        let value_type = self.data_type(&value)?;
        let cast = Cast::new(Box::new(value), returns.clone());
        match zone_of(&returns) {
            Some(zone) => {
                let value = constant(&Expr::Cast(cast))?.ok_or(Refused)?;
                self.constant_in_zone(&value, zone, &expr, usage)
            }
            // Every zone-less time is one instant in UTC. Text can hold another offset.
            None if matches!(value_type, DataType::Timestamp(_, None)) => Ok(Rewritten {
                changed: true,
                ..self.cast(cast, usage)?
            }),
            None => Err(Refused),
        }
    }

    /// An expression this rule wrote. Its arguments hold what it needs and nothing to rewrite.
    fn marker(
        &self,
        function: ScalarFunction,
        usage: Use,
    ) -> std::result::Result<Rewritten, Refused> {
        // The text in it is as the query has it.
        if replaces_text(&function) {
            for arg in &function.args {
                if mentions_a_zone_itself(arg, &|| self.schema).map_err(|_| Refused)? {
                    return Err(Refused);
                }
            }
        }
        let expr = Expr::ScalarFunction(function);
        let zone = zone_of(&self.data_type(&expr)?).cloned();
        let Expr::ScalarFunction(function) = expr else {
            return Err(Refused);
        };
        // Only a plain value is wrapped to keep its name. Nothing needs the name here, but a
        // value wrapped as UTC is compared as one.
        if usage == Use::Key && !self.keeps_names && function.func.name() == SAME_INSTANT {
            if let [value @ (Expr::Column(_) | Expr::ScalarFunction(_) | Expr::Literal(..))] =
                function.args.as_slice()
            {
                if zone.is_none() && !self.is_utc(value)? {
                    return Ok(Rewritten {
                        expr: Expr::ScalarFunction(function),
                        zone,
                        changed: false,
                    });
                }
                return Ok(Rewritten {
                    expr: value.clone(),
                    zone,
                    changed: true,
                });
            }
        }
        Ok(Rewritten {
            expr: Expr::ScalarFunction(function),
            zone,
            changed: false,
        })
    }

    /// `AND` and `OR`. A long chain nests to the left, so that side is walked in a loop: a
    /// query with thousands of terms must not need a stack frame for each.
    fn logical(&self, binary: BinaryExpr) -> std::result::Result<Rewritten, Refused> {
        let mut terms = vec![];
        let mut chain = binary;
        let first = loop {
            terms.push((chain.op, *chain.right));
            match *chain.left {
                Expr::BinaryExpr(left) if is_logical(left.op) => chain = left,
                left => break left,
            }
        };
        let mut result = self.rewrite(first, Use::Value)?;
        for (op, term) in terms.into_iter().rev() {
            let term = self.rewrite(term, Use::Value)?;
            if result.zone.is_some() || term.zone.is_some() {
                return Err(Refused);
            }
            result = Rewritten {
                expr: binary_expr(result.expr, op, term.expr),
                zone: None,
                changed: result.changed || term.changed,
            };
        }
        Ok(result)
    }

    fn binary(&self, binary: BinaryExpr) -> std::result::Result<Rewritten, Refused> {
        let compares = matches!(
            binary.op,
            Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom
        );
        let operands = if compares { Use::Key } else { Use::Value };
        let BinaryExpr { left, op, right } = binary;
        let mut left = self.rewrite(*left, operands)?;
        let mut right = self.rewrite(*right, operands)?;
        if !compares && (self.is_local_time(&left.expr) || self.is_local_time(&right.expr)) {
            return Err(Refused);
        }
        if compares {
            self.compares_local_times(&[&left.expr, &right.expr])?;
        }
        let mut changed = left.changed || right.changed;
        if left.zone.is_some() || right.zone.is_some() {
            if !compares {
                return Err(Refused);
            }
            if !(self.is_instant(&left) && self.is_instant(&right)) {
                if let Some(bound) = self.bound(&left, op, &right.expr)? {
                    right.expr = bound;
                } else if let Some(bound) = self.bound(&right, op, &left.expr)? {
                    left.expr = bound;
                } else {
                    return Err(Refused);
                }
                changed = true;
            }
        }
        Ok(Rewritten {
            expr: Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left.expr),
                op,
                Box::new(right.expr),
            )),
            zone: None,
            changed,
        })
    }

    /// The instant in UTC that `DataFusion` compares `value`, a timestamp in a zone, with
    /// when the query says `bound`. `None` if `value` has no zone or `bound` is no constant.
    ///
    /// `DataFusion`'s own coercion and cast work it out, so a local time the zone has twice or
    /// never is the instant they read it as.
    fn bound(
        &self,
        value: &Rewritten,
        op: Operator,
        bound: &Expr,
    ) -> std::result::Result<Option<Expr>, Refused> {
        let Some(zone) = &value.zone else {
            return Ok(None);
        };
        let Some(constant) = constant(bound)? else {
            return Ok(None);
        };
        let name = bound.schema_name().to_string();
        let value_type = DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::clone(zone)));
        let constant_type = constant.data_type();
        let (_, compared_as) = BinaryTypeCoercer::new(&value_type, &op, &constant_type)
            .get_input_types()
            .map_err(|_| Refused)?;
        if !is_instant_type(&compared_as) {
            return Err(Refused);
        }
        let instant = constant.cast_to(&compared_as).map_err(|_| Refused)?;
        let instant = utc_instant(&instant)?;
        Ok(Some(if self.keeps_names {
            constant_instant(&Arc::from("UTC"), name, instant)
        } else {
            instant
        }))
    }

    /// A constant in a zone is sent as the instant `DataFusion` gives it.
    fn constant_in_zone(
        &self,
        value: &ScalarValue,
        zone: &Arc<str>,
        expr: &Expr,
        usage: Use,
    ) -> std::result::Result<Rewritten, Refused> {
        let instant = utc_instant(value)?;
        Ok(Rewritten {
            expr: if usage == Use::Key && !self.keeps_names {
                instant
            } else {
                constant_instant(zone, expr.schema_name().to_string(), instant)
            },
            zone: Some(Arc::clone(zone)),
            changed: true,
        })
    }

    /// `DataFusion` compares the value with all bounds in one type, which [`Self::bound`] works
    /// out from one bound. So they need to be of one type, or all be instants already.
    fn one_type(&self, bounds: &[&Rewritten]) -> std::result::Result<(), Refused> {
        if bounds.iter().all(|bound| self.is_instant(bound)) {
            return Ok(());
        }
        let types = bounds
            .iter()
            .map(|bound| self.data_type(&bound.expr))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let same = types.windows(2).all(|pair| pair[0] == pair[1]);
        same.then_some(()).ok_or(Refused)
    }

    fn between(&self, between: Between) -> std::result::Result<Rewritten, Refused> {
        let value = self.rewrite(*between.expr, Use::Key)?;
        let low = self.rewrite(*between.low, Use::Key)?;
        let high = self.rewrite(*between.high, Use::Key)?;
        self.compares_local_times(&[&value.expr, &low.expr, &high.expr])?;
        let mut changed = value.changed || low.changed || high.changed;
        let (low, high) = if value.zone.is_some() || low.zone.is_some() || high.zone.is_some() {
            changed = true;
            self.one_type(&[&low, &high])?;
            (
                self.in_range(&value, Operator::GtEq, low, &mut changed)?,
                self.in_range(&value, Operator::LtEq, high, &mut changed)?,
            )
        } else {
            (low.expr, high.expr)
        };
        Ok(Rewritten {
            expr: Expr::Between(Between {
                expr: Box::new(value.expr),
                negated: between.negated,
                low: Box::new(low),
                high: Box::new(high),
            }),
            zone: None,
            changed,
        })
    }

    fn in_list(&self, list: InList) -> std::result::Result<Rewritten, Refused> {
        let value = self.rewrite(*list.expr, Use::Key)?;
        let mut changed = value.changed;
        let items = list
            .list
            .into_iter()
            .map(|item| self.rewrite(item, Use::Key))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let operands: Vec<_> = std::iter::once(&value)
            .chain(&items)
            .map(|operand| &operand.expr)
            .collect();
        self.compares_local_times(&operands)?;
        let zoned = value.zone.is_some() || items.iter().any(|item| item.zone.is_some());
        if zoned {
            self.one_type(&items.iter().collect::<Vec<_>>())?;
        }
        let items = items
            .into_iter()
            .map(|item| {
                changed |= item.changed;
                if zoned {
                    self.in_range(&value, Operator::Eq, item, &mut changed)
                } else {
                    Ok(item.expr)
                }
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(Rewritten {
            expr: Expr::InList(InList::new(Box::new(value.expr), items, list.negated)),
            zone: None,
            changed,
        })
    }

    /// `item` as `value` is compared with it.
    fn in_range(
        &self,
        value: &Rewritten,
        op: Operator,
        item: Rewritten,
        changed: &mut bool,
    ) -> std::result::Result<Expr, Refused> {
        if self.is_instant(value) && self.is_instant(&item) {
            return Ok(item.expr);
        }
        *changed = true;
        self.bound(value, op, &item.expr)?.ok_or(Refused)
    }

    /// `CASE` gives one of its results unchanged, so it may choose between instants.
    fn case(&self, case: Case) -> std::result::Result<Rewritten, Refused> {
        let mut changed = false;
        let mut plain = |expr: Expr| {
            let rewritten = self.rewrite(expr, Use::Value)?;
            changed |= rewritten.changed;
            rewritten
                .zone
                .is_none()
                .then_some(rewritten.expr)
                .ok_or(Refused)
        };
        let operand = case
            .expr
            .map(|expr| plain(*expr))
            .transpose()?
            .map(Box::new);
        let mut results = vec![];
        let mut conditions = vec![];
        for (when, then) in case.when_then_expr {
            conditions.push(plain(*when)?);
            results.push(self.rewrite(*then, Use::Value)?);
        }
        if let Some(operand) = &operand {
            let operands: Vec<_> = std::iter::once(operand.as_ref())
                .chain(&conditions)
                .collect();
            self.compares_local_times(&operands)?;
        }
        let has_else = case.else_expr.is_some();
        if let Some(otherwise) = case.else_expr {
            results.push(self.rewrite(*otherwise, Use::Value)?);
        }
        // `DataFusion` gives results in different zones one type, and the engine would not.
        let zone = results.first().and_then(|result| result.zone.clone());
        if results
            .iter()
            .any(|result| result.zone != zone || (zone.is_some() && !self.is_instant(result)))
        {
            return Err(Refused);
        }
        changed |= results.iter().any(|result| result.changed);
        let mut results = results.into_iter().map(|result| Box::new(result.expr));
        let when_then_expr = conditions
            .into_iter()
            .map(Box::new)
            .zip(results.by_ref())
            .collect();
        Ok(Rewritten {
            expr: Expr::Case(Case::new(
                operand,
                when_then_expr,
                has_else.then(|| results.next()).flatten(),
            )),
            zone,
            changed,
        })
    }

    fn null_test(
        &self,
        inner: Expr,
        usage: Use,
        test: impl FnOnce(Box<Expr>) -> Expr,
    ) -> std::result::Result<Rewritten, Refused> {
        let inner = self.rewrite(inner, usage)?;
        Ok(Rewritten {
            expr: test(Box::new(inner.expr)),
            zone: None,
            changed: inner.changed,
        })
    }

    /// `count`, `min` and `max` look at a value's instant alone. Any other aggregate, and one
    /// with a `FILTER` or an order that reads a zone, is refused.
    fn aggregate(&self, aggregate: AggregateFunction) -> std::result::Result<Rewritten, Refused> {
        let AggregateFunction { func, params } = aggregate;
        let mut changed = false;
        let mut zone = None;
        let mut args = Vec::with_capacity(params.args.len());
        for arg in params.args {
            let arg = self.rewrite(arg, Use::Value)?;
            changed |= arg.changed;
            zone = zone.or(arg.zone);
            args.push(arg.expr);
        }
        if zone.is_some() && !matches!(func.name(), "count" | "min" | "max") {
            return Err(Refused);
        }
        let zone = zone.filter(|_| func.name() != "count");
        for expr in params
            .filter
            .iter()
            .map(|filter| filter.as_ref().clone())
            .chain(params.order_by.iter().map(|sort| sort.expr.clone()))
        {
            let expr = self.rewrite(expr, Use::Value)?;
            if expr.changed || expr.zone.is_some() {
                return Err(Refused);
            }
        }
        Ok(Rewritten {
            expr: Expr::AggregateFunction(AggregateFunction {
                func,
                params: AggregateFunctionParams { args, ..params },
            }),
            zone,
            changed,
        })
    }

    /// A window may be partitioned and ordered by a timestamp in a zone, which uses its
    /// equality and order. A range of values around one, or one as an argument, is refused.
    fn window(&self, window: WindowFunction) -> std::result::Result<Rewritten, Refused> {
        let WindowFunction { fun, mut params } = window;
        let mut changed = false;
        for arg in params.args.iter().chain(params.filter.as_deref()) {
            let arg = self.rewrite(arg.clone(), Use::Value)?;
            if arg.changed || arg.zone.is_some() {
                return Err(Refused);
            }
        }
        let mut keyed_by_zone = false;
        for key in params
            .partition_by
            .iter_mut()
            .chain(params.order_by.iter_mut().map(|sort| &mut sort.expr))
        {
            let rewritten = self.rewrite(key.clone(), Use::Value)?;
            keyed_by_zone |= rewritten.zone.is_some();
            changed |= rewritten.changed;
            *key = rewritten.expr;
        }
        let frame = &params.window_frame;
        let has_distance = |bound: &WindowFrameBound| match bound {
            WindowFrameBound::CurrentRow => false,
            WindowFrameBound::Preceding(distance) | WindowFrameBound::Following(distance) => {
                !distance.is_null()
            }
        };
        if keyed_by_zone
            && frame.units == WindowFrameUnits::Range
            && (has_distance(&frame.start_bound) || has_distance(&frame.end_bound))
        {
            return Err(Refused);
        }
        let expr = Expr::WindowFunction(Box::new(WindowFunction { fun, params }));
        if zone_of(&self.data_type(&expr)?).is_some() {
            return Err(Refused);
        }
        Ok(Rewritten {
            expr,
            zone: None,
            changed,
        })
    }
}

/// The value of a literal under any number of casts, worked out with `DataFusion`'s own cast.
/// `None` for any other expression.
fn constant(expr: &Expr) -> std::result::Result<Option<ScalarValue>, Refused> {
    match expr {
        Expr::Literal(value, _) if value.is_null() => Err(Refused),
        Expr::Literal(value, _) => Ok(Some(value.clone())),
        Expr::Alias(alias) => constant(&alias.expr),
        Expr::ScalarFunction(function) => text_in_place(function).map_or(Ok(None), constant),
        Expr::Cast(cast) => constant(&cast.expr)?
            .map(|value| value.cast_to(cast.field.data_type()).map_err(|_| Refused))
            .transpose(),
        _ => Ok(None),
    }
}

/// The literal in UTC of a timestamp with a zone, if the engine can hold it.
fn utc_instant(value: &ScalarValue) -> std::result::Result<Expr, Refused> {
    let utc = DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC")));
    match value.cast_to(&utc).map_err(|_| Refused)? {
        // `PostgreSQL` holds microseconds.
        ScalarValue::TimestampNanosecond(Some(nanos), zone) if nanos % 1_000 == 0 => Ok(
            Expr::Literal(ScalarValue::TimestampNanosecond(Some(nanos), zone), None),
        ),
        _ => Err(Refused),
    }
}

/// `instant >= since`, with `since` in seconds since the epoch. The engine has both as a
/// `timestamptz`, whatever the zone of its session.
fn is_from(zone: &Arc<str>, instant: &Expr, since: i64) -> Option<Expr> {
    let nanos = since.checked_mul(1_000_000_000)?;
    let since = ScalarValue::TimestampNanosecond(Some(nanos), None);
    let since = constant_instant(zone, String::new(), Expr::Literal(since, None));
    Some(binary_expr(instant.clone(), Operator::GtEq, since))
}

/// Whether `func` reads a field of a local time, or truncates one, as both engines do.
fn reads_a_listed_field(func: &ScalarUDF, args: &[Expr]) -> bool {
    let [Expr::Literal(unit, _), _] = args else {
        return false;
    };
    let Some(unit) = unit.try_as_str().flatten().map(str::to_ascii_lowercase) else {
        return false;
    };
    let unit = unit.as_str();
    match func.name() {
        "date_part" => LOCAL_FIELDS.contains(&unit),
        "date_trunc" => LOCAL_UNITS.contains(&unit) || INSTANT_UNITS.contains(&unit),
        _ => false,
    }
}

fn is_logical(op: Operator) -> bool {
    matches!(op, Operator::And | Operator::Or)
}

fn binary_expr(left: Expr, op: Operator, right: Expr) -> Expr {
    Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
}

fn zone_literal(zone: &str) -> Expr {
    Expr::Literal(ScalarValue::Utf8(Some(zone.to_string())), None)
}

/// The local time of an instant, zone-less.
fn local_time(facts: &ZoneFacts, name: String, instant: Expr) -> Expr {
    let offset = interval(facts.offset_at(instant.clone(), &facts.since));
    marker(TIMEZONE, None, name, vec![offset, instant])
}

/// The instant of a zone-less local time. One that happens twice is the second, and one the
/// zone skips has the offset from before the change.
fn instant_of(facts: &ZoneFacts, zone: &Arc<str>, name: String, local: Expr) -> Expr {
    let offset = interval(facts.offset_at(local.clone(), &facts.since_local));
    marker(TIMEZONE, Some(Arc::clone(zone)), name, vec![offset, local])
}

/// A constant instant, typed as a timestamp in `zone`. The literal is written without a zone,
/// because not every dialect writes one with a zone as a `timestamptz`.
fn constant_instant(zone: &Arc<str>, name: String, instant: Expr) -> Expr {
    let local = match instant {
        Expr::Literal(ScalarValue::TimestampNanosecond(nanos, _), metadata) => {
            Expr::Literal(ScalarValue::TimestampNanosecond(nanos, None), metadata)
        }
        instant => instant,
    };
    marker(
        TIMEZONE,
        Some(Arc::clone(zone)),
        name,
        vec![zone_literal("UTC"), local],
    )
}

/// An instant, typed as a timestamp in `zone`.
fn same_instant(zone: &Arc<str>, name: String, instant: Expr) -> Expr {
    marker(SAME_INSTANT, Some(Arc::clone(zone)), name, vec![instant])
}

fn marker(sql_name: &'static str, zone: Option<Arc<str>>, name: String, args: Vec<Expr>) -> Expr {
    remote(sql_name, Returns::Timestamp { zone, name }, args)
}

fn remote(sql_name: &'static str, returns: Returns, args: Vec<Expr>) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(RemoteFunction {
            sql_name,
            returns,
            signature: Signature::any(args.len(), Volatility::Immutable),
        })),
        args,
    ))
}

/// The constant `text`, for a column named `name` after the text it replaces.
pub(super) fn in_place_of_text(name: String, text: ScalarValue) -> Expr {
    let data_type = text.data_type();
    remote(
        PARENTHESES,
        Returns::Text { data_type, name },
        vec![Expr::Literal(text, None)],
    )
}

/// The constant in a call that [`in_place_of_text`] made.
pub(super) fn text_in_place(function: &ScalarFunction) -> Option<&Expr> {
    let remote = function.func.inner().downcast_ref::<RemoteFunction>()?;
    matches!(remote.returns, Returns::Text { .. })
        .then(|| function.args.first())
        .flatten()
}

/// The instant that `text`, which is no constant, is in UTC or in the offset it carries. The
/// unparser writes a cast to a `timestamptz` for a timestamp only.
pub(super) fn instant_of_text(text: Expr) -> Expr {
    let name = text.schema_name().to_string();
    marker(INSTANT_OF_TEXT, Some(Arc::from("UTC")), name, vec![text])
}

/// Whether `function` is one that [`in_place_of_text`] or [`instant_of_text`] made, which have
/// no part in a zone.
fn replaces_text(function: &ScalarFunction) -> bool {
    text_in_place(function).is_some() || function.func.name() == INSTANT_OF_TEXT
}

/// Whether this rule wrote `function`. It then only ever runs in the engine.
pub(crate) fn is_marker(function: &ScalarFunction) -> bool {
    function.func.inner().is::<RemoteFunction>()
}

/// A function of the remote engine, in an expression that stands in for one of
/// `DataFusion`'s.
#[derive(Debug, PartialEq, Eq, Hash)]
struct RemoteFunction {
    sql_name: &'static str,
    returns: Returns,
    signature: Signature,
}

#[derive(Debug, PartialEq, Eq, Hash)]
enum Returns {
    /// A timestamp, `zone`-less for a local time. It keeps the type and the column name of
    /// what it replaces, so the rest of the plan does not change.
    Timestamp {
        zone: Option<Arc<str>>,
        name: String,
    },
    /// A constant with the column name of the text it replaces.
    Text {
        data_type: DataType,
        name: String,
    },
    Other(DataType),
}

impl ScalarUDFImpl for RemoteFunction {
    fn name(&self) -> &str {
        self.sql_name
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        Ok(match &self.returns {
            Returns::Timestamp { name, .. } | Returns::Text { name, .. } => name.clone(),
            Returns::Other(_) => format!("{}({})", self.sql_name, args.len()),
        })
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match &self.returns {
            Returns::Timestamp { zone, .. } => {
                DataType::Timestamp(TimeUnit::Nanosecond, zone.clone())
            }
            Returns::Text { data_type, .. } | Returns::Other(data_type) => data_type.clone(),
        })
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let data_type = match &self.returns {
            Returns::Timestamp { zone, .. } => {
                let unit = match args.arg_fields.last().map(|field| field.data_type()) {
                    Some(DataType::Timestamp(unit, _)) => *unit,
                    _ => TimeUnit::Nanosecond,
                };
                DataType::Timestamp(unit, zone.clone())
            }
            Returns::Text { data_type, .. } | Returns::Other(data_type) => data_type.clone(),
        };
        Ok(Arc::new(Field::new(
            self.sql_name,
            data_type,
            args.arg_fields.iter().any(|field| field.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Err(DataFusionError::Internal(format!(
            "`{}` stands for an expression the source evaluates",
            self.sql_name
        )))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::{
        arrow::{
            array::{
                ArrayRef, AsArray, Int32Array, Int64Array, RecordBatch, TimestampNanosecondArray,
            },
            datatypes::{Int32Type, IntervalMonthDayNanoType, Schema, TimestampNanosecondType},
            util::pretty::pretty_format_batches,
        },
        datasource::{empty::EmptyTable, provider_as_source},
        execution::{
            context::SessionContext, session_state::SessionStateBuilder, SessionStateDefaults,
        },
        logical_expr::{
            planner::{ExprPlanner, PlannerResult},
            LogicalPlanBuilder,
        },
        optimizer::{analyzer::type_coercion::TypeCoercion, AnalyzerRule, OptimizerContext},
        sql::unparser::{dialect::PostgreSqlDialect, Unparser},
    };

    use super::*;

    /// Plans `x AT TIME ZONE 'zone'` as a cast to a timestamp in the zone, which keeps the
    /// instant. SQL that names the zone of a value in another way gives the same plan, such as
    /// `arrow_cast` or a column declared in a zone. `DataFusion` plans it as `timezone(zone, x)`.
    #[derive(Debug)]
    struct AtTimeZoneAsCast;

    impl ExprPlanner for AtTimeZoneAsCast {
        fn plan_at_time_zone(&self, args: Vec<Expr>) -> Result<PlannerResult<Vec<Expr>>> {
            let [Expr::Literal(zone, _), value] = args.as_slice() else {
                return Ok(PlannerResult::Original(args));
            };
            let zone = zone.try_as_str().flatten().expect("a zone");
            let in_zone = DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from(zone)));
            Ok(PlannerResult::Planned(datafusion::prelude::cast(
                value.clone(),
                in_zone,
            )))
        }
    }

    /// A session that plans `AT TIME ZONE` as [`AtTimeZoneAsCast`] does.
    fn session_with_zoned_casts() -> SessionContext {
        let mut planners: Vec<Arc<dyn ExprPlanner>> = vec![Arc::new(AtTimeZoneAsCast)];
        planners.extend(SessionStateDefaults::default_expr_planners());
        SessionContext::new_with_state(
            SessionStateBuilder::new()
                .with_default_features()
                .with_expr_planners(planners)
                .build(),
        )
    }

    /// The plan of `sql`, with each `AT TIME ZONE` a cast.
    async fn plan(sql: &str) -> LogicalPlan {
        plan_in(session_with_zoned_casts(), sql).await
    }

    async fn plan_in(ctx: SessionContext, sql: &str) -> LogicalPlan {
        let utc = DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC")));
        let at = DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("Asia/Seoul")));
        let declared = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("at", at, true),
        ]);
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("ts", utc, true),
            Field::new("nts", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        ]);
        ctx.register_table("t", Arc::new(EmptyTable::new(Arc::new(schema))))
            .expect("register");
        ctx.register_table("declared", Arc::new(EmptyTable::new(Arc::new(declared))))
            .expect("register");
        ctx.sql(sql).await.expect("plan").logical_plan().clone()
    }

    fn rewrite(zoned: &ZonedTimestamps, plan: LogicalPlan) -> LogicalPlan {
        zoned
            .optimizer_rule()
            .rewrite(plan, &OptimizerContext::new())
            .expect("rewrite")
            .data
    }

    /// The SQL `sql` is sent as with each `AT TIME ZONE` a cast, or `None` if it stays local.
    async fn sent(zoned: &ZonedTimestamps, sql: &str) -> Option<String> {
        sent_plan(zoned, plan(sql).await, sql)
    }

    /// The SQL `sql` is sent as with `DataFusion`'s own `AT TIME ZONE`.
    async fn sent_as_local_time(zoned: &ZonedTimestamps, sql: &str) -> Option<String> {
        sent_plan(zoned, plan_in(SessionContext::new(), sql).await, sql)
    }

    fn sent_plan(zoned: &ZonedTimestamps, plan: LogicalPlan, sql: &str) -> Option<String> {
        let rewritten = rewrite(zoned, plan.clone());
        if !zoned.supports_plan(&rewritten) {
            return None;
        }
        // Each node can be planned again, and then still gives the columns it did.
        let replanned = rewritten
            .clone()
            .transform_up(|node| Ok(Transformed::yes(node.recompute_schema()?)))
            .expect(sql)
            .data;
        assert_eq!(plan.schema(), rewritten.schema(), "{sql}");
        assert_eq!(plan.schema(), replanned.schema(), "{sql}");
        assert_eq!(rewritten, rewrite(zoned, rewritten.clone()), "{sql}");
        Some(
            Unparser::new(&PostgreSqlDialect {})
                .plan_to_sql(&rewritten)
                .expect("unparse")
                .to_string(),
        )
    }

    /// `sql` with each lookup of an offset written `offset(time)`, or `local_offset(time)`,
    /// and each interval `seconds(…)`.
    fn brief(sql: &str) -> String {
        let mut sql = sql.replace("make_interval(0, 0, 0, 0, 0, 0, ", "seconds(");
        // The last one to start holds no other.
        while let Some(start) = sql.rfind("(ARRAY[") {
            let (before, lookup) = sql.split_at(start);
            let (_, lookup) = lookup.split_once("])[width_bucket(").expect("lookup");
            let (time, lookup) = lookup.split_once(", '{-infinity").expect("time");
            let (since, after) = lookup.split_once("}')]").expect("since");
            let name = if since.contains("+00") {
                "offset"
            } else {
                "local_offset"
            };
            sql = format!("{before}{name}({time}){after}");
        }
        sql
    }

    #[tokio::test]
    async fn the_offsets_are_sent_and_not_the_zone() {
        let zones = ZonedTimestamps::postgres();
        // IANA: local mean time +5:41:16 until 1920, +5:30 until 1986, and +5:45 since.
        let sql = "SELECT date_trunc('day', ts AT TIME ZONE 'Asia/Kathmandu') AS d FROM t";
        let offset = "make_interval(0, 0, 0, 0, 0, 0, (ARRAY[20476, 19800, 20700])[width_bucket(";
        let since = r#", '{-infinity,"1919-12-31 18:18:44+00","1985-12-31 18:30:00+00"}')])"#;
        let since_local = r#", '{-infinity,"1919-12-31 23:48:44","1986-01-01 00:15:00"}')])"#;
        let start = format!(r#"date_trunc('day', timezone({offset}"t"."ts"{since}, "t"."ts"))"#);
        assert_eq!(
            sent(&zones, sql).await,
            Some(format!(
                r#"SELECT timezone({offset}{start}{since_local}, {start}) AS "d" FROM "t""#
            )),
        );
        let sql = "SELECT id FROM t WHERE extract(hour FROM ts AT TIME ZONE '+09:00') = 9";
        let sent = sent(&zones, sql).await.expect(sql);
        assert!(
            sent.contains(r#"timezone(make_interval(0, 0, 0, 0, 0, 0, 32400), "t"."ts")"#),
            "{sent}"
        );
    }

    #[tokio::test]
    async fn the_rule_may_use_what_a_query_may_not() {
        use crate::util::supported_functions::{
            contains_unsupported_functions, FunctionRestriction, FunctionSupport,
        };
        let denied = ["array_element", "make_interval", "width_bucket"].map(str::to_string);
        let support =
            FunctionSupport::new(Some(FunctionRestriction::Deny(denied.to_vec())), None, None);
        for (sql, unsupported) in [
            (
                "SELECT date_trunc('day', ts AT TIME ZONE 'Asia/Seoul') AS d FROM t",
                false,
            ),
            ("SELECT array_element(make_array(id), 1) AS d FROM t", true),
        ] {
            let plan = rewrite(&ZonedTimestamps::postgres(), plan(sql).await);
            let found = contains_unsupported_functions(&plan, &support).expect(sql);
            assert_eq!(found, unsupported, "{sql}");
        }
    }

    /// The versions are what the servers report.
    #[tokio::test]
    async fn only_postgres_itself_is_sent_a_zoned_timestamp() {
        let sql = "SELECT date_trunc('day', ts AT TIME ZONE 'Asia/Seoul') AS d FROM t";
        for version in [
            // Docker's images, from the oldest release tested.
            "PostgreSQL 10.21 (Debian 10.21-1.pgdg90+1) on aarch64-unknown-linux-gnu, compiled by gcc (Debian 6.3.0-18+deb9u1) 6.3.0 20170516, 64-bit",
            "PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on aarch64-unknown-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit",
            "PostgreSQL 16.16 on aarch64-unknown-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit",
            // The forms of other packages.
            "PostgreSQL 16.2 (Homebrew) on aarch64-apple-darwin23.2.0, compiled by Apple clang version 15.0.0, 64-bit",
            "PostgreSQL 16.2 (Ubuntu 16.2-1.pgdg22.04+1) on x86_64-pc-linux-gnu, compiled by gcc, 64-bit",
        ] {
            let zones = ZonedTimestamps::for_server(version);
            assert!(sent(&zones, sql).await.is_some(), "{version}");
        }
        for version in [
            // What these engines report.
            "CockroachDB CCL v25.2.32 (aarch64-unknown-linux-gnu, built 2026/12/16 04:47:42, go1.23.12 X:nocoverageredesign)",
            "PostgreSQL 15.12-YB-2026.1.3.3-b0 on aarch64-unknown-linux-gnu, compiled by clang version 21.1.1 (https://github.com/yugabyte/llvm-project.git efca861cc42178cc4c555d605b36c79d7d121cc1), 64-bit",
            "PostgreSQL 13.14.0-RisingWave-3.1.2 (f9581c23dac51d91996f9976d6ba490f0b86a4fe)",
            "PostgreSQL 9.5 on aarch64-unknown-linux-gnu (Materialize 26.55.0)",
            "PostgreSQL 12.3, compiled by Visual C++ build 1914, 64-bit, QuestDB",
            // Forms that leave it open, each one step from the one that is certain.
            "PostgreSQL 8.0.2 on i686-pc-linux-gnu, compiled by GCC gcc (GCC) 3.4.2, Redshift 1.0.12345",
            "PostgreSQL 16.2 on i686-pc-linux-gnu, compiled by GCC gcc (GCC) 3.4.2, Redshift 1.0.12345",
            "PostgreSQL 16.2 (Another Database 7.0) on x86_64-pc-linux-gnu, compiled by gcc, 64-bit",
            "PostgreSQL 16.2 (Debianish 16.2) on x86_64-pc-linux-gnu, compiled by gcc, 64-bit",
            "PostgreSQL 16.2 (Debian 16.2 on x86_64-pc-linux-gnu, compiled by gcc, 64-bit",
            "PostgreSQL 16.2 on x86_64-pc-linux-gnu (Another 7.0), compiled by gcc, 64-bit",
            "PostgreSQL 16.2 on x86_64-pc-linux-gnu, 64-bit",
            "PostgreSQL 16.2-Another on x86_64-pc-linux-gnu, compiled by gcc, 64-bit",
            "PostgreSQL 16.2.1 on x86_64-pc-linux-gnu, compiled by gcc, 64-bit",
            "PostgreSQL 16beta1 on x86_64-pc-linux-gnu, compiled by gcc, 64-bit",
            "PostgreSQL 16 on x86_64-pc-linux-gnu, compiled by gcc, 64-bit",
            "PostgreSQL 9.6 on x86_64-pc-linux-gnu, compiled by gcc, 64-bit",
            "PostgreSQL 16.2",
            "PostgreSQL 16",
            "PostgreSQL ",
            "Another compatible with PostgreSQL 16.2 on x86_64-pc-linux-gnu, compiled by gcc, 64-bit",
            "",
        ] {
            let zones = ZonedTimestamps::for_server(version);
            assert_eq!(sent(&zones, sql).await, None, "{version}");
        }
    }

    #[tokio::test]
    async fn a_local_day_is_sent_as_an_instant() {
        let zones = ZonedTimestamps::postgres();
        for (sql, expected) in [
            (
                "SELECT date_trunc('day', ts AT TIME ZONE 'Asia/Seoul') AS d, count(*) AS n FROM t GROUP BY 1",
                r#"SELECT timezone(seconds(local_offset(date_trunc('day', timezone(seconds(offset("t"."ts")), "t"."ts")))), date_trunc('day', timezone(seconds(offset("t"."ts")), "t"."ts"))) AS "d", count(1) AS "n" FROM "t" GROUP BY timezone(seconds(local_offset(date_trunc('day', timezone(seconds(offset("t"."ts")), "t"."ts")))), date_trunc('day', timezone(seconds(offset("t"."ts")), "t"."ts")))"#,
            ),
            (
                // A repeated midnight: the one with the value's own offset, or else the second.
                "SELECT date_trunc('day', ts AT TIME ZONE 'Atlantic/Azores') AS d FROM t",
                r#"SELECT coalesce(CASE WHEN (offset(timezone(seconds(offset("t"."ts")), date_trunc('day', timezone(seconds(offset("t"."ts")), "t"."ts")))) = offset("t"."ts")) THEN timezone(seconds(offset("t"."ts")), date_trunc('day', timezone(seconds(offset("t"."ts")), "t"."ts"))) ELSE timezone(seconds(local_offset(date_trunc('day', timezone(seconds(offset("t"."ts")), "t"."ts")))), date_trunc('day', timezone(seconds(offset("t"."ts")), "t"."ts"))) END) AS "d" FROM "t""#,
            ),
            (
                "SELECT id FROM t WHERE CAST(ts AT TIME ZONE 'Asia/Seoul' AS DATE) = DATE '2026-12-13'",
                r#"SELECT "t"."id" FROM "t" WHERE (CAST(timezone(seconds(offset("t"."ts")), "t"."ts") AS DATE) = CAST('2026-12-13' AS DATE))"#,
            ),
        ] {
            let sent = sent(&zones, sql).await.expect(sql);
            assert_eq!(brief(&sent), expected, "{sql}");
        }
    }

    /// From the last offset of a zone that is unlike the rest, an hour starts where the hour of
    /// one fixed offset does, and the SQL looks no offset up there. Before it, the start is
    /// found as for any other unit.
    #[tokio::test]
    async fn an_hour_is_sent_without_a_lookup_where_the_hours_are_steady() {
        let zones = ZonedTimestamps::postgres();
        let start = r#"date_trunc('hour', timezone(seconds(offset("t"."ts")), "t"."ts"))"#;
        let first = format!(r#"timezone(seconds(offset("t"."ts")), {start})"#);
        let second = format!("timezone(seconds(local_offset({start})), {start})");
        let steady = |since: &str, offset: i32| {
            format!(
                r#"WHEN ("t"."ts" >= timezone('UTC', CAST('{since}' AS TIMESTAMP))) THEN timezone(seconds({offset}), date_trunc('hour', timezone(seconds({offset}), "t"."ts")))"#
            )
        };
        for (zone, expected) in [
            // +5:45 since 1986, and no hour of it has happened twice.
            (
                "Asia/Kathmandu",
                format!(
                    "coalesce(CASE {} ELSE {second} END)",
                    steady("1985-12-31 19:15:00", 2_700)
                ),
            ),
            // Whole hours since 1961. Daylight saving time ended in 1987 and in 1988.
            (
                "Asia/Seoul",
                format!(
                    r#"coalesce(CASE {} WHEN (offset({first}) = offset("t"."ts")) THEN {first} ELSE {second} END)"#,
                    steady("1961-08-09 16:00:00", 0)
                ),
            ),
            // One offset.
            (
                "-03:30",
                r#"timezone(seconds(-12600), date_trunc('hour', timezone(seconds(-12600), "t"."ts")))"#
                    .to_string(),
            ),
        ] {
            let sql = format!("SELECT date_trunc('hour', ts AT TIME ZONE '{zone}') AS h FROM t");
            let sent = sent(&zones, &sql).await.expect(&sql);
            assert_eq!(
                brief(&sent),
                format!(r#"SELECT {expected} AS "h" FROM "t""#),
                "{zone}"
            );
        }
        // The days of a zone start at another instant with each of its offsets.
        let day = "SELECT date_trunc('day', ts AT TIME ZONE 'Asia/Seoul') AS d FROM t";
        let day = sent(&zones, day).await.expect(day);
        assert!(
            !day.contains("CASE") && !day.contains("1961-08-09 16:00:00"),
            "{day}"
        );
    }

    #[tokio::test]
    async fn a_bound_is_the_instant_datafusion_compares_with() {
        let zones = ZonedTimestamps::postgres();
        // Midnight in Seoul is 15:00 of the day before in UTC.
        for sql in [
            "SELECT id FROM t WHERE ts AT TIME ZONE 'Asia/Seoul' >= '2026-12-13'",
            "SELECT id FROM t WHERE ts AT TIME ZONE 'Asia/Seoul' >= TIMESTAMP '2026-12-13 00:00:00'",
            "SELECT id FROM t WHERE ts >= TIMESTAMP '2026-12-13 00:00:00' AT TIME ZONE 'Asia/Seoul'",
        ] {
            let sent = sent(&zones, sql).await.expect(sql);
            assert!(sent.contains(r#""t"."ts" >= "#), "{sent}");
            assert!(sent.contains("'2026-12-12T15:00:00+00:00'"), "{sent}");
        }
        // A day in the zone as a value in UTC is compared as one, however often the rule runs.
        let sql = "SELECT id FROM t WHERE date_trunc('day', ts AT TIME ZONE 'Asia/Seoul') AT TIME ZONE 'UTC' >= TIMESTAMP '2026-12-13 00:00:00'";
        let sent_bound = sent(&zones, sql).await.expect(sql);
        assert!(sent_bound.contains("'2026-12-13 00:00:00'"), "{sent_bound}");
        // 01:30 happens twice in New York on this day, and the second is in standard time, five
        // hours behind UTC. 02:30 never happens on the other, and is read an hour later, as
        // 03:30 in daylight saving time. `PostgreSQL` documents both readings as its own.
        for (bound, instant) in [
            ("2026-11-01 01:30:00", "2026-11-01T06:30:00+00:00"),
            ("2026-03-08 02:30:00", "2026-03-08T07:30:00+00:00"),
        ] {
            let sql =
                format!("SELECT id FROM t WHERE ts AT TIME ZONE 'America/New_York' >= '{bound}'");
            let sent = sent(&zones, &sql).await.expect(&sql);
            assert!(sent.contains(&format!("'{instant}'")), "{sent}");
        }
        // `PostgreSQL` would round this to a microsecond.
        let sql = "SELECT id FROM t WHERE ts AT TIME ZONE 'Asia/Seoul' >= TIMESTAMP '2026-12-13 00:00:00.000000001'";
        assert_eq!(sent(&zones, sql).await, None);
    }

    /// `PostgreSQL` ignores the offset in text it reads as a `timestamp` or a `date`, which is
    /// what `DataFusion` types these as.
    #[tokio::test]
    async fn a_constant_with_an_offset_is_sent_in_utc() {
        let (seoul, utc) = ("2026-12-05T00:00:00+09:00", "2026-12-04 15:00:00");
        for (condition, constants) in [
            (format!("ts < TIMESTAMPTZ '{seoul}'"), vec![utc]),
            (format!("nts < TIMESTAMP '{seoul}'"), vec![utc]),
            (format!("nts < '{seoul}'"), vec![utc]),
            (format!("'{seoul}' IS DISTINCT FROM nts"), vec![utc]),
            (
                format!("ts NOT BETWEEN TIMESTAMPTZ '2026-12-01T09:00:00+09:00' AND TIMESTAMPTZ '{seoul}'"),
                vec!["2026-12-01 00:00:00", utc],
            ),
            (
                format!("nts BETWEEN '2026-12-01T09:00:00+09:00' AND '{seoul}'"),
                vec!["2026-12-01 00:00:00", utc],
            ),
            (
                format!("nts IN ('2026-12-01', '{seoul}')"),
                vec!["2026-12-01", utc],
            ),
            (
                format!("CASE nts WHEN '{seoul}' THEN true END"),
                vec![utc],
            ),
            (
                format!("CASE WHEN id = 1 THEN nts ELSE '{seoul}' END IS NULL"),
                vec![utc],
            ),
            (format!("nullif(nts, '{seoul}') IS NULL"), vec![utc]),
            (
                format!("CAST(nts AS DATE) = '{seoul}' OR CAST(ts AS DATE) = DATE '{seoul}'"),
                vec!["2026-12-04", "2026-12-04"],
            ),
            (
                format!("ts < TIMESTAMPTZ '{seoul}' - INTERVAL '1 day'"),
                vec![utc],
            ),
            (
                format!("id IN (SELECT id FROM t WHERE nts < '{seoul}')"),
                vec![utc],
            ),
            // `PostgreSQL` reads these as `DataFusion` does: as a `timestamptz`, as text, and
            // without an offset.
            (format!("ts < '{seoul}'"), vec![seoul]),
            (format!("CAST(id AS VARCHAR) = '{seoul}'"), vec![seoul]),
            ("nts < '2026-12-05T00:00:00'".into(), vec!["2026-12-05T00:00:00"]),
        ] {
            let in_text = |sql: &str| -> Vec<String> {
                sql.split('\'')
                    .skip(1)
                    .step_by(2)
                    .filter(|text| text.starts_with("2026"))
                    .map(str::to_string)
                    .collect()
            };
            for sql in [
                format!("SELECT id FROM t WHERE {condition}"),
                format!("SELECT {condition} FROM t"),
                format!("SELECT count(CASE WHEN {condition} THEN 1 END) AS n FROM t"),
                format!("SELECT a.id FROM t a JOIN (SELECT * FROM t WHERE {condition}) b ON a.id = b.id"),
            ] {
                // An engine that gets no zoned timestamp reads text the same way.
                for zones in [ZonedTimestamps::postgres(), ZonedTimestamps::default()] {
                    let before = plan(&sql).await;
                    let changes = constants != [seoul] && constants != ["2026-12-05T00:00:00"];
                    assert_eq!(zones.supports_plan(&before), !changes, "{sql}");
                    let sent = sent(&zones, &sql).await.expect(&sql);
                    assert_eq!(in_text(&sent), constants, "{sql}\n{sent}");
                }
            }
        }
        // A column named after the text of its filter, and a time finer than a microsecond.
        for sql in [
            format!("SELECT count(*) FILTER (WHERE nts < '{seoul}') FROM t"),
            "SELECT id FROM t WHERE nts < '2026-12-05T00:00:00.0000005+09:00'".to_string(),
            "SELECT CAST('2026-12-05T00:00:00.0000005+09:00' AS TIMESTAMP) AS x FROM t".to_string(),
            // An operand of an expression that is not listed, or of one whose operands
            // `PostgreSQL` compares in different types.
            format!("SELECT id FROM t WHERE '{seoul}' IN (SELECT nts FROM t)"),
            format!("SELECT id FROM t WHERE '{seoul}' = ANY (SELECT nts FROM t)"),
            format!("SELECT lag(nts, 1, '{seoul}') OVER (ORDER BY id) AS p FROM t"),
            format!("SELECT id FROM t WHERE CAST(ts AS DATE) BETWEEN '{seoul}' AND nts"),
            format!("SELECT id FROM t WHERE CAST(ts AS DATE) BETWEEN '{seoul}' AND ts"),
            format!("SELECT nts FROM t UNION ALL SELECT '{seoul}' FROM t"),
            // The unparser would leave out the precision.
            "SELECT id FROM t WHERE CAST(ts AS TIMESTAMP(0)) = nts".to_string(),
            "SELECT CAST(nts AS TIMESTAMP(3)) AS s FROM t".to_string(),
            "SELECT CAST(ts AS TIMESTAMP(0) WITH TIME ZONE) AS s FROM t".to_string(),
            "SELECT arrow_cast(ts, 'Timestamp(Second, Some(\"Asia/Seoul\"))') AS s FROM t"
                .to_string(),
            "SELECT TIMESTAMP(0) '2026-12-05 00:00:00.5' AS s FROM t".to_string(),
        ] {
            assert_eq!(
                sent(&ZonedTimestamps::postgres(), &sql).await,
                None,
                "{sql}"
            );
        }
    }

    /// `PostgreSQL` reads more text as a time than `DataFusion` does, and ignores an offset or a
    /// zone in it where it reads a `timestamp` or a `date`. The plan holds `TIMESTAMPTZ '…'` as
    /// a `timestamp` too, so nothing says which of the two a query asks for. A cast of such a
    /// constant stays local, where `DataFusion` rejects the text.
    #[tokio::test]
    async fn a_constant_that_only_postgres_reads_is_not_cast_there() {
        for constant in [
            "TIMESTAMPTZ '2026-12-05 12:00:00 AM +09:00'",
            "TIMESTAMP '2026-12-05 12:00:00 AM +09:00'",
            "CAST('2026-12-05 00:00:00 PST' AS TIMESTAMP WITH TIME ZONE)",
            "TIMESTAMPTZ 'Dec 5 2026 00:00:00 +09:00'",
            "TIMESTAMPTZ '20261205T000000+0900'",
            "TRY_CAST('2026-12-05 12:00:00 AM +09:00' AS TIMESTAMP)",
            "DATE '2026-12-05 12:00:00 AM +09:00'",
            // Nothing says that these hold no offset.
            "TIMESTAMP 'Dec 5 2026 00:00:00'",
            "TIMESTAMP 'today'",
            "DATE 'Dec 5 2026'",
        ] {
            for sql in [
                format!("SELECT id FROM t WHERE ts < {constant}"),
                format!("SELECT id FROM t WHERE nts < {constant}"),
                format!("SELECT {constant} AS x FROM t"),
                format!("SELECT count(CASE WHEN nts < {constant} THEN 1 END) AS n FROM t"),
                format!("SELECT id FROM t WHERE id IN (SELECT id FROM t WHERE nts < {constant})"),
            ] {
                for zones in [ZonedTimestamps::postgres(), ZonedTimestamps::default()] {
                    assert!(!zones.supports_plan(&plan(&sql).await), "{sql}");
                    assert_eq!(sent(&zones, &sql).await, None, "{sql}");
                }
            }
        }
        // These hold no offset, and `DataFusion` reads the last two itself.
        for (constant, sent_as) in [
            ("TIMESTAMPTZ 'infinity'", "CAST('infinity' AS TIMESTAMP)"),
            ("TIMESTAMP '-infinity'", "CAST('-infinity' AS TIMESTAMP)"),
            ("TIMESTAMP ' Infinity'", "CAST(' Infinity' AS TIMESTAMP)"),
            ("DATE 'infinity'", "CAST('infinity' AS DATE)"),
            (
                "TIMESTAMP '2026-12-05 00:00:00'",
                "CAST('2026-12-05 00:00:00' AS TIMESTAMP)",
            ),
            ("CAST(NULL AS TIMESTAMP)", "CAST(NULL AS TIMESTAMP)"),
        ] {
            let sql = format!("SELECT id FROM t WHERE nts < {constant}");
            for zones in [ZonedTimestamps::postgres(), ZonedTimestamps::default()] {
                let sent = sent(&zones, &sql).await.expect(&sql);
                assert!(sent.contains(sent_as), "{sql}\n{sent}");
            }
        }
    }

    /// Text that is no constant goes through a `timestamptz`, which has the offset applied.
    #[tokio::test]
    async fn text_with_an_offset_is_read_as_a_timestamptz() {
        for (cast, sent_as) in [
            (
                "CAST(CAST(id AS VARCHAR) AS TIMESTAMP)",
                r#"CAST(timestamptz(CAST("t"."id" AS VARCHAR)) AS TIMESTAMP)"#,
            ),
            (
                "CAST(CAST('2026-12-05T00:00:00+09:00' AS VARCHAR) AS DATE)",
                "CAST(timestamptz(CAST('2026-12-05T00:00:00+09:00' AS VARCHAR)) AS DATE)",
            ),
            ("CAST(ts AS DATE)", r#"CAST("t"."ts" AS DATE)"#),
            ("CAST(nts AS TIMESTAMP)", r#""t"."nts""#),
        ] {
            for sql in [
                format!("SELECT id FROM t WHERE {cast} IS NOT NULL"),
                format!("SELECT {cast} FROM t"),
            ] {
                let on_postgres = sent(&ZonedTimestamps::postgres(), &sql).await.expect(&sql);
                assert!(on_postgres.contains(sent_as), "{sql}\n{on_postgres}");
                // Not every engine has the function.
                let elsewhere = sent(&ZonedTimestamps::default(), &sql).await;
                let expected = (!sent_as.contains("timestamptz")).then_some(on_postgres);
                assert_eq!(elsewhere, expected, "{sql}");
            }
        }
    }

    /// A table can be declared with a zone of its own for a `timestamptz` column.
    #[tokio::test]
    async fn a_declared_zone_is_an_instant() {
        let zones = ZonedTimestamps::postgres();
        for (sql, expected) in [
            (
                "SELECT count(*) AS n FROM declared",
                r#"SELECT count(1) AS "n" FROM "declared""#,
            ),
            (
                "SELECT id, at FROM declared WHERE at >= '2026-12-05 00:00:00' ORDER BY at",
                r#"SELECT "declared"."id", "declared"."at" FROM "declared" WHERE ("declared"."at" >= CAST('2026-12-04T15:00:00+00:00' AS TIMESTAMP WITH TIME ZONE)) ORDER BY "declared"."at" ASC NULLS LAST"#,
            ),
        ] {
            assert_eq!(sent(&zones, sql).await.as_deref(), Some(expected), "{sql}");
        }
    }

    /// `DataFusion` reads `ts AT TIME ZONE 'zone'` as the local time of the instant, zone-less.
    #[tokio::test]
    async fn at_time_zone_is_sent_as_the_local_time() {
        let zones = ZonedTimestamps::postgres();
        let local = r#"timezone(seconds(offset("t"."ts")), "t"."ts")"#;
        let day = format!("date_trunc('day', {local})");
        for (sql, expected) in [
            (
                "SELECT date_trunc('day', ts AT TIME ZONE 'Asia/Seoul') AS d, count(*) AS n FROM t GROUP BY 1",
                format!(r#"SELECT {day} AS "d", count(1) AS "n" FROM "t" GROUP BY {day}"#),
            ),
            (
                "SELECT id FROM t WHERE CAST(ts AT TIME ZONE 'Asia/Seoul' AS DATE) = DATE '2026-12-13'",
                format!(r#"SELECT "t"."id" FROM "t" WHERE (CAST({local} AS DATE) = CAST('2026-12-13' AS DATE))"#),
            ),
            // One offset, and UTC, need no lookup.
            (
                "SELECT date_trunc('hour', ts AT TIME ZONE '-03:30') AS h FROM t",
                r#"SELECT date_trunc('hour', timezone(seconds(-12600), "t"."ts")) AS "h" FROM "t""#.to_string(),
            ),
            (
                "SELECT date_trunc('hour', ts AT TIME ZONE 'UTC') AS h FROM t",
                r#"SELECT date_trunc('hour', timezone('UTC', "t"."ts")) AS "h" FROM "t""#.to_string(),
            ),
        ] {
            let sent = sent_as_local_time(&zones, sql).await.expect(sql);
            assert_eq!(brief(&sent), expected, "{sql}");
            // An engine without the functions gets only plans that name no zone.
            let strict = ZonedTimestamps::default();
            assert_eq!(sent_as_local_time(&strict, sql).await, None, "{sql}");
        }
        let mut wrong = vec![];
        for expr in [
            // The instant of a local time that is no constant.
            "nts AT TIME ZONE 'Asia/Seoul'",
            "ts AT TIME ZONE 'Asia/Seoul' AT TIME ZONE 'America/New_York'",
            "date_trunc('millisecond', ts AT TIME ZONE 'Asia/Seoul')",
            "extract(epoch FROM ts AT TIME ZONE 'Asia/Seoul')",
            "extract(second FROM ts AT TIME ZONE 'Asia/Seoul')",
            "CAST(ts AT TIME ZONE 'Asia/Seoul' AS VARCHAR)",
            "ts AT TIME ZONE 'Asia/Seoul' + INTERVAL '1 day'",
            "lag(ts AT TIME ZONE 'Asia/Seoul') OVER (ORDER BY id)",
            "extract(hour FROM (CASE WHEN random() < 0.5 THEN ts END) AT TIME ZONE 'Asia/Seoul')",
            "date_trunc('day', (SELECT ts FROM t LIMIT 1) AT TIME ZONE 'Asia/Seoul')",
            // The local time is one of several results, or an aggregate's.
            "extract(second FROM CASE WHEN id > 1 THEN ts AT TIME ZONE 'UTC' END)",
            "extract(second FROM max(ts AT TIME ZONE 'UTC'))",
            // `PostgreSQL` would round these to a microsecond.
            "ts AT TIME ZONE 'UTC' < TIMESTAMP '2026-01-01 00:00:00.0000001'",
            "ts AT TIME ZONE 'UTC' < '2026-01-01 00:00:00.0000001'",
            "ts AT TIME ZONE 'UTC' IN (TIMESTAMP '2026-01-01 00:00:00.0000001')",
            "ts AT TIME ZONE 'UTC' BETWEEN '2026-01-01' AND '2026-01-02 00:00:00.0000001'",
            // `DataFusion` reads the local time in the zone of its session, not the engine's.
            "ts AT TIME ZONE 'UTC' = ts",
            "date_trunc('day', ts AT TIME ZONE 'UTC') = ts",
            "ts IN (ts AT TIME ZONE 'UTC')",
            "ts BETWEEN ts AT TIME ZONE 'UTC' AND ts",
            "CASE ts WHEN ts AT TIME ZONE 'UTC' THEN 1 END",
            // `DataFusion` knows no such zone.
            "extract(hour FROM ts AT TIME ZONE 'Z')",
            // The engines write a time as text in different forms.
            "CAST(date_trunc('day', ts AT TIME ZONE 'UTC') AS VARCHAR)",
            // The text of a local time, read back as a date.
            "CAST(CAST(ts AT TIME ZONE '+09:00' AS VARCHAR) AS DATE)",
        ] {
            let sql = format!("SELECT {expr} AS x FROM t");
            if let Some(sent) = sent_as_local_time(&zones, &sql).await {
                wrong.push(format!("{sql}\n  -> {sent}"));
            }
        }
        let sql = "SELECT a.id FROM t a JOIN t b ON a.ts AT TIME ZONE 'UTC' = b.ts";
        // A subquery's column holds the local time.
        let column = "FROM (SELECT ts, ts AT TIME ZONE 'UTC' AS z FROM t) AS s";
        for sql in [
            sql.to_string(),
            format!("SELECT extract(second FROM z) AS x {column}"),
            format!("SELECT ts FROM (SELECT * {column}) AS s WHERE z = ts"),
        ] {
            if let Some(sent) = sent_as_local_time(&zones, &sql).await {
                wrong.push(format!("{sql}\n  -> {sent}"));
            }
        }
        for sql in [
            format!("SELECT extract(hour FROM z) AS x {column} WHERE z >= '2026-01-01'"),
            "SELECT id FROM t WHERE ts AT TIME ZONE 'UTC' IS DISTINCT FROM NULL".to_string(),
        ] {
            if sent_as_local_time(&zones, &sql).await.is_none() {
                wrong.push(format!("{sql}\n  stays local"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// Only a value that differs from copy to copy keeps the plan local, not every aggregate,
    /// window function or `random()` below it.
    #[tokio::test]
    async fn a_local_time_of_a_steady_column_is_sent() {
        let zones = ZonedTimestamps::postgres();
        for sql in [
            "SELECT date_trunc('day', max(ts) AT TIME ZONE 'Asia/Seoul') AS d FROM t GROUP BY id",
            "SELECT id FROM t GROUP BY id \
             HAVING extract(hour FROM max(ts) AT TIME ZONE 'Asia/Seoul') < 9",
            "SELECT CAST(min(ts) OVER (PARTITION BY id) AT TIME ZONE 'Asia/Seoul' AS DATE) AS d \
             FROM t",
            "SELECT date_trunc('day', ts AT TIME ZONE 'Asia/Seoul') AS d, count(*) FROM t \
             WHERE random() < 0.5 GROUP BY 1",
        ] {
            assert!(sent(&zones, sql).await.is_some(), "{sql}");
        }
    }

    #[tokio::test]
    async fn what_is_not_listed_stays_local() {
        let zones = ZonedTimestamps::postgres();
        let seoul = "ts AT TIME ZONE 'Asia/Seoul'";
        for expr in [
            "nts AT TIME ZONE 'Asia/Seoul'".to_string(),
            format!("date_trunc('millisecond', {seoul})"),
            format!("CAST({seoul} AS TIMESTAMP)"),
            format!("{seoul} >= DATE '2026-12-13'"),
            format!("extract(epoch FROM {seoul})"),
            format!("extract(second FROM {seoul})"),
            format!("CAST({seoul} AS VARCHAR)"),
            format!("TRY_CAST({seoul} AS VARCHAR)"),
            format!("nullif({seoul}, ts)"),
            format!("{seoul} + INTERVAL '1 day'"),
            format!("{seoul} - ts"),
            format!("lag({seoul}) OVER (ORDER BY id)"),
            format!("array_agg({seoul})"),
            // Two zones, of which one value each cannot tell, and bounds of two types.
            format!("CASE WHEN id = 1 THEN {seoul} ELSE ts AT TIME ZONE 'America/New_York' END"),
            format!("{seoul} IN (TIMESTAMP '2026-12-13 00:00:00', ts)"),
            // Another value in each place the SQL repeats it.
            "extract(hour FROM (CASE WHEN random() < 0.5 THEN ts END) AT TIME ZONE 'Asia/Seoul')"
                .to_string(),
            "date_trunc('day', (SELECT ts FROM t LIMIT 1) AT TIME ZONE 'Asia/Seoul')".to_string(),
            "CAST((SELECT ts FROM t LIMIT 1) AT TIME ZONE 'Asia/Seoul' AS DATE)".to_string(),
            // The same behind an aggregate or a window, which the SQL writes out for its column.
            "extract(hour FROM max(CASE WHEN random() < 0.5 THEN ts END) AT TIME ZONE 'Asia/Seoul')"
                .to_string(),
            "CAST(max((SELECT ts FROM t LIMIT 1)) AT TIME ZONE 'Asia/Seoul' AS DATE)".to_string(),
            "date_trunc('day', first_value(CASE WHEN random() < 0.5 THEN ts END) \
             OVER (ORDER BY id) AT TIME ZONE 'Asia/Seoul')"
                .to_string(),
            // Each would repeat 5 KB of offsets a hundred times.
            "date_trunc('hour', date_trunc('day', ts AT TIME ZONE 'America/Havana'))".to_string(),
        ] {
            let sql = format!("SELECT {expr} AS x FROM t");
            assert_eq!(sent(&zones, &sql).await, None, "{sql}");
        }
        let semi_join = "SELECT a.ts AT TIME ZONE 'Asia/Seoul' AS z FROM t a LEFT SEMI JOIN t b \
             ON a.ts AT TIME ZONE 'Asia/Seoul' = b.ts";
        assert_eq!(sent(&zones, semi_join).await, None);
        assert!(sent(&zones, &semi_join.replace("LEFT SEMI", "LEFT"))
            .await
            .is_some());
        let day = "SELECT date_trunc('day', ts AT TIME ZONE 'America/Phoenix') AS x FROM t";
        assert!(sent(&zones, day).await.is_some());
        // An engine without the functions gets only plans that name no zone.
        let strict = ZonedTimestamps::default();
        assert_eq!(sent(&strict, day).await, None);
        assert!(sent(&strict, "SELECT date_trunc('day', ts) AS x FROM t")
            .await
            .is_some());
    }

    /// Zoned values that SQL cannot make, or that no text in the query names.
    #[tokio::test]
    async fn every_source_of_a_zoned_value_is_seen() {
        let zones = ZonedTimestamps::postgres();
        let seoul = DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("Asia/Seoul")));
        let scan = plan("SELECT id, ts, nts FROM t").await;
        let bound = datafusion::prelude::lit("2026-12-13");
        for (case, expr) in [
            (
                "TRY_CAST to a zone",
                datafusion::prelude::try_cast(datafusion::prelude::col("ts"), seoul.clone()),
            ),
            (
                "an array cast to a zone",
                datafusion::prelude::cast(
                    datafusion::functions_nested::expr_fn::make_array(vec![
                        datafusion::prelude::col("ts"),
                    ]),
                    DataType::List(Arc::new(Field::new("item", seoul.clone(), true))),
                ),
            ),
            (
                "a placeholder typed in a zone",
                Expr::Placeholder(datafusion::logical_expr::expr::Placeholder::new_with_field(
                    "$1".to_string(),
                    Some(Arc::new(Field::new("$1", seoul.clone(), true))),
                )),
            ),
            (
                "a function typed in a zone",
                Expr::ScalarFunction(ScalarFunction::new_udf(
                    Arc::new(
                        datafusion::functions::datetime::now::NowFunc::new_with_config(
                            &session_in("Asia/Seoul"),
                        )
                        .into(),
                    ),
                    vec![],
                )),
            ),
        ] {
            let plans = [
                LogicalPlanBuilder::from(scan.clone())
                    .filter(binary_expr(expr.clone(), Operator::GtEq, bound.clone()))
                    .expect(case),
                LogicalPlanBuilder::from(scan.clone())
                    .project([expr.is_null().alias("x")])
                    .expect(case),
            ];
            for plan in plans {
                let plan = rewrite(&zones, plan.build().expect(case));
                assert!(!zones.supports_plan(&plan), "{case}: {plan}");
            }
        }
    }

    fn session_in(zone: &str) -> datafusion::config::ConfigOptions {
        let mut config = datafusion::config::ConfigOptions::default();
        config.execution.time_zone = Some(zone.parse().expect("a time zone"));
        config
    }

    /// A chain nests as deep as it has terms, and planning runs on threads with small stacks.
    #[test]
    fn a_long_chain_needs_no_stack_frame_for_each_term() {
        const TERMS: i64 = 20_000;
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let source = provider_as_source(Arc::new(EmptyTable::new(Arc::new(schema.clone()))));
        let plan = LogicalPlanBuilder::scan("t", source, None)
            .expect("scan")
            .build()
            .expect("plan");
        let rewriter_schema = DFSchema::clone(plan.schema());
        let zones = ZonedTimestamps::postgres();
        let term = |id: i64| {
            binary_expr(
                datafusion::prelude::col("id"),
                Operator::Eq,
                datafusion::prelude::lit(id),
            )
        };
        let chain = (1..TERMS).fold(term(0), |chain, id| {
            binary_expr(chain, Operator::Or, term(id))
        });
        assert!(is_steady(&chain));
        let rewritten = zones
            .rewriter(&rewriter_schema, None)
            .rewrite(chain, Use::Key);
        let Ok(rewritten) = rewritten else {
            panic!("a chain without a zone is refused");
        };
        assert!(!rewritten.changed);
        // Dropping a chain this deep recurses, which is not what is tested here.
        std::mem::forget(rewritten);
    }

    #[test]
    fn every_offset_change_is_found() {
        // The zones with the shortest stay at an offset, down to seven days.
        for name in [
            "America/Boa_Vista",
            "Asia/Gaza",
            "Africa/Tunis",
            "Europe/Vienna",
        ] {
            let zone: Tz = name.parse().expect("zone");
            let found = offset_changes(zone);
            let every_four_hours = (-4_102_444_800_i64..4_133_894_400).step_by(4 * 3_600);
            let mut expected = 0;
            let mut last = offset_at(zone, -4_102_444_800);
            for at in every_four_hours {
                let offset = offset_at(zone, at);
                expected += usize::from(offset != last);
                last = offset;
            }
            assert_eq!(found.len(), expected, "{name}");
            assert!(!ZoneFacts::of(name).expect(name).offsets.is_empty());
            for change in found {
                assert_eq!(offset_at(zone, change.at - 1), Some(change.before));
                assert_eq!(offset_at(zone, change.at), Some(change.after));
                assert_ne!(change.before, change.after);
            }
        }
    }

    /// The time zone database: Seoul kept +8:30 until 1961-08-10 00:00, which is 15:30 UTC of
    /// the day before. New York kept local mean time until 17:00 UTC on 1883-11-18. Madras
    /// time, +5:21:10, ended in Kolkata with 1905, at 18:38:50 UTC, for +5:30. Kathmandu went
    /// from +5:30 to +5:45 with 1985, at 18:30 UTC.
    #[test]
    fn the_hours_of_a_zone_are_steady_from_its_last_offset_that_is_unlike_the_rest() {
        let steady = |zone: &str| {
            let steady = ZoneFacts::of(zone).expect(zone).steady_hours?;
            let since = steady.since.map(|since| {
                let since = chrono::DateTime::from_timestamp(since, 0).expect("time");
                since.format("%Y-%m-%d %H:%M:%S").to_string()
            });
            Some((since, steady.offset))
        };
        let from = |since: &str, offset| Some((Some(since.to_string()), offset));
        assert_eq!(steady("Asia/Seoul"), from("1961-08-09 16:00:00", 0));
        assert_eq!(steady("America/New_York"), from("1883-11-18 17:00:00", 0));
        assert_eq!(steady("Asia/Kolkata"), from("1905-12-31 19:30:00", 1_800));
        assert_eq!(steady("Asia/Kathmandu"), from("1985-12-31 19:15:00", 2_700));
        // One offset needs no lookup as it is.
        assert_eq!(steady("-03:30"), None);
        // Half an hour of daylight saving time: not before the last change there is. The zone
        // table ends in 2099, when the clocks last go forward on the first Sunday of October,
        // 2099-10-04 at 02:00 in UTC+10:30.
        assert_eq!(
            steady("Australia/Lord_Howe"),
            from("2099-10-03 16:00:00", 0)
        );

        let change = |at, before, after| OffsetChange { at, before, after };
        let of = |changes: &[OffsetChange]| {
            SteadyHours::of(changes).map(|steady| (steady.since, steady.offset))
        };
        assert_eq!(of(&[]), None);
        // Whole hours all along, changed on the hour.
        assert_eq!(of(&[change(36_000, 3_600, 7_200)]), Some((None, 0)));
        assert_eq!(of(&[change(1_800, 1_800, 5_400)]), Some((None, 1_800)));
        // An offset with minutes before, up to the next hour that starts.
        let later = change(72_000, 3_600, 7_200);
        assert_eq!(
            of(&[change(1_000, 1_234, 3_600), later]),
            Some((Some(3_600), 0))
        );
        assert_eq!(
            of(&[change(7_200, 100, 3_600), later]),
            Some((Some(7_200), 0))
        );
        // A change a minute after the hour.
        assert_eq!(of(&[change(60, 0, 3_600), later]), Some((Some(3_600), 0)));
        assert_eq!(
            of(&[later, change(90_060, 7_200, 3_600)]),
            Some((Some(93_600), 0))
        );
        // Hours that start at a quarter past, in UTC.
        assert_eq!(of(&[change(100, 0, 2_700)]), Some((Some(900), 2_700)));
        assert_eq!(of(&[change(-100, 0, 2_700)]), Some((Some(900), 2_700)));
        assert_eq!(of(&[change(-3_000, 0, 2_700)]), Some((Some(-2_700), 2_700)));
    }

    #[test]
    fn a_skipped_day_start_needs_the_time_three_hours_before() {
        let skip = |hours: i64, from: i64| OffsetChange {
            at: from * 3_600,
            before: 0,
            after: i32::try_from(hours * 3_600).expect("offset"),
        };
        // 23:00 to 01:00, 20:00 to 01:00, a whole day, and 00:00 to 01:00.
        for (change, unlike) in [
            (skip(2, 23), false),
            (skip(5, 20), true),
            (skip(24, 24), false),
            (skip(1, 24), false),
        ] {
            let facts = ZoneFacts::new(0, &[change]);
            assert_eq!(facts.starts[0] == Starts::Unlike, unlike, "{change:?}");
        }
    }

    /// What `PostgreSQL` documents for the functions the rule writes, so that a plan made for
    /// it runs here.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Model(RemoteFunction);

    impl ScalarUDFImpl for Model {
        fn name(&self) -> &str {
            self.0.name()
        }

        fn schema_name(&self, args: &[Expr]) -> Result<String> {
            self.0.schema_name(args)
        }

        fn signature(&self) -> &Signature {
            self.0.signature()
        }

        fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
            self.0.return_type(arg_types)
        }

        fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
            self.0.return_field_from_args(args)
        }

        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            let nanos = |value: &ArrayRef| value.as_primitive::<TimestampNanosecondType>().clone();
            let has_zone =
                |data_type: &DataType| matches!(data_type, DataType::Timestamp(_, Some(_)));
            let columns = ColumnarValue::values_to_arrays(&args.args)?;
            let returns = args.return_field.data_type().clone();
            let result: ArrayRef = match (self.name(), columns.as_slice()) {
                (PARENTHESES, [value]) => Arc::clone(value),
                (SAME_INSTANT, [value]) => {
                    assert!(has_zone(value.data_type()), "a local time is no instant");
                    Arc::new(nanos(value).with_data_type(returns))
                }
                ("make_interval", [.., seconds]) => Arc::new(
                    seconds
                        .as_primitive::<Int32Type>()
                        .unary::<_, IntervalMonthDayNanoType>(|seconds| {
                            IntervalMonthDayNanoType::make_value(0, 0, i64::from(seconds) * NANOS)
                        }),
                ),
                // `UTC` or an offset east of it. An instant becomes
                // that clock's time and a time on that clock an instant.
                (TIMEZONE, [offset, value]) => {
                    let sign = if has_zone(value.data_type()) { 1 } else { -1 };
                    assert_ne!(has_zone(value.data_type()), has_zone(&returns));
                    let offsets: Vec<Option<i64>> = match offset.data_type() {
                        DataType::Utf8 => offset
                            .as_string::<i32>()
                            .iter()
                            .map(|zone| {
                                assert_eq!(zone, Some("UTC"));
                                Some(0)
                            })
                            .collect(),
                        _ => offset
                            .as_primitive::<IntervalMonthDayNanoType>()
                            .iter()
                            .map(|offset| offset.map(|offset| offset.nanoseconds))
                            .collect(),
                    };
                    {
                        let value = nanos(value);
                        let moved = value
                            .iter()
                            .zip(offsets)
                            .map(|(value, offset)| Some(value? + sign * offset?));
                        Arc::new(TimestampNanosecondArray::from_iter(moved).with_data_type(returns))
                    }
                }
                // How many of the sorted bounds are not above the value.
                (LOOKUP, [value, _]) => {
                    let ColumnarValue::Scalar(ScalarValue::Utf8(Some(bounds))) = &args.args[1]
                    else {
                        panic!("the bounds are a literal");
                    };
                    let bounds: Vec<_> = bounds
                        .trim_matches(['{', '}'])
                        .split(',')
                        .map(|bound| bound.trim_matches('"'))
                        .map(|bound| match bound.strip_suffix("+00") {
                            _ if bound == "-infinity" => i64::MIN,
                            time => {
                                // `PostgreSQL` would ignore the offset of a zone-less time.
                                assert_eq!(time.is_some(), has_zone(value.data_type()), "{bound}");
                                time.unwrap_or(bound)
                                    .parse::<NaiveDateTime>()
                                    .or_else(|_| time.unwrap_or(bound).replace(' ', "T").parse())
                                    .expect("a time")
                                    .and_utc()
                                    .timestamp()
                                    * NANOS
                            }
                        })
                        .collect();
                    assert!(bounds.is_sorted(), "`width_bucket` needs sorted bounds");
                    Arc::new(nanos(value).unary::<_, Int32Type>(|value| {
                        i32::try_from(bounds.partition_point(|bound| *bound <= value))
                            .expect("a place")
                    }))
                }
                ("array_element", [lists, places]) => Arc::new(
                    lists
                        .as_list::<i32>()
                        .iter()
                        .zip(places.as_primitive::<Int32Type>())
                        .map(|(list, place)| {
                            let (list, place) = (list?, usize::try_from(place?).ok()?);
                            let list = list.as_primitive::<Int32Type>();
                            (1..=list.len())
                                .contains(&place)
                                .then(|| list.value(place - 1))
                        })
                        .collect::<Int32Array>(),
                ),
                (name, args) => panic!("no model of `{name}` with {} arguments", args.len()),
            };
            Ok(ColumnarValue::Array(result))
        }
    }

    const NANOS: i64 = 1_000_000_000;

    /// `plan` with a [`Model`] for each function of the engine, and how many there are.
    fn modelled(plan: LogicalPlan) -> (LogicalPlan, usize) {
        let mut models = 0;
        let plan = plan
            .transform_up(|node| {
                node.map_expressions(|expr| {
                    expr.transform_up(|expr| {
                        let Expr::ScalarFunction(function) = &expr else {
                            return Ok(Transformed::no(expr));
                        };
                        let Some(remote) = function.func.inner().downcast_ref::<RemoteFunction>()
                        else {
                            return Ok(Transformed::no(expr));
                        };
                        models += 1;
                        let model = Model(RemoteFunction {
                            sql_name: remote.sql_name,
                            returns: match &remote.returns {
                                Returns::Timestamp { zone, name } => Returns::Timestamp {
                                    zone: zone.clone(),
                                    name: name.clone(),
                                },
                                Returns::Text { data_type, name } => Returns::Text {
                                    data_type: data_type.clone(),
                                    name: name.clone(),
                                },
                                Returns::Other(data_type) => Returns::Other(data_type.clone()),
                            },
                            signature: remote.signature.clone(),
                        });
                        Ok(Transformed::yes(Expr::ScalarFunction(
                            ScalarFunction::new_udf(
                                Arc::new(ScalarUDF::new_from_impl(model)),
                                function.args.clone(),
                            ),
                        )))
                    })
                })
            })
            .expect("transform")
            .data;
        // A zoned value and a constant in UTC are one type to the engine. Here the cast
        // between them, which keeps the instant, has to be written out.
        let plan = TypeCoercion::new()
            .analyze(plan, &session_in("UTC"))
            .expect("coercion");
        (plan, models)
    }

    /// The rows `plan` gives, as sorted text.
    async fn answer(ctx: &SessionContext, plan: &LogicalPlan) -> Vec<String> {
        let state = ctx.state();
        let plan = state
            .query_planner()
            .create_physical_plan(plan, &state)
            .await
            .expect("physical plan");
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .expect("rows");
        let mut rows: Vec<_> = pretty_format_batches(&batches)
            .expect("text")
            .to_string()
            .lines()
            .skip(3)
            .map(str::to_string)
            .collect();
        rows.sort();
        rows
    }

    /// The plan the rule writes gives `DataFusion`'s own answer, around every change of offset
    /// of zones that differ in what they do at a local midnight. This runs without a server:
    /// that `PostgreSQL`'s functions do what [`Model`] does is for the integration test
    /// `zoned_timestamps_match_datafusion`.
    #[tokio::test]
    async fn the_plan_gives_the_answer_datafusion_does() {
        let (mut compared, mut compared_local_times, mut rows) = (0, 0, 0);
        for zone in [
            "Asia/Seoul",          // skips midnights until 1961, never repeats one
            "America/New_York",    // changes at 02:00
            "America/Havana",      // repeats a midnight every autumn
            "America/Sao_Paulo",   // skipped midnights until 2018
            "Asia/Tokyo",          // repeats midnights 1948-1951
            "Atlantic/Azores",     // repeats a midnight every autumn
            "Asia/Kathmandu",      // +05:45
            "Asia/Kolkata",        // +05:30, and +06:30 in the 1940s
            "America/St_Johns",    // -03:30, with changes a minute after midnight until 2006
            "Australia/Lord_Howe", // half-hour daylight saving
            "Pacific/Apia",        // skips 2011-12-30
            "America/Phoenix",     // repeats the midnight that starts 1944, then goes back
            "Africa/Monrovia",     // an offset with seconds until 1972
            "America/Sitka",       // repeats a whole day in 1867
            "-03:30",
        ] {
            let offsets: Tz = zone.parse().expect(zone);
            let noon = offsets.with_ymd_and_hms(1970, 1, 1, 12, 0, 0).unwrap();
            let mut instants = vec![noon.timestamp() * NANOS, 1_781_000_000 * NANOS];
            for change in offset_changes(offsets) {
                for minutes in [-1440, -90, -60, -30, 0, 30, 60, 90, 180, 1440] {
                    instants.push((change.at + minutes * 60) * NANOS);
                }
                instants.push(change.at * NANOS - 1_000);
            }
            let instants: Vec<_> = instants.into_iter().map(Some).chain([None]).collect();
            rows += instants.len();
            let ts2 = instants.iter().rev().copied().collect::<Vec<_>>();
            let in_utc = |instants| -> ArrayRef {
                Arc::new(TimestampNanosecondArray::from(instants).with_timezone("UTC"))
            };
            let ids: ArrayRef = Arc::new(Int64Array::from_iter_values((0..).take(instants.len())));
            let batch = RecordBatch::try_from_iter_with_nullable([
                ("id", ids, true),
                ("ts", in_utc(instants), true),
                ("ts2", in_utc(ts2), true),
            ])
            .expect("batch");
            let ctx = session_with_zoned_casts();
            ctx.register_batch("t", batch.clone()).expect("register");
            let local_times = SessionContext::new();
            local_times.register_batch("t", batch).expect("register");

            let z = format!("ts AT TIME ZONE '{zone}'");
            let mut queries = vec![
                format!(
                    "SELECT id, {z}, date_trunc('minute', {z}), date_trunc('second', {z}), \
                     CAST({z} AS DATE) AS d, {z} AT TIME ZONE 'UTC' AS u FROM t"
                ),
                format!(
                    "SELECT id, extract(year FROM {z}), extract(isoyear FROM {z}), \
                     extract(quarter FROM {z}), extract(month FROM {z}), extract(week FROM {z}) \
                     FROM t"
                ),
                format!(
                    "SELECT id, extract(doy FROM {z}), extract(day FROM {z}), \
                     extract(dow FROM {z}), extract(isodow FROM {z}), extract(hour FROM {z}), \
                     extract(minute FROM {z}) FROM t"
                ),
                format!("SELECT id FROM t WHERE {z} >= '1950-06-01' AND {z} < TIMESTAMP '2030-12-15 00:00:00'"),
                format!("SELECT id FROM t WHERE {z} BETWEEN '1915-06-15' AND '1999-12-15'"),
                format!("SELECT id FROM t WHERE {z} IN ('1970-01-01 12:00:00', '1999-12-31')"),
                format!("SELECT CASE WHEN id % 2 = 0 THEN {z} ELSE ts2 AT TIME ZONE '{zone}' END AS c FROM t"),
            ];
            for unit in LOCAL_UNITS {
                let d = format!("date_trunc('{unit}', {z})");
                queries.push(format!("SELECT id, {d} FROM t"));
                queries.push(format!(
                    "SELECT {d} AS d, count(*), max({z}) FROM t GROUP BY 1"
                ));
                queries.push(format!("SELECT id FROM t WHERE {d} > '1967-07-01'"));
            }
            for query in queries {
                let written = ctx.sql(&query).await.expect(&query).logical_plan().clone();
                let optimized = ctx.state().optimize(&written).expect(&query);
                let expected = answer(&ctx, &optimized).await;
                assert!(expected.len() > 1, "{query}");
                // A whole query is sent as it was written, and a part of one can be optimized.
                for (plan, is_optimized) in [(written, false), (optimized, true)] {
                    let zones = ZonedTimestamps::postgres();
                    let rewritten = rewrite(&zones, plan);
                    assert!(zones.supports_plan(&rewritten), "{query}");
                    let (rewritten, models) = modelled(rewritten);
                    // A bound is a constant in UTC, and the optimizer makes a bound of a
                    // compared hour, which has one length. All else needs a function of the engine.
                    let hour_is_a_bound = is_optimized && query.contains("WHERE date_trunc('hour'");
                    let in_engine = !query.contains("WHERE ts AT TIME ZONE") && !hour_is_a_bound;
                    assert_eq!(models > 0, in_engine, "{query}");
                    let actual = answer(&ctx, &rewritten).await;
                    assert_eq!(expected.len(), actual.len(), "{query}");
                    for (expected, actual) in expected.iter().zip(&actual) {
                        assert_eq!(expected, actual, "{query}");
                    }
                    compared += 1;
                }
            }

            // The same for the zone-less local time that `DataFusion` makes of it.
            let mut queries = vec![
                format!("SELECT id, CAST({z} AS DATE) AS d FROM t"),
                format!(
                    "SELECT id, extract(year FROM {z}), extract(week FROM {z}), \
                     extract(doy FROM {z}), extract(dow FROM {z}), extract(hour FROM {z}), \
                     extract(minute FROM {z}) FROM t"
                ),
                format!("SELECT id FROM t WHERE {z} >= '1950-06-01' AND {z} < TIMESTAMP '2030-12-15 00:00:00'"),
                format!("SELECT id FROM t WHERE {z} BETWEEN '1915-06-15' AND '1999-12-15'"),
            ];
            for unit in LOCAL_UNITS {
                let d = format!("date_trunc('{unit}', {z})");
                queries.push(format!("SELECT id, {d} FROM t"));
                queries.push(format!("SELECT {d} AS d, count(*) FROM t GROUP BY 1"));
                queries.push(format!("SELECT id FROM t WHERE {d} > '1967-07-01'"));
            }
            for query in queries {
                let written = local_times.sql(&query).await.expect(&query);
                let written = written.logical_plan().clone();
                let optimized = local_times.state().optimize(&written).expect(&query);
                let expected = answer(&local_times, &optimized).await;
                assert!(expected.len() > 1, "{query}");
                for plan in [written, optimized] {
                    let zones = ZonedTimestamps::postgres();
                    let rewritten = rewrite(&zones, plan);
                    assert!(zones.supports_plan(&rewritten), "{query}");
                    let (rewritten, models) = modelled(rewritten);
                    assert!(models > 0, "{query}");
                    assert_eq!(expected, answer(&local_times, &rewritten).await, "{query}");
                    compared_local_times += 1;
                }
            }
        }
        assert_eq!(compared, 15 * 25 * 2);
        assert_eq!(compared_local_times, 15 * (4 + 3 * LOCAL_UNITS.len()) * 2);
        assert!(rows > 15_000, "{rows}");
    }
}
