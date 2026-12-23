//! Timestamps in a named zone, answered by `PostgreSQL` and by `DataFusion` on the same rows.
//!
//! Every query runs three ways: federated, with whole plans sent; through a plain scan, with
//! only filters sent; and on a copy of the rows in memory. All must give the same schema and
//! the same rows. `DataFusion`'s own answer on the copy is the oracle: it never sees the rule,
//! the SQL or the server.

use std::{collections::BTreeMap, sync::Arc};

use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, Schema, TimeUnit},
    util::display::{ArrayFormatter, FormatOptions},
};
use bollard::models::HealthConfig;
use chrono::TimeZone;
use datafusion::{
    catalog::TableProvider,
    datasource::MemTable,
    execution::{
        context::SessionContext,
        session_state::{SessionState, SessionStateBuilder},
    },
    logical_expr::{
        planner::{ExprPlanner, PlannerResult},
        Expr,
    },
    physical_plan::displayable,
};
use datafusion_table_providers::{
    postgres::PostgresTableFactory, sql::db_connection_pool::postgrespool::PostgresConnectionPool,
    util::secrets::to_secret_map,
};
use rand::{rngs::StdRng, Rng, SeedableRng};

use super::common;
use crate::docker::ContainerRunnerBuilder;

/// Zones chosen for what their offsets do at a local midnight.
const ZONES: [&str; 19] = [
    "Asia/Seoul",        // skips midnights until 1961, never repeats one
    "America/New_York",  // changes at 02:00
    "America/Havana",    // repeats a midnight every autumn
    "Asia/Beirut",       // skips midnights
    "America/Sao_Paulo", // skipped midnights until 2018
    "Asia/Tokyo",        // repeats midnights 1948-1951
    "Europe/Berlin",
    "Europe/Paris",    // repeats a midnight in 1976
    "Atlantic/Azores", // repeats a midnight every autumn
    "Asia/Kolkata",
    "Asia/Kathmandu",      // +05:45
    "Australia/Lord_Howe", // half-hour daylight saving
    "Pacific/Apia",        // skips 2011-12-30
    "America/Phoenix",     // repeats the midnight that starts 1944, then goes back
    "Africa/Casablanca",   // predicted to 2087
    "Africa/Monrovia",     // an offset with seconds until 1972
    "America/Sitka",       // skips a day's worth of offset in 1867
    "CET",                 // an abbreviation to PostgreSQL
    "-03:30",
];

async fn pool(port: usize) -> PostgresConnectionPool {
    PostgresConnectionPool::new(to_secret_map(common::get_pg_params(port)))
        .await
        .expect("pool")
}

/// The table `t`, from the server and as a copy of its rows in memory.
struct Tables {
    /// Sends whole plans.
    federated: SessionContext,
    /// Has no federation rule, so it sends filters only.
    scanned: SessionContext,
    local: SessionContext,
}

/// The rows of `batches` as text, sorted unless the query orders them.
fn rows(batches: &[RecordBatch], ordered: bool) -> Vec<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut rows = vec![];
    for batch in batches {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column, &options).expect("formatter"))
            .collect();
        for row in 0..batch.num_rows() {
            rows.push(
                columns
                    .iter()
                    .map(|column| column.value(row).to_string())
                    .collect::<Vec<_>>()
                    .join(" | "),
            );
        }
    }
    if !ordered {
        rows.sort();
    }
    rows
}

#[derive(Debug, PartialEq, Eq, Clone, Copy, PartialOrd, Ord)]
enum Outcome {
    /// The whole query went to `PostgreSQL`.
    Pushed,
    /// Some of it ran in `DataFusion`.
    Split,
    /// `DataFusion` rejects the query on the in-memory copy.
    Invalid,
}

/// What a query's `x AT TIME ZONE 'zone'` is planned as.
#[derive(Clone, Copy, Debug)]
enum AtTimeZone {
    /// `DataFusion`'s own `timezone(zone, x)`: the local time of an instant, zone-less.
    LocalTime,
    /// A cast to a timestamp in the zone, which keeps the instant. SQL gives the same plan with
    /// `arrow_cast`, and a table with a column declared in a zone.
    Cast,
}

/// Plans `AT TIME ZONE` as [`AtTimeZone::Cast`].
#[derive(Debug)]
struct AtTimeZoneAsCast;

impl ExprPlanner for AtTimeZoneAsCast {
    fn plan_at_time_zone(
        &self,
        args: Vec<Expr>,
    ) -> datafusion::error::Result<PlannerResult<Vec<Expr>>> {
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

impl AtTimeZone {
    fn session(self, state: SessionState) -> SessionContext {
        let state = match self {
            Self::LocalTime => state,
            Self::Cast => {
                let mut planners: Vec<Arc<dyn ExprPlanner>> = vec![Arc::new(AtTimeZoneAsCast)];
                planners.extend(state.expr_planners().iter().cloned());
                SessionStateBuilder::new_from_existing(state)
                    .with_expr_planners(planners)
                    .build()
            }
        };
        SessionContext::new_with_state(state)
    }
}

impl Tables {
    async fn new(pool: PostgresConnectionPool, table: &str, at_time_zone: AtTimeZone) -> Self {
        let provider = PostgresTableFactory::new(Arc::new(pool))
            .table_provider(table.into())
            .await
            .expect("table provider");
        Self::of(provider, at_time_zone).await
    }

    async fn of(provider: Arc<dyn TableProvider>, at_time_zone: AtTimeZone) -> Self {
        let federated = at_time_zone.session(datafusion_federation::default_session_state());
        federated
            .register_table("t", Arc::clone(&provider))
            .expect("register");
        let scanned = at_time_zone.session(SessionContext::new().state());
        scanned.register_table("t", provider).expect("register");
        let batches = federated
            .sql("SELECT * FROM t")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("rows");
        let copy = MemTable::try_new(batches[0].schema(), vec![batches]).expect("memtable");
        let local = at_time_zone.session(SessionContext::new().state());
        local.register_table("t", Arc::new(copy)).expect("register");
        Self {
            federated,
            scanned,
            local,
        }
    }

    async fn run(ctx: &SessionContext, query: &str) -> Result<(Vec<RecordBatch>, String), String> {
        let plan = ctx
            .sql(query)
            .await
            .map_err(|e| e.to_string())?
            .create_physical_plan()
            .await
            .map_err(|e| e.to_string())?;
        let shown = displayable(plan.as_ref()).indent(false).to_string();
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .map_err(|e| e.to_string())?;
        Ok((batches, shown))
    }

    /// Runs `query` all three ways and compares the answers.
    async fn check(&self, query: &str) -> Result<Checked, String> {
        let local = Self::run(&self.local, query).await;
        let federated = Self::run(&self.federated, query).await;
        let scanned = Self::run(&self.scanned, query).await;
        let local = match local {
            Ok((local, _)) => local,
            Err(_) if federated.is_err() && scanned.is_err() => {
                return Ok(Checked {
                    outcome: Outcome::Invalid,
                    filtered: false,
                    plan: String::new(),
                })
            }
            Err(e) => return Err(format!("{query}\n  answered, but DataFusion fails: {e}")),
        };
        let (federated, plan) =
            federated.map_err(|e| format!("{query}\n  federated fails: {e}"))?;
        let (scanned, scan) = scanned.map_err(|e| format!("{query}\n  scanned fails: {e}"))?;
        same_answer(query, &local, &federated, &plan)?;
        same_answer(query, &local, &scanned, &scan)?;
        let nodes = plan
            .lines()
            .filter(|line| {
                !line.contains("CooperativeExec") && !line.contains("SchemaCastScanExec")
            })
            .count();
        Ok(Checked {
            outcome: if nodes == 1 {
                Outcome::Pushed
            } else {
                Outcome::Split
            },
            filtered: scan.contains(" WHERE "),
            plan: format!("{plan}{scan}"),
        })
    }
}

struct Checked {
    outcome: Outcome,
    /// Whether the plain scan sent a filter.
    filtered: bool,
    plan: String,
}

/// Compares the rows and the column names and types of two answers to `query`.
fn same_answer(
    query: &str,
    expected: &[RecordBatch],
    actual: &[RecordBatch],
    plan: &str,
) -> Result<(), String> {
    // An `ORDER BY` inside `OVER (...)` does not order the result.
    let ordered = query
        .rsplit(')')
        .next()
        .is_some_and(|tail| tail.contains("ORDER BY"))
        || query.contains(" ORDER BY 1")
        || query.contains(" ORDER BY n DESC")
        || query.contains("t ORDER BY");
    let types = |batches: &[RecordBatch]| -> Option<Vec<String>> {
        Some(
            batches
                .first()?
                .schema()
                .fields()
                .iter()
                .map(|field| {
                    format!(
                        "{}: {} {}",
                        field.name(),
                        field.data_type(),
                        field.is_nullable()
                    )
                })
                .collect(),
        )
    };
    if let (Some(expected), Some(actual)) = (types(expected), types(actual)) {
        if expected != actual {
            return Err(format!("{query}\n  {expected:?} became {actual:?}\n{plan}"));
        }
    }
    let (expected, actual) = (rows(expected, ordered), rows(actual, ordered));
    let longest = expected.len().max(actual.len());
    for row in 0..longest {
        let (e, a) = (expected.get(row), actual.get(row));
        if e != a {
            return Err(format!(
                "{query}\n  {} rows expected, {} seen; row {row}: expected {e:?}, seen {a:?}\n{plan}",
                expected.len(),
                actual.len(),
            ));
        }
    }
    Ok(())
}

/// Fills `zoned` with instants around offset changes of [`ZONES`], plus
/// a few at random, `NULL`, and the same instants without a zone. New sessions get
/// `session_zone`, unless they ask for another one, as the pool's do.
async fn create_rows(pool: &PostgresConnectionPool, seed: u64, session_zone: &str) -> usize {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut instants: Vec<Option<i64>> = vec![None, None];
    for name in ZONES {
        let zone: arrow::array::timezone::Tz = name.parse().expect("zone");
        let changes = datafusion_table_providers::util::zoned_timestamps::offset_changes(zone);
        for pick in 0..if changes.is_empty() { 0 } else { 12 } {
            // Every change of a zone with few, else some at random.
            let change = if changes.len() <= 12 {
                changes[pick % changes.len()]
            } else {
                changes[rng.random_range(0..changes.len())]
            };
            for minutes in [
                -1500, -1440, -90, -60, -30, -1, 0, 30, 59, 60, 90, 180, 1440, 1500,
            ] {
                // Microseconds, so that a row can sit just before a boundary.
                instants.push(Some((change.at + minutes * 60) * 1_000_000));
            }
            instants.push(Some(change.at * 1_000_000 - 1));
        }
    }
    for _ in 0..200 {
        // 1900 to 2099
        instants.push(Some(
            rng.random_range(-2_208_988_800..4_102_444_800) * 1_000_000,
        ));
    }
    for _ in 0..40 {
        // 2100 to 2199, past the end of the zone table `DataFusion` uses: `PostgreSQL` goes on
        // changing the offset of a zone with daylight saving time there.
        instants.push(Some(
            rng.random_range(4_102_444_800..7_258_118_400) * 1_000_000,
        ));
    }
    // The last change of each zone after which its hours no longer start where they did, and
    // the hours on both sides of it.
    for name in ZONES {
        let zone: arrow::array::timezone::Tz = name.parse().expect("zone");
        let changes = datafusion_table_providers::util::zoned_timestamps::offset_changes(zone);
        let moves_the_hours =
            |change: &&datafusion_table_providers::util::zoned_timestamps::OffsetChange| {
                change.before.rem_euclid(3_600) != change.after.rem_euclid(3_600)
                    || (change.at + i64::from(change.after)).rem_euclid(3_600) != 0
            };
        if let Some(change) = changes.iter().rev().find(moves_the_hours) {
            for seconds in [
                -3_600, -1_800, -1, 0, 1, 1_799, 1_800, 3_599, 3_600, 3_601, 5_400, 7_200,
            ] {
                instants.push(Some((change.at + seconds) * 1_000_000));
            }
            instants.push(Some(change.at * 1_000_000 - 1));
        }
    }
    let count = instants.len();
    let conn = pool.connect_direct().await.expect("connect");
    conn.conn
        .batch_execute(&format!(
            "ALTER ROLE CURRENT_USER SET timezone = '{session_zone}';
             DROP TABLE IF EXISTS zoned;
             CREATE TABLE zoned (id bigint PRIMARY KEY, ts timestamptz, nts timestamp, ts2 timestamptz);",
        ))
        .await
        .expect("create");
    let ids: Vec<i64> = (0..).take(count).collect();
    conn.conn
        .execute(
            "INSERT INTO zoned
             SELECT id, t, t AT TIME ZONE 'UTC',
                    t + make_interval(hours => (id % 7)::int - 3)
             FROM (SELECT id, timestamptz 'epoch' + us * interval '1 microsecond' AS t
                   FROM unnest($1::int8[], $2::int8[]) AS i(id, us)) AS s",
            &[&ids, &instants],
        )
        .await
        .expect("insert");
    count
}

/// Every shape the rule allows and the ones closest to them, for one zone and unit.
fn shapes(zone: &str, unit: &str, rng: &mut StdRng) -> Vec<String> {
    // Another instant each time it is evaluated, half of them in the other half of the year.
    let any = "ts + CASE WHEN random() < 0.5 THEN INTERVAL '0 days' ELSE INTERVAL '10000 days' END";
    let z = format!("ts AT TIME ZONE '{zone}'");
    let z2 = format!("ts2 AT TIME ZONE '{zone}'");
    let d = format!("date_trunc('{unit}', {z})");
    let year = rng.random_range(1900..2099);
    let month = rng.random_range(1..=12);
    // `DataFusion` turns a test on the year into a range, and drops every row if the midnight
    // that starts it does not exist in the zone, as in Kolkata in 1906. It is then wrong.
    let offsets: arrow::array::timezone::Tz = zone.parse().expect("zone");
    let begins = |year: i32| {
        offsets
            .with_ymd_and_hms(year, 1, 1, 0, 0, 0)
            .single()
            .is_some()
    };
    let whole_year = (year..)
        .find(|year| begins(*year) && begins(year + 1))
        .expect("a year");
    let local = format!("{year}-{month:02}-01");
    let instant = format!("{local}T04:00:00Z");
    let offsets = ["+09:00", "-05:30", "+14:00", "-11:00"];
    let offset = format!(
        "{local}T04:00:00{}",
        offsets[rng.random_range(0..offsets.len())]
    );
    [
        // projection, with and without a name of its own
        format!("SELECT id, {d} AS d FROM t"),
        format!("SELECT id, {d} FROM t"),
        format!("SELECT id, {z} AS local FROM t"),
        format!("SELECT id, {z} FROM t"),
        // filter
        format!("SELECT id FROM t WHERE {z} >= '{local}'"),
        format!("SELECT id FROM t WHERE {d} >= '{local}'"),
        format!("SELECT id FROM t WHERE {z} < TIMESTAMPTZ '{instant}'"),
        format!("SELECT id FROM t WHERE {z} <> TIMESTAMP '{local} 00:00:00'"),
        format!("SELECT id FROM t WHERE {z} BETWEEN '{local}' AND '{}-01-01'", year + 1),
        format!("SELECT id FROM t WHERE {d} IN ('{local}', '{}-03-01')", year + 2),
        format!("SELECT id FROM t WHERE {z} IS NULL"),
        format!("SELECT id FROM t WHERE {d} IS NOT NULL AND id > 10"),
        format!("SELECT id FROM t WHERE {d} = {}", d.replace("ts ", "ts2 ")),
        format!("SELECT id FROM t WHERE {z} IS DISTINCT FROM {z2}"),
        format!("SELECT id FROM t WHERE NOT ({z} > '{local}' OR id % 3 = 0)"),
        // group
        format!("SELECT {d} AS d, count(*), sum(id), min(ts), max(ts) FROM t GROUP BY 1"),
        format!("SELECT {d} AS d, count(*) AS n FROM t GROUP BY 1 ORDER BY 1"),
        format!("SELECT {d} AS d, count(*) AS n FROM t GROUP BY 1 ORDER BY n DESC, d LIMIT 5"),
        format!("SELECT count(*) AS n, sum(id) FROM t GROUP BY {d} HAVING count(*) > 1"),
        format!("SELECT {d} AS d, count(*) FROM t GROUP BY 1 HAVING {d} >= '{local}'"),
        format!("SELECT {z} AS z, count(*) FROM t GROUP BY 1"),
        // aggregate argument
        format!("SELECT min({z}), max({z}), count({z}) FROM t"),
        format!("SELECT count(DISTINCT {d}) FROM t"),
        format!("SELECT id % 3 AS k, max({d}) AS m FROM t GROUP BY 1"),
        format!("SELECT count(*) FILTER (WHERE {z} >= '{local}') FROM t"),
        // order and limit
        format!("SELECT id FROM t ORDER BY {z} DESC NULLS LAST, id LIMIT 7"),
        format!("SELECT id, {z} AS z FROM t ORDER BY z, id LIMIT 7 OFFSET 3"),
        // distinct and set operations
        format!("SELECT DISTINCT {d} FROM t"),
        format!("SELECT {d} AS d FROM t UNION ALL SELECT {} FROM t", d.replace("ts ", "ts2 ")),
        format!("SELECT {d} AS d FROM t UNION SELECT {z2} FROM t"),
        format!("SELECT {d} AS d FROM t UNION ALL SELECT ts FROM t"),
        // join key
        format!("SELECT count(*), sum(a.id) FROM t a JOIN t b ON a.ts AT TIME ZONE '{zone}' = b.ts2 AT TIME ZONE '{zone}'"),
        format!("SELECT count(*), sum(a.id) FROM t a JOIN t b ON a.ts AT TIME ZONE '{zone}' = b.ts2 AND a.id < b.id"),
        // calendar fields and dates
        format!("SELECT id, extract(hour FROM {z}), extract(dow FROM {z}), extract(week FROM {z}), extract(isoyear FROM {z}), extract(isodow FROM {z}) FROM t"),
        format!("SELECT extract(year FROM {z}) AS y, extract(quarter FROM {z}) AS q, extract(doy FROM {z}) AS doy, count(*) FROM t GROUP BY 1, 2, 3"),
        format!("SELECT id FROM t WHERE extract(hour FROM {z}) BETWEEN 9 AND 16"),
        format!("SELECT id FROM t WHERE extract(year FROM {z}) = {whole_year}"),
        format!("SELECT CAST({z} AS DATE) AS d, count(*) FROM t GROUP BY 1"),
        format!("SELECT id FROM t WHERE CAST({z} AS DATE) = DATE '{local}'"),
        // nested
        format!("SELECT date_trunc('month', {d}) AS m, count(*) FROM t GROUP BY 1"),
        format!("SELECT extract(dow FROM {d}) AS m, count(*) FROM t GROUP BY 1"),
        format!("SELECT d, n FROM (SELECT {d} AS d, count(*) AS n FROM t GROUP BY 1) s WHERE d >= '{local}' ORDER BY d"),
        format!("WITH s AS (SELECT id, {z} AS z FROM t) SELECT date_trunc('{unit}', z) AS d, count(*) FROM s WHERE z < '{local}' GROUP BY 1"),
        format!("SELECT id, row_number() OVER (PARTITION BY {d} ORDER BY id) AS n FROM t"),
        format!("SELECT id, rank() OVER (ORDER BY {z}) AS n FROM t"),
        format!("SELECT id FROM t WHERE ts IN (SELECT {z} FROM t WHERE id < 50)"),
        format!("SELECT id, CASE WHEN id % 2 = 0 THEN {z} ELSE {z2} END AS s FROM t"),
        format!("SELECT CASE WHEN id % 5 = 0 THEN {d} END AS s, count(*) FROM t GROUP BY 1"),
        format!("SELECT id FROM t WHERE CASE WHEN id % 2 = 0 THEN {z} ELSE ts2 END < TIMESTAMP '{local} 00:00:00'"),
        format!("SELECT id FROM t WHERE CASE WHEN id % 2 = 0 THEN ts ELSE {z} END < TIMESTAMP '{local} 00:00:00'"),
        format!("SELECT id FROM t WHERE {z} BETWEEN TIMESTAMP '{local} 00:00:00' AND TIMESTAMPTZ '2098-01-01T00:00:00Z'"),
        format!("SELECT id FROM t WHERE {z} IN (TIMESTAMP '{local} 00:00:00', ts2)"),
        format!("SELECT id FROM t WHERE ts2 IN (TIMESTAMP '{local} 00:00:00', {z})"),
        format!("SELECT id FROM t WHERE ts2 BETWEEN TIMESTAMP '{local} 00:00:00' AND {z}"),
        format!("SELECT id FROM t WHERE ts2 BETWEEN {z} AND '2098-01-01'"),
        format!("SELECT count(*) FROM (SELECT {z} AS x FROM t INTERSECT SELECT ts2 AS y FROM t) q"),
        format!("SELECT count(*) FROM (SELECT {d} AS x FROM t EXCEPT SELECT ts AS x FROM t) q"),
        format!("SELECT count(*), sum(a.id), count(b.id) FROM t a LEFT JOIN t b ON a.ts AT TIME ZONE '{zone}' = date_trunc('{unit}', b.ts AT TIME ZONE '{zone}')"),
        format!("SELECT sum(CASE WHEN {d} = '{local}' THEN id END) AS a, count(CASE WHEN {z} >= '{local}' THEN 1 END) FROM t"),
        format!("SELECT {z} >= '{local}' AS later, count(*) FROM t GROUP BY 1"),
        // a local time out of values in two zones
        format!("SELECT id, date_trunc('{unit}', CASE WHEN id % 2 = 0 THEN {z} ELSE ts2 AT TIME ZONE 'America/New_York' END) AS d FROM t"),
        format!("SELECT id, extract(hour FROM CASE WHEN id % 2 = 0 THEN ts2 ELSE {z} END) AS h FROM t"),
        format!("SELECT id, CASE WHEN id % 2 = 0 THEN {z} ELSE ts2 AT TIME ZONE 'America/New_York' END AS c FROM t"),
        // finer units, which no longer depend on the one under test
        format!("SELECT id, date_trunc('hour', {z}) AS h FROM t"),
        format!("SELECT date_trunc('hour', {z}) AS h, count(*) FROM t GROUP BY 1 ORDER BY 1 DESC"),
        format!("SELECT id, date_trunc('minute', {z}) AS m, date_trunc('second', {z}) AS s FROM t"),
        format!("SELECT id FROM t WHERE date_trunc('hour', {z}) < '{local}'"),
        // back to UTC
        format!("SELECT id, {z} AT TIME ZONE 'UTC' AS u FROM t"),
        format!("SELECT id FROM t WHERE {d} AT TIME ZONE 'UTC' >= TIMESTAMPTZ '{instant}'"),
        format!("SELECT id FROM t WHERE {z} > now() - INTERVAL '2 days'"),
        // compared by their UTC clock time, which stays local
        format!("SELECT id FROM t WHERE {d} = DATE '{local}'"),
        format!("SELECT id FROM t WHERE CAST({z} AS TIMESTAMP) >= TIMESTAMP '{local} 00:00:00'"),
        // a constant in the zone
        format!("SELECT id FROM t WHERE ts >= TIMESTAMP '{local} 00:00:00' AT TIME ZONE '{zone}'"),
        format!("SELECT id FROM t WHERE {d} < TIMESTAMP '{local} 00:00:00' AT TIME ZONE '{zone}'"),
        format!("SELECT id FROM t WHERE ts BETWEEN TIMESTAMP '{local} 00:00:00' AT TIME ZONE '{zone}' AND TIMESTAMP '2098-06-01 00:00:00' AT TIME ZONE '{zone}'"),
        format!("SELECT id FROM t WHERE ts < TIMESTAMPTZ '{instant}' AT TIME ZONE '{zone}'"),
        format!("SELECT id, TIMESTAMP '{local} 12:00:00' AT TIME ZONE '{zone}' AS c FROM t WHERE id < 5"),
        format!("SELECT id FROM t WHERE nts < TIMESTAMP '{local} 00:00:00' AT TIME ZONE '{zone}'"),
        // a constant with an offset, which `PostgreSQL` ignores in a `timestamp` and a `date`
        format!("SELECT * FROM t WHERE ts >= TIMESTAMPTZ '{offset}'"),
        format!("SELECT count(*) AS n, min(id) FROM t WHERE ts < TIMESTAMPTZ '{offset}' - INTERVAL '1 day'"),
        format!("SELECT id FROM t WHERE ts BETWEEN TIMESTAMPTZ '{offset}' AND TIMESTAMPTZ '2098-01-01T00:00:00-03:30'"),
        format!("SELECT id FROM t WHERE ts IN (TIMESTAMPTZ '{offset}', ts2)"),
        format!("SELECT id FROM t WHERE ts < '{offset}' AND nts < '2098-01-01T00:00:00-03:30'"),
        format!("SELECT id FROM t WHERE nts NOT BETWEEN '{offset}' AND '2098-01-01T00:00:00-03:30'"),
        format!("SELECT id FROM t WHERE nts > TIMESTAMP '{offset}' OR nts IN ('{offset}')"),
        format!("SELECT id FROM t WHERE CAST(nts AS DATE) < '{offset}' OR CAST(ts AS DATE) = DATE '{offset}'"),
        format!("SELECT id FROM t WHERE {z} >= '{offset}'"),
        format!("SELECT id FROM t WHERE {d} < TIMESTAMPTZ '{offset}'"),
        format!("SELECT {d} AS d, sum(CASE WHEN ts < TIMESTAMPTZ '{offset}' THEN id END) AS s FROM t GROUP BY 1"),
        format!("SELECT id, TIMESTAMPTZ '{offset}' AS c, nullif(nts, '{offset}') AS n FROM t"),
        format!("SELECT id % 50 AS k, max(ts) AS m FROM t GROUP BY 1 HAVING max(ts) > TIMESTAMPTZ '{offset}'"),
        // not on the list
        format!("SELECT id, nts AT TIME ZONE '{zone}' AS s FROM t"),
        format!("SELECT id, TRY_CAST({z} AS VARCHAR) AS s FROM t"),
        format!("SELECT id, CASE {z} WHEN {z2} THEN 1 ELSE 0 END AS s FROM t"),
        format!("SELECT id, extract(epoch FROM {z}) AS e FROM t"),
        format!("SELECT id, {z} + INTERVAL '1 day' AS n FROM t"),
        format!("SELECT id, CAST({z} AS VARCHAR) AS s FROM t"),
        format!("SELECT id, coalesce({z}, {z2}) AS s FROM t"),
        format!("SELECT id FROM t WHERE nts AT TIME ZONE '{zone}' >= TIMESTAMPTZ '{instant}'"),
        format!("SELECT id FROM t WHERE {z} >= nts"),
        format!("SELECT id FROM t WHERE ts AT TIME ZONE '{zone}' >= ts2 AT TIME ZONE 'America/New_York'"),
        // no row, whatever the instants: New York never skips or repeats a midnight
        format!("SELECT id FROM t WHERE extract(hour FROM date_trunc('{unit}', ({any}) AT TIME ZONE 'America/New_York')) <> 0"),
        format!("SELECT count(*) AS n FROM (SELECT date_trunc('{unit}', x AT TIME ZONE 'America/New_York') AS d FROM (SELECT {any} AS x FROM t) s) r WHERE extract(hour FROM d) <> 0"),
        format!("SELECT id FROM t GROUP BY id HAVING extract(hour FROM date_trunc('{unit}', max({any}) AT TIME ZONE 'America/New_York')) <> 0"),
        format!("SELECT count(*) AS n FROM (SELECT date_trunc('{unit}', first_value({any}) OVER (PARTITION BY id ORDER BY id) AT TIME ZONE 'America/New_York') AS d FROM t) r WHERE extract(hour FROM d) <> 0"),
        format!("SELECT id, extract(hour FROM date_trunc('{unit}', first_value({any}) OVER (PARTITION BY id ORDER BY id) AT TIME ZONE 'America/New_York')) AS h FROM t"),
        // the same without a volatile value
        format!("SELECT id % 50 AS k, {d} AS d FROM (SELECT id, max(ts) AS ts FROM t GROUP BY id) s"),
        format!("SELECT id % 50 AS k, date_trunc('{unit}', max(ts) AT TIME ZONE '{zone}') AS d FROM t GROUP BY 1"),
        format!("SELECT id, date_trunc('{unit}', min(ts) OVER (PARTITION BY id % 50) AT TIME ZONE '{zone}') AS d FROM t"),
        // an hour of each row, by itself and as the key of a rollup, and no row at all
        format!("SELECT date_trunc('hour', {z}) AS h, min(ts), max(ts), count(*) FROM t GROUP BY 1"),
        format!("SELECT id FROM t WHERE date_trunc('hour', {z}) = date_trunc('hour', {z2})"),
        format!("SELECT date_trunc('hour', {z}) AS h, count(*) AS n FROM t WHERE ts >= TIMESTAMPTZ '2250-01-01T00:00:00Z' AND ts < TIMESTAMPTZ '2251-01-01T00:00:00Z' GROUP BY 1"),
    ]
    .into()
}

/// `ZONED_TIMESTAMPS_PG_PORT` uses a server that runs already, `ZONED_TIMESTAMPS_SEEDS=1,2,3`
/// other rows and dates, and `ZONED_TIMESTAMPS_ALL=1` every shape in every unit for each seed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zoned_timestamps_match_datafusion() {
    let port = crate::get_random_port();
    let existing = std::env::var("ZONED_TIMESTAMPS_PG_PORT")
        .ok()
        .and_then(|p| p.parse().ok());
    let (port, container) = match existing {
        Some(port) => (port, None),
        None => (
            port,
            Some(
                common::start_postgres_docker_container("postgres:18", port, None)
                    .await
                    .expect("container"),
            ),
        ),
    };
    let list = |name: &str| -> Option<Vec<u64>> {
        let values = std::env::var(name).ok()?;
        Some(
            values
                .split(',')
                .map(|s| s.parse().expect("seed"))
                .collect(),
        )
    };
    let all = std::env::var("ZONED_TIMESTAMPS_ALL").is_ok();
    let seeds = list("ZONED_TIMESTAMPS_SEEDS").unwrap_or_else(|| vec![17_422, 17_423, 17_424]);

    // The zone table `DataFusion` uses ends in 2099, and `PostgreSQL` goes on with daylight
    // saving time: noon UTC on 2150-07-01 is 07:00 in New York for one and 08:00 for the other.
    // So a row after 2099 differs wherever `PostgreSQL` is left to convert it.
    let new_york: arrow::array::timezone::Tz = "America/New_York".parse().expect("zone");
    let noon = chrono::DateTime::from_timestamp(5_695_963_200, 0).expect("time");
    assert_eq!(
        noon.with_timezone(&new_york).to_rfc3339(),
        "2150-07-01T07:00:00-05:00"
    );
    let own = "SELECT (TIMESTAMPTZ '2150-07-01 12:00:00+00' AT TIME ZONE 'America/New_York')::text";
    let own: String = pool(port)
        .await
        .connect_direct()
        .await
        .expect("connect")
        .conn
        .query_one(own, &[])
        .await
        .expect(own)
        .get(0);
    assert_eq!(own, "2150-07-01 08:00:00");

    // By `AtTimeZone`.
    let mut outcomes: [BTreeMap<Outcome, usize>; 2] = Default::default();
    let mut by_shape: BTreeMap<(usize, usize), BTreeMap<Outcome, usize>> = BTreeMap::new();
    let mut filters = [0, 0];
    let mut failures = vec![];
    let mut examples = BTreeMap::new();
    for (run, seed) in seeds.iter().enumerate() {
        let writer = pool(port).await;
        let session_zone = ["Asia/Seoul", "UTC"][run % 2];
        let count = create_rows(&writer, *seed, session_zone).await;
        println!("seed {seed}, {count} rows, sessions in {session_zone}");
        let local_times = Tables::new(pool(port).await, "zoned", AtTimeZone::LocalTime).await;
        let casts = Tables::new(pool(port).await, "zoned", AtTimeZone::Cast).await;
        let mut rng = StdRng::seed_from_u64(*seed);
        for (zone_at, zone) in ZONES.into_iter().enumerate() {
            let mut units = vec!["day", "week", "month", "quarter", "year"];
            if !all {
                units = vec![units[rng.random_range(0..units.len())]];
            }
            for unit in units {
                for (shape, query) in shapes(zone, unit, &mut rng).into_iter().enumerate() {
                    // Between them, the seeds run every shape in every zone.
                    if !all && (shape + zone_at) % seeds.len() != run {
                        continue;
                    }
                    for (at_time_zone, tables) in [
                        (AtTimeZone::LocalTime, &local_times),
                        (AtTimeZone::Cast, &casts),
                    ] {
                        match tables.check(&query).await {
                            Ok(Checked {
                                outcome,
                                filtered,
                                plan,
                            }) => {
                                let form = at_time_zone as usize;
                                filters[form] += usize::from(filtered);
                                *outcomes[form].entry(outcome).or_default() += 1;
                                *by_shape
                                    .entry((shape, form))
                                    .or_default()
                                    .entry(outcome)
                                    .or_default() += 1;
                                if zone == "Asia/Seoul" {
                                    examples.insert((shape, form), (query.clone(), outcome, plan));
                                }
                            }
                            Err(failure) => failures
                                .push(format!("with seed {seed} and {at_time_zone:?}: {failure}")),
                        }
                    }
                }
            }
        }
    }
    for (shape, (query, outcome, plan)) in &examples {
        println!(
            "{shape:?} {outcome:?} {:?}\n  {query}\n{plan}",
            by_shape[shape]
        );
    }
    println!(
        "{outcomes:?}, {filters:?} scans with a filter, {} failures",
        failures.len()
    );
    for failure in failures.iter().take(25) {
        println!("FAILED {failure}");
    }
    assert!(failures.is_empty(), "{} queries differ", failures.len());
    for (outcomes, filters) in outcomes.iter().zip(filters) {
        assert!(outcomes[&Outcome::Pushed] > 0 && outcomes[&Outcome::Split] > 0 && filters > 0);
    }
    if let Some(container) = container {
        container.remove().await.expect("remove container");
    }
}

/// `CockroachDB` has no `make_interval` and no `timezone(interval, …)`, so a query sent whole
/// would fail there.
#[tokio::test]
async fn an_engine_that_is_not_postgres_keeps_zoned_timestamps_local() {
    let port = crate::get_random_port();
    let container = ContainerRunnerBuilder::new(format!("zoned-timestamps-cockroach-{port}"))
        .image("cockroachdb/cockroach:latest-v25.2".to_string())
        .add_port_binding(26257, port.try_into().expect("a TCP port"))
        .add_cmd_arg("start-single-node")
        .add_cmd_arg("--insecure")
        .healthcheck(HealthConfig {
            test: Some(vec![
                "CMD-SHELL".to_string(),
                "curl -sf 'http://localhost:8080/health?ready=1'".to_string(),
            ]),
            interval: Some(500_000_000),
            timeout: Some(2_000_000_000),
            retries: Some(120),
            start_period: None,
            start_interval: None,
        })
        .build()
        .expect("a container definition")
        .run()
        .await
        .expect("container");

    let mut params = common::get_pg_params(port);
    params.remove("pg_pass");
    params.insert("pg_user".to_string(), "root".to_string());
    params.insert("pg_db".to_string(), "defaultdb".to_string());
    let pool = PostgresConnectionPool::new(to_secret_map(params))
        .await
        .expect("pool");
    pool.connect_direct()
        .await
        .expect("connect")
        .conn
        .batch_execute(
            // 00:00 and 23:59 of one day in Seoul, then the next.
            "CREATE TABLE zoned (id bigint PRIMARY KEY, ts timestamptz);
             INSERT INTO zoned VALUES
             (1, '2026-12-12 15:00:00+00'), (2, '2026-12-13 14:59:00+00'),
             (3, '2026-12-13 15:00:00+00'), (4, NULL);",
        )
        .await
        .expect("create");
    let query = "SELECT date_trunc('day', ts AT TIME ZONE 'Asia/Seoul') AS d, count(*) AS n \
                 FROM t GROUP BY 1 ORDER BY 1";
    let provider = PostgresTableFactory::new(Arc::new(pool))
        .table_provider("zoned".into())
        .await
        .expect("table provider");
    // The start of the day as a local time, and as an instant in the zone.
    for (at_time_zone, offset) in [(AtTimeZone::LocalTime, ""), (AtTimeZone::Cast, "+09:00")] {
        let tables = Tables::of(Arc::clone(&provider), at_time_zone).await;
        let (batches, plan) = Tables::run(&tables.federated, query).await.expect(query);
        assert_eq!(
            rows(&batches, true),
            [
                format!("2026-12-13T00:00:00{offset} | 2"),
                format!("2026-12-14T00:00:00{offset} | 1"),
                "NULL | 1".to_string(),
            ],
            "{plan}"
        );
        let checked = tables.check(query).await.expect(query);
        assert_eq!(checked.outcome, Outcome::Split, "{plan}");
        // What names no zone is still sent.
        let sent = "SELECT id FROM t WHERE ts < TIMESTAMPTZ '2026-12-13T00:00:00Z'";
        let checked = tables.check(sent).await.expect(sent);
        assert_eq!(checked.outcome, Outcome::Pushed, "{}", checked.plan);
    }
    container.remove().await.expect("remove container");
}

/// Text with an offset, a cast that loses digits, and a column declared in a zone. Each row is
/// chosen so that a constant read without its offset gives another answer.
#[tokio::test]
async fn text_with_an_offset_matches_datafusion() {
    let port = crate::get_random_port();
    let container = common::start_postgres_docker_container("postgres:18", port, None)
        .await
        .expect("container");
    for session_zone in ["Asia/Seoul", "UTC"] {
        let writer = pool(port).await;
        writer
            .connect_direct()
            .await
            .expect("connect")
            .conn
            .batch_execute(&format!(
                "ALTER ROLE postgres SET timezone = '{session_zone}';
                 DROP TABLE IF EXISTS offsets;
                 CREATE TABLE offsets (id bigint, ts timestamptz, nts timestamp, txt text);
                 INSERT INTO offsets VALUES
                 (1, '2026-12-04 15:00:00.5+00', '2026-12-04 15:00', '2026-12-05T00:00:00+09:00'),
                 (2, '2026-12-04 15:00:00.7+00', '2026-12-05 01:00', '2026-12-05 00:00:00'),
                 (3, '2026-12-05 01:00:00+00', '2026-12-06 00:00', '2026-12-05'),
                 (4, '1969-12-31 23:59:59.5+00', '1969-12-31 23:59:59.5', '1969-12-31T19:00:00-05:00'),
                 (5, NULL, NULL, NULL);"
            ))
            .await
            .expect("create");
        let tables = Tables::new(pool(port).await, "offsets", AtTimeZone::LocalTime).await;
        let (pushed, split, invalid) = (Outcome::Pushed, Outcome::Split, Outcome::Invalid);
        for (query, outcome) in [
            ("SELECT id FROM t WHERE ts < TIMESTAMPTZ '2026-12-05T00:00:00.6+09:00'", pushed),
            // `PostgreSQL` reads this text, which `DataFusion` does not, and would ignore the
            // offset or the zone in it: rows 1 and 2 are on the other side of each bound then.
            ("SELECT id FROM t WHERE ts < TIMESTAMPTZ '2026-12-05 12:00:00 AM +09:00'", invalid),
            (
                "SELECT id FROM t \
                 WHERE ts < CAST('2026-12-04 08:00:00 PST' AS TIMESTAMP WITH TIME ZONE)",
                invalid,
            ),
            ("SELECT id FROM t WHERE nts < TIMESTAMP 'Dec 5 2026 00:00:00 +09:00'", invalid),
            ("SELECT id FROM t WHERE CAST(ts AS DATE) = DATE 'Dec 5 2026'", invalid),
            ("SELECT id FROM t WHERE nts = '2026-12-05T00:00:00+09:00'", pushed),
            ("SELECT id FROM t WHERE nts = '2026-12-05T10:00:00+09:00'", pushed),
            ("SELECT id, CAST(txt AS TIMESTAMP) AS x, CAST(txt AS DATE) AS y FROM t", pushed),
            ("SELECT id FROM t WHERE nts >= CAST(txt AS TIMESTAMP)", pushed),
            (
                "SELECT date_trunc('day', ts AT TIME ZONE 'Asia/Seoul') AS d, count(*) FROM t \
                 WHERE nts >= CAST(txt AS TIMESTAMP) GROUP BY 1",
                pushed,
            ),
            (
                "SELECT id FROM t \
                 WHERE nts = CAST(CAST('2026-12-05T00:00:00+09:00' AS VARCHAR) AS TIMESTAMP)",
                pushed,
            ),
            ("SELECT id FROM t WHERE '2026-12-05T01:00:00+09:00' IN (SELECT nts FROM t)", split),
            ("SELECT id FROM t WHERE '2026-12-05T00:00:00+09:00' = ANY (SELECT nts FROM t)", split),
            (
                "SELECT id, lag(nts, 1, '2026-12-05T00:00:00+09:00') OVER (ORDER BY id) AS p FROM t",
                split,
            ),
            (
                "SELECT id FROM t WHERE CAST(ts AS DATE) BETWEEN '2026-12-05T12:00:00+09:00' AND nts",
                split,
            ),
            (
                "SELECT id FROM t WHERE CAST(ts AS DATE) BETWEEN '2026-12-05T12:00:00+09:00' AND ts",
                split,
            ),
            ("SELECT nts FROM t UNION ALL SELECT '2026-12-05T00:00:00+09:00' FROM t", pushed),
            (
                "SELECT id FROM t WHERE CAST(ts AS TIMESTAMP(0)) = TIMESTAMP '2026-12-04 15:00:00'",
                split,
            ),
            (
                "SELECT CAST(ts AS TIMESTAMP(0) WITH TIME ZONE) AS s, count(*) FROM t GROUP BY 1",
                split,
            ),
            (
                "SELECT arrow_cast(ts, 'Timestamp(Second, Some(\"Asia/Seoul\"))') AS s, count(*) \
                 FROM t GROUP BY 1",
                split,
            ),
        ] {
            let checked = match tables.check(query).await {
                Ok(checked) => checked,
                Err(failure) => panic!("sessions in {session_zone}: {failure}"),
            };
            assert_eq!(checked.outcome, outcome, "{query}\n{}", checked.plan);
        }

        // It fails as it does on the copy in memory, with the text that was not read.
        let unread = "SELECT id FROM t WHERE ts < TIMESTAMPTZ '2026-12-05 12:00:00 AM +09:00'";
        let local = Tables::run(&tables.local, unread).await.expect_err(unread);
        let federated = Tables::run(&tables.federated, unread)
            .await
            .expect_err(unread);
        assert_eq!(federated, local, "{unread}");
        assert!(local.contains("AM +09:00"), "{local}");
        println!("{unread}\n  fails with: {}", federated.replace('\n', " "));

        // `PostgreSQL` alone reads these too. The ones with a type hold no offset to ignore, and
        // text without a type is read as the type of the column beside it: with its offset for
        // a `timestamptz`, and without it for a `timestamp`. They are sent as written, so
        // `PostgreSQL`'s own answer is the reference: the copy in memory fails on each.
        let every = ["1", "2", "3", "4"];
        for (condition, ids) in [
            ("ts < TIMESTAMPTZ 'infinity'", &every[..]),
            ("nts > TIMESTAMP '-infinity'", &every[..]),
            ("CAST(ts AS DATE) < DATE 'infinity'", &every[..]),
            ("ts < 'infinity'", &every[..]),
            // 2026-12-04 15:00:00 UTC, which rows 1 and 2 are a part of a second after. Read
            // without the offset it is nine hours later, and after them.
            ("ts < '2026-12-05 12:00:00 AM +09:00'", &["4"][..]),
            // 2026-12-04 16:00:00 UTC. Read without the zone it is before rows 1 and 2.
            ("ts < '2026-12-04 08:00:00 PST'", &["1", "2", "4"][..]),
            // 2026-12-05 00:00:00 for a `timestamp`, which is after row 1. With the offset it
            // would be the time of row 1.
            ("nts < '2026-12-05 12:00:00 AM +09:00'", &["1", "4"][..]),
        ] {
            let query = format!("SELECT id FROM t WHERE {condition} ORDER BY id");
            let (actual, plan) = Tables::run(&tables.federated, &query)
                .await
                .unwrap_or_else(|e| panic!("{query}: {e}"));
            let own = format!("SELECT id FROM offsets WHERE {condition} ORDER BY id");
            let expected: Vec<String> = writer
                .connect_direct()
                .await
                .expect("connect")
                .conn
                .query(&own, &[])
                .await
                .expect(&own)
                .iter()
                .map(|row| row.get::<_, i64>(0).to_string())
                .collect();
            assert_eq!(expected, ids, "{own}");
            assert_eq!(rows(&actual, true), expected, "{query}\n{plan}");
            assert!(
                plan.contains(" WHERE ") && !plan.contains("FilterExec"),
                "{plan}"
            );
            // A plain scan is sent the filter only after `DataFusion` has read the text, so it
            // fails there with the error of the copy in memory.
            let local = Tables::run(&tables.local, &query).await.expect_err(&query);
            let scanned = Tables::run(&tables.scanned, &query)
                .await
                .expect_err(&query);
            assert_eq!(scanned, local, "{query}");
        }

        let fields = ["id", "ts"].map(|name| {
            let data_type = match name {
                "id" => DataType::Int64,
                _ => DataType::Timestamp(TimeUnit::Nanosecond, Some("+09:00".into())),
            };
            Field::new(name, data_type, true)
        });
        let declared = PostgresTableFactory::new(Arc::new(pool(port).await))
            .table_provider_with_schema("offsets".into(), Arc::new(Schema::new(fields.to_vec())))
            .expect("table provider");
        let tables = Tables::of(declared, AtTimeZone::LocalTime).await;
        for query in [
            "SELECT count(*) AS n FROM t",
            "SELECT id, ts FROM t WHERE ts >= '2026-12-05 00:00:00.6' ORDER BY ts",
            "SELECT date_trunc('day', ts) AS d, max(ts) FROM t GROUP BY 1",
        ] {
            // A plain scan gives such a column the type it has in the server.
            let (expected, _) = Tables::run(&tables.local, query).await.expect(query);
            let (actual, plan) = Tables::run(&tables.federated, query).await.expect(query);
            same_answer(query, &expected, &actual, &plan).expect(query);
            assert!(
                plan.contains("base_sql") && !plan.contains("Aggregate"),
                "{plan}"
            );
        }
    }
    container.remove().await.expect("remove container");
}

/// The ids that `sql` gives in a transaction in `zone`, as a session of `PostgreSQL`'s own
/// on a server in that zone has it. The pool's sessions are in UTC.
async fn ids_in_postgres(pool: &PostgresConnectionPool, zone: &str, sql: &str) -> Vec<i64> {
    let conn = pool.connect_direct().await.expect("connect");
    let begin = format!("BEGIN; SET LOCAL timezone TO '{zone}'");
    conn.conn.batch_execute(&begin).await.expect("begin");
    let in_zone = conn
        .conn
        .query_one("SHOW timezone", &[])
        .await
        .expect("zone");
    assert_eq!(in_zone.get::<_, String>(0), zone);
    let rows = conn.conn.query(sql, &[]).await.expect(sql);
    conn.conn.batch_execute("COMMIT").await.expect("commit");
    rows.iter().map(|row| row.get(0)).collect()
}

/// The count that an `UPDATE` or a `DELETE` returns, or the error it fails with.
async fn changed_rows(ctx: &SessionContext, statement: &str) -> Result<u64, String> {
    let batches = ctx
        .sql(statement)
        .await
        .map_err(|e| e.to_string())?
        .collect()
        .await
        .map_err(|e| e.to_string())?;
    Ok(batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .expect("a count")
        .value(0))
}

/// An `UPDATE` or a `DELETE` runs on the server alone, so its filter has to name there the rows
/// it names in `DataFusion`. `PostgreSQL`'s own answer to the same condition, written for it by
/// hand, is the reference, read in a session in the server's own zone.
///
/// The rows are the half hours of three days around 2026-03-08 and around 2026-11-01 in UTC,
/// when the clocks of New York go forward and back. Seoul is nine hours ahead all year.
#[tokio::test]
async fn an_update_or_delete_in_a_named_zone_changes_the_rows_postgres_names() {
    const ROWS: &str = "
        DROP TABLE IF EXISTS dml_zone;
        CREATE TABLE dml_zone (id bigint PRIMARY KEY, ts timestamptz, mark integer, wall timestamp);
        INSERT INTO dml_zone
        SELECT row_number() OVER (ORDER BY t), t, 0, NULL
        FROM (SELECT first + make_interval(mins => 30 * n) AS t
              FROM unnest(ARRAY[TIMESTAMPTZ '2026-03-07 00:00:00+00',
                                TIMESTAMPTZ '2026-10-31 00:00:00+00']) AS first,
                   generate_series(0, 143) AS n) AS s;
        INSERT INTO dml_zone VALUES
        (0, NULL, 0, NULL), (1000, '2026-03-07 00:30:00.000001+00', 0, NULL);";
    let seoul = "ts AT TIME ZONE 'Asia/Seoul'";
    let new_york = "ts AT TIME ZONE 'America/New_York'";
    // The filter, the same condition for `PostgreSQL` where it is written another way, and the
    // number of rows it names, counted by hand.
    let cases: Vec<(String, Option<String>, usize)> = vec![
        // 00:00 and 00:30 of six days.
        (format!("extract(hour FROM {seoul}) = 0"), None, 12),
        (
            format!("date_trunc('hour', {seoul}) = TIMESTAMP '2026-03-08 09:00:00'"),
            None,
            2,
        ),
        (
            format!("date_trunc('day', {seoul}) = TIMESTAMP '2026-03-08 00:00:00'"),
            None,
            48,
        ),
        // A day of 23 hours, and one of 25.
        (
            format!("date_trunc('day', {new_york}) = TIMESTAMP '2026-03-08 00:00:00'"),
            None,
            46,
        ),
        (
            format!("date_trunc('day', {new_york}) = TIMESTAMP '2026-11-01 00:00:00'"),
            None,
            50,
        ),
        // The hour after the one that the clocks skip.
        (
            format!("date_trunc('hour', {new_york}) = TIMESTAMP '2026-03-08 03:00:00'"),
            None,
            2,
        ),
        // 01:00 and 01:30 of six days, twice on the day the clocks go back.
        (format!("extract(hour FROM {new_york}) = 1"), None, 14),
        (
            format!("CAST({new_york} AS DATE) = DATE '2026-11-01'"),
            None,
            50,
        ),
        (
            format!("id <= 144 AND extract(hour FROM {seoul}) = 0"),
            None,
            6,
        ),
        (
            format!("id = 5 OR date_trunc('day', {seoul}) = TIMESTAMP '2026-11-01 00:00:00'"),
            None,
            49,
        ),
        // Not the row without a time.
        (format!("NOT (extract(hour FROM {seoul}) < 23)"), None, 12),
        // `PostgreSQL` reads the sign of such a zone the other way round.
        (
            "date_trunc('day', ts AT TIME ZONE '+09:00') = TIMESTAMP '2026-03-08 00:00:00'".into(),
            Some(
                "date_trunc('day', ts AT TIME ZONE INTERVAL '09:00') \
                 = TIMESTAMP '2026-03-08 00:00:00'"
                    .into(),
            ),
            48,
        ),
        // Instants need no zone: the day in Seoul by its offset.
        (
            "ts >= TIMESTAMPTZ '2026-03-08T00:00:00+09:00' \
             AND ts < TIMESTAMPTZ '2026-03-09T00:00:00+09:00'"
                .into(),
            None,
            48,
        ),
        // No zone, and a bound between two microseconds, which `PostgreSQL` cannot hold. Row
        // 1000 is one microsecond after row 2.
        (
            "ts <= TIMESTAMPTZ '2026-03-07T00:30:00.0000007Z'".into(),
            Some("ts <= TIMESTAMPTZ '2026-03-07 00:30:00+00'".into()),
            2,
        ),
    ];
    // What has no exact form for the server, and what the error says.
    let zone = "it converts a timestamp to the time zone 'Asia/Seoul' in a way the statement \
                cannot carry exactly";
    let refused = [
        (
            format!("DELETE FROM t WHERE to_char({seoul}, '%H') = '00'"),
            zone,
        ),
        (
            format!("UPDATE t SET mark = 1 WHERE to_char({seoul}, '%H') = '00'"),
            zone,
        ),
        // Rounded to the microsecond, the bound would take row 1000 as well.
        (
            format!(
                "DELETE FROM t WHERE extract(hour FROM {seoul}) = 0 \
                 OR ts <= TIMESTAMPTZ '2026-03-07T00:30:00.0000007Z'"
            ),
            "it holds a time with a part of a microsecond, which PostgreSQL rounds",
        ),
        (format!("UPDATE t SET wall = {seoul} WHERE id = 1"), zone),
    ];

    // Text that `PostgreSQL` alone reads as a time. `DataFusion` fails the statement before
    // it is written, and names the text.
    let unread = [
        (
            "DELETE FROM t WHERE ts < '2026-03-08 12:00:00 AM +09:00'",
            "AM +09:00",
        ),
        (
            "UPDATE t SET mark = 1 WHERE ts < TIMESTAMPTZ '2026-03-08 08:00:00 PST'",
            "PST",
        ),
        (
            "DELETE FROM t WHERE ts < TIMESTAMPTZ 'infinity'",
            "infinity",
        ),
        ("UPDATE t SET mark = 1 WHERE ts < 'infinity'", "infinity"),
    ];

    let port = crate::get_random_port();
    let container = common::start_postgres_docker_container("postgres:18", port, None)
        .await
        .expect("container");
    for session_zone in ["Asia/Seoul", "UTC"] {
        let direct = pool(port).await;
        direct
            .connect_direct()
            .await
            .expect("connect")
            .conn
            .batch_execute(&format!(
                "ALTER ROLE postgres SET timezone = '{session_zone}'; {ROWS}"
            ))
            .await
            .expect("create");
        let direct = pool(port).await;
        // What a session gets that asks for no zone. The pool's own ask for UTC.
        let default = "SELECT unnest(rolconfig) FROM pg_roles WHERE rolname = current_user";
        let default: String = direct
            .connect_direct()
            .await
            .expect("connect")
            .conn
            .query_one(default, &[])
            .await
            .expect("the zone of the role")
            .get(0);
        assert_eq!(default, format!("TimeZone={session_zone}"));
        let writer = PostgresTableFactory::new(Arc::new(pool(port).await))
            .read_write_table_provider("dml_zone".into())
            .await
            .expect("writer");
        let ctx = SessionContext::new();
        ctx.register_table("t", writer).expect("register");
        let every_id =
            ids_in_postgres(&direct, session_zone, "SELECT id FROM dml_zone ORDER BY id").await;
        assert_eq!(every_id.len(), 290);
        let untouched = "SELECT id FROM dml_zone WHERE mark = 0 AND wall IS NULL ORDER BY id";

        for (filter, own, count) in &cases {
            let own = own.as_ref().unwrap_or(filter);
            let named = format!("SELECT id FROM dml_zone WHERE {own} ORDER BY id");
            let expected = ids_in_postgres(&direct, session_zone, &named).await;
            assert_eq!(expected.len(), *count, "{named}");

            let update = format!("UPDATE t SET mark = 1 WHERE {filter}");
            let changed = changed_rows(&ctx, &update).await;
            let marked = "SELECT id FROM dml_zone WHERE mark = 1 ORDER BY id";
            let marked = ids_in_postgres(&direct, session_zone, marked).await;
            assert_eq!(
                (changed, &marked),
                (Ok(expected.len() as u64), &expected),
                "sessions in {session_zone}: {update}"
            );

            let delete = format!("DELETE FROM t WHERE {filter}");
            let changed = changed_rows(&ctx, &delete).await;
            let kept: Vec<i64> = every_id
                .iter()
                .copied()
                .filter(|id| !expected.contains(id))
                .collect();
            let left =
                ids_in_postgres(&direct, session_zone, "SELECT id FROM dml_zone ORDER BY id").await;
            assert_eq!(
                (changed, &left),
                (Ok(expected.len() as u64), &kept),
                "sessions in {session_zone}: {delete}"
            );
            println!("sessions in {session_zone}: {count} rows for {filter}");

            let conn = direct.connect_direct().await.expect("connect");
            conn.conn.batch_execute(ROWS).await.expect("rows");
        }

        for (statement, reason) in &refused {
            let error = changed_rows(&ctx, statement).await.expect_err(statement);
            println!(
                "sessions in {session_zone}: {statement}\n  fails with: {}",
                error.replace('\n', " ")
            );
            assert!(
                error.contains(reason)
                    && error.contains("in an UPDATE or DELETE statement for PostgreSQL"),
                "{statement}: {error}"
            );
            assert_eq!(
                ids_in_postgres(&direct, session_zone, untouched).await,
                every_id,
                "{statement}"
            );
        }

        for (statement, text) in &unread {
            let error = changed_rows(&ctx, statement).await.expect_err(statement);
            println!(
                "sessions in {session_zone}: {statement}\n  fails with: {}",
                error.replace('\n', " ")
            );
            assert!(
                error.contains("Parser error") && error.contains(text),
                "{statement}: {error}"
            );
            assert_eq!(
                ids_in_postgres(&direct, session_zone, untouched).await,
                every_id,
                "{statement}"
            );
        }
    }
    container.remove().await.expect("remove container");
}
