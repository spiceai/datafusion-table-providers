use std::sync::Arc;

use arrow::{
    array::{Array, AsArray, RecordBatch},
    datatypes::{DataType, TimeUnit, TimestampNanosecondType},
};
use datafusion::{execution::context::SessionContext, physical_plan::collect};
use datafusion_table_providers::{
    postgres::DynPostgresConnectionPool,
    sql::arrow_sql_gen::postgres::rows_to_arrow,
    sql::sql_provider_datafusion::{expr::Engine, SqlTable},
};

use super::common;

/// Every type `PostgreSQL` has for a timestamp, with its precisions.
const TYPES: [&str; 8] = [
    "timestamp",
    "timestamptz",
    "timestamp(0)",
    "timestamptz(0)",
    "timestamp(3)",
    "timestamptz(3)",
    "timestamp(6)",
    "timestamptz(6)",
];

/// Values a nanosecond timestamp holds, up to the first and the last microsecond of its range.
const HELD: [&str; 10] = [
    "1677-09-21 00:12:43.145225",
    "1677-09-21 00:12:44",
    "1883-11-18 17:00:00",
    "1969-12-31 23:59:59.999999",
    "1970-01-01 00:00:00",
    "1970-01-01 00:00:00.000001",
    "2000-01-01 00:00:00",
    "2026-03-08 07:00:00.123456",
    "2262-04-11 23:47:16",
    "2262-04-11 23:47:16.854775",
];

/// Values it does not hold, with how the error writes them.
const NOT_HELD: [(&str, &str); 8] = [
    ("infinity", "infinity"),
    ("-infinity", "-infinity"),
    ("1677-09-21 00:12:43.145224", "1677-09-21 00:12:43.145224"),
    ("2262-04-11 23:47:16.854776", "2262-04-11 23:47:16.854776"),
    ("1600-02-29", "1600-02-29 00:00:00"),
    ("9999-12-31 23:59:59", "9999-12-31 23:59:59"),
    ("4713-01-01 BC", "-4712-01-01 00:00:00"),
    ("294276-12-31", "after the year 262142"),
];

/// A `timestamp` or `timestamptz` reads as `PostgreSQL` has it, before 1970 too, and one that
/// Arrow cannot hold fails the query with its column's name. It used to read as 1970-01-01.
#[tokio::test]
async fn timestamps_read_as_the_server_has_them_or_fail() {
    let port = crate::get_random_port();
    let container = common::start_postgres_docker_container("postgres:18", port, None)
        .await
        .expect("container");
    let pool = Arc::new(
        common::get_postgres_connection_pool(port)
            .await
            .expect("pool"),
    );
    let conn = pool.connect_direct().await.expect("connection");
    let read = async |sql: &str| {
        let rows = conn.conn.query(sql, &[]).await.expect(sql);
        rows_to_arrow(&rows, &None)
    };
    let nanos = |batch: &RecordBatch, column: usize| -> Vec<Option<i64>> {
        batch
            .column(column)
            .as_primitive::<TimestampNanosecondType>()
            .iter()
            .collect()
    };

    for pg_type in TYPES {
        // The server counts the microseconds. Every value is next to a `NULL`, which a value
        // that is left out would move.
        let values: Vec<_> = HELD
            .iter()
            // A coarser type can round the ends of the range out of it.
            .filter(|held| {
                !pg_type.ends_with("(0)") && !pg_type.ends_with("(3)") || held.len() < 24
            })
            .map(|held| format!("('{held}'::{pg_type}), (NULL)"))
            .collect();
        let batch = read(&format!(
            "SELECT at, (extract(epoch FROM at) * 1000000)::bigint AS micros \
             FROM (VALUES {}) v (at)",
            values.join(", ")
        ))
        .await
        .unwrap_or_else(|e| panic!("{pg_type}: {e}"));
        let expected: Vec<_> = batch
            .column(1)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .iter()
            .map(|micros| micros.map(|micros| micros * 1_000))
            .collect();
        assert_eq!(nanos(&batch, 0), expected, "{pg_type}");
        assert_eq!(batch.num_rows(), 2 * values.len(), "{pg_type}");
        assert_eq!(batch.column(0).null_count(), values.len(), "{pg_type}");
        let zone = pg_type.starts_with("timestamptz").then(|| "UTC".into());
        assert_eq!(
            batch.column(0).data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, zone)
        );
    }

    for pg_type in ["timestamp", "timestamptz"] {
        for (value, shown) in NOT_HELD {
            // Not the first row, which decides the column's type.
            let sql = format!(
                "SELECT 1 AS id, '2026-01-01'::{pg_type} AS \"At\" \
                 UNION ALL SELECT 2, '{value}'::{pg_type} ORDER BY 1"
            );
            let error = read(&sql).await.expect_err(&sql).to_string();
            assert_eq!(
                error,
                format!(
                    "Failed to read column 'At': the {pg_type} {shown} is outside \
                     1677-09-21 00:12:43.145225 to 2262-04-11 23:47:16.854775, the range of a \
                     nanosecond timestamp. Exclude the value with a filter, or read the column \
                     as text at the source."
                )
            );
        }
    }

    // The same through a table: the query fails, and a filter that excludes the value helps.
    conn.conn
        .batch_execute(
            "CREATE TABLE readings (id int, at timestamptz); \
             INSERT INTO readings VALUES (1, '1960-07-01 12:00:00+00'), (2, 'infinity'), (3, NULL);",
        )
        .await
        .expect("table");
    let dyn_pool: Arc<DynPostgresConnectionPool> = pool;
    let ctx = SessionContext::new();
    let table = SqlTable::new("postgres", &dyn_pool, "readings", Some(Engine::Postgres))
        .await
        .expect("table");
    ctx.register_table("readings", Arc::new(table))
        .expect("register");
    let query = async |sql: &str| {
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        collect(plan, ctx.task_ctx()).await
    };
    let error = query("SELECT * FROM readings")
        .await
        .expect_err("an infinite timestamp")
        .to_string();
    // The query fails with the reader's own words, which say what to do. Nothing follows them:
    // the value is the source's, so there is no defect to report.
    assert!(
        error.ends_with(
            "Failed to read column 'at': the timestamptz infinity is outside \
             1677-09-21 00:12:43.145225 to 2262-04-11 23:47:16.854775, the range of a \
             nanosecond timestamp. Exclude the value with a filter, or read the column as \
             text at the source."
        ),
        "{error}"
    );
    assert!(!error.contains("Report a bug"), "{error}");
    let batches = query("SELECT at FROM readings WHERE id <> 2 ORDER BY id")
        .await
        .expect("finite rows");
    let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).expect("one batch");
    assert_eq!(nanos(&batch, 0), [Some(-299_851_200_000_000_000), None]);

    container.remove().await.expect("remove container");
}
