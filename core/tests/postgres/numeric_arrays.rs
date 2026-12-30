use std::sync::Arc;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, Decimal128Type, Field, Schema};
use datafusion::execution::context::SessionContext;
use datafusion_table_providers::{
    postgres::DynPostgresConnectionPool,
    sql::{
        arrow_sql_gen::postgres::rows_to_arrow,
        db_connection_pool::postgrespool::PostgresConnectionPool,
        sql_provider_datafusion::{expr::Engine, SqlTable},
    },
};

use super::common;

/// The type of an array's elements, the type they are read as, and arrays of them.
const ARRAYS: &[(&str, &str, &[&str])] = &[
    (
        "numeric",
        "numeric(38,20)",
        &[
            "{1.5,NULL,-1.5,0}",
            "{}",
            // Scale 20 leaves a 28-digit decimal no room for these.
            "{792281625,792281626,1000000000}",
            "{12345678901.5,-999999999999999999.99999999999999999999}",
            "{0.00000000000000000001}",
        ],
    ),
    (
        "numeric(5,-3)",
        "numeric(5,-3)",
        &["{12000,NULL,-12000,99999000}"],
    ),
    ("numeric(5,2)", "numeric(5,2)", &["{999.99,-0.01,NULL}"]),
    (
        "numeric(38,2)",
        "numeric(38,2)",
        &["{123456789012345678901234567890123456.78,NULL}"],
    ),
];

/// Arrays that hold a value the column's type cannot, and what the error says of it.
const REFUSED: &[(&str, &str)] = &[
    ("{1000000000000000000}", "needs more than the 38 digits"),
    ("{1.5,NaN}", "the value NaN cannot be represented"),
];

/// Every element of a `numeric[]` column reads as the value the server has, or fails the query.
async fn check_numeric_arrays(pool: PostgresConnectionPool) {
    let pool = Arc::new(pool);
    let conn = pool.connect_direct().await.expect("connection");
    let read = |table: String| {
        let pool = Arc::clone(&pool) as Arc<DynPostgresConnectionPool>;
        async move {
            let provider = SqlTable::new("postgres", &pool, table.as_str(), Some(Engine::Postgres))
                .await
                .expect("table");
            let ctx = SessionContext::new();
            ctx.register_table(table.as_str(), Arc::new(provider))
                .expect("registered");
            ctx.sql(&format!("SELECT id, v FROM {table} ORDER BY id"))
                .await?
                .collect()
                .await
        }
    };

    for (index, (element, read_as, arrays)) in ARRAYS.iter().enumerate() {
        let table = format!("arrays_{index}");
        let rows = arrays
            .iter()
            .enumerate()
            .map(|(id, array)| format!("({id}, '{array}')"))
            .collect::<Vec<_>>()
            .join(",");
        conn.conn
            .batch_execute(&format!(
                "CREATE TABLE {table} (id int, v {element}[]); \
                 INSERT INTO {table} VALUES {rows}, (1000, NULL)"
            ))
            .await
            .expect("rows inserted");

        let expected: Vec<Option<Vec<Option<String>>>> = conn
            .conn
            .query(
                &format!("SELECT v::{read_as}[]::text[] FROM {table} ORDER BY id"),
                &[],
            )
            .await
            .expect("the server's text")
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(expected.len(), arrays.len() + 1);

        let batches = read(table).await.expect("the arrays are read");
        let actual: Vec<Option<Vec<Option<String>>>> = batches
            .iter()
            .flat_map(|batch| {
                let lists = batch.column(1).as_list::<i32>();
                (0..lists.len())
                    .map(|row| {
                        lists.is_valid(row).then(|| {
                            let values = lists.value(row);
                            let values = values.as_primitive::<Decimal128Type>();
                            (0..values.len())
                                .map(|i| values.is_valid(i).then(|| values.value_as_string(i)))
                                .collect()
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(actual, expected, "{element}[]");
    }

    // PostgreSQL names both columns `array_agg`, and the plan has a field of that name for one.
    let item = |scale| Arc::new(Field::new("item", DataType::Decimal128(38, scale), true));
    let plan = Schema::new(vec![
        Field::new("array_agg(t.a)", DataType::List(item(0)), true),
        Field::new("array_agg", DataType::List(item(2)), true),
    ]);
    let rows = conn
        .conn
        .query(
            "SELECT array_agg(a), array_agg(b) FROM (VALUES (1e18::numeric, 1.25::numeric)) t(a, b)",
            &[],
        )
        .await
        .expect("aggregates");
    let batch = rows_to_arrow(&rows, &Some(Arc::new(plan))).expect("read into the plan's types");
    let element = |column: usize| {
        let lists = batch.column(column).as_list::<i32>();
        let values = lists.value(0);
        values.as_primitive::<Decimal128Type>().value_as_string(0)
    };
    assert_eq!(element(0), "1000000000000000000");
    assert_eq!(element(1), "1.25");

    for (index, (array, reason)) in REFUSED.iter().enumerate() {
        let table = format!("refused_{index}");
        conn.conn
            .batch_execute(&format!(
                "CREATE TABLE {table} (id int, v numeric[]); \
                 INSERT INTO {table} VALUES (1, '{array}')"
            ))
            .await
            .expect("row inserted");
        let error = read(table)
            .await
            .expect_err("a value the column cannot hold fails the query")
            .to_string();
        assert!(error.contains(reason), "{array}: {error}");
    }
}

#[tokio::test]
async fn numeric_arrays_read_as_the_servers_values() {
    let port = crate::get_random_port();
    let container = common::start_postgres_docker_container("postgres:18", port, None)
        .await
        .expect("container");
    check_numeric_arrays(
        common::get_postgres_connection_pool(port)
            .await
            .expect("pool"),
    )
    .await;
    container.remove().await.expect("remove container");
}
