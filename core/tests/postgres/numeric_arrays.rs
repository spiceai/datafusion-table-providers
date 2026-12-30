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

    // A plan's own types and names: PostgreSQL calls each of these columns `array_agg`.
    let columns = [
        (
            "array_agg(t.a)",
            DataType::Decimal128(38, 0),
            "a",
            "1000000000000000000",
        ),
        ("array_agg", DataType::Decimal128(38, 2), "b", "1.25"),
        (
            "array_agg(t.b)",
            DataType::Decimal128(38, 21),
            "round(1e-21::numeric, 21)",
            "0.000000000000000000001",
        ),
        (
            "array_agg(sum)",
            DataType::Int64,
            "a",
            "1000000000000000000",
        ),
        ("array_agg(avg)", DataType::Float64, "b", "1.25"),
    ];
    let plan = Schema::new(
        columns
            .iter()
            .map(|(name, element, ..)| {
                let item = Arc::new(Field::new("item", element.clone(), true));
                // The values are a list whichever kind of list the plan has.
                let list = match element {
                    DataType::Decimal128(_, 21) => DataType::ListView(item),
                    DataType::Int64 => DataType::LargeList(item),
                    _ => DataType::List(item),
                };
                Field::new(*name, list, true)
            })
            .collect::<Vec<_>>(),
    );
    let select = columns
        .iter()
        .map(|(_, _, sql, _)| format!("array_agg({sql})"))
        .collect::<Vec<_>>()
        .join(",");
    let rows = conn
        .conn
        .query(
            &format!("SELECT {select} FROM (VALUES (1e18::numeric, 1.25::numeric)) t(a, b)"),
            &[],
        )
        .await
        .expect("aggregates");
    let batch = rows_to_arrow(&rows, &Some(Arc::new(plan))).expect("read into the plan's types");
    for (index, (name, element, _, expected)) in columns.iter().enumerate() {
        let values = batch.column(index).as_list::<i32>().value(0);
        assert_eq!(values.data_type(), element, "{name}");
        let text = arrow::util::display::array_value_to_string(&values, 0).expect("text");
        assert_eq!(&text, expected, "{name}");
    }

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
