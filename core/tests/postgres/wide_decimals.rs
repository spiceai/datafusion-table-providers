use std::sync::Arc;

use arrow::array::Array;
use arrow::datatypes::DataType;
use arrow::util::display::array_value_to_string;
use datafusion::execution::context::SessionContext;
use datafusion_table_providers::{
    postgres::DynPostgresConnectionPool,
    sql::{
        db_connection_pool::postgrespool::PostgresConnectionPool,
        sql_provider_datafusion::{expr::Engine, SqlTable},
    },
};

use super::common;

/// The type of a column, and values whose average or sum has more digits than a `Decimal128`
/// of scale 20 carries.
const COLUMNS: &[(&str, &[&str])] = &[
    ("numeric(38,30)", &["1e-25", "3e-25", "-1e-30", "NULL"]),
    (
        "numeric(38,2)",
        &["100000000000000000000.10", "300000000000000000000.35", "-1"],
    ),
    ("numeric", &["1e-20", "2e-20", "4e-20"]),
    ("numeric(38,0)", &["99999999999999999999999999999999999999"]),
    ("numeric(38,10)", &["NULL"]),
    ("numeric(15,2)", &["1.25", "2.50", "3.33"]),
];

/// An aggregate PostgreSQL computes is read at the precision and scale the query has for it.
async fn check_wide_decimals(pool: PostgresConnectionPool) {
    let pool = Arc::new(pool);
    let conn = pool.connect_direct().await.expect("connection");
    let mut wide = 0;
    for (index, (column, values)) in COLUMNS.iter().enumerate() {
        let table = format!("wide_{index}");
        let rows = values
            .iter()
            .map(|value| format!("({value})"))
            .collect::<Vec<_>>()
            .join(",");
        conn.conn
            .batch_execute(&format!(
                "CREATE TABLE {table} (v {column}); INSERT INTO {table} VALUES {rows}"
            ))
            .await
            .expect("rows inserted");

        let dyn_pool = Arc::clone(&pool) as Arc<DynPostgresConnectionPool>;
        let provider = SqlTable::new(
            "postgres",
            &dyn_pool,
            table.as_str(),
            Some(Engine::Postgres),
        )
        .await
        .expect("table");
        let ctx = SessionContext::new_with_state(datafusion_federation::default_session_state());
        ctx.register_table(
            table.as_str(),
            Arc::new(
                Arc::new(provider)
                    .create_federated_table_provider()
                    .expect("federated"),
            ),
        )
        .expect("registered");

        for aggregate in ["avg(v)", "sum(v)", "min(v)"] {
            let query = format!("SELECT {aggregate} FROM {table}");
            let batches = ctx
                .sql(&query)
                .await
                .expect("plan")
                .collect()
                .await
                .unwrap_or_else(|e| panic!("{aggregate} of {column}: {e}"));
            let read = batches[0].column(0);
            let (precision, scale) = match read.data_type() {
                DataType::Decimal128(precision, scale) => (*precision, *scale),
                DataType::Decimal256(precision, scale) => {
                    wide += 1;
                    (*precision, *scale)
                }
                other => panic!("{aggregate} of {column} is {other}"),
            };
            let expected: Option<String> = conn
                .conn
                .query_one(
                    &format!(
                        "SELECT ({aggregate})::numeric({precision},{scale})::text FROM {table}"
                    ),
                    &[],
                )
                .await
                .expect("the server's text")
                .get(0);
            let actual = read
                .is_valid(0)
                .then(|| array_value_to_string(read, 0).expect("text"));
            assert_eq!(actual, expected, "{aggregate} of {column}");
        }
    }
    assert!(wide > 0, "no aggregate was planned as a Decimal256");
}

#[tokio::test]
async fn aggregates_wider_than_a_decimal128_read_as_the_servers_values() {
    let port = crate::get_random_port();
    let container = common::start_postgres_docker_container("postgres:18", port, None)
        .await
        .expect("PostgreSQL starts");
    let pool = common::get_postgres_connection_pool(port)
        .await
        .expect("pool");
    check_wide_decimals(pool).await;
    container.remove().await.expect("container removed");
}
