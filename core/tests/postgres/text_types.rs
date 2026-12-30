use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::DataType;
use datafusion::{execution::context::SessionContext, physical_plan::collect};
use datafusion_table_providers::{
    postgres::DynPostgresConnectionPool,
    sql::{
        db_connection_pool::postgrespool::PostgresConnectionPool,
        sql_provider_datafusion::{expr::Engine, SqlTable},
    },
    UnsupportedTypeAction,
};
use serde_json::{json, Value};

use super::common;

/// Types that are read as the text `PostgreSQL` writes, with values at the edges of each.
const TEXT_TYPES: &[(&str, &[&str])] = &[
    (
        "inet",
        &[
            "10.1.2.3/24",
            "10.1.2.3",
            "0.0.0.0/0",
            "::",
            "::1",
            "::5",
            "::/0",
            "::1.2.3.4",
            "::ffff:1.2.3.4",
            "::ffff:1.2.3.4/96",
            "2001:db8::1/64",
            "2001:0:0:1::",
            "1:0:0:2:0:0:0:3",
            "1:0:2:0:3:0:4:0",
            "::1:0:0",
            "::1:0",
            "ff02::",
            "1:2:3:4:5:6:7:8",
            "0:1::",
            "1::8",
        ],
    ),
    (
        "cidr",
        &[
            "10.1.0.0/16",
            "10.1.2.3",
            "0.0.0.0/0",
            "2001:db8::/32",
            "::1",
            "::/0",
        ],
    ),
    ("macaddr", &["08:00:2b:01:02:03", "ff:ff:ff:ff:ff:ff"]),
    (
        "macaddr8",
        &["08:00:2b:01:02:03:04:05", "08:00:2b:01:02:03"],
    ),
    ("bit(4)", &["1010", "0000", "1111"]),
    ("bit varying", &["101", "", "11111111", "000000001"]),
    ("box", &["((0,0),(1,1))", "((1.5,-2),(-3.25,1e20))"]),
    ("circle", &["<(0,0),1>", "<(-0.0001,0.00001),1e15>"]),
    ("line", &["{1,-1,0}", "{0,2.5,-3}"]),
    ("lseg", &["[(0,0),(1,2)]"]),
    ("path", &["((0,0),(1,1),(2,0))", "[(0,0),(1,1)]"]),
    ("polygon", &["((0,0),(1,1),(2,0))"]),
    ("pg_lsn", &["0/16B3748", "0/0", "FFFFFFFF/FFFFFFFF"]),
    (
        "timetz",
        &[
            "10:00:00+02",
            "00:00:00+00",
            "23:59:59.999999-05:30",
            "24:00:00-15:59:59",
            "12:30:00.5+05:45",
        ],
    ),
    ("timetz(3)", &["10:00:00.1234+02"]),
    ("time(0) with time zone", &["10:00:00.6-05"]),
    ("xml", &["<a>1</a>", "<?xml version=\"1.0\"?><a>é</a>"]),
    ("citext", &["Spice", ""]),
    (
        "tsvector",
        &[
            "'spice' 'data'",
            "a:1A,2B,3C,4 b:16383",
            "'it''s' 'back\\\\slash' 'two words':3",
            "",
        ],
    ),
    (
        "tsquery",
        &[
            "spice & data",
            "!a",
            "!(a & b)",
            "(a | b) & c",
            "a | b & c",
            "a <-> b",
            "a <3> b <-> c",
            "a <-> (b <-> c)",
            "a:*",
            "a:AB",
            "a:*CD",
            "!!a",
            "(a <-> b) | !(c | d)",
            "'it''s' & 'back\\\\slash'",
            "",
        ],
    ),
    (
        "int4range",
        &[
            "[1,5)",
            "empty",
            "(,)",
            "[1,)",
            "(,5)",
            "[-2147483648,2147483647)",
        ],
    ),
    ("int8range", &["[1,5)", "[-9223372036854775808,)"]),
    (
        "numrange",
        &["[1.10,5.000)", "(-0.5,1e30]", "[NaN,NaN]", "[1,Infinity]"],
    ),
    (
        "daterange",
        &[
            "[2024-01-01,2024-02-01)",
            "[0044-03-15 BC,0001-01-01)",
            "[4713-01-01 BC,5874897-12-31)",
            "[-infinity,infinity]",
        ],
    ),
    (
        "tsrange",
        &[
            "[2024-01-01,2024-02-01 10:00:00.5)",
            "(0044-03-15 12:00:00 BC,infinity]",
            "[1969-12-31 23:59:59.999999,)",
        ],
    ),
    (
        "tstzrange",
        &[
            "[2024-01-01 00:00:00+02,2024-02-01 00:00:00+00)",
            "(0044-03-15 12:00:00+00 BC,)",
        ],
    ),
    ("int4multirange", &["{[1,3),[5,7)}", "{}"]),
    (
        "tstzmultirange",
        &["{[2024-01-01 00:00:00+00,2024-02-01 00:00:00+00)}"],
    ),
];

/// Random values, from a seeded `random()`, over the whole range of the parts a value has.
const RANDOM_VALUES: &[(&str, &str)] = &[
    ("circle", "circle(point(f(), f()), abs(f()))"),
    ("box", "box(point(f(), f()), point(f(), f()))"),
    // Every power of two, whose neighbors are not equally far, with both neighbors.
    (
        "lseg",
        "lseg(point(2::float8 ^ (n - 1000), 2::float8 ^ (n - 1000) * (1 + 2::float8 ^ -52)), \
         point(2::float8 ^ (n - 1000) * (1 - 2::float8 ^ -53), '5e-324'::float8 * n))",
    ),
    // Where a halfway point between two values has few digits.
    ("lseg", "lseg(point(2 ^ 52 * (1 + random()), 2 ^ (52 + n % 60) * random()), point(-1e23 * random(), 1e22 * n))"),
    ("bit varying", "right((random() * 1e18)::bigint::bit(64)::text, 1 + n % 64)::bit varying"),
    ("pg_lsn", "'0/0'::pg_lsn + (random() * 1.8e19)::numeric(20, 0)"),
    (
        "daterange",
        "daterange('2000-01-01'::date + (random() * CASE n % 2 WHEN 0 THEN 2145031000 ELSE -2451500 END)::int, NULL)",
    ),
    (
        "tsrange",
        "tsrange('4713-01-01 BC'::timestamp + random() * interval '290000 years' * (n % 2) + random() * interval '7000 years', NULL)",
    ),
    ("numrange", "numrange(((random() - 0.5) * 10 ^ (n % 25))::numeric, NULL)"),
    (
        "timetz",
        "('2020-01-01'::timestamptz + random() * interval '1 day')::timetz AT TIME ZONE make_interval(mins => (random() * 1600 - 800)::int)",
    ),
    (
        "inet",
        "(SELECT string_agg(CASE WHEN random() < 0.6 THEN '0' ELSE to_hex((random() * 65535)::int) END, ':') \
          FROM generate_series(1, 8 + 0 * n))::inet",
    ),
];

struct Database {
    pool: Arc<PostgresConnectionPool>,
    dyn_pool: Arc<DynPostgresConnectionPool>,
}

impl Database {
    fn new(pool: PostgresConnectionPool) -> Self {
        let pool = Arc::new(pool.with_unsupported_type_action(UnsupportedTypeAction::String));
        let dyn_pool = Arc::clone(&pool) as Arc<DynPostgresConnectionPool>;
        Self { pool, dyn_pool }
    }

    async fn execute(&self, sql: &str) {
        let conn = self.pool.connect_direct().await.expect("connection");
        conn.conn.batch_execute(sql).await.expect(sql);
    }

    /// The first column of the server's answer, which must be text.
    async fn texts(&self, sql: &str) -> Vec<Option<String>> {
        let conn = self.pool.connect_direct().await.expect("connection");
        let rows = conn.conn.query(sql, &[]).await.expect(sql);
        rows.iter().map(|row| row.get(0)).collect()
    }

    /// `v` of every row of the table, in the order of `id`.
    async fn read(&self, table: &str) -> datafusion::error::Result<ArrayRef> {
        let provider = SqlTable::new("postgres", &self.dyn_pool, table, Some(Engine::Postgres))
            .await
            .map_err(|e| datafusion::error::DataFusionError::External(e.into()))?;
        let declared = datafusion::catalog::TableProvider::schema(&provider);
        let ctx = SessionContext::new();
        ctx.register_table(table, Arc::new(provider))?;
        let plan = ctx
            .sql(&format!("SELECT id, v FROM {table} ORDER BY id"))
            .await?
            .create_physical_plan()
            .await?;
        let batches: Vec<RecordBatch> = collect(plan, ctx.task_ctx()).await?;
        let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
        assert_eq!(
            batch.column(1).data_type(),
            declared.field_with_name("v")?.data_type(),
            "the values of {table} have the type its schema declares"
        );
        Ok(Arc::clone(batch.column(1)))
    }
}

fn texts(array: &ArrayRef) -> Vec<Option<String>> {
    match array.data_type() {
        DataType::Utf8 => array
            .as_string::<i32>()
            .iter()
            .map(|v| v.map(Into::into))
            .collect(),
        DataType::LargeUtf8 => array
            .as_string::<i64>()
            .iter()
            .map(|v| v.map(Into::into))
            .collect(),
        other => panic!("not text: {other}"),
    }
}

/// The values as JSON, which is what `to_jsonb` gives for a composite or an array.
fn json_values(array: &ArrayRef) -> Vec<Value> {
    let batch =
        RecordBatch::try_from_iter_with_nullable([("v", Arc::clone(array), true)]).expect("batch");
    let mut writer = arrow_json::WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, arrow_json::writer::LineDelimited>(Vec::new());
    writer.write(&batch).expect("json");
    writer.finish().expect("json");
    String::from_utf8(writer.into_inner())
        .expect("utf8")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("json")["v"].clone())
        .collect()
}

/// A column of a type Arrow does not have reads as the text `PostgreSQL` writes for each value,
/// `format('%s', v)`, alone and in an array, and `NULL` stays `NULL`.
async fn check_text_types(db: &Database) {
    db.execute(
        "CREATE EXTENSION IF NOT EXISTS citext; \
         CREATE FUNCTION f() RETURNS float8 LANGUAGE sql VOLATILE \
         AS 'SELECT (random() - 0.5) * 10 ^ (floor(random() * 40) - 20)';",
    )
    .await;

    for (index, (pg_type, values)) in TEXT_TYPES.iter().enumerate() {
        let table = format!("text_{index}");
        let rows: Vec<_> = values
            .iter()
            .map(|value| format!("('{}'), (NULL)", value.replace('\'', "''")))
            .collect();
        db.execute(&format!(
            "CREATE TABLE {table} (id serial, v {pg_type}); INSERT INTO {table} (v) VALUES {}; \
             CREATE TABLE {table}_array (id int, v {pg_type}[]); \
             INSERT INTO {table}_array SELECT 1, array_agg(v ORDER BY id) FROM {table}; \
             INSERT INTO {table}_array VALUES (2, NULL), (3, '{{}}');",
            rows.join(", ")
        ))
        .await;
        let expected = db
            .texts(&format!(
                "SELECT CASE WHEN v IS NOT NULL THEN format('%s', v) END FROM {table} ORDER BY id"
            ))
            .await;
        assert_eq!(expected.len(), 2 * values.len());
        let actual = db
            .read(&table)
            .await
            .unwrap_or_else(|e| panic!("{pg_type}: {e}"));
        assert_eq!(texts(&actual), expected, "{pg_type}");

        let actual = db
            .read(&format!("{table}_array"))
            .await
            .unwrap_or_else(|e| panic!("{pg_type}[]: {e}"));
        assert_eq!(
            json_values(&actual),
            [json!(expected), Value::Null, json!([])],
            "{pg_type}[]"
        );
    }

    // The server compares the values, not their text: `[1,4]` is `[1,5)`.
    db.execute(
        "CREATE TABLE filtered (id int, v int4range); \
         INSERT INTO filtered VALUES (1, '[1,5)'), (2, '[1,4)'), (3, NULL);",
    )
    .await;
    let table = SqlTable::new("postgres", &db.dyn_pool, "filtered", Some(Engine::Postgres))
        .await
        .expect("table");
    let ctx = SessionContext::new();
    ctx.register_table("filtered", Arc::new(table))
        .expect("register");
    let batches = ctx
        .sql("SELECT v FROM filtered WHERE v = '[1,4]'")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("rows");
    let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).expect("batch");
    let expected = db
        .texts("SELECT format('%s', v) FROM filtered WHERE v = '[1,4]'")
        .await;
    assert_eq!(expected, [Some("[1,5)".to_string())]);
    assert_eq!(texts(batch.column(0)), expected);

    // A query of many words nests as deep as it has operators. One this long fits no table.
    db.execute(
        "CREATE VIEW long_query AS \
         SELECT 1 AS id, string_agg('w' || n || CASE n % 7 WHEN 0 THEN ':*' ELSE '' END, ' & ')::tsquery AS v \
         FROM generate_series(1, 5000) n \
         UNION ALL SELECT 2, (string_agg('w' || n, ' & (!') || repeat(')', 1999))::tsquery \
         FROM generate_series(1, 2000) n;",
    )
    .await;
    let expected = db
        .texts("SELECT format('%s', v) FROM long_query ORDER BY id")
        .await;
    let actual = db.read("long_query").await.expect("a long query");
    assert!(texts(&actual) == expected, "a long query");

    for (index, (pg_type, value)) in RANDOM_VALUES.iter().enumerate() {
        let table = format!("random_{index}");
        db.execute(&format!(
            "SELECT setseed(0.42); CREATE TABLE {table} AS \
             SELECT n AS id, ({value})::{pg_type} AS v FROM generate_series(1, 2000) n;"
        ))
        .await;
        let expected = db
            .texts(&format!("SELECT format('%s', v) FROM {table} ORDER BY id"))
            .await;
        let actual = db
            .read(&table)
            .await
            .unwrap_or_else(|e| panic!("random {pg_type}: {e}"));
        let actual = texts(&actual);
        assert_eq!(actual.len(), 2000);
        for (actual, expected) in actual.iter().zip(&expected) {
            assert_eq!(actual, expected, "random {pg_type}");
        }
    }
}

/// An array with a `NULL` element, a `NULL` composite and a domain read as the server's own
/// JSON has them.
async fn check_nested_nulls_and_domains(db: &Database) {
    db.execute(
        "CREATE TYPE mood AS ENUM ('sad', 'happy'); \
         CREATE TYPE pair AS (n int, s text, a inet); \
         CREATE TYPE dated AS (d date); \
         CREATE DOMAIN posint AS int CHECK (VALUE > 0); \
         CREATE DOMAIN price AS numeric(10, 2); \
         CREATE DOMAIN sale_price AS price CHECK (VALUE < 100); \
         CREATE DOMAIN tags AS text[]; \
         CREATE DOMAIN feeling AS mood; \
         CREATE DOMAIN pair_domain AS pair; \
         CREATE DOMAIN zoned AS timetz(3); \
         CREATE SCHEMA other; \
         CREATE TYPE other.pair AS (b boolean, c text); \
         CREATE TYPE other.only_there AS (b boolean, c text); \
         CREATE DOMAIN other_pair AS other.pair; \
         CREATE DOMAIN other_only AS other.only_there;",
    )
    .await;

    let cases = [
        ("smallint[]", "ARRAY[1, NULL, 3]", "'{}'"),
        ("int[]", "ARRAY[1, NULL, 3]", "ARRAY[NULL::int]"),
        ("bigint[]", "ARRAY[1, NULL, 3]", "'{}'"),
        ("real[]", "ARRAY[1.5, NULL]", "'{}'"),
        ("double precision[]", "ARRAY[1.5, NULL]", "'{}'"),
        ("boolean[]", "ARRAY[true, NULL, false]", "'{}'"),
        ("text[]", "ARRAY['a', NULL, '']", "'{}'"),
        ("varchar[]", "ARRAY['a', NULL, 'b c']", "'{}'"),
        (
            "uuid[]",
            "ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', NULL]::uuid[]",
            "'{}'",
        ),
        ("pair", "ROW(1, 'a', '10.0.0.1')", "ROW(NULL, NULL, NULL)"),
        (
            "pair[]",
            "ARRAY[ROW(1, 'a', NULL)::pair, NULL, ROW(2, 'b', '::1')::pair]",
            "'{}'",
        ),
        ("posint", "5", "6"),
        ("sale_price", "12.5", "99.99"),
        ("tags", "ARRAY['a', NULL]", "'{}'"),
        ("feeling", "'happy'", "'sad'"),
        (
            "pair_domain",
            "ROW(1, 'a', '10.0.0.1')::pair",
            "ROW(2, NULL, NULL)::pair",
        ),
        ("zoned", "'10:00:00.1234+02'", "'00:00:00+00'"),
        // Another schema's type, with and without one of the same name here.
        (
            "other_pair",
            "ROW(true, 'c')::other.pair",
            "ROW(NULL, 'd')::other.pair",
        ),
        (
            "other_only",
            "ROW(true, 'c')::other.only_there",
            "ROW(NULL, 'd')::other.only_there",
        ),
        ("other.pair", "ROW(true, 'c')", "ROW(NULL, 'd')"),
    ];
    for (index, (pg_type, first, last)) in cases.iter().enumerate() {
        let table = format!("nested_{index}");
        db.execute(&format!(
            "CREATE TABLE {table} (id int, v {pg_type}); \
             INSERT INTO {table} VALUES (1, {first}), (2, NULL), (3, {last});"
        ))
        .await;
        let expected: Vec<Value> = db
            .texts(&format!(
                "SELECT coalesce(to_jsonb(v), 'null')::text FROM {table} ORDER BY id"
            ))
            .await
            .iter()
            .map(|text| serde_json::from_str(text.as_deref().expect("json")).expect("json"))
            .collect();
        let actual = db
            .read(&table)
            .await
            .unwrap_or_else(|e| panic!("{pg_type}: {e}"));
        if let DataType::Decimal128(precision, scale) = actual.data_type() {
            assert_eq!((*precision, *scale), (10, 2), "{pg_type}");
        }
        assert_eq!(json_values(&actual), expected, "{pg_type}");
    }

    // A field that a composite cannot hold fails the query. It used to stop the task.
    db.execute(
        "CREATE TABLE dates (id int, v dated); INSERT INTO dates VALUES (1, ROW('2024-01-01'));",
    )
    .await;
    let error = db
        .read("dates")
        .await
        .expect_err("a date in a composite")
        .to_string();
    assert!(
        error.contains("The field 'd' has an unsupported data type: date."),
        "{error}"
    );
}

#[tokio::test]
async fn types_without_an_arrow_type_read_as_the_servers_text() {
    let port = crate::get_random_port();
    let container = common::start_postgres_docker_container("postgres:18", port, None)
        .await
        .expect("container");
    let db = Database::new(
        common::get_postgres_connection_pool(port)
            .await
            .expect("pool"),
    );
    check_text_types(&db).await;
    check_nested_nulls_and_domains(&db).await;
    container.remove().await.expect("remove container");
}
