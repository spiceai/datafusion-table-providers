//! The forms of `connection_string` that a [`PostgresConnectionPool`] accepts, against a server
//! that checks each password.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion_table_providers::sql::db_connection_pool::{
    postgrespool::{Error, PostgresConnectionPool},
    StaticPasswordProvider,
};
use datafusion_table_providers::util::secrets::to_secret_map;
use secrecy::SecretString;

use super::common;

fn params(connection_string: &str) -> HashMap<String, SecretString> {
    to_secret_map(HashMap::from([(
        "pg_connection_string".to_string(),
        connection_string.to_string(),
    )]))
}

/// The role and database that the server reports for a connection of the pool.
async fn session(pool: &PostgresConnectionPool) -> (String, String) {
    let conn = pool.connect_direct().await.expect("connect");
    let row = conn
        .conn
        .query_one("SELECT current_user::text, current_database()::text", &[])
        .await
        .expect("query");
    (row.get(0), row.get(1))
}

/// `CONNECTION_STRING_PG_PORT` uses a server that runs already.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pool_connects_with_a_uri_or_key_value_pairs() {
    let existing = std::env::var("CONNECTION_STRING_PG_PORT")
        .ok()
        .and_then(|p| p.parse().ok());
    let (port, container) = match existing {
        Some(port) => (port, None),
        None => {
            let port = crate::get_random_port();
            let container = common::start_postgres_docker_container("postgres:18", port, None)
                .await
                .expect("container");
            (port, Some(container))
        }
    };

    let admin = PostgresConnectionPool::new(to_secret_map(common::get_pg_params(port)))
        .await
        .expect("admin pool");
    let admin = admin.connect_direct().await.expect("connect");
    admin
        .conn
        .batch_execute(
            "DROP ROLE IF EXISTS cs_equals; DROP ROLE IF EXISTS \"cs symbols\";
             CREATE ROLE cs_equals LOGIN PASSWORD 'ab=cd==';
             CREATE ROLE \"cs symbols\" LOGIN PASSWORD 'p@s:s/w?d %=&';",
        )
        .await
        .expect("roles");

    // Nothing listens on a port that was just free. Each host has its own port.
    let down = crate::get_random_port();
    let symbols = "cs%20symbols:p%40s%3As%2Fw%3Fd%20%25%3D%26";
    for (connection_string, user) in [
        (
            format!("host=localhost port={port} user=cs_equals password=ab=cd== dbname=postgres sslmode=disable"),
            "cs_equals",
        ),
        (
            format!("postgresql://cs_equals:ab=cd==@localhost:{port}/postgres?sslmode=disable"),
            "cs_equals",
        ),
        (
            format!("postgres://{symbols}@localhost:{port}/postgres?connect_timeout=5&sslmode=prefer"),
            "cs symbols",
        ),
        (
            format!("postgresql://cs_equals:ab=cd==@localhost:{down},localhost:{port}/postgres?sslmode=disable"),
            "cs_equals",
        ),
        (
            format!("postgresql://cs_equals:ab=cd==@localhost:{port},localhost:{down}/postgres?sslmode=disable"),
            "cs_equals",
        ),
        (
            format!("postgresql://cs_equals:ab=cd==@db.invalid:{port}/postgres?hostaddr=127.0.0.1&sslmode=disable"),
            "cs_equals",
        ),
    ] {
        let pool = PostgresConnectionPool::new(params(&connection_string))
            .await
            .unwrap_or_else(|e| panic!("{connection_string}: {e}"));
        assert_eq!(
            session(&pool).await,
            (user.to_string(), "postgres".to_string()),
            "{connection_string}"
        );
    }

    let unreachable =
        format!("postgresql://cs_equals:ab=cd==@localhost:{down}/postgres?sslmode=disable");
    let err = PostgresConnectionPool::new(params(&unreachable))
        .await
        .expect_err("no host is up");
    assert!(
        matches!(&err, Error::InvalidHostOrPortError { port, .. } if usize::from(*port) == down),
        "{err}"
    );

    let wrong = format!("postgresql://cs_equals:wrong@localhost:{port}/postgres?sslmode=disable");
    let err = PostgresConnectionPool::new(params(&wrong))
        .await
        .expect_err("the server refuses the password of the URI");
    assert!(
        matches!(err, Error::InvalidUsernameOrPassword { .. }),
        "{err}"
    );

    let provider = Arc::new(StaticPasswordProvider::new(SecretString::from("ab=cd==")));
    let pool = PostgresConnectionPool::new_with_password_provider(params(&wrong), provider)
        .await
        .expect("a password provider replaces the password of the URI");
    assert_eq!(session(&pool).await.0, "cs_equals");

    if let Some(container) = container {
        container.remove().await.expect("remove container");
    }
}
