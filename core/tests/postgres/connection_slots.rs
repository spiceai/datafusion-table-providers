//! What a [`PostgresConnectionPool`] does when the server has no connection slot free
//! (SQLSTATE 53300, `too_many_connections`): the server is up, so a query waits for a
//! connection instead of failing.
//!
//! The tests take every slot of a real server and check its refusal themselves. They fail
//! if the pool gives up at the first refusal.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bollard::models::HealthConfig;
use datafusion_table_providers::sql::db_connection_pool::{
    postgrespool::PostgresConnectionPool, PasswordProvider,
};
use datafusion_table_providers::util::secrets::to_secret_map;
use secrecy::SecretString;
use tokio_postgres::{error::SqlState, Client, NoTls};

use super::common::{get_pg_params, pg_docker_image, PG_PASSWORD};
use crate::docker::{ContainerRunnerBuilder, RunningContainer};

const POOL_APPLICATION: &str = "pool-under-test";

/// A PostgreSQL server with exactly `max_connections` slots, none of them reserved.
struct Server {
    port: usize,
    container: RunningContainer,
}

impl Server {
    async fn start(max_connections: usize) -> Self {
        let port = crate::get_random_port();
        let container = ContainerRunnerBuilder::new(format!("dtp53300-postgres-{port}"))
            .image(pg_docker_image("postgres:latest", None))
            .add_port_binding(5432, port.try_into().expect("a TCP port"))
            .add_env_var("POSTGRES_PASSWORD", PG_PASSWORD)
            .add_cmd_arg("postgres")
            .add_cmd_arg("-c")
            .add_cmd_arg(&format!("max_connections={max_connections}"))
            .add_cmd_arg("-c")
            .add_cmd_arg("superuser_reserved_connections=0")
            .healthcheck(HealthConfig {
                // `pg_isready` takes a connection slot, so it must not run again once the
                // server is up. TCP, because the image's setup server has only a socket.
                test: Some(vec![
                    "CMD-SHELL".to_string(),
                    "test -e /tmp/ready || (pg_isready -h 127.0.0.1 -U postgres && touch /tmp/ready)"
                        .to_string(),
                ]),
                interval: Some(500_000_000),
                timeout: Some(2_000_000_000),
                retries: Some(60),
                start_period: None,
                start_interval: None,
            })
            .build()
            .expect("a container definition")
            .run()
            .await
            .expect("PostgreSQL container to start");
        Self { port, container }
    }

    async fn connect_as(&self, user: &str) -> Result<Client, tokio_postgres::Error> {
        let (client, connection) = tokio_postgres::Config::new()
            .host("127.0.0.1")
            .port(self.port.try_into().expect("a TCP port"))
            .user(user)
            .password(PG_PASSWORD)
            .dbname("postgres")
            .connect(NoTls)
            .await?;
        tokio::spawn(connection);
        Ok(client)
    }

    async fn connect(&self) -> Result<Client, tokio_postgres::Error> {
        self.connect_as("postgres").await
    }

    /// Takes every slot that is left, and proves that the server then refuses with 53300.
    async fn fill(&self) -> Vec<Client> {
        let mut held = Vec::new();
        loop {
            match self.connect().await {
                Ok(client) => held.push(client),
                Err(e) => {
                    assert_eq!(
                        e.code(),
                        Some(&SqlState::TOO_MANY_CONNECTIONS),
                        "the server must refuse because it is full, got: {e:?}"
                    );
                    return held;
                }
            }
        }
    }

    fn pool_params(&self, params: &[(&str, &str)]) -> HashMap<String, SecretString> {
        let mut all: HashMap<String, String> = get_pg_params(self.port);
        all.insert("pg_host".to_string(), "127.0.0.1".to_string());
        all.insert("application_name".to_string(), POOL_APPLICATION.to_string());
        all.extend(params.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        to_secret_map(all)
    }

    async fn pool(&self, params: &[(&str, &str)]) -> Arc<PostgresConnectionPool> {
        let pool = PostgresConnectionPool::new(self.pool_params(params)).await;
        Arc::new(pool.expect("a connection pool"))
    }

    async fn stop(&self) {
        self.container
            .remove()
            .await
            .expect("container to be removed");
    }
}

/// Runs one query of `seconds` through the pool, and returns how long it took, the wait
/// for a connection included, or the error of the checkout.
async fn query(pool: Arc<PostgresConnectionPool>, seconds: f64) -> Result<Duration, String> {
    let started = Instant::now();
    let conn = pool.connect_direct().await.map_err(|e| e.to_string())?;
    let row = conn
        .conn
        .query_one("SELECT 42 FROM pg_sleep($1)", &[&seconds])
        .await
        .map_err(|e| format!("query: {e:?}"))?;
    assert_eq!(row.get::<_, i32>(0), 42);
    Ok(started.elapsed())
}

/// Polls until the server reports `expected` connections from the pools, `active` of them
/// running a query.
async fn wait_for_pool_connections(admin: &Client, expected: i64, active: i64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let row = admin
            .query_one(
                "SELECT count(*), count(*) FILTER (WHERE state = 'active')
                 FROM pg_stat_activity WHERE application_name = $1",
                &[&POOL_APPLICATION],
            )
            .await
            .expect("pg_stat_activity");
        let seen: (i64, i64) = (row.get(0), row.get(1));
        if seen == (expected, active) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "expected {expected} pooled connections with {active} active, the server has {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Eight queries on a pool of five, on a server with room for only three of the five:
/// the other five queries wait for one of the pool's own connections.
#[tokio::test]
async fn queries_wait_for_a_pooled_connection_when_the_server_is_full() {
    let server = Server::start(10).await;
    let admin = server.connect().await.expect("an admin connection");
    let pool = server
        .pool(&[
            ("connection_pool_size", "5"),
            ("connection_pool_min_idle", "1"),
        ])
        .await;

    let mut queries = tokio::task::JoinSet::new();
    for _ in 0..2 {
        queries.spawn(query(Arc::clone(&pool), 2.0));
    }
    // Two connections run a query, and the third is the idle one the pool keeps.
    wait_for_pool_connections(&admin, 3, 2).await;
    let held = server.fill().await;
    for _ in 0..6 {
        queries.spawn(query(Arc::clone(&pool), 2.0));
    }

    let results = queries.join_all().await;
    let failed: Vec<_> = results.iter().filter_map(|r| r.as_ref().err()).collect();
    assert!(
        failed.is_empty(),
        "{} of 8 queries failed: {failed:#?}",
        failed.len()
    );
    let waited = results
        .iter()
        .flatten()
        .filter(|took| **took > Duration::from_millis(2500))
        .count();
    assert_eq!(
        waited, 5,
        "three queries have a connection at once and five wait: {results:?}"
    );
    wait_for_pool_connections(&admin, 3, 0).await;

    drop(held);
    server.stop().await;
}

/// The pool's own connection stays busy, and the slot comes from another client.
#[tokio::test]
async fn a_waiting_query_takes_a_slot_that_another_client_frees() {
    let server = Server::start(5).await;
    let pool = server.pool(&[("connection_pool_size", "2")]).await;
    let busy = pool.connect_direct().await.expect("the first connection");
    let mut held = server.fill().await;

    let waiting = tokio::spawn(query(Arc::clone(&pool), 0.0));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !waiting.is_finished(),
        "the query must wait while no slot is free: {:?}",
        waiting.await
    );
    drop(held.pop());
    let took = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("the pool must ask the server again")
        .expect("the task to finish")
        .expect("the query to succeed");
    assert!(took >= Duration::from_secs(1), "{took:?}");

    drop((busy, held));
    server.stop().await;
}

/// The pool's connections are all closed, so none of its own can come back to it.
#[tokio::test]
async fn a_query_waits_for_a_slot_when_its_pool_has_nothing_open() {
    let server = Server::start(5).await;
    let admin = server.connect().await.expect("an admin connection");
    let pool = server.pool(&[("connection_pool_size", "2")]).await;
    admin
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1",
            &[&POOL_APPLICATION],
        )
        .await
        .expect("to close the pool's connection");
    wait_for_pool_connections(&admin, 0, 0).await;
    let mut held = server.fill().await;

    let waiting = tokio::spawn(query(Arc::clone(&pool), 0.0));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !waiting.is_finished(),
        "the query must wait while no slot is free: {:?}",
        waiting.await
    );
    drop(held.pop());
    tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("the pool must ask the server again")
        .expect("the task to finish")
        .expect("the query to succeed");

    drop((admin, held));
    server.stop().await;
}

/// A role at its `CONNECTION LIMIT` is refused with the same SQLSTATE and other words.
#[tokio::test]
async fn a_query_waits_when_its_role_is_at_its_connection_limit() {
    let server = Server::start(10).await;
    let admin = server.connect().await.expect("an admin connection");
    admin
        .batch_execute(&format!(
            "CREATE ROLE limited LOGIN PASSWORD '{PG_PASSWORD}' CONNECTION LIMIT 2"
        ))
        .await
        .expect("to create the role");
    let pool = server
        .pool(&[("pg_user", "limited"), ("connection_pool_size", "3")])
        .await;
    let first = server.connect_as("limited").await.expect("one connection");
    let busy = pool.connect_direct().await.expect("the pool's connection");
    let refused = server.connect_as("limited").await;
    let refused = refused.expect_err("the role must be at its limit");
    assert_eq!(refused.code(), Some(&SqlState::TOO_MANY_CONNECTIONS));

    let waiting = tokio::spawn(query(Arc::clone(&pool), 0.0));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !waiting.is_finished(),
        "the query must wait while the role is at its limit: {:?}",
        waiting.await
    );
    drop(busy);
    waiting
        .await
        .expect("the task to finish")
        .expect("the query to succeed");

    drop((first, admin));
    server.stop().await;
}

/// Two pools, such as two datasets on one server, want five connections each, and the
/// server has six.
#[tokio::test]
async fn two_pools_share_the_last_slots_of_a_server() {
    let server = Server::start(6).await;
    let params = [
        ("connection_pool_size", "5"),
        ("connection_pool_min_idle", "1"),
    ];
    let pools = [server.pool(&params).await, server.pool(&params).await];

    let mut queries = tokio::task::JoinSet::new();
    for pool in &pools {
        for _ in 0..8 {
            queries.spawn(query(Arc::clone(pool), 0.5));
        }
    }
    let results = queries.join_all().await;
    let failed: Vec<_> = results.iter().filter_map(|r| r.as_ref().err()).collect();
    assert!(
        failed.is_empty(),
        "{} of 16 queries failed: {failed:#?}",
        failed.len()
    );
    // Ten connections would run the 16 queries in two rounds of 0.5 s, and six need three.
    let slowest = results.iter().flatten().max().expect("16 queries");
    assert!(*slowest >= Duration::from_millis(1500), "{results:?}");

    drop(pools);
    server.stop().await;
}

/// Hands out the password, and takes the server's last slot for a second when it is asked
/// the second time: after the connection that tests the server and before the pool's first.
struct SlotThief {
    server: Arc<Server>,
    calls: AtomicUsize,
}

#[async_trait]
impl PasswordProvider for SlotThief {
    async fn get_password(&self) -> Result<SecretString, Box<dyn std::error::Error + Send + Sync>> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 1 {
            // The server can still count the connection that tested it.
            let stolen = loop {
                match self.server.connect().await {
                    Ok(client) => break client,
                    Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            };
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                drop(stolen);
            });
        }
        Ok(SecretString::from(PG_PASSWORD))
    }
}

/// A pool tests the server with one connection, closes it, and then opens its first. A
/// server that is full by then delays the pool and does not fail it.
#[tokio::test]
async fn a_pool_being_created_waits_for_a_slot() {
    let server = Arc::new(Server::start(5).await);
    let mut held = server.fill().await;
    held.pop();
    for min_idle in [None, Some("1")] {
        // Wait for the last free slot, which the previous pool or client has just left.
        while server.connect().await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;

        let thief = SlotThief {
            server: Arc::clone(&server),
            calls: AtomicUsize::new(0),
        };
        let mut params = vec![("connection_pool_size", "2")];
        params.extend(min_idle.map(|n| ("connection_pool_min_idle", n)));
        let started = Instant::now();
        let pool = PostgresConnectionPool::new_with_password_provider(
            server.pool_params(&params),
            Arc::new(thief),
        )
        .await;
        let elapsed = started.elapsed();
        if let Err(e) = pool {
            panic!("min_idle {min_idle:?}: failed after {elapsed:?}: {e}");
        }
        assert!(
            elapsed >= Duration::from_secs(1) && elapsed < Duration::from_secs(5),
            "min_idle {min_idle:?}: the slot comes free after 1 s, the pool took {elapsed:?}"
        );
    }

    drop(held);
    server.stop().await;
}

/// No slot comes free: the error is the server's answer, at the pool's connection timeout.
#[tokio::test]
async fn a_query_that_never_gets_a_slot_reports_the_refusal() {
    let server = Server::start(5).await;
    let pool = server.pool(&[("connection_pool_size", "2")]).await;
    let busy = pool.connect_direct().await.expect("the first connection");
    let held = server.fill().await;

    let started = Instant::now();
    let error = query(Arc::clone(&pool), 0.0)
        .await
        .expect_err("no slot comes free");
    let elapsed = started.elapsed();
    assert_eq!(
        error,
        "PostgreSQL connection failed: timed out waiting for a connection while the server refused new ones (db error: FATAL: sorry, too many clients already). Reduce concurrent queries or the connection pool size, or raise the server's connection limit."
    );
    assert!(
        elapsed >= Duration::from_secs(30) && elapsed < Duration::from_secs(32),
        "the pool's connection timeout is 30 s, the query failed after {elapsed:?}"
    );

    drop((busy, held));
    server.stop().await;
}

/// Once the server goes away, the queries that waited for a slot fail with that error.
#[tokio::test]
async fn a_query_waiting_for_a_slot_fails_fast_when_the_server_stops() {
    let server = Server::start(5).await;
    let pool = server.pool(&[("connection_pool_size", "2")]).await;
    let busy = pool.connect_direct().await.expect("the first connection");
    let held = server.fill().await;

    let waiting = tokio::spawn(query(Arc::clone(&pool), 0.0));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !waiting.is_finished(),
        "the query must wait while no slot is free: {:?}",
        waiting.await
    );
    server.stop().await;
    let stopped = Instant::now();
    let error = waiting
        .await
        .expect("the task to finish")
        .expect_err("there is no server");
    assert!(
        stopped.elapsed() < Duration::from_secs(3),
        "the query failed {:?} after the server stopped",
        stopped.elapsed()
    );
    assert!(
        error.ends_with("Ensure the PostgreSQL server is running and reachable."),
        "{error}"
    );

    drop((busy, held));
}
