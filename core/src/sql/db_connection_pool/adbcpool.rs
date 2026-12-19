// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use adbc_core::{Connection, Database, Statement};
use arrow::array::RecordBatch;
use async_trait::async_trait;
use r2d2_adbc::{AdbcConnectionManager, AdbcError};
use secrecy::{ExposeSecret, SecretString};
use sha2::{Digest, Sha256};
use snafu::{prelude::*, ResultExt};
use std::collections::HashMap;
use std::sync::Arc;

use crate::sql::db_connection_pool::dbconnection::adbcconn::CancellableStatement;
use crate::sql::db_connection_pool::dbconnection::{
    adbcconn::AdbcDbConnection, DbConnection, SyncDbConnection,
};

use super::{runtime::run_async_with_tokio, DbConnectionPool, JoinPushDown, Result};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("ADBC Database initialization failed.\n{source}"))]
    AdbcInitializationError { source: adbc_core::error::Error },

    #[snafu(display("ADBC Connection failed to execute.\n{source}"))]
    ConnectionExecutionError { source: adbc_core::error::Error },

    #[snafu(display(
        "ADBC connection failed.\n{source}\nAdjust the connection pool parameters or sufficient capacity."
    ))]
    ConnectionPoolError { source: r2d2::Error },
}

pub struct AdbcConnectionPoolBuilder<D>
where
    D: Database + Send,
    D::ConnectionType: Connection + Send + Sync,
    <D::ConnectionType as Connection>::StatementType: CancellableStatement,
{
    database: D,
    connection_options: Option<HashMap<String, String>>,
    max_size: Option<u32>,
    min_idle: Option<u32>,
    join_push_down: JoinPushDown,
    session_statements: Vec<String>,
}

/// Statements each connection runs once, when the pool opens it, before the pool hands it
/// out. A statement that fails fails the connection, so no connection is used without them.
#[derive(Debug)]
struct SessionStatements(Arc<[String]>);

impl<C> r2d2::CustomizeConnection<C, AdbcError> for SessionStatements
where
    C: Connection + Send + 'static,
{
    fn on_acquire(&self, conn: &mut C) -> std::result::Result<(), AdbcError> {
        for sql in self.0.iter() {
            run_session_statement(conn, sql).map_err(|source| {
                AdbcError(adbc_core::error::Error {
                    message: format!(
                        "the connection could not run `{sql}`, which every connection of this \
                         pool runs first: {}",
                        source.message
                    ),
                    ..source
                })
            })?;
        }
        Ok(())
    }
}

fn run_session_statement<C: Connection>(conn: &mut C, sql: &str) -> adbc_core::error::Result<()> {
    let mut statement = conn.new_statement()?;
    statement.set_sql_query(sql)?;
    statement.execute_update()?;
    Ok(())
}

pub fn hash_db_options(
    driver: &str,
    db_options: &HashMap<String, SecretString>,
    conn_options: &HashMap<String, String>,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(driver.as_bytes());
    db_options.iter().for_each(|(key, value)| {
        hasher.update(key.as_bytes());
        hasher.update(value.expose_secret().as_bytes());
    });
    conn_options.iter().for_each(|(key, value)| {
        hasher.update(key.as_bytes());
        hasher.update(value.as_bytes());
    });
    hasher.finalize().iter().fold(String::new(), |mut hash, b| {
        hash.push_str(&format!("{b:02x}"));
        hash
    })
}

impl<D> AdbcConnectionPoolBuilder<D>
where
    D: Database + Send,
    D::ConnectionType: Connection + Send + Sync,
    <D::ConnectionType as Connection>::StatementType: CancellableStatement,
{
    pub fn new(database: D) -> Self {
        Self {
            database,
            connection_options: None,
            max_size: None,
            min_idle: None,
            join_push_down: JoinPushDown::Disallow,
            session_statements: Vec::new(),
        }
    }

    /// Statements every connection runs once, when the pool opens it and before anything
    /// else uses it, such as `SET timezone TO 'UTC'`. A connection whose statement fails is
    /// not handed out: the pool reports the failure, with the statement, when it gives up.
    pub fn with_session_statements<I: IntoIterator<Item = String>>(
        mut self,
        statements: I,
    ) -> Self {
        self.session_statements.extend(statements);
        self
    }

    pub fn with_conn_options<I: IntoIterator<Item = (String, String)>>(
        mut self,
        connection_options: I,
    ) -> Self {
        if let Some(existing) = &mut self.connection_options {
            existing.extend(connection_options);
        } else {
            self.connection_options = Some(connection_options.into_iter().collect());
        }

        self
    }

    pub fn with_max_size(mut self, size: Option<u32>) -> Self {
        self.max_size = size;
        self
    }

    pub fn with_min_idle(mut self, size: Option<u32>) -> Self {
        self.min_idle = size;
        self
    }

    pub fn with_join_push_down(mut self, join_push_down: JoinPushDown) -> Self {
        self.join_push_down = join_push_down;
        self
    }

    pub fn build(self) -> Result<ADBCPool<D>> {
        let mut pool_builder = r2d2::Pool::builder();

        if let Some(size) = self.max_size {
            pool_builder = pool_builder.max_size(size);
        }
        if self.min_idle.is_some() {
            pool_builder = pool_builder.min_idle(self.min_idle);
        }
        if !self.session_statements.is_empty() {
            pool_builder = pool_builder
                .connection_customizer(Box::new(SessionStatements(self.session_statements.into())));
        }

        // let opts = ;
        let database = self.database;
        let manager: AdbcConnectionManager<D>;
        if let Some(opts) = self.connection_options {
            manager = AdbcConnectionManager::with_options(database, opts);
        } else {
            manager = AdbcConnectionManager::new(database);
        }
        let pool = Arc::new(pool_builder.build(manager).context(ConnectionPoolSnafu)?);
        Ok(ADBCPool {
            pool,
            join_push_down: self.join_push_down,
        })
    }
}

#[derive(Clone)]
pub struct ADBCPool<D>
where
    D: Database + Send + 'static,
    D::ConnectionType: Connection + Send + Sync,
    <D::ConnectionType as Connection>::StatementType: CancellableStatement,
{
    pool: Arc<r2d2::Pool<AdbcConnectionManager<D>>>,
    join_push_down: JoinPushDown,
}

impl<D> std::fmt::Debug for ADBCPool<D>
where
    D: Database + Send + 'static,
    D::ConnectionType: Connection + Send + Sync,
    <D::ConnectionType as Connection>::StatementType: CancellableStatement,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ADBCPool")
    }
}

impl<D> ADBCPool<D>
where
    D: Database + Send + 'static,
    D::ConnectionType: Connection + Send + Sync,
    <D::ConnectionType as Connection>::StatementType: CancellableStatement,
{
    pub fn new(db: D, conn_options: Option<HashMap<String, String>>) -> Result<Self> {
        let builder = AdbcConnectionPoolBuilder::new(db);
        let builder = if let Some(opts) = conn_options {
            builder.with_conn_options(opts)
        } else {
            builder
        };
        builder.build()
    }

    pub fn connect_sync(
        self: Arc<Self>,
    ) -> Result<Box<dyn DbConnection<r2d2::PooledConnection<AdbcConnectionManager<D>>, RecordBatch>>>
    {
        let pool = Arc::clone(&self.pool);
        let conn: r2d2::PooledConnection<AdbcConnectionManager<D>> =
            pool.get().context(ConnectionPoolSnafu)?;

        Ok(Box::new(AdbcDbConnection::new(conn)))
    }
}

#[async_trait]
impl<D> DbConnectionPool<r2d2::PooledConnection<AdbcConnectionManager<D>>, RecordBatch>
    for ADBCPool<D>
where
    D: Database + Send + 'static,
    D::ConnectionType: Connection + Send + Sync,
    <D::ConnectionType as Connection>::StatementType: CancellableStatement,
{
    async fn connect(
        &self,
    ) -> Result<Box<dyn DbConnection<r2d2::PooledConnection<AdbcConnectionManager<D>>, RecordBatch>>>
    {
        // `r2d2::Pool::get()` is synchronous and may block until a connection is
        // free or a new one is opened. Run it on the blocking pool so awaiting
        // `connect()` yields instead of stalling Tokio workers (and unrelated
        // async work such as health checks) under concurrent initialization.
        // `run_async_with_tokio` keeps this usable from non-Tokio executors/FFI.
        let pool = Arc::clone(&self.pool);

        let connect = async move || -> Result<
            Box<dyn DbConnection<r2d2::PooledConnection<AdbcConnectionManager<D>>, RecordBatch>>,
        > {
            let conn: r2d2::PooledConnection<AdbcConnectionManager<D>> =
                tokio::task::spawn_blocking(move || pool.get())
                    .await
                    .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?
                    .context(ConnectionPoolSnafu)?;

            Ok(Box::new(AdbcDbConnection::new(conn))
                as Box<
                    dyn DbConnection<
                        r2d2::PooledConnection<AdbcConnectionManager<D>>,
                        RecordBatch,
                    >,
                >)
        };
        run_async_with_tokio(connect).await
    }

    fn join_push_down(&self) -> JoinPushDown {
        self.join_push_down.clone()
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use adbc_core::options::{AdbcVersion, OptionDatabase};
    use adbc_core::{Driver, LOAD_FLAG_DEFAULT};
    use adbc_driver_manager::{ManagedDatabase, ManagedDriver};

    fn try_get_db() -> Result<ManagedDatabase, adbc_core::error::Error> {
        let mut driver = ManagedDriver::load_from_name(
            "duckdb",
            None,
            AdbcVersion::V110,
            LOAD_FLAG_DEFAULT,
            None,
        )?;

        driver.new_database_with_opts([(
            OptionDatabase::Other("path".to_string()),
            ":memory:".into(),
        )])
    }

    fn try_get_sqlite() -> Result<ManagedDatabase, adbc_core::error::Error> {
        let mut driver = ManagedDriver::load_from_name(
            "sqlite",
            None,
            AdbcVersion::V110,
            LOAD_FLAG_DEFAULT,
            None,
        )?;
        driver.new_database()
    }

    /// Each connection runs the pool's session statements before it is handed out, and a
    /// statement that fails names itself in the error. `case_sensitive_like` is a setting of
    /// the connection, so it shows on the one the pool hands out only if the pool ran it there.
    #[tokio::test]
    async fn a_connection_runs_the_session_statements_first() {
        let db = match try_get_sqlite() {
            Ok(db) => db,
            Err(err) => {
                eprintln!(
                    "Skipping a_connection_runs_the_session_statements_first because the SQLite ADBC driver was not found: {err}"
                );
                return;
            }
        };
        let pool = AdbcConnectionPoolBuilder::new(db)
            .with_session_statements(["PRAGMA case_sensitive_like = ON".to_string()])
            .with_max_size(Some(2))
            .build()
            .expect("ADBC Connection pool to be created");
        for _ in 0..2 {
            let conn = pool
                .connect()
                .await
                .expect("ADBC Connection should be established");
            let conn = conn
                .as_sync()
                .expect("ADBC Connection should be synchronous");
            let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(
                conn.query_arrow("SELECT 'a' LIKE 'A' AS folds", &[], None)
                    .expect("Query should succeed"),
            )
            .await
            .expect("Rows should be read");
            let folds = arrow::util::pretty::pretty_format_batches(&batches)
                .expect("format")
                .to_string();
            assert!(
                folds.contains("| 0     |"),
                "LIKE still folds case:\n{folds}"
            );
        }

        let mut driver = ManagedDriver::load_from_name(
            "sqlite",
            None,
            AdbcVersion::V110,
            LOAD_FLAG_DEFAULT,
            None,
        )
        .expect("the driver loaded above");
        let mut conn = driver
            .new_database()
            .expect("database")
            .new_connection()
            .expect("connection");
        let failing = SessionStatements(vec!["SELECT * FROM no_such_table".to_string()].into());
        let err = r2d2::CustomizeConnection::on_acquire(&failing, &mut conn)
            .expect_err("a failing session statement fails the connection");
        assert!(
            err.0
                .message
                .contains("the connection could not run `SELECT * FROM no_such_table`"),
            "{}",
            err.0.message
        );
    }

    #[tokio::test]
    async fn test_adbc_connection_pool() {
        let db = match try_get_db() {
            Ok(db) => db,
            Err(err) => {
                eprintln!(
                    "Skipping test_adbc_connection_pool because DuckDB ADBC driver was not found: {err}"
                );
                return;
            }
        };

        let pool = ADBCPool::new(db, None).expect("ADBC Connection pool to be created");

        let conn = pool
            .connect()
            .await
            .expect("ADBC Connection should be established");

        let conn = conn
            .as_sync()
            .expect("ADBC Connection should be synchronous");

        conn.execute("CREATE TABLE test (a INTEGER, b VARCHAR)", &[])
            .expect("Table should be created");
        conn.execute("INSERT INTO test VALUES (1, 'a')", &[])
            .expect("Data should be inserted");

        conn.query_arrow("SELECT * FROM test", &[], None)
            .expect("Query should succeed");
    }
}
