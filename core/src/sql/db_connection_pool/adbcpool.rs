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

use adbc_core::constants::{
    ADBC_CONNECTION_OPTION_AUTOCOMMIT, ADBC_INFO_DRIVER_NAME, ADBC_OPTION_VALUE_DISABLED,
    ADBC_OPTION_VALUE_ENABLED,
};
use adbc_core::error::Status;
use adbc_core::options::{InfoCode, OptionConnection};
use adbc_core::{Connection, Database, Statement};
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, RecordBatchReader, UnionArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, UInt32Type};
use async_trait::async_trait;
use r2d2_adbc::{AdbcConnectionManager, AdbcError};
use secrecy::{ExposeSecret, SecretString};
use sha2::{Digest, Sha256};
use snafu::{prelude::*, ResultExt};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use crate::sql::db_connection_pool::dbconnection::adbcconn::CancellableStatement;
use crate::sql::db_connection_pool::dbconnection::{
    adbcconn::AdbcDbConnection, DbConnection, SyncDbConnection,
};

use super::{runtime::run_async_with_tokio, DbConnectionPool, JoinPushDown, Result};
use crate::util::zoned_timestamps::ZonedTimestamps;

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

    #[snafu(display(
        "The ADBC pool handed out a connection without preparing it for its server. Report a bug."
    ))]
    ServerNotPrepared,
}

/// The name the `PostgreSQL` ADBC driver reports for itself
/// ([`InfoCode::DriverName`]), whatever the file or the manifest it is loaded from.
pub const POSTGRES_DRIVER_NAME: &str = "ADBC PostgreSQL Driver";

/// The statement every connection of the `PostgreSQL` driver runs first; the `PostgreSQL` pool
/// runs the same one. `DataFusion` evaluates `date_trunc`, `extract` and casts on a timestamp in
/// UTC, and the server evaluates them in the session time zone.
pub const SET_SESSION_TIME_ZONE: &str = "SET timezone TO 'UTC'";

/// The server's version and the session's time zone, in one round trip. Schema-qualified, so
/// a `version()` or `current_setting()` in the `search_path` cannot answer.
const POSTGRES_SERVER_SQL: &str =
    "SELECT pg_catalog.version(), pg_catalog.current_setting('TimeZone')";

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

/// Prepares each connection once, when the pool opens it and before the pool hands it out. A
/// connection of the `PostgreSQL` driver runs [`SET_SESSION_TIME_ZONE`], must then report a
/// session in UTC, and gives the pool the rule of zoned timestamps of the server's version. A
/// connection that cannot be prepared is not handed out: the pool reports why when it gives up.
#[derive(Debug)]
struct SessionSetup {
    /// Statements every connection runs after that; tests run the mechanism through them.
    statements: Arc<[String]>,
    /// Set by the first connection: the server's rule, or `None` for a driver other than the
    /// `PostgreSQL` one. One pool reaches one server, so every connection finds the same.
    zoned_timestamps: Arc<OnceLock<Option<ZonedTimestamps>>>,
}

impl<C> r2d2::CustomizeConnection<C, AdbcError> for SessionSetup
where
    C: Connection + Send + 'static,
{
    fn on_acquire(&self, conn: &mut C) -> std::result::Result<(), AdbcError> {
        let postgres = driver_name(conn)
            .map_err(|source| {
                AdbcError(adbc_core::error::Error {
                    message: format!(
                        "Spice could not tell whether the connection's driver is \
                         `{POSTGRES_DRIVER_NAME}`, whose sessions it must run in UTC: {}",
                        source.message
                    ),
                    ..source
                })
            })?
            .as_deref()
            == Some(POSTGRES_DRIVER_NAME);
        let rule = if postgres {
            Some(prepare_postgres_session(conn).map_err(AdbcError)?)
        } else {
            None
        };
        // One pool reaches one server through one driver. A connection that reports otherwise
        // than the pool's first is refused, so that no table sends SQL written for a session
        // in UTC to a session that is not, or the other way around.
        let pool_is_postgres = self.zoned_timestamps.get_or_init(|| rule).is_some();
        if pool_is_postgres != postgres {
            return Err(AdbcError(adbc_core::error::Error::with_message_and_status(
                format!(
                    "the connection's driver {} `{POSTGRES_DRIVER_NAME}`, and the pool's first \
                     connection's {}; Spice uses a pool only through one driver",
                    if postgres {
                        "reports"
                    } else {
                        "does not report"
                    },
                    if pool_is_postgres { "did" } else { "did not" },
                ),
                Status::InvalidState,
            )));
        }
        for sql in self.statements.iter() {
            run_session_statement(conn, sql).map_err(AdbcError)?;
        }
        Ok(())
    }
}

/// The name the driver of `conn` reports for itself; see [`reported_driver_name`].
fn driver_name<C: Connection>(conn: &C) -> adbc_core::error::Result<Option<String>> {
    reported_driver_name(conn.get_info(Some(HashSet::from([InfoCode::DriverName]))))
}

/// The driver name in a reply to `GetInfo`. `None` when the driver has no `GetInfo` or leaves
/// the name out of its reply: the `PostgreSQL` driver always reports its name.
///
/// # Errors
///
/// When `GetInfo` fails otherwise, or its reply cannot be read: the driver is then unknown, so
/// it may be the `PostgreSQL` one.
fn reported_driver_name(
    info: adbc_core::error::Result<Box<dyn RecordBatchReader + Send + 'static>>,
) -> adbc_core::error::Result<Option<String>> {
    let reader = match info {
        Ok(reader) => reader,
        Err(e) if e.status == Status::NotImplemented => return Ok(None),
        Err(e) => return Err(e),
    };
    let unreadable = |what: String| {
        adbc_core::error::Error::with_message_and_status(
            format!("the driver's reply to `GetInfo` {what}"),
            Status::Internal,
        )
    };
    for batch in reader {
        let batch = batch.map_err(|e| unreadable(format!("could not be read: {e}")))?;
        if batch.num_rows() == 0 {
            continue;
        }
        let (Some(codes), Some(values)) = (
            batch
                .columns()
                .first()
                .and_then(|codes| codes.as_primitive_opt::<UInt32Type>()),
            batch
                .columns()
                .get(1)
                .and_then(|values| values.as_any().downcast_ref::<UnionArray>()),
        ) else {
            return Err(unreadable(format!(
                "has the columns {}, not a code and a union of values",
                batch.schema()
            )));
        };
        for row in 0..batch.num_rows() {
            if codes.value(row) != ADBC_INFO_DRIVER_NAME {
                continue;
            }
            let value = values.value(row);
            return match value.as_string_opt::<i32>() {
                Some(name) if !name.is_null(0) => Ok(Some(name.value(0).to_string())),
                Some(_) => Err(unreadable("gives the driver's name as null".to_string())),
                None => Err(unreadable(format!(
                    "gives the driver's name as {}, not as text",
                    value.data_type()
                ))),
            };
        }
    }
    Ok(None)
}

/// Runs [`SET_SESSION_TIME_ZONE`] on a connection of the `PostgreSQL` driver, and gives the rule
/// of zoned timestamps of its server.
///
/// # Errors
///
/// When the statement fails, when the server does not report its version and the session's
/// time zone, when the session is not in UTC after the statement, or when the connection does
/// not say whether it commits each statement, or fails to commit.
fn prepare_postgres_session<C: Connection>(
    conn: &mut C,
) -> adbc_core::error::Result<ZonedTimestamps> {
    run_session_statement(conn, SET_SESSION_TIME_ZONE)?;
    let rule = read_zoned_timestamps(conn, POSTGRES_SERVER_SQL)?;
    // With autocommit off the statements above run in a transaction, which a later rollback
    // would undo. Committing it hands the connection out idle, with its session in UTC.
    let autocommit = conn
        .get_option_string(OptionConnection::AutoCommit)
        .map_err(|source| adbc_core::error::Error {
            message: format!(
                "Spice could not read whether the connection commits each statement \
                 (`{ADBC_CONNECTION_OPTION_AUTOCOMMIT}`), which it needs to know to keep the session in UTC: {}",
                source.message
            ),
            ..source
        })?;
    match autocommit.as_str() {
        ADBC_OPTION_VALUE_ENABLED => {}
        ADBC_OPTION_VALUE_DISABLED => conn.commit()?,
        other => {
            return Err(adbc_core::error::Error::with_message_and_status(
                format!(
                    "the connection reports `{ADBC_CONNECTION_OPTION_AUTOCOMMIT}` as '{other}', neither \
                     '{ADBC_OPTION_VALUE_ENABLED}' nor '{ADBC_OPTION_VALUE_DISABLED}', so Spice \
                     cannot tell whether the session stays in UTC"
                ),
                Status::InvalidState,
            ))
        }
    }
    Ok(rule)
}

fn run_session_statement<C: Connection>(conn: &mut C, sql: &str) -> adbc_core::error::Result<()> {
    let run = |conn: &mut C| -> adbc_core::error::Result<()> {
        let mut statement = conn.new_statement()?;
        statement.set_sql_query(sql)?;
        statement.execute_update()?;
        Ok(())
    };
    run(conn).map_err(|source| adbc_core::error::Error {
        message: format!(
            "the connection could not run `{sql}`, which Spice runs on every connection to this \
             source first: {}",
            source.message
        ),
        ..source
    })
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
    /// else uses it. A connection whose statement fails is not handed out: the pool reports
    /// the failure, with the statement, when it gives up. Tests run the mechanism that
    /// prepares a `PostgreSQL` session on another engine through this.
    #[cfg(test)]
    pub(crate) fn with_session_statements<I: IntoIterator<Item = String>>(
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
        let zoned_timestamps = Arc::new(OnceLock::new());
        pool_builder = pool_builder.connection_customizer(Box::new(SessionSetup {
            statements: self.session_statements.into(),
            zoned_timestamps: Arc::clone(&zoned_timestamps),
        }));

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
            zoned_timestamps,
        })
    }
}

/// The rule of zoned timestamps for a server that answers `sql` with its version and the
/// session's time zone.
///
/// # Errors
///
/// When the server does not answer with both, or when the session's time zone is not UTC.
fn read_zoned_timestamps<C: Connection>(
    conn: &mut C,
    sql: &str,
) -> adbc_core::error::Result<ZonedTimestamps> {
    let refused = |reason: String| {
        adbc_core::error::Error::with_message_and_status(
            format!(
                "Spice sends times to PostgreSQL only on a session it has checked is in UTC, so \
                 that the server answers as Spice computes, and {reason}"
            ),
            Status::InvalidState,
        )
    };
    let (version, time_zone) = query_two_texts(conn, sql)
        .map_err(|e| refused(format!("the server did not answer `{sql}`: {e}")))?
        .ok_or_else(|| {
            refused(format!(
                "the server answered `{sql}` without a version and a time zone"
            ))
        })?;
    let utc = time_zone.eq_ignore_ascii_case("UTC") || time_zone.eq_ignore_ascii_case("Etc/UTC");
    if !utc {
        return Err(refused(format!(
            "the session runs in the time zone '{time_zone}' after `{SET_SESSION_TIME_ZONE}`. \
             Check that the server, or a proxy in front of it, keeps the time zone a session sets"
        )));
    }
    Ok(ZonedTimestamps::for_server(&version))
}

/// The first two columns of the first row `sql` returns, as text.
fn query_two_texts<C: Connection>(
    conn: &mut C,
    sql: &str,
) -> std::result::Result<Option<(String, String)>, Box<dyn std::error::Error + Send + Sync>> {
    let mut statement = conn.new_statement()?;
    statement.set_sql_query(sql)?;
    let reader = statement.execute()?;
    if reader.schema().fields().len() < 2 {
        return Ok(None);
    }
    for batch in reader {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        let text =
            |column: &ArrayRef| -> std::result::Result<Option<String>, arrow::error::ArrowError> {
                let column = cast(column, &DataType::Utf8)?;
                let column = column.as_string::<i32>();
                Ok((!column.is_null(0)).then(|| column.value(0).to_string()))
            };
        return Ok(text(batch.column(0))?.zip(text(batch.column(1))?));
    }
    Ok(None)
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
    /// See [`SessionSetup::zoned_timestamps`].
    zoned_timestamps: Arc<OnceLock<Option<ZonedTimestamps>>>,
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

    /// The rule of zoned timestamps for the pool's tables: the server's, for a pool of the
    /// `PostgreSQL` driver, whose connections run their sessions in UTC, and `None` for any
    /// other driver, whose tables send each time as the dialect writes it.
    ///
    /// The first connection the pool opens finds the rule; this opens one if the pool has none
    /// yet.
    ///
    /// # Errors
    ///
    /// When the pool cannot open a connection.
    pub async fn zoned_timestamps(&self) -> Result<Option<ZonedTimestamps>> {
        if let Some(rule) = self.zoned_timestamps.get() {
            return Ok(rule.clone());
        }
        drop(DbConnectionPool::connect(self).await?);
        match self.zoned_timestamps.get() {
            Some(rule) => Ok(rule.clone()),
            None => Err(Box::new(Error::ServerNotPrepared)),
        }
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

    /// Skips a check whose driver or server this machine does not have, except in CI, whose
    /// test job provides each of them (`.github/workflows/pr.yaml`): there a missing one fails
    /// the test rather than letting it pass without running.
    fn skip_outside_ci(reason: &str) {
        assert!(
            std::env::var_os("CI").is_none(),
            "{reason}, which CI must provide (.github/workflows/pr.yaml)"
        );
        eprintln!("Skipping: {reason}");
    }

    /// Each connection runs the pool's session statements before it is handed out, and a
    /// statement that fails names itself in the error. `case_sensitive_like` is a setting of
    /// the connection, so it shows on the one the pool hands out only if the pool ran it there.
    #[tokio::test]
    async fn a_connection_runs_the_session_statements_first() {
        let db = match try_get_sqlite() {
            Ok(db) => db,
            Err(err) => {
                skip_outside_ci(&format!(
                    "a_connection_runs_the_session_statements_first needs the SQLite ADBC driver: {err}"
                ));
                return;
            }
        };
        let pool = AdbcConnectionPoolBuilder::new(db)
            .with_session_statements(["PRAGMA case_sensitive_like = ON".to_string()])
            .with_max_size(Some(2))
            .build()
            .expect("ADBC Connection pool to be created");
        // Both held at once, so they are two connections, and each ran the statement.
        let connections = [
            pool.connect().await.expect("a first connection"),
            pool.connect().await.expect("a second connection"),
        ];
        for conn in &connections {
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
        let failing = SessionSetup {
            statements: vec!["SELECT * FROM no_such_table".to_string()].into(),
            zoned_timestamps: Arc::new(OnceLock::new()),
        };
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

    /// A pool finds the name its driver reports on the first connection it opens, and a driver
    /// other than the `PostgreSQL` one gives its tables no rule and runs no `SET`.
    #[tokio::test]
    async fn a_pool_knows_its_driver_by_the_name_the_driver_reports() {
        let Ok(db) = try_get_sqlite() else {
            skip_outside_ci(
                "a_pool_knows_its_driver_by_the_name_the_driver_reports needs the SQLite ADBC driver",
            );
            return;
        };
        let pool = AdbcConnectionPoolBuilder::new(db)
            .with_max_size(Some(1))
            .with_min_idle(Some(0))
            .build()
            .expect("ADBC Connection pool to be created");
        assert!(
            pool.zoned_timestamps.get().is_none(),
            "no connection has been opened yet"
        );
        assert!(pool
            .zoned_timestamps()
            .await
            .expect("the pool opens a connection")
            .is_none());
        assert!(matches!(pool.zoned_timestamps.get(), Some(None)));
        let mut conn = pool.pool.get().expect("a connection");
        assert_eq!(
            driver_name(&*conn).expect("a name").as_deref(),
            Some("ADBC SQLite Driver")
        );

        // A pool whose first connection was `PostgreSQL`'s refuses one that is not.
        let postgres_pool = SessionSetup {
            statements: Vec::new().into(),
            zoned_timestamps: Arc::new(OnceLock::from(Some(ZonedTimestamps::postgres()))),
        };
        let err = r2d2::CustomizeConnection::on_acquire(&postgres_pool, &mut *conn)
            .expect_err("a connection of another driver is refused");
        assert!(
            err.0.message.contains(
                "the connection's driver does not report `ADBC PostgreSQL Driver`, and the \
                 pool's first connection's did"
            ),
            "{}",
            err.0.message
        );
    }

    /// A driver counts as another than the `PostgreSQL` one only when it says so: by another
    /// name, by a reply without one, or by having no `GetInfo`. A `GetInfo` that fails
    /// otherwise, or a reply that cannot be read, leaves the driver unknown, and the connection
    /// is refused. Live drivers: `SQLite` in
    /// `a_pool_knows_its_driver_by_the_name_the_driver_reports`, `DuckDB` in
    /// `test_adbc_connection_pool`, `PostgreSQL` in `a_postgres_pool_runs_every_session_in_utc`.
    #[test]
    fn a_driver_is_another_than_postgres_only_when_it_says_so() {
        use arrow::array::{
            new_empty_array, Int64Array, RecordBatchIterator, StringArray, UInt32Array,
        };
        use arrow::buffer::ScalarBuffer;
        use arrow::datatypes::{Field, Schema};

        let reader = |batches: Vec<RecordBatch>, schema: arrow::datatypes::SchemaRef| {
            Ok(Box::new(RecordBatchIterator::new(
                batches.into_iter().map(Ok),
                schema,
            )) as Box<dyn RecordBatchReader + Send>)
        };
        let failed = |status| {
            Err(adbc_core::error::Error::with_message_and_status(
                "no", status,
            ))
        };

        assert_eq!(
            reported_driver_name(failed(Status::NotImplemented)).expect("no GetInfo"),
            None
        );
        let err = reported_driver_name(failed(Status::Internal)).expect_err("GetInfo failed");
        assert_eq!(err.status, Status::Internal);

        let info = adbc_core::schemas::GET_INFO_SCHEMA.clone();
        assert_eq!(
            reported_driver_name(reader(Vec::new(), Arc::clone(&info))).expect("an empty reply"),
            None
        );

        // A reply whose columns are not a code and a union of values.
        let flat = Arc::new(Schema::new(vec![
            Field::new("info_name", DataType::UInt32, false),
            Field::new("info_value", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&flat),
            vec![
                Arc::new(UInt32Array::from(vec![ADBC_INFO_DRIVER_NAME])),
                Arc::new(StringArray::from(vec![POSTGRES_DRIVER_NAME])),
            ],
        )
        .expect("a batch");
        let err = reported_driver_name(reader(vec![batch], flat)).expect_err("unreadable");
        assert!(
            err.message.contains("not a code and a union of values"),
            "{}",
            err.message
        );

        // Replies in the schema of `GetInfo`: each row a code and a text or a number.
        enum Value {
            Text(Option<&'static str>),
            Number(i64),
        }
        let reply = |rows: Vec<(u32, Value)>| {
            let fields = match info.field(1).data_type() {
                DataType::Union(fields, _) => fields.clone(),
                other => panic!("GetInfo's values are a union, not {other}"),
            };
            let (mut type_ids, mut offsets, mut texts, mut numbers) =
                (Vec::new(), Vec::new(), Vec::new(), Vec::new());
            for (_, value) in &rows {
                match value {
                    Value::Text(text) => {
                        type_ids.push(0_i8);
                        offsets.push(i32::try_from(texts.len()).expect("few rows"));
                        texts.push(*text);
                    }
                    Value::Number(number) => {
                        type_ids.push(2_i8);
                        offsets.push(i32::try_from(numbers.len()).expect("few rows"));
                        numbers.push(*number);
                    }
                }
            }
            let children: Vec<ArrayRef> = fields
                .iter()
                .map(|(type_id, field)| match type_id {
                    0 => Arc::new(StringArray::from(texts.clone())) as ArrayRef,
                    2 => Arc::new(Int64Array::from(numbers.clone())) as ArrayRef,
                    _ => new_empty_array(field.data_type()),
                })
                .collect();
            let values = UnionArray::try_new(
                fields,
                ScalarBuffer::from(type_ids),
                Some(ScalarBuffer::from(offsets)),
                children,
            )
            .expect("a union of values");
            let codes = UInt32Array::from(rows.iter().map(|(code, _)| *code).collect::<Vec<_>>());
            let batch =
                RecordBatch::try_new(Arc::clone(&info), vec![Arc::new(codes), Arc::new(values)])
                    .expect("a reply");
            reader(vec![batch], Arc::clone(&info))
        };
        let vendor_name = 0;
        assert_eq!(
            reported_driver_name(reply(vec![(vendor_name, Value::Text(Some("PostgreSQL")))]))
                .expect("a reply without the driver's name"),
            None
        );
        assert_eq!(
            reported_driver_name(reply(vec![
                (vendor_name, Value::Text(Some("PostgreSQL"))),
                (
                    ADBC_INFO_DRIVER_NAME,
                    Value::Text(Some(POSTGRES_DRIVER_NAME))
                ),
            ]))
            .expect("a reply with the driver's name")
            .as_deref(),
            Some(POSTGRES_DRIVER_NAME)
        );
        for (value, expected) in [
            (
                Value::Number(1),
                "gives the driver's name as Int64, not as text",
            ),
            (Value::Text(None), "gives the driver's name as null"),
        ] {
            let err = reported_driver_name(reply(vec![(ADBC_INFO_DRIVER_NAME, value)]))
                .expect_err("a name that is not text");
            assert!(err.message.contains(expected), "{}", err.message);
        }
    }

    /// A pool of the `PostgreSQL` driver on a database whose sessions default to another zone:
    /// every connection runs in UTC, the factory gives its tables the rule of the server's
    /// version, a scan counts the rows `PostgreSQL` counts in UTC, the driver's bind of a
    /// `timestamptz` leaves the session in UTC, and without autocommit a connection waits
    /// outside a transaction and keeps UTC through a rollback. Runs where
    /// `ADBC_POSTGRESQL_TEST_URI` names such a database and the driver loads as `postgresql`, and
    /// fails in CI without them; `test/spicescript/adbc-postgres.yaml` in Spice runs the same
    /// path through `spiced`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_postgres_pool_runs_every_session_in_utc() {
        let Ok(uri) = std::env::var("ADBC_POSTGRESQL_TEST_URI") else {
            skip_outside_ci(
                "a_postgres_pool_runs_every_session_in_utc needs ADBC_POSTGRESQL_TEST_URI, a \
                 database whose sessions default to a zone other than UTC",
            );
            return;
        };
        let mut driver = ManagedDriver::load_from_name(
            "postgresql",
            None,
            AdbcVersion::V110,
            LOAD_FLAG_DEFAULT,
            None,
        )
        .expect("the PostgreSQL ADBC driver");
        let db = driver
            .new_database_with_opts([(OptionDatabase::Uri, uri.as_str().into())])
            .expect("a database");
        let pool = AdbcConnectionPoolBuilder::new(db)
            .with_max_size(Some(2))
            .with_min_idle(Some(0))
            .build()
            .expect("a pool");
        let mut first = pool.pool.get().expect("a first connection");
        let mut second = pool.pool.get().expect("a second connection");
        for conn in [&mut first, &mut second] {
            let (default_zone, zone) = query_two_texts(
                &mut **conn,
                "SELECT reset_val, pg_catalog.current_setting('TimeZone') FROM pg_catalog.pg_settings WHERE name = 'TimeZone'",
            )
            .expect("the zones")
            .expect("a row");
            assert_ne!(
                default_zone, "UTC",
                "the database must default to another zone"
            );
            assert_eq!(zone, "UTC", "the session runs in UTC");
        }
        let (version, _) = query_two_texts(&mut *first, POSTGRES_SERVER_SQL)
            .expect("the version")
            .expect("a row");
        drop((first, second));
        let rule = pool
            .zoned_timestamps()
            .await
            .expect("the pool's rule")
            .expect("a rule for PostgreSQL");
        assert_eq!(
            format!("{rule:?}"),
            format!("{:?}", ZonedTimestamps::for_server(&version))
        );
        assert_eq!(
            format!("{rule:?}"),
            format!("{:?}", ZonedTimestamps::postgres()),
            "{version}"
        );

        // A table from the factory takes the pool's rule, and its scans answer as the server
        // does in UTC: a bound without an offset is a time in UTC, and one with an offset its
        // instant. The rows are every half hour over two days, across the midnight of Seoul.
        let pool = Arc::new(pool);
        let mut conn = pool.pool.get().expect("a connection");
        for sql in [
            "DROP TABLE IF EXISTS adbc_pool_zone_rows",
            "CREATE TABLE adbc_pool_zone_rows AS SELECT g AS id, \
             TIMESTAMPTZ '2026-01-01 00:15:00+00' + g * INTERVAL '30 minutes' AS ts \
             FROM generate_series(0, 95) AS g",
        ] {
            run_session_statement(&mut *conn, sql).expect("the table");
        }
        drop(conn);
        let factory = crate::adbc::AdbcTableFactory::new(Arc::clone(&pool));
        #[cfg(feature = "adbc-federation")]
        let factory = factory.with_federation_enabled(false);
        let provider = factory
            .table_provider(
                datafusion::common::TableReference::bare("adbc_pool_zone_rows"),
                None,
            )
            .await
            .expect("a table");
        let table = provider
            .downcast_ref::<crate::adbc::sql_table::AdbcDBTable<
                r2d2::PooledConnection<AdbcConnectionManager<ManagedDatabase>>,
                RecordBatch,
            >>()
            .expect("an ADBC table, without federation");
        assert_eq!(
            table
                .base_table
                .zoned_timestamps()
                .map(|rule| format!("{rule:?}")),
            Some(format!("{rule:?}"))
        );
        let ctx = datafusion::execution::context::SessionContext::new();
        ctx.register_table("zone_rows", Arc::clone(&provider))
            .expect("register the table");
        let mut counts = Vec::new();
        for (bound, instant) in [
            ("TIMESTAMP '2026-01-02 00:00:00'", "2026-01-02 00:00:00+00"),
            ("'2026-01-02T00:00:00+09:00'", "2026-01-02 00:00:00+09"),
        ] {
            let batches = ctx
                .sql(&format!(
                    "SELECT count(id) AS n FROM zone_rows WHERE ts < {bound}"
                ))
                .await
                .expect("plan the query")
                .collect()
                .await
                .expect("run the query");
            let through_the_table = arrow::util::pretty::pretty_format_batches(&batches)
                .expect("format")
                .to_string();
            let mut conn = pool.pool.get().expect("a connection");
            let (oracle, _) = query_two_texts(
                &mut *conn,
                &format!(
                    "SELECT count(*), 0 FROM adbc_pool_zone_rows WHERE ts < TIMESTAMPTZ '{instant}'"
                ),
            )
            .expect("the count")
            .expect("a row");
            assert!(
                through_the_table.contains(&format!("| {oracle} ")),
                "ts < {bound}: PostgreSQL counts {oracle} rows before {instant}, the table \
                 answers\n{through_the_table}"
            );
            counts.push(oracle);
        }
        // In a session in Asia/Seoul, or with the offset dropped, each count would be the other.
        assert_eq!(counts, ["48", "30"]);

        // A local hour in a zone whose offset has changed is read through the zone's offsets,
        // which the table writes in the `PostgreSQL` dialect: an `ARRAY[…]`, not `[…]`. Every
        // hour holds four rows in any zone, so the first and last of them tell the zones apart.
        let batches = ctx
            .sql(
                "SELECT min(id) AS first, max(id) AS last FROM zone_rows \
                 WHERE extract(hour FROM ts AT TIME ZONE 'America/New_York') = 19",
            )
            .await
            .expect("plan the query")
            .collect()
            .await
            .expect("run the query");
        let through_the_table = arrow::util::pretty::pretty_format_batches(&batches)
            .expect("format")
            .to_string();
        let mut conn = pool.pool.get().expect("a connection");
        let (first, last) = query_two_texts(
            &mut *conn,
            "SELECT min(id)::text, max(id)::text FROM adbc_pool_zone_rows \
             WHERE extract(hour FROM ts AT TIME ZONE 'America/New_York') = 19",
        )
        .expect("the rows")
        .expect("a row");
        drop(conn);
        assert_eq!((first.as_str(), last.as_str()), ("0", "49"));
        assert_eq!(
            through_the_table,
            "+-------+------+\n| first | last |\n+-------+------+\n| 0     | 49   |\n+-------+------+",
            "PostgreSQL gives ids {first} to {last} for 19:00 in New York"
        );

        // The driver's own bind of a `timestamptz` sets the zone to UTC and then restores the
        // one it found, so the connection it ran on is still in UTC when handed out again.
        let mut conn = pool.pool.get().expect("a connection");
        let mut statement = conn.new_statement().expect("a statement");
        statement
            .set_sql_query("INSERT INTO adbc_pool_zone_rows VALUES ($1, $2)")
            .expect("the insert");
        statement
            .bind(
                RecordBatch::try_from_iter([
                    (
                        "id",
                        Arc::new(arrow::array::Int32Array::from(vec![96])) as ArrayRef,
                    ),
                    (
                        "ts",
                        Arc::new(
                            arrow::array::TimestampMicrosecondArray::from(vec![0])
                                .with_timezone("UTC"),
                        ) as ArrayRef,
                    ),
                ])
                .expect("a row"),
            )
            .expect("bind the row");
        statement.execute_update().expect("insert the row");
        drop(statement);
        let (_, zone) = query_two_texts(
            &mut *conn,
            "SELECT 0, pg_catalog.current_setting('TimeZone')",
        )
        .expect("the zone")
        .expect("a row");
        assert_eq!(zone, "UTC", "the bind leaves the session in UTC");
        run_session_statement(&mut *conn, "DROP TABLE adbc_pool_zone_rows")
            .expect("drop the table");
        drop(conn);

        // Without autocommit, a connection is handed out idle, outside a transaction, with its
        // session in UTC, and a rollback keeps the zone the pool committed.
        let separator = if uri.contains('?') { '&' } else { '?' };
        let db = driver
            .new_database_with_opts([(
                OptionDatabase::Uri,
                format!("{uri}{separator}application_name=adbc_pool_without_autocommit")
                    .as_str()
                    .into(),
            )])
            .expect("a database");
        let manual = AdbcConnectionPoolBuilder::new(db)
            .with_conn_options([(
                ADBC_CONNECTION_OPTION_AUTOCOMMIT.to_string(),
                ADBC_OPTION_VALUE_DISABLED.to_string(),
            )])
            .with_max_size(Some(1))
            .build()
            .expect("a pool without autocommit");
        let mut observer = pool.pool.get().expect("a connection");
        let (sessions, states) = query_two_texts(
            &mut *observer,
            "SELECT count(*), string_agg(state, ',') FROM pg_catalog.pg_stat_activity \
             WHERE application_name = 'adbc_pool_without_autocommit'",
        )
        .expect("the sessions")
        .expect("a row");
        assert_eq!(
            (sessions.as_str(), states.as_str()),
            ("1", "idle"),
            "the pool's connection waits outside a transaction"
        );
        drop(observer);
        let mut conn = manual.pool.get().expect("a connection");
        conn.rollback().expect("roll back");
        let (_, zone) = query_two_texts(
            &mut *conn,
            "SELECT 0, pg_catalog.current_setting('TimeZone')",
        )
        .expect("the zone")
        .expect("a row");
        assert_eq!(zone, "UTC", "a rollback keeps the session in UTC");
    }

    /// The rule a pool to `PostgreSQL` gives its tables follows the version the server reports,
    /// and a session that is not in UTC, or a server that does not report both, fails the
    /// connection. `SQLite` answers the stand-in queries.
    #[test]
    fn the_rule_follows_the_server_and_needs_a_session_in_utc() {
        let Ok(db) = try_get_sqlite() else {
            skip_outside_ci(
                "the_rule_follows_the_server_and_needs_a_session_in_utc needs the SQLite ADBC driver",
            );
            return;
        };
        let pool = AdbcConnectionPoolBuilder::new(db)
            .with_max_size(Some(1))
            .build()
            .expect("ADBC Connection pool to be created");
        let mut conn = pool.pool.get().expect("a connection");
        let postgres_16 = "PostgreSQL 16.16 on aarch64-unknown-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit";
        let allowed = format!("{:?}", ZonedTimestamps::for_server(postgres_16));
        let none = format!("{:?}", ZonedTimestamps::default());
        assert_ne!(allowed, none, "the two rules differ");

        for (time_zone, expected) in [("UTC", &allowed), ("Etc/UTC", &allowed)] {
            let rule = read_zoned_timestamps(
                &mut *conn,
                &format!("SELECT '{postgres_16}', '{time_zone}'"),
            )
            .expect("a session in UTC");
            assert_eq!(&format!("{rule:?}"), expected, "{time_zone}");
        }
        let cockroach = "CockroachDB CCL v25.2.32 (aarch64-unknown-linux-gnu, built 2026/12/16 04:47:42, go1.23.12 X:nocoverageredesign)";
        let rule = read_zoned_timestamps(&mut *conn, &format!("SELECT '{cockroach}', 'UTC'"))
            .expect("a session in UTC");
        assert_eq!(format!("{rule:?}"), none);

        for (sql, expected) in [
            (
                format!("SELECT '{postgres_16}', 'Asia/Seoul'"),
                "the session runs in the time zone 'Asia/Seoul' after `SET timezone TO 'UTC'`",
            ),
            (
                format!("SELECT '{postgres_16}', 'Asia/Seoul' WHERE 0"),
                "without a version and a time zone",
            ),
            (
                format!("SELECT '{postgres_16}', NULL"),
                "without a version and a time zone",
            ),
            // `SQLite` has no `pg_catalog.version()`.
            (POSTGRES_SERVER_SQL.to_string(), "the server did not answer"),
        ] {
            let err =
                read_zoned_timestamps(&mut *conn, &sql).expect_err("the connection is refused");
            assert!(err.message.contains(expected), "{sql}: {}", err.message);
            assert!(
                err.message.starts_with(
                    "Spice sends times to PostgreSQL only on a session it has checked is in UTC"
                ),
                "{}",
                err.message
            );
        }
    }

    /// A pool of a driver other than the `PostgreSQL` one, `DuckDB`, hands out its connections:
    /// the driver is told apart by the name it reports.
    #[tokio::test]
    async fn test_adbc_connection_pool() {
        let db = match try_get_db() {
            Ok(db) => db,
            Err(err) => {
                skip_outside_ci(&format!(
                    "test_adbc_connection_pool needs the DuckDB ADBC driver: {err}"
                ));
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
