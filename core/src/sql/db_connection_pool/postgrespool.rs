use std::{collections::HashMap, path::Path, str::FromStr, sync::Arc};

use crate::util::zoned_timestamps::ZonedTimestamps;
use crate::{
    util::{self, ns_lookup::verify_ns_lookup_and_tcp_connect},
    UnsupportedTypeAction,
};
use async_trait::async_trait;
use bb8::ErrorSink;
use bb8_postgres::tokio_postgres::{config::Host, types::ToSql, Config};
use native_tls::{Certificate, TlsConnector};
use postgres_native_tls::MakeTlsConnector;
use secrecy::{ExposeSecret, SecretBox, SecretString};
use snafu::{prelude::*, ResultExt};
use tokio::{runtime::Handle, sync::broadcast};
use tokio_postgres;

use super::{
    runtime::run_async_with_tokio, DbConnectionPool, PasswordProvider, StaticPasswordProvider,
};
use crate::sql::db_connection_pool::{
    dbconnection::{
        postgresconn::{variant_from_version, PostgresConnection, PostgresVariant},
        AsyncDbConnection, DbConnection,
    },
    JoinPushDown,
};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("PostgreSQL connection failed.\n{source}\nFor details, refer to the PostgreSQL documentation: https://www.postgresql.org/docs/17/index.html"))]
    ConnectionPoolError {
        source: bb8_postgres::tokio_postgres::Error,
    },

    #[snafu(display("PostgreSQL connection failed: {source}. Ensure the PostgreSQL server is running and reachable."))]
    ConnectionPoolRunError {
        source: bb8::RunError<bb8_postgres::tokio_postgres::Error>,
    },

    /// No pooled connection became available within the pool's connection timeout.
    /// Every connection attempt failing (the server is down or unreachable) ends the
    /// same way as every connection being in use, so the message names both.
    #[snafu(display("PostgreSQL connection failed: timed out waiting for a connection from the connection pool. Ensure the PostgreSQL server is running and reachable. If it is, every pooled connection is in use: reduce concurrent queries or increase the connection pool size."))]
    ConnectionPoolTimedOut,

    /// A checkout needed a new connection and the attempt to open it failed, so the
    /// server is down, unreachable or refusing the connection. Returned as soon as the
    /// attempt fails instead of after the pool's connection timeout.
    #[snafu(display("PostgreSQL connection failed: {message}. Ensure the PostgreSQL server is running and reachable."))]
    ConnectionAttemptFailed { message: String },

    #[snafu(display(
        "Invalid parameter: {parameter_name}. Ensure the parameter name is correct."
    ))]
    InvalidParameterError { parameter_name: String },

    #[snafu(display("Could not parse {parameter_name} into a valid integer. Ensure it is configured with a valid value."))]
    InvalidIntegerParameterError {
        parameter_name: String,
        source: std::num::ParseIntError,
    },

    #[snafu(display("Cannot connect to PostgreSQL on {host}:{port}. Ensure the host and port are correct and reachable."))]
    InvalidHostOrPortError {
        source: crate::util::ns_lookup::Error,
        host: String,
        port: u16,
    },

    #[snafu(display(
        "Invalid root certificate path: {path}. Ensure it points to a valid root certificate, or provide inline PEM content."
    ))]
    InvalidRootCertPathError { path: String },

    #[snafu(display(
        "Failed to read certificate.\n{source}\nEnsure the root certificate path points to a valid certificate."
    ))]
    FailedToReadCertError { source: std::io::Error },

    #[snafu(display(
        "Certificate loading failed.\n{source}\nEnsure the root certificate path points to a valid certificate, or provide valid inline PEM content."
    ))]
    FailedToLoadCertError { source: native_tls::Error },

    #[snafu(display("TLS connector initialization failed.\n{source}\nVerify SSL mode and root certificate validity"))]
    FailedToBuildTlsConnectorError { source: native_tls::Error },

    #[snafu(display("PostgreSQL connection failed.\n{source}\nFor details, refer to the PostgreSQL documentation: https://www.postgresql.org/docs/17/index.html"))]
    PostgresConnectionError { source: tokio_postgres::Error },

    #[snafu(display("Authentication failed. Verify username and password."))]
    InvalidUsernameOrPassword { source: tokio_postgres::Error },

    #[snafu(display("Password provider error.\n{source}"))]
    PasswordProviderError {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Task failed to execute on IO runtime.\n{source}"))]
    IoRuntimeError { source: tokio::task::JoinError },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Error type for the connection manager, covering both Postgres and password provider errors.
#[derive(Debug)]
pub enum ConnectionManagerError {
    /// An error from the underlying Postgres connection.
    Postgres(tokio_postgres::Error),
    /// An error from the password provider.
    PasswordProvider(Box<dyn std::error::Error + Send + Sync>),
}

/// The error and its causes on one line. tokio-postgres prints only its outermost
/// message ("error connecting to server"), so the cause, such as "Connection refused",
/// would otherwise be lost.
fn describe_connect_failure(e: &ConnectionManagerError) -> String {
    let mut message = e.to_string();
    let mut source = match e {
        ConnectionManagerError::Postgres(e) => std::error::Error::source(e),
        ConnectionManagerError::PasswordProvider(e) => e.source(),
    };
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !message.contains(&cause_text) {
            message.push_str(": ");
            message.push_str(&cause_text);
        }
        source = cause.source();
    }
    message
}

impl std::fmt::Display for ConnectionManagerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Postgres(e) => write!(f, "{e}"),
            Self::PasswordProvider(e) => write!(f, "password provider error: {e}"),
        }
    }
}

impl std::error::Error for ConnectionManagerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Postgres(e) => Some(e),
            Self::PasswordProvider(e) => Some(e.as_ref()),
        }
    }
}

impl From<tokio_postgres::Error> for ConnectionManagerError {
    fn from(e: tokio_postgres::Error) -> Self {
        Self::Postgres(e)
    }
}

/// A bb8 connection manager that supports dynamic password providers.
///
/// When a [`PasswordProvider`] is set, the manager calls it to get a fresh password
/// each time a new connection is created. This enables rotating credentials,
/// JWT-based auth, and cloud IAM authentication.
///
/// When no provider is set (passwordless auth), the manager connects using the
/// stored [`Config`] as-is.
pub struct ConnectionManager {
    config: Config,
    tls: MakeTlsConnector,
    password_provider: Option<Arc<dyn PasswordProvider>>,
    /// Announces every failed attempt to open a connection, so a checkout waiting for
    /// one can fail at once rather than wait out the pool's connection timeout.
    connect_failures: broadcast::Sender<Arc<str>>,
}

/// Failures are only a wake-up signal; a lagging receiver still sees that one happened.
const CONNECT_FAILURE_CHANNEL_CAPACITY: usize = 16;

impl ConnectionManager {
    fn new(config: Config, tls: MakeTlsConnector) -> Self {
        Self {
            config,
            tls,
            password_provider: None,
            connect_failures: broadcast::channel(CONNECT_FAILURE_CHANNEL_CAPACITY).0,
        }
    }

    fn with_password_provider(mut self, provider: Arc<dyn PasswordProvider>) -> Self {
        self.password_provider = Some(provider);
        self
    }
}

/// Session `TimeZone` pinned on every connection this pool opens.
///
/// Arrow maps Postgres `timestamptz` to `Timestamp(_, "UTC")`, and DataFusion evaluates
/// `date_trunc`, `extract`/`date_part`, and `CAST(.. AS DATE)` on that type in UTC. When
/// those functions are pushed down (federation / `SqlTable`), Postgres evaluates them in
/// the session `TimeZone`, which otherwise defaults to the server, database, or role
/// setting. A source on `America/Los_Angeles` would then bucket the same instants into
/// different months, hours, or days than the local / accelerated plan. Pinning the
/// session to UTC makes pushed-down results match local evaluation, the same way the
/// MySQL pool pins `time_zone = '+00:00'`.
pub const SESSION_TIME_ZONE: &str = "UTC";

/// Statement that pins [`SESSION_TIME_ZONE`].
///
/// Uses the one-word `timezone` parameter with `TO`, which both PostgreSQL (parameter
/// names are case-insensitive, canonical `TimeZone`) and Amazon Redshift document. See
/// <https://www.postgresql.org/docs/current/runtime-config-client.html#GUC-TIMEZONE> and
/// <https://docs.aws.amazon.com/redshift/latest/dg/r_timezone_config.html>.
const SET_SESSION_TIME_ZONE: &str = "SET timezone TO 'UTC'";

/// Applies per-connection session configuration after a connection is established.
///
/// 1. `SET timezone TO 'UTC'` (see [`SESSION_TIME_ZONE`]). This is required: if the
///    server rejects it the connection is not handed out, because every pushed-down
///    timestamp function would otherwise silently follow the server's zone. It runs as
///    its own round-trip so that a later optional `SET` failing cannot roll it back (a
///    multi-statement simple query runs in one implicit transaction). Redshift supports
///    the same `SET timezone` statement and already defaults sessions to UTC, so no
///    Redshift special case is needed; if a Redshift-compatible endpoint ever rejects it
///    the error surfaces with the `SET` named in it rather than being swallowed.
///
/// 2. Redshift surfaces Spectrum complex external columns (`ARRAY`/`STRUCT`/`MAP`) and
///    `SUPER` values as JSON text only when `json_serialization_enable` is on; otherwise
///    selecting such a column errors server-side. `json_serialization_parse_nested_strings`
///    additionally renders nested string fields that hold valid JSON inline (unescaped)
///    rather than as escaped string literals, so the decoded values match their schema.
///
///    These parameters only exist on Redshift, so rather than spend a `SELECT version()`
///    round-trip detecting the variant we apply them optimistically and treat vanilla
///    PostgreSQL's "unrecognized configuration parameter" error (`SQLSTATE 42704`) as a
///    no-op. The `SET`s run outside a transaction, so a failure leaves the connection
///    usable.
///
/// See <https://docs.aws.amazon.com/redshift/latest/dg/r_json_serialization_enable.html>
/// and <https://docs.aws.amazon.com/redshift/latest/dg/r_json_serialization_parse_nested_strings.html>.
async fn configure_session(
    client: &tokio_postgres::Client,
) -> std::result::Result<(), ConnectionManagerError> {
    if let Err(e) = client.batch_execute(SET_SESSION_TIME_ZONE).await {
        tracing::warn!(
            "Postgres server rejected `{SET_SESSION_TIME_ZONE}`; refusing the connection so \
             pushed-down timestamp functions cannot follow the server time zone: {e}"
        );
        return Err(e.into());
    }

    if let Err(e) = client
        .batch_execute(
            "SET json_serialization_enable TO true; \
             SET json_serialization_parse_nested_strings TO true;",
        )
        .await
    {
        // Vanilla PostgreSQL rejects these unknown parameters with `undefined_object`
        // (42704); that just means "not Redshift", so ignore it. Anything else is real.
        if e.code() == Some(&tokio_postgres::error::SqlState::UNDEFINED_OBJECT) {
            return Ok(());
        }
        return Err(e.into());
    }

    Ok(())
}

impl bb8::ManageConnection for ConnectionManager {
    type Connection = tokio_postgres::Client;
    type Error = ConnectionManagerError;

    async fn connect(&self) -> std::result::Result<tokio_postgres::Client, ConnectionManagerError> {
        let result: std::result::Result<tokio_postgres::Client, ConnectionManagerError> = async {
            let (client, connection) = if let Some(provider) = &self.password_provider {
                let password = provider
                    .get_password()
                    .await
                    .map_err(ConnectionManagerError::PasswordProvider)?;
                let mut config = self.config.clone();
                config.password(password.expose_secret());
                config.connect(self.tls.clone()).await?
            } else {
                self.config.connect(self.tls.clone()).await?
            };
            tokio::spawn(async move {
                if let Err(e) = connection.await {
                    tracing::debug!("postgres connection error: {e}");
                }
            });

            configure_session(&client).await?;

            Ok(client)
        }
        .await;
        if let Err(e) = &result {
            // No receiver just means no checkout is waiting on this attempt.
            let _ = self
                .connect_failures
                .send(Arc::from(describe_connect_failure(e)));
        }
        result
    }

    async fn is_valid(
        &self,
        conn: &mut tokio_postgres::Client,
    ) -> std::result::Result<(), ConnectionManagerError> {
        conn.simple_query("").await.map(|_| ())?;
        Ok(())
    }

    fn has_broken(&self, conn: &mut tokio_postgres::Client) -> bool {
        conn.is_closed()
    }
}

#[derive(Debug)]
pub struct PostgresConnectionPool {
    pool: Arc<bb8::Pool<ConnectionManager>>,
    connect_failures: broadcast::Sender<Arc<str>>,
    join_push_down: JoinPushDown,
    unsupported_type_action: UnsupportedTypeAction,
    io_handle: Option<Handle>,
    /// Detected once while validating the pool. The variant describes the
    /// server, so every connection this pool hands out reports it without
    /// asking again; see [`PostgresConnection::with_variant`].
    variant: PostgresVariant,
}

impl PostgresConnectionPool {
    /// Creates a new instance of `PostgresConnectionPool`.
    ///
    /// If a `pass` parameter is present, it is wrapped in a [`StaticPasswordProvider`]
    /// internally. For dynamic credentials, use [`new_with_password_provider`](Self::new_with_password_provider).
    ///
    /// # Errors
    ///
    /// Returns an error if there is a problem creating the connection pool.
    pub async fn new(params: HashMap<String, SecretString>) -> Result<Self> {
        Self::new_inner(params, None).await
    }

    /// Creates a new instance of `PostgresConnectionPool` with a dynamic password provider.
    ///
    /// The password provider is called each time a new connection is created in the pool,
    /// enabling support for rotating credentials, JWT tokens, and cloud IAM authentication.
    ///
    /// Any `pass` parameter in `params` is ignored; the provider is used instead.
    ///
    /// # Errors
    ///
    /// Returns an error if there is a problem creating the connection pool.
    pub async fn new_with_password_provider(
        params: HashMap<String, SecretString>,
        password_provider: Arc<dyn PasswordProvider>,
    ) -> Result<Self> {
        Self::new_inner(params, Some(password_provider)).await
    }

    async fn new_inner(
        params: HashMap<String, SecretString>,
        password_provider: Option<Arc<dyn PasswordProvider>>,
    ) -> Result<Self> {
        // Remove the "pg_" prefix from the keys to keep backward compatibility
        let params = util::remove_prefix_from_hashmap_keys(params, "pg_");

        let mut connection_string = String::new();
        let mut ssl_mode = "verify-full".to_string();
        let mut ssl_rootcert: Option<String> = None;
        let mut static_password: Option<SecretString> = None;

        if let Some(pg_connection_string) = params
            .get("connection_string")
            .map(SecretBox::expose_secret)
        {
            let (str, mode, cert_path, password) = parse_connection_string(pg_connection_string);
            connection_string = str;
            ssl_mode = mode;
            if password_provider.is_none() {
                static_password = password.map(SecretString::from);
            }
            if let Some(cert_path) = cert_path {
                ensure!(
                    Path::new(cert_path.as_str()).exists(),
                    InvalidRootCertPathSnafu {
                        path: cert_path.clone()
                    }
                );
                ssl_rootcert = Some(cert_path);
            }
        } else {
            if let Some(pg_host) = params.get("host").map(SecretBox::expose_secret) {
                connection_string.push_str(format!("host={pg_host} ").as_str());
            }
            if let Some(pg_user) = params.get("user").map(SecretBox::expose_secret) {
                connection_string.push_str(format!("user={pg_user} ").as_str());
            }
            if let Some(pg_db) = params.get("db").map(SecretBox::expose_secret) {
                connection_string.push_str(format!("dbname={pg_db} ").as_str());
            }
            if password_provider.is_none() {
                if let Some(pg_pass) = params.get("pass") {
                    static_password = Some(pg_pass.clone());
                }
            }
            if let Some(pg_port) = params.get("port").map(SecretBox::expose_secret) {
                connection_string.push_str(format!("port={pg_port} ").as_str());
            }
        }

        if let Some(pg_sslmode) = params.get("sslmode").map(SecretBox::expose_secret) {
            match pg_sslmode.to_lowercase().as_str() {
                "disable" | "require" | "prefer" | "verify-ca" | "verify-full" => {
                    ssl_mode = pg_sslmode.to_string();
                }
                _ => {
                    InvalidParameterSnafu {
                        parameter_name: "sslmode".to_string(),
                    }
                    .fail()?;
                }
            }
        }
        if let Some(pg_sslrootcert) = params.get("sslrootcert").map(SecretBox::expose_secret) {
            ensure!(
                is_inline_pem(pg_sslrootcert) || Path::new(pg_sslrootcert).exists(),
                InvalidRootCertPathSnafu {
                    path: pg_sslrootcert,
                }
            );

            ssl_rootcert = Some(pg_sslrootcert.to_string());
        }

        let mode = match ssl_mode.as_str() {
            "disable" => "disable",
            "prefer" => "prefer",
            // tokio_postgres supports only disable, require and prefer
            _ => "require",
        };

        // Password is never included in the connection string — it flows
        // through the PasswordProvider on each connection instead.
        connection_string.push_str(format!("sslmode={mode} ").as_str());
        let mut config =
            Config::from_str(connection_string.as_str()).context(ConnectionPoolSnafu)?;

        if let Some(application_name) = params.get("application_name").map(SecretBox::expose_secret)
        {
            config.application_name(application_name);
        }

        verify_postgres_config(&config).await?;

        let mut certs: Option<Vec<Certificate>> = None;

        if let Some(rootcert) = ssl_rootcert {
            certs = Some(load_root_certs(&rootcert).await?);
        }

        let tls_connector = get_tls_connector(ssl_mode.as_str(), certs)?;
        let connector = MakeTlsConnector::new(tls_connector);

        // Resolve the password provider: use the caller's, wrap the static password,
        // or leave as None for passwordless auth (trust, cert, etc.).
        let password_provider = password_provider.or_else(|| {
            static_password
                .map(|pw| Arc::new(StaticPasswordProvider::new(pw)) as Arc<dyn PasswordProvider>)
        });

        // Test the connection
        if let Some(ref provider) = password_provider {
            let password = provider
                .get_password()
                .await
                .map_err(|source| Error::PasswordProviderError { source })?;
            let mut test_config = config.clone();
            test_config.password(password.expose_secret());
            test_connection(&test_config, connector.clone()).await?;
        } else {
            test_connection(&config, connector.clone()).await?;
        }

        let join_push_down = get_join_context(&config);

        let mut manager = ConnectionManager::new(config, connector);
        if let Some(provider) = password_provider {
            manager = manager.with_password_provider(provider);
        }
        let connect_failures = manager.connect_failures.clone();
        let error_sink = PostgresErrorSink::new();

        let mut connection_pool_size = 10; // The BB8 default is 10
        if let Some(pg_pool_size) = params
            .get("connection_pool_size")
            .map(SecretBox::expose_secret)
        {
            connection_pool_size = pg_pool_size.parse().context(InvalidIntegerParameterSnafu {
                parameter_name: "connection_pool_size".to_string(),
            })?;
        }

        let mut connection_pool_min_idle: Option<u32> = None;
        if let Some(pg_pool_min) = params
            .get("connection_pool_min_idle")
            .map(SecretBox::expose_secret)
        {
            connection_pool_min_idle =
                Some(pg_pool_min.parse().context(InvalidIntegerParameterSnafu {
                    parameter_name: "connection_pool_min_idle".to_string(),
                })?);
        }

        let mut pool_builder = pool_builder(connection_pool_size).error_sink(Box::new(error_sink));

        if let Some(min_idle) = connection_pool_min_idle {
            pool_builder = pool_builder.min_idle(Some(min_idle));
        }

        let pool = pool_builder
            .build(manager)
            .await
            .map_err(map_pool_build_error)?;

        // Verify the pool, and take the server's variant from the same connection:
        // it is fixed for the pool's lifetime, so detecting it here costs nothing
        // extra and spares every later caller the round trip.
        let variant = {
            let conn = pool.get().await.map_err(map_pool_run_error)?;
            // Schema-qualified deliberately. `version()` is resolved through
            // `search_path`, so a `public.version()` in the target database --
            // which a user may define for any reason -- would decide how this
            // pool classifies the server, and a vanilla server misread as
            // Redshift takes query paths it cannot answer. `pg_catalog` cannot
            // be shadowed.
            let row = conn
                .query_one("SELECT pg_catalog.version()", &[])
                .await
                .context(ConnectionPoolSnafu)?;
            let version: String = row.try_get(0).context(ConnectionPoolSnafu)?;
            variant_from_version(&version)
        };

        Ok(PostgresConnectionPool {
            pool: Arc::new(pool),
            connect_failures,
            join_push_down,
            unsupported_type_action: UnsupportedTypeAction::default(),
            io_handle: None,
            variant,
        })
    }

    /// Specify the action to take when an invalid type is encountered.
    #[must_use]
    pub fn with_unsupported_type_action(mut self, action: UnsupportedTypeAction) -> Self {
        self.unsupported_type_action = action;
        self
    }

    /// Route all Postgres connection background tasks to a dedicated IO runtime.
    #[must_use]
    pub fn with_io_runtime(mut self, handle: Handle) -> Self {
        self.io_handle = Some(handle);
        self
    }

    /// The timestamps in a named zone this server answers as `DataFusion` does, for
    /// [`SqlTable::with_zoned_timestamps`](crate::sql::sql_provider_datafusion::SqlTable::with_zoned_timestamps).
    /// Redshift lacks the functions they are written with, so it gets none.
    #[must_use]
    pub fn zoned_timestamps(&self) -> ZonedTimestamps {
        match self.variant {
            PostgresVariant::Default => ZonedTimestamps::postgres(),
            PostgresVariant::Redshift => ZonedTimestamps::default(),
        }
    }

    /// Returns a direct connection to the underlying database.
    ///
    /// # Errors
    ///
    /// Returns an error if there is a problem creating the connection pool.
    pub async fn connect_direct(&self) -> super::Result<PostgresConnection> {
        let pool = Arc::clone(&self.pool);
        let failures = self.connect_failures.subscribe();
        let conn = if let Some(handle) = &self.io_handle {
            handle
                .spawn(checkout(pool, failures))
                .await
                .context(IoRuntimeSnafu)??
        } else {
            checkout(pool, failures).await?
        };
        // Deliberately does not apply `unsupported_type_action`, matching this
        // method's existing behavior; only the variant memo is shared, which
        // changes how often the server is asked, never what is inferred.
        Ok(PostgresConnection::new(conn).with_variant(self.variant))
    }
}

/// Parses a connection string into components, extracting `sslmode`, `sslrootcert`,
/// and `password` separately so they can be handled by the caller.
fn parse_connection_string(
    pg_connection_string: &str,
) -> (String, String, Option<String>, Option<String>) {
    let mut connection_string = String::new();
    let mut ssl_mode = "verify-full".to_string();
    let mut ssl_rootcert_path: Option<String> = None;
    let mut password: Option<String> = None;

    let str_params: Vec<&str> = pg_connection_string.split_whitespace().collect();
    for param in str_params {
        let param = param.split('=').collect::<Vec<&str>>();
        if let (Some(&name), Some(&value)) = (param.first(), param.get(1)) {
            match name {
                "sslmode" => {
                    ssl_mode = value.to_string();
                }
                "sslrootcert" => {
                    ssl_rootcert_path = Some(value.to_string());
                }
                "password" => {
                    password = Some(value.to_string());
                }
                _ => {
                    connection_string.push_str(format!("{name}={value} ").as_str());
                }
            }
        }
    }

    (connection_string, ssl_mode, ssl_rootcert_path, password)
}

fn get_join_context(config: &Config) -> JoinPushDown {
    let mut join_push_context_str = String::new();
    for host in config.get_hosts() {
        join_push_context_str.push_str(&format!("host={host:?},"));
    }
    if !config.get_ports().is_empty() {
        join_push_context_str.push_str(&format!("port={port},", port = config.get_ports()[0]));
    }
    if let Some(dbname) = config.get_dbname() {
        join_push_context_str.push_str(&format!("db={dbname},"));
    }
    if let Some(user) = config.get_user() {
        join_push_context_str.push_str(&format!("user={user},"));
    }

    JoinPushDown::AllowedFor(join_push_context_str)
}

/// Classifies a connection error, returning a more specific error variant for
/// authentication failures.
fn classify_connection_error(err: tokio_postgres::Error) -> Error {
    if let Some(code) = err.code() {
        if *code == tokio_postgres::error::SqlState::INVALID_PASSWORD {
            return Error::InvalidUsernameOrPassword { source: err };
        }
    }
    Error::PostgresConnectionError { source: err }
}

async fn test_connection(config: &Config, connector: MakeTlsConnector) -> Result<()> {
    config
        .connect(connector)
        .await
        .map(|_| ())
        .map_err(classify_connection_error)
}

fn map_pool_build_error(e: ConnectionManagerError) -> Error {
    match e {
        ConnectionManagerError::Postgres(e) => Error::ConnectionPoolError { source: e },
        ConnectionManagerError::PasswordProvider(e) => Error::PasswordProviderError { source: e },
    }
}

/// The pool's builder, with bb8's background connection retry turned off.
///
/// With retry on, a failed attempt is retried with a doubling backoff (200 ms up to
/// half the connection timeout) inside the task that holds the pool's only pending
/// slot, so while the server is down a checkout waits for that task's next attempt:
/// queries failed after 0.02 s, 0.4 s, 0.7 s, 1.6 s, 3.2 s, 6.3 s, 12.8 s and 15 s in
/// turn. With retry off, a failed attempt gives its slot back at once, so every
/// checkout that finds no usable connection starts an attempt of its own and
/// [`checkout`] returns that attempt's error. Nothing waits on a retry once the
/// server is back either: the next checkout opens a connection.
fn pool_builder(max_size: u32) -> bb8::Builder<ConnectionManager> {
    bb8::Pool::builder()
        .max_size(max_size)
        .retry_connection(false)
}

/// Checks a connection out of the pool, failing as soon as an attempt to open a new
/// connection fails.
///
/// bb8 opens connections in background tasks and retries a failed attempt until its
/// connection timeout, sending each error to the error sink, never to the waiting
/// checkout. With the server down, every checkout that finds no usable idle
/// connection would wait the whole timeout (30 s by default) and then report only
/// `TimedOut`. A checkout that an idle or newly opened connection satisfies is
/// unaffected; only a failed connection attempt during the wait ends it early.
///
/// `failures` must be subscribed before the checkout starts, so an attempt the
/// checkout itself triggers cannot fail unseen.
async fn checkout(
    pool: Arc<bb8::Pool<ConnectionManager>>,
    mut failures: broadcast::Receiver<Arc<str>>,
) -> Result<bb8::PooledConnection<'static, ConnectionManager>> {
    let get = pool.get_owned();
    tokio::pin!(get);
    loop {
        tokio::select! {
            biased;
            conn = &mut get => return conn.map_err(map_pool_run_error),
            failure = failures.recv() => match failure {
                Ok(message) => {
                    return Err(Error::ConnectionAttemptFailed {
                        message: message.to_string(),
                    })
                }
                // Missed failures are still failures; the next `recv` returns one.
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => {
                    return get.await.map_err(map_pool_run_error)
                }
            },
        }
    }
}

fn map_pool_run_error(e: bb8::RunError<ConnectionManagerError>) -> Error {
    match e {
        bb8::RunError::User(ConnectionManagerError::Postgres(e)) => Error::ConnectionPoolRunError {
            source: bb8::RunError::User(e),
        },
        bb8::RunError::User(ConnectionManagerError::PasswordProvider(e)) => {
            Error::PasswordProviderError { source: e }
        }
        bb8::RunError::TimedOut => Error::ConnectionPoolTimedOut,
    }
}

async fn verify_postgres_config(config: &Config) -> Result<()> {
    for host in config.get_hosts() {
        for port in config.get_ports() {
            if let Host::Tcp(host) = host {
                verify_ns_lookup_and_tcp_connect(host, *port)
                    .await
                    .context(InvalidHostOrPortSnafu { host, port: *port })?;
            }
        }
    }

    Ok(())
}

async fn load_root_certs(sslrootcert: &str) -> Result<Vec<Certificate>> {
    if is_inline_pem(sslrootcert) {
        let normalized = sslrootcert.replace("\\n", "\n");
        return parse_certs(normalized.as_bytes());
    }

    let buf = tokio::fs::read(sslrootcert)
        .await
        .context(FailedToReadCertSnafu)?;
    parse_certs(&buf)
}

fn is_inline_pem(value: &str) -> bool {
    value.contains("-----BEGIN CERTIFICATE-----")
}

fn get_tls_connector(ssl_mode: &str, rootcerts: Option<Vec<Certificate>>) -> Result<TlsConnector> {
    let mut builder = TlsConnector::builder();

    if ssl_mode == "disable" {
        return builder.build().context(FailedToBuildTlsConnectorSnafu);
    }

    if let Some(certs) = rootcerts {
        for cert in certs {
            builder.add_root_certificate(cert);
        }
    }

    builder
        .danger_accept_invalid_hostnames(ssl_mode != "verify-full")
        .danger_accept_invalid_certs(ssl_mode != "verify-full" && ssl_mode != "verify-ca")
        .build()
        .context(FailedToBuildTlsConnectorSnafu)
}

fn parse_certs(buf: &[u8]) -> Result<Vec<Certificate>> {
    Certificate::from_der(buf)
        .map(|x| vec![x])
        .or_else(|_| {
            pem::parse_many(buf)
                .unwrap_or_default()
                .iter()
                .map(pem::encode)
                .map(|s| Certificate::from_pem(s.as_bytes()))
                .collect()
        })
        .context(FailedToLoadCertSnafu)
}

#[derive(Debug, Clone, Copy)]
struct PostgresErrorSink {}

impl PostgresErrorSink {
    pub fn new() -> Self {
        PostgresErrorSink {}
    }
}

impl<E> ErrorSink<E> for PostgresErrorSink
where
    E: std::fmt::Debug,
    E: std::fmt::Display,
{
    fn sink(&self, error: E) {
        tracing::debug!("Postgres Pool Error: {}", error);
    }

    fn boxed_clone(&self) -> Box<dyn ErrorSink<E>> {
        Box::new(*self)
    }
}

#[async_trait]
impl
    DbConnectionPool<bb8::PooledConnection<'static, ConnectionManager>, &'static (dyn ToSql + Sync)>
    for PostgresConnectionPool
{
    async fn connect(
        &self,
    ) -> super::Result<
        Box<
            dyn DbConnection<
                bb8::PooledConnection<'static, ConnectionManager>,
                &'static (dyn ToSql + Sync),
            >,
        >,
    > {
        let pool = Arc::clone(&self.pool);
        let failures = self.connect_failures.subscribe();
        let conn = if let Some(handle) = &self.io_handle {
            handle
                .spawn(checkout(pool, failures))
                .await
                .context(IoRuntimeSnafu)??
        } else {
            let get_conn = async || checkout(pool, failures).await;
            run_async_with_tokio(get_conn).await?
        };
        Ok(Box::new(
            PostgresConnection::new(conn)
                .with_unsupported_type_action(self.unsupported_type_action)
                .with_variant(self.variant),
        ))
    }

    fn join_push_down(&self) -> JoinPushDown {
        self.join_push_down.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use secrecy::ExposeSecret;

    const TEST_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\n\
MIICmjCCAYICCQDlGISlKYLQgzANBgkqhkiG9w0BAQsFADAPMQ0wCwYDVQQDDAR0\n\
ZXN0MB4XDTI2MDQyODA2NDY0OVoXDTI2MDQyOTA2NDY0OVowDzENMAsGA1UEAwwE\n\
dGVzdDCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBAO8GS0kkbI5emI3k\n\
FMBO69SjL2dDtJWRC9e/m/Ff1z5dPndt/KUnHMb4kEkzzwwdd4j51RnhbyAIyv4b\n\
SuWr8N7QxmV9MA7y5QxlTVCHmQn+ckKTwlrL4tRr9qtWDWeShJt5ApxGccBVO5jb\n\
z4nPVjRTsNoEEkbZ8kncdvxJalcf6EIpczWC+HofP5sfcAhSGYqw3mQpnrKjUzAH\n\
EsuxUf7Fh4au9k5cifJlqSm7nsSS2+PKJvFuRZcIhnO0LCYZ9TlItt4P0UA35SRM\n\
Hod0zkUtgZgxXI6jdsViKNw+bcMyXgWZqX0OSCjwUfbgla1nikfyiwp6CBZaJCjE\n\
jmMNn7cCAwEAATANBgkqhkiG9w0BAQsFAAOCAQEAv7mRdXBRnL5zFClhAHDV+71t\n\
tGw2zdjbDUTp/DVMOr1IhzdwXUQclLY5Pk0WouFk81XJHgFMuawQjC72Nmk5OVlF\n\
J/5W68kpUKStjQXN0pNo13dAKc1TKexbIueRkLVZmnrO70R1RNm5N4RykrJKHJBU\n\
JzMbcibPAbMxf4ZFFH1t/UN6bq0jXv5ZYsDXlMRufl5jG4uRuvZySDZ+SUoF9/+9\n\
WQv8WtDc2vDqM4Bu7eHKNwMLyNzHnH/rW9g7QGLGfpq/4MPtiNzzvRop8hQx3tfA\n\
9oJWeNeiWokJZhAP39NQAl1cmHltn5VmAB6u+P6wH8Cod/Tsd6eu3D4Ms5zUkA==\n\
-----END CERTIFICATE-----\n";

    #[tokio::test]
    async fn static_password_provider_returns_password() {
        let provider = StaticPasswordProvider::new(SecretString::from("hunter2".to_string()));
        let password = provider.get_password().await.unwrap();
        assert_eq!(password.expose_secret(), "hunter2");
    }

    #[test]
    fn connection_manager_error_display() {
        let err = ConnectionManagerError::PasswordProvider("token expired".into());
        assert_eq!(err.to_string(), "password provider error: token expired");
    }

    /// A pool timeout is what a server that is down produces too, so the message
    /// must not only blame the pool's capacity, and must read as one line.
    #[test]
    fn a_pool_timeout_names_an_unreachable_server_as_well_as_the_pool() {
        let message = map_pool_run_error(bb8::RunError::TimedOut).to_string();
        assert_eq!(
            message,
            "PostgreSQL connection failed: timed out waiting for a connection from the connection pool. Ensure the PostgreSQL server is running and reachable. If it is, every pooled connection is in use: reduce concurrent queries or increase the connection pool size."
        );
        assert!(!message.contains('\n'));
    }

    /// With nothing listening, a checkout that needs a new connection must fail with
    /// the connection error as soon as the attempt fails, not wait out the pool's
    /// connection timeout and report only that it timed out.
    #[tokio::test]
    async fn a_checkout_fails_fast_when_the_server_refuses_connections() {
        // Bind and drop a listener so the port is free and refuses connections.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .expect("bind an ephemeral port")
            .local_addr()
            .expect("local address")
            .port();
        let mut config = Config::new();
        config
            .host("127.0.0.1")
            .port(port)
            .user("postgres")
            .dbname("postgres");
        let tls = MakeTlsConnector::new(TlsConnector::new().expect("TLS connector"));
        let manager = ConnectionManager::new(config, tls);
        let failures = manager.connect_failures.subscribe();
        let pool = pool_builder(2)
            .connection_timeout(std::time::Duration::from_secs(30))
            .build_unchecked(manager);

        let started = std::time::Instant::now();
        let result = checkout(Arc::new(pool), failures).await;
        let elapsed = started.elapsed();

        let Err(err) = result else {
            panic!("a checkout with no server must fail");
        };
        assert!(
            matches!(err, Error::ConnectionAttemptFailed { .. }),
            "expected the connection error, got: {err}"
        );
        assert!(
            err.to_string()
                .contains("Ensure the PostgreSQL server is running and reachable."),
            "{err}"
        );
        assert!(
            err.to_string().contains("Connection refused"),
            "the message should carry the cause of the failed attempt: {err}"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "the checkout waited {elapsed:?} instead of failing at the first refused attempt"
        );
    }

    /// While the server stays down, every checkout must fail in well under a second,
    /// not only the first: no checkout may wait for a background retry's backoff.
    #[tokio::test]
    async fn every_checkout_fails_fast_while_the_server_stays_down() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .expect("bind an ephemeral port")
            .local_addr()
            .expect("local address")
            .port();
        let mut config = Config::new();
        config
            .host("127.0.0.1")
            .port(port)
            .user("postgres")
            .dbname("postgres");
        let tls = MakeTlsConnector::new(TlsConnector::new().expect("TLS connector"));
        let manager = ConnectionManager::new(config, tls);
        let connect_failures = manager.connect_failures.clone();
        let pool = Arc::new(
            pool_builder(10)
                .connection_timeout(std::time::Duration::from_secs(30))
                .build_unchecked(manager),
        );

        let mut slowest = std::time::Duration::ZERO;
        for attempt in 0..12 {
            let started = std::time::Instant::now();
            let result = checkout(Arc::clone(&pool), connect_failures.subscribe()).await;
            let elapsed = started.elapsed();
            slowest = slowest.max(elapsed);
            let Err(err) = result else {
                panic!("checkout {attempt} with no server must fail");
            };
            assert!(
                matches!(err, Error::ConnectionAttemptFailed { .. }),
                "checkout {attempt}: expected the connection error, got: {err}"
            );
        }
        assert!(
            slowest < std::time::Duration::from_secs(1),
            "the slowest of 12 checkouts took {slowest:?}; a checkout waited for a retry backoff"
        );
    }

    #[test]
    fn connection_manager_error_implements_std_error() {
        let err: Box<dyn std::error::Error> =
            Box::new(ConnectionManagerError::PasswordProvider("fail".into()));
        assert!(err.source().is_some());
    }

    #[tokio::test]
    async fn load_root_certs_accepts_inline_pem() {
        let certs = load_root_certs(TEST_CERT_PEM).await.unwrap();
        assert_eq!(certs.len(), 1);
    }

    #[tokio::test]
    async fn load_root_certs_accepts_escaped_newline_inline_pem() {
        let escaped = TEST_CERT_PEM.replace('\n', "\\n");
        let certs = load_root_certs(&escaped).await.unwrap();
        assert_eq!(certs.len(), 1);
    }

    #[test]
    fn parse_connection_string_extracts_password() {
        let (conn_str, ssl_mode, cert_path, password) = parse_connection_string(
            "host=localhost user=postgres password=secret dbname=mydb sslmode=disable",
        );
        assert_eq!(conn_str.trim(), "host=localhost user=postgres dbname=mydb");
        assert_eq!(ssl_mode, "disable");
        assert!(cert_path.is_none());
        assert_eq!(password.as_deref(), Some("secret"));
    }

    #[test]
    fn parse_connection_string_without_password() {
        let (conn_str, _ssl_mode, _cert_path, password) =
            parse_connection_string("host=localhost user=postgres dbname=mydb");
        assert_eq!(conn_str.trim(), "host=localhost user=postgres dbname=mydb");
        assert!(password.is_none());
    }
}
