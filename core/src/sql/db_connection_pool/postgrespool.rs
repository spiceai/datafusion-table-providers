use std::{
    collections::HashMap,
    path::Path,
    str::FromStr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use crate::util::zoned_timestamps::ZonedTimestamps;
use crate::{
    util::{self, ns_lookup::verify_ns_lookup_and_tcp_connect},
    UnsupportedTypeAction,
};
use async_trait::async_trait;
use bb8::ErrorSink;
use bb8_postgres::tokio_postgres::{
    config::{Host, SslMode, TargetSessionAttrs},
    types::ToSql,
    Config,
};
use native_tls::{Certificate, TlsConnector};
use percent_encoding::percent_decode_str;
use postgres_native_tls::MakeTlsConnector;
use secrecy::{ExposeSecret, SecretBox, SecretString};
use sha2::{Digest, Sha256};
use snafu::{prelude::*, ResultExt};
use tokio::{
    runtime::Handle,
    sync::{watch, Mutex},
    time::{sleep, timeout},
};
use tokio_postgres::{self, error::SqlState};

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

    /// No pooled connection became available within the pool's connection timeout, and
    /// the server refused to open another one because it has no connection slot free.
    /// A larger pool would make that worse, so this is not [`Self::ConnectionPoolTimedOut`].
    #[snafu(display("PostgreSQL connection failed: timed out waiting for a connection while the server refused new ones ({message}). Reduce concurrent queries or the connection pool size, or raise the server's connection limit."))]
    NoConnectionSlot { message: String },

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

    /// `reason` never repeats a part of the URI, which may hold a password.
    #[snafu(display("Invalid connection string: {reason}"))]
    InvalidConnectionUriError { reason: &'static str },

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

/// Whether the server is up and refuses the connection only because it, the database or
/// the role is at its connection limit (SQLSTATE 53300, `too_many_connections`).
fn is_out_of_slots(e: &ConnectionManagerError) -> bool {
    matches!(
        e,
        ConnectionManagerError::Postgres(e) if e.code() == Some(&SqlState::TOO_MANY_CONNECTIONS)
    )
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
    /// How long a checkout waits for a connection.
    connection_timeout: Duration,
    /// Tells every failed attempt to open a connection, so a checkout waiting for one can
    /// fail at once rather than wait out the pool's connection timeout. Every waiting
    /// checkout holds a receiver, so this also tells whether any is left.
    connect_failures: watch::Sender<ConnectFailures>,
    /// The attempts on a server without a free connection slot take turns to wait for
    /// `slot_retry_delay` before they ask it again.
    slot_retry_turn: Mutex<()>,
    /// In milliseconds.
    slot_retry_delay: AtomicU64,
}

/// What the waiting checkouts need to know about attempts that did not succeed. They
/// compare the counts with those they started with.
#[derive(Clone, Debug, Default)]
struct ConnectFailures {
    /// Attempts that failed. Every checkout that waits meanwhile fails with the cause.
    failed: u64,
    cause: Arc<str>,
    /// When and how the server last refused a connection for want of a slot, until it
    /// opens one again. The attempt goes on and no checkout fails; this is the cause to
    /// report if one times out.
    refusal: Option<(Instant, Arc<str>)>,
    /// Errors that bb8 gave to [`PostgresErrorSink`]. It does so when it has stopped
    /// counting a failed attempt. It starts none for a checkout that arrives while the
    /// attempt still counts, so such a checkout has to start again.
    ended: u64,
}

/// bb8's default.
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(30);

/// The delay in milliseconds before a pool asks a server without a free connection slot
/// again. It doubles every time up to the maximum, which bounds how long a free slot goes
/// unnoticed, and starts over once the server answers in another way.
const MIN_SLOT_RETRY_DELAY: u64 = 100;
const MAX_SLOT_RETRY_DELAY: u64 = 1000;

/// A refusal that is older than this is not why a checkout times out. The pool asks every
/// second, so the server has stopped answering.
const MAX_REFUSAL_AGE: Duration = Duration::from_secs(3);

impl ConnectionManager {
    fn new(config: Config, tls: MakeTlsConnector) -> Self {
        Self {
            config,
            tls,
            password_provider: None,
            connection_timeout: CONNECTION_TIMEOUT,
            connect_failures: watch::Sender::default(),
            slot_retry_turn: Mutex::new(()),
            slot_retry_delay: AtomicU64::new(MIN_SLOT_RETRY_DELAY),
        }
    }

    fn with_password_provider(mut self, provider: Arc<dyn PasswordProvider>) -> Self {
        self.password_provider = Some(provider);
        self
    }

    /// One attempt to open a connection.
    async fn open(&self) -> std::result::Result<tokio_postgres::Client, ConnectionManagerError> {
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

    /// Goes on asking a server that has no connection slot free, until it opens a
    /// connection, fails in another way, or no checkout is waiting any more.
    ///
    /// The pool asks once per delay, however many queries wait, because a full server
    /// starts a process for every connection it refuses.
    async fn wait_for_slot(
        &self,
        mut refusal: ConnectionManagerError,
    ) -> std::result::Result<tokio_postgres::Client, ConnectionManagerError> {
        loop {
            self.connect_failures.send_modify(|failures| {
                let message = describe_connect_failure(&refusal);
                failures.refusal = Some((Instant::now(), message.into()));
            });
            // At least one delay, even if the checkouts leave. bb8 starts no attempt for the
            // next one while this one counts, so short waits in a row do not each ask the
            // server.
            refusal = loop {
                self.slot_retry_turn().await;
                let attempt = timeout(self.connection_timeout, self.open());
                tokio::select! {
                    biased;
                    // No checkout is left, and the slot is for someone else.
                    () = self.connect_failures.closed() => return Err(refusal),
                    result = attempt => match result {
                        Ok(Err(e)) if is_out_of_slots(&e) => break e,
                        Ok(result) => return result,
                        // An attempt that hangs is of no use to the checkouts it was for, and
                        // bb8 would go on counting it as the one for the next checkout.
                        Err(_) => {}
                    },
                }
            };
        }
    }

    /// Waits until this pool may ask a server without a free connection slot again. The
    /// turn is over before the attempt, so one that the network holds up delays no other.
    async fn slot_retry_turn(&self) {
        let _turn = self.slot_retry_turn.lock().await;
        let delay = self.slot_retry_delay.load(Ordering::Relaxed);
        self.slot_retry_delay
            .store((delay * 2).min(MAX_SLOT_RETRY_DELAY), Ordering::Relaxed);
        sleep(Duration::from_millis(delay)).await;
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
        let result = match self.open().await {
            Err(e) if is_out_of_slots(&e) => self.wait_for_slot(e).await,
            result => result,
        };
        if matches!(&result, Err(e) if is_out_of_slots(e)) {
            return result;
        }
        self.slot_retry_delay
            .store(MIN_SLOT_RETRY_DELAY, Ordering::Relaxed);
        self.connect_failures.send_if_modified(|failures| {
            failures.refusal = None;
            if let Err(e) = &result {
                failures.failed += 1;
                failures.cause = describe_connect_failure(e).into();
            }
            result.is_err()
        });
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
    connect_failures: watch::Sender<ConnectFailures>,
    join_push_down: JoinPushDown,
    unsupported_type_action: UnsupportedTypeAction,
    io_handle: Option<Handle>,
    /// Detected once while validating the pool. The variant describes the
    /// server, so every connection this pool hands out reports it without
    /// asking again; see [`PostgresConnection::with_variant`].
    variant: PostgresVariant,
    /// Detected with the variant.
    zoned_timestamps: ZonedTimestamps,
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

        // The connection string without the password and the TLS parameters. A URI
        // keeps its password, which `Config` decodes.
        let mut connection_string = String::new();
        let mut ssl_mode = "verify-full".to_string();
        let mut ssl_rootcert: Option<String> = None;
        let mut static_password: Option<SecretString> = None;

        if let Some(pg_connection_string) = params
            .get("connection_string")
            .map(SecretBox::expose_secret)
        {
            let (str, mode, cert_path, password) = if is_connection_uri(pg_connection_string) {
                let (uri, mode, cert_path) = split_uri_tls_params(pg_connection_string)?;
                (uri, mode, cert_path, None)
            } else {
                parse_connection_string(pg_connection_string)
            };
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
            "disable" => SslMode::Disable,
            "prefer" => SslMode::Prefer,
            // tokio_postgres supports only disable, require and prefer
            _ => SslMode::Require,
        };

        // A password provider, the caller's or the one that wraps the static password
        // below, sets the password on each connection. Without one, `config` connects
        // with the password of a URI, if it has any.
        let mut config =
            Config::from_str(connection_string.as_str()).context(ConnectionPoolSnafu)?;
        config.ssl_mode(mode);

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
        let error_sink = PostgresErrorSink {
            connect_failures: connect_failures.clone(),
        };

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

        let pool = Arc::new(build_pool(pool_builder, manager).await?);

        // Verify the pool, and take the server's variant from the same connection:
        // it is fixed for the pool's lifetime, so detecting it here costs nothing
        // extra and spares every later caller the round trip.
        let (variant, zoned_timestamps) = {
            let conn = checkout(Arc::clone(&pool), connect_failures.subscribe()).await?;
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
            (
                variant_from_version(&version),
                ZonedTimestamps::for_server(&version),
            )
        };

        Ok(PostgresConnectionPool {
            pool,
            connect_failures,
            join_push_down,
            unsupported_type_action: UnsupportedTypeAction::default(),
            io_handle: None,
            variant,
            zoned_timestamps,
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
    /// None for a server that is not certainly `PostgreSQL`; see
    /// [`ZonedTimestamps::for_server`].
    #[must_use]
    pub fn zoned_timestamps(&self) -> ZonedTimestamps {
        self.zoned_timestamps.clone()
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
        // Only the first `=` separates: a value, such as a password, may contain more.
        if let Some((name, value)) = param.split_once('=') {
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

/// Whether a connection string is a [connection URI] rather than `key=value` pairs, by the
/// schemes that libpq and [`Config`] accept.
///
/// [connection URI]: https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING-URIS
fn is_connection_uri(connection_string: &str) -> bool {
    let connection_string = connection_string.trim_start();
    connection_string.starts_with("postgresql://") || connection_string.starts_with("postgres://")
}

/// Takes `sslmode` and `sslrootcert` out of a connection URI, and returns the URI without
/// them, the TLS mode (`verify-full` when the URI has none), and the certificate path.
///
/// [`Config`] parses everything else, but it refuses `sslrootcert` and the `verify-*` modes.
/// A URI that [`Config`] would read otherwise than libpq is refused.
fn split_uri_tls_params(uri: &str) -> Result<(String, String, Option<String>)> {
    let uri = uri.trim();
    let mut ssl_mode = "verify-full".to_string();
    let mut ssl_rootcert_path = None;

    // Only the `@` that ends the user and password may be unescaped, and they hold no `/` or
    // `?`. Otherwise a part of the password could be read as the host or a parameter, which
    // errors name.
    let scheme = uri.find("://").map_or(0, |at| at + 3);
    let authority = uri[scheme..].find('@').map_or(scheme, |at| scheme + at + 1);
    ensure!(
        !uri[scheme..authority].contains(['/', '?']) && !uri[authority..].contains('@'),
        InvalidConnectionUriSnafu {
            reason: "a password or another value in it contains an unescaped `@`, `/` or `?`. Write them as `%40`, `%2F` and `%3F`."
        }
    );
    let Some(query) = uri[authority..].find('?').map(|at| authority + at) else {
        return Ok((uri.to_string(), ssl_mode, ssl_rootcert_path));
    };

    let decode = |text| {
        percent_decode_str(text)
            .decode_utf8()
            .ok()
            .context(InvalidConnectionUriSnafu {
                reason: "a parameter in it is not UTF-8 text.",
            })
    };
    let mut has_hostaddr = false;
    let mut kept = Vec::new();
    for param in uri[query + 1..].split('&') {
        let Some((name, value)) = param.split_once('=') else {
            kept.push(param);
            continue;
        };
        match decode(name)?.as_ref() {
            "sslmode" => {
                ssl_mode = decode(value)?.into_owned();
                ensure!(
                    matches!(
                        ssl_mode.as_str(),
                        "disable" | "prefer" | "require" | "verify-ca" | "verify-full"
                    ),
                    InvalidConnectionUriSnafu {
                        reason: "its `sslmode` is unknown. Use `disable`, `prefer`, `require`, `verify-ca` or `verify-full`."
                    }
                );
            }
            "sslrootcert" => ssl_rootcert_path = Some(decode(value)?.into_owned()),
            // libpq takes the last of several and splits a list of hosts; `Config` adds each
            // to the others and splits nothing.
            "host" | "port" => {
                return InvalidConnectionUriSnafu {
                    reason: "it has a `host` or `port` parameter. Write them as `host:port` before the database name.",
                }.fail();
            }
            "hostaddr" if has_hostaddr => {
                return InvalidConnectionUriSnafu {
                    reason: "it has more than one `hostaddr`.",
                }
                .fail();
            }
            name => {
                has_hostaddr |= name == "hostaddr";
                kept.push(param);
            }
        }
    }

    let mut stripped = uri[..query].to_string();
    if !kept.is_empty() {
        stripped.push('?');
        stripped.push_str(&kept.join("&"));
    }
    Ok((stripped, ssl_mode, ssl_rootcert_path))
}

/// Names what a pool connects to. Tables of pools with the same name are joined in one
/// query on one of the pools, so it covers every setting that picks the server or the
/// tables a name refers to. Text is quoted, so that no value can pass for another setting.
fn get_join_context(config: &Config) -> JoinPushDown {
    let mut join_push_context_str = String::new();
    for host in config.get_hosts() {
        join_push_context_str.push_str(&format!("host={host:?},"));
    }
    for address in config.get_hostaddrs() {
        join_push_context_str.push_str(&format!("hostaddr={address},"));
    }
    for port in config.get_ports() {
        join_push_context_str.push_str(&format!("port={port},"));
    }
    if let Some(dbname) = config.get_dbname() {
        join_push_context_str.push_str(&format!("db={dbname:?},"));
    }
    if let Some(user) = config.get_user() {
        join_push_context_str.push_str(&format!("user={user:?},"));
    }
    if let Some(options) = config.get_options() {
        // `EXPLAIN` prints the name, and an option may hold a secret of the application.
        let digest = Sha256::digest(options.as_bytes());
        join_push_context_str.push_str(&format!("options={digest:x},"));
    }
    // A primary and its standbys may hold different rows at the same time.
    let session = config.get_target_session_attrs();
    if session != TargetSessionAttrs::Any {
        join_push_context_str.push_str(&format!("target_session_attrs={session:?},"));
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
///
/// A server that is up but has no connection slot free is the exception, and
/// [`ConnectionManager`] itself asks it again while a checkout waits.
fn pool_builder(max_size: u32) -> bb8::Builder<ConnectionManager> {
    bb8::Pool::builder()
        .max_size(max_size)
        .retry_connection(false)
}

/// Builds the pool and opens its minimum of idle connections, within the same time as a
/// checkout has.
///
/// [`test_connection`] has just closed a connection whose slot the server may not have
/// freed yet, or may have given to another client. So the build counts as a waiting
/// checkout, which makes these connections wait for a slot as well.
async fn build_pool(
    builder: bb8::Builder<ConnectionManager>,
    manager: ConnectionManager,
) -> Result<bb8::Pool<ConnectionManager>> {
    let timeout = manager.connection_timeout;
    let failures = manager.connect_failures.subscribe();
    let build = builder.connection_timeout(timeout).build(manager);
    match tokio::time::timeout(timeout, build).await {
        Ok(pool) => pool.map_err(map_pool_build_error),
        Err(_) => Err(pool_timeout_error(&failures.borrow())),
    }
}

/// Checks a connection out of the pool, failing as soon as an attempt to open a new
/// connection fails, unless the server only has no connection slot free.
///
/// bb8 opens connections in background tasks and sends the error of a failed attempt to
/// the error sink, never to the waiting checkout. With the server down, every checkout
/// that finds no usable idle connection would wait the whole timeout (30 s by default)
/// and then report only `TimedOut`. A checkout that an idle or newly opened connection
/// satisfies is unaffected; only a failed connection attempt during the wait ends it early.
///
/// A server without a free slot (SQLSTATE 53300) is up, and the wait can end in two ways:
/// a query returns one of the pool's connections, or a slot comes free and the attempt,
/// which keeps asking, gets it. So the checkout keeps its place in bb8's queue until the
/// pool's connection timeout, and then reports the refusal. That holds for a pool with
/// nothing open too: another pool or client frees the slot it needs, and whether the pool
/// still has a connection open depends on idle and lifetime limits the query cannot see.
///
/// `failures` must be subscribed before the checkout starts, so an attempt the
/// checkout itself triggers cannot fail unseen.
async fn checkout(
    pool: Arc<bb8::Pool<ConnectionManager>>,
    mut failures: watch::Receiver<ConnectFailures>,
) -> Result<bb8::PooledConnection<'static, ConnectionManager>> {
    let started = Instant::now();
    let ConnectFailures {
        failed, mut ended, ..
    } = *failures.borrow_and_update();
    let get = pool.get_owned();
    tokio::pin!(get);
    loop {
        tokio::select! {
            biased;
            conn = &mut get => return conn.map_err(|e| match e {
                bb8::RunError::TimedOut => pool_timeout_error(&failures.borrow()),
                e => map_pool_run_error(e),
            }),
            changed = failures.changed() => {
                if changed.is_err() {
                    return get.await.map_err(map_pool_run_error);
                }
                let now = failures.borrow_and_update().clone();
                if now.failed > failed {
                    return Err(Error::ConnectionAttemptFailed {
                        message: now.cause.to_string(),
                    });
                }
                // bb8 starts an attempt for the new `get` unless enough are pending. Only a
                // checkout that has just started can be without an attempt. An older one
                // keeps its place in the queue and its deadline, which would start again.
                if now.ended > ended && started.elapsed() < Duration::from_secs(1) {
                    ended = now.ended;
                    get.set(pool.get_owned());
                }
            }
        }
    }
}

/// Why no connection became available in time, as far as the server has said.
fn pool_timeout_error(failures: &ConnectFailures) -> Error {
    match &failures.refusal {
        Some((at, refusal)) if at.elapsed() < MAX_REFUSAL_AGE => Error::NoConnectionSlot {
            message: refusal.to_string(),
        },
        _ => Error::ConnectionPoolTimedOut,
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

/// Checks that one of the hosts is reachable, so that the error can name a wrong host or port.
///
/// [`Config::connect`] tries the hosts in turn, each on its own port or all on the only one,
/// so one that is down is no error while another is up. With `hostaddr` it connects to that
/// address, and the host, which only names the server, need not resolve.
async fn verify_postgres_config(config: &Config) -> Result<()> {
    if !config.get_hostaddrs().is_empty() {
        return Ok(());
    }
    let ports = config.get_ports();
    let mut unreachable = None;
    for (i, host) in config.get_hosts().iter().enumerate() {
        let port = if ports.len() == 1 { 0 } else { i };
        let (Host::Tcp(host), Some(&port)) = (host, ports.get(port)) else {
            return Ok(());
        };
        match verify_ns_lookup_and_tcp_connect(host, port).await {
            Ok(()) => return Ok(()),
            Err(source) => {
                unreachable.get_or_insert(Error::InvalidHostOrPortError {
                    source,
                    host: host.clone(),
                    port,
                });
            }
        }
    }

    unreachable.map_or(Ok(()), Err)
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

/// Receives the errors that bb8 returns to no checkout. The error that ended an attempt to
/// open a connection arrives once bb8 has stopped counting that attempt as pending.
#[derive(Debug, Clone)]
struct PostgresErrorSink {
    connect_failures: watch::Sender<ConnectFailures>,
}

impl ErrorSink<ConnectionManagerError> for PostgresErrorSink {
    fn sink(&self, error: ConnectionManagerError) {
        tracing::debug!("Postgres Pool Error: {error}");
        self.connect_failures
            .send_modify(|failures| failures.ended += 1);
    }

    fn boxed_clone(&self) -> Box<dyn ErrorSink<ConnectionManagerError>> {
        Box::new(self.clone())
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
    use std::pin::pin;
    use std::sync::atomic::Ordering::SeqCst;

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

    /// A server that speaks just enough of the PostgreSQL protocol to open or refuse a
    /// connection, so that these tests need no PostgreSQL. `connection_slots.rs` in the
    /// integration tests checks the same behavior against a real one.
    struct StubServer {
        port: u16,
        /// How many connections may be open at once.
        slots: std::sync::atomic::AtomicUsize,
        open: std::sync::atomic::AtomicUsize,
        /// How many connections were asked for.
        attempts: std::sync::atomic::AtomicUsize,
        /// How many connections were refused for want of a slot.
        refused: std::sync::atomic::AtomicUsize,
        /// The error for a connection there is no slot for.
        refusal: (&'static str, &'static str),
        /// How long the server takes to answer, in milliseconds.
        latency: AtomicU64,
        /// How many of the next connections to leave unanswered until `resume`.
        stalls: std::sync::atomic::AtomicUsize,
        resume: tokio::sync::Notify,
        listener: tokio::task::JoinHandle<()>,
    }

    const FULL: (&str, &str) = ("53300", "sorry, too many clients already");

    impl StubServer {
        async fn start(slots: usize, refusal: (&'static str, &'static str)) -> Arc<Self> {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind an ephemeral port");
            let port = listener.local_addr().expect("local address").port();
            Arc::new_cyclic(|server: &std::sync::Weak<Self>| Self {
                port,
                slots: slots.into(),
                open: 0.into(),
                attempts: 0.into(),
                refused: 0.into(),
                refusal,
                latency: 0.into(),
                stalls: 0.into(),
                resume: tokio::sync::Notify::new(),
                listener: tokio::spawn({
                    let server = server.clone();
                    async move {
                        while let Ok((socket, _)) = listener.accept().await {
                            let Some(server) = server.upgrade() else {
                                return;
                            };
                            tokio::spawn(async move { server.serve(socket).await });
                        }
                    }
                }),
            })
        }

        /// One connection. An error is the client hanging up.
        async fn serve(&self, mut socket: tokio::net::TcpStream) -> std::io::Result<()> {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            const READY: &[u8] = b"Z\0\0\0\x05I";
            // An answer is several small writes, and Linux would hold each back for 40 ms.
            socket.set_nodelay(true)?;
            let startup = socket.read_u32().await? as usize;
            socket.read_exact(&mut vec![0; startup - 4]).await?;
            self.attempts.fetch_add(1, SeqCst);
            let stall = self
                .stalls
                .fetch_update(SeqCst, SeqCst, |stalls| stalls.checked_sub(1));
            if stall.is_ok() {
                self.resume.notified().await;
            }
            sleep(Duration::from_millis(self.latency.load(SeqCst))).await;
            let slot = self.open.fetch_update(SeqCst, SeqCst, |open| {
                (open < self.slots.load(SeqCst)).then_some(open + 1)
            });
            if slot.is_err() {
                self.refused.fetch_add(1, SeqCst);
                let (code, message) = self.refusal;
                let fields = format!("SFATAL\0VFATAL\0C{code}\0M{message}\0\0");
                socket.write_u8(b'E').await?;
                socket.write_u32(fields.len() as u32 + 4).await?;
                return socket.write_all(fields.as_bytes()).await;
            }
            let result = async {
                socket.write_all(b"R\0\0\0\x08\0\0\0\0").await?;
                socket.write_all(READY).await?;
                // Every message is a simple query: the session's `SET`s or a validity check.
                loop {
                    if socket.read_u8().await? != b'Q' {
                        return Ok(());
                    }
                    let length = socket.read_u32().await? as usize;
                    socket.read_exact(&mut vec![0; length - 4]).await?;
                    socket.write_all(b"C\0\0\0\x08SET\0").await?;
                    socket.write_all(READY).await?;
                }
            }
            .await;
            self.open.fetch_sub(1, SeqCst);
            result
        }

        fn attempts(&self) -> usize {
            self.attempts.load(SeqCst)
        }

        async fn until(&self, what: &str, condition: impl Fn(&Self) -> bool) {
            let met = async {
                while !condition(self) {
                    sleep(Duration::from_millis(5)).await;
                }
            };
            timeout(Duration::from_secs(5), met).await.expect(what);
        }

        /// Frees a slot after the first refusal.
        async fn free_a_slot_after_a_refusal(&self) {
            self.until("an attempt", |server| server.attempts() > 0)
                .await;
            sleep(Duration::from_millis(50)).await;
            self.slots.store(1, SeqCst);
        }

        /// Leaves the attempt after the first `answered` ones without an answer, and
        /// returns once it is made.
        async fn stall_after(&self, answered: usize) {
            self.until("the first attempts", |server| server.attempts() >= answered)
                .await;
            self.stalls.store(1, SeqCst);
            self.until("another attempt", |server| server.stalls.load(SeqCst) == 0)
                .await;
        }

        fn manager(&self) -> ConnectionManager {
            let mut config = Config::new();
            config
                .host("127.0.0.1")
                .port(self.port)
                .user("postgres")
                .ssl_mode(tokio_postgres::config::SslMode::Disable);
            let tls = MakeTlsConnector::new(TlsConnector::new().expect("TLS connector"));
            ConnectionManager::new(config, tls)
        }

        fn pool(&self, max_size: u32, timeout: Duration) -> TestPool {
            TestPool::new(self.manager(), max_size, timeout)
        }
    }

    #[derive(Clone)]
    struct TestPool {
        pool: Arc<bb8::Pool<ConnectionManager>>,
        failures: watch::Sender<ConnectFailures>,
    }

    impl TestPool {
        fn new(mut manager: ConnectionManager, max_size: u32, timeout: Duration) -> Self {
            manager.connection_timeout = timeout;
            let failures = manager.connect_failures.clone();
            let pool = pool_builder(max_size)
                .connection_timeout(timeout)
                .error_sink(Box::new(PostgresErrorSink {
                    connect_failures: failures.clone(),
                }))
                .build_unchecked(manager);
            Self {
                pool: Arc::new(pool),
                failures,
            }
        }

        async fn checkout(&self) -> Result<bb8::PooledConnection<'static, ConnectionManager>> {
            checkout(Arc::clone(&self.pool), self.failures.subscribe()).await
        }
    }

    const NO_SLOT: &str = "PostgreSQL connection failed: timed out waiting for a connection while the server refused new ones (db error: FATAL: sorry, too many clients already). Reduce concurrent queries or the connection pool size, or raise the server's connection limit.";

    /// Eight queries on a pool of five, on a server with three slots: five queries wait.
    #[tokio::test]
    async fn checkouts_wait_for_a_pooled_connection_when_the_server_is_full() {
        let server = StubServer::start(3, FULL).await;
        let pool = server.pool(5, Duration::from_secs(30));
        let mut queries = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let pool = pool.clone();
            queries.spawn(async move {
                let conn = pool.checkout().await?;
                sleep(Duration::from_millis(200)).await;
                drop(conn);
                Ok::<_, Error>(())
            });
        }
        let results = queries.join_all().await;
        assert!(results.iter().all(Result::is_ok), "{results:?}");
        assert_eq!(pool.pool.state().connections, 3);
    }

    /// The pool's own connection stays busy, or it has none, and another client frees a slot.
    #[tokio::test]
    async fn a_waiting_checkout_takes_a_slot_that_comes_free() {
        for own in [0, 1] {
            let server = StubServer::start(own, FULL).await;
            let pool = server.pool(3, Duration::from_secs(30));
            let mut busy = Vec::new();
            for _ in 0..own {
                busy.push(pool.checkout().await.expect("a slot is free"));
            }
            let mut waiting = pin!(pool.checkout());
            timeout(Duration::from_millis(500), &mut waiting)
                .await
                .expect_err("the checkout must wait while no slot is free");
            server.slots.store(own + 1, SeqCst);
            timeout(Duration::from_secs(5), waiting)
                .await
                .expect("the pool must ask the server again")
                .expect("a slot is free");
        }
    }

    /// Time is all that a full server needs; every other answer is final.
    #[tokio::test]
    async fn only_a_full_server_is_worth_waiting_for() {
        let timeout = Duration::from_secs(2);
        for (refusal, own, expected) in [
            (FULL, 0, NO_SLOT),
            (FULL, 1, NO_SLOT),
            (("57P03", "the database system is starting up"), 1, "PostgreSQL connection failed: db error: FATAL: the database system is starting up. Ensure the PostgreSQL server is running and reachable."),
            (("28P01", "password authentication failed"), 1, "PostgreSQL connection failed: db error: FATAL: password authentication failed. Ensure the PostgreSQL server is running and reachable."),
            // The same words with another SQLSTATE: the code decides.
            (("53400", FULL.1), 1, "PostgreSQL connection failed: db error: FATAL: sorry, too many clients already. Ensure the PostgreSQL server is running and reachable."),
        ] {
            let server = StubServer::start(own, refusal).await;
            let pool = server.pool(3, timeout);
            let mut busy = Vec::new();
            for _ in 0..own {
                busy.push(pool.checkout().await.expect("a slot is free"));
            }
            let started = Instant::now();
            let error = pool.checkout().await.err().expect("there is no slot");
            assert_eq!(error.to_string(), expected);
            assert_eq!(
                started.elapsed() >= timeout,
                refusal == FULL,
                "{refusal:?} with {own} connections open: {:?}",
                started.elapsed()
            );
        }
    }

    /// However many queries wait, the pool asks a full server about once a second, also if
    /// the server takes its time to refuse.
    #[tokio::test]
    async fn waiting_checkouts_do_not_flood_a_full_server() {
        for latency in [0, 500] {
            let server = StubServer::start(0, FULL).await;
            server.latency.store(latency, SeqCst);
            let pool = server.pool(10, Duration::from_secs(3));
            let mut waiting = tokio::task::JoinSet::new();
            for _ in 0..100 {
                let pool = pool.clone();
                waiting.spawn(async move { pool.checkout().await.err().map(|e| e.to_string()) });
            }
            for error in waiting.join_all().await {
                assert_eq!(error.as_deref(), Some(NO_SLOT));
            }
            // One for each connection the pool has room for, and then 0.1, 0.3, 0.7, 1.5
            // and 2.5 s after the first refusal.
            let attempts = server.attempts();
            assert!(
                (14..=15).contains(&attempts),
                "{attempts} attempts on a server that answers after {latency} ms"
            );
        }
    }

    /// A pool whose queries have all been served leaves the next free slot to others.
    #[tokio::test]
    async fn a_pool_stops_asking_once_no_checkout_waits() {
        let server = StubServer::start(1, FULL).await;
        let pool = server.pool(3, Duration::from_secs(30));
        let busy = pool.checkout().await.expect("a slot is free");
        let mut waiting = pin!(pool.checkout());
        timeout(Duration::from_millis(250), &mut waiting)
            .await
            .expect_err("the checkout must wait while no slot is free");
        drop(busy);
        let served = waiting.await.expect("the returned connection");
        server.slots.store(3, SeqCst);
        sleep(Duration::from_secs(2)).await;
        assert_eq!(pool.pool.state().connections, 1);
        drop(served);
    }

    /// The same, when the server opens the connection just after the last checkout left.
    #[tokio::test]
    async fn a_pool_gives_up_a_connection_that_comes_too_late() {
        let server = StubServer::start(0, FULL).await;
        let pool = server.pool(3, Duration::from_secs(30));
        let waiting = tokio::spawn({
            let pool = pool.clone();
            async move { pool.checkout().await.map(drop) }
        });
        server.stall_after(1).await;
        waiting.abort();
        let _ = waiting.await;
        server.slots.store(1, SeqCst);
        server.resume.notify_one();
        sleep(Duration::from_millis(500)).await;
        assert_eq!(server.open.load(SeqCst), 0);
        assert_eq!(pool.pool.state().connections, 0);
        let opened = pool.checkout().await;
        assert!(opened.is_ok(), "the next checkout: {opened:?}");
    }

    /// An attempt that hangs is given up after the pool's timeout. bb8 would count it as
    /// the attempt for the next checkout, which would then wait for it in vain.
    #[tokio::test]
    async fn a_checkout_is_not_left_to_an_attempt_that_hangs() {
        let server = StubServer::start(0, FULL).await;
        let pool = server.pool(3, Duration::from_secs(2));
        let (timed_out, ()) = tokio::join!(pool.checkout(), server.stall_after(1));
        assert_eq!(timed_out.expect_err("no slot").to_string(), NO_SLOT);
        server.slots.store(1, SeqCst);
        let opened = pool.checkout().await;
        assert!(opened.is_ok(), "the next checkout: {opened:?}");
    }

    /// Checkouts that each wait for a moment, one after another, do not each ask the
    /// server for a connection.
    #[tokio::test]
    async fn short_waits_in_a_row_do_not_flood_a_full_server() {
        let server = StubServer::start(1, FULL).await;
        let pool = server.pool(3, Duration::from_secs(30));
        let mut conn = pool.checkout().await.expect("the only slot");
        for _ in 0..50 {
            let (next, ()) = tokio::join!(pool.checkout(), async {
                sleep(Duration::from_millis(5)).await;
                drop(conn);
            });
            conn = next.expect("the connection that was returned");
            // Nobody waits for a moment.
            sleep(Duration::from_millis(5)).await;
        }
        // Far fewer than waits, however slow the machine is.
        let attempts = server.attempts();
        assert!((3..=25).contains(&attempts), "{attempts} attempts");
    }

    /// A checkout that times out because the pool is used up does not blame the server
    /// for a refusal that it has since made good.
    #[tokio::test]
    async fn a_refusal_is_not_the_cause_once_the_server_opens_a_connection() {
        let server = StubServer::start(0, FULL).await;
        let pool = server.pool(1, Duration::from_secs(1));
        let (first, second, ()) = tokio::join!(
            async {
                let conn = pool.checkout().await;
                sleep(Duration::from_secs(2)).await;
                conn.map(drop)
            },
            async {
                sleep(Duration::from_millis(20)).await;
                pool.checkout().await.map(drop)
            },
            server.free_a_slot_after_a_refusal(),
        );
        assert!(first.is_ok(), "{first:?}");
        let second = second.expect_err("the pool's only connection is in use");
        assert!(matches!(second, Error::ConnectionPoolTimedOut), "{second}");
    }

    /// Nor does it once the server has stopped answering.
    #[tokio::test]
    async fn a_refusal_is_not_the_cause_once_the_server_stops_answering() {
        let server = StubServer::start(0, FULL).await;
        let pool = server.pool(1, MAX_REFUSAL_AGE + Duration::from_millis(500));
        let (timed_out, ()) = tokio::join!(pool.checkout(), async {
            server.stall_after(1).await;
            server.stalls.store(usize::MAX, SeqCst);
        });
        let error = timed_out.expect_err("no connection");
        assert!(matches!(error, Error::ConnectionPoolTimedOut), "{error}");
    }

    /// An attempt that the network holds up delays no other.
    #[tokio::test]
    async fn an_attempt_that_hangs_does_not_stop_the_others() {
        let server = StubServer::start(0, FULL).await;
        let pool = server.pool(3, Duration::from_secs(30));
        let mut waiting = tokio::task::JoinSet::new();
        for _ in 0..2 {
            let pool = pool.clone();
            waiting.spawn(async move { pool.checkout().await.map(drop) });
        }
        // Both are refused, and then one of them hangs.
        server.stall_after(2).await;
        server.slots.store(3, SeqCst);
        let served = timeout(Duration::from_secs(5), waiting.join_all())
            .await
            .expect("the other attempt must go on");
        assert!(served.iter().all(Result::is_ok), "{served:?}");
    }

    /// A pool with a minimum of idle connections opens them before it is used. That waits
    /// for a slot too, and no longer than a checkout, even if an attempt hangs.
    #[tokio::test]
    async fn a_pool_being_built_waits_for_a_slot_until_the_timeout() {
        let timeout = Duration::from_secs(2);
        let timed_out = Error::ConnectionPoolTimedOut.to_string();
        for (free_slots, expected) in [
            (2, None),
            (0, Some(NO_SLOT)),
            // The third attempt gets the slot, and the fourth hangs.
            (1, Some(timed_out.as_str())),
        ] {
            let server = StubServer::start(0, FULL).await;
            let builder = pool_builder(3).min_idle(Some(2));
            let mut manager = server.manager();
            manager.connection_timeout = timeout;
            let started = Instant::now();
            let (pool, ()) = tokio::join!(build_pool(builder, manager), async {
                // An attempt counts before the server looks for a slot, so a slot freed at the
                // second attempt could go to it, and the third would be refused.
                server
                    .until("two refusals", |server| server.refused.load(SeqCst) == 2)
                    .await;
                server.slots.store(free_slots, SeqCst);
                if free_slots == 1 {
                    server.stall_after(3).await;
                }
            });
            let elapsed = started.elapsed();
            assert_eq!(pool.err().map(|e| e.to_string()).as_deref(), expected);
            let within = match expected {
                None => Duration::ZERO..timeout / 2,
                Some(_) => timeout..timeout + timeout / 4,
            };
            assert!(within.contains(&elapsed), "{elapsed:?}");
            server
                .until("no connection left", |server| server.open.load(SeqCst) == 0)
                .await;
        }
    }

    /// Waiting for a slot ends as soon as the server is found to be down.
    #[tokio::test]
    async fn checkouts_waiting_for_a_slot_fail_fast_once_the_server_is_down() {
        let server = StubServer::start(0, FULL).await;
        let pool = server.pool(3, Duration::from_secs(30));
        let mut waiting = tokio::task::JoinSet::new();
        for _ in 0..5 {
            let pool = pool.clone();
            waiting.spawn(async move { pool.checkout().await.err() });
        }
        sleep(Duration::from_millis(500)).await;
        assert!(waiting.try_join_next().is_none(), "they must wait");
        server.listener.abort();
        let stopped = Instant::now();
        for error in waiting.join_all().await {
            let error = error.expect("there is no server");
            assert!(
                matches!(&error, Error::ConnectionAttemptFailed { message } if message.contains("Connection refused")),
                "{error}"
            );
        }
        assert!(
            stopped.elapsed() < Duration::from_secs(2),
            "the checkouts failed {:?} after the server stopped",
            stopped.elapsed()
        );
    }

    /// A query that fails and is run again at once can arrive before bb8 has stopped
    /// counting the failed attempt. It must fail fast too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_checkout_that_follows_a_failed_one_at_once_fails_fast() {
        /// Fails every attempt before it reaches the network.
        #[derive(Debug)]
        struct NoPassword;

        #[async_trait]
        impl PasswordProvider for NoPassword {
            async fn get_password(
                &self,
            ) -> std::result::Result<SecretString, Box<dyn std::error::Error + Send + Sync>>
            {
                Err("no password".into())
            }
        }

        let mut clients = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let tls = MakeTlsConnector::new(TlsConnector::new().expect("TLS connector"));
            let manager = ConnectionManager::new(Config::new(), tls)
                .with_password_provider(Arc::new(NoPassword));
            let pool = TestPool::new(manager, 10, Duration::from_secs(2));
            clients.spawn(async move {
                let mut timed_out = 0;
                for _ in 0..5000 {
                    // On a task of its own, as the IO runtime runs it.
                    let pool = pool.clone();
                    let result = tokio::spawn(async move { pool.checkout().await.map(drop) })
                        .await
                        .expect("the checkout to finish");
                    match result.expect_err("no attempt succeeds") {
                        Error::ConnectionAttemptFailed { .. } => {}
                        Error::ConnectionPoolTimedOut => timed_out += 1,
                        e => panic!("{e}"),
                    }
                }
                timed_out
            });
        }
        let timed_out: usize = clients.join_all().await.into_iter().sum();
        assert_eq!(timed_out, 0, "of 40000 checkouts");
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
    fn parse_connection_string_keeps_equals_signs_in_values() {
        let (conn_str, _, _, password) = parse_connection_string(
            "host=localhost user=postgres password=ab=cd== dbname=mydb options=-csearch_path=app",
        );
        assert_eq!(password.as_deref(), Some("ab=cd=="));
        assert_eq!(
            conn_str.trim(),
            "host=localhost user=postgres dbname=mydb options=-csearch_path=app"
        );
    }

    #[test]
    fn a_connection_uri_gives_up_only_its_tls_params() {
        for (uri, stripped, mode, cert) in [
            // libpq's default is `prefer`; the pool's is `verify-full` in every form.
            (
                "postgresql://u:p@h:5433/db",
                "postgresql://u:p@h:5433/db",
                "verify-full",
                None,
            ),
            (
                " postgres://u:p@h/db?sslmode=disable\n",
                "postgres://u:p@h/db",
                "disable",
                None,
            ),
            (
                "postgresql://u:p@h/db?connect_timeout=5&sslmode=verify-ca&sslrootcert=%2Fca%20dir/ca.pem&options=-csearch_path%3Dapp",
                "postgresql://u:p@h/db?connect_timeout=5&options=-csearch_path%3Dapp",
                "verify-ca",
                Some("/ca dir/ca.pem"),
            ),
            // Names and values are escaped, and the last of two values counts, as in libpq.
            (
                "postgresql://u:p@h/db?sslmode=disable&ssl%6dode=verify%2Dca",
                "postgresql://u:p@h/db",
                "verify-ca",
                None,
            ),
            (
                "postgresql://h:5433/db?user=u&hostaddr=10.0.0.1",
                "postgresql://h:5433/db?user=u&hostaddr=10.0.0.1",
                "verify-full",
                None,
            ),
        ] {
            assert!(is_connection_uri(uri), "{uri}");
            let (actual, actual_mode, actual_cert) =
                split_uri_tls_params(uri).expect("the URI is valid");
            assert_eq!(
                (actual.as_str(), actual_mode.as_str(), actual_cert.as_deref()),
                (stripped, mode, cert),
                "{uri}"
            );
            Config::from_str(&actual).expect("Config accepts what is left");
        }
        assert!(!is_connection_uri("host=postgresql://h user=u"));
    }

    /// Pools with the same join context run a join on one of them, so two that may reach
    /// different tables must not have the same one.
    #[test]
    fn a_join_context_covers_every_setting_that_picks_the_tables() {
        let context = |uri: &str| {
            let config = Config::from_str(uri).expect("a valid URI");
            match get_join_context(&config) {
                JoinPushDown::AllowedFor(context) => context,
                JoinPushDown::Disallow => panic!("{uri}"),
            }
        };
        assert_eq!(
            context("postgresql://u:p@h/db"),
            context("postgresql://u:other@h:5432/db?connect_timeout=5")
        );
        let uris = [
            "postgresql://u:p@a:1,b:2/db",
            "postgresql://u:p@a:1,b:3/db",
            "postgresql://u:p@a:1,c:2/db",
            "postgresql://u:p@a:1/db",
            "postgresql://u:p@a:1/db?hostaddr=10.0.0.1",
            "postgresql://u:p@a:1/db?hostaddr=10.0.0.2",
            "postgresql://u:p@a:1/db?options=-csearch_path%3Dx",
            "postgresql://u:p@a:1/db?options=-csearch_path%3Dy",
            "postgresql://u,options=-csearch_path%3Dy:p@a:1/db",
            "postgresql://u:p@a:1/db?target_session_attrs=read-write",
            "postgresql://u:p@a:1/db?target_session_attrs=read-only",
        ];
        let contexts: std::collections::HashSet<_> = uris.iter().map(|uri| context(uri)).collect();
        assert_eq!(contexts.len(), uris.len(), "{contexts:?}");

        let secret = context("postgresql://u:hunter2@h/db?options=-capp.token%3Dhunter3");
        assert!(!secret.contains("hunter"), "{secret}");
    }

    #[test]
    fn a_connection_uri_is_refused_without_repeating_it() {
        const UNESCAPED: &str = "a password or another value in it contains an unescaped `@`, `/` or `?`. Write them as `%40`, `%2F` and `%3F`.";
        const MODE: &str = "its `sslmode` is unknown. Use `disable`, `prefer`, `require`, `verify-ca` or `verify-full`.";
        const HOST: &str = "it has a `host` or `port` parameter. Write them as `host:port` before the database name.";
        for (uri, reason) in [
            // Used as they are, these would put the end of the password into an error.
            ("postgresql://u:hun@ter2@h/db", UNESCAPED),
            ("postgresql://u:hun@ter2@h/db?sslmode=disable", UNESCAPED),
            ("postgresql://u:hun@te/r2@h/db", UNESCAPED),
            ("postgresql://u:hun@t?sslrootcert=er2@h/db", UNESCAPED),
            ("postgresql://u:hun?ter2@h/db", UNESCAPED),
            ("postgresql://u:hun/ter2@h/db", UNESCAPED),
            ("postgresql://h/db?user=u&password=hun@ter2", UNESCAPED),
            ("postgresql://h?password=hun@ter2&user=u", UNESCAPED),
            ("postgresql://u:p@h/db?sslmode=verify_full", MODE),
            ("postgresql://u:p@h/db?sslmode=Verify-Full", MODE),
            ("postgresql://u:p@h/db?sslmode=allow", MODE),
            ("postgresql://u:p@h/db?sslmode=", MODE),
            ("postgresql://u:p@h/db?sslmode=disable&ssl%6dode=no", MODE),
            ("postgresql://u:p@old/db?host=new", HOST),
            ("postgresql://u:p@old?h%6fst=new", HOST),
            ("postgresql://old/db?port=5433", HOST),
            ("postgresql:///db?host=a,b", HOST),
            (
                "postgresql://h/db?hostaddr=10.0.0.1&host%61ddr=10.0.0.2",
                "it has more than one `hostaddr`.",
            ),
        ] {
            let err = split_uri_tls_params(uri).expect_err(uri);
            assert_eq!(
                err.to_string(),
                format!("Invalid connection string: {reason}"),
                "{uri}"
            );
        }
    }

    #[test]
    fn parse_connection_string_without_password() {
        let (conn_str, _ssl_mode, _cert_path, password) =
            parse_connection_string("host=localhost user=postgres dbname=mydb");
        assert_eq!(conn_str.trim(), "host=localhost user=postgres dbname=mydb");
        assert!(password.is_none());
    }
}
