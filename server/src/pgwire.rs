//! A Postgres wire-protocol front over the ordinary execution machinery.
//!
//! The decision this implements (recorded 2026-11-16): HTTP + Arrow stays the
//! native data plane, and this is a **compatibility layer, not a rewrite** — a
//! TCP listener that speaks enough of the v3 protocol for `psql` and the
//! simple-protocol path every driver and BI tool is built on. Each connection
//! authenticates with a platform credential as its password and is pinned to one
//! ordinary worker session, so history, principal attribution, metering, and
//! failure classification share the normal data path. The reserved database
//! `duckfleet_system` instead performs bounded metadata reads without a worker.
//!
//! The unsupported surface refuses rather than misbehaves: COPY, LISTEN/NOTIFY,
//! cursors, and extended-protocol bind parameters (interpolate client-side, as
//! psql and psycopg2 already do). Results travel in text format. CancelRequest
//! cancels the connection's running statement through the session cancel path.
use anyhow::{Context, Result, bail};
use arrow_array::{Array, RecordBatch, cast::AsArray, types};
use arrow_schema::{DataType, TimeUnit};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufStream};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::{ApiError, compute::SessionRequest, credentials::Identity, system_query};

/// Separate bound on wire sockets, including unauthenticated and idle clients.
/// Backend sessions also acquire the gateway's shared HTTP/pgwire/platform permit.
/// Without a socket bound, every accepted
/// socket spawned an unbounded task, so a client that connected and sent nothing
/// parked a task forever.
const MAX_CONNECTIONS: usize = 64;

/// How long a connection has to get through the startup handshake. A peer that
/// opens a socket and never speaks must not hold a connection slot indefinitely.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// A cleartext password frame contains the token, its NUL terminator, and a
/// four-byte length field. Check this before allocating unauthenticated input.
const MAX_PASSWORD_MESSAGE_LENGTH: i32 = 8192 + 1 + 4;
/// Revalidate idle connections too, including a client parked halfway through a
/// message or waiting to Sync after an extended-protocol error.
const AUTH_CHECK_INTERVAL: Duration = Duration::from_secs(5);
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

const PROTOCOL_V3: i32 = 196_608;
const SSL_REQUEST: i32 = 80_877_103;
const CANCEL_REQUEST: i32 = 80_877_102;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConnectionMode {
    Warehouse,
    System,
}

/// What the gateway hands this module: just enough to authenticate a token and
/// run statements through a worker session under a named principal.
pub(crate) trait Platform: Send + Sync + 'static {
    fn authenticate(
        &self,
        token: String,
        mode: ConnectionMode,
    ) -> impl std::future::Future<Output = std::result::Result<Identity, ApiError>> + Send;
    fn revalidate(
        &self,
        identity: &Identity,
        mode: ConnectionMode,
    ) -> impl std::future::Future<Output = std::result::Result<(), ApiError>> + Send;
    /// `compute` is the connection's request (#204): from its startup options or
    /// `SET duckfleet.*` before the first statement, else the default pool.
    fn open_session(
        &self,
        identity: &Identity,
        request: &SessionRequest,
    ) -> impl std::future::Future<Output = std::result::Result<Session, ApiError>> + Send;
    fn query(
        &self,
        identity: &Identity,
        session: &Session,
        request_id: Uuid,
        sql: String,
    ) -> impl std::future::Future<Output = QueryOutcome> + Send;
    fn query_system(
        &self,
        identity: &Identity,
        request: system_query::Request,
    ) -> impl std::future::Future<Output = std::result::Result<system_query::SystemResult, ApiError>>
    + Send;
    fn close_session(&self, session: Session) -> impl std::future::Future<Output = ()> + Send;
    /// Cancels the session's running statement, as the original connection's
    /// principal. Possession of the connection's secret key authorizes it.
    /// `request` is the statement in flight when the CancelRequest arrived, so
    /// a statement still queued (not yet the session's active query) is
    /// cancelled too rather than the request being silently lost.
    fn cancel(
        &self,
        identity: &Identity,
        session: &Session,
        request: Option<Uuid>,
    ) -> impl std::future::Future<Output = ()> + Send;
    fn draining(&self) -> bool;
}

#[derive(Clone)]
pub(crate) struct Session {
    pub application_name: Option<String>,
    pub endpoint: String,
    pub session_id: String,
}

/// BackendKeyData for live connections, so a CancelRequest arriving on a new
/// socket can find the session it targets. Keys are random per connection and
/// removed when the connection ends; an unknown or mismatched key is ignored.
mod cancel_keys {
    use super::{Identity, Session, Uuid};
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    struct Target {
        secret: i32,
        identity: Identity,
        session: Option<Session>,
        request: Option<Uuid>,
        /// A statement is being handled: opening a session, queued, or running.
        in_statement: bool,
        /// A valid CancelRequest arrived during the current statement.
        canceled: bool,
    }

    fn targets() -> &'static Mutex<HashMap<i32, Target>> {
        static TARGETS: OnceLock<Mutex<HashMap<i32, Target>>> = OnceLock::new();
        TARGETS.get_or_init(Default::default)
    }

    pub(super) struct Registration {
        pub pid: i32,
        pub secret: i32,
    }

    impl Drop for Registration {
        fn drop(&mut self) {
            targets()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.pid);
        }
    }

    fn random_i32() -> i32 {
        let bytes = uuid::Uuid::new_v4().into_bytes();
        i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
    }

    pub(super) fn register(identity: Identity) -> Registration {
        let mut map = targets().lock().unwrap_or_else(|e| e.into_inner());
        let pid = loop {
            let candidate = random_i32() & i32::MAX;
            if candidate != 0 && !map.contains_key(&candidate) {
                break candidate;
            }
        };
        let secret = random_i32();
        map.insert(
            pid,
            Target {
                secret,
                identity,
                session: None,
                request: None,
                in_statement: false,
                canceled: false,
            },
        );
        Registration { pid, secret }
    }

    pub(super) fn publish(pid: i32, session: &Session) {
        if let Some(target) = targets()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&pid)
        {
            target.session = Some(session.clone());
        }
    }

    fn with<T>(pid: i32, f: impl FnOnce(&mut Target) -> T) -> Option<T> {
        targets()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&pid)
            .map(f)
    }

    /// Marks a statement as being handled until the guard drops, so a cancel
    /// that lands while its session is still opening is not lost.
    pub(super) struct Statement(i32);

    impl Drop for Statement {
        fn drop(&mut self) {
            with(self.0, |target| {
                target.in_statement = false;
                target.canceled = false;
                target.request = None;
            });
        }
    }

    pub(super) fn begin_statement(pid: i32) -> Statement {
        with(pid, |target| {
            target.in_statement = true;
            target.canceled = false;
            target.request = None;
        });
        Statement(pid)
    }

    impl Statement {
        /// Records the request about to be submitted. False when the statement
        /// was already canceled, in which case it must not be submitted.
        pub(super) fn submit(&self, request: Uuid) -> bool {
            with(self.0, |target| {
                target.request = Some(request);
                !target.canceled
            })
            .unwrap_or(true)
        }
    }

    /// Matches a CancelRequest key. A match during a statement marks it
    /// canceled and returns the session and request to interrupt, if known.
    pub(super) fn find(pid: i32, secret: i32) -> Option<(Identity, Session, Option<Uuid>)> {
        let mut map = targets().lock().unwrap_or_else(|e| e.into_inner());
        let target = map.get_mut(&pid)?;
        // Constant-time comparison of the 32-bit secret.
        if (target.secret ^ secret) != 0 {
            return None;
        }
        if target.in_statement {
            target.canceled = true;
        }
        Some((
            target.identity.clone(),
            target.session.clone()?,
            target.request,
        ))
    }
}

tokio::task_local! {
    /// The BackendKeyData process ID of the connection a task serves.
    static CANCEL_KEY: i32;
}

enum Startup {
    Session(Vec<u8>),
    Cancel { pid: i32, secret: i32 },
}

pub(crate) enum QueryOutcome {
    /// Arrow IPC bytes from the worker.
    Rows(Vec<u8>),
    /// A classified platform failure: kind and message, already scrubbed.
    Refused { kind: String, message: String },
}

pub(crate) async fn serve<P: Platform>(platform: Arc<P>, listener: TcpListener) {
    let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        match listener.accept().await {
            Ok((socket, _)) => {
                // A permit per connection, held for its whole life. When the cap is
                // reached the socket is dropped at once rather than queued, so a flood
                // of idle connections cannot grow an unbounded pile of parked tasks.
                let Ok(permit) = connections.clone().try_acquire_owned() else {
                    tracing::warn!("pgwire connection limit reached; refusing a connection");
                    drop(socket);
                    continue;
                };
                let platform = platform.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    if let Err(error) = connection(platform, socket).await {
                        tracing::debug!(error = format!("{error:#}"), "pgwire connection ended");
                    }
                });
            }
            Err(error) => {
                tracing::warn!(%error, "pgwire accept failed");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

async fn connection<P: Platform>(platform: Arc<P>, socket: TcpStream) -> Result<()> {
    let mut stream = BufStream::new(socket);
    // Only the startup exchange is bounded, not the serving loop beyond it: a peer
    // that opens a socket and then says nothing used to park a connection slot until
    // the process stopped, but an authenticated session may legitimately sit idle
    // between statements.
    let startup = tokio::time::timeout(HANDSHAKE_TIMEOUT, read_startup(&mut stream))
        .await
        .context("pgwire startup timed out")??;
    let outcome = match startup {
        // A CancelRequest gets no response, as in PostgreSQL. A matching key
        // cancels through the ordinary session cancel path; SQL is never replayed.
        Startup::Cancel { pid, secret } => {
            if let Some((identity, session, request)) = cancel_keys::find(pid, secret) {
                platform.cancel(&identity, &session, request).await;
            }
            Ok(())
        }
        Startup::Session(rest) => established(platform, &mut stream, &rest).await,
    };
    graceful_shutdown(&mut stream).await;
    outcome
}

/// Send FIN after the already flushed outcome, then discard pending input. A
/// terminal auth check can run before a pipelined statement is consumed; simply
/// dropping a socket with unread receive data can send RST and erase the prior
/// statement's successfully delivered result. No discarded bytes are executed.
/// Session cleanup has already run, and a silent or flooding peer cannot retain
/// the connection beyond this short shutdown budget.
async fn graceful_shutdown(stream: &mut BufStream<TcpStream>) {
    let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, async {
        stream.shutdown().await?;
        let mut discarded = [0_u8; 4096];
        while stream.read(&mut discarded).await? != 0 {
            tokio::task::yield_now().await;
        }
        Ok::<(), std::io::Error>(())
    })
    .await;
}

/// Reads the startup phase, returning the startup packet body once a v3 client
/// speaks it, or `None` when the exchange ends without a session (an SSLRequest the
/// client does not follow up, or a CancelRequest).
async fn read_startup(stream: &mut BufStream<TcpStream>) -> Result<Startup> {
    // SSLRequests are answered 'N' (this listener is in-cluster plain TCP; transport
    // security is the exposure layer's concern), and a client may retry the startup
    // message afterwards.
    loop {
        let length = stream.read_i32().await.context("startup length")?;
        anyhow::ensure!((8..=10_000).contains(&length), "malformed startup length");
        let code = stream.read_i32().await.context("startup code")?;
        match code {
            SSL_REQUEST => {
                stream.write_all(b"N").await?;
                flush(stream).await?;
            }
            CANCEL_REQUEST => {
                anyhow::ensure!(length == 16, "malformed CancelRequest");
                let pid = stream.read_i32().await.context("cancel process id")?;
                let secret = stream.read_i32().await.context("cancel secret")?;
                return Ok(Startup::Cancel { pid, secret });
            }
            PROTOCOL_V3 => {
                let mut rest = vec![0; usize::try_from(length - 8)?];
                stream.read_exact(&mut rest).await?;
                return Ok(Startup::Session(rest));
            }
            _ => bail!("unsupported protocol {code}"),
        }
    }
}

async fn established<P: Platform>(
    platform: Arc<P>,
    stream: &mut BufStream<TcpStream>,
    startup: &[u8],
) -> Result<()> {
    let (user, mode) = match startup_mode(startup) {
        Ok(startup) => startup,
        Err(error) => {
            error_response(stream, error.code, error.message).await?;
            return Ok(());
        }
    };
    let mut request = match startup_settings(startup) {
        Ok(request) => request,
        Err(refusal) => {
            error_response(stream, refusal.code, &refusal.message).await?;
            return Ok(());
        }
    };
    if platform.draining() {
        error_response(stream, "57P01", "the gateway is shutting down").await?;
        return Ok(());
    }
    // The password is a platform credential: the bootstrap token or one issued
    // through /v1/credentials. The startup "user" is advisory — identity comes
    // from the credential, exactly as it does over HTTP.
    write_message(stream, b'R', &3_i32.to_be_bytes()).await?;
    flush(stream).await?;
    // Bounded like the startup read above: a peer that is asked for a password and
    // never sends one must not hold its connection slot open indefinitely.
    let (kind, body) = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        read_message_limited(stream, MAX_PASSWORD_MESSAGE_LENGTH),
    )
    .await
    .context("pgwire password read timed out")??;
    anyhow::ensure!(kind == b'p', "expected a password message");
    let token = match (|| {
        let mut fields = Fields(&body);
        let token = fields.string()?.to_owned();
        fields.finish()?;
        Ok::<_, ProtocolError>(token)
    })() {
        Ok(token) => token,
        Err(error) => {
            error_response(stream, error.code, error.message).await?;
            return Ok(());
        }
    };
    let identity = match platform.authenticate(token, mode).await {
        Ok(identity) => identity,
        Err(error) => {
            return refuse_access(stream, error).await;
        }
    };
    if !user.is_empty() && user != identity.principal {
        tracing::debug!(
            user,
            principal = identity.principal,
            "pgwire startup user differs from credential"
        );
    }
    write_message(stream, b'R', &0_i32.to_be_bytes()).await?;
    for (name, value) in [
        ("server_version", "15.0 (DuckFleet)"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO"),
        ("integer_datetimes", "on"),
    ] {
        let mut body = Vec::new();
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
        write_message(stream, b'S', &body).await?;
    }
    let registration = cancel_keys::register(identity.clone());
    let mut key_data = Vec::new();
    key_data.extend_from_slice(&registration.pid.to_be_bytes());
    key_data.extend_from_slice(&registration.secret.to_be_bytes());
    write_message(stream, b'K', &key_data).await?;
    ready(stream, Transaction::Idle).await?;

    // The session opens on the first statement, so a client that connects and
    // leaves costs nothing; from then on the connection and the session live and
    // die together, which is the pinning the transaction semantics need.
    let mut session: Option<Session> = None;
    // The unnamed prepared statement, for the parameterless extended protocol.
    let mut prepared: Option<String> = None;
    let outcome = CANCEL_KEY
        .scope(
            registration.pid,
            connection_loop(
                platform.as_ref(),
                stream,
                &identity,
                mode,
                &mut session,
                &mut prepared,
                &mut request,
            ),
        )
        .await;
    drop(registration);
    if let Some(open) = session {
        platform.close_session(open).await;
    }
    outcome
}

#[derive(Debug)]
struct ProtocolError {
    code: &'static str,
    message: &'static str,
}
impl ProtocolError {
    fn malformed() -> Self {
        Self {
            code: "08P01",
            message: "malformed protocol message",
        }
    }
    fn unsupported(message: &'static str) -> Self {
        Self {
            code: "0A000",
            message,
        }
    }
}
type ProtocolResult<T> = std::result::Result<T, ProtocolError>;

struct Fields<'a>(&'a [u8]);
impl<'a> Fields<'a> {
    fn take(&mut self, len: usize) -> ProtocolResult<&'a [u8]> {
        if len > self.0.len() {
            return Err(ProtocolError::malformed());
        }
        let (part, rest) = self.0.split_at(len);
        self.0 = rest;
        Ok(part)
    }
    fn string(&mut self) -> ProtocolResult<&'a str> {
        let end = self
            .0
            .iter()
            .position(|b| *b == 0)
            .ok_or_else(ProtocolError::malformed)?;
        let bytes = self.take(end + 1)?;
        std::str::from_utf8(&bytes[..end]).map_err(|_| ProtocolError::malformed())
    }
    fn i16(&mut self) -> ProtocolResult<i16> {
        Ok(i16::from_be_bytes(
            self.take(2)?
                .try_into()
                .map_err(|_| ProtocolError::malformed())?,
        ))
    }
    fn i32(&mut self) -> ProtocolResult<i32> {
        Ok(i32::from_be_bytes(
            self.take(4)?
                .try_into()
                .map_err(|_| ProtocolError::malformed())?,
        ))
    }
    fn count(&mut self) -> ProtocolResult<usize> {
        usize::try_from(self.i16()?).map_err(|_| ProtocolError::malformed())
    }
    fn finish(self) -> ProtocolResult<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(ProtocolError::malformed())
        }
    }
}

/// A startup refused for its `duckfleet.*` compute request, with its own words.
#[derive(Debug)]
struct ComputeRefusal {
    code: &'static str,
    message: String,
}

// PostgreSQL startup options use backslash to escape whitespace and backslashes.
fn startup_option_words(options: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut chars = options.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            if let Some(escaped) = chars.next() {
                word.push(escaped);
            }
        } else if ch.is_ascii_whitespace() {
            if !word.is_empty() {
                words.push(std::mem::take(&mut word));
            }
        } else {
            word.push(ch);
        }
    }
    if !word.is_empty() {
        words.push(word);
    }
    words
}

/// The connection's compute request (#204), from `duckfleet.*` startup parameters
/// and `-c duckfleet.*=…` / `--duckfleet.*=…` entries in `options`, the way libpq
/// passes a setting at connect time. Other options keep being ignored.
fn startup_settings(body: &[u8]) -> Result<SessionRequest, ComputeRefusal> {
    let mut fields = Fields(body);
    let mut request = SessionRequest::default();
    let mut settings: Vec<(String, String)> = Vec::new();
    while let Ok(key) = fields.string() {
        if key.is_empty() {
            break;
        }
        let Ok(value) = fields.string() else { break };
        if key == "application_name" {
            request.application_name = Some(value.to_owned());
        } else if key.starts_with("duckfleet.") {
            settings.push((key.to_owned(), value.to_owned()));
        } else if key == "options" {
            let options = startup_option_words(value);
            let mut words = options.iter().map(String::as_str);
            while let Some(word) = words.next() {
                let setting = if word == "-c" {
                    words.next().unwrap_or_default()
                } else if let Some(rest) = word.strip_prefix("-c") {
                    rest
                } else if let Some(rest) = word.strip_prefix("--") {
                    rest
                } else {
                    continue;
                };
                if let Some((name, value)) = setting.split_once('=')
                    && name.starts_with("duckfleet.")
                {
                    settings.push((name.to_owned(), value.to_owned()));
                }
            }
        }
    }
    for (name, value) in settings {
        apply_session_setting(&mut request, &name, Some(&value))?;
    }
    Ok(request)
}

/// One `duckfleet.*` setting applied to the request; `None` resets it. Checked with
/// the HTTP API's own validation, so a size is held to one rule however it arrives.
fn apply_session_setting(
    request: &mut SessionRequest,
    name: &str,
    value: Option<&str>,
) -> Result<(), ComputeRefusal> {
    let value = value.map(|v| {
        let v = v.trim();
        v.strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .map_or_else(|| v.to_owned(), |s| s.replace("''", "'"))
    });
    let mut next = request.clone();
    match name.to_ascii_lowercase().as_str() {
        "duckfleet.mode" => {
            next.compute.mode = match value.as_deref() {
                None => None,
                Some(v) => Some(
                    serde_json::from_value(serde_json::Value::String(v.to_ascii_lowercase()))
                        .map_err(|_| ComputeRefusal {
                            code: "22023",
                            message: format!(
                                "invalid value for duckfleet.mode: {v:?} (persistent or isolated)"
                            ),
                        })?,
                ),
            };
        }
        "duckfleet.pool" => next.compute.pool = value,
        "duckfleet.cpu" => {
            next.compute.cpu = match value.as_deref() {
                None => None,
                Some(v) => Some(v.parse::<u16>().map_err(|_| ComputeRefusal {
                    code: "22023",
                    message: format!("invalid value for duckfleet.cpu: {v:?} (a whole number)"),
                })?),
            };
        }
        "duckfleet.memory" => next.compute.memory = value,
        "duckfleet.disk" => next.compute.disk = value,
        "duckfleet.tags" => {
            next.tags = match value {
                None => Default::default(),
                Some(raw) => serde_json::from_str(&raw).map_err(|_| ComputeRefusal {
                    code: "22023",
                    message: "duckfleet.tags requires a JSON object with string values".into(),
                })?,
            };
        }
        other => {
            return Err(ComputeRefusal {
                code: "42704",
                message: format!(
                    "unrecognized configuration parameter \"{other}\" (duckfleet.mode, \
                     duckfleet.pool, duckfleet.cpu, duckfleet.memory, duckfleet.disk, duckfleet.tags)"
                ),
            });
        }
    }
    next.validate().map_err(|error| ComputeRefusal {
        code: "22023",
        message: format!("invalid session setting: {}", error.1),
    })?;
    *request = next;
    Ok(())
}

/// `SET [SESSION] duckfleet.<name> {=|TO} <value>` or `RESET duckfleet.<name>`, as
/// (name, value); `None` value is a reset. Anything else is not ours.
fn compute_statement(sql: &str) -> Option<(String, Option<String>)> {
    let sql = sql.trim().trim_end_matches(';').trim();
    let mut words = sql.splitn(2, char::is_whitespace);
    let verb = words.next()?.to_ascii_uppercase();
    let rest = words.next()?.trim();
    match verb.as_str() {
        "RESET" => {
            let name = rest.trim();
            name.to_ascii_lowercase()
                .starts_with("duckfleet.")
                .then(|| (name.to_owned(), None))
        }
        "SET" => {
            let rest = rest
                .strip_prefix("SESSION ")
                .or_else(|| rest.strip_prefix("session "))
                .unwrap_or(rest)
                .trim();
            let end = rest.find(|ch: char| ch.is_whitespace() || ch == '=')?;
            let name = &rest[..end];
            let tail = rest[end..].trim_start();
            let value = if let Some(value) = tail.strip_prefix('=') {
                value.trim_start()
            } else {
                let (to, value) = tail.split_once(char::is_whitespace)?;
                if !to.eq_ignore_ascii_case("to") {
                    return None;
                }
                value.trim_start()
            };
            name.to_ascii_lowercase()
                .starts_with("duckfleet.")
                .then(|| (name.to_owned(), Some(value.to_owned())))
        }
        _ => None,
    }
}

fn startup_mode(body: &[u8]) -> ProtocolResult<(String, ConnectionMode)> {
    let mut fields = Fields(body);
    let mut options = std::collections::BTreeMap::new();
    loop {
        let key = fields.string()?;
        if key.is_empty() {
            break;
        }
        let value = fields.string()?;
        if options
            .insert(key, value)
            .is_some_and(|prior| prior != value)
        {
            return Err(ProtocolError {
                code: "08P01",
                message: "conflicting startup parameters",
            });
        }
        if matches!(key, "pool" | "duckfleet_pool") {
            return Err(ProtocolError::unsupported(
                "select a pool with duckfleet.pool (options='-c duckfleet.pool=NAME'), not this \
                 parameter",
            ));
        }
    }
    fields.finish()?;
    let mode = if options.get("database") == Some(&"duckfleet_system") {
        ConnectionMode::System
    } else {
        // Existing arbitrary database aliases remain warehouse connections.
        ConnectionMode::Warehouse
    };
    Ok((options.get("user").copied().unwrap_or("").to_owned(), mode))
}

#[derive(Debug, PartialEq, Eq)]
enum Frontend<'a> {
    Query(&'a str),
    Parse(&'a str),
    Bind,
    Describe(u8),
    Execute,
    Close(u8),
    Sync,
    Flush,
    Terminate,
}
fn frontend(kind: u8, body: &[u8]) -> ProtocolResult<Frontend<'_>> {
    let mut f = Fields(body);
    let message = match kind {
        b'Q' => Frontend::Query(f.string()?),
        b'P' => {
            let name = f.string()?;
            let sql = f.string()?;
            let count = f.count()?;
            f.take(count.checked_mul(4).ok_or_else(ProtocolError::malformed)?)?;
            f.finish()?;
            if !name.is_empty() || count != 0 {
                return Err(ProtocolError::unsupported(
                    "only unnamed parameterless prepared statements are supported",
                ));
            }
            return Ok(Frontend::Parse(sql));
        }
        b'B' => {
            let portal = f.string()?;
            let statement = f.string()?;
            let formats = f.count()?;
            for _ in 0..formats {
                if !matches!(f.i16()?, 0 | 1) {
                    return Err(ProtocolError::malformed());
                }
            }
            let parameters = f.count()?;
            for _ in 0..parameters {
                let len = f.i32()?;
                if len < -1 {
                    return Err(ProtocolError::malformed());
                }
                if len >= 0 {
                    f.take(usize::try_from(len).map_err(|_| ProtocolError::malformed())?)?;
                }
            }
            let result_formats = f.count()?;
            let mut binary = false;
            for _ in 0..result_formats {
                match f.i16()? {
                    0 => {}
                    1 => binary = true,
                    _ => return Err(ProtocolError::malformed()),
                }
            }
            f.finish()?;
            if !portal.is_empty()
                || !statement.is_empty()
                || parameters != 0
                || formats != 0
                || result_formats > 1
                || binary
            {
                return Err(ProtocolError::unsupported(
                    "named portals, parameters, and non-text results are not supported",
                ));
            }
            return Ok(Frontend::Bind);
        }
        b'D' | b'C' => {
            let target = f.take(1)?[0];
            let name = f.string()?;
            if !matches!(target, b'S' | b'P') {
                return Err(ProtocolError::malformed());
            }
            f.finish()?;
            if !name.is_empty() {
                return Err(ProtocolError::unsupported(
                    "named statements and portals are not supported",
                ));
            }
            return Ok(if kind == b'D' {
                Frontend::Describe(target)
            } else {
                Frontend::Close(target)
            });
        }
        b'E' => {
            let portal = f.string()?;
            let max_rows = f.i32()?;
            f.finish()?;
            if max_rows < 0 {
                return Err(ProtocolError::malformed());
            }
            if !portal.is_empty() || max_rows != 0 {
                return Err(ProtocolError::unsupported(
                    "named or suspended portals are not supported",
                ));
            }
            return Ok(Frontend::Execute);
        }
        b'S' => Frontend::Sync,
        b'H' => Frontend::Flush,
        b'X' => Frontend::Terminate,
        _ => return Err(ProtocolError::unsupported("unsupported protocol message")),
    };
    f.finish()?;
    Ok(message)
}

async fn connection_loop<P: Platform>(
    platform: &P,
    stream: &mut BufStream<TcpStream>,
    identity: &Identity,
    mode: ConnectionMode,
    session: &mut Option<Session>,
    prepared: &mut Option<String>,
    request: &mut SessionRequest,
) -> Result<()> {
    let mut auth_checks = tokio::time::interval_at(
        tokio::time::Instant::now() + AUTH_CHECK_INTERVAL,
        AUTH_CHECK_INTERVAL,
    );
    auth_checks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut bound = false;
    let mut transaction = Transaction::Idle;
    loop {
        let Some((kind, body)) =
            read_authenticated(platform, stream, identity, mode, &mut auth_checks).await?
        else {
            return Ok(());
        };
        let message = match frontend(kind, &body) {
            Ok(message) => message,
            Err(error) => {
                bound = false;
                error_response(stream, error.code, error.message).await?;
                if kind == b'X' {
                    return Ok(());
                }
                if kind == b'Q' {
                    ready(stream, transaction).await?;
                } else {
                    sync_to_ready(
                        platform,
                        stream,
                        identity,
                        mode,
                        &mut auth_checks,
                        transaction,
                    )
                    .await?;
                }
                continue;
            }
        };
        match message {
            Frontend::Terminate => return Ok(()),
            Frontend::Query(sql) => {
                *prepared = None;
                bound = false;
                if sql.trim().is_empty() {
                    write_message(stream, b'I', &[]).await?;
                } else {
                    run_statement(
                        platform,
                        stream,
                        identity,
                        mode,
                        session,
                        request,
                        sql,
                        &mut transaction,
                    )
                    .await?;
                }
                ready(stream, transaction).await?;
            }
            Frontend::Parse(sql) => {
                *prepared = Some(sql.to_owned());
                bound = false;
                write_message(stream, b'1', &[]).await?;
            }
            Frontend::Bind => {
                if prepared.is_none() {
                    error_response(stream, "26000", "no statement has been parsed").await?;
                    sync_to_ready(
                        platform,
                        stream,
                        identity,
                        mode,
                        &mut auth_checks,
                        transaction,
                    )
                    .await?;
                } else {
                    bound = true;
                    write_message(stream, b'2', &[]).await?;
                }
            }
            Frontend::Describe(target) => {
                if (target == b'S' && prepared.is_none()) || (target == b'P' && !bound) {
                    error_response(stream, "26000", "no unnamed statement or portal exists")
                        .await?;
                    sync_to_ready(
                        platform,
                        stream,
                        identity,
                        mode,
                        &mut auth_checks,
                        transaction,
                    )
                    .await?;
                } else {
                    if target == b'S' {
                        write_message(stream, b't', &0_i16.to_be_bytes()).await?;
                    }
                    // The actual result description precedes Execute's data rows.
                    write_message(stream, b'n', &[]).await?;
                }
            }
            Frontend::Execute => {
                let ok = if !bound {
                    error_response(stream, "26000", "no unnamed portal has been bound").await?;
                    false
                } else if let Some(sql) = prepared.as_deref() {
                    if sql.trim().is_empty() {
                        write_message(stream, b'I', &[]).await?;
                        true
                    } else {
                        run_statement(
                            platform,
                            stream,
                            identity,
                            mode,
                            session,
                            request,
                            sql,
                            &mut transaction,
                        )
                        .await?
                    }
                } else {
                    false
                };
                bound = false;
                if !ok {
                    sync_to_ready(
                        platform,
                        stream,
                        identity,
                        mode,
                        &mut auth_checks,
                        transaction,
                    )
                    .await?;
                }
            }
            Frontend::Close(target) => {
                if target == b'S' {
                    *prepared = None;
                }
                bound = false;
                write_message(stream, b'3', &[]).await?;
            }
            Frontend::Sync => {
                if let Err(error) = platform.revalidate(identity, mode).await {
                    return refuse_access(stream, error).await;
                }
                ready(stream, transaction).await?;
            }
            Frontend::Flush => flush(stream).await?,
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_statement<P: Platform>(
    platform: &P,
    stream: &mut BufStream<TcpStream>,
    identity: &Identity,
    mode: ConnectionMode,
    session: &mut Option<Session>,
    request: &mut SessionRequest,
    sql: &str,
    transaction: &mut Transaction,
) -> Result<bool> {
    // `SET duckfleet.*` configures the compute the session opens on, so it is ours
    // and never reaches the engine. Accepted until the session exists (it opens on
    // the first statement); after that its compute is fixed and the change is
    // refused rather than silently ignored.
    if mode == ConnectionMode::Warehouse
        && let Some((name, value)) = compute_statement(sql)
    {
        if session.is_some() {
            error_response(
                stream,
                "55P02",
                &format!(
                    "{name} cannot be changed once this connection's session has opened; set it \
                     in the connection's options or before the first statement"
                ),
            )
            .await?;
            return Ok(false);
        }
        return match apply_session_setting(request, &name, value.as_deref()) {
            Ok(()) => {
                let tag: &[u8] = if value.is_some() {
                    b"SET\0"
                } else {
                    b"RESET\0"
                };
                write_message(stream, b'C', tag).await?;
                Ok(true)
            }
            Err(refusal) => {
                error_response(stream, refusal.code, &refusal.message).await?;
                Ok(false)
            }
        };
    }
    if mode == ConnectionMode::System {
        // The system service owns admission and fresh authentication/policy/read
        // in one deadline. A separate auth-lane preflight would double that budget.
        return run_system_statement(platform, stream, identity, sql).await;
    }
    let statement = CANCEL_KEY
        .try_with(|pid| *pid)
        .ok()
        .map(cancel_keys::begin_statement);
    // Validate at the statement boundary even if the next periodic check is not
    // due. In particular a successful handshake never authorizes a later lazy
    // session open after that same credential has been revoked.
    if let Err(error) = platform.revalidate(identity, mode).await {
        return refuse_access(stream, error).await;
    }
    if session.is_none() {
        match platform.open_session(identity, request).await {
            Ok(opened) => {
                if let Ok(pid) = CANCEL_KEY.try_with(|pid| *pid) {
                    cancel_keys::publish(pid, &opened);
                }
                *session = Some(opened);
            }
            Err(error) => {
                if matches!(error.0.kind, "unauthorized" | "forbidden") {
                    return refuse_access(stream, error).await;
                }
                error_response(
                    stream,
                    sqlstate(error.0.kind),
                    &format!("could not open a session: {} [{}]", error.1, error.0.kind),
                )
                .await?;
                return Ok(false);
            }
        }
    }
    // Opening may wait for capacity. The credential must still be valid when
    // execution is about to begin, and the outer connection owns cleanup if not.
    if let Err(error) = platform.revalidate(identity, mode).await {
        return refuse_access(stream, error).await;
    }
    let open = session.as_ref().expect("session was just opened");
    let request_id = Uuid::new_v4();
    // The caller must know the ID while this synchronous operation is waiting.
    // A notice describes submission, never successful durable acceptance.
    submitted_notice(stream, request_id).await?;
    // A CancelRequest that arrived while the session was opening (before there
    // was anything to interrupt) still cancels this statement.
    let outcome = if statement.as_ref().is_none_or(|s| s.submit(request_id)) {
        platform
            .query(identity, open, request_id, sql.to_owned())
            .await
    } else {
        QueryOutcome::Refused {
            kind: "canceled".into(),
            message: "canceling statement due to user request".into(),
        }
    };
    drop(statement);
    match outcome {
        QueryOutcome::Rows(arrow) => {
            *transaction = transaction.after_success(&transaction_effects(sql));
            tokio::time::timeout(WRITE_TIMEOUT, write_arrow(stream, sql, &arrow))
                .await
                .context("pgwire result write timed out")?
        }
        QueryOutcome::Refused { kind, message } => {
            *transaction = transaction.after_failure(&transaction_effects(sql), &kind);
            let message =
                format!("{message}; request_id={request_id}; status=/v1/requests/{request_id}");
            if matches!(kind.as_str(), "unauthorized" | "forbidden") {
                // A final gateway-side check may catch a revocation that raced
                // this statement boundary. Close the session on this path too.
                tokio::time::timeout(
                    WRITE_TIMEOUT,
                    error_response(stream, sqlstate(&kind), &format!("{message} [{kind}]")),
                )
                .await
                .context("pgwire refusal write timed out")??;
                bail!("pgwire statement access refused [{kind}]");
            }
            let code = if kind == "sql_error" && message.contains("Current transaction is aborted")
            {
                "25P02"
            } else {
                sqlstate(&kind)
            };
            error_response(stream, code, &format!("{message} [{kind}]")).await?;
            Ok(false)
        }
    }
}

async fn run_system_statement<P: Platform>(
    platform: &P,
    stream: &mut BufStream<TcpStream>,
    identity: &Identity,
    sql: &str,
) -> Result<bool> {
    match platform
        .query_system(identity, system_query::Request::sql(sql.to_owned()))
        .await
    {
        Ok(result) => {
            // The result owns its output permit until all bytes have been flushed,
            // including the slow-peer path. No worker route or request notice exists.
            let sent = tokio::time::timeout(WRITE_TIMEOUT, async {
                let sent = write_arrow(stream, "SELECT", result.arrow()).await?;
                flush(stream).await?;
                Ok::<_, anyhow::Error>(sent)
            })
            .await
            .context("pgwire system result write timed out")??;
            drop(result);
            Ok(sent)
        }
        Err(error) => {
            if matches!(
                error.0.kind,
                "unauthorized" | "unavailable" | "system_query_unavailable"
            ) {
                return refuse_access(stream, error).await;
            }
            if error.0.kind == "forbidden"
                && let Err(access) = platform.revalidate(identity, ConnectionMode::System).await
            {
                return refuse_access(stream, access).await;
            }
            error_response(
                stream,
                sqlstate(error.0.kind),
                &format!("{} [{}]", error.1, error.0.kind),
            )
            .await?;
            Ok(false)
        }
    }
}

/// Classified platform kinds, spelled as SQLSTATEs a driver can act on.
fn sqlstate(kind: &str) -> &'static str {
    match kind {
        "sql_error" => "42601",
        "out_of_memory" => "53200",
        "out_of_temp_disk" => "53100",
        "system_query_unsupported" => "0A000",
        "system_query_too_wide" | "invalid_request" => "22023",
        "system_query_timeout" => "57014",
        "system_query_unavailable" => "57P01",
        "timeout" | "queue_timeout" | "canceled" | "budget_exceeded" => "57014",
        "unauthorized" => "28P01",
        "forbidden" => "42501",
        "unknown_session" | "session_lost" | "queue_drained" | "draining" | "starting"
        | "unavailable" => "57P01",
        "capacity" | "queue_capacity" | "session_busy" | "budget_exhausted" | "budget_job_cost" => {
            "53300"
        }
        "transaction_conflict" => "40001",
        // Isolated compute this deployment cannot provide (#204): no pod grant, or a
        // size no node or quota can hold. Neither ran anything.
        "compute_unavailable" => "0A000",
        "not_placeable" => "53000",
        _ => "XX000",
    }
}

/// Types with a text rendering on this wire; `text_value` handles exactly these.
fn renderable(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Decimal128(..)
            | DataType::Date32
            | DataType::Timestamp(..)
    )
}

/// Writes a result, or refuses it before any row with a classified error when
/// a column has no wire rendering, so the connection and session stay usable.
/// Returns whether the result was sent.
async fn write_arrow(stream: &mut BufStream<TcpStream>, sql: &str, arrow: &[u8]) -> Result<bool> {
    let reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(arrow), None)
        .context("arrow stream")?;
    let schema = reader.schema();
    if let Some(field) = schema.fields().iter().find(|f| !renderable(f.data_type())) {
        error_response(
            stream,
            "0A000",
            &format!(
                "column {:?} has type {} with no pgwire text rendering; cast it to VARCHAR in SQL (for example {}::VARCHAR), or use the HTTP/Arrow API, which returns it natively [unsupported_type]",
                field.name(),
                field.data_type(),
                field.name()
            ),
        )
        .await?;
        return Ok(false);
    }
    let mut description = Vec::new();
    description.extend_from_slice(&i16::try_from(schema.fields().len())?.to_be_bytes());
    for field in schema.fields() {
        description.extend_from_slice(field.name().as_bytes());
        description.push(0);
        description.extend_from_slice(&0_i32.to_be_bytes()); // table oid
        description.extend_from_slice(&0_i16.to_be_bytes()); // column number
        description.extend_from_slice(&type_oid(field.data_type()).to_be_bytes());
        description.extend_from_slice(&(-1_i16).to_be_bytes()); // typlen
        description.extend_from_slice(&(-1_i32).to_be_bytes()); // typmod
        description.extend_from_slice(&0_i16.to_be_bytes()); // text format
    }
    write_message(stream, b'T', &description).await?;
    let mut rows: i64 = 0;
    for batch in reader {
        let batch = batch.context("arrow batch")?;
        rows += write_batch(stream, &batch).await?;
    }
    let verb = sql
        .split_whitespace()
        .next()
        .unwrap_or("SELECT")
        .to_ascii_uppercase();
    let tag = match verb.as_str() {
        "INSERT" => format!("INSERT 0 {rows}"),
        "SELECT" | "WITH" | "SHOW" | "FROM" => format!("SELECT {rows}"),
        other => other.to_owned(),
    };
    let mut complete = tag.into_bytes();
    complete.push(0);
    write_message(stream, b'C', &complete).await?;
    Ok(true)
}

async fn write_batch(stream: &mut BufStream<TcpStream>, batch: &RecordBatch) -> Result<i64> {
    for row in 0..batch.num_rows() {
        let mut body = Vec::new();
        body.extend_from_slice(&i16::try_from(batch.num_columns())?.to_be_bytes());
        for column in batch.columns() {
            match text_value(column.as_ref(), row)? {
                None => body.extend_from_slice(&(-1_i32).to_be_bytes()),
                Some(text) => {
                    body.extend_from_slice(&i32::try_from(text.len())?.to_be_bytes());
                    body.extend_from_slice(text.as_bytes());
                }
            }
        }
        write_message(stream, b'D', &body).await?;
    }
    Ok(i64::try_from(batch.num_rows()).unwrap_or(0))
}

/// The pg type a result column claims. Everything renders as text on the wire;
/// the OID is what lets a driver parse that text into the right native type.
fn type_oid(data_type: &DataType) -> i32 {
    match data_type {
        DataType::Boolean => 16,
        DataType::Int8 | DataType::Int16 => 21,
        DataType::Int32 | DataType::UInt8 | DataType::UInt16 => 23,
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => 20,
        DataType::Float32 => 700,
        DataType::Float64 => 701,
        DataType::Decimal128(..) => 1700,
        DataType::Date32 => 1082,
        DataType::Timestamp(_, Some(_)) => 1184,
        DataType::Timestamp(_, None) => 1114,
        _ => 25,
    }
}

fn text_value(array: &dyn Array, row: usize) -> Result<Option<String>> {
    if array.is_null(row) || array.data_type() == &DataType::Null {
        return Ok(None);
    }
    let rendered = match array.data_type() {
        DataType::Boolean => if array.as_boolean().value(row) {
            "t"
        } else {
            "f"
        }
        .to_owned(),
        DataType::Int8 => array
            .as_primitive::<types::Int8Type>()
            .value(row)
            .to_string(),
        DataType::Int16 => array
            .as_primitive::<types::Int16Type>()
            .value(row)
            .to_string(),
        DataType::Int32 => array
            .as_primitive::<types::Int32Type>()
            .value(row)
            .to_string(),
        DataType::Int64 => array
            .as_primitive::<types::Int64Type>()
            .value(row)
            .to_string(),
        DataType::UInt8 => array
            .as_primitive::<types::UInt8Type>()
            .value(row)
            .to_string(),
        DataType::UInt16 => array
            .as_primitive::<types::UInt16Type>()
            .value(row)
            .to_string(),
        DataType::UInt32 => array
            .as_primitive::<types::UInt32Type>()
            .value(row)
            .to_string(),
        DataType::UInt64 => array
            .as_primitive::<types::UInt64Type>()
            .value(row)
            .to_string(),
        DataType::Float32 => array
            .as_primitive::<types::Float32Type>()
            .value(row)
            .to_string(),
        DataType::Float64 => array
            .as_primitive::<types::Float64Type>()
            .value(row)
            .to_string(),
        DataType::Utf8 => array.as_string::<i32>().value(row).to_owned(),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row).to_owned(),
        DataType::Decimal128(_, scale) => format_decimal(
            array.as_primitive::<types::Decimal128Type>().value(row),
            *scale,
        ),
        DataType::Date32 => format_date(array.as_primitive::<types::Date32Type>().value(row)),
        DataType::Timestamp(unit, timezone) => {
            let raw = match unit {
                TimeUnit::Second => array
                    .as_primitive::<types::TimestampSecondType>()
                    .value(row)
                    .checked_mul(1_000_000)
                    .context("timestamp is out of range")?,
                TimeUnit::Millisecond => array
                    .as_primitive::<types::TimestampMillisecondType>()
                    .value(row)
                    .checked_mul(1_000)
                    .context("timestamp is out of range")?,
                TimeUnit::Microsecond => array
                    .as_primitive::<types::TimestampMicrosecondType>()
                    .value(row),
                TimeUnit::Nanosecond => array
                    .as_primitive::<types::TimestampNanosecondType>()
                    .value(row)
                    .div_euclid(1_000),
            };
            let mut rendered = format_timestamp(raw);
            if timezone.is_some() {
                rendered.push_str("+00:00");
            }
            rendered
        }
        other => bail!("result type {other:?} has no wire rendering; cast to VARCHAR in SQL"),
    };
    Ok(Some(rendered))
}

fn format_decimal(raw: i128, scale: i8) -> String {
    if scale == 0 {
        return raw.to_string();
    }
    if scale < 0 {
        return format!("{raw}{}", "0".repeat(usize::from(scale.unsigned_abs())));
    }
    let sign = if raw < 0 { "-" } else { "" };
    let magnitude = raw.unsigned_abs().to_string();
    let scale = scale as usize;
    if magnitude.len() <= scale {
        format!("{sign}0.{}{magnitude}", "0".repeat(scale - magnitude.len()))
    } else {
        let (integer, fraction) = magnitude.split_at(magnitude.len() - scale);
        format!("{sign}{integer}.{fraction}")
    }
}

/// Civil date from days since the epoch — Howard Hinnant's algorithm, so dates
/// render without pulling a calendar crate into the tree.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_point = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_point + 2) / 5 + 1;
    let month = if month_point < 10 {
        month_point + 3
    } else {
        month_point - 9
    };
    (if month <= 2 { year + 1 } else { year }, month, day)
}

fn format_date(days: i32) -> String {
    let (year, month, day) = civil_from_days(i64::from(days));
    format!("{year:04}-{month:02}-{day:02}")
}

fn format_timestamp(micros: i64) -> String {
    const DAY: i64 = 86_400_000_000;
    let (year, month, day) = civil_from_days(micros.div_euclid(DAY));
    let in_day = micros.rem_euclid(DAY);
    let seconds = in_day / 1_000_000;
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{:06}",
        seconds / 3600,
        seconds % 3600 / 60,
        seconds % 60,
        in_day % 1_000_000
    )
}

/// Transaction state reported in ReadyForQuery. Drivers such as psycopg rely
/// on it: a client told `I` inside a transaction treats `commit()` as a no-op.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Transaction {
    Idle,
    Open,
    Failed,
}

impl Transaction {
    fn byte(self) -> u8 {
        match self {
            Transaction::Idle => b'I',
            Transaction::Open => b'T',
            Transaction::Failed => b'E',
        }
    }

    fn after_success(self, effects: &[Effect]) -> Self {
        effects.iter().fold(self, |state, effect| match effect {
            Effect::Begin => Transaction::Open,
            Effect::End => Transaction::Idle,
            Effect::Other => state,
        })
    }

    /// A lost commit race discards the transaction. Any other failure inside
    /// an explicit transaction, or in a batch that opened one, aborts it until
    /// ROLLBACK or COMMIT; outside a transaction nothing stays open.
    fn after_failure(self, effects: &[Effect], kind: &str) -> Self {
        if matches!(
            kind,
            "transaction_conflict" | "unknown_session" | "session_lost"
        ) {
            Transaction::Idle
        } else if self != Transaction::Idle || effects.contains(&Effect::Begin) {
            Transaction::Failed
        } else {
            Transaction::Idle
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Effect {
    Begin,
    End,
    Other,
}

/// The transaction-control effect of each top-level statement, ignoring
/// comments and literals.
fn transaction_effects(sql: &str) -> Vec<Effect> {
    let mut effects = Vec::new();
    let mut statement = String::new();
    let mut chars = sql.chars().peekable();
    let flush = |statement: &mut String, effects: &mut Vec<Effect>| {
        let words: Vec<String> = statement
            .split_whitespace()
            .take(2)
            .map(|w| {
                w.trim_matches(|c: char| !c.is_ascii_alphabetic())
                    .to_ascii_lowercase()
            })
            .collect();
        if let Some(first) = words.first().filter(|w| !w.is_empty()) {
            effects.push(match (first.as_str(), words.get(1).map(String::as_str)) {
                ("begin", _) | ("start", Some("transaction")) => Effect::Begin,
                ("commit" | "end" | "rollback" | "abort", _) => Effect::End,
                _ => Effect::Other,
            });
        }
        statement.clear();
    };
    while let Some(c) = chars.next() {
        match c {
            '\'' | '"' => {
                statement.push(' ');
                for inner in chars.by_ref() {
                    if inner == c {
                        break;
                    }
                }
            }
            '-' if chars.peek() == Some(&'-') => {
                for inner in chars.by_ref() {
                    if inner == '\n' {
                        break;
                    }
                }
                statement.push(' ');
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut previous = ' ';
                for inner in chars.by_ref() {
                    if previous == '*' && inner == '/' {
                        break;
                    }
                    previous = inner;
                }
                statement.push(' ');
            }
            ';' => flush(&mut statement, &mut effects),
            other => statement.push(other),
        }
    }
    flush(&mut statement, &mut effects);
    effects
}

async fn ready(stream: &mut BufStream<TcpStream>, transaction: Transaction) -> Result<()> {
    write_message(stream, b'Z', &[transaction.byte()]).await?;
    flush(stream).await?;
    Ok(())
}

/// After an extended-protocol refusal, discard until Sync so the client's
/// pipeline and ours agree where the conversation stands.
async fn sync_to_ready<P: Platform>(
    platform: &P,
    stream: &mut BufStream<TcpStream>,
    identity: &Identity,
    mode: ConnectionMode,
    auth_checks: &mut tokio::time::Interval,
    transaction: Transaction,
) -> Result<()> {
    loop {
        let Some((kind, body)) =
            read_authenticated(platform, stream, identity, mode, auth_checks).await?
        else {
            bail!("disconnected during error recovery");
        };
        if kind == b'S' {
            if !body.is_empty() {
                error_response(stream, "08P01", "malformed Sync message").await?;
                bail!("malformed Sync message");
            }
            if let Err(error) = platform.revalidate(identity, mode).await {
                return refuse_access(stream, error).await;
            }
            return ready(stream, transaction).await;
        }
        if kind == b'X' {
            bail!("terminated during error recovery");
        }
    }
}

/// Keep the same read future pinned while validation ticks run. `read_message`
/// consumes a header and then a body using `read_exact`, so dropping it after a
/// successful check would lose already consumed bytes and corrupt the protocol.
async fn read_authenticated<P: Platform>(
    platform: &P,
    stream: &mut BufStream<TcpStream>,
    identity: &Identity,
    mode: ConnectionMode,
    checks: &mut tokio::time::Interval,
) -> Result<Option<(u8, Vec<u8>)>> {
    let denied = {
        let limit = if mode == ConnectionMode::System {
            65_552
        } else {
            10_000_000
        };
        let message = read_message_limited(stream, limit);
        tokio::pin!(message);
        loop {
            tokio::select! {
                biased;
                _ = checks.tick() => {
                    if let Err(error) = platform.revalidate(identity, mode).await {
                        break error;
                    }
                }
                message = &mut message => return Ok(message.ok()),
            }
        }
    };
    // Only a terminal refusal drops a partial read. The connection is then
    // closed, so it can never interpret the remaining body as another header.
    refuse_access(stream, denied).await?;
    Ok(None)
}

/// Report authentication refusal or backend failure with its actual SQLSTATE,
/// then unwind through the session-close path. A peer not reading its socket
/// cannot indefinitely delay that cleanup.
async fn refuse_access<T>(stream: &mut BufStream<TcpStream>, error: ApiError) -> Result<T> {
    tokio::time::timeout(
        WRITE_TIMEOUT,
        error_response(
            stream,
            sqlstate(error.0.kind),
            &format!("{} [{}]", error.1, error.0.kind),
        ),
    )
    .await
    .context("pgwire refusal write timed out")??;
    bail!("pgwire access refused [{}]", error.0.kind)
}

async fn submitted_notice(stream: &mut BufStream<TcpStream>, request_id: Uuid) -> Result<()> {
    let message = format!(
        "query submitted: request_id={request_id}; status=/v1/requests/{request_id}; acceptance pending"
    );
    let mut body = Vec::new();
    for (field, value) in [(b'S', "NOTICE"), (b'C', "00000"), (b'M', message.as_str())] {
        body.push(field);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
    }
    body.push(0);
    write_message(stream, b'N', &body).await?;
    flush(stream).await
}

async fn error_response(
    stream: &mut BufStream<TcpStream>,
    code: &str,
    message: &str,
) -> Result<()> {
    let mut body = Vec::new();
    for (field, value) in [(b'S', "ERROR"), (b'C', code), (b'M', message)] {
        body.push(field);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
    }
    body.push(0);
    write_message(stream, b'E', &body).await?;
    flush(stream).await?;
    Ok(())
}

async fn write_message(stream: &mut BufStream<TcpStream>, kind: u8, body: &[u8]) -> Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, async {
        stream.write_u8(kind).await?;
        stream
            .write_i32(i32::try_from(body.len() + 4).context("message length")?)
            .await?;
        stream.write_all(body).await?;
        Ok(())
    })
    .await
    .context("pgwire message write timed out")?
}

async fn flush(stream: &mut BufStream<TcpStream>) -> Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, stream.flush())
        .await
        .context("pgwire flush timed out")??;
    Ok(())
}

#[cfg(test)]
async fn read_message(stream: &mut BufStream<TcpStream>) -> Result<(u8, Vec<u8>)> {
    read_message_limited(stream, 10_000_000).await
}
async fn read_message_limited(
    stream: &mut BufStream<TcpStream>,
    max_length: i32,
) -> Result<(u8, Vec<u8>)> {
    let kind = stream.read_u8().await?;
    let length = stream.read_i32().await?;
    anyhow::ensure!(
        (4..=max_length).contains(&length),
        "malformed message length"
    );
    let mut body = vec![0; usize::try_from(length - 4)?];
    stream.read_exact(&mut body).await?;
    Ok((kind, body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Mutex,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    };
    use tokio::sync::Notify;

    #[derive(Default)]
    struct TestPlatform {
        // 0 valid, 1 rejected credential, 2 unavailable identity backend.
        access: AtomicU8,
        expected_token: Option<String>,
        checks: AtomicUsize,
        opened: AtomicUsize,
        closed: AtomicUsize,
        canceled: AtomicUsize,
        statements: Mutex<Vec<String>>,
        request_ids: Mutex<Vec<Uuid>>,
        computes: Mutex<Vec<SessionRequest>>,
        hold_open: bool,
        hold_query: bool,
        system_queries: AtomicUsize,
        modes: Mutex<Vec<ConnectionMode>>,
        system_denied: AtomicU8,
        metadata_only: bool,
        system_arrow: Option<Vec<u8>>,
        output_slots: Option<Arc<Semaphore>>,
        entered: Notify,
        resume: Notify,
    }

    impl Platform for TestPlatform {
        async fn authenticate(
            &self,
            token: String,
            mode: ConnectionMode,
        ) -> std::result::Result<Identity, ApiError> {
            self.modes.lock().unwrap().push(mode);
            if self.metadata_only && mode != ConnectionMode::System {
                return Err(ApiError::new(
                    crate::failure::FORBIDDEN,
                    "no execution grant",
                ));
            }
            assert_eq!(
                token,
                self.expected_token.as_deref().unwrap_or("test-token")
            );
            Ok(Identity {
                kind: crate::credentials::ActorKind::Named,
                principal: "test-user".into(),
                credential_id: Some("test-credential".into()),
                expires_at: None,
            })
        }

        async fn revalidate(
            &self,
            identity: &Identity,
            mode: ConnectionMode,
        ) -> std::result::Result<(), ApiError> {
            self.modes.lock().unwrap().push(mode);
            if self.metadata_only && mode != ConnectionMode::System {
                return Err(ApiError::new(
                    crate::failure::FORBIDDEN,
                    "no execution grant",
                ));
            }
            assert_eq!(identity.credential_id.as_deref(), Some("test-credential"));
            self.checks.fetch_add(1, Ordering::SeqCst);
            match self.access.load(Ordering::SeqCst) {
                0 => Ok(()),
                1 => Err(ApiError::new(
                    crate::failure::UNAUTHORIZED,
                    "credential revoked",
                )),
                3 => Err(ApiError::new(
                    crate::failure::FORBIDDEN,
                    "metadata access was removed",
                )),
                _ => Err(ApiError::new(
                    crate::failure::UNAVAILABLE,
                    "identity backend unavailable",
                )),
            }
        }

        async fn open_session(
            &self,
            identity: &Identity,
            request: &SessionRequest,
        ) -> std::result::Result<Session, ApiError> {
            self.computes.lock().unwrap().push(request.clone());
            assert_eq!(identity.principal, "test-user");
            self.opened.fetch_add(1, Ordering::SeqCst);
            if self.hold_open {
                self.entered.notify_one();
                self.resume.notified().await;
            }
            Ok(Session {
                application_name: None,
                endpoint: "worker".into(),
                session_id: "session".into(),
            })
        }

        async fn query(
            &self,
            _identity: &Identity,
            _session: &Session,
            request_id: Uuid,
            sql: String,
        ) -> QueryOutcome {
            self.request_ids.lock().unwrap().push(request_id);
            self.statements.lock().unwrap().push(sql);
            if self.hold_query {
                self.entered.notify_one();
                self.resume.notified().await;
            }
            let mut bytes = Vec::new();
            {
                let mut writer = arrow_ipc::writer::StreamWriter::try_new(
                    &mut bytes,
                    &arrow_schema::Schema::empty(),
                )
                .unwrap();
                writer.finish().unwrap();
            }
            QueryOutcome::Rows(bytes)
        }

        async fn query_system(
            &self,
            identity: &Identity,
            _request: system_query::Request,
        ) -> std::result::Result<system_query::SystemResult, ApiError> {
            self.revalidate(identity, ConnectionMode::System).await?;
            self.system_queries.fetch_add(1, Ordering::SeqCst);
            if self.system_denied.load(Ordering::SeqCst) != 0 {
                return Err(ApiError::new(
                    crate::failure::FORBIDDEN,
                    "relation not permitted",
                ));
            }
            let permit = self
                .output_slots
                .as_ref()
                .map(|slots| slots.clone().try_acquire_owned().unwrap());
            let arrow = self.system_arrow.clone().unwrap_or_else(empty_arrow);
            self.entered.notify_one();
            Ok(system_query::SystemResult::from_arrow_for_test(
                arrow, permit,
            ))
        }

        async fn close_session(&self, _session: Session) {
            self.closed.fetch_add(1, Ordering::SeqCst);
        }

        async fn cancel(&self, _identity: &Identity, _session: &Session, _request: Option<Uuid>) {
            self.canceled.fetch_add(1, Ordering::SeqCst);
        }

        fn draining(&self) -> bool {
            false
        }
    }

    async fn test_connection(
        platform: Arc<TestPlatform>,
    ) -> (BufStream<TcpStream>, tokio::task::JoinHandle<Result<()>>) {
        test_connection_mode(platform, "lake").await
    }

    async fn test_connection_mode(
        platform: Arc<TestPlatform>,
        database: &str,
    ) -> (BufStream<TcpStream>, tokio::task::JoinHandle<Result<()>>) {
        let (mut client, task) = password_challenge(platform, database).await;
        write_message(&mut client, b'p', b"test-token\0")
            .await
            .unwrap();
        flush(&mut client).await.unwrap();
        successful_response(&mut client).await;
        (client, task)
    }

    async fn password_challenge(
        platform: Arc<TestPlatform>,
        database: &str,
    ) -> (BufStream<TcpStream>, tokio::task::JoinHandle<Result<()>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let task = tokio::spawn(connection(platform, server));
        let mut client = BufStream::new(client);
        let startup = format!("user\0test-user\0database\0{database}\0\0");
        client
            .write_i32(i32::try_from(startup.len() + 8).unwrap())
            .await
            .unwrap();
        client.write_i32(PROTOCOL_V3).await.unwrap();
        client.write_all(startup.as_bytes()).await.unwrap();
        flush(&mut client).await.unwrap();
        let (kind, body) = response(&mut client).await;
        assert_eq!((kind, body), (b'R', 3_i32.to_be_bytes().to_vec()));
        (client, task)
    }

    #[tokio::test]
    async fn oversized_password_header_is_refused_without_reading_body_or_authenticating() {
        for database in ["lake", "duckfleet_system"] {
            for length in [MAX_PASSWORD_MESSAGE_LENGTH + 1, 10_000_000] {
                let platform = Arc::new(TestPlatform::default());
                let (mut client, task) = password_challenge(platform.clone(), database).await;
                client.write_u8(b'p').await.unwrap();
                client.write_i32(length).await.unwrap();
                flush(&mut client).await.unwrap();
                // Send no body and leave the client write side open. A body read
                // would block for the ten-second handshake timeout instead of FIN.
                let mut byte = [0_u8; 1];
                let received = tokio::time::timeout(Duration::from_secs(2), client.read(&mut byte))
                    .await
                    .expect("oversized password must be rejected from its length header")
                    .unwrap();
                assert_eq!(received, 0);
                client.shutdown().await.unwrap();
                let error = tokio::time::timeout(Duration::from_secs(2), task)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap_err();
                assert!(error.to_string().contains("malformed message length"));
                // authenticate records mode before inspecting or accepting a token.
                assert!(platform.modes.lock().unwrap().is_empty());
                assert_eq!(platform.opened.load(Ordering::SeqCst), 0);
            }
        }
    }

    #[tokio::test]
    async fn password_limit_accepts_bootstrap_issued_and_maximum_length_tokens() {
        for token in [
            "duckfleet-local-development-token".to_owned(),
            format!("dfk_{}", "a".repeat(64)),
            "b".repeat(8192),
        ] {
            let platform = Arc::new(TestPlatform {
                expected_token: Some(token.clone()),
                ..Default::default()
            });
            let (mut client, task) = password_challenge(platform.clone(), "lake").await;
            let mut body = token.into_bytes();
            body.push(0);
            write_message(&mut client, b'p', &body).await.unwrap();
            flush(&mut client).await.unwrap();
            successful_response(&mut client).await;
            assert_eq!(
                *platform.modes.lock().unwrap(),
                vec![ConnectionMode::Warehouse]
            );
            write_message(&mut client, b'X', &[]).await.unwrap();
            flush(&mut client).await.unwrap();
            client.shutdown().await.unwrap();
            finished(task).await;
        }
    }

    #[tokio::test]
    async fn explicit_startup_pool_selection_is_refused_before_backend_open() {
        for key in ["pool", "duckfleet_pool"] {
            let platform = Arc::new(TestPlatform::default());
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let client = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (server, _) = listener.accept().await.unwrap();
            let task = tokio::spawn(connection(platform.clone(), server));
            let mut client = BufStream::new(client);
            let startup = format!("user\0test-user\0{key}\0interactive\0\0");
            client
                .write_i32(i32::try_from(startup.len() + 8).unwrap())
                .await
                .unwrap();
            client.write_i32(PROTOCOL_V3).await.unwrap();
            client.write_all(startup.as_bytes()).await.unwrap();
            flush(&mut client).await.unwrap();
            refusal(&mut client, "0A000").await;
            client.shutdown().await.unwrap();
            finished(task).await;
            assert_eq!(platform.opened.load(Ordering::SeqCst), 0);
            assert!(platform.statements.lock().unwrap().is_empty());
        }
    }

    async fn response(client: &mut BufStream<TcpStream>) -> (u8, Vec<u8>) {
        tokio::time::timeout(Duration::from_secs(8), read_message(client))
            .await
            .unwrap()
            .unwrap()
    }

    async fn successful_response(client: &mut BufStream<TcpStream>) {
        loop {
            let (kind, body) = response(client).await;
            assert_ne!(
                kind,
                b'E',
                "unexpected error: {}",
                String::from_utf8_lossy(&body)
            );
            if kind == b'Z' {
                return;
            }
        }
    }

    async fn statement(client: &mut BufStream<TcpStream>, sql: &str) {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        write_message(client, b'Q', &body).await.unwrap();
        flush(client).await.unwrap();
    }

    async fn refusal(client: &mut BufStream<TcpStream>, code: &str) {
        let (kind, body) = response(client).await;
        assert_eq!(kind, b'E');
        assert!(
            body.split(|b| *b == 0)
                .any(|field| field == format!("C{code}").as_bytes()),
            "unexpected SQLSTATE: {}",
            String::from_utf8_lossy(&body)
        );
    }

    async fn finished(task: tokio::task::JoinHandle<Result<()>>) {
        // A terminal access refusal is an intentional connection error. Joining
        // proves cleanup completed before asserting its counter.
        let _ = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn query_notice_exposes_same_request_id_before_backend_finishes() {
        let platform = Arc::new(TestPlatform {
            hold_query: true,
            ..Default::default()
        });
        let (mut client, task) = test_connection(platform.clone()).await;
        statement(&mut client, "select 1").await;
        let (kind, body) = response(&mut client).await;
        assert_eq!(kind, b'N');
        tokio::time::timeout(Duration::from_secs(2), platform.entered.notified())
            .await
            .unwrap();
        let id = platform.request_ids.lock().unwrap()[0];
        let notice = String::from_utf8(body).unwrap();
        assert!(notice.contains(&format!("request_id={id}")));
        assert!(notice.contains(&format!("status=/v1/requests/{id}")));
        assert!(notice.contains("acceptance pending"));
        assert!(!task.is_finished());
        platform.resume.notify_one();
        successful_response(&mut client).await;
        write_message(&mut client, b'X', &[]).await.unwrap();
        flush(&mut client).await.unwrap();
        finished(task).await;
    }

    #[test]
    fn startup_options_carry_the_compute_request() {
        let packet = |pairs: &[(&str, &str)]| {
            let mut out = Vec::new();
            for (k, v) in pairs {
                out.extend_from_slice(k.as_bytes());
                out.push(0);
                out.extend_from_slice(v.as_bytes());
                out.push(0);
            }
            out.push(0);
            out
        };
        let named = startup_settings(&packet(&[("application_name", "reporting psql")])).unwrap();
        assert_eq!(named.application_name.as_deref(), Some("reporting psql"));
        let request = startup_settings(&packet(&[
            ("user", "u"),
            (
                "options",
                "-c duckfleet.cpu=2 -csearch_path=x --duckfleet.memory=4Gi",
            ),
        ]))
        .unwrap();
        assert_eq!(request.compute.cpu, Some(2));
        assert_eq!(request.compute.memory.as_deref(), Some("4Gi"));
        assert_eq!(
            request.compute.pool, None,
            "other options are ignored, as before"
        );
        // asyncpg's server_settings arrive as top-level startup parameters.
        let request = startup_settings(&packet(&[("duckfleet.mode", "isolated")])).unwrap();
        assert_eq!(request.compute.mode, Some(crate::compute::Mode::Isolated));
        assert_eq!(
            startup_settings(&packet(&[])).unwrap().compute,
            crate::compute::ComputeRequest::default(),
            "no request keeps the default pool"
        );
        let tagged =
            startup_settings(&packet(&[("duckfleet.tags", r#"{"team":"finance ops"}"#)])).unwrap();
        assert_eq!(tagged.tags["team"], "finance ops");
        let tagged = startup_settings(&packet(&[(
            "options",
            r#"-c duckfleet.tags={"team":"finance\ ops"}"#,
        )]))
        .unwrap();
        assert_eq!(tagged.tags["team"], "finance ops");
        let invalid =
            startup_settings(&packet(&[("duckfleet.tags", r#"{"team":7}"#)])).unwrap_err();
        assert_eq!(invalid.code, "22023");
        let unknown = startup_settings(&packet(&[("options", "-c duckfleet.gpu=1")])).unwrap_err();
        assert_eq!(unknown.code, "42704");
        let bad = startup_settings(&packet(&[("options", "-c duckfleet.cpu=lots")])).unwrap_err();
        assert_eq!(bad.code, "22023");
        let conflicting = startup_settings(&packet(&[(
            "options",
            "-c duckfleet.pool=etl -c duckfleet.mode=isolated",
        )]))
        .unwrap_err();
        assert_eq!(conflicting.code, "22023", "{}", conflicting.message);
    }

    #[test]
    fn set_and_reset_of_duckfleet_settings_are_recognized() {
        assert_eq!(
            compute_statement("SET duckfleet.cpu = 8;"),
            Some(("duckfleet.cpu".into(), Some("8".into())))
        );
        assert_eq!(
            compute_statement("set session duckfleet.memory to '32Gi'"),
            Some(("duckfleet.memory".into(), Some("'32Gi'".into())))
        );
        assert_eq!(
            compute_statement("RESET duckfleet.cpu"),
            Some(("duckfleet.cpu".into(), None))
        );
        for other in [
            "SET search_path = x",
            "select 1",
            "SET duckfleet",
            "SETTLE duckfleet.cpu = 1",
        ] {
            assert_eq!(compute_statement(other), None, "{other}");
        }
        let mut request = SessionRequest::default();
        apply_session_setting(&mut request, "duckfleet.memory", Some("'32Gi'")).unwrap();
        assert_eq!(
            request.compute.memory.as_deref(),
            Some("32Gi"),
            "quotes are a value's, not part of it"
        );
    }

    #[tokio::test]
    async fn set_before_the_first_statement_sizes_the_session_and_after_is_refused() {
        let platform = Arc::new(TestPlatform::default());
        let (mut client, task) = test_connection(platform.clone()).await;
        statement(&mut client, "SET duckfleet.cpu = 4").await;
        successful_response(&mut client).await;
        statement(
            &mut client,
            r#"SET SESSION duckfleet.tags TO '{"team":"owner''s = group"}'"#,
        )
        .await;
        successful_response(&mut client).await;
        statement(&mut client, "SET duckfleet.memory TO '8Gi'").await;
        successful_response(&mut client).await;
        assert_eq!(
            platform.opened.load(Ordering::SeqCst),
            0,
            "SET opens nothing"
        );
        statement(&mut client, "select 1").await;
        successful_response(&mut client).await;
        let opened = platform.computes.lock().unwrap().clone();
        assert_eq!(opened.len(), 1);
        assert_eq!(opened[0].compute.cpu, Some(4));
        assert_eq!(opened[0].compute.memory.as_deref(), Some("8Gi"));
        assert_eq!(
            opened[0].tags.get("team").map(String::as_str),
            Some("owner's = group")
        );
        assert!(
            !platform
                .statements
                .lock()
                .unwrap()
                .iter()
                .any(|s| s.to_ascii_lowercase().contains("duckfleet")),
            "the settings never reach the engine"
        );
        statement(&mut client, "SET duckfleet.cpu = 8").await;
        refusal(&mut client, "55P02").await;
        write_message(&mut client, b'X', &[]).await.unwrap();
        flush(&mut client).await.unwrap();
        finished(task).await;
    }

    #[tokio::test]
    async fn a_bad_startup_compute_option_is_refused_with_its_sqlstate() {
        let platform = Arc::new(TestPlatform::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let task = tokio::spawn(connection(platform.clone(), server));
        let mut client = BufStream::new(client);
        let startup = "user\0u\0database\0lake\0options\0-c duckfleet.cpu=-1\0\0";
        client
            .write_i32(i32::try_from(startup.len() + 8).unwrap())
            .await
            .unwrap();
        client.write_i32(PROTOCOL_V3).await.unwrap();
        client.write_all(startup.as_bytes()).await.unwrap();
        flush(&mut client).await.unwrap();
        refusal(&mut client, "22023").await;
        finished(task).await;
        assert_eq!(
            platform.checks.load(Ordering::SeqCst),
            0,
            "refused before authenticating"
        );
    }

    #[tokio::test]
    async fn revoked_handshake_identity_cannot_open_a_lazy_session() {
        let platform = Arc::new(TestPlatform::default());
        let (mut client, task) = test_connection(platform.clone()).await;
        platform.access.store(1, Ordering::SeqCst);
        statement(&mut client, "select 1").await;
        refusal(&mut client, "28P01").await;
        finished(task).await;
        assert_eq!(platform.opened.load(Ordering::SeqCst), 0);
        assert!(platform.statements.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn backend_revalidation_failure_is_not_an_invalid_password() {
        let platform = Arc::new(TestPlatform::default());
        let (mut client, task) = test_connection(platform.clone()).await;
        platform.access.store(2, Ordering::SeqCst);
        statement(&mut client, "select 1").await;
        refusal(&mut client, "57P01").await;
        finished(task).await;
        assert_eq!(platform.opened.load(Ordering::SeqCst), 0);
        assert!(platform.statements.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn idle_revocation_closes_an_open_session_without_another_message() {
        let platform = Arc::new(TestPlatform::default());
        let (mut client, task) = test_connection(platform.clone()).await;
        statement(&mut client, "begin").await;
        successful_response(&mut client).await;
        platform.access.store(1, Ordering::SeqCst);
        refusal(&mut client, "28P01").await;
        finished(task).await;
        assert_eq!(platform.closed.load(Ordering::SeqCst), 1);
        assert_eq!(*platform.statements.lock().unwrap(), ["begin"]);
    }

    #[tokio::test]
    async fn fragmented_message_survives_successful_idle_revalidation_ticks() {
        let platform = Arc::new(TestPlatform::default());
        let (mut client, task) = test_connection(platform.clone()).await;
        let body = b"select 12345\0";
        // read_message has consumed its complete header and half of its body
        // before two successful auth checks fire. Restarting the read at either
        // tick would interpret the remaining SQL bytes as a protocol header.
        client.write_u8(b'Q').await.unwrap();
        client
            .write_i32(i32::try_from(body.len() + 4).unwrap())
            .await
            .unwrap();
        client.write_all(&body[..5]).await.unwrap();
        flush(&mut client).await.unwrap();
        tokio::time::timeout(Duration::from_secs(12), async {
            while platform.checks.load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        client.write_all(&body[5..]).await.unwrap();
        flush(&mut client).await.unwrap();
        successful_response(&mut client).await;
        assert_eq!(*platform.statements.lock().unwrap(), ["select 12345"]);
        write_message(&mut client, b'X', &[]).await.unwrap();
        flush(&mut client).await.unwrap();
        finished(task).await;
        assert_eq!(platform.closed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn revocation_during_open_closes_the_session_without_executing() {
        let platform = Arc::new(TestPlatform {
            hold_open: true,
            ..Default::default()
        });
        let (mut client, task) = test_connection(platform.clone()).await;
        statement(&mut client, "select 1").await;
        tokio::time::timeout(Duration::from_secs(2), platform.entered.notified())
            .await
            .unwrap();
        platform.access.store(1, Ordering::SeqCst);
        platform.resume.notify_one();
        refusal(&mut client, "28P01").await;
        finished(task).await;
        assert!(platform.statements.lock().unwrap().is_empty());
        assert_eq!(platform.closed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn executing_statement_finishes_but_revoked_followup_is_denied() {
        let platform = Arc::new(TestPlatform {
            hold_query: true,
            ..Default::default()
        });
        let (mut client, task) = test_connection(platform.clone()).await;
        statement(&mut client, "select 1").await;
        tokio::time::timeout(Duration::from_secs(2), platform.entered.notified())
            .await
            .unwrap();
        platform.access.store(1, Ordering::SeqCst);
        // Queue a second statement while the first is executing, then cross an
        // idle-check interval. Neither buffered SQL nor revocation cancels the
        // active statement, and the buffered follow-up must never execute.
        statement(&mut client, "select 2").await;
        tokio::time::sleep(AUTH_CHECK_INTERVAL + Duration::from_millis(100)).await;
        assert_eq!(platform.closed.load(Ordering::SeqCst), 0);
        assert!(!task.is_finished());
        platform.resume.notify_one();
        successful_response(&mut client).await;
        refusal(&mut client, "28P01").await;
        let mut trailing = [0_u8; 1];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), client.read(&mut trailing))
                .await
                .unwrap()
                .unwrap(),
            0,
            "completed result and refusal must be followed by FIN, not reset"
        );
        client.shutdown().await.unwrap();
        finished(task).await;
        assert_eq!(*platform.statements.lock().unwrap(), ["select 1"]);
        assert_eq!(platform.closed.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn revocation_during_extended_error_recovery_still_closes_session() {
        let platform = Arc::new(TestPlatform::default());
        let (mut client, task) = test_connection(platform.clone()).await;
        statement(&mut client, "begin").await;
        successful_response(&mut client).await;
        write_message(&mut client, b'P', b"named\0select 1\0\0\0")
            .await
            .unwrap();
        flush(&mut client).await.unwrap();
        refusal(&mut client, "0A000").await;
        platform.access.store(1, Ordering::SeqCst);
        refusal(&mut client, "28P01").await;
        finished(task).await;
        assert_eq!(platform.closed.load(Ordering::SeqCst), 1);
        assert_eq!(*platform.statements.lock().unwrap(), ["begin"]);
    }

    #[test]
    fn dates_and_timestamps_render_without_a_calendar_crate() {
        assert_eq!(format_date(0), "1970-01-01");
        assert_eq!(format_date(20455), "2026-01-02");
        assert_eq!(format_date(-1), "1969-12-31");
        assert_eq!(format_timestamp(0), "1970-01-01 00:00:00.000000");
        assert_eq!(
            format_timestamp(1_767_225_600_000_000 + 3_661_000_001),
            "2026-01-01 01:01:01.000001"
        );
        assert_eq!(format_timestamp(-1), "1969-12-31 23:59:59.999999");
    }

    #[test]
    fn null_uuid_and_unsupported_nested_binary_results_are_explicit() -> Result<()> {
        let null = arrow_array::NullArray::new(1);
        assert_eq!(text_value(&null, 0)?, None);
        let uuid = arrow_array::StringArray::from(vec!["00000000-0000-4000-8000-000000000001"]);
        assert_eq!(
            text_value(&uuid, 0)?,
            Some("00000000-0000-4000-8000-000000000001".into())
        );
        let blob = arrow_array::BinaryArray::from_vec(vec![b"\x00\xff".as_slice()]);
        let nested =
            arrow_array::ListArray::from_iter_primitive::<types::Int32Type, _, _>(vec![Some(
                vec![Some(1), None, Some(3)],
            )]);
        for value in [&blob as &dyn Array, &nested as &dyn Array] {
            let error = text_value(value, 0).expect_err("unsupported result must fail");
            assert!(error.to_string().contains("cast to VARCHAR"), "{error}");
        }
        Ok(())
    }

    #[test]
    fn decimals_keep_their_scale_and_sign() {
        assert_eq!(format_decimal(12345, 2), "123.45");
        assert_eq!(format_decimal(-12345, 2), "-123.45");
        assert_eq!(format_decimal(5, 3), "0.005");
        assert_eq!(format_decimal(42, 0), "42");
        assert_eq!(format_decimal(-42, -2), "-4200");
        assert_eq!(format_decimal(-1, 38), format!("-0.{}1", "0".repeat(37)));
    }

    #[test]
    fn cancel_keys_match_only_a_live_connection_with_its_secret_and_session() {
        let registration = cancel_keys::register(Identity::bootstrap());
        let (pid, secret) = (registration.pid, registration.secret);
        assert!(pid > 0);
        assert!(cancel_keys::find(pid, secret).is_none(), "no session yet");
        cancel_keys::publish(
            pid,
            &Session {
                application_name: None,
                endpoint: "http://worker".into(),
                session_id: "s".into(),
            },
        );
        assert!(cancel_keys::find(pid, secret).is_some());
        assert!(cancel_keys::find(pid, secret.wrapping_add(1)).is_none());
        drop(registration);
        assert!(
            cancel_keys::find(pid, secret).is_none(),
            "ended connections are forgotten"
        );
    }

    #[test]
    fn a_cancel_during_session_open_stops_the_statement_before_submission() {
        let registration = cancel_keys::register(Identity::bootstrap());
        let (pid, secret) = (registration.pid, registration.secret);
        // Between statements a cancel is a no-op, as in PostgreSQL.
        assert!(cancel_keys::find(pid, secret).is_none());
        let statement = cancel_keys::begin_statement(pid);
        assert!(statement.submit(Uuid::new_v4()), "not canceled yet");
        drop(statement);
        let statement = cancel_keys::begin_statement(pid);
        // The session is still opening: nothing to interrupt, but the key matches.
        assert!(cancel_keys::find(pid, cancel_keys_wrong(secret)).is_none());
        assert!(
            statement.submit(Uuid::new_v4()),
            "a forged key cancels nothing"
        );
        drop(statement);
        let statement = cancel_keys::begin_statement(pid);
        assert!(cancel_keys::find(pid, secret).is_none(), "no session yet");
        assert!(
            !statement.submit(Uuid::new_v4()),
            "the real key canceled it"
        );
        drop(statement);
        let statement = cancel_keys::begin_statement(pid);
        assert!(
            statement.submit(Uuid::new_v4()),
            "the next statement is fresh"
        );
    }

    fn cancel_keys_wrong(secret: i32) -> i32 {
        secret.wrapping_add(1)
    }

    #[test]
    fn only_types_with_a_text_rendering_are_sent() {
        assert!(renderable(&DataType::Int32));
        assert!(renderable(&DataType::Timestamp(
            TimeUnit::Microsecond,
            None
        )));
        assert!(!renderable(&DataType::Binary));
        assert!(!renderable(&DataType::List(std::sync::Arc::new(
            arrow_schema::Field::new("item", DataType::Int32, true)
        ))));
    }

    #[test]
    fn transaction_status_follows_statement_effects() {
        use Effect::*;
        assert_eq!(transaction_effects("BEGIN"), vec![Begin]);
        assert_eq!(
            transaction_effects("start transaction; insert into t values (1); commit;"),
            vec![Begin, Other, End]
        );
        assert_eq!(
            transaction_effects("-- begin\nselect 'commit; begin'"),
            vec![Other]
        );
        assert_eq!(transaction_effects("/* rollback */ ROLLBACK"), vec![End]);
        assert_eq!(transaction_effects("  "), vec![]);
        let idle = Transaction::Idle;
        assert_eq!(idle.after_success(&[Begin]), Transaction::Open);
        assert_eq!(idle.after_success(&[Begin, Other, End]), Transaction::Idle);
        assert_eq!(Transaction::Open.after_success(&[Other]), Transaction::Open);
        assert_eq!(Transaction::Failed.after_success(&[End]), Transaction::Idle);
        assert_eq!(idle.after_failure(&[Other], "sql_error"), Transaction::Idle);
        assert_eq!(
            idle.after_failure(&[Begin, Other], "sql_error"),
            Transaction::Failed
        );
        assert_eq!(
            Transaction::Open.after_failure(&[Other], "sql_error"),
            Transaction::Failed
        );
        assert_eq!(
            Transaction::Open.after_failure(&[End], "transaction_conflict"),
            Transaction::Idle
        );
        assert_eq!(
            Transaction::Open.after_failure(&[Other], "unknown_session"),
            Transaction::Idle
        );
        assert_eq!(Transaction::Open.byte(), b'T');
        assert_eq!(Transaction::Failed.byte(), b'E');
    }

    #[test]
    fn classified_kinds_become_sqlstates_a_driver_acts_on() {
        assert_eq!(sqlstate("transaction_conflict"), "40001");
        assert_eq!(sqlstate("timeout"), "57014");
        assert_eq!(sqlstate("sql_error"), "42601");
        assert_eq!(sqlstate("forbidden"), "42501");
        assert_eq!(sqlstate("invented_later"), "XX000");
    }
    fn empty_arrow() -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(&mut bytes, &arrow_schema::Schema::empty())
                .unwrap();
        writer.finish().unwrap();
        drop(writer);
        bytes
    }

    fn batch_arrow(batch: &RecordBatch) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(&mut bytes, &batch.schema()).unwrap();
        writer.write(batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        bytes
    }

    async fn messages_to_ready(client: &mut BufStream<TcpStream>) -> Vec<(u8, Vec<u8>)> {
        let mut messages = Vec::new();
        loop {
            let (kind, body) = response(client).await;
            assert_ne!(kind, b'E', "{}", String::from_utf8_lossy(&body));
            messages.push((kind, body));
            if kind == b'Z' {
                return messages;
            }
        }
    }

    fn row_text(body: &[u8]) -> Vec<Option<String>> {
        let mut fields = Fields(body);
        let count = fields.count().unwrap();
        let values = (0..count)
            .map(|_| {
                let len = fields.i32().unwrap();
                if len == -1 {
                    None
                } else {
                    Some(
                        std::str::from_utf8(fields.take(len as usize).unwrap())
                            .unwrap()
                            .to_owned(),
                    )
                }
            })
            .collect();
        fields.finish().unwrap();
        values
    }

    #[test]
    fn reserved_database_is_exact_and_other_aliases_stay_warehouse() {
        for database in ["lake", "", "other", "Duckfleet_System", "duckfleet_system "] {
            let packet = format!("user\0advisory\0database\0{database}\0\0");
            assert_eq!(
                startup_mode(packet.as_bytes()).unwrap(),
                ("advisory".into(), ConnectionMode::Warehouse)
            );
        }
        assert_eq!(
            startup_mode(b"database\0duckfleet_system\0\0").unwrap().1,
            ConnectionMode::System
        );
        assert_eq!(
            startup_mode(b"user\0a\0\0").unwrap().1,
            ConnectionMode::Warehouse
        );
        assert_eq!(
            startup_mode(b"database\0duckfleet_system\0database\0lake\0\0")
                .unwrap_err()
                .code,
            "08P01"
        );
        assert_eq!(
            startup_mode(b"user\0a\0user\0b\0\0").unwrap_err().code,
            "08P01"
        );
        for malformed in [
            b"database\0duckfleet_system\0".as_slice(),
            b"user\0a\0\0extra",
            b"user\0\xff\0\0",
        ] {
            assert_eq!(startup_mode(malformed).unwrap_err().code, "08P01");
        }
    }

    #[test]
    fn extended_frames_are_complete_unnamed_parameterless_and_text_only() {
        assert_eq!(
            frontend(b'P', b"\0select 1\0\0\0").unwrap(),
            Frontend::Parse("select 1")
        );
        assert_eq!(frontend(b'B', &[0; 8]).unwrap(), Frontend::Bind);
        assert_eq!(frontend(b'E', &[0; 5]).unwrap(), Frontend::Execute);
        assert_eq!(frontend(b'D', b"S\0").unwrap(), Frontend::Describe(b'S'));
        for (kind, bytes) in [
            (b'B', vec![0; 6]),
            (b'B', vec![0, 0, 255, 255]),
            (b'P', b"\0select 1\0".to_vec()),
            (b'P', b"\0select 1\0\0\x01".to_vec()),
            (b'E', vec![0; 4]),
            (b'E', vec![0, 255, 255, 255, 255]),
            (b'D', b"X\0".to_vec()),
            (b'S', vec![0]),
            (b'Q', b"select 1".to_vec()),
            (b'Q', b"select 1\0ignored\0".to_vec()),
        ] {
            assert_eq!(
                frontend(kind, &bytes).unwrap_err().code,
                "08P01",
                "{kind:?} {bytes:?}"
            );
        }
        for (kind, bytes) in [
            (b'P', b"named\0select 1\0\0\0".to_vec()),
            (b'P', b"\0select $1\0\0\x01\0\0\0\x17".to_vec()),
            (b'B', b"\0\0\0\0\0\x01\xff\xff\xff\xff\0\0".to_vec()),
            (b'B', b"\0\0\0\0\0\0\0\x01\0\x01".to_vec()),
            (b'B', b"portal\0\0\0\0\0\0\0\0".to_vec()),
            (b'E', vec![0, 0, 0, 0, 1]),
            (b'E', b"portal\0\0\0\0\0".to_vec()),
        ] {
            assert_eq!(
                frontend(kind, &bytes).unwrap_err().code,
                "0A000",
                "{kind:?} {bytes:?}"
            );
        }
    }

    #[tokio::test]
    async fn metadata_only_system_connection_has_typed_results_and_no_worker_or_notice() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("cost", DataType::Decimal128(38, 6), true),
            arrow_schema::Field::new(
                "at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(
                    arrow_array::Decimal128Array::from(vec![
                        Some(-12345678901234567890123456_i128),
                        None,
                    ])
                    .with_precision_and_scale(38, 6)
                    .unwrap(),
                ),
                Arc::new(
                    arrow_array::TimestampMicrosecondArray::from(vec![Some(-1), None])
                        .with_timezone("UTC"),
                ),
            ],
        )
        .unwrap();
        let platform = Arc::new(TestPlatform {
            metadata_only: true,
            system_arrow: Some(batch_arrow(&batch)),
            ..Default::default()
        });
        let (mut client, task) = test_connection_mode(platform.clone(), "duckfleet_system").await;
        statement(&mut client, "SHOW TABLES").await;
        let messages = messages_to_ready(&mut client).await;
        assert!(!messages.iter().any(|(kind, _)| *kind == b'N'));
        assert_eq!(
            messages.iter().find(|(kind, _)| *kind == b'C').unwrap().1,
            b"SELECT 2\0"
        );
        let mut desc = Fields(&messages.iter().find(|(kind, _)| *kind == b'T').unwrap().1);
        assert_eq!(desc.count().unwrap(), 2);
        for (name, oid) in [("cost", 1700), ("at", 1184)] {
            assert_eq!(desc.string().unwrap(), name);
            desc.take(6).unwrap();
            assert_eq!(desc.i32().unwrap(), oid);
            desc.take(8).unwrap();
        }
        desc.finish().unwrap();
        let rows: Vec<_> = messages
            .iter()
            .filter(|(kind, _)| *kind == b'D')
            .map(|(_, body)| row_text(body))
            .collect();
        assert_eq!(
            rows,
            vec![
                vec![
                    Some("-12345678901234567890.123456".into()),
                    Some("1969-12-31 23:59:59.999999+00:00".into())
                ],
                vec![None, None]
            ]
        );
        write_message(&mut client, b'X', &[]).await.unwrap();
        flush(&mut client).await.unwrap();
        finished(task).await;
        assert_eq!(platform.system_queries.load(Ordering::SeqCst), 1);
        assert_eq!(platform.opened.load(Ordering::SeqCst), 0);
        assert_eq!(platform.closed.load(Ordering::SeqCst), 0);
        assert!(platform.request_ids.lock().unwrap().is_empty());
        assert!(platform.statements.lock().unwrap().is_empty());
        assert!(
            platform
                .modes
                .lock()
                .unwrap()
                .iter()
                .all(|mode| *mode == ConnectionMode::System)
        );
    }

    #[tokio::test]
    async fn system_relation_denial_recovers_after_sync_without_executing_pipeline() {
        let platform = Arc::new(TestPlatform {
            metadata_only: true,
            ..Default::default()
        });
        let (mut client, task) = test_connection_mode(platform.clone(), "duckfleet_system").await;
        platform.system_denied.store(1, Ordering::SeqCst);
        for (kind, body) in [
            (b'P', b"\0select 1\0\0\0".as_slice()),
            (b'B', &[0; 8]),
            (b'E', &[0; 5]),
            (b'E', &[0; 5]),
            (b'S', &[]),
        ] {
            write_message(&mut client, kind, body).await.unwrap();
        }
        flush(&mut client).await.unwrap();
        assert_eq!(response(&mut client).await.0, b'1');
        assert_eq!(response(&mut client).await.0, b'2');
        refusal(&mut client, "42501").await;
        assert_eq!(response(&mut client).await, (b'Z', b"I".to_vec()));
        assert_eq!(platform.system_queries.load(Ordering::SeqCst), 1);
        platform.system_denied.store(0, Ordering::SeqCst);
        statement(&mut client, "SHOW TABLES").await;
        successful_response(&mut client).await;
        assert_eq!(platform.system_queries.load(Ordering::SeqCst), 2);
        platform.access.store(1, Ordering::SeqCst);
        statement(&mut client, "SHOW TABLES").await;
        refusal(&mut client, "28P01").await;
        finished(task).await;
        assert_eq!(platform.system_queries.load(Ordering::SeqCst), 2);
        assert_eq!(platform.opened.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn malformed_bind_never_reaches_system_service_and_sync_checks_current_identity() {
        let platform = Arc::new(TestPlatform {
            metadata_only: true,
            ..Default::default()
        });
        let (mut client, task) = test_connection_mode(platform.clone(), "duckfleet_system").await;
        write_message(&mut client, b'B', &[0; 6]).await.unwrap();
        flush(&mut client).await.unwrap();
        refusal(&mut client, "08P01").await;
        platform.access.store(1, Ordering::SeqCst);
        write_message(&mut client, b'S', &[]).await.unwrap();
        flush(&mut client).await.unwrap();
        refusal(&mut client, "28P01").await;
        finished(task).await;
        assert_eq!(platform.system_queries.load(Ordering::SeqCst), 0);
        assert_eq!(platform.opened.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn system_policy_loss_and_auth_outage_close_without_worker_fallback() {
        for (state, code) in [(3, "42501"), (2, "57P01")] {
            let platform = Arc::new(TestPlatform {
                metadata_only: true,
                ..Default::default()
            });
            let (mut client, task) =
                test_connection_mode(platform.clone(), "duckfleet_system").await;
            platform.access.store(state, Ordering::SeqCst);
            statement(&mut client, "SHOW TABLES").await;
            refusal(&mut client, code).await;
            finished(task).await;
            assert_eq!(platform.system_queries.load(Ordering::SeqCst), 0);
            assert_eq!(platform.opened.load(Ordering::SeqCst), 0);
            assert_eq!(platform.closed.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn system_fragmented_reads_survive_checks_then_idle_revocation_closes_without_worker() {
        let platform = Arc::new(TestPlatform {
            metadata_only: true,
            ..Default::default()
        });
        let (mut client, task) = test_connection_mode(platform.clone(), "duckfleet_system").await;
        let body = b"SHOW TABLES\0";
        client.write_u8(b'Q').await.unwrap();
        client.write_i32((body.len() + 4) as i32).await.unwrap();
        client.write_all(&body[..4]).await.unwrap();
        flush(&mut client).await.unwrap();
        tokio::time::timeout(Duration::from_secs(12), async {
            while platform.checks.load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        client.write_all(&body[4..]).await.unwrap();
        flush(&mut client).await.unwrap();
        successful_response(&mut client).await;
        platform.access.store(1, Ordering::SeqCst);
        refusal(&mut client, "28P01").await;
        finished(task).await;
        assert_eq!(platform.system_queries.load(Ordering::SeqCst), 1);
        assert_eq!(platform.opened.load(Ordering::SeqCst), 0);
        assert_eq!(platform.closed.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn system_result_permit_is_held_while_output_is_backpressured() {
        let slots = Arc::new(Semaphore::new(1));
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "value",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(arrow_array::StringArray::from(vec![
                "x".repeat(8 * 1024 * 1024),
            ]))],
        )
        .unwrap();
        let platform = Arc::new(TestPlatform {
            metadata_only: true,
            system_arrow: Some(batch_arrow(&batch)),
            output_slots: Some(slots.clone()),
            ..Default::default()
        });
        let (mut client, task) = test_connection_mode(platform.clone(), "duckfleet_system").await;
        statement(&mut client, "SHOW TABLES").await;
        tokio::time::timeout(Duration::from_secs(2), platform.entered.notified())
            .await
            .unwrap();
        assert_eq!(
            slots.available_permits(),
            0,
            "output must retain its bounded service slot"
        );
        successful_response(&mut client).await;
        assert_eq!(slots.available_permits(), 1);
        write_message(&mut client, b'X', &[]).await.unwrap();
        flush(&mut client).await.unwrap();
        finished(task).await;
    }
}
