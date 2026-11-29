//! Private-network supervisor. ACP execution belongs to a gateway actor, never
//! to an HTTP request or terminal attachment. The only durable format is Kit's
//! existing session transcript; attachment leases and wire replay are ephemeral.
use crate::protocols::http::BearerToken;
use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use futures_util::future::{Either, select};
#[cfg(test)]
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    sync::{Mutex, mpsc, oneshot, watch},
    time::Instant,
};
const LEASE: Duration = Duration::from_secs(15);
const DEFAULT_CLIENT_REQUEST_TIMEOUT: Duration = Duration::from_secs(300);
const MAX_REPLAY: usize = 8 * 1024 * 1024;
const MAX_HTTP_FRAME: usize = 1024 * 1024;
const MAX_QUEUE: usize = 4096;
const MAX_PENDING_SHARED: usize = 128;
const MAX_PENDING_PER_ATTACHMENT: usize = 32;
const MAX_ORPHANED_PENDING: usize = 256;
const MAX_WAITING_STARTUPS: usize = 64;
const MAX_CLIENT_REQUESTS: usize = 64;
const MAX_DEFERRED_CHILD_REPLIES: usize = 64;

fn object<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Object(
        fields
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    )
}

#[derive(Debug)]
pub struct Args {
    listen: SocketAddr,
    credential_file: Option<PathBuf>,
    project: Vec<PathBuf>,
    allow_private_network: bool,
    allow_wildcard_bind: bool,
    pinned_session: Option<String>,
    client_request_timeout: Duration,
    command: Option<InternalCommand>,
}
#[derive(Debug)]
enum InternalCommand {
    List {
        url: String,
        credential_file: PathBuf,
    },
    Bridge {
        url: String,
        credential_file: PathBuf,
        root: PathBuf,
        session: Option<String>,
        no_replay: bool,
    },
}
impl Args {
    pub fn command() -> clap::Command {
        use clap::{Arg, ArgAction, Command, value_parser};
        let client = |name| {
            Command::new(name)
                .arg(Arg::new("url").long("url").required(true))
                .arg(
                    Arg::new("credential_file")
                        .long("credential-file")
                        .required(true)
                        .value_parser(value_parser!(PathBuf)),
                )
        };
        Command::new("gateway")
            .about("Experimental private-network session supervisor (bounded HTTP transport)")
            .arg(
                Arg::new("listen")
                    .long("listen")
                    .default_value("127.0.0.1:7766")
                    .value_parser(value_parser!(SocketAddr)),
            )
            .arg(
                Arg::new("credential_file")
                    .long("credential-file")
                    .value_parser(value_parser!(PathBuf)),
            )
            .arg(
                Arg::new("project")
                    .long("project")
                    .action(ArgAction::Append)
                    .value_parser(value_parser!(PathBuf))
                    .help("Approve an exact project directory (repeatable)"),
            )
            .arg(
                Arg::new("allow_private_network")
                    .long("allow-private-network")
                    .action(ArgAction::SetTrue)
                    .help("Allow binding an explicit private-network IP (never a wildcard)"),
            )
            .arg(
                Arg::new("allow_wildcard_bind")
                    .long("allow-wildcard-bind")
                    .action(ArgAction::SetTrue)
                    .help(
                        "Allow binding 0.0.0.0 or :: (all interfaces; requires network isolation)",
                    ),
            )
            .arg(
                Arg::new("pinned_session")
                    .long("pinned-session")
                    .value_name("SESSION_ID")
                    .help(
                        "Pin this gateway to a single multi-attachment session ID (all clients share the session; place an authenticating proxy in front)",
                    ),
            )
            .arg(
                Arg::new("client_request_timeout")
                    .long("client-request-timeout")
                    .value_name("DURATION")
                    .value_parser(parse_duration)
                    .help(
                        "Timeout for relayed agent-to-client requests (e.g. 30s, 5m; default 5m)",
                    ),
            )
            .subcommand(
                client("list").about("List resident and restorable sessions in approved projects"),
            )
            .subcommand(
                client("bridge")
                    .hide(true)
                    .arg(
                        Arg::new("root")
                            .long("root")
                            .required(true)
                            .value_parser(value_parser!(PathBuf)),
                    )
                    .arg(Arg::new("session").long("session"))
                    .arg(
                        Arg::new("no_replay")
                            .long("no-replay")
                            .action(ArgAction::SetTrue),
                    ),
            )
    }
    pub fn from_matches(matches: &clap::ArgMatches) -> Result<Self, clap::Error> {
        let command = match matches.subcommand() {
            Some(("list", args)) => Some(InternalCommand::List {
                url: required_arg(args, "url")?,
                credential_file: required_arg(args, "credential_file")?,
            }),
            Some(("bridge", args)) => Some(InternalCommand::Bridge {
                url: required_arg(args, "url")?,
                credential_file: required_arg(args, "credential_file")?,
                root: required_arg(args, "root")?,
                session: optional_arg(args, "session")?,
                no_replay: required_arg(args, "no_replay")?,
            }),
            Some((name, _)) => {
                return Err(clap::Error::raw(
                    clap::error::ErrorKind::InvalidSubcommand,
                    name,
                ));
            }
            None => None,
        };
        Ok(Self {
            listen: required_arg(matches, "listen")?,
            credential_file: optional_arg(matches, "credential_file")?,
            project: matches
                .try_get_many::<PathBuf>("project")
                .map_err(|error| clap::Error::raw(clap::error::ErrorKind::InvalidValue, error))?
                .map(|roots| roots.cloned().collect())
                .unwrap_or_default(),
            allow_private_network: required_arg(matches, "allow_private_network")?,
            allow_wildcard_bind: required_arg(matches, "allow_wildcard_bind")?,
            pinned_session: optional_arg(matches, "pinned_session")?,
            client_request_timeout: optional_arg(matches, "client_request_timeout")?
                .unwrap_or(DEFAULT_CLIENT_REQUEST_TIMEOUT),
            command,
        })
    }
}

fn parse_duration(raw: &str) -> Result<Duration, String> {
    let value = raw.trim();
    if value.is_empty() {
        return Err("duration must not be empty".into());
    }
    let (digits, unit_ms): (&str, u64) = if let Some(num) = value.strip_suffix("ms") {
        (num, 1)
    } else if let Some(num) = value.strip_suffix('s') {
        (num, 1_000)
    } else if let Some(num) = value.strip_suffix('m') {
        (num, 60_000)
    } else if let Some(num) = value.strip_suffix('h') {
        (num, 3_600_000)
    } else {
        (value, 1_000)
    };
    let count: u64 = digits
        .parse()
        .map_err(|_| format!("invalid duration '{raw}'; expected e.g. 30s, 5m, 500ms"))?;
    if count == 0 {
        return Err("duration must be greater than zero".into());
    }
    let millis = count
        .checked_mul(unit_ms)
        .ok_or_else(|| format!("duration '{raw}' overflows"))?;
    Ok(Duration::from_millis(millis))
}
fn optional_arg<T: Clone + Send + Sync + 'static>(
    matches: &clap::ArgMatches,
    name: &str,
) -> Result<Option<T>, clap::Error> {
    matches
        .try_get_one::<T>(name)
        .map(|value| value.cloned())
        .map_err(|error| clap::Error::raw(clap::error::ErrorKind::InvalidValue, error))
}
fn required_arg<T: Clone + Send + Sync + 'static>(
    matches: &clap::ArgMatches,
    name: &str,
) -> Result<T, clap::Error> {
    optional_arg(matches, name)?.ok_or_else(|| {
        clap::Error::raw(
            clap::error::ErrorKind::MissingRequiredArgument,
            format!("missing required argument {name}"),
        )
    })
}
#[derive(Clone, Debug)]
pub struct Remote {
    pub url: String,
    pub credential_file: PathBuf,
    pub session: Option<String>,
    pub no_replay: bool,
}
impl Remote {
    pub fn command(&self, root: &Path) -> io::Result<tokio::process::Command> {
        let mut command = tokio::process::Command::new(std::env::current_exe()?);
        command
            .args(["gateway", "bridge", "--url", &self.url, "--credential-file"])
            .arg(&self.credential_file)
            .arg("--root")
            .arg(root);
        if let Some(id) = &self.session {
            command.arg("--session").arg(id);
        }
        if self.no_replay {
            command.arg("--no-replay");
        }
        Ok(command)
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
enum ReplayMode {
    None,
    Start,
    CurrentTurn,
    Message { message_id: String },
}
#[cfg(test)]
impl<'de> Deserialize<'de> for ReplayMode {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Bool(bool),
            Tagged {
                #[serde(rename = "type")]
                kind: String,
                #[serde(default)]
                message_id: Option<String>,
            },
        }
        match Wire::deserialize(deserializer)? {
            Wire::Bool(true) => Ok(Self::Start),
            Wire::Bool(false) => Ok(Self::None),
            Wire::Tagged { kind, message_id } => match kind.as_str() {
                "none" => Ok(Self::None),
                "start" => Ok(Self::Start),
                "current_turn" => Ok(Self::CurrentTurn),
                "message" => Ok(Self::Message {
                    message_id: message_id
                        .ok_or_else(|| serde::de::Error::missing_field("message_id"))?,
                }),
                other => Err(serde::de::Error::unknown_variant(
                    other,
                    &["none", "start", "current_turn", "message"],
                )),
            },
        }
    }
}

fn parse_replay_mode(
    cursor: Option<&Value>,
    session_id: &str,
    pinned: bool,
    is_new: bool,
) -> Result<ReplayMode, Failure> {
    let Some(cursor) = cursor.filter(|value| !value.is_null()) else {
        return Ok(if !pinned && is_new {
            ReplayMode::Start
        } else {
            ReplayMode::None
        });
    };
    if cursor == &object([("type", "start".into())]) {
        return Ok(ReplayMode::Start);
    }
    let Some(map) = cursor.as_object() else {
        return Err(Failure::invalid_params("unsupported replay cursor"));
    };
    match map.get("type").and_then(Value::as_str) {
        Some("_kit_current_turn") => {
            if map.keys().any(|key| key != "type" && key != "_meta") {
                return Err(Failure::invalid_params(
                    "invalid _kit_current_turn replay cursor",
                ));
            }
            Ok(ReplayMode::CurrentTurn)
        }
        Some("_kit_message") => {
            if map
                .keys()
                .any(|key| !matches!(key.as_str(), "type" | "sessionId" | "messageId" | "_meta"))
            {
                return Err(Failure::invalid_params(
                    "invalid _kit_message replay cursor",
                ));
            }
            let Some(cursor_session) = map.get("sessionId").and_then(Value::as_str) else {
                return Err(Failure::invalid_params(
                    "invalid _kit_message replay cursor",
                ));
            };
            let Some(message_id) = map
                .get("messageId")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
            else {
                return Err(Failure::invalid_params(
                    "invalid _kit_message replay cursor",
                ));
            };
            if cursor_session != session_id {
                return Err(Failure::invalid_params(
                    "replay cursor sessionId does not match session",
                ));
            }
            Ok(ReplayMode::Message {
                message_id: message_id.to_owned(),
            })
        }
        _ => Err(Failure::invalid_params("unsupported replay cursor")),
    }
}

// Actor mailbox commands, never a public transport or durable format.
#[derive(Debug)]
#[cfg_attr(test, derive(Deserialize))]
#[cfg_attr(
    test,
    serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)
)]
enum Request {
    Shutdown,
    List,
    Create {
        root: PathBuf,
        #[cfg_attr(test, serde(default))]
        session: Option<String>,
        #[cfg_attr(test, serde(default))]
        force: bool,
    },
    Attach {
        session: String,
        replay: ReplayMode,
        #[cfg_attr(test, serde(default))]
        replace: bool,
        #[cfg_attr(test, serde(default))]
        startup: Option<Value>,
    },
    Poll {
        session: String,
        attachment: String,
        cursor: u64,
    },
    Send {
        session: String,
        attachment: String,
        message: Value,
        // Private transport ownership, never part of ACP or durable state.
        #[cfg_attr(test, serde(skip))]
        charge: Option<Arc<agent_client_protocol::ChargedFrame>>,
    },
    Detach {
        session: String,
        attachment: String,
    },
}
type ResultValue = Result<Value, Failure>;
#[derive(Debug)]
struct Failure(StatusCode, String, &'static str);
impl Failure {
    fn replay(message: impl Into<String>) -> Self {
        Self(StatusCode::CONFLICT, message.into(), "replay_unavailable")
    }
    fn data(&self) -> Value {
        object([
            ("reason", self.2.into()),
            ("terminal", (self.2 != "unavailable").into()),
        ])
    }
    fn jsonrpc_code(&self) -> i64 {
        if self.2 == "invalid_params" {
            -32602
        } else {
            -32000
        }
    }
    fn root(message: impl Into<String>) -> Self {
        Self(StatusCode::BAD_REQUEST, message.into(), "root_denied")
    }
    fn bad(message: impl Into<String>) -> Self {
        Self(StatusCode::BAD_REQUEST, message.into(), "protocol")
    }
    fn invalid_params(message: impl Into<String>) -> Self {
        Self(StatusCode::BAD_REQUEST, message.into(), "invalid_params")
    }
    fn conflict(message: impl Into<String>) -> Self {
        Self(StatusCode::CONFLICT, message.into(), "conflict")
    }
    fn unavailable(message: impl Into<String>) -> Self {
        Self(
            StatusCode::SERVICE_UNAVAILABLE,
            message.into(),
            "unavailable",
        )
    }
}
impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(object([("data", self.data()), ("error", self.1.into())])),
        )
            .into_response()
    }
}
struct Gateway {
    // Set only by shutdown while holding sessions; checked again under that
    // lock by create/restore so late HTTP requests cannot escape the drain.
    stopping: AtomicBool,
    token: BearerToken,
    roots: Vec<PathBuf>,
    pinned_session: Option<String>,
    client_request_timeout: Duration,
    // Writers: create/restore inserts a fully spawned actor; reclamation removes
    // completed actors; shutdown takes all entries. No guard spans await or child
    // teardown. Before insertion Child is kill-on-drop; afterwards actor owns it.
    sessions: Mutex<HashMap<String, Entry>>,
}
impl Gateway {
    async fn reclaim_exited(&self) {
        let exited: Vec<_> = {
            let mut entries = self.sessions.lock().await;
            // Select the current generation while holding the registry lock, not
            // an ID captured by an old actor's completion callback. Command-channel
            // closure alone does not establish that the actor has finished cleanup.
            entries
                .extract_if(|_, entry| entry.stopped.has_changed().is_err())
                .collect()
        };
        // Dropping channel handles can wake other tasks. Do that outside the lock.
        drop(exited);
    }
}
#[derive(Clone)]
struct Entry {
    root: PathBuf,
    sender: mpsc::Sender<Envelope>,
    // Closed when the actor task releases its completion sender. Normal return
    // follows child cleanup; unwind relies on Child's kill-on-drop instead.
    stopped: watch::Receiver<()>,
}
#[derive(Debug)]
struct ChildWrite {
    // Stop can share one slot with the normalized withdrawals it must follow.
    withdrawals: Vec<u64>,
    message: Value,
    // A batch lease can be shared by several accepted child writes. Retain it
    // through serialization/write completion, even after the HTTP owner drops.
    _charge: Option<Arc<agent_client_protocol::ChargedFrame>>,
}
impl ChildWrite {
    async fn write_to(&self, stdin: &mut (impl tokio::io::AsyncWrite + Unpin)) -> io::Result<()> {
        for &id in &self.withdrawals {
            write_message(stdin, &withdrawal_message(id)).await?;
        }
        write_message(stdin, &self.message).await
    }
}

fn withdrawal_message(id: u64) -> Value {
    object([
        ("jsonrpc", "2.0".into()),
        ("method", "$/cancel_request".into()),
        ("params", object([("requestId", id.into())])),
    ])
}

struct Envelope {
    request: Request,
    reply: oneshot::Sender<ResultValue>,
}
fn credential(path: &Path) -> io::Result<String> {
    let metadata = std::fs::metadata(path)?;
    if !metadata.is_file() {
        return Err(io::Error::other(
            "gateway credential must be a regular file",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(io::Error::other(
                "gateway credential file must not be accessible to group or others (chmod 600)",
            ));
        }
    }
    let token = std::fs::read_to_string(path)?;
    let token = token.strip_suffix('\n').unwrap_or(&token);
    let token = token.strip_suffix('\r').unwrap_or(token);
    if token.is_empty()
        || token
            .bytes()
            .any(|b| b.is_ascii_whitespace() || !b.is_ascii_graphic())
    {
        return Err(io::Error::other(
            "gateway credential must contain one non-empty ASCII bearer token",
        ));
    }
    Ok(token.to_owned())
}
fn permitted_address(address: SocketAddr, private: bool, wildcard: bool) -> bool {
    address.ip().is_loopback()
        || wildcard && address.ip().is_unspecified()
        || private
            && match address.ip() {
                std::net::IpAddr::V4(ip) => ip.is_private(),
                std::net::IpAddr::V6(ip) => ip.is_unique_local(),
            }
}
pub async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(command) = args.command {
        return match command {
            InternalCommand::Bridge {
                url,
                credential_file,
                root,
                session,
                no_replay,
            } => {
                http_client::bridge(
                    Remote {
                        url,
                        credential_file,
                        session,
                        no_replay,
                    },
                    root,
                )
                .await
            }
            InternalCommand::List {
                url,
                credential_file,
            } => {
                http_client::list(Remote {
                    url,
                    credential_file,
                    session: None,
                    no_replay: false,
                })
                .await
            }
        };
    }
    if !permitted_address(
        args.listen,
        args.allow_private_network,
        args.allow_wildcard_bind,
    ) {
        return Err("gateway must bind loopback, a private-network IP with --allow-private-network, or 0.0.0.0 / :: with --allow-wildcard-bind".into());
    }
    let path = args
        .credential_file
        .ok_or("--credential-file is required")?;
    credential(&path)?;
    let mut roots = Vec::new();
    for root in args.project {
        let root = root.canonicalize()?;
        if !root.is_dir() {
            return Err("registered project must be a directory".into());
        }
        if !roots.contains(&root) {
            roots.push(root);
        }
    }
    if roots.is_empty() {
        return Err("at least one --project directory is required".into());
    }
    let pinned_session = match args.pinned_session {
        Some(session_id) => {
            crate::session::validate_id(&session_id)?;
            Some(session_id)
        }
        None => None,
    };
    let gateway = Arc::new(Gateway {
        stopping: AtomicBool::new(false),
        token: BearerToken::load(&path)?,
        roots,
        pinned_session,
        client_request_timeout: args.client_request_timeout,
        sessions: Mutex::new(HashMap::new()),
    });
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    eprintln!(
        "Kit gateway listening on http://{} (private trusted clients only)",
        listener.local_addr()?
    );
    // HTTP connections can own long-lived SSE streams. Stop the listener and
    // release resident ownership without waiting indefinitely for clients.
    eprintln!(
        "Experimental gateway: bounded HTTP transport (1 MiB frames, 64 connections); live replay is limited to 8 MiB / 4093 events. Resume without replay when history exceeds these limits; transcripts remain on the host."
    );
    let served = {
        use std::future::IntoFuture as _;
        let server = std::pin::pin!(axum::serve(listener, router(gateway.clone())?).into_future());
        let shutdown = std::pin::pin!(tokio::signal::ctrl_c());
        match select(server, shutdown).await {
            Either::Left((result, _)) => result,
            Either::Right((result, _)) => result,
        }
    };
    // Stop accepting commands before releasing every resident sender. Actor
    // completion closes the watch channel after Child has been killed/reaped.
    // Neither child teardown nor a completion wait holds the registry lock.
    let entries = {
        let mut entries = gateway.sessions.lock().await;
        gateway.stopping.store(true, Ordering::Release);
        std::mem::take(&mut *entries)
    };
    let mut stopped = Vec::new();
    for entry in entries.into_values() {
        let (reply, _) = oneshot::channel();
        let _ = entry
            .sender
            .send(Envelope {
                request: Request::Shutdown,
                reply,
            })
            .await;
        stopped.push(entry.stopped);
    }
    for mut stopped in stopped {
        let _ = stopped.changed().await;
    }
    served?;
    Ok(())
}
mod framing;
mod http_boundary;
mod http_client;
mod http_server;
fn router(gateway: Arc<Gateway>) -> Result<Router, agent_client_protocol_http::ServerLimitsError> {
    let state = gateway.clone();
    let boundary = Arc::new(http_boundary::Boundary::default());
    let sdk = agent_client_protocol_http::AcpHttpServer::new_bounded(
        move || http_server::Connection::new(state.clone()),
        agent_client_protocol_http::ServerLimits {
            channel_limits: agent_client_protocol::ChannelLimits::default(),
            max_frame_bytes: MAX_HTTP_FRAME,
            ..Default::default()
        },
    )?
    .with_graceful_delete(Duration::from_secs(30))
    .with_options(
        agent_client_protocol_http::ServerOptions::default()
            .with_path("/acp/v2")
            .with_health_endpoint(false),
    )
    .into_router();
    Ok(sdk
        .layer(middleware::from_fn_with_state(
            boundary,
            http_boundary::handle,
        ))
        .layer(middleware::from_fn_with_state(gateway, authorize)))
}

async fn authorize(
    State(gateway): State<Arc<Gateway>>,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    if !gateway.token.authorizes(request.headers()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(request).await
}
async fn handle(
    State(gateway): State<Arc<Gateway>>,
    Json(request): Json<Request>,
) -> Result<Json<Value>, Failure> {
    if gateway.stopping.load(Ordering::Acquire) {
        return Err(Failure::unavailable("gateway is stopping"));
    }
    match request {
        Request::List => {
            gateway.reclaim_exited().await;
            let entries = gateway.sessions.lock().await.clone();
            let roots = gateway.roots.clone();
            let pinned_id = gateway.pinned_session.clone();
            let rows = tokio::task::spawn_blocking(move || {
                let mut rows = Vec::new();
                if let Some(id) = pinned_id {
                    let owner = resolve_pinned_owner(&roots, &id)?;
                    if let Some(owner_root) = &owner {
                        let catalog =
                            crate::session::catalog(owner_root).map_err(Failure::unavailable)?;
                        for entry in catalog {
                            if entry.id != id {
                                continue;
                            }
                            let state = match entries.get(&entry.id) {
                                Some(e) if !e.sender.is_closed() => "resident",
                                Some(_) => "exited",
                                None => "restorable",
                            };
                            rows.push(object([
                                ("session", entry.id.into()),
                                ("root", owner_root.to_string_lossy().into_owned().into()),
                                ("title", entry.title.into()),
                                ("preview", entry.preview.into()),
                                ("state", state.into()),
                            ]));
                        }
                    }
                    if rows.is_empty()
                        && let Some(entry) = entries.get(&id)
                    {
                        rows.push(object([
                            ("session", id.clone().into()),
                            ("root", entry.root.to_string_lossy().into_owned().into()),
                            (
                                "state",
                                if entry.sender.is_closed() {
                                    "exited"
                                } else {
                                    "resident"
                                }
                                .into(),
                            ),
                        ]));
                    }
                    if rows.is_empty()
                        && let Some(root) = owner.as_ref().or_else(|| roots.first())
                    {
                        rows.push(object([
                            ("session", id.into()),
                            ("root", root.to_string_lossy().into_owned().into()),
                            ("state", "new".into()),
                        ]));
                    }
                    return Ok::<_, Failure>(rows);
                }
                for root in &roots {
                    let catalog = crate::session::catalog(root).map_err(Failure::unavailable)?;
                    for entry in catalog {
                        let state = match entries.get(&entry.id) {
                            Some(e) if !e.sender.is_closed() => "resident",
                            _ => "restorable",
                        };
                        rows.push(object([
                            ("session", entry.id.into()),
                            ("root", root.to_string_lossy().into_owned().into()),
                            ("title", entry.title.into()),
                            ("preview", entry.preview.into()),
                            ("state", state.into()),
                        ]));
                    }
                }
                for (id, entry) in entries {
                    if !rows.iter().any(|row| row["session"] == id) {
                        rows.push(object([
                            ("session", id.into()),
                            ("root", entry.root.to_string_lossy().into_owned().into()),
                            (
                                "state",
                                if entry.sender.is_closed() {
                                    "exited"
                                } else {
                                    "resident"
                                }
                                .into(),
                            ),
                        ]));
                    }
                }
                Ok::<_, Failure>(rows)
            })
            .await
            .map_err(|_| Failure::unavailable("catalog task failed"))??;
            Ok(Json(object([("sessions", rows.into())])))
        }
        Request::Create {
            root,
            session,
            force,
        } => {
            let root = root
                .canonicalize()
                .map_err(|_| Failure::root("project is not registered"))?;
            if !gateway.roots.contains(&root) {
                return Err(Failure::root("project is not registered"));
            }
            gateway.reclaim_exited().await;
            let (id, check_workspace, pinned) = if let Some(pinned_id) = &gateway.pinned_session {
                if let Some(requested) = &session
                    && requested != pinned_id
                {
                    return Err(Failure::bad(format!(
                        "gateway is pinned to session {pinned_id}; other session ids are not allowed"
                    )));
                }
                (pinned_id.clone(), true, true)
            } else {
                let check = session.is_some();
                (session.unwrap_or_else(crate::session::new_id), check, false)
            };
            let mut restore = false;
            if check_workspace {
                let entries = gateway.sessions.lock().await;
                if let Some(entry) = entries.get(&id).filter(|e| !e.sender.is_closed()) {
                    if entry.root != root {
                        return Err(Failure::root("session belongs to another project"));
                    }
                    return Ok(Json(object([
                        ("session", id.into()),
                        ("root", root.to_string_lossy().into_owned().into()),
                        ("state", "resident".into()),
                    ])));
                }
                drop(entries);
                if pinned {
                    if let Some(owner) = resolve_pinned_owner(&gateway.roots, &id)? {
                        if owner != root {
                            return Err(Failure::root("session belongs to another project"));
                        }
                        restore = true;
                    }
                } else {
                    let belongs =
                        crate::session::belongs_to_workspace(&root, &id).map_err(Failure::bad)?;
                    if !belongs {
                        return Err(Failure::root("session does not belong to this project"));
                    }
                    restore = true;
                }
            }
            let mut entries = gateway.sessions.lock().await;
            if gateway.stopping.load(Ordering::Acquire) {
                return Err(Failure::unavailable("gateway is stopping"));
            }
            if let Some(entry) = entries.get(&id).filter(|e| !e.sender.is_closed()) {
                if entry.root != root {
                    return Err(Failure::root("session belongs to another project"));
                }
            } else {
                let entry = spawn(
                    &root,
                    &id,
                    restore,
                    force,
                    pinned,
                    gateway.client_request_timeout,
                )
                .map_err(|error| Failure::unavailable(error.to_string()))?;
                let replaced = entries.insert(id.clone(), entry);
                drop(entries);
                drop(replaced);
            }
            Ok(Json(object([
                ("session", id.into()),
                ("root", root.to_string_lossy().into_owned().into()),
                ("state", "resident".into()),
            ])))
        }
        request => {
            let id = match &request {
                Request::Attach { session, .. }
                | Request::Poll { session, .. }
                | Request::Send { session, .. }
                | Request::Detach { session, .. } => session,
                _ => return Err(Failure::bad("invalid operation")),
            };
            if let Some(pinned_id) = &gateway.pinned_session
                && id != pinned_id
            {
                return Err(Failure::bad(format!(
                    "gateway is pinned to session {pinned_id}; other session ids are not allowed"
                )));
            }
            let entry = gateway
                .sessions
                .lock()
                .await
                .get(id)
                .cloned()
                .ok_or_else(|| {
                    Failure(
                        StatusCode::NOT_FOUND,
                        "session is not resident; create with session id to restore".into(),
                        "session_unavailable",
                    )
                })?;
            let (reply, result) = oneshot::channel();
            entry
                .sender
                .send(Envelope { request, reply })
                .await
                .map_err(|_| Failure::unavailable("child exited; restore its transcript"))?;
            result
                .await
                .map_err(|_| Failure::unavailable("child exited; restore its transcript"))?
                .map(Json)
        }
    }
}
struct CommittedOwner {
    id: String,
    recovery_id: Option<String>,
    recovery_attempt: Option<u64>,
}
struct Attachment {
    id: String,
    touched: Instant,
    next: u64,
    events: VecDeque<(u64, Value)>,
    bytes: usize,
    // Startup-reserved relay requests are bounded by MAX_CLIENT_REQUESTS and
    // excluded from live queue admission until polled so they cannot exhaust
    // headroom needed for ordinary updates during a nearly full replay.
    reserved: HashMap<u64, usize>,
    reserved_bytes: usize,
    live: bool,
    closing: bool,
    overflowed: bool,
}
impl Attachment {
    fn new(id: String) -> Self {
        Self {
            id,
            touched: Instant::now(),
            next: 0,
            events: VecDeque::new(),
            bytes: 0,
            reserved: HashMap::new(),
            reserved_bytes: 0,
            live: false,
            closing: false,
            overflowed: false,
        }
    }
    fn live_events(&self) -> usize {
        self.events.len().saturating_sub(self.reserved.len())
    }
    fn live_bytes(&self) -> usize {
        self.bytes.saturating_sub(self.reserved_bytes)
    }
    fn push(&mut self, message: Value) -> bool {
        let bytes = message.to_string().len();
        if self.live_events() >= MAX_QUEUE || self.live_bytes() + bytes > MAX_REPLAY {
            return false;
        }
        self.bytes += bytes;
        self.next += 1;
        self.events.push_back((self.next, message));
        true
    }
    fn push_reserved(&mut self, message: Value) {
        let bytes = message.to_string().len();
        self.bytes += bytes;
        self.next += 1;
        self.reserved.insert(self.next, bytes);
        self.reserved_bytes += bytes;
        self.events.push_back((self.next, message));
    }
    fn poll(&mut self, cursor: u64) -> Result<(Vec<Value>, bool), Failure> {
        if cursor > self.next {
            return Err(Failure::bad("invalid event cursor"));
        }
        while self
            .events
            .front()
            .is_some_and(|(sequence, _)| *sequence <= cursor)
        {
            if let Some((sequence, message)) = self.events.pop_front() {
                self.bytes -= message.to_string().len();
                if let Some(res_bytes) = self.reserved.remove(&sequence) {
                    self.reserved_bytes = self.reserved_bytes.saturating_sub(res_bytes);
                }
            }
        }
        let events: Vec<_> = self
            .events
            .iter()
            .take(128)
            .map(|(sequence, message)| {
                object([("cursor", (*sequence).into()), ("message", message.clone())])
            })
            .collect();
        Ok((events, self.events.len() <= 128))
    }
}
struct Pending {
    attachment: String,
    original: Value,
    method: String,
    explicit_delivery: bool,
    withdrawal_pending: bool,
    // In pinned mode, detached attachments leave held prompts pending without
    // consuming the shared active cap; retries with the same key re-parent them.
    orphaned: bool,
    idempotency_key: Option<String>,
    // The caller's policy, independent of full internal child cache seeding.
    replay: ReplayMode,
}
struct WaitingStartup {
    attachment: String,
    request_id: Value,
    replay: ReplayMode,
}
struct PreparedStartup {
    messages: Vec<Value>,
    pending_requests: Vec<(String, Value)>,
}
struct PendingClientRequest {
    seq: u64,
    child_id: Value,
    method: String,
    params: Value,
    targets: HashSet<String>,
    deadline: Instant,
    // True once any target failed with a non-(-32601) error; prevents treating
    // remaining -32601 declines as "no attachment supports this".
    had_client_error: bool,
    // True once any target detached without answering (e.g. mid-reload or
    // controller replacement); keeps the request pending until timeout even if
    // remaining targets reply -32601.
    had_detached_target: bool,
    // Buffered child-bound JSON-RPC reply when child stdin is backpressured.
    resolved_reply: Option<(Value, Option<Arc<agent_client_protocol::ChargedFrame>>)>,
}
enum RetireMode {
    Remove,
    Overflow,
    Closing,
}
struct PinnedState {
    attachments: HashMap<String, Attachment>,
    startup_driver: Option<String>,
    waiting_startups: Vec<WaitingStartup>,
}
impl PinnedState {
    fn new() -> Self {
        Self {
            attachments: HashMap::new(),
            startup_driver: None,
            waiting_startups: Vec::new(),
        }
    }
}
struct Actor {
    id: String,
    root: PathBuf,
    restore: bool,
    // Terminal after any standard session/close response: an error may mean
    // cleanup partially completed, so never reopen a half-closed child.
    closed: bool,
    attachment: Option<Attachment>,
    // Survives detach, expiry and replay overflow; only a committed claim replaces it.
    committed_owner: Option<CommittedOwner>,
    // Present only in `--pinned-session` mode; default single-controller mode leaves this None.
    pinned: Option<PinnedState>,
    client_request_timeout: Duration,
    next_relay_id: u64,
    client_requests: HashMap<String, PendingClientRequest>,
    // Bounded deferred child replies (e.g. immediate relay rejections when child
    // stdin is temporarily full) so transient saturation never stops the child.
    deferred_child_replies: VecDeque<Value>,
    serial: u64,
    pending: HashMap<u64, Pending>,
    initialized: Option<Value>,
    session_result: Option<Value>,
    // Native child sessions start idle; only lifecycle notifications change this.
    // Independent of bounded transcript retention, never inferred from text.
    state: Value,
    journal: VecDeque<Value>,
    journal_bytes: usize,
    journal_base_seq: u64,
    current_turn_start: Option<u64>,
    replay_complete: bool,
}
impl Actor {
    fn new(
        id: String,
        root: PathBuf,
        restore: bool,
        pinned: bool,
        client_request_timeout: Duration,
    ) -> Self {
        Self {
            id,
            root,
            restore,
            closed: false,
            attachment: None,
            committed_owner: None,
            pinned: pinned.then(PinnedState::new),
            client_request_timeout,
            next_relay_id: 0,
            client_requests: HashMap::new(),
            deferred_child_replies: VecDeque::new(),
            serial: 0,
            pending: HashMap::new(),
            initialized: None,
            session_result: None,
            state: object([
                ("sessionUpdate", "state_update".into()),
                ("state", "idle".into()),
            ]),
            journal: VecDeque::new(),
            journal_bytes: 0,
            journal_base_seq: 0,
            current_turn_start: None,
            replay_complete: true,
        }
    }
}
fn spawn(
    root: &Path,
    id: &str,
    restore: bool,
    force: bool,
    pinned: bool,
    client_request_timeout: Duration,
) -> io::Result<Entry> {
    let mut command = tokio::process::Command::new(std::env::current_exe()?);
    command
        .args(["acp", "--protocol-version", "2", "--root"])
        .arg(root)
        .arg("--session-id")
        .arg(id)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    if restore {
        command.arg("--resume");
        if force {
            command.arg("--force");
        }
    }
    let child = command.spawn()?;
    let actor = Actor::new(
        id.to_owned(),
        root.to_owned(),
        restore,
        pinned,
        client_request_timeout,
    );
    let (sender, receiver) = mpsc::channel(32);
    let (completion, stopped) = watch::channel(());
    tokio::spawn(async move {
        actor.run(child, receiver).await;
        drop(completion);
    });
    Ok(Entry {
        root: root.to_owned(),
        sender,
        stopped,
    })
}
impl Actor {
    // All attachment, replay, and request-id writers are confined to this task.
    // No request future owns Child. Enqueued commands settle even when their
    // HTTP response is dropped. A transport failure isolates this actor; there
    // is no restart-and-retry of an ambiguously submitted prompt.
    async fn run(
        mut self,
        mut child: tokio::process::Child,
        mut commands: mpsc::Receiver<Envelope>,
    ) {
        let Some(mut stdin) = child.stdin.take() else {
            return;
        };
        let Some(stdout) = child.stdout.take() else {
            return;
        };
        // Drain stdout independently of a bounded stdin writer to avoid pipe
        // backpressure deadlocks. JoinSet aborts the writer on actor unwind/drop.
        let (writes, mut queued) = mpsc::channel::<ChildWrite>(16);
        let mut writer = tokio::task::JoinSet::new();
        writer.spawn(async move {
            while let Some(message) = queued.recv().await {
                message.write_to(&mut stdin).await?;
                drop(message);
            }
            Ok::<_, io::Error>(())
        });
        let mut lines = framing::Lines::new(stdout);
        loop {
            self.expire_elapsed_client_requests();
            let withdrawal = self.next_withdrawal();
            let has_deferred_reply = !self.deferred_child_replies.is_empty();
            let ready_client_reply = if withdrawal.is_none() && !has_deferred_reply {
                self.next_ready_client_reply()
            } else {
                None
            };
            let next_deadline = self.next_deadline();
            let needs_write =
                withdrawal.is_some() || has_deferred_reply || ready_client_reply.is_some();
            let read_stdout = self.deferred_child_replies.len() < MAX_DEFERRED_CHILD_REPLIES;
            enum LoopEvent {
                Command(Option<Envelope>),
                Deadline,
                Line(io::Result<Option<String>>),
                Exit,
            }
            let event = {
                let write_permit = std::pin::pin!(async {
                    if needs_write {
                        writes.reserve().await
                    } else {
                        std::future::pending().await
                    }
                });
                let deadline_wait = std::pin::pin!(async {
                    if let Some(deadline) = next_deadline {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                });
                let command = std::pin::pin!(commands.recv());
                let line = std::pin::pin!(async {
                    if read_stdout {
                        lines.next_line().await
                    } else {
                        std::future::pending().await
                    }
                });
                let exited = std::pin::pin!(child.wait());
                let written = std::pin::pin!(writer.join_next());
                let io = std::pin::pin!(select(line, select(exited, written)));
                let work = std::pin::pin!(select(command, select(deadline_wait, io)));
                match select(write_permit, work).await {
                    Either::Left((permit, _)) => {
                        let Ok(permit) = permit else {
                            break;
                        };
                        if let Some(id) = withdrawal {
                            self.send_withdrawal(id, permit);
                        } else if let Some(reply) = self.deferred_child_replies.pop_front() {
                            permit.send(ChildWrite {
                                withdrawals: Vec::new(),
                                message: reply,
                                _charge: None,
                            });
                        } else if let Some(relay_id) = ready_client_reply {
                            self.flush_client_request_reply(&relay_id, permit);
                        }
                        continue;
                    }
                    Either::Right((Either::Left((command, _)), _)) => LoopEvent::Command(command),
                    Either::Right((Either::Right((Either::Left(((), _)), _)), _)) => {
                        LoopEvent::Deadline
                    }
                    Either::Right((
                        Either::Right((Either::Right((Either::Left((line, _)), _)), _)),
                        _,
                    )) => LoopEvent::Line(line),
                    Either::Right((
                        Either::Right((Either::Right((Either::Right(_), _)), _)),
                        _,
                    )) => LoopEvent::Exit,
                }
            };
            match event {
                LoopEvent::Deadline => {
                    // Settle expired relays before draining commands so late
                    // post-deadline answers cannot win even while stdin is full.
                    self.expire_elapsed_client_requests();
                    // Drain ready commands (such as a queued Poll after a process pause)
                    // before reaping attachments whose lease appears elapsed.
                    let mut stop_loop = false;
                    while let Ok(command) = commands.try_recv() {
                        if matches!(command.request, Request::Shutdown) {
                            stop_loop = true;
                            break;
                        }
                        let result = self.command(command.request, &writes);
                        let failed = result
                            .as_ref()
                            .is_err_and(|e| e.0 == StatusCode::BAD_GATEWAY);
                        let _ = command.reply.send(result);
                        if failed || self.closed {
                            stop_loop = true;
                            break;
                        }
                    }
                    if stop_loop {
                        break;
                    }
                    self.reap_expired_pinned_attachments();
                    continue;
                }
                LoopEvent::Command(command) => {
                    let Some(command) = command else {
                        break;
                    };
                    if matches!(command.request, Request::Shutdown) {
                        break;
                    }
                    let result = self.command(command.request, &writes);
                    let failed = result
                        .as_ref()
                        .is_err_and(|e| e.0 == StatusCode::BAD_GATEWAY);
                    let _ = command.reply.send(result);
                    if failed {
                        break;
                    }
                }
                LoopEvent::Line(line) => match line {
                    Ok(Some(line)) => match serde_json::from_str::<Value>(&line) {
                        Ok(message) => {
                            if let Some(reply) = self.output(message)
                                && !self.enqueue_immediate_child_reply(reply, &writes)
                            {
                                break;
                            }
                        }
                        Err(_) => break,
                    },
                    _ => break,
                },
                LoopEvent::Exit => break,
            }
            if self.closed {
                break;
            }
        }
        // Cancel any pending relayed requests for live targets when the child exits.
        let cancelled_relays = self.cancel_all_relayed_client_requests();
        // EOF permits ACP's normal session cleanup to release transcript locks.
        // Abort the writer (including a stalled write) to close stdin, then drain
        // stdout concurrently with waiting: final notifications must not fill a
        // pipe and prevent the child from exiting. Hard kill is a bounded fallback.
        writer.shutdown().await;
        let mut stopping = false;
        let cleaned = {
            let cleanup = tokio::time::timeout(Duration::from_secs(10), async {
                let drain = async { while matches!(lines.next_line().await, Ok(Some(_))) {} };
                let _ = futures_util::future::join(child.wait(), drain).await;
            });
            let mut cleanup = std::pin::pin!(cleanup);
            loop {
                // Do not let process teardown consume the HTTP output deadline
                // or block unrelated multiplexed controllers. Terminal output
                // stays private until teardown has finished.
                match select(cleanup.as_mut(), std::pin::pin!(commands.recv())).await {
                    Either::Left((result, _)) => break result.is_ok(),
                    Either::Right((Some(command), _)) => {
                        if matches!(command.request, Request::Shutdown) {
                            stopping = true;
                            let _ = command.reply.send(Ok(object([])));
                            continue;
                        }
                        let poll = matches!(command.request, Request::Poll { .. });
                        let has_exit_drain = poll
                            && !stopping
                            && cancelled_relays
                            && self.has_queued_attachment_events();
                        let result = if self.closed {
                            self.command(command.request, &writes)
                        } else if has_exit_drain {
                            Ok(object([]))
                        } else {
                            Err(Failure::unavailable("child exited; restore its transcript"))
                        }
                        .map(|result| {
                            if poll {
                                object([
                                    ("events", Value::Array(Vec::new())),
                                    ("closed", false.into()),
                                ])
                            } else {
                                result
                            }
                        });
                        let _ = command.reply.send(result);
                    }
                    Either::Right((None, _)) => break cleanup.await.is_ok(),
                }
            }
        };
        if !cleaned {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
        if self.closed && !stopping && self.attachment.is_some() {
            // Child cleanup precedes delivery of the close response. Keep only
            // bounded response history for one lease, even if the client vanished.
            let drain = async {
                while let Some(command) = commands.recv().await {
                    if matches!(command.request, Request::Shutdown) {
                        break;
                    }
                    let result = self.command(command.request, &writes);
                    let _ = command.reply.send(result);
                    if self.attachment.is_none() {
                        break;
                    }
                }
            };
            let _ = tokio::time::timeout(LEASE, drain).await;
        } else if !stopping && cancelled_relays && self.has_queued_attachment_events() {
            // Briefly drain queued terminal notifications (such as $/cancel_request
            // for relayed requests) before reporting child exit to live attachments.
            let drain = async {
                while let Some(command) = commands.recv().await {
                    if matches!(command.request, Request::Shutdown) {
                        break;
                    }
                    let result = self.drain_exited(command.request);
                    let _ = command.reply.send(result);
                    if !self.has_queued_attachment_events() {
                        break;
                    }
                }
            };
            let _ = tokio::time::timeout(Duration::from_secs(2), drain).await;
        }
    }
    fn emit(&mut self, message: Value) {
        if let Some(attachment) = &mut self.attachment
            && !attachment.push(message)
        {
            let retired = self.attachment.take().map(|attachment| attachment.id);
            if let Some(id) = retired {
                self.mark_withdrawals(&id);
                self.mark_target_detached(&id);
            }
        }
    }
    fn live_attachment_ids(&self) -> Vec<String> {
        if let Some(pinned) = &self.pinned {
            pinned
                .attachments
                .values()
                .filter(|a| a.live && !a.closing && !a.overflowed)
                .map(|a| a.id.clone())
                .collect()
        } else {
            self.attachment
                .as_ref()
                .filter(|a| a.live && a.touched.elapsed() < LEASE)
                .map(|a| a.id.clone())
                .into_iter()
                .collect()
        }
    }
    fn has_queued_attachment_events(&self) -> bool {
        if let Some(pinned) = &self.pinned {
            pinned.attachments.values().any(|a| !a.events.is_empty())
        } else {
            self.attachment
                .as_ref()
                .is_some_and(|a| !a.events.is_empty())
        }
    }
    fn push_to_attachment(&mut self, attachment_id: &str, message: Value) -> bool {
        if self.pinned.is_some() {
            return self.push_pinned_attachment(attachment_id, message);
        }
        if self
            .attachment
            .as_ref()
            .is_some_and(|a| a.id == attachment_id)
        {
            self.emit(message);
            return self.attachment.is_some();
        }
        false
    }
    fn mark_target_detached(&mut self, attachment_id: &str) {
        for request in self.client_requests.values_mut() {
            if request.targets.remove(attachment_id) {
                request.had_detached_target = true;
            }
        }
    }
    fn pending_request_messages(&self) -> Vec<(String, Value)> {
        let now = Instant::now();
        let mut items: Vec<_> = self
            .client_requests
            .iter()
            .filter(|(_, req)| req.resolved_reply.is_none() && req.deadline > now)
            .map(|(relay_id, req)| {
                (
                    req.seq,
                    relay_id.clone(),
                    object([
                        ("jsonrpc", "2.0".into()),
                        ("id", relay_id.clone().into()),
                        ("method", req.method.clone().into()),
                        ("params", req.params.clone()),
                    ]),
                )
            })
            .collect();
        items.sort_by_key(|(seq, _, _)| *seq);
        items
            .into_iter()
            .map(|(_, relay_id, message)| (relay_id, message))
            .collect()
    }
    fn push_pinned_attachment(&mut self, attachment_id: &str, message: Value) -> bool {
        let Some(pinned) = &mut self.pinned else {
            return false;
        };
        let overflowed = if let Some(attachment) = pinned.attachments.get_mut(attachment_id) {
            if attachment.overflowed {
                return false;
            }
            !attachment.push(message)
        } else {
            return false;
        };
        if overflowed {
            self.retire_pinned_attachment(attachment_id, RetireMode::Overflow);
            return false;
        }
        true
    }
    fn retire_pinned_attachment(&mut self, attachment_id: &str, mode: RetireMode) {
        let mut failed_waiters = Vec::new();
        for pending in self.pending.values_mut() {
            if pending.attachment == attachment_id {
                pending.orphaned = true;
            }
        }
        self.mark_target_detached(attachment_id);
        if let Some(pinned) = &mut self.pinned {
            pinned
                .waiting_startups
                .retain(|waiter| waiter.attachment != attachment_id);
            if pinned.startup_driver.as_deref() == Some(attachment_id) {
                pinned.startup_driver = None;
                let startup_sent = self
                    .pending
                    .values()
                    .any(|p| matches!(p.method.as_str(), "session/new" | "session/resume"));
                if self.session_result.is_none() && !startup_sent {
                    failed_waiters = std::mem::take(&mut pinned.waiting_startups);
                }
            }
            match mode {
                RetireMode::Remove => {
                    pinned.attachments.remove(attachment_id);
                }
                RetireMode::Overflow => {
                    if let Some(attachment) = pinned.attachments.get_mut(attachment_id) {
                        attachment.events.clear();
                        attachment.bytes = 0;
                        attachment.reserved.clear();
                        attachment.reserved_bytes = 0;
                        attachment.live = false;
                        attachment.closing = false;
                        attachment.overflowed = true;
                        attachment.touched = Instant::now();
                    }
                }
                RetireMode::Closing => {
                    if let Some(attachment) = pinned.attachments.get_mut(attachment_id) {
                        attachment.live = false;
                        attachment.closing = true;
                    }
                }
            }
        }
        for waiter in failed_waiters {
            self.push_startup_error(
                &waiter.attachment,
                waiter.request_id,
                object([
                    ("code", (-32000).into()),
                    ("message", "session startup interrupted; retry".into()),
                    ("data", Failure::unavailable("startup interrupted").data()),
                ]),
            );
        }
    }
    fn reap_expired_pinned_attachments(&mut self) {
        let now = Instant::now();
        let expired: Vec<String> = self
            .pinned
            .as_ref()
            .map(|pinned| {
                pinned
                    .attachments
                    .values()
                    .filter(|a| a.touched + LEASE <= now)
                    .map(|a| a.id.clone())
                    .collect()
            })
            .unwrap_or_default();
        for id in expired {
            self.retire_pinned_attachment(&id, RetireMode::Remove);
        }
    }
    fn drain_exited(&mut self, request: Request) -> ResultValue {
        match request {
            Request::Detach { attachment, .. } => {
                if let Some(pinned) = &mut self.pinned {
                    pinned.attachments.remove(&attachment);
                } else if self.attachment.as_ref().is_some_and(|a| a.id == attachment) {
                    self.attachment = None;
                }
                Ok(object([]))
            }
            Request::Poll {
                attachment, cursor, ..
            } => {
                let entry = if let Some(pinned) = &mut self.pinned {
                    let Some(entry) = pinned.attachments.get_mut(&attachment) else {
                        return Err(Failure::unavailable("child exited; restore its transcript"));
                    };
                    if entry.overflowed {
                        pinned.attachments.remove(&attachment);
                        return Err(Failure(
                            StatusCode::CONFLICT,
                            "attachment queue overflowed; reconnect".into(),
                            "queue_overflow",
                        ));
                    }
                    entry
                } else {
                    let Some(entry) = self.attachment.as_mut().filter(|a| a.id == attachment)
                    else {
                        return Err(Failure::unavailable("child exited; restore its transcript"));
                    };
                    entry
                };
                let (events, _) = entry.poll(cursor)?;
                if events.is_empty() {
                    if let Some(pinned) = &mut self.pinned {
                        pinned.attachments.remove(&attachment);
                    } else {
                        self.attachment = None;
                    }
                    return Err(Failure::unavailable("child exited; restore its transcript"));
                }
                Ok(object([
                    ("closed", false.into()),
                    ("events", events.into()),
                ]))
            }
            _ => Err(Failure::unavailable("child exited; restore its transcript")),
        }
    }
    fn active_attachment(&self, attachment_id: &str) -> Option<&Attachment> {
        if let Some(pinned) = &self.pinned {
            pinned
                .attachments
                .get(attachment_id)
                .filter(|a| !a.closing && !a.overflowed)
        } else {
            self.attachment.as_ref().filter(|a| a.id == attachment_id)
        }
    }
    fn active_attachment_mut(&mut self, attachment_id: &str) -> Option<&mut Attachment> {
        if let Some(pinned) = &mut self.pinned {
            pinned
                .attachments
                .get_mut(attachment_id)
                .filter(|a| !a.closing && !a.overflowed)
        } else {
            self.attachment.as_mut().filter(|a| a.id == attachment_id)
        }
    }
    fn push_startup_error(&mut self, attachment_id: &str, request_id: Value, error: Value) {
        if self.active_attachment(attachment_id).is_none() {
            return;
        }
        let message = object([
            ("jsonrpc", "2.0".into()),
            ("id", request_id),
            ("error", error),
        ]);
        if self.push_to_attachment(attachment_id, message)
            && self.pinned.is_some()
            && let Some(attachment) = self.active_attachment_mut(attachment_id)
        {
            attachment.live = false;
            attachment.closing = true;
        }
    }
    fn remember(&mut self, message: Value) -> u64 {
        let seq = self.journal_base_seq + self.journal.len() as u64;
        self.journal_bytes += message.to_string().len();
        self.journal.push_back(message);
        while self.journal_bytes > MAX_REPLAY || self.journal.len() > MAX_QUEUE - 3 {
            if let Some(old) = self.journal.pop_front() {
                self.journal_bytes -= old.to_string().len();
                self.journal_base_seq += 1;
            }
            self.replay_complete = false;
        }
        seq
    }
    fn expire_elapsed_client_requests(&mut self) {
        let now = Instant::now();
        let expired: Vec<String> = self
            .client_requests
            .iter()
            .filter(|(_, req)| req.resolved_reply.is_none() && req.deadline <= now)
            .map(|(relay_id, _)| relay_id.clone())
            .collect();
        for relay_id in expired {
            let targets = if let Some(req) = self.client_requests.get_mut(&relay_id) {
                req.resolved_reply = Some((
                    incoming_transport_closed_reply(req.child_id.clone(), &req.method),
                    None,
                ));
                std::mem::take(&mut req.targets)
            } else {
                continue;
            };
            let cancel = cancel_request_message(Value::String(relay_id));
            for target in targets {
                self.push_to_attachment(&target, cancel.clone());
            }
        }
    }
    fn enqueue_immediate_child_reply(
        &mut self,
        reply: Value,
        writes: &mpsc::Sender<ChildWrite>,
    ) -> bool {
        if writes.is_closed() {
            return false;
        }
        if self.deferred_child_replies.is_empty() {
            match writes.try_send(ChildWrite {
                withdrawals: Vec::new(),
                message: reply,
                _charge: None,
            }) {
                Ok(()) => return true,
                Err(mpsc::error::TrySendError::Full(write)) => {
                    self.deferred_child_replies.push_back(write.message);
                    return true;
                }
                Err(mpsc::error::TrySendError::Closed(_)) => return false,
            }
        }
        self.deferred_child_replies.push_back(reply);
        true
    }
    fn next_ready_client_reply(&self) -> Option<String> {
        let now = Instant::now();
        self.client_requests
            .iter()
            .filter(|(_, req)| req.resolved_reply.is_some() || req.deadline <= now)
            .min_by_key(|(_, req)| (req.resolved_reply.is_none(), req.deadline, req.seq))
            .map(|(relay_id, _)| relay_id.clone())
    }
    fn next_deadline(&self) -> Option<Instant> {
        let request_deadline = self
            .client_requests
            .values()
            .filter(|req| req.resolved_reply.is_none())
            .map(|req| req.deadline)
            .min();
        let lease_deadline = self
            .pinned
            .as_ref()
            .and_then(|pinned| pinned.attachments.values().map(|a| a.touched + LEASE).min());
        match (request_deadline, lease_deadline) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }
    fn flush_client_request_reply(&mut self, relay_id: &str, permit: mpsc::Permit<'_, ChildWrite>) {
        self.expire_elapsed_client_requests();
        let Some(req) = self.client_requests.remove(relay_id) else {
            return;
        };
        if let Some((message, charge)) = req.resolved_reply {
            permit.send(ChildWrite {
                withdrawals: Vec::new(),
                message,
                _charge: charge,
            });
            return;
        }
        permit.send(ChildWrite {
            withdrawals: Vec::new(),
            message: incoming_transport_closed_reply(req.child_id, &req.method),
            _charge: None,
        });
        let cancel = cancel_request_message(Value::String(relay_id.to_owned()));
        for target in req.targets {
            self.push_to_attachment(&target, cancel.clone());
        }
    }
    fn cancel_all_relayed_client_requests(&mut self) -> bool {
        let drained = std::mem::take(&mut self.client_requests);
        let mut notified = false;
        for (relay_id, req) in drained {
            if req.resolved_reply.is_some() {
                continue;
            }
            let cancel = cancel_request_message(Value::String(relay_id));
            for target in req.targets {
                notified |= self.push_to_attachment(&target, cancel.clone());
            }
        }
        notified
    }
    fn relay_client_request(
        &mut self,
        child_id: Value,
        method: String,
        params: Value,
    ) -> Option<Value> {
        let no_services = || {
            object([
                ("jsonrpc", "2.0".into()),
                ("id", child_id.clone()),
                (
                    "error",
                    object([
                        ("code", (-32601).into()),
                        ("message", "gateway has no client-side services".into()),
                    ]),
                ),
            ])
        };
        let live_targets = self.live_attachment_ids();
        if live_targets.is_empty() {
            return Some(no_services());
        }
        if self.client_requests.len() >= MAX_CLIENT_REQUESTS {
            return Some(object([
                ("jsonrpc", "2.0".into()),
                ("id", child_id),
                (
                    "error",
                    object([
                        ("code", (-32603).into()),
                        ("message", "too many pending relayed client requests".into()),
                    ]),
                ),
            ]));
        }
        let Some(seq) = self.next_relay_id.checked_add(1) else {
            return Some(no_services());
        };
        self.next_relay_id = seq;
        let relay_id = format!("kit-gw-req-{seq}");
        let timeout = self.client_request_timeout;
        let relayed = object([
            ("jsonrpc", "2.0".into()),
            ("id", relay_id.clone().into()),
            ("method", method.clone().into()),
            ("params", params.clone()),
        ]);
        let mut delivered = HashSet::new();
        for target in live_targets {
            if self.push_to_attachment(&target, relayed.clone()) {
                delivered.insert(target);
            }
        }
        if delivered.is_empty() {
            return Some(no_services());
        }
        self.client_requests.insert(
            relay_id,
            PendingClientRequest {
                seq,
                child_id,
                method,
                params,
                targets: delivered,
                deadline: Instant::now() + timeout,
                had_client_error: false,
                had_detached_target: false,
                resolved_reply: None,
            },
        );
        None
    }
    fn cancel_relayed_client_request(&mut self, child_request_id: &Value) {
        let Some(relay_id) = self.client_requests.iter().find_map(|(relay_id, req)| {
            (req.resolved_reply.is_none() && &req.child_id == child_request_id)
                .then(|| relay_id.clone())
        }) else {
            return;
        };
        let Some(req) = self.client_requests.remove(&relay_id) else {
            return;
        };
        let cancel = cancel_request_message(Value::String(relay_id));
        for target in req.targets {
            self.push_to_attachment(&target, cancel.clone());
        }
    }
    fn prepare_startup(
        &self,
        attachment_id: &str,
        existing_events: usize,
        existing_bytes: usize,
        result: Value,
        request_id: Value,
        replay: &ReplayMode,
    ) -> Result<PreparedStartup, Failure> {
        let pending_requests = self.pending_request_messages();
        let pending_bytes: usize = pending_requests
            .iter()
            .map(|(_, m)| m.to_string().len())
            .sum();
        let (reserved_events, reserved_bytes) = if matches!(replay, ReplayMode::CurrentTurn) {
            (
                existing_events.saturating_add(pending_requests.len()),
                existing_bytes.saturating_add(pending_bytes),
            )
        } else {
            (0, 0)
        };
        let messages = self.startup_messages(
            result,
            request_id,
            replay,
            attachment_id,
            reserved_events,
            reserved_bytes,
        )?;
        let history_count = existing_events + messages.len();
        let history_bytes: usize =
            existing_bytes + messages.iter().map(|m| m.to_string().len()).sum::<usize>();
        if history_count > MAX_QUEUE || history_bytes > MAX_REPLAY {
            return Err(Failure::replay(
                "session snapshot exceeds the gateway limit",
            ));
        }
        Ok(PreparedStartup {
            messages,
            pending_requests,
        })
    }
    fn apply_startup(&mut self, attachment_id: &str, prepared: PreparedStartup) {
        for update in prepared.messages {
            self.push_to_attachment(attachment_id, update);
        }
        for (relay_id, req_msg) in prepared.pending_requests {
            if let Some(attachment) = self.active_attachment_mut(attachment_id) {
                attachment.push_reserved(req_msg);
                if let Some(req) = self.client_requests.get_mut(&relay_id) {
                    req.targets.insert(attachment_id.to_owned());
                }
            }
        }
        if let Some(attachment) = self.active_attachment_mut(attachment_id) {
            attachment.live = true;
        }
    }
    fn deliver_startup(
        &mut self,
        attachment_id: &str,
        result: Value,
        request_id: Value,
        replay: &ReplayMode,
    ) {
        let Some((existing_events, existing_bytes)) = self
            .active_attachment(attachment_id)
            .map(|a| (a.live_events(), a.live_bytes()))
        else {
            return;
        };
        match self.prepare_startup(
            attachment_id,
            existing_events,
            existing_bytes,
            result,
            request_id.clone(),
            replay,
        ) {
            Ok(prepared) => {
                self.apply_startup(attachment_id, prepared);
            }
            Err(error) => {
                self.push_startup_error(
                    attachment_id,
                    request_id,
                    object([
                        ("code", error.jsonrpc_code().into()),
                        ("data", error.data()),
                        ("message", error.1.into()),
                    ]),
                );
            }
        }
    }
    fn output(&mut self, mut message: Value) -> Option<Value> {
        self.expire_elapsed_client_requests();
        if message.get("method").is_some() {
            if let Some(id) = message.get("id").cloned() {
                let method = message["method"].as_str().unwrap_or_default().to_owned();
                let params = message.get("params").cloned().unwrap_or_else(|| object([]));
                return self.relay_client_request(id, method, params);
            }
            if message["method"] == "$/cancel_request" {
                if let Some(req_id) = message["params"].get("requestId").cloned() {
                    self.cancel_relayed_client_request(&req_id);
                }
                return None;
            }
            let was_idle = self.state["state"] == "idle";
            let is_session_update =
                message["method"] == "session/update" && message["params"]["sessionId"] == self.id;
            let update_kind = if is_session_update {
                message["params"]["update"]["sessionUpdate"]
                    .as_str()
                    .map(str::to_owned)
            } else {
                None
            };
            if update_kind.as_deref() == Some("state_update") {
                self.state = message["params"]["update"].clone();
            }
            if let Some(options) = message["params"]["update"].get("configOptions")
                && let Some(result) = &mut self.session_result
            {
                result["configOptions"] = options.clone();
            }
            let seq = self.remember(message.clone());
            match update_kind.as_deref() {
                Some("state_update")
                    if message["params"]["update"]["state"] == "running" && was_idle =>
                {
                    self.current_turn_start = Some(seq);
                }
                Some("user_message") if self.state["state"] == "idle" => {
                    self.current_turn_start = Some(seq);
                }
                _ => {}
            }
            if let Some(pinned) = &self.pinned {
                let targets: Vec<String> = pinned
                    .attachments
                    .values()
                    .filter(|a| a.live && !a.closing && !a.overflowed)
                    .map(|a| a.id.clone())
                    .collect();
                for target in targets {
                    self.push_pinned_attachment(&target, message.clone());
                }
            } else if self.attachment.as_ref().is_some_and(|a| a.live) {
                self.emit(message);
            }
        } else if let Some(id) = message["id"].as_u64()
            && let Some(pending) = self.pending.remove(&id)
        {
            if pending.method == "session/close" {
                self.closed = true;
            }
            if pending.method == "initialize"
                && let Some(capabilities) =
                    message["result"]["capabilities"]["session"].as_object_mut()
            {
                for name in ["delete", "fork", "list"] {
                    capabilities.remove(name);
                }
            }
            if let Some(result) = message.get("result") {
                match pending.method.as_str() {
                    "initialize" => self.initialized = Some(result.clone()),
                    "session/new" | "session/resume" => self.session_result = Some(result.clone()),
                    "session/set_config_option" => {
                        if let Some(options) = result.get("configOptions")
                            && let Some(snapshot) = &mut self.session_result
                        {
                            snapshot["configOptions"] = options.clone();
                        }
                    }
                    _ => (),
                }
            }
            if self.pinned.is_some() {
                let is_startup =
                    matches!(pending.method.as_str(), "session/new" | "session/resume");
                if is_startup {
                    let waiters = if let Some(pinned) = &mut self.pinned {
                        pinned.startup_driver = None;
                        std::mem::take(&mut pinned.waiting_startups)
                    } else {
                        Vec::new()
                    };
                    let recipients =
                        std::iter::once((pending.attachment, pending.original, pending.replay))
                            .chain(
                                waiters
                                    .into_iter()
                                    .map(|w| (w.attachment, w.request_id, w.replay)),
                            );
                    if let Some(result) = message.get("result").cloned() {
                        for (att, req_id, replay) in recipients {
                            self.deliver_startup(&att, result.clone(), req_id, &replay);
                        }
                    } else {
                        let error_obj = message.get("error").cloned().unwrap_or_else(|| {
                            object([
                                ("code", (-32000).into()),
                                ("message", "session startup failed".into()),
                            ])
                        });
                        for (att, req_id, _) in recipients {
                            self.push_startup_error(&att, req_id, error_obj.clone());
                        }
                    }
                } else if !pending.orphaned
                    && self.pinned.as_ref().is_some_and(|p| {
                        p.attachments
                            .get(&pending.attachment)
                            .is_some_and(|a| !a.closing && !a.overflowed)
                    })
                {
                    message["id"] = pending.original;
                    self.push_pinned_attachment(&pending.attachment, message);
                }
                return None;
            }
            if self
                .attachment
                .as_ref()
                .is_some_and(|a| a.id == pending.attachment)
            {
                if matches!(pending.method.as_str(), "session/new" | "session/resume")
                    && let Some(result) = message.get("result").cloned()
                {
                    self.deliver_startup(
                        &pending.attachment,
                        result,
                        pending.original,
                        &pending.replay,
                    );
                    return None;
                }
                message["id"] = pending.original;
                self.emit(message);
            }
        }
        None
    }
    fn startup_messages(
        &self,
        mut result: Value,
        id: Value,
        replay: &ReplayMode,
        attachment: &str,
        reserved_events: usize,
        reserved_bytes: usize,
    ) -> Result<Vec<Value>, Failure> {
        let (mut replay_events, history_available, mut replay_truncated): (
            VecDeque<Value>,
            bool,
            bool,
        ) = match replay {
            ReplayMode::None => (VecDeque::new(), false, false),
            ReplayMode::Start => {
                if !self.replay_complete {
                    return Err(Failure::replay("full live replay is unavailable"));
                }
                (self.journal.clone(), true, false)
            }
            ReplayMode::CurrentTurn => {
                if let Some(start_seq) = self.current_turn_start {
                    if start_seq < self.journal_base_seq {
                        (self.journal.clone(), true, true)
                    } else {
                        let offset = (start_seq - self.journal_base_seq) as usize;
                        (
                            self.journal.iter().skip(offset).cloned().collect(),
                            true,
                            false,
                        )
                    }
                } else {
                    (VecDeque::new(), true, false)
                }
            }
            ReplayMode::Message { message_id } => {
                let position = self.journal.iter().position(|entry| {
                    entry["method"] == "session/update"
                        && entry["params"]["sessionId"] == self.id
                        && entry["params"]["update"]["sessionUpdate"] == "user_message"
                        && entry["params"]["update"]["messageId"].as_str()
                            == Some(message_id.as_str())
                });
                let Some(position) = position else {
                    return Err(Failure::invalid_params(
                        "invalid or no longer retained ACP replay cursor",
                    ));
                };
                (
                    self.journal.iter().skip(position).cloned().collect(),
                    true,
                    false,
                )
            }
        };
        let options = result
            .get("configOptions")
            .cloned()
            .unwrap_or_else(|| Value::Array(Vec::new()));
        let mut snapshots = Vec::with_capacity(3);
        for update in [
            object([
                ("sessionUpdate", "config_option_update".into()),
                ("configOptions", options),
            ]),
            self.state.clone(),
        ] {
            snapshots.push(object([
                ("jsonrpc", "2.0".into()),
                ("method", "session/update".into()),
                (
                    "params",
                    object([("sessionId", self.id.clone().into()), ("update", update)]),
                ),
            ]));
        }
        result["sessionId"] = self.id.clone().into();
        let build_result = |result: &Value, truncated: bool| {
            let mut result = result.clone();
            let mut meta = object([
                ("attachment", attachment.into()),
                ("historyAvailable", history_available.into()),
                ("stateSnapshot", true.into()),
                ("configSnapshot", true.into()),
            ]);
            if truncated && let Some(map) = meta.as_object_mut() {
                map.insert("replayTruncated".into(), true.into());
            }
            result["_meta"]["kit/gateway"] = meta;
            object([
                ("jsonrpc", "2.0".into()),
                ("id", id.clone()),
                ("result", result),
            ])
        };
        if matches!(replay, ReplayMode::CurrentTurn) {
            // For long turns, trim oldest retained updates so the joiner still
            // receives the tail of the current turn plus snapshots and any
            // already-queued events or pending relayed client requests.
            let tail_bytes: usize = snapshots.iter().map(|m| m.to_string().len()).sum::<usize>()
                + build_result(&result, true).to_string().len();
            let max_events = MAX_QUEUE.saturating_sub(snapshots.len() + 1 + reserved_events);
            let max_bytes = MAX_REPLAY.saturating_sub(tail_bytes.saturating_add(reserved_bytes));
            let mut replay_bytes: usize = replay_events.iter().map(|m| m.to_string().len()).sum();
            while replay_events.len() > max_events
                || replay_bytes > max_bytes
                || replay_events
                    .front()
                    .is_some_and(|m| m.to_string().len() > MAX_HTTP_FRAME)
            {
                let Some(dropped) = replay_events.pop_front() else {
                    break;
                };
                replay_bytes = replay_bytes.saturating_sub(dropped.to_string().len());
                replay_truncated = true;
            }
        }
        let mut messages: Vec<Value> = replay_events.into_iter().collect();
        messages.extend(snapshots);
        messages.push(build_result(&result, replay_truncated));
        if messages
            .iter()
            .any(|message| message.to_string().len() > MAX_HTTP_FRAME)
            || messages.len() > MAX_QUEUE
            || messages.iter().map(|m| m.to_string().len()).sum::<usize>() > MAX_REPLAY
        {
            return Err(Failure::replay(
                "session snapshot exceeds the gateway limit",
            ));
        }
        Ok(messages)
    }
    fn mark_withdrawals(&mut self, attachment: &str) {
        // The backlog is one bit per bounded pending request. Settlement
        // removes the bit with the request, so we never cancel an already
        // answered ID or hold an extra unbounded queue when child stdin stalls.
        for pending in self.pending.values_mut() {
            if pending.attachment == attachment && pending.explicit_delivery {
                pending.withdrawal_pending = true;
            }
        }
    }

    fn next_withdrawal(&self) -> Option<u64> {
        self.pending
            .iter()
            .filter_map(|(&id, p)| p.withdrawal_pending.then_some(id))
            .min()
    }

    fn send_withdrawal(&mut self, id: u64, permit: mpsc::Permit<'_, ChildWrite>) {
        if let Some(pending) = self.pending.get_mut(&id) {
            pending.withdrawal_pending = false;
            permit.send(ChildWrite {
                withdrawals: Vec::new(),
                message: withdrawal_message(id),
                _charge: None,
            });
        }
    }

    fn flush_withdrawals(&mut self, writes: &mpsc::Sender<ChildWrite>) {
        while let Some(id) = self.next_withdrawal() {
            let Ok(permit) = writes.try_reserve() else {
                break;
            };
            self.send_withdrawal(id, permit);
        }
    }

    fn validate_session_message(&self, method: &str, message: &Value) -> Result<(), Failure> {
        if !message.is_object() || !message["params"].is_object() || message["jsonrpc"] != "2.0" {
            return Err(Failure::bad("invalid ACP message"));
        }
        if let Some(session) = message["params"].get("sessionId")
            && session != &Value::String(self.id.clone())
        {
            return Err(Failure::bad("ACP session does not match gateway session"));
        }
        if method == "_kit/session/update_mcp" && message["params"]["sessionId"] != self.id {
            return Err(Failure::bad("ACP session does not match gateway session"));
        }
        if matches!(method, "kit/background/cancel" | "kit/subagent/steer")
            && message["params"]["session_id"] != self.id
        {
            return Err(Failure::bad("ACP session does not match gateway session"));
        }
        Ok(())
    }

    fn handle_cancel_request(
        &mut self,
        attachment: &str,
        original: Option<&Value>,
        message: &Value,
        closing: bool,
        writes: &mpsc::Sender<ChildWrite>,
    ) -> ResultValue {
        if original.is_some() {
            return Err(Failure::bad("request cancellation must be a notification"));
        }
        let Some(id) = message["params"]
            .get("requestId")
            .filter(|id| id.is_string() || id.as_i64().is_some() || id.as_u64().is_some())
        else {
            return Err(Failure::bad("valid cancellation requestId required"));
        };
        if closing {
            return Ok(object([]));
        }
        let Some((child_id, cancelled_key)) =
            self.pending.iter().find_map(|(&child_id, pending)| {
                (!pending.orphaned
                    && pending.attachment == attachment
                    && pending.original == *id
                    && pending.method == "session/prompt")
                    .then(|| (child_id, pending.idempotency_key.clone()))
            })
        else {
            return Ok(object([]));
        };
        // The normalized child notification needs only the remapped ID.
        match writes.try_reserve() {
            Ok(permit) => self.send_withdrawal(child_id, permit),
            Err(mpsc::error::TrySendError::Full(())) => {
                if let Some(pending) = self.pending.get_mut(&child_id) {
                    pending.withdrawal_pending = true;
                }
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(Failure::unavailable("child input writer closed"));
            }
        }
        // Clear the idempotency key on this attempt and any sibling attempts
        // sharing the same key (the child withdraws the entire idempotency
        // group), so a subsequent retry never re-parents onto a doomed sibling.
        if let Some(key) = cancelled_key.as_deref() {
            for entry in self.pending.values_mut() {
                if entry.method == "session/prompt" && entry.idempotency_key.as_deref() == Some(key)
                {
                    entry.idempotency_key = None;
                }
            }
        } else if let Some(entry) = self.pending.get_mut(&child_id) {
            entry.idempotency_key = None;
        }
        Ok(object([]))
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_child_message(
        &mut self,
        attachment: String,
        original: Option<Value>,
        method: String,
        replay: ReplayMode,
        mut message: Value,
        charge: Option<Arc<agent_client_protocol::ChargedFrame>>,
        writes: &mpsc::Sender<ChildWrite>,
    ) -> ResultValue {
        let pinned = self.pinned.is_some();
        let stop = method == "session/cancel" && original.is_none();
        if !stop {
            if pinned {
                let attachment_active = self
                    .pending
                    .values()
                    .filter(|p| !p.orphaned && p.attachment == attachment)
                    .count();
                if attachment_active >= MAX_PENDING_PER_ATTACHMENT {
                    return Err(Failure::unavailable(
                        "too many pending ACP requests for attachment",
                    ));
                }
                let shared_active = self.pending.values().filter(|p| !p.orphaned).count();
                if shared_active >= MAX_PENDING_SHARED {
                    return Err(Failure::unavailable("too many pending ACP requests"));
                }
                if self.pending.len() >= MAX_PENDING_SHARED + MAX_ORPHANED_PENDING {
                    return Err(Failure::unavailable(
                        "too many orphaned pending ACP requests",
                    ));
                }
            } else if self.pending.len() >= MAX_PENDING_SHARED {
                return Err(Failure::unavailable("too many pending ACP requests"));
            }
        }
        if matches!(method.as_str(), "session/new" | "session/resume") {
            if self
                .pending
                .values()
                .any(|p| matches!(p.method.as_str(), "session/new" | "session/resume"))
            {
                return Err(Failure::conflict(
                    "session startup is pending; reconnect after it settles",
                ));
            }
            message["params"]["cwd"] = Value::String(self.root.to_string_lossy().into_owned());
            message["params"]["additionalDirectories"] = Value::Array(Vec::new());
            if message["params"]["mcpServers"].is_null() {
                message["params"]["mcpServers"] = Value::Array(Vec::new());
            }
            if self.restore {
                message["method"] = Value::String("session/resume".into());
                message["params"]["sessionId"] = Value::String(self.id.clone());
                message["params"]["replayFrom"] = object([("type", "start".into())]);
            } else if pinned {
                message["method"] = Value::String("session/new".into());
                if let Some(params) = message["params"].as_object_mut() {
                    params.remove("sessionId");
                    params.remove("replayFrom");
                }
            }
        }
        if method == "initialize" {
            message["params"]["capabilities"] =
                forwarded_client_capabilities(message["params"].get("capabilities"), pinned);
        }
        let pending = if let Some(original) = original {
            self.serial = self
                .serial
                .checked_add(1)
                .ok_or_else(|| Failure::unavailable("request id exhausted"))?;
            message["id"] = Value::from(self.serial);
            let explicit_delivery = method == "session/prompt"
                && matches!(
                    message["params"]["delivery"].as_str(),
                    Some("steer" | "queue")
                );
            let idempotency_key = (method == "session/prompt")
                .then(|| {
                    message["params"]
                        .get("idempotencyKey")
                        .and_then(Value::as_str)
                        .filter(|k| !k.is_empty())
                        .map(str::to_owned)
                })
                .flatten();
            Some(Pending {
                attachment,
                original,
                method,
                explicit_delivery,
                withdrawal_pending: false,
                orphaned: false,
                idempotency_key,
                replay,
            })
        } else {
            None
        };
        // Capacity can return after the withdrawal retry is polled. Stop
        // must use that first slot without passing accepted withdrawals;
        // other messages still let the withdrawals take available slots.
        let permit = loop {
            let permit = writes.try_reserve().map_err(|_| {
                Failure::unavailable("child input queue unavailable; message not accepted")
            })?;
            if stop {
                break permit;
            }
            let Some(id) = self.next_withdrawal() else {
                break permit;
            };
            self.send_withdrawal(id, permit);
        };
        let mut withdrawals = Vec::new();
        if stop {
            // At most one normalized ID per entry in the bounded pending
            // map, and no new writer slots or transport charges for them.
            withdrawals.extend(
                self.pending
                    .iter()
                    .filter_map(|(&id, pending)| pending.withdrawal_pending.then_some(id)),
            );
            withdrawals.sort_unstable();
            for id in &withdrawals {
                if let Some(pending) = self.pending.get_mut(id) {
                    pending.withdrawal_pending = false;
                }
            }
        }
        // No await separates the accepted write from its pending record.
        permit.send(ChildWrite {
            withdrawals,
            message,
            _charge: charge,
        });
        if let Some(pending) = pending {
            self.pending.insert(self.serial, pending);
        }
        Ok(object([]))
    }

    fn command(&mut self, request: Request, writes: &mpsc::Sender<ChildWrite>) -> ResultValue {
        self.expire_elapsed_client_requests();
        if self.pinned.is_some() {
            return self.command_pinned(request, writes);
        }
        let closing = self.closed || self.pending.values().any(|p| p.method == "session/close");
        if closing
            && !matches!(request, Request::Poll { .. } | Request::Detach { .. })
            && !matches!(&request, Request::Send { message, .. } if message["method"] == "$/cancel_request")
        {
            return Err(Failure::conflict(
                "session is closing or closed; restore after cleanup",
            ));
        }
        if let Request::Attach {
            replace,
            replay: replay_mode,
            startup,
            ..
        } = request
        {
            let replay = matches!(replay_mode, ReplayMode::Start);
            // A live runtime owns its MCP configuration. Do not replace the
            // controller and then silently ignore a new configuration.
            if (self.session_result.is_some()
                || self.pending.values().any(|pending| {
                    matches!(pending.method.as_str(), "session/new" | "session/resume")
                }))
                && startup.as_ref().is_some_and(has_nonempty_mcp_servers)
            {
                return Err(Failure::conflict(RESIDENT_MCP_CONFLICT));
            }
            let metadata = startup
                .as_ref()
                .map(|message| &message["params"]["_meta"]["kit/gateway"]);
            let token = |name: &str| -> Result<Option<String>, Failure> {
                metadata
                    .and_then(|metadata| metadata.get(name))
                    .map(|value| {
                        value
                            .as_str()
                            .filter(|value| !value.is_empty() && value.len() <= 128)
                            .map(str::to_owned)
                            .ok_or_else(|| {
                                Failure::bad(format!(
                                    "{name} must be a nonempty string of at most 128 bytes"
                                ))
                            })
                    })
                    .transpose()
            };
            let previous = token("previousAttachment")?;
            let recovery_id = token("recoveryId")?;
            let recovery_attempt = metadata
                .and_then(|metadata| metadata.get("recoveryAttempt"))
                .map(|value| {
                    value
                        .as_u64()
                        .filter(|attempt| *attempt > 0)
                        .ok_or_else(|| Failure::bad("recoveryAttempt must be a positive u64"))
                })
                .transpose()?;
            if recovery_id.is_some() != recovery_attempt.is_some() {
                return Err(Failure::bad(
                    "recoveryId and recoveryAttempt must be supplied together",
                ));
            }
            if recovery_id.is_some() && previous.is_none() {
                return Err(Failure::bad("recoveryId requires previousAttachment"));
            }
            // A matching predecessor must not bypass the sequence high-water mark.
            // Validate before preparing anything, and commit the mark only with ownership.
            if let Some(owner) = &self.committed_owner
                && recovery_id.is_some()
                && owner.recovery_id == recovery_id
                && recovery_attempt <= owner.recovery_attempt
            {
                return Err(Failure(
                    StatusCode::CONFLICT,
                    "recovery attempt is stale; automatic resume refused".into(),
                    "stale_recovery",
                ));
            }
            if let Some(previous) = previous
                && self.committed_owner.as_ref().is_some_and(|owner| {
                    owner.id != previous
                        && !(recovery_id.is_some() && owner.recovery_id == recovery_id)
                })
            {
                return Err(Failure(
                    StatusCode::CONFLICT,
                    "controller was replaced; automatic resume refused".into(),
                    "controller_replaced",
                ));
            }
            if !replace
                && self
                    .attachment
                    .as_ref()
                    .is_some_and(|a| a.touched.elapsed() < LEASE)
            {
                return Err(Failure::conflict(
                    "session already has a controlling attachment",
                ));
            }
            if replay && !self.replay_complete {
                return Err(Failure::replay(
                    "live replay limit reached; transcript is durable but a full live reattach is unavailable",
                ));
            }
            let id = crate::session::new_id();
            let attachment = Attachment::new(id.clone());
            let prepared =
                if let (Some(startup), Some(result)) = (startup, self.session_result.clone()) {
                    let request_id = startup
                        .get("id")
                        .cloned()
                        .ok_or_else(|| Failure::bad("session startup requires a request id"))?;
                    Some(self.prepare_startup(&id, 0, 0, result, request_id, &replay_mode)?)
                } else {
                    None
                };
            let started = prepared.is_some();
            // No fallible work after the ownership commit. The previous controller
            // survives every replay/snapshot preparation failure.
            if let Some(previous) = self.attachment.take() {
                self.mark_withdrawals(&previous.id);
                self.mark_target_detached(&previous.id);
                self.flush_withdrawals(writes);
            }
            self.committed_owner = Some(CommittedOwner {
                id: id.clone(),
                recovery_id,
                recovery_attempt,
            });
            self.attachment = Some(attachment);
            if let Some(prepared) = prepared {
                self.apply_startup(&id, prepared);
            }
            return Ok(object([
                ("started", started.into()),
                ("attachment", id.into()),
                ("lease_seconds", LEASE.as_secs().into()),
            ]));
        }
        let token = match &request {
            Request::Poll { attachment, .. }
            | Request::Send { attachment, .. }
            | Request::Detach { attachment, .. } => attachment,
            _ => return Err(Failure::bad("invalid actor operation")),
        };
        let attachment = self
            .attachment
            .as_mut()
            .filter(|a| a.id == *token && a.touched.elapsed() < LEASE)
            .ok_or_else(|| {
                Failure(
                    StatusCode::CONFLICT,
                    "attachment expired or was replaced; reconnect".into(),
                    "controller_replaced",
                )
            })?;
        attachment.touched = Instant::now();
        match request {
            Request::Detach { attachment, .. } => {
                self.attachment = None;
                self.mark_withdrawals(&attachment);
                self.mark_target_detached(&attachment);
                self.flush_withdrawals(writes);
                Ok(object([]))
            }
            Request::Poll { cursor, .. } => {
                let (events, drained) = attachment.poll(cursor)?;
                Ok(object([
                    ("closed", (self.closed && drained).into()),
                    ("events", events.into()),
                ]))
            }
            Request::Send {
                attachment,
                message,
                charge,
                ..
            } => {
                if !message.is_object() || message["jsonrpc"] != "2.0" {
                    return Err(Failure::bad("invalid ACP message"));
                }
                if is_client_response(&message) {
                    return self.handle_client_response(&attachment, message, charge, writes);
                }
                let method = message["method"]
                    .as_str()
                    .ok_or_else(|| Failure::bad("ACP method required"))?
                    .to_owned();
                let original = message.get("id").cloned();
                self.validate_session_message(&method, &message)?;
                if method == "$/cancel_request" {
                    return self.handle_cancel_request(
                        &attachment,
                        original.as_ref(),
                        &message,
                        closing,
                        writes,
                    );
                }
                if !is_supported_acp_method(&method, true) {
                    return Err(Failure::bad(
                        "ACP method is not supported by the gateway; disconnect to detach",
                    ));
                }
                if method == "session/close" && original.is_none() {
                    return Err(Failure::bad("session close requires a request id"));
                }
                let startup = matches!(method.as_str(), "session/new" | "session/resume");
                let replay = if startup {
                    if original.is_none() {
                        return Err(Failure::bad("session startup requires a request id"));
                    }
                    if self.attachment.as_ref().is_some_and(|a| a.live) {
                        return Err(Failure::conflict("attachment already opened its session"));
                    }
                    parse_replay_mode(
                        message["params"].get("replayFrom"),
                        &self.id,
                        false,
                        method == "session/new",
                    )?
                } else {
                    ReplayMode::None
                };
                if let Some(id) = &original
                    && self
                        .pending
                        .values()
                        .any(|p| p.attachment == attachment && p.original == *id)
                {
                    return Err(Failure::conflict("duplicate pending request id"));
                }
                if startup && matches!(replay, ReplayMode::Start) && !self.replay_complete {
                    return Err(Failure::replay("full live replay is unavailable"));
                }
                let cached = match method.as_str() {
                    "initialize" => self.initialized.clone(),
                    "session/new" | "session/resume" => self.session_result.clone(),
                    _ => None,
                };
                if let Some(result) = cached {
                    if startup {
                        if has_nonempty_mcp_servers(&message) {
                            return Err(Failure::conflict(RESIDENT_MCP_CONFLICT));
                        }
                        let Some(id) = original else {
                            return Err(Failure::bad("session startup requires a request id"));
                        };
                        let (existing_events, existing_bytes) = self
                            .attachment
                            .as_ref()
                            .map_or((0, 0), |a| (a.live_events(), a.live_bytes()));
                        let prepared = self.prepare_startup(
                            &attachment,
                            existing_events,
                            existing_bytes,
                            result,
                            id,
                            &replay,
                        )?;
                        self.apply_startup(&attachment, prepared);
                    } else if let Some(id) = original {
                        self.emit(object([
                            ("jsonrpc", "2.0".into()),
                            ("id", id),
                            ("result", result),
                        ]));
                    }
                    return Ok(object([]));
                }
                self.enqueue_child_message(
                    attachment, original, method, replay, message, charge, writes,
                )
            }
            _ => Err(Failure::bad("invalid actor operation")),
        }
    }

    fn command_pinned(
        &mut self,
        request: Request,
        writes: &mpsc::Sender<ChildWrite>,
    ) -> ResultValue {
        if let Request::Attach {
            replay: replay_mode,
            startup,
            ..
        } = request
        {
            let startup_in_flight = self
                .pinned
                .as_ref()
                .is_some_and(|p| p.startup_driver.is_some())
                || self.pending.values().any(|pending| {
                    matches!(pending.method.as_str(), "session/new" | "session/resume")
                });
            if (self.session_result.is_some() || startup_in_flight)
                && startup.as_ref().is_some_and(has_nonempty_mcp_servers)
            {
                return Err(Failure::conflict(RESIDENT_MCP_CONFLICT));
            }
            if matches!(replay_mode, ReplayMode::Start) && !self.replay_complete {
                return Err(Failure::replay(
                    "live replay limit reached; transcript is durable but a full live reattach is unavailable",
                ));
            }
            let id = crate::session::new_id();
            let attachment = Attachment::new(id.clone());
            let started = if let (Some(startup_msg), Some(result)) =
                (startup.as_ref(), self.session_result.clone())
            {
                let request_id = startup_msg
                    .get("id")
                    .cloned()
                    .ok_or_else(|| Failure::bad("session startup requires a request id"))?;
                let prepared = self.prepare_startup(&id, 0, 0, result, request_id, &replay_mode)?;
                if let Some(pinned) = &mut self.pinned {
                    pinned.attachments.insert(id.clone(), attachment);
                }
                self.apply_startup(&id, prepared);
                true
            } else if let Some(startup_msg) = startup
                && startup_in_flight
            {
                let request_id = startup_msg
                    .get("id")
                    .cloned()
                    .ok_or_else(|| Failure::bad("session startup requires a request id"))?;
                if self
                    .pinned
                    .as_ref()
                    .is_some_and(|p| p.waiting_startups.len() >= MAX_WAITING_STARTUPS)
                {
                    return Err(Failure::unavailable(
                        "too many concurrent session startups; retry",
                    ));
                }
                if let Some(pinned) = &mut self.pinned {
                    pinned.waiting_startups.push(WaitingStartup {
                        attachment: id.clone(),
                        request_id,
                        replay: replay_mode,
                    });
                    pinned.attachments.insert(id.clone(), attachment);
                }
                true
            } else {
                if let Some(pinned) = &mut self.pinned {
                    if self.session_result.is_none() && pinned.startup_driver.is_none() {
                        pinned.startup_driver = Some(id.clone());
                    }
                    pinned.attachments.insert(id.clone(), attachment);
                }
                false
            };
            return Ok(object([
                ("started", started.into()),
                ("attachment", id.into()),
                ("lease_seconds", LEASE.as_secs().into()),
            ]));
        }

        let token = match &request {
            Request::Poll { attachment, .. }
            | Request::Send { attachment, .. }
            | Request::Detach { attachment, .. } => attachment.clone(),
            _ => return Err(Failure::bad("invalid actor operation")),
        };

        if let Request::Detach { .. } = request {
            self.retire_pinned_attachment(&token, RetireMode::Remove);
            return Ok(object([]));
        }

        let Some(overflowed) = self
            .pinned
            .as_ref()
            .and_then(|p| p.attachments.get(&token))
            .map(|a| a.overflowed)
        else {
            return Err(Failure(
                StatusCode::CONFLICT,
                "attachment is not active; reconnect".into(),
                "attachment_closed",
            ));
        };
        if overflowed {
            if matches!(request, Request::Poll { .. })
                && let Some(pinned) = &mut self.pinned
            {
                pinned.attachments.remove(&token);
            }
            return Err(Failure(
                StatusCode::CONFLICT,
                "attachment queue overflowed; reconnect".into(),
                "queue_overflow",
            ));
        }

        match request {
            Request::Poll { cursor, .. } => {
                let Some(pinned) = &mut self.pinned else {
                    return Err(Failure::unavailable("pinned state missing"));
                };
                let Some(attachment) = pinned.attachments.get_mut(&token) else {
                    return Err(Failure(
                        StatusCode::CONFLICT,
                        "attachment is not active; reconnect".into(),
                        "attachment_closed",
                    ));
                };
                attachment.touched = Instant::now();
                let (events, drained) = attachment.poll(cursor)?;
                let closed = (self.closed || attachment.closing) && drained;
                if closed && attachment.closing {
                    pinned.attachments.remove(&token);
                }
                Ok(object([
                    ("closed", closed.into()),
                    ("events", events.into()),
                ]))
            }
            Request::Send {
                attachment,
                message,
                charge,
                ..
            } => {
                if let Some(pinned) = &mut self.pinned
                    && let Some(a) = pinned.attachments.get_mut(&attachment)
                {
                    if a.closing {
                        return Err(Failure::conflict("attachment is closing"));
                    }
                    a.touched = Instant::now();
                }
                if !message.is_object() || message["jsonrpc"] != "2.0" {
                    return Err(Failure::bad("invalid ACP message"));
                }
                // Client-to-agent JSON-RPC response for a relayed request.
                if is_client_response(&message) {
                    return self.handle_client_response(&attachment, message, charge, writes);
                }
                let method = message["method"]
                    .as_str()
                    .ok_or_else(|| Failure::bad("ACP method required"))?
                    .to_owned();
                let original = message.get("id").cloned();
                self.validate_session_message(&method, &message)?;
                if method == "$/cancel_request" {
                    return self.handle_cancel_request(
                        &attachment,
                        original.as_ref(),
                        &message,
                        false,
                        writes,
                    );
                }
                // In pinned mode, session/close detaches ONLY this client and never ends the session.
                if method == "session/close" {
                    let Some(id) = original else {
                        return Err(Failure::bad("session close requires a request id"));
                    };
                    self.retire_pinned_attachment(&attachment, RetireMode::Closing);
                    self.push_pinned_attachment(
                        &attachment,
                        object([
                            ("jsonrpc", "2.0".into()),
                            ("id", id),
                            ("result", object([])),
                        ]),
                    );
                    return Ok(object([]));
                }
                if !is_supported_acp_method(&method, false) {
                    return Err(Failure::bad(
                        "ACP method is not supported by the gateway; disconnect to detach",
                    ));
                }
                let startup = matches!(method.as_str(), "session/new" | "session/resume");
                let replay = if startup {
                    if original.is_none() {
                        return Err(Failure::bad("session startup requires a request id"));
                    }
                    if self.session_result.is_some()
                        || self
                            .pinned
                            .as_ref()
                            .and_then(|p| p.attachments.get(&attachment))
                            .is_some_and(|a| a.live)
                    {
                        return Err(Failure::conflict("attachment already opened its session"));
                    }
                    parse_replay_mode(
                        message["params"].get("replayFrom"),
                        &self.id,
                        true,
                        method == "session/new",
                    )?
                } else {
                    ReplayMode::None
                };
                if let Some(id) = &original
                    && self
                        .pending
                        .values()
                        .any(|p| !p.orphaned && p.attachment == attachment && p.original == *id)
                {
                    return Err(Failure::conflict("duplicate pending request id"));
                }
                // Re-parent an orphaned held prompt matching the same idempotencyKey
                // instead of forwarding a duplicate attempt to the child.
                if method == "session/prompt"
                    && let Some(id) = &original
                    && let Some(key) = message["params"]
                        .get("idempotencyKey")
                        .and_then(Value::as_str)
                        .filter(|k| !k.is_empty())
                    && let Some(orphan_serial) = self
                        .pending
                        .iter()
                        .filter(|(_, p)| {
                            p.orphaned
                                && !p.withdrawal_pending
                                && p.method == "session/prompt"
                                && p.idempotency_key.as_deref() == Some(key)
                        })
                        .map(|(&serial, _)| serial)
                        .min()
                {
                    let attachment_active = self
                        .pending
                        .values()
                        .filter(|p| !p.orphaned && p.attachment == attachment)
                        .count();
                    if attachment_active >= MAX_PENDING_PER_ATTACHMENT {
                        return Err(Failure::unavailable(
                            "too many pending ACP requests for attachment",
                        ));
                    }
                    let shared_active = self.pending.values().filter(|p| !p.orphaned).count();
                    if shared_active >= MAX_PENDING_SHARED {
                        return Err(Failure::unavailable("too many pending ACP requests"));
                    }
                    if let Some(entry) = self.pending.get_mut(&orphan_serial) {
                        entry.attachment = attachment;
                        entry.original = id.clone();
                        entry.orphaned = false;
                    }
                    return Ok(object([]));
                }
                if method == "initialize"
                    && let Some(result) = self.initialized.clone()
                {
                    if let Some(id) = original {
                        self.push_pinned_attachment(
                            &attachment,
                            object([("jsonrpc", "2.0".into()), ("id", id), ("result", result)]),
                        );
                    }
                    return Ok(object([]));
                }
                self.enqueue_child_message(
                    attachment, original, method, replay, message, charge, writes,
                )
            }
            _ => Err(Failure::bad("invalid actor operation")),
        }
    }

    fn handle_client_response(
        &mut self,
        attachment: &str,
        message: Value,
        charge: Option<Arc<agent_client_protocol::ChargedFrame>>,
        writes: &mpsc::Sender<ChildWrite>,
    ) -> ResultValue {
        let Some(relay_id) = message["id"].as_str().map(str::to_owned) else {
            return Ok(object([]));
        };
        let Some((method, params, is_target)) = self
            .client_requests
            .get(&relay_id)
            .filter(|req| req.resolved_reply.is_none())
            .map(|req| {
                (
                    req.method.clone(),
                    req.params.clone(),
                    req.targets.contains(attachment),
                )
            })
        else {
            // Already resolved, cancelled, or expired; ignore late duplicate race.
            return Ok(object([]));
        };
        if !is_target {
            return Ok(object([]));
        }
        if let Some(error) = message.get("error").filter(|v| v.is_object()) {
            let is_unsupported = error["code"].as_i64() == Some(-32601);
            let mut should_decline = None;
            if let Some(req) = self.client_requests.get_mut(&relay_id) {
                req.targets.remove(attachment);
                if !is_unsupported {
                    // Client-side failure: drop only this target and keep pending
                    // for remaining targets or a late joiner until timeout.
                    req.had_client_error = true;
                } else if req.targets.is_empty()
                    && !req.had_client_error
                    && !req.had_detached_target
                {
                    let reply = object([
                        ("jsonrpc", "2.0".into()),
                        ("id", req.child_id.clone()),
                        (
                            "error",
                            object([
                                ("code", (-32601).into()),
                                ("message", "gateway has no client-side services".into()),
                            ]),
                        ),
                    ]);
                    req.resolved_reply = Some((reply, charge));
                    should_decline = Some(relay_id.clone());
                }
            }
            if let Some(id) = should_decline
                && let Ok(permit) = writes.try_reserve()
            {
                self.flush_client_request_reply(&id, permit);
            }
            return Ok(object([]));
        }
        let Some(result) = message.get("result") else {
            return Err(Failure::bad("invalid client response"));
        };
        if !is_valid_client_result(&method, &params, result) {
            return Err(Failure::bad("invalid response for relayed client request"));
        }
        let mut other_targets = Vec::new();
        if let Some(req) = self.client_requests.get_mut(&relay_id) {
            let reply = object([
                ("jsonrpc", "2.0".into()),
                ("id", req.child_id.clone()),
                ("result", result.clone()),
            ]);
            req.resolved_reply = Some((reply, charge));
            other_targets = std::mem::take(&mut req.targets)
                .into_iter()
                .filter(|target| target != attachment)
                .collect();
        }
        if let Ok(permit) = writes.try_reserve() {
            self.flush_client_request_reply(&relay_id, permit);
        }
        let cancel = cancel_request_message(Value::String(relay_id));
        for target in other_targets {
            self.push_to_attachment(&target, cancel.clone());
        }
        Ok(object([]))
    }
}

const RESIDENT_MCP_CONFLICT: &str = "resident session retains its MCP servers; omit mcpServers or send an empty array; use _kit/session/update_mcp to add or update client servers";

fn has_nonempty_mcp_servers(message: &Value) -> bool {
    message["params"]
        .get("mcpServers")
        .is_some_and(|servers| !servers.is_null() && servers != &Value::Array(Vec::new()))
}

fn is_client_response(message: &Value) -> bool {
    message.get("method").is_none()
        && (message.get("result").is_some_and(|v| !v.is_null())
            || message.get("error").is_some_and(Value::is_object))
}

fn forwarded_client_capabilities(client_caps: Option<&Value>, pinned: bool) -> Value {
    // In pinned mode, many heterogeneous clients share one child initialized once,
    // so always advertise form elicitation (relay handles declines). In default
    // mode, forward only relayable capabilities declared by the connecting client
    // (stripping host-only auth, browser-callback url elicitation, fs, terminal).
    let advertise_form = pinned
        || client_caps
            .and_then(|caps| caps.get("elicitation"))
            .and_then(|elicitation| elicitation.get("form"))
            .is_some_and(Value::is_object);
    if advertise_form {
        object([("elicitation", object([("form", object([]))]))])
    } else {
        object([])
    }
}

fn is_supported_acp_method(method: &str, allow_close: bool) -> bool {
    matches!(
        method,
        "initialize"
            | "session/new"
            | "session/resume"
            | "session/prompt"
            | "session/cancel"
            | "kit/background/cancel"
            | "kit/subagent/steer"
            | "kit/session/status"
            | "session/set_config_option"
            | "_kit/session/update_mcp"
    ) || (allow_close && method == "session/close")
}

fn cancel_request_message(request_id: Value) -> Value {
    object([
        ("jsonrpc", "2.0".into()),
        ("method", "$/cancel_request".into()),
        ("params", object([("requestId", request_id)])),
    ])
}

fn incoming_transport_closed_reply(child_id: Value, method: &str) -> Value {
    object([
        ("jsonrpc", "2.0".into()),
        ("id", child_id),
        (
            "error",
            object([
                ("code", (-32603).into()),
                ("message", "Incoming transport closed".into()),
                (
                    "data",
                    object([
                        ("reason", "incoming_transport_closed".into()),
                        ("method", method.into()),
                    ]),
                ),
            ]),
        ),
    ])
}

fn resolve_pinned_owner(roots: &[PathBuf], id: &str) -> Result<Option<PathBuf>, Failure> {
    let mut owners = Vec::new();
    for root in roots {
        if crate::session::belongs_to_workspace(root, id).map_err(Failure::bad)? {
            owners.push(root.clone());
        }
    }
    match owners.len() {
        0 => Ok(None),
        1 => Ok(owners.into_iter().next()),
        _ => Err(Failure::conflict(
            "pinned session belongs to multiple approved projects",
        )),
    }
}

fn is_valid_client_result(method: &str, params: &Value, result: &Value) -> bool {
    use agent_client_protocol::v2::schema as wire;
    match method {
        "elicitation/create" => {
            let Ok(response) =
                serde_json::from_value::<wire::CreateElicitationResponse>(result.clone())
            else {
                return false;
            };
            match response.action {
                wire::ElicitationAction::Accept(accept) => {
                    let is_form = params.get("mode").and_then(Value::as_str) == Some("form")
                        || params.get("requestedSchema").is_some();
                    if is_form {
                        let Some(content) = &accept.content else {
                            return false;
                        };
                        if let Some(required) = params
                            .get("requestedSchema")
                            .and_then(|schema| schema.get("required"))
                            .and_then(Value::as_array)
                            && required
                                .iter()
                                .filter_map(Value::as_str)
                                .any(|key| !content.contains_key(key))
                        {
                            return false;
                        }
                        if let Some(properties) = params
                            .get("requestedSchema")
                            .and_then(|schema| schema.get("properties"))
                            .and_then(Value::as_object)
                        {
                            for (key, value) in content {
                                if let Some(expected_type) = properties
                                    .get(key)
                                    .and_then(|prop| prop.get("type"))
                                    .and_then(Value::as_str)
                                {
                                    let valid_type = match expected_type {
                                        "string" => {
                                            matches!(
                                                value,
                                                wire::ElicitationContentValue::String(_)
                                            )
                                        }
                                        "integer" => {
                                            matches!(
                                                value,
                                                wire::ElicitationContentValue::Integer(_)
                                            )
                                        }
                                        "number" => matches!(
                                            value,
                                            wire::ElicitationContentValue::Integer(_)
                                                | wire::ElicitationContentValue::Number(_)
                                        ),
                                        "boolean" => {
                                            matches!(
                                                value,
                                                wire::ElicitationContentValue::Boolean(_)
                                            )
                                        }
                                        "array" => matches!(
                                            value,
                                            wire::ElicitationContentValue::StringArray(_)
                                        ),
                                        _ => true,
                                    };
                                    if !valid_type {
                                        return false;
                                    }
                                }
                            }
                        }
                    }
                    true
                }
                wire::ElicitationAction::Decline | wire::ElicitationAction::Cancel => true,
                wire::ElicitationAction::Other(other) => !other.action.trim().is_empty(),
                _ => false,
            }
        }
        "session/request_permission" => {
            let Ok(response) =
                serde_json::from_value::<wire::RequestPermissionResponse>(result.clone())
            else {
                return false;
            };
            match response.outcome {
                wire::RequestPermissionOutcome::Cancelled(_) => true,
                wire::RequestPermissionOutcome::Selected(selected) => {
                    if selected.option_id.0.is_empty() {
                        return false;
                    }
                    if let Some(options) = params.get("options").and_then(Value::as_array) {
                        return options.iter().any(|opt| {
                            opt.get("optionId").and_then(Value::as_str)
                                == Some(&*selected.option_id.0)
                        });
                    }
                    true
                }
                wire::RequestPermissionOutcome::Other(other) => !other.outcome.trim().is_empty(),
                _ => false,
            }
        }
        _ => result.is_object(),
    }
}
async fn write_message(
    stdin: &mut (impl tokio::io::AsyncWrite + Unpin),
    message: &Value,
) -> io::Result<()> {
    let mut bytes = serde_json::to_vec(message)?;
    bytes.push(b'\n');
    tokio::time::timeout(Duration::from_secs(10), stdin.write_all(&bytes))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "child stdin stalled"))?
}
#[cfg(test)]
#[path = "gateway/pinned_tests.rs"]
mod pinned_tests;
#[cfg(test)]
#[path = "gateway/tests.rs"]
mod tests;
