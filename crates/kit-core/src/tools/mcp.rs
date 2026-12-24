mod admission;
mod auth;
mod credentials;
mod event_auth;
mod event_search;
mod event_wire;
mod events;
mod login;
mod machine;
mod reconnect;
mod refresh;
#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
pub(crate) mod refresh_tests;
mod shutdown;
mod skills;
mod sound;
mod subscriptions;
pub(crate) use skills::RemoteSkill;
#[cfg(test)]
pub(crate) use skills::SkillMetadata;
use subscriptions::object;
mod workload;
pub use subscriptions::McpSubscriptionTool;
mod schema;
pub use schema::ToolSchema;

pub use crate::credentials::CredentialStorage;

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use agentkit_core::{MetadataMap, ToolOutput, ToolResultPart};
use agentkit_mcp::{
    AuthOperation, AuthRequest, AuthResolution, McpAuthResponder, McpError, McpHandlerConfig,
    McpServerConfig, McpServerId, McpServerManager, McpServerOptions, McpTransportBinding,
    StdioTransportConfig, StreamableHttpTransportConfig,
};
use agentkit_plugins::{PluginMcpServer, PluginMcpTransport};
use agentkit_tools_core::{
    BasicToolExecutor, CatalogReader, Tool, ToolContext, ToolError, ToolExecutionOutcome,
    ToolExecutionScope, ToolExecutor, ToolName, ToolRequest, ToolResult, ToolSource, ToolSpec,
};
use async_trait::async_trait;
use rmcp::transport::auth::AuthorizationManager;
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};
use tokio::sync::{
    Mutex, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, Semaphore, mpsc, oneshot,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
// Keep a finite read budget while allowing existing stdio servers to return
// replies larger than AgentKit's 16 MiB default.
const DEFAULT_STDIO_MAX_LINE_LENGTH: usize = 64 * 1024 * 1024;
const DEFAULT_TOOL_TIMEOUT: Duration = Duration::from_secs(60);
const SEARCH_RESULT_LIMIT: usize = 5;
const SEARCH_MIN_SCORE: u32 = 60;
const SEARCH_RESULT_BYTE_CAP: usize = 32_768;
const SEARCH_SERVER_TEXT_BYTE_CAP: usize = 1_024;
const MAX_TOOL_TIMEOUT_SECONDS: u64 = 3_600;
// These messages are part of the pinned agentkit-mcp 0.11.0 adapter contract.
// Revalidate them before upgrading that dependency.
const AGENTKIT_REPLAY_REJECTED: &str = "MCP auth challenge unresolved after retry";
const AGENTKIT_RESPONDER_FAILED: &str = "auth responder failed:";
const AGENTKIT_APPLY_AUTH_FAILED: &str = "applying auth resolution failed:";

#[derive(Debug)]
pub(crate) struct EventRoute {
    generation: u64,
    sender: mpsc::UnboundedSender<McpEvent>,
    batches: mpsc::Sender<McpEvent>,
    watches: Vec<events::Watch>,
    notification_interests: BTreeMap<String, subscriptions::Interest>,
    admissions: BTreeMap<String, Weak<()>>,
}
type EventRoutes = Arc<std::sync::Mutex<BTreeMap<String, EventRoute>>>;
type OAuthSessions = Arc<Mutex<BTreeMap<String, Arc<OAuthSession>>>>;
type ActiveReplays = Arc<Mutex<BTreeMap<String, u64>>>;
type PreparedServers = BTreeMap<String, PreparedServer>;
type ServerFingerprints = BTreeMap<String, Vec<u8>>;
type PreparedConfiguration = (PreparedServers, ServerFingerprints);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(rename = "mcpServers")]
    mcp_servers: BTreeMap<String, Server>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Server {
    Stdio(Stdio),
    Http(Http),
}

fn deserialize_transport_type<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
enum StdioType {
    #[serde(rename = "stdio")]
    Stdio,
}

#[derive(Deserialize)]
enum HttpType {
    #[serde(rename = "streamable-http")]
    StreamableHttp,
    #[serde(rename = "http")]
    Http,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Stdio {
    #[serde(
        rename = "type",
        default,
        deserialize_with = "deserialize_transport_type"
    )]
    _transport_type: Option<StdioType>,
    command: String,
    description: Option<String>,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    cwd: Option<PathBuf>,
    #[serde(default = "default_stdio_max_line_length")]
    max_line_length: usize,
}

fn default_stdio_max_line_length() -> usize {
    DEFAULT_STDIO_MAX_LINE_LENGTH
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Http {
    #[serde(
        rename = "type",
        default,
        deserialize_with = "deserialize_transport_type"
    )]
    _transport_type: Option<HttpType>,
    url: String,
    description: Option<String>,
    #[serde(rename = "bearerToken")]
    bearer_token: Option<String>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    auth: Option<auth::Config>,
}

#[derive(Clone)]
pub struct McpRuntime {
    inner: Arc<Inner>,
}

struct Inner {
    sound: Option<sound::Catalog>,
    healthy: Arc<AtomicBool>,
    manager: Mutex<McpServerManager>,
    refresh: refresh::Refresh,
    skills: skills::Inventory,
    subscriptions: subscriptions::Subscriptions,
    catalog: CatalogReader,
    servers: Arc<RwLock<BTreeMap<String, ServerRecord>>>,
    challenges: Arc<Mutex<BTreeMap<String, AuthRequest>>>,
    pending: Mutex<BTreeMap<String, PendingRecord>>,
    oauth_sessions: OAuthSessions,
    active_replays: ActiveReplays,
    credential_storage: CredentialStorage,
    plugin_source: Option<crate::plugins::PluginRuntime>,
    reload: Mutex<ReloadState>,
    reload_flight: Arc<Semaphore>,
    reload_epoch: AtomicU64,
    retry_catalog: tokio::sync::watch::Sender<Weak<SearchCatalog>>,
    initializers: shutdown::Initializers,
    initialization: Arc<Mutex<()>>,
    auth_setup: Mutex<()>,
    operations: Mutex<BTreeMap<String, Weak<RwLock<()>>>>,
    event_routes: EventRoutes,
    next_event_route: AtomicU64,
    interactive_oauth_enabled: bool,
}

#[derive(Clone)]
struct ServerRecord {
    description: String,
    url: Option<String>,
    oauth: Option<auth::Config>,
    static_authorization: bool,
    fingerprint: Vec<u8>,
    plugin_owned: bool,
    catalog_stale: bool,
    catalog_error: Option<String>,
    subscription: Option<Value>,
    discovery_challenges: Option<admission::Challenges>,
    attempted_login: Option<credentials::Lease>,
    stdio_attempt: Option<reconnect::Attempt>,
    status: ServerStatus,
}

impl ServerRecord {
    fn interactive_oauth(&self, name: &str) -> Result<(&str, auth::Config), String> {
        let url = self
            .url
            .as_deref()
            .ok_or_else(|| format!("MCP server {name} is not remote"))?;
        if self.static_authorization {
            return Err(format!(
                "MCP server {name} uses static authorization; update or remove that credential before starting OAuth"
            ));
        }
        let oauth = self.oauth.clone().unwrap_or_default();
        if oauth.machine().is_some() || oauth.workload().is_some() {
            return Err("machine MCP authentication is managed by provisioned credential files, not interactive auth".into());
        }
        Ok((url, oauth))
    }
}

struct ReloadState {
    sources: Vec<SourceState>,
    entries: BTreeMap<String, Vec<u8>>,
    plugins: BTreeMap<String, PreparedServer>,
    plugin_entries: BTreeMap<String, Vec<u8>>,
    plugin_resolved: Weak<crate::plugins::ResolvedPlugins>,
    plugin_source: Option<crate::plugins::PluginRuntime>,
}

#[derive(Clone)]
pub(crate) struct ConfigSource {
    path: PathBuf,
    required: bool,
    default_stdio_cwd: Option<PathBuf>,
    // Immutable request configuration; never read from or written to disk.
    session_bytes: Option<Arc<[u8]>>,
}

impl ConfigSource {
    pub(crate) fn required(path: PathBuf) -> Self {
        Self {
            path,
            required: true,
            default_stdio_cwd: None,
            session_bytes: None,
        }
    }

    pub(crate) fn optional_project(path: PathBuf, cwd: PathBuf) -> Self {
        Self {
            path,
            required: false,
            default_stdio_cwd: Some(cwd),
            session_bytes: None,
        }
    }
}

pub(crate) trait IntoConfigSources {
    fn into_config_sources(self) -> Vec<ConfigSource>;
}

impl IntoConfigSources for Vec<ConfigSource> {
    fn into_config_sources(self) -> Vec<ConfigSource> {
        self
    }
}

impl<P: AsRef<Path>> IntoConfigSources for Option<P> {
    fn into_config_sources(self) -> Vec<ConfigSource> {
        self.map(|path| ConfigSource::required(path.as_ref().to_path_buf()))
            .into_iter()
            .collect()
    }
}

#[derive(Clone)]
struct SourceState {
    source: ConfigSource,
    raw: Option<Vec<u8>>,
}

#[derive(Clone)]
struct PreparedServer {
    config: McpServerConfig,
    record: ServerRecord,
}

#[derive(Clone)]
enum ServerStatus {
    Uninitialized,
    Connected,
    AuthenticationRequired,
    Pending(Arc<AuthFlowState>),
    Error(String),
}

impl ServerStatus {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Uninitialized => "available",
            Self::Connected => "authenticated",
            Self::AuthenticationRequired => "authentication_required",
            Self::Pending(flow) if flow.abandoned.load(Ordering::Acquire) => "error",
            Self::Pending(_) => "pending",
            Self::Error(_) => "error",
        }
    }
}

struct AuthFlowState {
    abandoned: AtomicBool,
}

impl AuthFlowState {
    fn new() -> Self {
        Self {
            abandoned: AtomicBool::new(false),
        }
    }
    fn check(&self) -> Result<(), String> {
        if self.abandoned.load(Ordering::Acquire) {
            Err(
                "MCP authentication flow lost its worker; replace its configuration before reuse"
                    .into(),
            )
        } else {
            Ok(())
        }
    }
}

struct AuthFlowObligation(Option<Arc<AuthFlowState>>);
impl AuthFlowObligation {
    fn complete(mut self) {
        self.0 = None;
    }
}
impl Drop for AuthFlowObligation {
    fn drop(&mut self) {
        if let Some(flow) = &self.0 {
            flow.abandoned.store(true, Ordering::Release);
        }
    }
}

struct AuthorizationAttempt {
    server: String,
    fingerprint: Vec<u8>,
    request: AuthRequest,
    pending: auth::PendingAuthorization,
    session_id: String,
    event_generation: Option<u64>,
    identity: Arc<AuthFlowState>,
    expected: Option<Arc<OAuthSession>>,
}

impl ServerStatus {
    fn check_available(&self) -> Result<(), String> {
        match self {
            Self::Pending(flow) => {
                flow.check()?;
                Err("MCP interactive authentication is pending".into())
            }
            _ => Ok(()),
        }
    }
    fn error(&self) -> Option<&str> {
        match self {
            Self::Error(error) => Some(error),
            Self::Pending(flow) if flow.abandoned.load(Ordering::Acquire) => Some(
                "MCP authentication flow lost its worker; replace its configuration before reuse",
            ),
            _ => None,
        }
    }
}

#[derive(Clone)]
struct PendingRecord {
    login: credentials::Lease,
    identity: Arc<AuthFlowState>,
    url: String,
    fingerprint: Vec<u8>,
    abort: tokio::task::AbortHandle,
}

impl PendingRecord {
    async fn response(&self, name: &str) -> Result<Value, ToolError> {
        let mut response = Map::from_iter([
            ("server".into(), Value::from(name)),
            ("status".into(), Value::from("pending")),
        ]);
        match self.login.remaining().await {
            Ok(seconds) => {
                response.insert("url".into(), Value::from(self.url.clone()));
                response.insert("expires_in_seconds".into(), Value::from(seconds));
            }
            // Browser consent completed while the callback waited for the
            // operation gate. The URL is spent; publication is still pending.
            Err(_) if self.login.valid().await.map_err(ToolError::Unavailable)? => {
                response.insert("connecting".into(), Value::Bool(true));
            }
            Err(error) => return Err(ToolError::Unavailable(error)),
        }
        Ok(Value::Object(response))
    }
}

struct OAuthSession {
    login: Option<credentials::Lease>,
    machine: Option<(String, machine::Config)>,
    machine_expires: AtomicU64,
    manager: Mutex<AuthorizationManager>,
    tokens: std::sync::Mutex<OAuthSessionTokens>,
    // Cleanup identity survives token poisoning. Only a new reservation advances it,
    // while holding tokens; an isolated owner never admits another reservation.
    generation: AtomicU64,
    refresh_settled: tokio::sync::Notify,
}

struct OAuthSessionTokens {
    // A stateless Events request can renew without reconnecting the SDK.
    // Publishing a token to the SDK supersedes this session-local override.
    event_token: Option<zeroize::Zeroizing<String>>,
    applied: String,
    pending: Option<PendingRefresh>,
}

enum PendingRefresh {
    Refreshing { generation: u64, cancelled: bool },
    Ready { generation: u64, token: String },
    Failed { generation: u64 },
}

enum OpportunisticRefresh {
    Apply { token: String, generation: u64 },
    Coalesced,
}

// Own abnormal-exit isolation in the work itself, not in a JoinHandle waiter:
// detached refreshes can outlive the caller that would otherwise observe a panic.
struct RefreshCompletionGuard(Option<(Arc<OAuthSession>, u64)>);

impl RefreshCompletionGuard {
    fn complete(mut self) {
        if let Some((session, _)) = self.0.take() {
            // The backend lease and token guards have already been released.
            session.refresh_settled.notify_waiters();
        }
    }
}

impl Drop for RefreshCompletionGuard {
    fn drop(&mut self) {
        if let Some((session, generation)) = &self.0 {
            let mut current = session.generation.load(Ordering::Acquire);
            while current & OAuthSession::GENERATION == *generation {
                match session.generation.compare_exchange(
                    current,
                    current | OAuthSession::ISOLATED,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => break,
                    Err(actual) => current = actual,
                }
            }
            session.refresh_settled.notify_waiters();
        }
    }
}

// Coordinates backend mutations with registry publication. The shared terminal
// fence remains observable even when the runtime containing this future is gone.
struct BackendPublication<'a> {
    manager: Option<tokio::sync::MutexGuard<'a, McpServerManager>>,
    healthy: Arc<AtomicBool>,
    armed: bool,
}
impl BackendPublication<'_> {
    fn backend(&mut self) -> Result<&mut McpServerManager, String> {
        self.manager
            .as_deref_mut()
            .ok_or_else(|| "MCP backend publication already released its manager".into())
    }
    fn release_backend(&mut self) {
        drop(self.manager.take());
    }
    fn complete(mut self) {
        self.armed = false;
    }
}
impl Drop for BackendPublication<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.healthy.store(false, Ordering::Release);
        }
        // Any still-owned manager guard unlocks only after this terminal fence.
    }
}

// The SDK retains applied credentials even if the subsequent catalog fetch
// fails. Publish the same OAuth owner so an explicit retry can reconnect.
struct AppliedCredentials<'a> {
    publication: BackendPublication<'a>,
    connection: Result<(), McpError>,
}

impl AppliedCredentials<'_> {
    fn challenge(&self) -> Option<&AuthRequest> {
        match &self.connection {
            Err(McpError::AuthRequired(request)) => Some(request),
            _ => None,
        }
    }

    fn status(&self) -> ServerStatus {
        match &self.connection {
            Ok(()) => ServerStatus::Connected,
            Err(McpError::AuthRequired(_)) => ServerStatus::AuthenticationRequired,
            Err(error) => ServerStatus::Error(format!(
                "could not connect authenticated MCP server: {error}"
            )),
        }
    }

    fn complete(self) -> Result<(), String> {
        self.publication.complete();
        self.connection
            .map_err(|error| format!("could not connect authenticated MCP server: {error}"))
    }
}

struct BackendLease<'a> {
    manager: tokio::sync::MutexGuard<'a, AuthorizationManager>,
    session: &'a OAuthSession,
    armed: bool,
}

impl BackendLease<'_> {
    fn complete(mut self) {
        self.armed = false;
    }
}

impl Drop for BackendLease<'_> {
    fn drop(&mut self) {
        if self.armed {
            // The manager field is still locked here. A waiter cannot enter the
            // interrupted backend before the terminal fence is visible.
            self.session.isolate();
        }
    }
}

// This owner survives in the session phase until exact-generation acknowledgment.
// Its destructor runs even if the spawned cleanup future is never first-polled.
struct CleanupObligation {
    session: Arc<OAuthSession>,
    expected: u64,
    armed: bool,
}

impl CleanupObligation {
    fn claim(session: &Arc<OAuthSession>) -> Result<Self, OAuthSessionError> {
        let mut current = session.generation.load(Ordering::Acquire);
        loop {
            // This is cleanup ownership, not admission: even isolated sessions
            // need registry removal. Preserve isolation and reject duplicate owners.
            if current & OAuthSession::CLEANUP != 0 {
                return Err(OAuthSessionError::CleanupPending);
            }
            let pending = current | OAuthSession::CLEANUP;
            match session.generation.compare_exchange(
                current,
                pending,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(Self {
                        session: Arc::clone(session),
                        expected: pending,
                        armed: true,
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    fn generation(&self) -> u64 {
        self.expected & OAuthSession::GENERATION
    }

    fn acknowledge(mut self) -> Result<(), OAuthSessionError> {
        let result = self.session.generation.compare_exchange(
            self.expected,
            self.expected & !OAuthSession::CLEANUP,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        self.armed = false;
        match result {
            Ok(_) => Ok(()),
            Err(actual) if actual & OAuthSession::ISOLATED != 0 => Err(OAuthSessionError::Isolated),
            Err(_) => Err(OAuthSessionError::GenerationRetired),
        }
    }
}

impl Drop for CleanupObligation {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.session.generation.compare_exchange(
                self.expected,
                self.generation() | OAuthSession::ISOLATED,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }
}

#[derive(Debug)]
enum OAuthSessionError {
    Refresh(String),
    RefreshFailed { generation: u64, error: String },
    Isolated,
    CleanupPending,
    GenerationRetired,
}

impl std::fmt::Display for OAuthSessionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refresh(error) | Self::RefreshFailed { error, .. } => formatter.write_str(error),
            Self::CleanupPending => formatter.write_str("MCP OAuth session cleanup is pending; retry after the owning generation settles"),
            Self::GenerationRetired => formatter.write_str("MCP OAuth generation was cancelled or superseded; retry the operation"),
            Self::Isolated => formatter.write_str(
                "MCP OAuth session is isolated after an interrupted token transition; replace its configuration before reuse",
            ),
        }
    }
}

impl From<String> for OAuthSessionError {
    fn from(error: String) -> Self {
        Self::Refresh(error)
    }
}

impl From<&str> for OAuthSessionError {
    fn from(error: &str) -> Self {
        Self::Refresh(error.into())
    }
}

impl OAuthSession {
    fn new(manager: AuthorizationManager, access_token: String) -> Self {
        Self {
            login: None,
            machine: None,
            machine_expires: AtomicU64::new(0),
            manager: Mutex::new(manager),
            tokens: std::sync::Mutex::new(OAuthSessionTokens {
                event_token: None,
                applied: access_token,
                pending: None,
            }),
            generation: AtomicU64::new(0),
            refresh_settled: tokio::sync::Notify::new(),
        }
    }

    // Generation and terminal state share one atomic word: reservation CAS cannot
    // erase isolation, and cleanup can identify the frozen generation without tokens.
    const ISOLATED: u64 = 1 << 63;
    const CLEANUP: u64 = 1 << 62;
    const GENERATION: u64 = Self::CLEANUP - 1;

    fn current_generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire) & Self::GENERATION
    }

    fn isolate(&self) -> OAuthSessionError {
        self.generation.fetch_or(Self::ISOLATED, Ordering::AcqRel);
        OAuthSessionError::Isolated
    }

    fn check_phase(&self, phase: u64) -> Result<(), OAuthSessionError> {
        // Classify one observation: CLEANUP may become ISOLATED without an
        // intervening usable state. Poison remains an independent terminal check.
        if self.tokens.is_poisoned() {
            Err(self.isolate())
        } else if phase & Self::ISOLATED != 0 {
            Err(OAuthSessionError::Isolated)
        } else if phase & Self::CLEANUP != 0 {
            Err(OAuthSessionError::CleanupPending)
        } else {
            Ok(())
        }
    }

    fn check_usable(&self) -> Result<(), OAuthSessionError> {
        self.check_phase(self.generation.load(Ordering::Acquire))
    }

    fn check_completion(&self, generation: u64) -> Result<(), OAuthSessionError> {
        let phase = self.generation.load(Ordering::Acquire);
        // The exact generation may complete while cleanup owns settlement.
        self.check_phase(phase & !Self::CLEANUP)?;
        if phase & Self::GENERATION != generation {
            return Err(OAuthSessionError::GenerationRetired);
        }
        Ok(())
    }

    // The caller holds tokens and has not published a pending refresh yet.
    // Cleanup claims deliberately do not need that lock, so both the initial
    // observation and a failed reservation CAS must be classified without mutation.
    fn reserve_generation(&self, previous: u64) -> Result<u64, OAuthSessionError> {
        self.check_phase(previous)?;
        let generation = previous
            .checked_add(1)
            .filter(|generation| *generation < Self::CLEANUP)
            .ok_or_else(|| self.isolate())?;
        self.generation
            .compare_exchange(previous, generation, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|actual| match self.check_phase(actual) {
                Err(error) => error,
                Ok(()) => OAuthSessionError::GenerationRetired,
            })?;
        Ok(generation)
    }

    fn lock_completion_tokens(
        &self,
        generation: u64,
    ) -> Result<std::sync::MutexGuard<'_, OAuthSessionTokens>, OAuthSessionError> {
        self.check_completion(generation)?;
        let tokens = self.tokens.lock().map_err(|_| self.isolate())?;
        self.check_completion(generation)?;
        Ok(tokens)
    }

    fn lock_tokens(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, OAuthSessionTokens>, OAuthSessionError> {
        self.check_usable()?;
        let tokens = self.tokens.lock().map_err(|_| self.isolate())?;
        self.check_usable()?;
        Ok(tokens)
    }

    async fn refresh_backend(
        &self,
        manager: &mut AuthorizationManager,
        storage: &CredentialStorage,
        rejected: &str,
    ) -> Result<String, String> {
        if let Some((url, config)) = &self.machine {
            // The existing manager mutex and operation gate serialize acquisition.
            // Prepare completely before replacing; cancellation leaves the old pair
            // untouched, and BackendLease isolates interrupted publication.
            let started = machine::now();
            let (token, replacement) = machine::authenticate(url, config).await?;
            let expires = machine::expiry(&replacement, started).await?;
            *manager = replacement;
            self.machine_expires.store(expires, Ordering::Release);
            Ok(token)
        } else {
            auth::refresh(manager, storage, rejected)
                .await
                .map_err(|error| error.to_string())
        }
    }

    async fn refresh(
        self: &Arc<Self>,
        credential_storage: &CredentialStorage,
    ) -> Result<String, OAuthSessionError> {
        let rejected_token = self.lock_tokens()?.applied.clone();
        let manager = self.manager.lock().await;
        self.check_usable()?;
        let mut backend = BackendLease {
            manager,
            session: self,
            armed: true,
        };
        let result = async {
            let refreshed = self
                .refresh_backend(&mut backend.manager, credential_storage, &rejected_token)
                .await
                .map_err(|error| error.to_string());
            let mut tokens = self.lock_tokens()?;
            let token = refreshed?;
            tokens.applied = token.clone();
            tokens.event_token = None;
            tokens.pending = None;
            Ok(token)
        }
        .await;
        backend.complete();
        result
    }

    async fn opportunistic_refresh(
        self: &Arc<Self>,
        credential_storage: &CredentialStorage,
    ) -> Result<OpportunisticRefresh, OAuthSessionError> {
        let (observed_token, generation) = {
            let mut tokens = self.lock_tokens()?;
            if tokens.pending.is_some() {
                return Ok(OpportunisticRefresh::Coalesced);
            }
            let observed_token = tokens.applied.clone();
            let previous = self.generation.load(Ordering::Acquire);
            let generation = self.reserve_generation(previous)?;
            tokens.pending = Some(PendingRefresh::Refreshing {
                generation,
                cancelled: false,
            });
            (observed_token, generation)
        };
        let session = Arc::clone(self);
        let credential_storage = credential_storage.clone();
        let completion = RefreshCompletionGuard(Some((Arc::clone(self), generation)));
        tokio::spawn(async move {
            let result = async {
                let manager = session.manager.lock().await;
                session.check_completion(generation)?;
                let mut backend = BackendLease {
                    manager,
                    session: &session,
                    armed: true,
                };
                let result = async {
                    let refreshed = session
                        .refresh_backend(&mut backend.manager, &credential_storage, &observed_token)
                        .await
                        .map_err(|error| error.to_string());
                    let mut tokens = session.lock_completion_tokens(generation)?;
                    let cancelled = match tokens.pending {
                        Some(PendingRefresh::Refreshing {
                            generation: current,
                            cancelled,
                        }) if current == generation => cancelled,
                        _ => return Err(OAuthSessionError::GenerationRetired),
                    };
                    if cancelled {
                        tokens.pending = None;
                        return Err(OAuthSessionError::GenerationRetired);
                    }
                    match refreshed {
                        Ok(token) => {
                            tokens.pending = Some(PendingRefresh::Ready {
                                generation,
                                token: token.clone(),
                            });
                            Ok(OpportunisticRefresh::Apply { token, generation })
                        }
                        Err(error) => {
                            tokens.pending = Some(PendingRefresh::Failed { generation });
                            Err(OAuthSessionError::RefreshFailed { generation, error })
                        }
                    }
                }
                .await;
                backend.complete();
                result
            }
            .await;
            completion.complete();
            result
        })
        .await
        .map_err(|_| self.isolate())?
    }

    async fn wait_for_refresh_settlement(&self, generation: u64) -> Result<(), OAuthSessionError> {
        loop {
            let notified = self.refresh_settled.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let waiting = match self.lock_completion_tokens(generation) {
                Ok(tokens) => {
                    matches!(&tokens.pending, Some(PendingRefresh::Refreshing { generation: current, .. }) if *current == generation)
                }
                Err(OAuthSessionError::Isolated) => false,
                Err(error) => return Err(error),
            };
            if !waiting {
                return Ok(());
            }
            notified.await;
        }
    }

    fn finish_replay(
        &self,
        generation: u64,
        commit: bool,
    ) -> Result<Option<u64>, OAuthSessionError> {
        let mut tokens = self.lock_completion_tokens(generation)?;
        let Some(pending) = tokens.pending.take() else {
            return Ok(None);
        };
        let generation = match pending {
            PendingRefresh::Failed { generation } => generation,
            PendingRefresh::Ready { generation, token } => {
                if commit {
                    tokens.applied = token;
                    tokens.event_token = None;
                }
                generation
            }
            PendingRefresh::Refreshing { generation, .. } => {
                tokens.pending = Some(PendingRefresh::Refreshing {
                    generation,
                    cancelled: true,
                });
                generation
            }
        };
        Ok(Some(generation))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct McpEvent {
    pub message: String,
    delivery: Option<Arc<subscriptions::Delivery>>,
    batch: bool,
}

impl McpEvent {
    // The actor is the only consumer. Its acquire-load claims the event for
    // synchronous input submission. Retirement before this point suppresses
    // delivery; retirement after it cannot revoke an already admitted input.
    pub(crate) fn claim(&self) -> bool {
        self.is_live()
    }
    fn is_live(&self) -> bool {
        self.delivery.as_ref().is_none_or(|d| d.is_live())
    }
    pub(crate) fn is_batch(&self) -> bool {
        self.batch
    }

    pub(crate) fn notification(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            delivery: None,
            batch: false,
        }
    }
}

pub(crate) struct McpSubscription {
    session_id: String,
    generation: u64,
    routes: EventRoutes,
    receiver: mpsc::UnboundedReceiver<McpEvent>,
    batches: mpsc::Receiver<McpEvent>,
    retry: Option<McpEvent>,
    prefer_batch: bool,
    changed: Arc<tokio::sync::Notify>,
}

impl McpSubscription {
    // ACP owns a dequeued occurrence until input commit. A Stop racing that
    // commit returns it here before we take another batch from the queue.
    pub(crate) fn retry(&mut self, event: McpEvent) {
        if event.is_batch() && event.is_live() {
            self.retry = Some(event);
        }
    }

    pub(crate) async fn recv(&mut self) -> Option<McpEvent> {
        if let Some(event) = self.retry.take().filter(McpEvent::is_live) {
            return Some(event);
        }
        while let Some(event) = std::future::poll_fn(|cx| {
            if self.prefer_batch {
                if let std::task::Poll::Ready(event) = self.batches.poll_recv(cx) {
                    return std::task::Poll::Ready(event);
                }
                self.receiver.poll_recv(cx)
            } else {
                if let std::task::Poll::Ready(event) = self.receiver.poll_recv(cx) {
                    return std::task::Poll::Ready(event);
                }
                self.batches.poll_recv(cx)
            }
        })
        .await
        {
            self.prefer_batch = !event.is_batch();
            if event.delivery.as_ref().is_none_or(|d| d.consume()) {
                return Some(event);
            }
        }
        None
    }
}

impl Drop for McpSubscription {
    fn drop(&mut self) {
        // Poison isolates the registry: neither cleanup nor delivery may trust it.
        // Remove only our generation, and retire the key/sender after unlocking.
        let retired = if let Ok(mut routes) = self.routes.lock() {
            if routes
                .get(&self.session_id)
                .is_some_and(|route| route.generation == self.generation)
            {
                routes.remove_entry(&self.session_id)
            } else {
                None
            }
        } else {
            None
        };
        drop(retired);
        self.changed.notify_waiters();
    }
}

struct AuthRecorder {
    healthy: Arc<AtomicBool>,
    challenges: Arc<Mutex<BTreeMap<String, AuthRequest>>>,
    servers: Arc<RwLock<BTreeMap<String, ServerRecord>>>,
    oauth_sessions: OAuthSessions,
    active_replays: ActiveReplays,
    credential_storage: CredentialStorage,
}

fn same_oauth_owner(
    current: Option<&Arc<OAuthSession>>,
    expected: Option<&Arc<OAuthSession>>,
) -> bool {
    match (current, expected) {
        (Some(current), Some(expected)) => Arc::ptr_eq(current, expected),
        (None, None) => true,
        _ => false,
    }
}

#[async_trait]
impl McpAuthResponder for AuthRecorder {
    async fn resolve(&self, request: AuthRequest) -> Result<AuthResolution, McpError> {
        if !self.healthy.load(Ordering::Acquire) {
            return Err(McpError::AuthResolution("MCP runtime backend publication was interrupted; create a new runtime before reuse".into()));
        }
        let server = request.server_id().unwrap_or("unknown").to_string();
        let record = self.servers.read().await.get(&server).cloned();
        if let Some(record) = &record {
            record
                .status
                .check_available()
                .map_err(McpError::AuthResolution)?;
        }
        if record
            .as_ref()
            .and_then(|record| record.oauth.as_ref())
            .and_then(auth::Config::workload)
            .is_some()
        {
            return Err(McpError::AuthResolution(
                "workload MCP authentication failed; check the provisioned workload identity"
                    .into(),
            ));
        }
        let session = self.oauth_sessions.lock().await.get(&server).cloned();
        if let Some(session) = &session {
            session
                .check_usable()
                .map_err(|error| McpError::AuthResolution(error.to_string()))?;
        }
        let refreshable = record
            .as_ref()
            .is_some_and(|record| can_opportunistically_refresh(&request, record));
        let mut failed_generation = None;
        if let Some(session) = session.as_ref().filter(|_| refreshable) {
            match session
                .opportunistic_refresh(&self.credential_storage)
                .await
            {
                Err(
                    error @ (OAuthSessionError::Isolated
                    | OAuthSessionError::CleanupPending
                    | OAuthSessionError::GenerationRetired),
                ) => {
                    return Err(McpError::AuthResolution(error.to_string()));
                }
                Ok(OpportunisticRefresh::Coalesced) => {
                    return Err(McpError::AuthResolution(format!(
                        "MCP credentials for {server} were refreshed by another request; retry the tool call"
                    )));
                }
                Ok(OpportunisticRefresh::Apply { token, generation }) => {
                    // Prepare the returned credential object before publishing ownership.
                    let mut credentials = MetadataMap::new();
                    credentials.insert(
                        "access_token".into(),
                        Value::String(admission::bearer(session.login.as_ref(), token)),
                    );
                    let response = AuthResolution::provided(request.clone(), credentials);
                    let mut challenges = self.challenges.lock().await;
                    let sessions = self.oauth_sessions.lock().await;
                    let mut active = self.active_replays.lock().await;
                    let servers = self.servers.read().await;
                    if !self.healthy.load(Ordering::Acquire) {
                        return Err(McpError::AuthResolution("MCP runtime is isolated".into()));
                    }
                    if let Some(record) = servers.get(&server) {
                        record
                            .status
                            .check_available()
                            .map_err(McpError::AuthResolution)?;
                    }
                    let tokens = session
                        .lock_tokens()
                        .map_err(|error| McpError::AuthResolution(error.to_string()))?;
                    if !same_oauth_owner(sessions.get(&server), Some(session))
                        || !servers.get(&server).is_some_and(|current| {
                            record
                                .as_ref()
                                .is_some_and(|prior| current.fingerprint == prior.fingerprint)
                        })
                        || session.current_generation() != generation
                        || !matches!(&tokens.pending, Some(PendingRefresh::Ready { generation: current, .. }) if *current == generation)
                    {
                        return Err(McpError::AuthResolution(
                            "MCP authentication ownership changed before publication".into(),
                        ));
                    }
                    // Allocation affects only prepared maps. The commit itself is
                    // await-free, allocation-free, and visible under all guards.
                    let mut next_challenges = challenges.clone();
                    let mut next_active = active.clone();
                    // A silent refresh cannot satisfy a pending resource scope upgrade.
                    if !next_challenges
                        .get(&server)
                        .is_some_and(resource_scope_denied)
                    {
                        next_challenges.insert(server.clone(), request);
                    }
                    next_active.insert(server, generation);
                    let retired_challenges = std::mem::replace(&mut *challenges, next_challenges);
                    let retired_active = std::mem::replace(&mut *active, next_active);
                    drop(tokens);
                    drop(servers);
                    drop(active);
                    drop(sessions);
                    drop(challenges);
                    drop((retired_challenges, retired_active));
                    return Ok(response);
                }
                Err(OAuthSessionError::RefreshFailed { generation, .. }) => {
                    failed_generation = Some(generation);
                }
                Err(error @ OAuthSessionError::Refresh(_)) => {
                    return Err(McpError::AuthResolution(error.to_string()));
                }
            }
        }
        let mut challenges = self.challenges.lock().await;
        let sessions = self.oauth_sessions.lock().await;
        let mut servers = self.servers.write().await;
        if !same_oauth_owner(sessions.get(&server), session.as_ref()) {
            return Err(McpError::AuthResolution(
                "MCP authentication owner changed before challenge publication".into(),
            ));
        }
        if !self.healthy.load(Ordering::Acquire) {
            return Err(McpError::AuthResolution("MCP runtime is isolated".into()));
        }
        let tokens = session
            .as_ref()
            .map(|session| session.lock_tokens())
            .transpose()
            .map_err(|error| McpError::AuthResolution(error.to_string()))?;
        if let Some(generation) = failed_generation
            && !tokens.as_ref().is_some_and(|tokens| matches!(&tokens.pending, Some(PendingRefresh::Failed { generation: current }) if *current == generation)) {
            return Err(McpError::AuthResolution(OAuthSessionError::GenerationRetired.to_string()));
        }
        if let Some(record) = servers.get(&server) {
            record
                .status
                .check_available()
                .map_err(McpError::AuthResolution)?;
        }
        let retired = if let Some(current) = servers.get_mut(&server)
            && record
                .as_ref()
                .is_some_and(|prior| current.fingerprint == prior.fingerprint)
        {
            let mut next = challenges.clone();
            let keep_grant = resource_scope_denied(&request);
            next.insert(server.clone(), request);
            Some((
                std::mem::replace(&mut *challenges, next),
                (!keep_grant).then(|| {
                    std::mem::replace(&mut current.status, ServerStatus::AuthenticationRequired)
                }),
            ))
        } else {
            None
        };
        drop(tokens);
        drop(servers);
        drop(sessions);
        drop(challenges);
        drop(retired);
        Err(McpError::AuthResolution(format!(
            "authentication required for MCP server {server}; call auth with that server name"
        )))
    }
}

fn connect_auth_request(server: &str) -> AuthRequest {
    AuthRequest {
        id: format!("stored:{server}"),
        provider: "oauth".into(),
        operation: AuthOperation::McpConnect {
            server_id: server.into(),
            metadata: MetadataMap::new(),
        },
        challenge: MetadataMap::new(),
    }
}

fn challenge_requires_interactive_authorization(challenge: &MetadataMap) -> bool {
    challenge
        .get("required_scope")
        .and_then(Value::as_str)
        .is_some()
        || challenge.get("insufficient_scope").and_then(Value::as_bool) == Some(true)
}

// An interactive scope upgrade for one resource does not invalidate the
// existing grant for tools. Keep the challenge available to explicit auth.
fn resource_scope_denied(request: &AuthRequest) -> bool {
    matches!(request.operation, AuthOperation::McpResourceRead { .. })
        && challenge_requires_interactive_authorization(&request.challenge)
}

fn agentkit_replay_rejected(error: &str) -> bool {
    error.contains(AGENTKIT_REPLAY_REJECTED)
}

fn agentkit_auth_not_applied(error: &str) -> bool {
    error.contains(AGENTKIT_RESPONDER_FAILED) || error.contains(AGENTKIT_APPLY_AUTH_FAILED)
}

fn serializes_tool_calls(record: &ServerRecord) -> bool {
    record.url.is_some() && !record.static_authorization
}

fn can_opportunistically_refresh(request: &AuthRequest, record: &ServerRecord) -> bool {
    record.url.is_some()
        && !record.static_authorization
        && matches!(record.status, ServerStatus::Connected)
        && matches!(
            &request.operation,
            AuthOperation::McpToolCall { .. } | AuthOperation::McpResourceRead { .. }
        )
        && request.challenge.get("flow_kind").and_then(Value::as_str) == Some("http_bearer")
        && !challenge_requires_interactive_authorization(&request.challenge)
}

fn resolve_stdio_cwd(cwd: Option<&Path>, default: Option<&Path>) -> Option<PathBuf> {
    match cwd {
        Some(cwd) if cwd.is_relative() => default
            .map(|base| base.join(cwd))
            .or_else(|| Some(cwd.to_path_buf())),
        Some(cwd) => Some(cwd.to_path_buf()),
        None => default.map(Path::to_path_buf),
    }
}

fn prepare_config(
    bytes: &[u8],
    path: &Path,
    default_stdio_cwd: Option<&Path>,
) -> Result<PreparedConfiguration, String> {
    let config: Config = serde_json::from_slice(bytes)
        .map_err(|error| format!("invalid MCP config {}: {error}", path.display()))?;
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|error| format!("invalid MCP config {}: {error}", path.display()))?;
    let raw_entries = value
        .get("mcpServers")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            format!(
                "invalid MCP config {}: mcpServers must be an object",
                path.display()
            )
        })?;
    let mut entries = raw_entries
        .iter()
        .map(|(name, value)| {
            serde_json::to_vec(value)
                .map(|bytes| (name.clone(), bytes))
                .map_err(|error| format!("could not encode MCP server {name:?}: {error}"))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    let mut prepared = BTreeMap::new();
    for (id, server) in config.mcp_servers {
        if id.trim().is_empty() {
            return Err("MCP server names must not be empty".into());
        }
        let mut fingerprint = entries.get(&id).cloned().ok_or_else(|| {
            format!(
                "invalid MCP config {}: missing server {id:?}",
                path.display()
            )
        })?;
        let effective_cwd = match &server {
            Server::Stdio(server) => resolve_stdio_cwd(server.cwd.as_deref(), default_stdio_cwd),
            Server::Http(_) => None,
        };
        if let Some(cwd) = &effective_cwd {
            fingerprint.push(0);
            fingerprint.extend_from_slice(cwd.as_os_str().as_encoded_bytes());
        }
        entries.insert(id.clone(), fingerprint.clone());
        let (binding, record) = prepare_server(&id, server, fingerprint, effective_cwd.as_deref())?;
        prepared.insert(
            id.clone(),
            PreparedServer {
                config: McpServerConfig::new(id, binding),
                record,
            },
        );
    }
    Ok((prepared, entries))
}

fn validate_server_names<'a>(names: impl Iterator<Item = &'a String>) -> Result<(), String> {
    let names = names.collect::<Vec<_>>();
    for (index, name) in names.iter().enumerate() {
        if name.as_str() == sound::SERVER || name.starts_with("openaiapps_") {
            return Err(format!(
                "MCP server name {name:?} is reserved for ChatGPT Sound"
            ));
        }
        for other in &names[index + 1..] {
            if name
                .strip_prefix(other.as_str())
                .is_some_and(|rest| rest.starts_with('_'))
                || other
                    .strip_prefix(name.as_str())
                    .is_some_and(|rest| rest.starts_with('_'))
            {
                return Err(format!(
                    "MCP server names {name:?} and {other:?} produce ambiguous tool names"
                ));
            }
        }
    }
    Ok(())
}

fn prepare_server(
    id: &str,
    server: Server,
    fingerprint: Vec<u8>,
    effective_stdio_cwd: Option<&Path>,
) -> Result<(McpTransportBinding, ServerRecord), String> {
    match server {
        Server::Stdio(server) => {
            if server.command.trim().is_empty() {
                return Err(format!("MCP server {id} has an empty command"));
            }
            if !(1..usize::MAX).contains(&server.max_line_length) {
                return Err(format!(
                    "MCP server {id}: max_line_length must be between 1 and {} bytes",
                    usize::MAX - 1
                ));
            }
            let mut transport = StdioTransportConfig::new(server.command)
                .with_max_line_length(server.max_line_length);
            transport.args = server.args;
            transport.env = server.env.into_iter().collect();
            transport.cwd = effective_stdio_cwd.map(Path::to_path_buf);
            Ok((
                McpTransportBinding::Stdio(transport),
                ServerRecord {
                    description: server.description.unwrap_or_else(|| id.to_string()),
                    url: None,
                    oauth: None,
                    static_authorization: false,
                    fingerprint,
                    plugin_owned: false,
                    catalog_stale: false,
                    catalog_error: None,
                    subscription: None,
                    discovery_challenges: None,
                    attempted_login: None,
                    stdio_attempt: None,
                    status: ServerStatus::Uninitialized,
                },
            ))
        }
        Server::Http(server) => {
            if server.url.trim().is_empty() {
                return Err(format!("MCP server {id} has an empty URL"));
            }
            let authorization_header = server
                .headers
                .keys()
                .any(|name| name.eq_ignore_ascii_case("authorization"));
            if server.auth.is_some() && (server.bearer_token.is_some() || authorization_header) {
                return Err(format!(
                    "MCP server {id} cannot use both OAuth and static authorization"
                ));
            }
            if let Some(config) = server.auth.as_ref().and_then(auth::Config::machine) {
                config.validate()?;
                machine::validate_transport_url(&server.url)?;
            }
            let mut transport = StreamableHttpTransportConfig::new(server.url.clone());
            let static_authorization = server.bearer_token.is_some() || authorization_header;
            if let Some(token) = server.bearer_token {
                transport = transport.with_bearer_token(token);
            }
            for (name, value) in server.headers {
                transport = transport
                    .with_header(name.as_str(), value.as_str())
                    .map_err(|error| format!("invalid MCP config for {id}: {error}"))?;
            }
            if let Some(config) = server.auth.as_ref().and_then(auth::Config::workload) {
                transport = transport.with_http_client(Arc::new(workload::Client::new(
                    &server.url,
                    config.clone(),
                )?));
            }
            Ok((
                McpTransportBinding::StreamableHttp(transport),
                ServerRecord {
                    description: server.description.unwrap_or_else(|| id.to_string()),
                    url: Some(server.url),
                    oauth: server.auth,
                    static_authorization,
                    fingerprint,
                    plugin_owned: false,
                    catalog_stale: false,
                    catalog_error: None,
                    subscription: None,
                    discovery_challenges: None,
                    attempted_login: None,
                    stdio_attempt: None,
                    status: ServerStatus::Uninitialized,
                },
            ))
        }
    }
}

fn plugin_text(path: &Path, field: &str, alias: &str) -> Result<String, String> {
    path.to_str().map(str::to_owned).ok_or_else(|| {
        format!(
            "plugin {alias:?} has a non-UTF-8 {field} path: {}",
            path.display()
        )
    })
}

fn expand_plugin_value(value: &str, root: &str, data: &str) -> String {
    const ROOT: &str = "${PLUGIN_ROOT}";
    const DATA: &str = "${PLUGIN_DATA}";
    let mut output = String::with_capacity(value.len());
    let mut remaining = value;
    while let Some(index) = [remaining.find(ROOT), remaining.find(DATA)]
        .into_iter()
        .flatten()
        .min()
    {
        output.push_str(&remaining[..index]);
        remaining = &remaining[index..];
        if remaining.starts_with(ROOT) {
            output.push_str(root);
            remaining = &remaining[ROOT.len()..];
        } else {
            output.push_str(data);
            remaining = &remaining[DATA.len()..];
        }
    }
    output.push_str(remaining);
    output
}

enum PluginServerError {
    Invalid(String),
    Unavailable(String),
}

impl PluginServerError {
    fn from_io(error: &std::io::Error, message: String) -> Self {
        match error.kind() {
            std::io::ErrorKind::NotADirectory => Self::Invalid(message),
            _ => Self::Unavailable(message),
        }
    }
}

fn contained_plugin_path(
    path: PathBuf,
    root: &Path,
    context: &str,
) -> Result<PathBuf, PluginServerError> {
    let mut ancestor = path.clone();
    let mut suffix = Vec::new();
    loop {
        match crate::resilient_fs::symlink_metadata(&ancestor) {
            Ok(_) => break,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let component = ancestor.file_name().ok_or_else(|| {
                    PluginServerError::Invalid(format!(
                        "plugin MCP {context} path has no existing ancestor"
                    ))
                })?;
                suffix.push(component.to_os_string());
                ancestor.pop();
            }
            Err(error) => {
                return Err(PluginServerError::from_io(
                    &error,
                    format!(
                        "could not inspect plugin MCP {context} path {}: {error}",
                        ancestor.display()
                    ),
                ));
            }
        }
    }
    let mut resolved = crate::resilient_fs::canonicalize(&ancestor).map_err(|error| {
        PluginServerError::from_io(
            &error,
            format!(
                "could not resolve plugin MCP {context} path {}: {error}",
                ancestor.display()
            ),
        )
    })?;
    if !resolved.starts_with(root) {
        return Err(PluginServerError::Invalid(format!(
            "plugin MCP {context} path resolves outside {}",
            root.display()
        )));
    }
    for component in suffix.into_iter().rev() {
        resolved.push(component);
    }
    Ok(resolved)
}

fn has_stdio_plugin_servers(plugins: &[crate::plugins::ResolvedPluginMcp]) -> bool {
    plugins.iter().any(|plugin| {
        plugin
            .servers
            .iter()
            .any(|server| matches!(server.transport, PluginMcpTransport::Stdio { .. }))
    })
}

fn prepare_plugins(
    plugins: &[crate::plugins::ResolvedPluginMcp],
) -> Result<PreparedConfiguration, String> {
    let mut prepared = BTreeMap::new();
    let mut entries = BTreeMap::new();
    let mut owners = BTreeMap::<String, String>::new();
    for plugin in plugins {
        let root = plugin_text(&plugin.root, "root", &plugin.alias)?;
        let data = plugin_text(&plugin.data_dir, "data", &plugin.alias)?;
        for server in &plugin.servers {
            if let Some(owner) = owners.get(&server.name) {
                tracing::warn!(
                    server = %server.name,
                    plugin = %plugin.alias,
                    owner = %owner,
                    "skipping plugin MCP server already declared by another plugin"
                );
                continue;
            }
            owners.insert(server.name.clone(), plugin.alias.clone());
            match prepare_plugin_server(plugin, server, &root, &data) {
                Ok(server_prepared) => {
                    entries.insert(
                        server.name.clone(),
                        server_prepared.record.fingerprint.clone(),
                    );
                    prepared.insert(server.name.clone(), server_prepared);
                }
                Err(PluginServerError::Invalid(error)) => tracing::warn!(
                    server = %server.name,
                    plugin = %plugin.alias,
                    %error,
                    "skipping plugin MCP server"
                ),
                Err(PluginServerError::Unavailable(error)) => return Err(error),
            }
        }
    }
    Ok((prepared, entries))
}

fn prepare_plugin_server(
    plugin: &crate::plugins::ResolvedPluginMcp,
    server: &PluginMcpServer,
    root: &str,
    data: &str,
) -> Result<PreparedServer, PluginServerError> {
    let description = format!("{} plugin MCP server", plugin.manifest_name);
    let (binding, url, static_authorization) = match &server.transport {
        PluginMcpTransport::Stdio {
            command,
            args,
            env,
            cwd,
        } => {
            let command = if let Some(command) = command.strip_prefix("./") {
                let command =
                    contained_plugin_path(plugin.root.join(command), &plugin.root, "command")?;
                plugin_text(&command, "command", &plugin.alias)
                    .map_err(PluginServerError::Invalid)?
            } else {
                command.clone()
            };
            let mut transport = StdioTransportConfig::new(command)
                .with_max_line_length(DEFAULT_STDIO_MAX_LINE_LENGTH);
            transport.args = args
                .iter()
                .map(|value| expand_plugin_value(value, root, data))
                .collect();
            transport.env = env
                .iter()
                .map(|(name, value)| (name.clone(), expand_plugin_value(value, root, data)))
                .chain([
                    ("PLUGIN_ROOT".to_owned(), root.to_owned()),
                    ("PLUGIN_DATA".to_owned(), data.to_owned()),
                ])
                .collect();
            transport.cwd = match cwd.as_deref() {
                Some("${PLUGIN_ROOT}") => Some(plugin.root.clone()),
                Some("${PLUGIN_DATA}") => Some(plugin.data_dir.clone()),
                Some(cwd) if cwd.starts_with("${PLUGIN_ROOT}/") => Some(contained_plugin_path(
                    plugin.root.join(&cwd["${PLUGIN_ROOT}/".len()..]),
                    &plugin.root,
                    "cwd",
                )?),
                Some(cwd) if cwd.starts_with("${PLUGIN_DATA}/") => {
                    let directory = contained_plugin_path(
                        plugin.data_dir.join(&cwd["${PLUGIN_DATA}/".len()..]),
                        &plugin.data_dir,
                        "data cwd",
                    )?;
                    crate::resilient_fs::create_dir_all(&directory).map_err(|error| {
                        PluginServerError::Unavailable(format!(
                            "could not create cwd for plugin {:?} MCP server {:?} at {}: {error}",
                            plugin.alias,
                            server.name,
                            directory.display()
                        ))
                    })?;
                    Some(
                        crate::resilient_fs::canonicalize(&directory).map_err(|error| {
                            PluginServerError::Unavailable(format!(
                                "could not resolve cwd for plugin {:?} MCP server {:?}: {error}",
                                plugin.alias, server.name
                            ))
                        })?,
                    )
                }
                Some(cwd) if cwd.starts_with("./") => Some(contained_plugin_path(
                    plugin.root.join(&cwd[2..]),
                    &plugin.root,
                    "cwd",
                )?),
                Some(cwd) => {
                    return Err(PluginServerError::Invalid(format!(
                        "plugin {:?} MCP server {:?} has unsupported cwd {cwd:?}",
                        plugin.alias, server.name
                    )));
                }
                None => None,
            };
            crate::resilient_fs::global()
                .require_disk(&plugin.root)
                .map_err(|error| {
                    PluginServerError::Unavailable(format!(
                        "plugin MCP files are not available on disk: {error}"
                    ))
                })?;
            crate::resilient_fs::global()
                .require_disk(&plugin.data_dir)
                .map_err(|error| {
                    PluginServerError::Unavailable(format!(
                        "plugin MCP data directory is not available on disk: {error}"
                    ))
                })?;
            (McpTransportBinding::Stdio(transport), None, false)
        }
        PluginMcpTransport::StreamableHttp { url, headers } => {
            let mut transport = StreamableHttpTransportConfig::new(url.clone());
            for (name, value) in headers {
                transport = transport
                    .with_header(name.as_str(), value.as_str())
                    .map_err(|error| {
                        PluginServerError::Invalid(format!(
                            "invalid plugin MCP config for {}: {error}",
                            server.name
                        ))
                    })?;
            }
            (
                McpTransportBinding::StreamableHttp(transport),
                Some(url.clone()),
                headers
                    .keys()
                    .any(|name| name.eq_ignore_ascii_case("authorization")),
            )
        }
        PluginMcpTransport::Sse { .. } => {
            return Err(PluginServerError::Invalid(format!(
                "plugin {}: MCP server {:?} uses unsupported SSE transport",
                plugin.alias, server.name
            )));
        }
    };
    let fingerprint = format!(
        "plugin:v2:{:?}:{:?}:{:?}:{:?}:{binding:?}:{url:?}:{static_authorization}",
        plugin.alias, plugin.manifest_name, plugin.root, plugin.data_dir
    )
    .into_bytes();
    Ok(PreparedServer {
        config: McpServerConfig::new(server.name.clone(), binding),
        record: ServerRecord {
            description,
            url,
            oauth: None,
            static_authorization,
            fingerprint,
            plugin_owned: true,
            catalog_stale: false,
            catalog_error: None,
            subscription: None,
            discovery_challenges: None,
            attempted_login: None,
            stdio_attempt: None,
            status: ServerStatus::Uninitialized,
        },
    })
}

fn read_disk_source(path: &Path, required: bool) -> Result<Option<Vec<u8>>, String> {
    match crate::config_files::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if !required && error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!(
            "could not read MCP config {}: {error}",
            path.display()
        )),
    }
}

async fn read_source(source: &ConfigSource) -> Result<Option<Vec<u8>>, String> {
    if let Some(bytes) = &source.session_bytes {
        return Ok(Some(bytes.to_vec()));
    }
    let path = source.path.clone();
    let required = source.required;
    tokio::task::spawn_blocking(move || read_disk_source(&path, required))
        .await
        .map_err(|error| format!("MCP config read task failed: {error}"))?
}

async fn read_sources(sources: &[ConfigSource]) -> Result<Vec<Option<Vec<u8>>>, String> {
    let mut results = Vec::with_capacity(sources.len());
    let mut disk = Vec::new();
    for (index, source) in sources.iter().enumerate() {
        if let Some(bytes) = &source.session_bytes {
            results.push(Some(bytes.to_vec()));
        } else {
            results.push(None);
            disk.push((index, source.path.clone(), source.required));
        }
    }
    if disk.is_empty() {
        return Ok(results);
    }
    let loaded = tokio::task::spawn_blocking(move || {
        let mut out = Vec::with_capacity(disk.len());
        for (index, path, required) in disk {
            out.push((index, read_disk_source(&path, required)?));
        }
        Ok::<_, String>(out)
    })
    .await
    .map_err(|error| format!("MCP config read task failed: {error}"))??;
    for (index, raw) in loaded {
        results[index] = raw;
    }
    Ok(results)
}

fn prepare_sources(
    sources: &[SourceState],
    plugin_prepared: &PreparedServers,
    plugin_entries: &ServerFingerprints,
) -> Result<PreparedConfiguration, String> {
    let mut prepared = plugin_prepared.clone();
    let mut entries = plugin_entries.clone();
    let mut session_names = BTreeSet::new();
    for state in sources {
        let Some(bytes) = &state.raw else {
            continue;
        };
        let (source_prepared, source_entries) = prepare_config(
            bytes,
            &state.source.path,
            state.source.default_stdio_cwd.as_deref(),
        )?;
        for name in source_prepared.keys() {
            if session_names.contains(name)
                || (state.source.session_bytes.is_some() && prepared.contains_key(name))
            {
                return Err(format!(
                    "session MCP server {name:?} conflicts with an existing server"
                ));
            }
        }
        if state.source.session_bytes.is_some() {
            session_names.extend(source_prepared.keys().cloned());
        }
        prepared.extend(source_prepared);
        entries.extend(source_entries);
    }
    Ok((prepared, entries))
}

pub(crate) async fn connect(
    sources: impl IntoConfigSources,
    plugins: &[crate::plugins::ResolvedPluginMcp],
    interactive_oauth_enabled: bool,
    credential_storage: CredentialStorage,
) -> Result<McpRuntime, String> {
    connect_with_initialization(
        sources,
        plugins,
        interactive_oauth_enabled,
        credential_storage,
        true,
    )
    .await
}

pub(crate) async fn connect_with_initialization(
    sources: impl IntoConfigSources,
    plugins: &[crate::plugins::ResolvedPluginMcp],
    interactive_oauth_enabled: bool,
    credential_storage: CredentialStorage,
    eager_initialization: bool,
) -> Result<McpRuntime, String> {
    connect_inner(
        sources.into_config_sources(),
        plugins,
        Weak::new(),
        None,
        interactive_oauth_enabled,
        credential_storage,
        eager_initialization,
    )
    .await
}

pub(crate) async fn connect_dynamic(
    sources: impl IntoConfigSources,
    plugins: crate::plugins::PluginRuntime,
    interactive_oauth_enabled: bool,
    credential_storage: CredentialStorage,
) -> Result<McpRuntime, String> {
    connect_dynamic_with_initialization(
        sources,
        plugins,
        interactive_oauth_enabled,
        credential_storage,
        true,
    )
    .await
}

pub(crate) async fn connect_dynamic_with_initialization(
    sources: impl IntoConfigSources,
    plugins: crate::plugins::PluginRuntime,
    interactive_oauth_enabled: bool,
    credential_storage: CredentialStorage,
    eager_initialization: bool,
) -> Result<McpRuntime, String> {
    let snapshot = plugins.snapshot();
    connect_inner(
        sources.into_config_sources(),
        &snapshot.mcp_plugins,
        Arc::downgrade(&snapshot),
        Some(plugins),
        interactive_oauth_enabled,
        credential_storage,
        eager_initialization,
    )
    .await
}

async fn connect_inner(
    sources: Vec<ConfigSource>,
    plugins: &[crate::plugins::ResolvedPluginMcp],
    plugin_resolved: Weak<crate::plugins::ResolvedPlugins>,
    plugin_source: Option<crate::plugins::PluginRuntime>,
    interactive_oauth_enabled: bool,
    credential_storage: CredentialStorage,
    eager_initialization: bool,
) -> Result<McpRuntime, String> {
    let (plugin_prepared, plugin_entries) = if plugins.is_empty() {
        (BTreeMap::new(), BTreeMap::new())
    } else {
        let plugins = plugins.to_vec();
        tokio::task::spawn_blocking(move || prepare_plugins(&plugins))
            .await
            .map_err(|error| error.to_string())??
    };
    let raw_sources = read_sources(&sources).await?;
    let source_states = sources
        .into_iter()
        .zip(raw_sources)
        .map(|(source, raw)| SourceState { source, raw })
        .collect();
    let runtime = build_runtime(
        source_states,
        plugin_prepared,
        plugin_entries,
        plugin_resolved,
        plugin_source,
        interactive_oauth_enabled,
        credential_storage,
    )
    .await?;
    if eager_initialization {
        runtime.spawn_eager_initialization();
    }
    Ok(runtime)
}

async fn build_runtime(
    source_states: Vec<SourceState>,
    plugin_prepared: PreparedServers,
    plugin_entries: ServerFingerprints,
    plugin_resolved: Weak<crate::plugins::ResolvedPlugins>,
    plugin_source: Option<crate::plugins::PluginRuntime>,
    interactive_oauth_enabled: bool,
    credential_storage: CredentialStorage,
) -> Result<McpRuntime, String> {
    let (prepared, entries) = prepare_sources(&source_states, &plugin_prepared, &plugin_entries)?;
    validate_server_names(prepared.keys())?;
    let challenges = Arc::new(Mutex::new(BTreeMap::new()));
    let mut manager = McpServerManager::new();
    let mut records = BTreeMap::new();

    for (id, mut server) in prepared {
        server.guard_transport(&credential_storage)?;
        let PreparedServer { config, record } = server;
        manager.register_server_with_options(
            config,
            McpServerOptions::new().with_timeout(CONNECT_TIMEOUT),
        );
        records.insert(id, record);
    }

    let servers = Arc::new(RwLock::new(records));
    let healthy = Arc::new(AtomicBool::new(true));
    let oauth_sessions = Arc::new(Mutex::new(BTreeMap::new()));
    let active_replays = Arc::new(Mutex::new(BTreeMap::new()));
    manager.set_handler_config(McpHandlerConfig::new().with_auth_responder(Arc::new(
        AuthRecorder {
            healthy: Arc::clone(&healthy),
            challenges: Arc::clone(&challenges),
            servers: Arc::clone(&servers),
            oauth_sessions: Arc::clone(&oauth_sessions),
            active_replays: Arc::clone(&active_replays),
            credential_storage: credential_storage.clone(),
        },
    )));
    let storage = credential_storage.clone();
    let sound_enabled = storage.is_persistent()
        && tokio::task::spawn_blocking(move || {
            crate::provider::openai_auth::has_credentials(&storage).unwrap_or(false)
        })
        .await
        .unwrap_or(false);
    let runtime = McpRuntime::new(
        manager,
        servers,
        challenges,
        (oauth_sessions, active_replays, healthy),
        (
            credential_storage,
            sound_enabled.then(sound::Catalog::default),
        ),
        ReloadState {
            sources: source_states,
            entries,
            plugins: plugin_prepared,
            plugin_entries,
            plugin_resolved,
            plugin_source,
        },
        interactive_oauth_enabled,
    );
    Ok(runtime)
}

fn session_config_source(
    servers: Vec<agentkit_acp::McpServer>,
    cwd: &Path,
) -> Result<ConfigSource, String> {
    let mut entries = BTreeMap::new();
    for server in servers {
        let server = match server {
            agentkit_acp::McpServer::Http(server) => {
                if entries.contains_key(&server.name) {
                    return Err(format!("duplicate session MCP server {:?}", server.name));
                }
                let mut headers = BTreeMap::new();
                for header in server.headers {
                    if headers
                        .insert(header.name.to_ascii_lowercase(), header.value)
                        .is_some()
                    {
                        return Err(format!(
                            "duplicate header for session MCP server {:?}",
                            server.name
                        ));
                    }
                }
                entries.insert(
                    server.name,
                    Value::Object(serde_json::Map::from_iter([
                        ("type".into(), Value::String("http".into())),
                        ("url".into(), Value::String(server.url)),
                        (
                            "headers".into(),
                            Value::Object(
                                headers
                                    .into_iter()
                                    .map(|(name, value)| (name, Value::String(value)))
                                    .collect(),
                            ),
                        ),
                    ])),
                );
                continue;
            }
            agentkit_acp::McpServer::Stdio(server) => server,
            _ => return Err("session MCP servers do not support SSE transport".into()),
        };
        if entries.contains_key(&server.name) {
            return Err(format!("duplicate session MCP server {:?}", server.name));
        }
        let mut env = BTreeMap::new();
        for variable in server.env {
            if env.insert(variable.name, variable.value).is_some() {
                return Err(format!(
                    "duplicate environment variable for session MCP server {:?}",
                    server.name
                ));
            }
        }
        let command = server
            .command
            .to_str()
            .ok_or_else(|| format!("session MCP server {:?} command is not UTF-8", server.name))?;
        entries.insert(
            server.name,
            Value::Object(serde_json::Map::from_iter([
                ("type".into(), Value::String("stdio".into())),
                ("command".into(), Value::String(command.into())),
                (
                    "args".into(),
                    Value::Array(server.args.into_iter().map(Value::String).collect()),
                ),
                (
                    "env".into(),
                    Value::Object(
                        env.into_iter()
                            .map(|(name, value)| (name, Value::String(value)))
                            .collect(),
                    ),
                ),
            ])),
        );
    }
    let config = Value::Object(serde_json::Map::from_iter([(
        "mcpServers".into(),
        Value::Object(entries.into_iter().collect()),
    )]));
    let bytes = serde_json::to_vec(&config)
        .map_err(|error| format!("could not encode session MCP config: {error}"))?;
    Ok(ConfigSource {
        path: PathBuf::from("<session MCP servers>"),
        required: true,
        default_stdio_cwd: Some(cwd.to_path_buf()),
        session_bytes: Some(Arc::from(bytes)),
    })
}

impl McpRuntime {
    /// Build an isolated runtime with request-scoped MCP servers. Credentials
    /// supplied in the request remain in an immutable in-memory config source.
    /// Initialization is lazy: rejected or cancelled attachment must not leave
    /// a detached initializer owning this runtime or starting its processes.
    pub(crate) async fn with_session_servers(
        &self,
        servers: Vec<agentkit_acp::McpServer>,
        cwd: &Path,
    ) -> Result<McpRuntime, String> {
        self.ensure_healthy()?;
        let session_source = session_config_source(servers, cwd)?;
        // Clone a consistent source/plugin generation. Release the reload lock
        // before reads, validation, backend work, or initialization.
        let (sources, plugins, plugin_entries, plugin_resolved, plugin_source) = {
            let state = self.inner.reload.lock().await;
            self.ensure_healthy()?;
            (
                state
                    .sources
                    .iter()
                    .map(|state| state.source.clone())
                    .collect::<Vec<_>>(),
                state.plugins.clone(),
                state.plugin_entries.clone(),
                state.plugin_resolved.clone(),
                state.plugin_source.clone(),
            )
        };
        let raw_sources = read_sources(&sources).await?;
        let mut source_states: Vec<SourceState> = sources
            .into_iter()
            .zip(raw_sources)
            .map(|(source, raw)| SourceState { source, raw })
            .collect();
        source_states.push(SourceState {
            raw: read_source(&session_source).await?,
            source: session_source,
        });
        build_runtime(
            source_states,
            plugins,
            plugin_entries,
            plugin_resolved,
            plugin_source,
            self.inner.interactive_oauth_enabled,
            self.inner.credential_storage.clone(),
        )
        .await
    }

    /// Rebuild workspace sources privately. Only immutable configuration is
    /// copied; managers, subscriptions, authentication operations and reload
    /// coordination belong to the new runtime.
    pub(crate) async fn for_workspace(
        &self,
        cwd: &Path,
        plugin_source: Option<crate::plugins::PluginRuntime>,
    ) -> Result<Self, String> {
        self.ensure_healthy()?;
        let (sources, plugins, plugin_entries, plugin_resolved) = {
            let state = self.inner.reload.lock().await;
            self.ensure_healthy()?;
            (
                state
                    .sources
                    .iter()
                    .map(|state| {
                        let source = &state.source;
                        if !source.required && source.session_bytes.is_none() {
                            ConfigSource::optional_project(cwd.join(".mcp.json"), cwd.to_path_buf())
                        } else {
                            source.clone()
                        }
                    })
                    .collect::<Vec<_>>(),
                state.plugins.clone(),
                state.plugin_entries.clone(),
                state.plugin_resolved.clone(),
            )
        };
        let (plugins, plugin_entries, plugin_resolved) = if let Some(plugins) = &plugin_source {
            let snapshot = plugins.snapshot();
            let (prepared, entries) = if snapshot.mcp_plugins.is_empty() {
                (BTreeMap::new(), BTreeMap::new())
            } else {
                let mcp_plugins = snapshot.mcp_plugins.clone();
                tokio::task::spawn_blocking(move || prepare_plugins(&mcp_plugins))
                    .await
                    .map_err(|error| error.to_string())??
            };
            (prepared, entries, Arc::downgrade(&snapshot))
        } else {
            (plugins, plugin_entries, plugin_resolved)
        };
        let raw_sources = read_sources(&sources).await?;
        let states = sources
            .into_iter()
            .zip(raw_sources)
            .map(|(source, raw)| SourceState { source, raw })
            .collect();
        build_runtime(
            states,
            plugins,
            plugin_entries,
            plugin_resolved,
            plugin_source,
            self.inner.interactive_oauth_enabled,
            self.inner.credential_storage.clone(),
        )
        .await
    }

    fn ensure_healthy(&self) -> Result<(), String> {
        if self.inner.healthy.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err("MCP runtime backend publication was interrupted; create a new runtime before reuse".into())
        }
    }

    async fn begin_backend_publication(&self) -> Result<BackendPublication<'_>, String> {
        let manager = self.inner.manager.lock().await;
        self.ensure_healthy()?;
        Ok(BackendPublication {
            manager: Some(manager),
            healthy: Arc::clone(&self.inner.healthy),
            armed: true,
        })
    }

    fn new(
        manager: McpServerManager,
        servers: Arc<RwLock<BTreeMap<String, ServerRecord>>>,
        challenges: Arc<Mutex<BTreeMap<String, AuthRequest>>>,
        oauth: (OAuthSessions, ActiveReplays, Arc<AtomicBool>),
        (credential_storage, sound): (CredentialStorage, Option<sound::Catalog>),
        reload: ReloadState,
        interactive_oauth_enabled: bool,
    ) -> Self {
        let catalog = manager.source();
        let (oauth_sessions, active_replays, healthy) = oauth;
        let plugin_source = reload.plugin_source.clone();
        Self {
            inner: Arc::new(Inner {
                sound,
                healthy,
                manager: Mutex::new(manager),
                refresh: refresh::Refresh::default(),
                skills: skills::Inventory::default(),
                subscriptions: subscriptions::Subscriptions::default(),
                catalog,
                servers,
                challenges,
                pending: Mutex::new(BTreeMap::new()),
                oauth_sessions,
                active_replays,
                credential_storage,
                plugin_source,
                reload: Mutex::new(reload),
                reload_flight: Arc::new(Semaphore::new(1)),
                reload_epoch: AtomicU64::new(0),
                retry_catalog: tokio::sync::watch::Sender::new(Weak::new()),
                initializers: shutdown::Initializers::default(),
                initialization: Arc::new(Mutex::new(())),
                auth_setup: Mutex::new(()),
                operations: Mutex::new(BTreeMap::new()),
                event_routes: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
                next_event_route: AtomicU64::new(0),
                interactive_oauth_enabled,
            }),
        }
    }

    pub(crate) fn sound_enabled(&self) -> bool {
        self.inner.sound.is_some()
    }

    pub fn catalog(&self) -> CatalogReader {
        self.inner.catalog.clone()
    }

    async fn operation_gate(&self, server: &str) -> Arc<RwLock<()>> {
        let mut operations = self.inner.operations.lock().await;
        operations.retain(|_, gate| gate.strong_count() > 0);
        if let Some(gate) = operations.get(server).and_then(Weak::upgrade) {
            return gate;
        }
        let gate = Arc::new(RwLock::new(()));
        operations.insert(server.to_string(), Arc::downgrade(&gate));
        gate
    }

    async fn invocation_server(
        &self,
        target: InvocationTarget<'_>,
    ) -> Option<(String, Vec<u8>, bool, bool)> {
        let servers = self.inner.servers.read().await;
        let (server, record) = match target {
            InvocationTarget::Server(name) => servers.get_key_value(name),
            InvocationTarget::Tool(tool) => servers
                .iter()
                .filter(|(server, _)| tool.starts_with(&format!("mcp_{server}_")))
                .max_by_key(|(server, _)| server.len()),
        }?;
        Some((
            server.clone(),
            record.fingerprint.clone(),
            serializes_tool_calls(record),
            record.plugin_owned,
        ))
    }

    async fn acquire_invocation(&self, tool: &str) -> Result<McpInvocationLease, ToolError> {
        self.acquire_operation(InvocationTarget::Tool(tool)).await
    }

    async fn acquire_operation(
        &self,
        target: InvocationTarget<'_>,
    ) -> Result<McpInvocationLease, ToolError> {
        self.ensure_healthy().map_err(ToolError::Unavailable)?;
        let Some((server, fingerprint, serializes, plugin_owned)) =
            self.invocation_server(target).await
        else {
            return Err(ToolError::Unavailable(match target {
                InvocationTarget::Tool(tool) => format!("MCP tool is no longer available: {tool}"),
                InvocationTarget::Server(name) => {
                    format!("MCP server is no longer available: {name}")
                }
            }));
        };
        let gate = self.operation_gate(&server).await;
        let operation = if serializes {
            McpOperationGuard::Exclusive(gate.write_owned().await)
        } else {
            McpOperationGuard::Shared(gate.read_owned().await)
        };
        let generation = match (&self.inner.plugin_source, plugin_owned) {
            (Some(source), true) => Some(source.generation_lease().await),
            _ => None,
        };
        let current = self.invocation_server(target).await;
        if !current.is_some_and(|(current_server, current_fingerprint, _, _)| {
            current_server == server && current_fingerprint == fingerprint
        }) {
            return Err(ToolError::Unavailable(
                "MCP configuration changed while the operation was waiting; retry the call".into(),
            ));
        }
        let authentication_required =
            if let Some(record) = self.inner.servers.read().await.get(&server) {
                record
                    .status
                    .check_available()
                    .map_err(ToolError::Unavailable)?;
                matches!(record.status, ServerStatus::AuthenticationRequired)
            } else {
                false
            };
        let session = self.inner.oauth_sessions.lock().await.get(&server).cloned();
        if let Some(session) = session.filter(|session| session.machine.is_some())
            && (authentication_required
                || session.machine_expires.load(Ordering::Acquire) <= machine::now())
        {
            // Own publication before acquisition: cancellation between token
            // commit and transport update must isolate, not leave a fresh
            // deadline paired with the transport's previous token.
            let mut publication = self
                .begin_backend_publication()
                .await
                .map_err(ToolError::Unavailable)?;
            let token = match session.refresh(&self.inner.credential_storage).await {
                Ok(token) => token,
                Err(error) => {
                    publication.complete();
                    return Err(ToolError::Unavailable(error.to_string()));
                }
            };
            let mut credentials = MetadataMap::new();
            credentials.insert("access_token".into(), Value::String(token));
            publication
                .backend()
                .map_err(ToolError::Unavailable)?
                .resolve_auth(AuthResolution::provided(
                    connect_auth_request(&server),
                    credentials,
                ))
                .await
                .map_err(|_| {
                    ToolError::Unavailable("could not apply machine MCP credentials".into())
                })?;
            publication.release_backend();
            self.commit_auth_state(
                &server,
                &fingerprint,
                Some(&session),
                Some(None),
                ServerStatus::Connected,
                None,
            )
            .await
            .map_err(ToolError::Unavailable)?;
            publication.complete();
        }
        self.ensure_healthy().map_err(ToolError::Unavailable)?;
        Ok(McpInvocationLease {
            server,
            fingerprint,
            _operation: operation,
            _generation: generation,
        })
    }

    async fn finish_tool_call(
        &self,
        server: &str,
        fingerprint: &[u8],
        generation: u64,
        outcome: &ReplayOutcome,
        expected: Option<&Arc<OAuthSession>>,
    ) -> bool {
        let mut challenges = self.inner.challenges.lock().await;
        let sessions = self.inner.oauth_sessions.lock().await;
        let mut active = self.inner.active_replays.lock().await;
        let mut servers = self.inner.servers.write().await;
        if !same_oauth_owner(sessions.get(server), expected) {
            return false;
        }
        if active.get(server) != Some(&generation) {
            return true;
        }
        let Some(record) = servers
            .get_mut(server)
            .filter(|record| record.fingerprint == fingerprint)
        else {
            return false;
        };
        let token_result = expected
            .map(|session| session.lock_completion_tokens(generation))
            .transpose();
        let isolated = token_result.is_err() || !self.inner.healthy.load(Ordering::Acquire);
        let mut next_challenges = challenges.clone();
        let mut next_active = active.clone();
        next_active.remove(server);
        let authenticated = matches!(outcome, ReplayOutcome::Usable);
        let mut keep_grant = false;
        if isolated || (authenticated && !challenges.get(server).is_some_and(resource_scope_denied))
        {
            next_challenges.remove(server);
        } else if let ReplayOutcome::Rejected(latest) = outcome
            && let Some(challenge) = next_challenges.get_mut(server)
        {
            if let Some(request) = latest {
                keep_grant = resource_scope_denied(request);
                *challenge = request.as_ref().clone();
            }
            challenge
                .challenge
                .insert("insufficient_scope".into(), Value::Bool(true));
        }
        let next_status = if isolated || !challenges.contains_key(server) {
            None
        } else if authenticated || keep_grant {
            Some(ServerStatus::Connected)
        } else {
            Some(ServerStatus::AuthenticationRequired)
        };
        let retired_status =
            next_status.map(|status| std::mem::replace(&mut record.status, status));
        let retired_challenges = std::mem::replace(&mut *challenges, next_challenges);
        let retired_active = std::mem::replace(&mut *active, next_active);
        drop(token_result);
        drop(servers);
        drop(active);
        drop(sessions);
        drop(challenges);
        drop((retired_status, retired_challenges, retired_active));
        true
    }

    pub(crate) fn subscribe(&self, session_id: String) -> Result<McpSubscription, String> {
        // Prepare owned values before the commit. Generations are never reused,
        // even when admission fails, so a stale callback cannot target a new route.
        let route_key = session_id.clone();
        let routes = Arc::clone(&self.inner.event_routes);
        let (sender, receiver) = mpsc::unbounded_channel();
        let (batches, incoming) = mpsc::channel(32);
        let generation = self
            .inner
            .next_event_route
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(1)
            })
            .map_err(|_| "MCP event route generation space exhausted".to_string())?;
        // Construct the owner before publication so a retired receiver's waker
        // unwinding also removes our newly committed route.
        let subscription = McpSubscription {
            session_id,
            generation,
            routes,
            receiver,
            batches: incoming,
            retry: None,
            prefer_batch: false,
            changed: self.inner.subscriptions.changed.clone(),
        };
        let retired = {
            let mut routes = subscription
                .routes
                .lock()
                .map_err(|_| "MCP event routes are poisoned".to_string())?;
            routes.insert(
                route_key,
                EventRoute {
                    generation,
                    sender,
                    batches,
                    watches: Vec::new(),
                    notification_interests: BTreeMap::new(),
                    admissions: BTreeMap::new(),
                },
            )
        };
        // Dropping a sender can wake a receiver. Never do it under the map lock.
        drop(retired);
        self.inner.subscriptions.changed.notify_waiters();
        Ok(subscription)
    }

    // Poison fences event delivery as well as admission; it is not recovered.
    // Missing generations intentionally suppress callbacks with no live owner.
    fn event_generation(&self, session_id: &str) -> Option<u64> {
        self.inner
            .event_routes
            .lock()
            .ok()
            .and_then(|routes| routes.get(session_id).map(|route| route.generation))
    }

    fn publish_to(&self, session_id: &str, generation: Option<u64>, event: McpEvent) {
        let Some(generation) = generation else {
            return;
        };
        let sender = self.inner.event_routes.lock().ok().and_then(|routes| {
            routes
                .get(session_id)
                .and_then(|route| (route.generation == generation).then(|| route.sender.clone()))
        });
        if let Some(sender) = sender {
            let _ = sender.send(event);
        }
    }

    pub(crate) async fn refresh(&self) -> Result<(), String> {
        self.reload_config().await
    }

    pub(crate) async fn config_watch_paths(&self) -> Vec<PathBuf> {
        self.inner
            .reload
            .lock()
            .await
            .sources
            .iter()
            .filter(|s| s.source.session_bytes.is_none())
            .map(|s| s.source.path.clone())
            .collect()
    }

    pub(crate) async fn refresh_for_skill_poll(&self) -> Result<(), String> {
        self.reload_config_with_policy(None, false, login::Reload::ConfigOnly)
            .await
            .map(drop)
    }

    /// Add or update submitted request-scoped servers, retaining omitted servers.
    /// An empty batch is a no-op; host and plugin names cannot be updated.
    /// Invalid configuration leaves the published generation unchanged. Affected
    /// operations finish before replacement; cancellation after admission does not
    /// cancel the coordinator-owned publication.
    pub(crate) async fn update_session_servers(
        &self,
        servers: Vec<agentkit_acp::McpServer>,
        cwd: &Path,
    ) -> Result<(), String> {
        if servers.is_empty() {
            return Ok(());
        }
        let source = session_config_source(servers, cwd)?;
        self.reload_config_with_session(Some(source)).await
    }

    async fn reload_config(&self) -> Result<(), String> {
        self.reload_config_with_session(None).await
    }

    async fn reload_config_with_session(
        &self,
        session_source: Option<ConfigSource>,
    ) -> Result<(), String> {
        self.reload_config_with_policy(session_source, true, login::Reload::ConfigOnly)
            .await
            .map(drop)
    }

    async fn reload_config_with_policy(
        &self,
        session_source: Option<ConfigSource>,
        refresh_remote: bool,
        login: login::Reload,
    ) -> Result<login::Reset, String> {
        self.ensure_healthy()?;
        let permit = Arc::clone(&self.inner.reload_flight)
            .acquire_owned()
            .await
            .map_err(|_| "MCP config reload coordinator closed".to_string())?;
        let current = self.inner.reload_epoch.load(Ordering::Acquire);
        let runtime = self.clone();
        tokio::spawn(async move {
            // The spawned task owns completion so caller cancellation cannot
            // strand the reload permit. Every waiter reruns after acquiring the
            // permit: a change can arrive after the preceding reload staged its
            // inputs but before that reload publishes.
            let _permit = permit;
            let result = runtime
                .reload_config_inner_with_policy(session_source, refresh_remote, login)
                .await
                .map_err(crate::plugins::bounded_diagnostic);
            runtime
                .inner
                .reload_epoch
                .store(current.wrapping_add(1), Ordering::Release);
            runtime.inner.subscriptions.changed.notify_waiters();
            result
        })
        .await
        .map_err(|error| format!("MCP config reload task failed: {error}"))?
    }

    #[cfg(test)]
    async fn reload_config_inner(
        &self,
        session_source: Option<ConfigSource>,
    ) -> Result<(), String> {
        self.reload_config_inner_with_policy(session_source, true, login::Reload::ConfigOnly)
            .await
            .map(drop)
    }

    async fn reload_config_inner_with_policy(
        &self,
        session_source: Option<ConfigSource>,
        refresh_remote: bool,
        login: login::Reload,
    ) -> Result<login::Reset, String> {
        let mut outcome = login::Reset::default();
        loop {
            // Snapshot only lightweight metadata up front, then perform config
            // reads and plugin staging concurrently without holding runtime
            // locks. `reload_flight` serializes all writers to `self.inner.reload`,
            // so cloning the full `entries`/`plugins`/`plugin_entries` maps can
            // wait until a change or non-ConfigOnly reload actually needs them.
            let (
                current_sources,
                current_plugin_resolved,
                plugin_source,
                current_plugin_entries_empty,
            ) = {
                let state = self.inner.reload.lock().await;
                (
                    state.sources.clone(),
                    state.plugin_resolved.clone(),
                    state.plugin_source.clone(),
                    state.plugin_entries.is_empty(),
                )
            };
            let source_descriptors: Vec<ConfigSource> = current_sources
                .iter()
                .map(|current| current.source.clone())
                .collect();
            let stage_plugins = async {
                match &plugin_source {
                    Some(source) => Ok(Some(if refresh_remote {
                        source.stage().await?
                    } else {
                        source.stage_for_poll().await?
                    })),
                    None => Ok::<_, String>(None),
                }
            };
            // Only overlap config reads with local poll staging (ConfigOnly, no
            // remote probes, no session batch). Use `join` so both tasks finish
            // before returning any error, keeping `reload_flight` held for the
            // full lifetime of all work started by this reload.
            let overlap_poll_reads = !refresh_remote
                && matches!(login, login::Reload::ConfigOnly)
                && session_source.is_none();
            let (staged_plugins, early_sources) = if overlap_poll_reads {
                let (staged_result, sources_result) =
                    futures_util::future::join(stage_plugins, read_sources(&source_descriptors))
                        .await;
                (staged_result?, sources_result.ok())
            } else {
                (stage_plugins.await?, None)
            };
            let plugins_same_snapshot = staged_plugins.as_ref().is_none_or(|staged| {
                current_plugin_resolved
                    .upgrade()
                    .is_some_and(|current| Arc::ptr_eq(&current, staged.resolved()))
            });
            let plugins_reusable = plugins_same_snapshot
                && staged_plugins
                    .as_ref()
                    .is_none_or(|staged| !has_stdio_plugin_servers(&staged.resolved().mcp_plugins));
            let next_plugin_resolved = staged_plugins
                .as_ref()
                .map(|staged| Arc::downgrade(staged.resolved()))
                .unwrap_or(current_plugin_resolved);
            let (prepared_plugins_override, plugins_unchanged) = match &staged_plugins {
                Some(_) if plugins_reusable => (None, true),
                Some(staged) if staged.resolved().mcp_plugins.is_empty() => {
                    let unchanged = plugins_same_snapshot && current_plugin_entries_empty;
                    (Some((BTreeMap::new(), BTreeMap::new())), unchanged)
                }
                Some(staged) => {
                    let plugins = staged.resolved().mcp_plugins.clone();
                    let (prepared, entries) =
                        tokio::task::spawn_blocking(move || prepare_plugins(&plugins))
                            .await
                            .map_err(|error| error.to_string())??;
                    let unchanged = plugins_same_snapshot
                        && entries == self.inner.reload.lock().await.plugin_entries;
                    (Some((prepared, entries)), unchanged)
                }
                None => (None, true),
            };
            // The reload-flight permit covers this snapshot/merge through publication.
            // Never merge at admission: concurrent disjoint batches must see the
            // preceding publication. Keep retained source cwd values unchanged.
            let submitted = match &session_source {
                Some(source) => {
                    let raw = read_source(source)
                        .await?
                        .ok_or("missing session MCP config")?;
                    let (prepared, _) =
                        prepare_config(&raw, &source.path, source.default_stdio_cwd.as_deref())?;
                    validate_server_names(prepared.keys())?;
                    prepared.keys().cloned().collect::<BTreeSet<_>>()
                }
                None => BTreeSet::new(),
            };
            // Use the overlapped speculative read only to confirm an unchanged
            // no-op poll: if plugins changed, any source bytes differed, or the
            // early read failed, re-read after plugin work finishes before
            // acting on or publishing any change.
            let raw_sources = match early_sources {
                Some(raw_sources)
                    if plugins_unchanged
                        && current_sources
                            .iter()
                            .zip(&raw_sources)
                            .all(|(current, raw)| current.raw == *raw) =>
                {
                    raw_sources
                }
                _ => read_sources(&source_descriptors).await?,
            };
            let mut next_sources = Vec::with_capacity(current_sources.len() + 1);
            let mut sources_unchanged = session_source.is_none();
            for ((current, source), mut raw) in current_sources
                .iter()
                .zip(source_descriptors)
                .zip(raw_sources)
            {
                let mut source = source;
                if !submitted.is_empty() && source.session_bytes.is_some() {
                    let mut config: BTreeMap<String, BTreeMap<String, Value>> =
                        serde_json::from_slice(raw.as_deref().ok_or("missing session MCP config")?)
                            .map_err(|error| format!("invalid session MCP config: {error}"))?;
                    let servers = config
                        .get_mut("mcpServers")
                        .ok_or("missing session MCP servers")?;
                    servers.retain(|name, _| !submitted.contains(name));
                    if servers.is_empty() {
                        sources_unchanged = false;
                        continue;
                    }
                    let bytes = serde_json::to_vec(&config)
                        .map_err(|error| format!("could not encode session MCP config: {error}"))?;
                    source.session_bytes = Some(Arc::from(bytes.clone()));
                    raw = Some(bytes);
                }
                if raw != current.raw {
                    sources_unchanged = false;
                }
                next_sources.push(SourceState { source, raw });
            }

            if let Some(source) = &session_source {
                next_sources.push(SourceState {
                    source: source.clone(),
                    raw: read_source(source).await?,
                });
            }

            if plugins_unchanged && sources_unchanged && matches!(login, login::Reload::ConfigOnly)
            {
                self.ensure_healthy()?;
                if let (Some(source), Some(staged)) = (&plugin_source, staged_plugins)
                    && !source.publish_fingerprint_only(staged)
                {
                    continue;
                }
                self.inner
                    .operations
                    .lock()
                    .await
                    .retain(|_, gate| gate.strong_count() > 0);
                return Ok(outcome);
            }

            let (current_entries, plugin_prepared, plugin_entries) = {
                let state = self.inner.reload.lock().await;
                let (plugin_prepared, plugin_entries) = match prepared_plugins_override {
                    Some(pair) => pair,
                    None => (state.plugins.clone(), state.plugin_entries.clone()),
                };
                (state.entries.clone(), plugin_prepared, plugin_entries)
            };

            // Configured, project, and explicit files retain their declared
            // precedence over the newly staged plugin baseline.
            let (mut prepared, entries) =
                prepare_sources(&next_sources, &plugin_prepared, &plugin_entries)?;
            validate_server_names(prepared.keys())?;
            let mut changed = current_entries
                .keys()
                .chain(entries.keys())
                .filter(|name| current_entries.get(*name) != entries.get(*name))
                .cloned()
                .collect::<BTreeSet<_>>();

            let storage = &self.inner.credential_storage;
            let target = if let login::Reload::Reset(name, action) = &login {
                let (authority, aliases) = login::aliases(&prepared, storage, name)?;
                changed.extend(aliases.iter().cloned());
                outcome.affected = aliases;
                let fingerprint = &prepared[name].record.fingerprint;
                if outcome.fingerprint.is_none() {
                    outcome.fingerprint = Some(fingerprint.clone());
                    Some((authority, *action))
                } else if outcome.fingerprint.as_ref() != Some(fingerprint) {
                    return Err("MCP configuration changed after sign-out; retry auth".into());
                } else {
                    None
                }
            } else {
                if matches!(login, login::Reload::Discover | login::Reload::Search(_)) {
                    changed.extend(self.stale_logins(&prepared).await);
                }
                None
            };
            for name in &changed {
                if let Some(server) = prepared.get_mut(name) {
                    server.guard_transport(storage)?;
                }
            }
            // Invalidate the shared login before waiting for admitted requests.
            // Gate retries must not reset a newer login from another process.
            if let Some((authority, action)) = target {
                outcome.claim = login::reset(authority, action).await?;
            }
            let gates = if changed.is_empty() {
                Vec::new()
            } else {
                let mut gates = Vec::with_capacity(changed.len());
                for name in &changed {
                    gates.push(self.operation_gate(name).await);
                }
                gates
            };
            let mut operation_guards = Vec::with_capacity(gates.len());
            let mut blocked = None;
            for gate in &gates {
                match gate.clone().try_write_owned() {
                    Ok(guard) => operation_guards.push(guard),
                    Err(_) => {
                        blocked = Some(gate.clone());
                        break;
                    }
                }
            }
            if let Some(gate) = blocked {
                drop(operation_guards);
                let waited = tokio::time::timeout(CONNECT_TIMEOUT, gate.write_owned())
                    .await
                    .map_err(|_| {
                        if outcome.fingerprint.is_some() {
                            "MCP login invalidated, but local operations are still running; retry auth".to_string()
                        } else {
                            "timed out waiting for an in-flight MCP operation".to_string()
                        }
                    })?;
                drop(waited);
                continue;
            }
            // Optional repair never holds up a required config/login change,
            // waits behind a running call, or restarts unrelated servers.
            let mut retry = None;
            let mut initialization_guard = None;
            if changed.is_empty()
                && let login::Reload::Search(query) = &login
                && let Some((name, attempt)) = self.retry_stdio(&prepared, query).await
                && let Ok(guard) = self.operation_gate(&name).await.try_write_owned()
                && let Ok(initialization) = self.inner.initialization.clone().try_lock_owned()
                && let Some(server) = prepared.get_mut(&name)
            {
                operation_guards.push(guard);
                initialization_guard = Some(initialization);
                // Capture the fallback before mutating any registration. The
                // committed replacement goes straight to its tracked owner.
                let mut snapshot = self.read_catalog(true).await;
                // Event listing needs the manager held by the retry. Report
                // partial discovery instead of advertising a complete miss.
                snapshot.events_incomplete = !snapshot.event_servers.is_empty();
                snapshot.event_servers.clear();
                if let Some(peer) = snapshot.records.get_mut(&name) {
                    peer.status = ServerStatus::Error("stdio reconnect in progress".into());
                }
                let snapshot = Arc::new(snapshot);
                server.record.stdio_attempt = Some(attempt);
                retry = Some((name.clone(), server.record.clone(), snapshot));
                changed.insert(name);
            } else if !changed.is_empty() {
                initialization_guard = Some(self.inner.initialization.clone().lock_owned().await);
            }
            // Admission revalidates under the same operation gate. Invalidate
            // queued payloads before the old endpoint is disconnected.
            for name in &changed {
                self.retire_event_server(name);
            }
            let mut backend_publication = if changed.is_empty() {
                None
            } else {
                Some(self.begin_backend_publication().await?)
            };
            if let Some(transaction) = &mut backend_publication {
                let manager = transaction.backend()?;
                for name in &changed {
                    self.inner.skills.remove(name);
                    let _ = manager.unregister_server(&McpServerId::new(name)).await;
                }
                for name in &changed {
                    if let Some(server) = prepared.get(name) {
                        manager.register_server_with_options(
                            server.config.clone(),
                            McpServerOptions::new().with_timeout(CONNECT_TIMEOUT),
                        );
                    }
                }
                transaction.release_backend();
            }

            // The generation writer only covers publication. Staging and MCP
            // manager initialization above may await without hiding the last
            // published skill and MCP generation from readers.
            let generation_writer = match &plugin_source {
                Some(source) => Some(source.generation_writer().await),
                None => None,
            };
            if !changed.is_empty() {
                let mut challenges = self.inner.challenges.lock().await;
                let mut pending = self.inner.pending.lock().await;
                let mut sessions = self.inner.oauth_sessions.lock().await;
                let mut active = self.inner.active_replays.lock().await;
                let mut servers = self.inner.servers.write().await;
                self.ensure_healthy()?;
                let mut next_challenges = challenges.clone();
                let mut next_pending = pending.clone();
                let mut next_sessions = sessions.clone();
                let mut next_active = active.clone();
                let mut next_servers = servers.clone();
                let mut retired_workers = Vec::new();
                for name in &changed {
                    if let Some(previous) = next_challenges.remove(name)
                        && let login::Reload::Reset(target, AuthAction::Reauthenticate) = &login
                        && target == name
                        && servers.get(name).is_some_and(|old| {
                            Some(&old.fingerprint) == outcome.fingerprint.as_ref()
                        })
                    {
                        // Keep discovery hints, never the old protected operation.
                        for key in ["required_scope", "www_authenticate"] {
                            if let Some(Value::String(value)) = previous.challenge.get(key) {
                                outcome
                                    .hints
                                    .insert(key.into(), Value::String(value.clone()));
                            }
                        }
                    }
                    if let Some(worker) = next_pending.remove(name) {
                        retired_workers.push(worker);
                    }
                    next_sessions.remove(name);
                    next_active.remove(name);
                    next_servers.remove(name);
                    if let Some(server) = prepared.remove(name) {
                        next_servers.insert(name.clone(), server.record);
                    }
                }
                self.ensure_healthy()?;
                // Only a validated changed configuration authorizes replacing an old owner.
                for name in &changed {
                    if let Some(session) = sessions.get(name) {
                        session.isolate();
                    }
                }
                let retired = (
                    std::mem::replace(&mut *challenges, next_challenges),
                    std::mem::replace(&mut *pending, next_pending),
                    std::mem::replace(&mut *sessions, next_sessions),
                    std::mem::replace(&mut *active, next_active),
                    std::mem::replace(&mut *servers, next_servers),
                );
                drop(servers);
                drop(active);
                drop(sessions);
                drop(pending);
                drop(challenges);
                for worker in retired_workers {
                    worker.abort.abort();
                }
                drop(retired);
            }

            {
                let mut state = self.inner.reload.lock().await;
                state.sources = next_sources;
                state.entries = entries;
                state.plugins = plugin_prepared;
                state.plugin_entries = plugin_entries;
                state.plugin_resolved = next_plugin_resolved;
                if let (Some(source), Some(staged)) = (&plugin_source, staged_plugins) {
                    source.publish(staged);
                }
            }
            if let Some(transaction) = backend_publication {
                transaction.complete();
            }
            drop(generation_writer);
            if let Some((name, record, snapshot)) = retry {
                // The reload owner admits the retry before releasing the permit.
                // A dropped caller cannot leave a retry for another search to start.
                self.inner
                    .retry_catalog
                    .send_replace(Arc::downgrade(&snapshot));
                let runtime = self.clone();
                outcome.retry = Some(self.inner.initializers.spawn(async move {
                    let _initialization = initialization_guard;
                    let _snapshot = snapshot;
                    let result = runtime.initialize_admitted(vec![(name, record)]).await;
                    // Readers may still hold the previous Arc. Retire its weak
                    // pointer before allowing a new generation to publish.
                    runtime.inner.retry_catalog.send_replace(Weak::new());
                    result
                }));
            } else {
                drop(initialization_guard);
            }
            drop(operation_guards);
            drop(gates);
            // A deleted name can still have callers holding or waiting on its
            // gate. Keep that identity until its last owner leaves, including
            // across deletion and re-addition of the same server name.
            self.inner
                .operations
                .lock()
                .await
                .retain(|_, gate| gate.strong_count() > 0);
            self.ensure_healthy()?;
            return Ok(outcome);
        }
    }

    fn spawn_eager_initialization(&self) {
        let runtime = self.clone();
        tokio::spawn(async move { runtime.initialize_uninitialized().await });
    }

    async fn initialize_uninitialized(&self) -> Result<(), String> {
        let names = self
            .inner
            .servers
            .read()
            .await
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        self.initialize_servers(&names).await
    }

    /// Connects every named server that is still `Uninitialized`: stored
    /// OAuth credentials are restored in parallel, then all connections
    /// settle concurrently. Never starts interactive authorization.
    async fn initialize_servers(&self, names: &[String]) -> Result<(), String> {
        self.ensure_healthy()?;
        refresh::start(&self.inner);
        skills::start(&self.inner);
        let initialization = self.inner.initialization.clone().lock_owned().await;
        let records = {
            let servers = self.inner.servers.read().await;
            names
                .iter()
                .filter_map(|name| {
                    servers
                        .get(name)
                        .map(|record| (name.clone(), record.clone()))
                })
                .filter(|(_, record)| matches!(record.status, ServerStatus::Uninitialized))
                .collect::<Vec<_>>()
        };
        if records.is_empty() {
            return Ok(());
        }
        // Waiters can cancel before admission. Once admitted, keep the original
        // registrations pinned until publication completes, even if discovery
        // or a direct call times out. Never transfer dispatch to this task.
        let runtime = self.clone();
        self.inner
            .initializers
            .spawn(async move {
                let _initialization = initialization;
                runtime.initialize_admitted(records).await
            })
            .await
            .map_err(|error| format!("MCP initialization task failed: {error}"))?
    }

    async fn initialize_admitted(
        &self,
        records: Vec<(String, ServerRecord)>,
    ) -> Result<(), String> {
        let mut cooldowns = records
            .iter()
            .filter(|(_, record)| record.url.is_none())
            .map(|(name, record)| {
                (
                    name.clone(),
                    reconnect::Attempt::next_delay(record.stdio_attempt),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let expected_owners = {
            let sessions = self.inner.oauth_sessions.lock().await;
            let mut owners = BTreeMap::new();
            for (name, _) in &records {
                let owner = sessions.get(name).cloned();
                if let Some(owner) = &owner {
                    owner.check_usable().map_err(|error| error.to_string())?;
                }
                owners.insert(name.clone(), owner);
            }
            owners
        };
        let restore_started = machine::now();
        let restores = futures_util::future::join_all(records.iter().map(|(name, record)| {
            let credential_storage = self.inner.credential_storage.clone();
            async move {
                let mut attempted = None;
                let restore = match record.url.as_deref() {
                    Some(resource_url) if !record.static_authorization => {
                        let oauth = record.oauth.clone().unwrap_or_default();
                        auth::restore(resource_url, &oauth, &credential_storage, &mut attempted)
                            .await
                    }
                    _ => Ok(None),
                };
                (name.clone(), attempted, restore)
            }
        }))
        .await;

        let mut connectable = Vec::new();
        let mut restored = BTreeMap::new();
        let mut failures = Vec::new();
        let mut attempted_logins = BTreeMap::new();
        for (name, attempted, restore) in restores {
            if let Some(attempted) = attempted {
                attempted_logins.insert(name.clone(), attempted);
            }
            match restore {
                Ok(None) => connectable.push(name),
                Ok(Some(login)) => {
                    restored.insert(name.clone(), login);
                    connectable.push(name);
                }
                Err(error) => failures.push((name, error)),
            }
        }

        let mut publication = self.begin_backend_publication().await?;
        let mut discovery = records
            .iter()
            .filter_map(|(name, record)| {
                Some((name.clone(), record.discovery_challenges.as_ref()?.listen()))
            })
            .collect::<BTreeMap<_, _>>();
        let settled = {
            let manager = publication.backend()?;
            let mut to_connect = Vec::new();
            for name in connectable {
                if let Some((token, _, lease)) = restored.get(&name) {
                    let mut credentials = MetadataMap::new();
                    credentials.insert(
                        "access_token".into(),
                        Value::String(admission::bearer(lease.as_ref(), token.clone())),
                    );
                    if let Err(error) = manager
                        .resolve_auth(AuthResolution::provided(
                            connect_auth_request(&name),
                            credentials,
                        ))
                        .await
                    {
                        restored.remove(&name);
                        failures.push((
                            name.clone(),
                            format!("could not restore MCP credentials for {name}: {error}"),
                        ));
                        continue;
                    }
                }
                to_connect.push(name);
            }
            manager.connect_servers_settled(to_connect).await
        };

        publication.release_backend();
        let restored_names = restored.keys().cloned().collect::<BTreeSet<_>>();
        let mut outcomes = BTreeMap::new();
        let (connected, failed) = settled.into_parts();
        for handle in connected {
            outcomes.insert(
                handle.server_id().to_string(),
                (ServerStatus::Connected, Some(None)),
            );
        }
        for failure in failed {
            let name = failure.server_id.to_string();
            let Some((_, record)) = records.iter().find(|(current, _)| current == &name) else {
                continue;
            };
            let error = admission::discovery_error(&name, failure.error, discovery.get_mut(&name));
            let outcome = match error {
                McpError::AuthRequired(_) if record.static_authorization => (
                    ServerStatus::Error(format!(
                        "MCP server {name} rejected its configured static authorization"
                    )),
                    None,
                ),
                McpError::AuthRequired(request) => {
                    (ServerStatus::AuthenticationRequired, Some(Some(*request)))
                }
                error if restored_names.contains(&name) => (
                    ServerStatus::Error(format!(
                        "could not connect MCP server {name} with stored credentials: {error}"
                    )),
                    None,
                ),
                error => (
                    ServerStatus::Error(format!("could not connect MCP server {name}: {error}")),
                    None,
                ),
            };
            outcomes.insert(name, outcome);
        }
        for (name, error) in failures {
            outcomes.insert(name, (ServerStatus::Error(error), None));
        }
        for (name, record) in records {
            if let Some((status, challenge)) = outcomes.remove(&name) {
                let replacement = if let Some((token, manager, lease)) = restored.remove(&name) {
                    let mut session = OAuthSession::new(manager, token);
                    session.login = lease;
                    session.machine = record
                        .oauth
                        .as_ref()
                        .and_then(auth::Config::machine)
                        .cloned()
                        .zip(record.url.clone())
                        .map(|(config, url)| (url, config));
                    if session.machine.is_some() {
                        let manager = session.manager.lock().await;
                        session.machine_expires.store(
                            machine::expiry(&manager, restore_started).await?,
                            Ordering::Release,
                        );
                    }
                    Some(Arc::new(session))
                } else {
                    None
                };
                // Reload holds the initialization lock when replacing a registration.
                // Set the attempted generation before publishing an initialized status;
                // discovery does not reconcile registrations that are still initializing.
                {
                    let mut servers = self.inner.servers.write().await;
                    let current = servers
                        .get_mut(&name)
                        .filter(|current| current.fingerprint == record.fingerprint)
                        .ok_or_else(|| {
                            "MCP configuration changed during initialization".to_string()
                        })?;
                    current.attempted_login = attempted_logins.remove(&name);
                    current.stdio_attempt =
                        cooldowns.remove(&name).map(reconnect::Attempt::completed);
                }
                let expected = expected_owners.get(&name).and_then(Option::as_ref);
                self.commit_auth_state(
                    &name,
                    &record.fingerprint,
                    expected,
                    challenge,
                    status,
                    replacement,
                )
                .await?;
            }
        }
        publication.complete();
        Ok(())
    }

    #[cfg(test)]
    async fn search(&self, query: &str) -> Result<Value, ToolError> {
        self.search_scoped(query, schema::DiscoveryScope::testing())
            .await
    }

    async fn search_scoped(
        &self,
        query: &str,
        scope: schema::DiscoveryScope,
    ) -> Result<Value, ToolError> {
        let prepared = PreparedQuery::new(query).ok_or_else(|| {
            ToolError::InvalidInput("query must contain a letter or number".into())
        })?;
        let include_events = prepared.normalized != "mcp";
        let mut catalog = self
            .discovery_catalog(include_events, login::Reload::Search(query.to_owned()))
            .await?;
        if let Some(sound) = &self.inner.sound {
            sound
                .include(&self.inner.credential_storage, &prepared, &mut catalog)
                .await;
        }
        let events = if include_events && catalog.events_incomplete {
            event_search::Matches::incomplete()
        } else {
            event_search::discover(self, &prepared, catalog.event_servers).await
        };
        tokio::task::spawn_blocking(move || {
            render_search_scoped(&prepared, &catalog.records, &catalog.tools, &scope)
                .map(|response| events.append(response))
        })
        .await
        .map_err(|error| ToolError::ExecutionFailed(error.to_string()))?
    }

    // Read-only snapshot: preserve existing lock order (servers released before manager),
    // and never retain guards across rendering, artifact I/O, or an await.
    async fn discovery_catalog(
        &self,
        include_events: bool,
        policy: login::Reload,
    ) -> Result<SearchCatalog, ToolError> {
        let outcome = self
            .reload_config_with_policy(None, true, policy)
            .await
            .map_err(ToolError::Unavailable)?;
        if let Some(retry) = outcome.retry {
            retry
                .await
                .map_err(|e| ToolError::Unavailable(e.to_string()))?
                .map_err(ToolError::Unavailable)?;
        }
        // Only the initiating search waits for a retry. Other searches and
        // schema readers may race its admission after their own reload. Use
        // the frozen catalog until the retry releases its generation guard.
        let mut retries = self.inner.retry_catalog.subscribe();
        loop {
            let snapshot = retries.borrow_and_update().upgrade();
            if let Some(snapshot) = snapshot {
                self.ensure_healthy().map_err(ToolError::Unavailable)?;
                return Ok((*snapshot).clone());
            }
            let current = async {
                self.initialize_uninitialized()
                    .await
                    .map_err(ToolError::Unavailable)?;
                Ok(self.read_catalog(include_events).await)
            };
            if let futures_util::future::Either::Right((result, _)) = futures_util::future::select(
                std::pin::pin!(retries.changed()),
                std::pin::pin!(current),
            )
            .await
            {
                return result;
            }
        }
    }

    async fn read_catalog(&self, include_events: bool) -> SearchCatalog {
        let mut records = self.inner.servers.read().await.clone();
        let manager = self.inner.manager.lock().await;
        refresh::annotate(&self.inner, &manager, &mut records).await;
        let available = records
            .iter_mut()
            .filter_map(|(name, record)| {
                let handle = manager.connected_server(&McpServerId::new(name));
                if record.url.is_none()
                    && handle.is_none_or(|h| h.connection().is_transport_closed())
                {
                    if matches!(record.status, ServerStatus::Connected) {
                        record.status = ServerStatus::Error(format!(
                            "stdio transport closed; search for {name} after backoff"
                        ));
                    }
                    return None;
                }
                Some((name.clone(), handle?.tool_registry().specs()))
            })
            .collect();
        let connections = manager
            .connected_servers()
            .into_iter()
            .map(|handle| (handle.server_id().to_string(), handle.connection()))
            .collect::<Vec<_>>();
        drop(manager);
        let mut event_servers = Vec::new();
        for (name, connection) in connections {
            if let Some(record) = records.get_mut(&name) {
                record.subscription = refresh::subscription_status(&connection).await;
                if include_events && record.url.is_some() && events::supported(&connection) {
                    event_servers.push(name);
                }
            }
        }
        event_servers.sort_unstable();
        SearchCatalog {
            records,
            tools: available,
            event_servers,
            events_incomplete: false,
        }
    }

    async fn authorize(
        &self,
        name: &str,
        session_id: String,
        action: AuthAction,
    ) -> Result<Value, ToolError> {
        if action != AuthAction::Clear && !self.inner.interactive_oauth_enabled {
            return Err(ToolError::Unavailable(
                "interactive MCP authentication requires the tui, serve, or acp command".into(),
            ));
        }
        let reset = if action == AuthAction::Authenticate {
            // Discovery skips uninitialized servers. Let any in-flight restore
            // publish its attempted generation before comparing it to the store.
            // Release the guard before reload, which can reacquire it.
            drop(self.inner.initialization.lock().await);
            login::Reload::Discover
        } else {
            login::Reload::Reset(name.to_owned(), action)
        };
        let outcome = self
            .reload_config_with_policy(None, true, reset)
            .await
            .map_err(ToolError::Unavailable)?;
        if action == AuthAction::Clear {
            return Ok(Value::Object(Map::from_iter([
                ("server".into(), Value::from(name)),
                ("status".into(), Value::from("cleared")),
                ("affected_servers".into(), Value::from(outcome.affected)),
            ])));
        }
        let operation = self.operation_gate(name).await;
        let _operation = tokio::time::timeout(CONNECT_TIMEOUT, operation.write())
            .await
            .map_err(|_| {
                ToolError::Unavailable(format!(
                    "timed out waiting for an in-flight MCP operation on {name}"
                ))
            })?;
        self.initialize_servers(&[name.to_string()])
            .await
            .map_err(ToolError::Unavailable)?;
        let expected_owner = self.inner.oauth_sessions.lock().await.get(name).cloned();
        if let Some(session) = &expected_owner {
            session
                .check_usable()
                .map_err(|error| ToolError::Unavailable(error.to_string()))?;
        }
        let _setup = self.inner.auth_setup.lock().await;
        let local_pending = self.inner.pending.lock().await.get(name).cloned();
        if let Some(pending) = local_pending {
            self.ensure_healthy().map_err(ToolError::Unavailable)?;
            pending.identity.check().map_err(ToolError::Unavailable)?;
            if let Some(owner) = &expected_owner {
                owner
                    .check_usable()
                    .map_err(|error| ToolError::Unavailable(error.to_string()))?;
            }
            return pending.response(name).await;
        }
        let record = self
            .inner
            .servers
            .read()
            .await
            .get(name)
            .cloned()
            .ok_or_else(|| ToolError::InvalidInput(format!("unknown MCP server: {name}")))?;
        let (resource_url, oauth) = record
            .interactive_oauth(name)
            .map_err(ToolError::InvalidInput)?;
        if outcome.claim.is_some() && outcome.fingerprint.as_ref() != Some(&record.fingerprint) {
            return Err(ToolError::Unavailable(
                "MCP configuration changed; retry sign-in".into(),
            ));
        }
        let authority = auth::authority(resource_url, &oauth, &self.inner.credential_storage)
            .map_err(ToolError::Unavailable)?;
        let challenge = { self.inner.challenges.lock().await.get(name).cloned() };
        if outcome.claim.is_none()
            && let Some((_, seconds)) = authority.pending().await.map_err(ToolError::Unavailable)?
        {
            // An upgrade elsewhere leaves the current grant usable. Only a
            // challenged or unauthenticated connection needs to wait for it.
            let usable = match expected_owner
                .as_ref()
                .and_then(|owner| owner.login.as_ref())
            {
                Some(login)
                    if challenge.is_none() && matches!(record.status, ServerStatus::Connected) =>
                {
                    login.valid().await.map_err(ToolError::Unavailable)?
                }
                _ => false,
            };
            if !usable {
                return Ok(login::external_pending(name, seconds));
            }
        }
        let mut request = match challenge {
            Some(request) => request,
            None if action == AuthAction::Reauthenticate => connect_auth_request(name),
            None => {
                let mut publication = self
                    .begin_backend_publication()
                    .await
                    .map_err(ToolError::Unavailable)?;
                let manager = publication.backend().map_err(ToolError::Unavailable)?;
                let mut discovery = record
                    .discovery_challenges
                    .as_ref()
                    .map(admission::Challenges::listen);
                let connected = if manager.connected_server(&McpServerId::new(name)).is_some() {
                    Ok(())
                } else {
                    manager
                        .connect_server(&McpServerId::new(name))
                        .await
                        .map(|_| ())
                        .map_err(|error| {
                            admission::discovery_error(name, error, discovery.as_mut())
                        })
                };
                publication.release_backend();
                match connected {
                    Ok(()) => {
                        self.commit_auth_state(
                            name,
                            &record.fingerprint,
                            expected_owner.as_ref(),
                            Some(None),
                            ServerStatus::Connected,
                            None,
                        )
                        .await
                        .map_err(ToolError::Unavailable)?;
                        publication.complete();
                        return Ok(Value::Object(Map::from_iter([
                            ("server".into(), Value::from(name)),
                            ("status".into(), Value::from("authenticated")),
                        ])));
                    }
                    Err(McpError::AuthRequired(request)) => {
                        publication.complete();
                        *request
                    }
                    Err(error) => {
                        publication.complete();
                        return Err(ToolError::Unavailable(format!(
                            "could not contact MCP server {name}: {error}"
                        )));
                    }
                }
            }
        };
        for (key, value) in outcome.hints {
            request.challenge.entry(key).or_insert(value);
        }
        self.commit_auth_state(
            name,
            &record.fingerprint,
            expected_owner.as_ref(),
            Some(Some(request.clone())),
            ServerStatus::AuthenticationRequired,
            None,
        )
        .await
        .map_err(ToolError::Unavailable)?;
        let oauth_session = if action == AuthAction::Reauthenticate
            || challenge_requires_interactive_authorization(&request.challenge)
        {
            None
        } else {
            self.inner.oauth_sessions.lock().await.get(name).cloned()
        };
        let refreshed = match oauth_session {
            Some(session) => match session.refresh(&self.inner.credential_storage).await {
                Ok(token) => Some(token),
                Err(OAuthSessionError::Refresh(_)) => None,
                Err(error @ OAuthSessionError::RefreshFailed { .. }) => {
                    return Err(ToolError::Unavailable(error.to_string()));
                }
                Err(
                    error @ (OAuthSessionError::Isolated
                    | OAuthSessionError::CleanupPending
                    | OAuthSessionError::GenerationRetired),
                ) => {
                    return Err(ToolError::Unavailable(error.to_string()));
                }
            },
            None => None,
        };
        let applied = match refreshed {
            Some(token) => Some(
                self.apply_credentials(
                    name,
                    request.clone(),
                    admission::bearer(
                        expected_owner
                            .as_ref()
                            .and_then(|session| session.login.as_ref()),
                        token,
                    ),
                )
                .await,
            ),
            None => None,
        };
        if let Some(Ok(applied)) = applied {
            let challenge = applied.challenge().cloned();
            self.commit_auth_state(
                name,
                &record.fingerprint,
                expected_owner.as_ref(),
                Some(challenge.clone()),
                applied.status(),
                None,
            )
            .await
            .map_err(ToolError::Unavailable)?;
            if let Some(challenge) = challenge {
                applied.publication.complete();
                request = challenge;
            } else {
                applied.complete().map_err(ToolError::Unavailable)?;
                return Ok(Value::Object(Map::from_iter([
                    ("server".into(), Value::from(name.to_owned())),
                    ("status".into(), Value::from("authenticated")),
                ])));
            }
        }
        self.ensure_healthy().map_err(ToolError::Unavailable)?;
        if let Some(owner) = &expected_owner {
            owner
                .check_usable()
                .map_err(|error| ToolError::Unavailable(error.to_string()))?;
        }
        let claim = match outcome.claim {
            Some(claim) => claim,
            None => match authority
                .claim(credentials::Intent::Challenge(
                    expected_owner
                        .as_ref()
                        .and_then(|owner| owner.login.as_ref())
                        .or(record.attempted_login.as_ref()),
                ))
                .await
                .map_err(ToolError::Unavailable)?
            {
                credentials::Claim::Pending(seconds) => {
                    return Ok(login::external_pending(name, seconds));
                }
                credentials::Claim::Owned(lease) => lease,
            },
        };
        let required_scope = request
            .challenge
            .get("required_scope")
            .and_then(Value::as_str);
        let www_authenticate = request
            .challenge
            .get("www_authenticate")
            .and_then(Value::as_str)
            .map(str::to_string);
        let pending = auth::begin(
            resource_url,
            &oauth,
            claim,
            required_scope,
            www_authenticate.as_deref(),
        )
        .await
        .map_err(ToolError::Unavailable)?;
        let mut response = self
            .start_authorization(
                name.to_string(),
                record.fingerprint,
                request,
                pending,
                session_id,
            )
            .await?;
        if !outcome.affected.is_empty() {
            response["affected_servers"] = Value::from(outcome.affected);
        }
        Ok(response)
    }

    async fn start_authorization(
        &self,
        name: String,
        fingerprint: Vec<u8>,
        request: AuthRequest,
        pending: auth::PendingAuthorization,
        session_id: String,
    ) -> Result<Value, ToolError> {
        let expected = self.inner.oauth_sessions.lock().await.get(&name).cloned();
        let identity = Arc::new(AuthFlowState::new());
        let login = pending.claim.lease.clone();
        let remaining = login.remaining().await.map_err(ToolError::Unavailable)?;
        let url = pending.url.clone();
        let response = Value::Object(Map::from_iter([
            ("server".into(), Value::from(name.clone())),
            ("status".into(), Value::from("pending")),
            ("url".into(), Value::from(url.clone())),
            ("expires_in_seconds".into(), Value::from(remaining)),
        ]));
        let mut registrations = self.inner.pending.lock().await;
        let sessions = self.inner.oauth_sessions.lock().await;
        let mut servers = self.inner.servers.write().await;
        self.ensure_healthy().map_err(ToolError::Unavailable)?;
        if registrations.contains_key(&name)
            || !same_oauth_owner(sessions.get(&name), expected.as_ref())
        {
            return Err(ToolError::Unavailable(
                "MCP authentication ownership changed during setup".into(),
            ));
        }
        let tokens = expected
            .as_ref()
            .map(|session| session.lock_tokens())
            .transpose()
            .map_err(|error| ToolError::Unavailable(error.to_string()))?;
        let record = servers
            .get_mut(&name)
            .filter(|record| record.fingerprint == fingerprint)
            .ok_or_else(|| {
                ToolError::Unavailable(
                    "MCP configuration changed during authentication setup; retry auth".into(),
                )
            })?;
        let runtime = self.clone();
        let server = name.clone();
        let task_fingerprint = fingerprint.clone();
        let task_identity = Arc::clone(&identity);
        let task_expected = expected.clone();
        let event_generation = self.event_generation(&session_id);
        let (start, started) = oneshot::channel();
        let flow_obligation = AuthFlowObligation(Some(Arc::clone(&identity)));
        let attempt = AuthorizationAttempt {
            server,
            fingerprint: task_fingerprint,
            request,
            pending,
            session_id,
            event_generation,
            identity: task_identity,
            expected: task_expected,
        };
        let task = tokio::spawn(async move {
            if started.await.is_ok() && runtime.complete_authorization(attempt).await {
                flow_obligation.complete();
            }
        });
        let mut next = registrations.clone();
        next.insert(
            name,
            PendingRecord {
                login,
                identity: Arc::clone(&identity),
                url,
                fingerprint,
                abort: task.abort_handle(),
            },
        );
        self.ensure_healthy().map_err(ToolError::Unavailable)?;
        let retired_registrations = std::mem::replace(&mut *registrations, next);
        let retired_status = std::mem::replace(
            &mut record.status,
            ServerStatus::Pending(Arc::clone(&identity)),
        );
        drop(tokens);
        drop(servers);
        drop(sessions);
        drop(registrations);
        drop((retired_registrations, retired_status));
        let _ = start.send(());
        Ok(response)
    }

    async fn complete_authorization(&self, attempt: AuthorizationAttempt) -> bool {
        let AuthorizationAttempt {
            server,
            fingerprint,
            request,
            pending,
            session_id,
            event_generation,
            identity,
            expected,
        } = attempt;
        let operation = self.operation_gate(&server).await;
        let finished = auth::finish(pending).await;
        let _operation = operation.write().await;
        let _reload = self.inner.reload.lock().await;
        let result = async {
            {
                let registrations = self.inner.pending.lock().await;
                let sessions = self.inner.oauth_sessions.lock().await;
                let servers = self.inner.servers.read().await;
                if !registrations.get(&server).is_some_and(|flow| {
                    Arc::ptr_eq(&flow.identity, &identity) && flow.fingerprint == fingerprint
                }) || !same_oauth_owner(sessions.get(&server), expected.as_ref())
                    || servers
                        .get(&server)
                        .is_none_or(|record| record.fingerprint != fingerprint)
                {
                    return Err("MCP authentication flow was superseded".to_string());
                }
                if let Some(session) = &expected {
                    session.check_usable().map_err(|error| error.to_string())?;
                }
            }
            let completed = async {
                let (token, manager, lease) = finished?;
                let applied = self
                    .apply_credentials(
                        &server,
                        request,
                        admission::bearer(Some(&lease), token.clone()),
                    )
                    .await?;
                let mut session = OAuthSession::new(manager, token);
                session.login = Some(lease);
                Ok::<_, String>((Arc::new(session), applied))
            }
            .await;
            let mut challenges = self.inner.challenges.lock().await;
            let mut registrations = self.inner.pending.lock().await;
            let mut sessions = self.inner.oauth_sessions.lock().await;
            let mut servers = self.inner.servers.write().await;
            if !registrations.get(&server).is_some_and(|flow| {
                Arc::ptr_eq(&flow.identity, &identity) && flow.fingerprint == fingerprint
            }) || !same_oauth_owner(sessions.get(&server), expected.as_ref())
            {
                return Err("MCP authentication flow changed before commit".into());
            }
            self.ensure_healthy()?;
            let tokens = expected
                .as_ref()
                .map(|session| session.lock_tokens())
                .transpose()
                .map_err(|error| error.to_string())?;
            let record = servers
                .get_mut(&server)
                .filter(|record| record.fingerprint == fingerprint)
                .ok_or_else(|| {
                    "MCP configuration changed before authentication commit".to_string()
                })?;
            let mut next_challenges = challenges.clone();
            let mut next_registrations = registrations.clone();
            let mut next_sessions = sessions.clone();
            next_registrations.remove(&server);
            if let Ok((session, applied)) = &completed {
                if let Some(challenge) = applied.challenge() {
                    next_challenges.insert(server.clone(), challenge.clone());
                } else {
                    next_challenges.remove(&server);
                }
                next_sessions.insert(server.clone(), Arc::clone(session));
            }
            let status = match &completed {
                Ok((_, applied)) => applied.status(),
                Err(_) => ServerStatus::AuthenticationRequired,
            };
            if completed.is_ok()
                && let Some(owner) = &expected
            {
                let state = owner.generation.load(Ordering::Acquire);
                owner
                    .check_phase(state)
                    .map_err(|error| error.to_string())?;
                owner
                    .generation
                    .compare_exchange(
                        state,
                        state | OAuthSession::ISOLATED,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .map_err(|_| "MCP OAuth owner changed at authentication commit".to_string())?;
            }
            let retired = (
                std::mem::replace(&mut *challenges, next_challenges),
                std::mem::replace(&mut *registrations, next_registrations),
                std::mem::replace(&mut *sessions, next_sessions),
                std::mem::replace(&mut record.status, status),
            );
            drop(tokens);
            drop(servers);
            drop(sessions);
            drop(registrations);
            drop(challenges);
            drop(retired);
            self.retire_event_server(&server);
            Ok(match completed {
                Ok((_, applied)) => applied.complete(),
                Err(error) => Err(error),
            })
        }
        .await;
        let (settled, message) = match result {
            Ok(Ok(())) => (
                true,
                format!(
                    "MCP server {server} connected. Its tools are available now; continue the task using tool_search and tool as needed."
                ),
            ),
            Ok(Err(error)) => (
                true,
                format!("MCP server {server} failed to connect after authentication: {error}"),
            ),
            Err(error) => (
                false,
                format!("MCP server {server} failed to commit authentication: {error}"),
            ),
        };
        self.publish_to(
            &session_id,
            event_generation,
            McpEvent::notification(message),
        );
        settled
    }

    async fn apply_credentials(
        &self,
        server: &str,
        request: AuthRequest,
        token: String,
    ) -> Result<AppliedCredentials<'_>, String> {
        let mut credentials = MetadataMap::new();
        credentials.insert("access_token".into(), Value::String(token));
        let mut discovery = self
            .inner
            .servers
            .read()
            .await
            .get(server)
            .and_then(|record| record.discovery_challenges.as_ref())
            .map(admission::Challenges::listen);
        let mut publication = self.begin_backend_publication().await?;
        let manager = publication.backend()?;
        if let Err(error) = manager
            .resolve_auth(AuthResolution::provided(request, credentials))
            .await
        {
            publication.complete();
            return Err(format!("could not apply MCP credentials: {error}"));
        }
        let id = McpServerId::new(server);
        let connection = if manager.connected_server(&id).is_some() {
            Ok(())
        } else {
            manager
                .connect_server(&id)
                .await
                .map(|_| ())
                .map_err(|error| admission::discovery_error(server, error, discovery.as_mut()))
        };
        publication.release_backend();
        Ok(AppliedCredentials {
            publication,
            connection,
        })
    }

    async fn commit_auth_state(
        &self,
        name: &str,
        fingerprint: &[u8],
        expected: Option<&Arc<OAuthSession>>,
        challenge: Option<Option<AuthRequest>>,
        status: ServerStatus,
        replacement: Option<Arc<OAuthSession>>,
    ) -> Result<(), String> {
        let mut challenges = self.inner.challenges.lock().await;
        let mut sessions = self.inner.oauth_sessions.lock().await;
        let mut servers = self.inner.servers.write().await;
        self.ensure_healthy()?;
        if !same_oauth_owner(sessions.get(name), expected) {
            return Err("MCP OAuth owner changed before authentication commit".into());
        }
        let tokens = expected
            .map(|session| session.lock_tokens())
            .transpose()
            .map_err(|error| error.to_string())?;
        let record = servers
            .get_mut(name)
            .filter(|record| record.fingerprint == fingerprint)
            .ok_or_else(|| "MCP configuration changed before authentication commit".to_string())?;
        record.status.check_available()?;
        let mut next_challenges = challenges.clone();
        let mut next_sessions = sessions.clone();
        if let Some(challenge) = challenge {
            match challenge {
                Some(request) => {
                    next_challenges.insert(name.to_string(), request);
                }
                None => {
                    next_challenges.remove(name);
                }
            }
        }
        if let Some(session) = &replacement {
            next_sessions.insert(name.to_string(), Arc::clone(session));
        }
        if replacement.is_some()
            && let Some(owner) = expected
        {
            let state = owner.generation.load(Ordering::Acquire);
            owner
                .check_phase(state)
                .map_err(|error| error.to_string())?;
            owner
                .generation
                .compare_exchange(
                    state,
                    state | OAuthSession::ISOLATED,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .map_err(|_| "MCP OAuth owner changed at replacement commit".to_string())?;
        }
        let retired_challenges = std::mem::replace(&mut *challenges, next_challenges);
        let retired_sessions = std::mem::replace(&mut *sessions, next_sessions);
        let retired_status = std::mem::replace(&mut record.status, status);
        drop(tokens);
        drop(servers);
        drop(sessions);
        drop(challenges);
        drop((retired_challenges, retired_sessions, retired_status));
        if replacement.is_some() {
            self.retire_event_server(name);
        }
        self.inner.subscriptions.changed.notify_waiters();
        Ok(())
    }
}

#[derive(Clone)]
struct SearchCatalog {
    records: BTreeMap<String, ServerRecord>,
    tools: BTreeMap<String, Arc<[Arc<ToolSpec>]>>,
    event_servers: Vec<String>,
    events_incomplete: bool,
}

#[derive(Clone)]
pub struct ToolSearch {
    runtime: McpRuntime,
    artifact_root: PathBuf,
    spec: ToolSpec,
}

impl ToolSearch {
    pub fn new(runtime: McpRuntime, artifact_root: PathBuf) -> Self {
        Self {
            runtime,
            artifact_root,
            spec: ToolSpec::new(
                ToolName::new("tool_search"),
                "Reload the MCP config, finish connecting any servers still initializing, then rank every connected server's tools globally and return at most 5 precise matches, grouped by server with match counts. Up to 5 separately ranked event descriptors from SEP-3415 servers appear in events; use mcp_subscription to subscribe to events supporting poll delivery. Oversized tool definitions return schema_incomplete and a session-scoped schema_ref; use tool_schema to walk their canonical input schema. Long descriptions have bounded previews and description_artifact references readable with artifact. Strongly matching servers that need authentication or failed to connect are listed without tools. The exact query `mcp` instead returns a compact status list, with omission counts if the response cap excludes tail entries.",
                Value::Object(Map::from_iter([
                    ("type".into(), Value::from("object")),
                    (
                        "properties".into(),
                        Value::Object(Map::from_iter([(
                            "query".into(),
                            Value::Object(Map::from_iter([
                                ("type".into(), Value::from("string")),
                                (
                                    "description".into(),
                                    Value::from(
                                        "Capability, product, server, tool, or event keywords. The exact query `mcp` lists configured server statuses, subject to the reported response cap.",
                                    ),
                                ),
                            ])),
                        )])),
                    ),
                    ("required".into(), Value::Array(vec![Value::from("query")])),
                    ("additionalProperties".into(), Value::from(false)),
                ])),
            )
            .with_output_schema(Value::Object(Map::from_iter([
                ("type".into(), Value::from("object")),
                (
                    "properties".into(),
                    Value::Object(Map::from_iter([
                        (
                            "servers".into(),
                            Value::Object(Map::from_iter([
                                ("type".into(), Value::from("array")),
                                (
                                    "items".into(),
                                    Value::Object(Map::from_iter([
                                        ("type".into(), Value::from("object")),
                                        (
                                            "properties".into(),
                                            Value::Object(Map::from_iter([
                                                (
                                                    "name".into(),
                                                    Value::Object(Map::from_iter([(
                                                        "type".into(),
                                                        Value::from("string"),
                                                    )])),
                                                ),
                                                (
                                                    "description".into(),
                                                    Value::Object(Map::from_iter([(
                                                        "type".into(),
                                                        Value::from("string"),
                                                    )])),
                                                ),
                                                (
                                                    "status".into(),
                                                    Value::Object(Map::from_iter([(
                                                        "type".into(),
                                                        Value::from("string"),
                                                    )])),
                                                ),
                                                (
                                                    "error".into(),
                                                    Value::Object(Map::from_iter([(
                                                        "type".into(),
                                                        Value::from("string"),
                                                    )])),
                                                ),
                                                ("catalog_stale".into(), Value::Object(Map::from_iter([("type".into(), "boolean".into())]))),
                                                ("catalog_error".into(), Value::Object(Map::from_iter([("type".into(), "string".into())]))),
                                                ("subscription".into(), refresh::subscription_schema()),
                                                (
                                                    "available_tool_count".into(),
                                                    Value::Object(Map::from_iter([(
                                                        "type".into(),
                                                        Value::Array(vec![
                                                            Value::from("integer"),
                                                            Value::from("null"),
                                                        ]),
                                                    )])),
                                                ),
                                                (
                                                    "matched_tool_count".into(),
                                                    Value::Object(Map::from_iter([(
                                                        "type".into(),
                                                        Value::from("integer"),
                                                    )])),
                                                ),
                                                (
                                                    "returned_tool_count".into(),
                                                    Value::Object(Map::from_iter([(
                                                        "type".into(),
                                                        Value::from("integer"),
                                                    )])),
                                                ),
                                                (
                                                    "truncated".into(),
                                                    Value::Object(Map::from_iter([(
                                                        "type".into(),
                                                        Value::from("boolean"),
                                                    )])),
                                                ),
                                                (
                                                    "tools".into(),
                                                    Value::Object(Map::from_iter([
                                                        ("type".into(), Value::from("array")),
                                                        (
                                                            "items".into(),
                                                            Value::Object(Map::from_iter([(
                                                                "type".into(),
                                                                Value::from("object"),
                                                            )])),
                                                        ),
                                                    ])),
                                                ),
                                            ])),
                                        ),
                                        (
                                            "required".into(),
                                            Value::Array(vec![
                                                Value::from("name"),
                                                Value::from("description"),
                                                Value::from("status"),
                                                Value::from("available_tool_count"),
                                            ]),
                                        ),
                                        ("additionalProperties".into(), Value::from(false)),
                                    ])),
                                ),
                            ])),
                        ),
                        (
                            "events".into(),
                            event_search::result_schema(),
                        ),
                        (
                            "events_truncated".into(),
                            object([("type", "boolean".into())]),
                        ),
                        (
                            "total_matched".into(),
                            Value::Object(Map::from_iter([("type".into(), Value::from("integer"))])),
                        ),
                        (
                            "total_returned".into(),
                            Value::Object(Map::from_iter([("type".into(), Value::from("integer"))])),
                        ),
                        (
                            "total_servers".into(),
                            Value::Object(Map::from_iter([("type".into(), Value::from("integer"))])),
                        ),
                        (
                            "returned_servers".into(),
                            Value::Object(Map::from_iter([("type".into(), Value::from("integer"))])),
                        ),
                        (
                            "truncated".into(),
                            Value::Object(Map::from_iter([("type".into(), Value::from("boolean"))])),
                        ),
                    ])),
                ),
                (
                    "required".into(),
                    Value::Array(vec![Value::from("servers")]),
                ),
                ("additionalProperties".into(), Value::from(false)),
            ]))),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchInput {
    query: String,
}

#[async_trait]
impl Tool for ToolSearch {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        _: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let scope = schema::DiscoveryScope::new(&self.artifact_root, &request);
        let input: SearchInput = serde_json::from_value(request.input)
            .map_err(|error| ToolError::InvalidInput(error.to_string()))?;
        let matches = self.runtime.search_scoped(&input.query, scope).await?;
        Ok(ToolResult::new(ToolResultPart::success(
            request.call_id,
            ToolOutput::structured(matches),
        )))
    }
}

#[derive(Clone)]
pub struct AuthTool {
    runtime: McpRuntime,
    spec: ToolSpec,
}

impl AuthTool {
    pub fn new(runtime: McpRuntime) -> Self {
        Self {
            runtime,
            spec: ToolSpec::new(
                ToolName::new("auth"),
                "Manage a remote MCP login by exact server name. authenticate (default) reuses a login; reauthenticate replaces it with a fresh browser sign-in; clear signs out without opening a browser. Both reset actions apply to all aliases sharing that login. Return any URL to the user. For pending without a URL, connecting means wait for connection; owned_by_current_runtime=false means finish sign-in in the other session. Browser completion notifies the originating session.",
                Value::Object(Map::from_iter([
                    ("type".into(), Value::from("object")),
                    (
                        "properties".into(),
                        Value::Object(Map::from_iter([
                            (
                                "name".into(),
                                Value::Object(Map::from_iter([
                                    ("type".into(), Value::from("string")),
                                    ("description".into(), Value::from("Exact server name returned by tool_search.")),
                                ])),
                            ),
                            (
                                "action".into(),
                                Value::Object(Map::from_iter([
                                    ("type".into(), Value::from("string")),
                                    ("enum".into(), Value::from(vec!["authenticate", "reauthenticate", "clear"])),
                                ])),
                            ),
                        ])),
                    ),
                    ("required".into(), Value::Array(vec![Value::from("name")])),
                    ("additionalProperties".into(), Value::from(false)),
                ])),
            )
            .with_output_schema(Value::Object(Map::from_iter([("type".into(), Value::from("object"))]))),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthInput {
    name: String,
    #[serde(default)]
    action: AuthAction,
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum AuthAction {
    #[default]
    Authenticate,
    Reauthenticate,
    Clear,
}

#[async_trait]
impl Tool for AuthTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        _: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let input: AuthInput = serde_json::from_value(request.input)
            .map_err(|error| ToolError::InvalidInput(error.to_string()))?;
        let result = self
            .runtime
            .authorize(&input.name, request.session_id.to_string(), input.action)
            .await?;
        Ok(ToolResult::new(ToolResultPart::success(
            request.call_id,
            ToolOutput::structured(result),
        )))
    }
}

enum ReplayOutcome {
    Usable,
    LoginRequired,
    // The tool adapter flattens a second challenge; raw reads retain it.
    Rejected(Option<Box<AuthRequest>>),
}

struct ReplayCleanup {
    installed: bool,
    outcome: ReplayOutcome,
    session: Option<Arc<OAuthSession>>,
    target: Option<(McpRuntime, String, Vec<u8>, tokio::runtime::Handle)>,
    obligation: Option<CleanupObligation>,
}

impl ReplayCleanup {
    fn empty() -> Self {
        Self {
            session: None,
            target: None,
            obligation: None,
            installed: false,
            outcome: ReplayOutcome::Usable,
        }
    }

    fn new(
        session: Option<Arc<OAuthSession>>,
        runtime: McpRuntime,
        target: Option<(String, Vec<u8>)>,
    ) -> Result<Self, ToolError> {
        if let Some(session) = &session {
            session
                .check_usable()
                .map_err(|error| ToolError::Unavailable(error.to_string()))?;
        }
        let target = target
            .map(|(server, fingerprint)| {
                tokio::runtime::Handle::try_current()
                    .map(|handle| (runtime, server, fingerprint, handle))
                    .map_err(|error| {
                        ToolError::Unavailable(format!(
                            "MCP replay cleanup executor unavailable: {error}"
                        ))
                    })
            })
            .transpose()?;
        Ok(Self {
            session,
            target,
            obligation: None,
            installed: false,
            outcome: ReplayOutcome::Usable,
        })
    }

    // Record installation synchronously, before awaiting a replay that may be
    // cancelled. Drop must settle the same bearer the transport is using.
    fn installed(mut self) -> Self {
        self.installed = true;
        self
    }

    async fn finish(mut self, outcome: ReplayOutcome) -> Result<Option<u64>, OAuthSessionError> {
        self.outcome = outcome;
        let Some(session) = &self.session else {
            return Ok(None);
        };
        let obligation = CleanupObligation::claim(session)?;
        let generation = obligation.generation();
        self.obligation = Some(obligation);
        let result = session.finish_replay(generation, self.installed);
        if let Some(obligation) = &self.obligation
            && let Some((runtime, server, fingerprint, _)) = &self.target
        {
            let matched = runtime
                .finish_tool_call(
                    server,
                    fingerprint,
                    obligation.generation(),
                    &self.outcome,
                    Some(session),
                )
                .await;
            if !matched {
                // Dropping this exact obligation retires only the old owner.
                self.target = None;
                self.session = None;
                return Err(OAuthSessionError::Isolated);
            }
        }
        session.wait_for_refresh_settlement(generation).await?;
        let acknowledgement = match self.obligation.take() {
            Some(obligation) => obligation.acknowledge(),
            None => Ok(()),
        };
        self.target = None;
        self.session = None;
        acknowledgement?;
        result
    }
}

impl Drop for ReplayCleanup {
    fn drop(&mut self) {
        let Some(session) = self.session.take() else {
            return;
        };
        let obligation = match self.obligation.take() {
            Some(obligation) => obligation,
            None => match CleanupObligation::claim(&session) {
                Ok(obligation) => obligation,
                // Another exact-generation obligation already owns settlement.
                // It remains recorded in the surviving owner; do not steal it.
                Err(OAuthSessionError::CleanupPending) => return,
                Err(_) => {
                    session.isolate();
                    return;
                }
            },
        };
        let _completion = session.finish_replay(obligation.generation(), self.installed);
        if let Some((runtime, server, fingerprint, handle)) = self.target.take() {
            // Capture the armed obligation itself, not only its identifiers.
            // Runtime destruction before first poll drops it and fences reuse.
            let outcome = std::mem::replace(&mut self.outcome, ReplayOutcome::Usable);
            handle.spawn(async move {
                if runtime
                    .finish_tool_call(
                        &server,
                        &fingerprint,
                        obligation.generation(),
                        &outcome,
                        Some(&session),
                    )
                    .await
                    && session
                        .wait_for_refresh_settlement(obligation.generation())
                        .await
                        .is_ok()
                {
                    let _acknowledgement = obligation.acknowledge();
                }
            });
        }
    }
}

#[derive(Clone)]
pub struct McpTool {
    root: Option<PathBuf>,
    runtime: McpRuntime,
    catalog: CatalogReader,
    executor: Arc<dyn ToolExecutor>,
    spec: ToolSpec,
}

#[allow(dead_code)]
enum McpOperationGuard {
    Shared(OwnedRwLockReadGuard<()>),
    Exclusive(OwnedRwLockWriteGuard<()>),
}

#[derive(Clone, Copy)]
enum InvocationTarget<'a> {
    Tool(&'a str),
    Server(&'a str),
}

struct McpInvocationLease {
    server: String,
    fingerprint: Vec<u8>,
    _operation: McpOperationGuard,
    _generation: Option<OwnedRwLockReadGuard<()>>,
}

struct ExecutedMcpCall {
    outcome: ToolExecutionOutcome,
    replay: ReplayCleanup,
    _invocation: Option<McpInvocationLease>,
}

impl McpTool {
    pub(crate) fn with_root(mut self, root: PathBuf) -> Self {
        self.root = Some(root);
        self
    }

    pub fn new(runtime: McpRuntime) -> Self {
        let catalog = runtime.catalog();
        let source: Arc<dyn ToolSource> = Arc::new(catalog.clone());
        Self {
            runtime,
            root: None,
            catalog,
            executor: Arc::new(BasicToolExecutor::new([source])),
            spec: ToolSpec::new(
                ToolName::new("tool"),
                "Invoke an authenticated MCP tool returned by tool_search.",
                Value::Object(Map::from_iter([
                    ("type".into(), Value::from("object")),
                    (
                        "properties".into(),
                        Value::Object(Map::from_iter([
                            (
                                "name".into(),
                                Value::Object(Map::from_iter([(
                                    "type".into(),
                                    Value::from("string"),
                                )])),
                            ),
                            (
                                "args".into(),
                                Value::Object(Map::from_iter([(
                                    "type".into(),
                                    Value::from("object"),
                                )])),
                            ),
                            (
                                "timeout_seconds".into(),
                                Value::Object(Map::from_iter([
                                    ("type".into(), Value::from("integer")),
                                    ("minimum".into(), Value::from(1)),
                                    ("maximum".into(), Value::from(MAX_TOOL_TIMEOUT_SECONDS)),
                                    (
                                        "description".into(),
                                        Value::from(
                                            "Overrides the default deadline (20 minutes for ChatGPT Sound, 60 seconds otherwise).",
                                        ),
                                    ),
                                ])),
                            ),
                        ])),
                    ),
                    (
                        "required".into(),
                        Value::Array(vec![Value::from("name"), Value::from("args")]),
                    ),
                    ("additionalProperties".into(), Value::from(false)),
                ])),
            ),
        }
    }

    fn timeout(object: &serde_json::Map<String, Value>) -> Result<Duration, ToolError> {
        let Some(value) = object.get("timeout_seconds") else {
            return Ok(DEFAULT_TOOL_TIMEOUT);
        };
        let Some(seconds) = value
            .as_u64()
            .filter(|seconds| (1..=MAX_TOOL_TIMEOUT_SECONDS).contains(seconds))
        else {
            return Err(ToolError::InvalidInput(format!(
                "timeout_seconds must be an integer from 1 to {MAX_TOOL_TIMEOUT_SECONDS}"
            )));
        };
        Ok(Duration::from_secs(seconds))
    }

    async fn dispatch(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> ToolExecutionOutcome {
        let Some(object) = request.input.as_object() else {
            return ToolExecutionOutcome::Failed(ToolError::InvalidInput(
                "arguments must be an object".into(),
            ));
        };
        if object
            .keys()
            .any(|key| key != "name" && key != "args" && key != "timeout_seconds")
        {
            return ToolExecutionOutcome::Failed(ToolError::InvalidInput(
                "unknown field in tool arguments".into(),
            ));
        }
        let Some(name) = object
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_owned)
        else {
            return ToolExecutionOutcome::Failed(ToolError::InvalidInput(
                "name must be a string".into(),
            ));
        };
        let Some(args) = object
            .get("args")
            .filter(|value| value.is_object())
            .cloned()
        else {
            return ToolExecutionOutcome::Failed(ToolError::InvalidInput(
                "args must be an object".into(),
            ));
        };
        let timeout = match Self::timeout(object) {
            Ok(timeout) => timeout,
            Err(error) => return ToolExecutionOutcome::Failed(error),
        };
        let tool_name = ToolName::new(name.clone());
        let Some(scope) = context.execution_scope.clone() else {
            return ToolExecutionOutcome::Failed(ToolError::Unavailable(
                "tool requires an execution scope".into(),
            ));
        };
        let sound = sound::remote_name(&name);
        let timeout = if sound.is_some() && !object.contains_key("timeout_seconds") {
            Duration::from_secs(1200)
        } else {
            timeout
        };
        let timeout_name = name.clone();
        let call = tokio::time::timeout(timeout, async {
            if let Some(remote) = sound {
                let catalog = self.runtime.inner.sound.as_ref().ok_or_else(|| {
                    ToolError::Unavailable(
                        "Run kit auth login openai and restart Kit to use Sound".into(),
                    )
                })?;
                let root = self
                    .root
                    .as_deref()
                    .ok_or_else(|| ToolError::Unavailable("Sound requires a Kit session".into()))?;
                let executor = catalog
                    .executor(&self.runtime.inner.credential_storage, root, remote)
                    .await?;
                let scope = ToolExecutionScope { executor, ..scope };
                let child = ToolRequest::new(
                    request.call_id,
                    tool_name,
                    args,
                    request.session_id,
                    request.turn_id,
                )
                .with_metadata(request.metadata);
                return Ok(ExecutedMcpCall {
                    outcome: scope.execute_child(child).await,
                    replay: ReplayCleanup::empty(),
                    _invocation: None,
                });
            }
            // A resumed conversation can invoke a previously discovered tool
            // without searching this attachment's fresh, lazily populated catalog.
            if self.catalog.get(&tool_name).is_none() {
                if let Some((server, _, _, _)) = self
                    .runtime
                    .invocation_server(InvocationTarget::Tool(&name))
                    .await
                {
                    self.runtime
                        .initialize_servers(&[server])
                        .await
                        .map_err(ToolError::Unavailable)?;
                }
                if self.catalog.get(&tool_name).is_none() {
                    return Err(ToolError::InvalidInput(format!(
                        "unknown MCP tool: {}",
                        tool_name.0
                    )));
                }
            }
            Ok(self
                .dispatch_call(request, scope, name, tool_name, args)
                .await)
        });
        let result = if let Some(cancellation) = context.cancellation.clone() {
            // A ready cancellation wins a simultaneous ready result. Cancellation
            // drops dispatch (including its process/ownership guards), but cannot
            // prove a remote side effect did not happen; do not replay the loser.
            let cancelled = std::pin::pin!(cancellation.cancelled());
            let call = std::pin::pin!(call);
            match futures_util::future::select(cancelled, call).await {
                futures_util::future::Either::Left(((), _)) => {
                    return ToolExecutionOutcome::Failed(ToolError::Cancelled);
                }
                futures_util::future::Either::Right((result, _)) => result,
            }
        } else {
            call.await
        };
        match result {
            Ok(Ok(call)) => self.finish_dispatch(call).await,
            Ok(Err(error)) => ToolExecutionOutcome::FailedBeforeInvocation(error),
            Err(_) => ToolExecutionOutcome::Failed(ToolError::ExecutionFailed(format!(
                "MCP tool {timeout_name} timed out after {} seconds; inspect remote state before retrying side effects",
                timeout.as_secs()
            ))),
        }
    }

    async fn dispatch_call(
        &self,
        request: ToolRequest,
        scope: ToolExecutionScope,
        name: String,
        tool_name: ToolName,
        args: Value,
    ) -> ExecutedMcpCall {
        let invocation = match self.runtime.acquire_invocation(&name).await {
            Ok(invocation) => invocation,
            Err(error) => {
                return ExecutedMcpCall {
                    outcome: ToolExecutionOutcome::FailedBeforeInvocation(error),
                    replay: ReplayCleanup::empty(),
                    _invocation: None,
                };
            }
        };
        let server = Some((invocation.server.clone(), invocation.fingerprint.clone()));
        let replay = match ReplayCleanup::new(
            match server.as_ref() {
                Some((server, _)) => self
                    .runtime
                    .inner
                    .oauth_sessions
                    .lock()
                    .await
                    .get(server)
                    .cloned(),
                None => None,
            },
            self.runtime.clone(),
            server.clone(),
        ) {
            Ok(replay) => replay,
            Err(error) => {
                return ExecutedMcpCall {
                    outcome: ToolExecutionOutcome::FailedBeforeInvocation(error),
                    replay: ReplayCleanup::empty(),
                    _invocation: Some(invocation),
                };
            }
        };
        let scope = ToolExecutionScope {
            executor: Arc::clone(&self.executor),
            ..scope
        };
        let outcome = scope
            .execute_child(
                ToolRequest::new(
                    request.call_id,
                    tool_name,
                    args,
                    request.session_id,
                    request.turn_id,
                )
                .with_metadata(request.metadata),
            )
            .await;
        ExecutedMcpCall {
            outcome,
            replay,
            _invocation: Some(invocation),
        }
    }

    async fn finish_dispatch(&self, call: ExecutedMcpCall) -> ToolExecutionOutcome {
        let ExecutedMcpCall {
            outcome,
            replay,
            _invocation,
        } = call;
        let succeeded = matches!(outcome, ToolExecutionOutcome::Completed(_));
        let error = match &outcome {
            ToolExecutionOutcome::FailedBeforeInvocation(error)
            | ToolExecutionOutcome::Failed(error) => Some(error.to_string()),
            _ => None,
        };
        let replay_rejected = error.as_deref().is_some_and(agentkit_replay_rejected);
        let auth_not_applied = error.as_deref().is_some_and(agentkit_auth_not_applied);
        let reached_server = succeeded || error.is_some() && !auth_not_applied;
        let interrupted = matches!(outcome, ToolExecutionOutcome::Interrupted(_));
        let replay = if reached_server {
            replay.installed()
        } else {
            replay
        };
        let settlement = if replay_rejected {
            ReplayOutcome::Rejected(None)
        } else if interrupted || reached_server {
            ReplayOutcome::Usable
        } else {
            ReplayOutcome::LoginRequired
        };
        if let Err(error) = replay.finish(settlement).await {
            return ToolExecutionOutcome::Failed(ToolError::ExecutionFailed(error.to_string()));
        }
        if replay_rejected {
            ToolExecutionOutcome::Failed(ToolError::ExecutionFailed(
                "MCP credentials were rejected after refresh; call auth with that server name"
                    .into(),
            ))
        } else {
            outcome
        }
    }
}

#[async_trait]
impl Tool for McpTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        match self.dispatch(request, context).await {
            ToolExecutionOutcome::Completed(value) => Ok(value),
            ToolExecutionOutcome::FailedBeforeInvocation(error)
            | ToolExecutionOutcome::Failed(error) => Err(error),
            ToolExecutionOutcome::Interrupted(_) => {
                Err(ToolError::Unavailable("MCP tool requires approval".into()))
            }
        }
    }

    async fn invoke_outcome(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> ToolExecutionOutcome {
        self.dispatch(request, context).await
    }
}

pub fn empty() -> McpRuntime {
    let challenges = Arc::new(Mutex::new(BTreeMap::new()));
    let servers = Arc::new(RwLock::new(BTreeMap::new()));
    let healthy = Arc::new(AtomicBool::new(true));
    let oauth_sessions = Arc::new(Mutex::new(BTreeMap::new()));
    let active_replays = Arc::new(Mutex::new(BTreeMap::new()));
    let credential_storage = CredentialStorage::Memory;
    let manager = McpServerManager::new().with_handler_config(
        McpHandlerConfig::new().with_auth_responder(Arc::new(AuthRecorder {
            healthy: Arc::clone(&healthy),
            challenges: Arc::clone(&challenges),
            servers: Arc::clone(&servers),
            oauth_sessions: Arc::clone(&oauth_sessions),
            active_replays: Arc::clone(&active_replays),
            credential_storage: credential_storage.clone(),
        })),
    );
    McpRuntime::new(
        manager,
        servers,
        challenges,
        (oauth_sessions, active_replays, healthy),
        (credential_storage, None),
        ReloadState {
            sources: Vec::new(),
            entries: BTreeMap::new(),
            plugins: BTreeMap::new(),
            plugin_entries: BTreeMap::new(),
            plugin_resolved: Weak::new(),
            plugin_source: None,
        },
        true,
    )
}

#[derive(Clone)]
struct PreparedText {
    normalized: String,
}

impl PreparedText {
    fn new(value: &str) -> Self {
        let mut normalized = String::new();
        Self::fill_into(&mut normalized, value);
        Self { normalized }
    }

    fn fill(&mut self, value: &str) {
        Self::fill_into(&mut self.normalized, value);
    }

    fn fill_into(normalized: &mut String, value: &str) {
        normalized.clear();
        normalized.reserve(value.len());
        let mut need_space = false;
        if value.is_ascii() {
            for &byte in value.as_bytes() {
                if byte.is_ascii_alphanumeric() {
                    if need_space && !normalized.is_empty() {
                        normalized.push(' ');
                    }
                    normalized.push(byte.to_ascii_lowercase() as char);
                    need_space = false;
                } else {
                    need_space = true;
                }
            }
        } else {
            for ch in value.to_lowercase().chars() {
                if ch.is_alphanumeric() {
                    if need_space && !normalized.is_empty() {
                        normalized.push(' ');
                    }
                    normalized.push(ch);
                    need_space = false;
                } else {
                    need_space = true;
                }
            }
        }
    }

    fn tokens(&self) -> impl Iterator<Item = &str> {
        self.normalized.split_ascii_whitespace()
    }
}

struct PreparedQuery {
    normalized: String,
    tokens: Vec<(String, usize)>,
}

impl PreparedQuery {
    fn new(value: &str) -> Option<Self> {
        let text = PreparedText::new(value);
        let mut seen = BTreeSet::new();
        let mut tokens = Vec::new();
        for token in text.tokens() {
            if seen.insert(token) {
                tokens.push((token.to_owned(), token.chars().count()));
            }
        }
        (!tokens.is_empty()).then_some(Self {
            normalized: text.normalized,
            tokens,
        })
    }
}

struct PreparedDoc {
    name: PreparedText,
    description: PreparedText,
}

impl PreparedDoc {
    fn new(name: &str, description: &str) -> Self {
        Self {
            name: PreparedText::new(name),
            description: PreparedText::new(description),
        }
    }

    fn fill(&mut self, name: &str, description: &str) {
        self.name.fill(name);
        self.description.fill(description);
    }
}

#[cfg(test)]
struct PreparedSpec<'a> {
    spec: &'a ToolSpec,
    doc: PreparedDoc,
}

#[cfg(test)]
impl<'a> PreparedSpec<'a> {
    fn new(spec: &'a ToolSpec) -> Self {
        let doc = PreparedDoc::new(&spec.name.0, &spec.description);
        Self { spec, doc }
    }
}

fn regular_term_score(term: &str, char_len: usize, doc: &PreparedDoc) -> u32 {
    if doc.name.normalized.contains(term) {
        let mut best = 0;
        for token in doc.name.tokens() {
            if token == term {
                return 200;
            }
            if best < 140 && char_len >= 2 && token.starts_with(term) {
                best = 140;
            } else if best < 100 && char_len >= 3 && token.contains(term) {
                best = 100;
            }
        }
        if best > 0 {
            return best;
        }
    }
    if !doc.description.normalized.contains(term) {
        return 0;
    }
    let mut best = 0;
    for token in doc.description.tokens() {
        if token == term {
            return 30;
        }
        if best < 20 && char_len >= 2 && token.starts_with(term) {
            best = 20;
        } else if best < 10 && char_len >= 3 && token.contains(term) {
            best = 10;
        }
    }
    best
}

fn fuzzy_term_score(term: &str, char_len: usize, doc: &PreparedDoc) -> u32 {
    let limit = match char_len {
        5..=7 => 1,
        8.. => 2,
        _ => return 0,
    };
    if doc
        .name
        .tokens()
        .any(|token| levenshtein_within(term, char_len, token, limit))
    {
        50
    } else if doc
        .description
        .tokens()
        .any(|token| levenshtein_within(term, char_len, token, limit))
    {
        8
    } else {
        0
    }
}

fn levenshtein_slice_within<T: Eq>(a: &[T], b: &[T], limit: usize) -> bool {
    if a.len().abs_diff(b.len()) > limit {
        return false;
    }
    let prefix = a.iter().zip(b).take_while(|(x, y)| x == y).count();
    let a = &a[prefix..];
    let b = &b[prefix..];
    let suffix = a
        .iter()
        .rev()
        .zip(b.iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    let a = &a[..a.len() - suffix];
    let b = &b[..b.len() - suffix];
    if a.is_empty() {
        return b.len() <= limit;
    }
    if b.is_empty() {
        return a.len() <= limit;
    }
    let run = |row: &mut [usize]| -> bool {
        for (j, cell) in row.iter_mut().enumerate() {
            *cell = j;
        }
        for (i, left_ch) in a.iter().enumerate() {
            let mut prev_diag = row[0];
            row[0] = i + 1;
            let mut row_min = row[0];
            for (j, right_ch) in b.iter().enumerate() {
                let prev_up = row[j + 1];
                let cost = usize::from(left_ch != right_ch);
                let val = (row[j] + 1).min(prev_up + 1).min(prev_diag + cost);
                prev_diag = prev_up;
                row[j + 1] = val;
                row_min = row_min.min(val);
            }
            if row_min > limit {
                return false;
            }
        }
        row[b.len()] <= limit
    };
    if b.len() < 64 {
        let mut stack = [0usize; 64];
        run(&mut stack[..=b.len()])
    } else {
        let mut heap = vec![0usize; b.len() + 1];
        run(&mut heap)
    }
}

fn levenshtein_within(left: &str, left_chars: usize, right: &str, limit: usize) -> bool {
    if left.is_ascii() && right.is_ascii() {
        return levenshtein_slice_within(left.as_bytes(), right.as_bytes(), limit);
    }
    let right_chars = right.chars().count();
    if left_chars.abs_diff(right_chars) > limit {
        return false;
    }
    let left_vec = left.chars().collect::<Vec<_>>();
    let right_vec = right.chars().collect::<Vec<_>>();
    levenshtein_slice_within(&left_vec, &right_vec, limit)
}

struct ScoredDoc {
    score: u32,
    full_coverage: bool,
    name_matched: bool,
}

fn finalize_scored_doc(
    query: &PreparedQuery,
    doc: &PreparedDoc,
    mut score: u32,
    matched: u32,
    name_token_hit: bool,
) -> Option<ScoredDoc> {
    if matched == 0 {
        return None;
    }
    let name_contains_query = doc.name.normalized.contains(&query.normalized);
    score += if query.normalized == doc.name.normalized {
        1_000
    } else if name_contains_query {
        300
    } else if doc.description.normalized.contains(&query.normalized) {
        60
    } else {
        0
    };
    let full_coverage = matched as usize == query.tokens.len();
    score += 10 * matched.saturating_sub(1);
    if full_coverage {
        score += 20;
    }
    Some(ScoredDoc {
        score,
        full_coverage,
        name_matched: name_contains_query || name_token_hit,
    })
}

fn score_doc(query: &PreparedQuery, doc: &PreparedDoc, fuzzy: &[bool]) -> Option<ScoredDoc> {
    let mut score = 0_u32;
    let mut matched = 0_u32;
    let mut name_token_hit = false;
    for (index, (term, char_len)) in query.tokens.iter().enumerate() {
        let regular = regular_term_score(term, *char_len, doc);
        if regular >= 100 {
            name_token_hit = true;
        }
        let term_score = if regular == 0 && fuzzy.get(index).copied().unwrap_or(false) {
            fuzzy_term_score(term, *char_len, doc)
        } else {
            regular
        };
        if term_score > 0 {
            matched += 1;
            score += term_score;
        }
    }
    finalize_scored_doc(query, doc, score, matched, name_token_hit)
}

fn score_doc_regular(
    query: &PreparedQuery,
    doc: &PreparedDoc,
    any_regular_hit: &mut [bool],
) -> Option<ScoredDoc> {
    let mut score = 0_u32;
    let mut matched = 0_u32;
    let mut name_token_hit = false;
    for (index, (term, char_len)) in query.tokens.iter().enumerate() {
        let regular = regular_term_score(term, *char_len, doc);
        if regular > 0 {
            any_regular_hit[index] = true;
            if regular >= 100 {
                name_token_hit = true;
            }
            matched += 1;
            score += regular;
        }
    }
    finalize_scored_doc(query, doc, score, matched, name_token_hit)
}

fn passes_search_gates(scored: ScoredDoc) -> Option<u32> {
    (scored.score >= SEARCH_MIN_SCORE && (scored.full_coverage || scored.name_matched))
        .then_some(scored.score)
}

/// Scores a spec against the query with the high-precision gates applied:
/// the ranked score must reach `SEARCH_MIN_SCORE`, and the spec must either
/// match every query term or match the query in its name.
#[cfg(test)]
fn matched_score(query: &PreparedQuery, spec: &PreparedSpec<'_>, fuzzy: &[bool]) -> Option<u32> {
    passes_search_gates(score_doc(query, &spec.doc, fuzzy)?)
}

fn bounded_server_text(value: &str) -> &str {
    if value.len() <= SEARCH_SERVER_TEXT_BYTE_CAP {
        return value;
    }
    let mut end = SEARCH_SERVER_TEXT_BYTE_CAP;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

/// Renders the `tool_search` response from a snapshot of the configured
/// server records and each connected server's tool specs. The exact query
/// `mcp` produces the compact server listing; every other query ranks all
/// connected tools globally and returns at most `SEARCH_RESULT_LIMIT` of
/// them. Both modes drop tail results until the serialized response fits
/// `SEARCH_RESULT_BYTE_CAP`.
#[cfg(test)]
fn render_search(
    query: &PreparedQuery,
    records: &BTreeMap<String, ServerRecord>,
    available: &BTreeMap<String, Vec<ToolSpec>>,
) -> Result<Value, ToolError> {
    let available = available
        .iter()
        .map(|(name, specs)| (name.clone(), specs.iter().cloned().map(Arc::new).collect()))
        .collect();
    render_search_scoped(
        query,
        records,
        &available,
        &schema::DiscoveryScope::testing(),
    )
}

fn render_search_scoped(
    query: &PreparedQuery,
    records: &BTreeMap<String, ServerRecord>,
    available: &BTreeMap<String, Arc<[Arc<ToolSpec>]>>,
    scope: &schema::DiscoveryScope,
) -> Result<Value, ToolError> {
    if query.normalized == "mcp" {
        let total_servers = records.len();
        let servers = records
            .iter()
            .map(|(name, record)| {
                let mut entry = Value::Object(Map::from_iter([
                    ("name".into(), Value::from(name.to_owned())),
                    (
                        "description".into(),
                        Value::from(bounded_server_text(&record.description)),
                    ),
                    ("status".into(), Value::from(record.status.as_str())),
                    (
                        "available_tool_count".into(),
                        available
                            .get(name)
                            .map(|tools| Value::from(tools.len()))
                            .unwrap_or(Value::Null),
                    ),
                ]));
                refresh::render_diagnostics(&mut entry, record);
                if let Some(error) = record.status.error() {
                    entry["error"] = Value::String(bounded_server_text(error).into());
                }
                entry
            })
            .collect::<Vec<_>>();
        let mut response = Value::Object(Map::from_iter([
            ("returned_servers".into(), Value::from(servers.len())),
            ("servers".into(), Value::Array(servers)),
            ("total_servers".into(), Value::from(total_servers)),
            ("truncated".into(), Value::from(false)),
        ]));
        loop {
            if crate::compose_output::value_json_bytes_within(&response, SEARCH_RESULT_BYTE_CAP)
                .is_some()
            {
                return Ok(response);
            }
            let popped = response
                .get_mut("servers")
                .and_then(Value::as_array_mut)
                .and_then(Vec::pop);
            if popped.is_none() {
                return Err(ToolError::ExecutionFailed(
                    "empty compact MCP search response exceeds byte cap".into(),
                ));
            }
            let len = response
                .get("servers")
                .and_then(Value::as_array)
                .map_or(0, Vec::len);
            response["returned_servers"] = Value::from(len);
            response["truncated"] = Value::from(len < total_servers);
        }
    }

    let mut doc = PreparedDoc::new("", "");
    let mut any_regular_hit = vec![false; query.tokens.len()];
    let mut candidates: Vec<(&str, &ToolSpec, u32)> = Vec::new();
    for (server, specs) in available {
        for spec in specs.iter() {
            doc.fill(&spec.name.0, &spec.description);
            if let Some(score) =
                score_doc_regular(query, &doc, &mut any_regular_hit).and_then(passes_search_gates)
            {
                candidates.push((server.as_str(), spec, score));
            }
        }
    }
    let need_fuzzy = query
        .tokens
        .iter()
        .enumerate()
        .any(|(index, (_, char_len))| *char_len >= 5 && !any_regular_hit[index]);
    if need_fuzzy {
        let fuzzy = any_regular_hit.iter().map(|hit| !hit).collect::<Vec<_>>();
        candidates.clear();
        for (server, specs) in available {
            for spec in specs.iter() {
                doc.fill(&spec.name.0, &spec.description);
                if let Some(score) = score_doc(query, &doc, &fuzzy).and_then(passes_search_gates) {
                    candidates.push((server.as_str(), spec, score));
                }
            }
        }
    }
    if let Some(top) = candidates.iter().map(|(_, _, score)| *score).max() {
        candidates.retain(|(_, _, score)| score * 3 >= top);
    }
    candidates.sort_by(|(_, left, left_score), (_, right, right_score)| {
        right_score
            .cmp(left_score)
            .then_with(|| left.name.0.cmp(&right.name.0))
    });

    let mut matched = BTreeMap::<&str, usize>::new();
    for (server, _, _) in &candidates {
        *matched.entry(*server).or_default() += 1;
    }
    // A server without returned tools appears only when non-connected and on
    // a strong name match, so a description-only hit cannot surface
    // unrelated auth/error servers. Strong groups are appended after the
    // returned-tool groups, ordered by score then name.
    let mut strong_servers = Vec::new();
    for (name, record) in records {
        if matches!(record.status, ServerStatus::Connected) {
            continue;
        }
        // Only relevant searches include a failed built-in Sound discovery.
        // Its service name need not occur in a query such as "speech".
        if name == sound::SERVER {
            strong_servers.push((name.as_str(), 0));
            continue;
        }
        doc.fill(name, &record.description);
        match score_doc(query, &doc, &[]) {
            Some(scored) if scored.name_matched => {
                strong_servers.push((name.as_str(), scored.score))
            }
            None if doc.name.normalized.contains(&query.normalized) => {
                strong_servers.push((name.as_str(), 0));
            }
            _ => {}
        }
    }
    strong_servers.sort_by(|(left, left_score), (right, right_score)| {
        right_score.cmp(left_score).then_with(|| left.cmp(right))
    });

    let group_for = |name: &str, tools: Vec<Value>| {
        let record = &records[name];
        let matched_count = matched.get(name).copied().unwrap_or(0);
        let mut group = Value::Object(Map::from_iter([
            ("name".into(), Value::from(name.to_owned())),
            (
                "description".into(),
                Value::from(bounded_server_text(&record.description)),
            ),
            ("status".into(), Value::from(record.status.as_str())),
            (
                "available_tool_count".into(),
                available
                    .get(name)
                    .map(|tools| Value::from(tools.len()))
                    .unwrap_or(Value::Null),
            ),
            ("matched_tool_count".into(), Value::from(matched_count)),
            ("returned_tool_count".into(), Value::from(tools.len())),
            ("truncated".into(), Value::from(tools.len() < matched_count)),
            ("tools".into(), Value::Array(tools)),
        ]));
        refresh::render_diagnostics(&mut group, record);
        if let Some(error) = record.status.error() {
            group["error"] = Value::String(bounded_server_text(error).into());
        }
        group
    };

    let mut returned = candidates
        .iter()
        .take(SEARCH_RESULT_LIMIT)
        .collect::<Vec<_>>();
    let total_strong_servers = strong_servers.len();
    let mut returned_strong_servers = total_strong_servers;
    // Build each projection once: retries of the byte-budget grouping must not
    // duplicate large prose artifacts.
    let entries = returned
        .iter()
        .map(|(server, spec, _)| {
            schema::search_entry(scope, server, &records[*server].fingerprint, spec)
        })
        .collect::<Result<Vec<_>, _>>()?;
    loop {
        // Group the currently returned tools by server, ordered by each
        // server's best globally ranked returned candidate.
        let mut server_order = Vec::<&str>::new();
        let mut returned_by_server = BTreeMap::<&str, Vec<Value>>::new();
        for ((server, _, _), entry) in returned.iter().zip(&entries) {
            let tools = match returned_by_server.entry(*server) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    server_order.push(*server);
                    entry.insert(Vec::new())
                }
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            };
            tools.push(entry.clone());
        }
        let groups = server_order
            .iter()
            .map(|name| {
                let tools = returned_by_server.remove(name).unwrap_or_default();
                group_for(name, tools)
            })
            .chain(
                strong_servers[..returned_strong_servers]
                    .iter()
                    .map(|(name, _)| group_for(name, Vec::new())),
            )
            .collect::<Vec<_>>();
        let response = Value::Object(Map::from_iter([
            ("servers".into(), Value::Array(groups)),
            ("total_matched".into(), Value::from(candidates.len())),
            ("total_returned".into(), Value::from(returned.len())),
            (
                "truncated".into(),
                Value::from(
                    returned.len() < candidates.len()
                        || returned_strong_servers < total_strong_servers,
                ),
            ),
        ]));
        if crate::compose_output::value_json_bytes_within(&response, SEARCH_RESULT_BYTE_CAP)
            .is_some()
        {
            return Ok(response);
        }
        if returned_strong_servers > 0 {
            returned_strong_servers -= 1;
        } else if returned.pop().is_none() {
            return Err(ToolError::ExecutionFailed(
                "empty MCP search response exceeds byte cap".into(),
            ));
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod test_support {
    use super::*;

    impl McpRuntime {
        pub(crate) fn event_route_counter(&self) -> &AtomicU64 {
            &self.inner.next_event_route
        }

        pub(crate) fn event_route_registry(&self) -> &EventRoutes {
            &self.inner.event_routes
        }

        pub(crate) fn publish(&self, session_id: &str, event: McpEvent) {
            self.publish_to(session_id, self.event_generation(session_id), event);
        }

        pub(crate) async fn config_source_states(&self) -> Vec<(PathBuf, bool, bool)> {
            self.inner
                .reload
                .lock()
                .await
                .sources
                .iter()
                .map(|state| {
                    (
                        state.source.path.clone(),
                        state.source.required,
                        state.raw.is_some(),
                    )
                })
                .collect()
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use std::{
        collections::BTreeMap,
        path::Path,
        sync::{Arc, atomic::Ordering},
        time::Duration,
    };

    use agentkit_core::MetadataMap;
    use agentkit_mcp::{
        AuthOperation, AuthRequest, AuthResolution, McpAuthResponder, McpTransportBinding,
    };
    use agentkit_plugins::{PluginMcpServer, PluginMcpTransport};
    use agentkit_tools_core::{ToolName, ToolSource, ToolSpec};
    use rmcp::transport::auth::{
        AuthorizationManager, AuthorizationMetadata, CredentialStore, InMemoryCredentialStore,
        OAuthTokenResponse, StoredCredentials,
    };
    use serde_json::{Value, json};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        sync::{Mutex, RwLock, oneshot},
    };

    use super::{
        AuthRecorder, Config, ConfigSource, CredentialStorage, McpTool, OAuthSession,
        OAuthSessionError, OpportunisticRefresh, PreparedQuery, PreparedSpec, ReplayCleanup,
        ServerRecord, ServerStatus, agentkit_auth_not_applied, agentkit_replay_rejected,
        can_opportunistically_refresh, challenge_requires_interactive_authorization, matched_score,
        prepare_config, prepare_plugins, regular_term_score, serializes_tool_calls,
        validate_server_names,
    };
    use crate::plugins::{PluginRuntime, ResolvedPluginMcp, ResolvedPlugins};

    #[cfg(unix)]
    mod config_capacity {
        use crate as kit;
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/support/capacity.rs"
        ));
    }

    #[cfg(unix)]
    #[test]
    fn config_symlink_reads_memory_only_target() {
        use config_capacity::{Capacity, CapacityDisk};
        use std::sync::atomic::AtomicBool;
        let directory = tempfile::tempdir().unwrap();
        let capacity = Arc::new(Capacity {
            exhausted: AtomicBool::new(true),
            exhaust_on_write: AtomicBool::new(false),
            repaired: directory.path().join("repaired"),
        });
        let filesystem = crate::resilient_fs::Fs::new(Arc::new(CapacityDisk(capacity)));
        let project = directory.path().join("project");
        let elsewhere = directory.path().join("elsewhere");
        std::fs::create_dir(&project).unwrap();
        std::fs::create_dir_all(elsewhere.join("nested")).unwrap();
        let target = directory.path().join("config.json");
        let link = directory.path().join(".mcp.json");
        std::os::unix::fs::symlink("config.json", &link).unwrap();
        filesystem.write(&target, b"pending").unwrap();
        let parent_link = project.join(".mcp.json");
        std::os::unix::fs::symlink("../config.json", &parent_link).unwrap();
        assert_eq!(
            crate::config_files::read_in(&filesystem, &parent_link).unwrap(),
            b"pending"
        );

        // `..` must follow directory symlinks before selecting the parent.
        std::os::unix::fs::symlink(elsewhere.join("nested"), project.join("directory-link"))
            .unwrap();
        let indirect = project.join("indirect.json");
        std::os::unix::fs::symlink("directory-link/../config.json", &indirect).unwrap();
        filesystem
            .write(elsewhere.join("config.json"), b"resolved parent")
            .unwrap();
        filesystem
            .write(project.join("config.json"), b"wrong lexical parent")
            .unwrap();
        assert_eq!(
            crate::config_files::read_in(&filesystem, &indirect).unwrap(),
            b"resolved parent"
        );

        // Traversal also works through an accepted, memory-only directory.
        filesystem
            .create_dir(directory.path().join("virtual"))
            .unwrap();
        let virtual_link = project.join("virtual.json");
        std::os::unix::fs::symlink("../virtual/../config.json", &virtual_link).unwrap();
        assert_eq!(
            crate::config_files::read_in(&filesystem, &virtual_link).unwrap(),
            b"pending"
        );
        assert_eq!(
            crate::config_files::read_in(&filesystem, &project.join("missing/../config.json"))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound
        );
        assert_eq!(
            crate::config_files::read_in(&filesystem, &project.join("config.json/../config.json"))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotADirectory
        );
        assert!(!target.exists());
        assert_eq!(
            crate::config_files::read_in(&filesystem, &link).unwrap(),
            b"pending"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn config_sources_follow_symlinks_and_reload_targets() {
        use std::os::unix::fs::symlink;
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("config.json");
        let link = directory.path().join(".mcp.json");
        let chained = directory.path().join("explicit.json");
        std::fs::write(&target, b"first").unwrap();
        symlink("config.json", &link).unwrap();
        symlink(&link, &chained).unwrap();
        for source in [
            ConfigSource::required(chained),
            ConfigSource::optional_project(link.clone(), directory.path().to_path_buf()),
        ] {
            assert_eq!(
                super::read_source(&source).await.unwrap(),
                Some(b"first".to_vec())
            );
            crate::resilient_fs::write(&target, b"second").unwrap();
            assert_eq!(
                super::read_source(&source).await.unwrap(),
                Some(b"second".to_vec())
            );
            std::fs::write(&target, b"first").unwrap();
        }
        // Security-sensitive managed reads still reject final symlinks.
        assert_eq!(
            crate::resilient_fs::read(&link).unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
        std::fs::remove_file(&target).unwrap();
        assert!(
            super::read_source(&ConfigSource::optional_project(
                link.clone(),
                directory.path().to_path_buf()
            ))
            .await
            .unwrap()
            .is_none()
        );
        assert!(
            super::read_source(&ConfigSource::required(link))
                .await
                .is_err()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn config_source_rejects_symlink_cycles() {
        let directory = tempfile::tempdir().unwrap();
        let link = directory.path().join("loop.json");
        std::os::unix::fs::symlink("loop.json", &link).unwrap();
        let error = super::read_source(&ConfigSource::required(link))
            .await
            .unwrap_err();
        assert!(error.contains("too many symbolic links"), "{error}");
    }

    fn spec(name: &str, description: &str) -> ToolSpec {
        ToolSpec::new(ToolName::new(name), description, json!({"type": "object"}))
    }

    fn matched(query: &str, specs: Vec<ToolSpec>) -> Vec<(String, u32)> {
        let query = PreparedQuery::new(query).unwrap();
        let prepared = specs.iter().map(PreparedSpec::new).collect::<Vec<_>>();
        let fuzzy = query
            .tokens
            .iter()
            .map(|(term, char_len)| {
                !prepared
                    .iter()
                    .any(|spec| regular_term_score(term, *char_len, &spec.doc) > 0)
            })
            .collect::<Vec<_>>();
        prepared
            .iter()
            .filter_map(|spec| {
                matched_score(&query, spec, &fuzzy).map(|score| (spec.spec.name.0.clone(), score))
            })
            .collect()
    }

    fn connected_oauth_record() -> ServerRecord {
        ServerRecord {
            description: "Remote".into(),
            url: Some("https://example.com/mcp".into()),
            oauth: None,
            static_authorization: false,
            fingerprint: vec![1],
            plugin_owned: false,
            catalog_stale: false,
            catalog_error: None,
            subscription: None,
            discovery_challenges: None,
            attempted_login: None,
            stdio_attempt: None,
            status: ServerStatus::Connected,
        }
    }

    fn tool_auth_request() -> AuthRequest {
        AuthRequest {
            id: "mcp:remote:tools/call".into(),
            provider: "mcp.remote".into(),
            operation: AuthOperation::McpToolCall {
                server_id: "remote".into(),
                tool_name: "write".into(),
                input: json!({"value": 1}),
                metadata: MetadataMap::new(),
            },
            challenge: MetadataMap::from_iter([(
                "flow_kind".into(),
                Value::String("http_bearer".into()),
            )]),
        }
    }

    pub(super) async fn refreshable_oauth_session() -> (
        Arc<OAuthSession>,
        tokio::task::JoinHandle<()>,
        oneshot::Receiver<()>,
    ) {
        oauth_session_with_response_gate(None).await
    }

    async fn oauth_session_with_response_gate(
        resume: Option<oneshot::Receiver<()>>,
    ) -> (
        Arc<OAuthSession>,
        tokio::task::JoinHandle<()>,
        oneshot::Receiver<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (request_seen_tx, request_seen_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            let _ = request_seen_tx.send(());
            if let Some(resume) = resume {
                resume.await.unwrap();
            } else {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            let body = r#"{"access_token":"new-access","token_type":"Bearer","refresh_token":"new-refresh","expires_in":3600}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });
        let store = InMemoryCredentialStore::new();
        let token: OAuthTokenResponse = serde_json::from_value(json!({
            "access_token": "old-access",
            "token_type": "Bearer",
            "refresh_token": "old-refresh",
            "expires_in": 3600
        }))
        .unwrap();
        store
            .save(StoredCredentials::new(
                "client".into(),
                Some(token),
                Vec::new(),
                None,
            ))
            .await
            .unwrap();
        let mut manager = AuthorizationManager::new(&format!("http://{address}/mcp"))
            .await
            .unwrap();
        let metadata: AuthorizationMetadata = serde_json::from_value(json!({
            "authorization_endpoint": format!("http://{address}/authorize"),
            "token_endpoint": format!("http://{address}/token")
        }))
        .unwrap();
        manager.set_metadata(metadata);
        manager.set_credential_store(store);
        (
            Arc::new(OAuthSession::new(manager, "old-access".into())),
            server,
            request_seen_rx,
        )
    }

    async fn pending_authorization() -> super::auth::PendingAuthorization {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server_base = base.clone();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                let read = stream.read(&mut request).await.unwrap();
                let request = std::str::from_utf8(&request[..read]).unwrap();
                let path = request.split_whitespace().nth(1).unwrap();
                let body = if path == "/resource-metadata" {
                    json!({
                        "resource": format!("{server_base}/mcp"),
                        "authorization_servers": [server_base]
                    })
                } else {
                    json!({
                        "issuer": server_base,
                        "authorization_endpoint": format!("{server_base}/authorize"),
                        "token_endpoint": format!("{server_base}/token"),
                        "response_types_supported": ["code"],
                        "code_challenge_methods_supported": ["S256"]
                    })
                }
                .to_string();
                stream.write_all(format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                ).as_bytes()).await.unwrap();
            }
        });
        let config = serde_json::from_value(json!({
            "type": "oauth", "clientId": "kit-client"
        }))
        .unwrap();
        let challenge = format!(r#"Bearer resource_metadata="{base}/resource-metadata""#);
        let authority =
            super::auth::authority(&format!("{base}/mcp"), &config, &CredentialStorage::Memory)
                .unwrap();
        let super::credentials::Claim::Owned(lease) = authority
            .claim(super::credentials::Intent::Replace)
            .await
            .unwrap()
        else {
            panic!("expected fresh claim")
        };
        let pending = super::auth::begin(
            &format!("{base}/mcp"),
            &config,
            lease,
            None,
            Some(&challenge),
        )
        .await
        .unwrap();
        server.await.unwrap();
        pending
    }

    #[tokio::test]
    async fn cancelled_authorization_registration_leaves_no_pending_status_or_listener() {
        for block_pending in [true, false] {
            let runtime = super::empty();
            let mut record = connected_oauth_record();
            record.status = ServerStatus::AuthenticationRequired;
            let fingerprint = record.fingerprint.clone();
            runtime
                .inner
                .servers
                .write()
                .await
                .insert("remote".into(), record);
            let pending = pending_authorization().await;
            let url = url::Url::parse(&pending.url).unwrap();
            let callback = url
                .query_pairs()
                .find(|(key, _)| key == "redirect_uri")
                .unwrap()
                .1;
            let callback = url::Url::parse(&callback).unwrap();
            let pending_guard = if block_pending {
                Some(runtime.inner.pending.lock().await)
            } else {
                None
            };
            let servers_guard = if block_pending {
                None
            } else {
                Some(runtime.inner.servers.write().await)
            };
            let mut registration = Box::pin(runtime.start_authorization(
                "remote".into(),
                fingerprint.clone(),
                tool_auth_request(),
                pending,
                "session".into(),
            ));
            // Poll at the real registry boundary, then cancel the caller while
            // the selected lock is unavailable. No sleeps or production hooks.
            assert!(futures_util::poll!(registration.as_mut()).is_pending());
            drop(registration);
            drop(servers_guard);
            drop(pending_guard);
            let records = runtime.inner.servers.read().await;
            assert!(matches!(
                records["remote"].status,
                ServerStatus::AuthenticationRequired
            ));
            assert_eq!(records["remote"].fingerprint, fingerprint);
            drop(records);
            assert!(runtime.inner.pending.lock().await.is_empty());
            assert!(
                tokio::net::TcpStream::connect((
                    callback.host_str().unwrap(),
                    callback.port().unwrap()
                ))
                .await
                .is_err()
            );
        }
    }

    #[tokio::test]
    async fn authorization_registration_rejects_stale_generation_before_publication() {
        let runtime = super::empty();
        let mut record = connected_oauth_record();
        let stale = record.fingerprint.clone();
        record.fingerprint.push(1);
        let current = record.fingerprint.clone();
        runtime
            .inner
            .servers
            .write()
            .await
            .insert("remote".into(), record);
        let result = runtime
            .start_authorization(
                "remote".into(),
                stale,
                tool_auth_request(),
                pending_authorization().await,
                "session".into(),
            )
            .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("configuration changed")
        );
        assert!(runtime.inner.pending.lock().await.is_empty());
        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::Connected
        ));

        let result = runtime
            .start_authorization(
                "remote".into(),
                current.clone(),
                tool_auth_request(),
                pending_authorization().await,
                "session".into(),
            )
            .await
            .unwrap();
        assert_eq!(result["status"], "pending");
        let registrations = runtime.inner.pending.lock().await;
        assert_eq!(registrations["remote"].fingerprint, current);
        assert_eq!(registrations["remote"].url, result["url"].as_str().unwrap());
        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::Pending(_)
        ));
        registrations["remote"].abort.abort();
    }

    #[test]
    fn mcp_tool_timeout_schema_is_optional_and_has_no_schema_default() {
        let tool = McpTool::new(super::empty());
        let timeout = &tool.spec.input_schema["properties"]["timeout_seconds"];

        assert_eq!(timeout["minimum"], 1);
        assert_eq!(timeout["maximum"], 3_600);
        assert!(timeout.get("default").is_none());
        assert_eq!(
            timeout["description"],
            "Overrides the default deadline (20 minutes for ChatGPT Sound, 60 seconds otherwise)."
        );
        assert_eq!(tool.spec.input_schema["required"], json!(["name", "args"]));
    }

    #[test]
    fn mcp_tool_timeout_defaults_to_sixty_seconds_and_validates_overrides() {
        let input = json!({"name": "remote", "args": {}});
        assert_eq!(
            McpTool::timeout(input.as_object().unwrap()).unwrap(),
            Duration::from_secs(60)
        );

        let input = json!({"name": "remote", "args": {}, "timeout_seconds": 300});
        assert_eq!(
            McpTool::timeout(input.as_object().unwrap()).unwrap(),
            Duration::from_secs(300)
        );

        for timeout in [json!(0), json!(3_601), json!(1.5), json!("60")] {
            let input = json!({"timeout_seconds": timeout});
            assert!(McpTool::timeout(input.as_object().unwrap()).is_err());
        }
    }

    #[test]
    fn insufficient_scope_without_required_scope_requires_interactive_authorization() {
        let mut challenge = MetadataMap::new();
        assert!(!challenge_requires_interactive_authorization(&challenge));

        challenge.insert("insufficient_scope".into(), Value::Bool(true));
        assert!(challenge_requires_interactive_authorization(&challenge));
    }

    #[test]
    fn opportunistic_refresh_requires_a_plain_connected_oauth_challenge() {
        let record = connected_oauth_record();
        let mut request = tool_auth_request();
        assert!(can_opportunistically_refresh(&request, &record));
        request.operation = AuthOperation::McpResourceRead {
            server_id: "remote".into(),
            resource_id: "test://messages".into(),
            metadata: MetadataMap::new(),
        };
        assert!(can_opportunistically_refresh(&request, &record));

        request
            .challenge
            .insert("insufficient_scope".into(), Value::Bool(true));
        assert!(!can_opportunistically_refresh(&request, &record));

        let mut static_record = record;
        static_record.static_authorization = true;
        assert!(!can_opportunistically_refresh(
            &tool_auth_request(),
            &static_record
        ));
    }

    #[test]
    fn only_remote_non_static_servers_serialize_tool_calls() {
        let mut record = connected_oauth_record();
        assert!(serializes_tool_calls(&record));
        record.static_authorization = true;
        assert!(!serializes_tool_calls(&record));
        record.static_authorization = false;
        record.url = None;
        assert!(!serializes_tool_calls(&record));
    }

    #[test]
    fn pinned_agentkit_auth_errors_are_classified() {
        assert!(agentkit_replay_rejected(
            "MCP auth challenge unresolved after retry: request"
        ));
        assert!(agentkit_auth_not_applied("auth responder failed: nope"));
        assert!(agentkit_auth_not_applied(
            "applying auth resolution failed: nope"
        ));
        assert!(!agentkit_auth_not_applied("tool application error"));
    }

    #[tokio::test]
    async fn concurrent_tool_challenges_trigger_one_refresh_and_one_replay() {
        let challenges = Arc::new(Mutex::new(BTreeMap::new()));
        let servers = Arc::new(RwLock::new(BTreeMap::from_iter([(
            "remote".into(),
            connected_oauth_record(),
        )])));
        let (session, refresh_server, _request_seen) = refreshable_oauth_session().await;
        let oauth_sessions = Arc::new(Mutex::new(BTreeMap::from_iter([(
            "remote".into(),
            Arc::clone(&session),
        )])));
        let recorder = AuthRecorder {
            healthy: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            challenges: Arc::clone(&challenges),
            servers: Arc::clone(&servers),
            oauth_sessions,
            active_replays: Arc::new(Mutex::new(BTreeMap::new())),
            credential_storage: CredentialStorage::Memory,
        };

        let (first, second) = tokio::join!(
            recorder.resolve(tool_auth_request()),
            recorder.resolve(tool_auth_request())
        );
        refresh_server.await.unwrap();
        let mut provided = 0;
        let mut coalesced = 0;
        for result in [first, second] {
            match result {
                Ok(AuthResolution::Provided { credentials, .. }) => {
                    assert_eq!(credentials["access_token"], "new-access");
                    provided += 1;
                }
                Err(error) if error.to_string().contains("refreshed by another request") => {
                    coalesced += 1;
                }
                other => panic!("unexpected opportunistic refresh result: {other:?}"),
            }
        }
        assert_eq!((provided, coalesced), (1, 1));
        let delayed = recorder.resolve(tool_auth_request()).await.unwrap_err();
        assert!(delayed.to_string().contains("refreshed by another request"));
        assert!(matches!(
            servers.read().await["remote"].status,
            ServerStatus::Connected
        ));
        assert!(challenges.lock().await.contains_key("remote"));
        assert!(
            session
                .finish_replay(session.current_generation(), true)
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn event_renewal_and_tool_replay_share_one_session_without_the_server_gate() {
        let runtime = super::empty();
        let (resume, paused) = oneshot::channel();
        let (session, issuer, seen) = oauth_session_with_response_gate(Some(paused)).await;
        assert!(
            session
                .manager
                .lock()
                .await
                .initialize_from_store()
                .await
                .unwrap()
        );
        runtime
            .inner
            .oauth_sessions
            .lock()
            .await
            .insert("remote".into(), session.clone());
        let gate = runtime.operation_gate("remote").await;
        let writer = gate.write().await;
        // Server removal need not wait for an exchange, even when it reaches
        // the token endpoint. No SDK transport publication takes place here.
        let renewal = runtime.renew_event_auth("remote", &session, "old-access");
        tokio::pin!(renewal);
        tokio::select! {
            result=&mut renewal=>panic!("unexpected early renewal: {result:?}"),
            result=seen=>result.unwrap(),
        }
        // The issuer is paused and the OAuth manager is still occupied.
        assert!(matches!(
            runtime
                .renew_event_auth("remote", &session, "old-access")
                .await,
            Err(super::event_wire::Failure::Retry)
        ));
        let replay = session.opportunistic_refresh(&CredentialStorage::Memory);
        tokio::pin!(replay);
        // Reserve the replay before the issuer releases the rotated token.
        tokio::select! {
            biased;
            _=&mut replay=>panic!("unexpected early replay"),
            ()=std::future::ready(())=>{},
        }
        assert!(session.lock_tokens().unwrap().pending.is_some());
        resume.send(()).unwrap();
        renewal.await.unwrap();
        drop(writer);
        issuer.await.unwrap();
        {
            let tokens = session.lock_tokens().unwrap();
            assert_eq!(tokens.applied, "old-access");
            assert_eq!(tokens.event_bearer(), "new-access");
        }
        let OpportunisticRefresh::Apply { token, generation } = replay.await.unwrap() else {
            panic!("expected tool replay")
        };
        assert_eq!(token, "new-access");
        assert!(matches!(
            runtime
                .renew_event_auth("remote", &session, "old-access")
                .await,
            Err(super::event_wire::Failure::Retry)
        ));
        session.finish_replay(generation, true).unwrap();
        assert_eq!(session.lock_tokens().unwrap().event_bearer(), "new-access");
    }

    fn resource_denial() -> AuthRequest {
        let mut request = tool_auth_request();
        request.operation = AuthOperation::McpResourceRead {
            server_id: "remote".into(),
            resource_id: "test://messages".into(),
            metadata: MetadataMap::new(),
        };
        request
            .challenge
            .insert("required_scope".into(), json!("messages.read"));
        request
    }

    #[tokio::test]
    async fn resource_denial_preserves_scope_and_tool_refresh() {
        let (session, issuer, _seen) = refreshable_oauth_session().await;
        let runtime = oauth_runtime(&session).await;
        let recorder = recorder_for(&runtime);
        assert!(recorder.resolve(resource_denial()).await.is_err());
        assert_eq!(
            runtime.inner.challenges.lock().await["remote"].challenge["required_scope"],
            "messages.read"
        );
        let replay = ReplayCleanup::new(
            Some(session.clone()),
            runtime.clone(),
            Some(("remote".into(), vec![1])),
        )
        .unwrap();
        assert!(matches!(
            recorder.resolve(tool_auth_request()).await.unwrap(),
            AuthResolution::Provided { .. }
        ));
        issuer.await.unwrap();
        // A transient installation failure must leave the old transport usable
        // and the already refreshed bearer available for the next attempt.
        replay.finish(super::ReplayOutcome::Usable).await.unwrap();
        assert_eq!(session.lock_tokens().unwrap().applied, "old-access");
        let retry = ReplayCleanup::new(
            Some(session.clone()),
            runtime.clone(),
            Some(("remote".into(), vec![1])),
        )
        .unwrap();
        assert!(matches!(
            recorder.resolve(tool_auth_request()).await.unwrap(),
            AuthResolution::Provided { .. }
        ));
        retry
            .installed()
            .finish(super::ReplayOutcome::Usable)
            .await
            .unwrap();

        assert_eq!(session.lock_tokens().unwrap().applied, "new-access");
        // Explicit auth must still request the scope missing from the resource read.
        let challenges = runtime.inner.challenges.lock().await;
        let challenge = &challenges["remote"].challenge;
        assert!(challenge_requires_interactive_authorization(challenge));
        assert_eq!(challenge["required_scope"], "messages.read");
    }

    #[tokio::test]
    async fn replay_scope_denial_retains_latest_challenge_and_connected_grant() {
        let (session, issuer, _seen) = refreshable_oauth_session().await;
        let runtime = oauth_runtime(&session).await;
        let recorder = recorder_for(&runtime);
        let replay = ReplayCleanup::new(
            Some(session.clone()),
            runtime.clone(),
            Some(("remote".into(), vec![1])),
        )
        .unwrap();
        let mut first = resource_denial();
        first.challenge.remove("required_scope");
        recorder.resolve(first).await.unwrap();
        issuer.await.unwrap();
        replay
            .installed()
            .finish(super::ReplayOutcome::Rejected(Some(Box::new(
                resource_denial(),
            ))))
            .await
            .unwrap();
        assert_eq!(
            runtime.inner.challenges.lock().await["remote"].challenge["required_scope"],
            "messages.read"
        );
        assert!(can_opportunistically_refresh(
            &tool_auth_request(),
            &runtime.inner.servers.read().await["remote"]
        ));
        assert_eq!(session.lock_tokens().unwrap().applied, "new-access");
    }

    #[tokio::test]
    async fn cancelled_replay_reuses_the_refreshed_token() {
        let runtime = super::empty();
        runtime
            .inner
            .servers
            .write()
            .await
            .insert("remote".into(), connected_oauth_record());
        runtime
            .inner
            .challenges
            .lock()
            .await
            .insert("remote".into(), tool_auth_request());
        let (session, refresh_server, _request_seen) = refreshable_oauth_session().await;
        runtime
            .inner
            .oauth_sessions
            .lock()
            .await
            .insert("remote".into(), Arc::clone(&session));
        let refresh = session
            .opportunistic_refresh(&CredentialStorage::Memory)
            .await
            .unwrap();
        refresh_server.await.unwrap();
        let OpportunisticRefresh::Apply { token, generation } = refresh else {
            panic!("opportunistic refresh was unexpectedly coalesced");
        };
        assert_eq!(token, "new-access");
        runtime
            .inner
            .active_replays
            .lock()
            .await
            .insert("remote".into(), generation);

        drop(
            ReplayCleanup::new(
                Some(Arc::clone(&session)),
                runtime.clone(),
                Some(("remote".into(), vec![1])),
            )
            .unwrap(),
        );
        tokio::task::yield_now().await;

        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::Connected
        ));
        assert!(!runtime.inner.challenges.lock().await.contains_key("remote"));
        assert_eq!(
            session.refresh(&CredentialStorage::Memory).await.unwrap(),
            "new-access"
        );
    }

    fn poison_oauth_tokens(session: &OAuthSession) {
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _tokens = session.tokens.lock().unwrap();
            panic!("interrupted token transition");
        }));
        assert!(unwind.is_err());
        assert!(session.tokens.is_poisoned());
    }

    async fn oauth_runtime(session: &Arc<OAuthSession>) -> super::McpRuntime {
        let runtime = super::empty();
        runtime
            .inner
            .servers
            .write()
            .await
            .insert("remote".into(), connected_oauth_record());
        runtime
            .inner
            .oauth_sessions
            .lock()
            .await
            .insert("remote".into(), Arc::clone(session));
        runtime
    }

    async fn expired_machine_session() -> Arc<OAuthSession> {
        let store = InMemoryCredentialStore::new();
        let token: OAuthTokenResponse = serde_json::from_value(json!({
            "access_token": "old-machine-access",
            "token_type": "Bearer",
            "expires_in": 3600
        }))
        .unwrap();
        store
            .save(StoredCredentials::new(
                "machine-client".into(),
                Some(token),
                Vec::new(),
                None,
            ))
            .await
            .unwrap();
        let mut manager = AuthorizationManager::new("https://example.com/mcp")
            .await
            .unwrap();
        manager.set_metadata(
            serde_json::from_value(json!({
                "issuer": "https://issuer.example",
                "authorization_endpoint": "https://issuer.example/authorize",
                "token_endpoint": "https://issuer.example/token"
            }))
            .unwrap(),
        );
        manager
            .configure_client_credentials(
                &rmcp::transport::auth::ClientCredentialsConfig::ClientSecret {
                    client_id: "machine-client".into(),
                    client_secret: "previous-secret".into(),
                    scopes: Vec::new(),
                    resource: Some("https://example.com/mcp".into()),
                },
            )
            .unwrap();
        manager.set_credential_store(store);
        let mut session = OAuthSession::new(manager, "old-machine-access".into());
        session.machine = Some((
            "https://example.com/mcp".into(),
            super::machine::Config {
                // Reject before discovery or reading any credential file.
                client_id: String::new(),
                scopes: Vec::new(),
                resource: "https://example.com/mcp".into(),
                expected_issuer: "https://issuer.example".into(),
                method: super::machine::Method::ClientSecret {
                    client_secret_file: std::env::temp_dir().join("unused-machine-secret"),
                },
            },
        ));
        session.machine_expires.store(1, Ordering::Release);
        Arc::new(session)
    }

    #[tokio::test]
    async fn machine_acquisition_failure_preserves_previous_session_and_publication() {
        let session = expired_machine_session().await;
        let runtime = oauth_runtime(&session).await;
        let before = serde_json::to_value(
            session
                .manager
                .lock()
                .await
                .get_credentials()
                .await
                .unwrap(),
        )
        .unwrap();

        // Repeat admission to prove the first failure released both ownership
        // gates without publishing a new deadline or isolating a valid backend.
        for _ in 0..2 {
            let error = runtime
                .acquire_invocation("mcp_remote_write")
                .await
                .err()
                .unwrap();
            assert!(error.to_string().contains("machine MCP auth requires"));
            assert!(runtime.ensure_healthy().is_ok());
            assert!(session.check_usable().is_ok());
            assert_eq!(session.lock_tokens().unwrap().applied, "old-machine-access");
            assert!(session.lock_tokens().unwrap().pending.is_none());
            assert_eq!(session.machine_expires.load(Ordering::Acquire), 1);
            assert_eq!(
                serde_json::to_value(
                    session
                        .manager
                        .lock()
                        .await
                        .get_credentials()
                        .await
                        .unwrap()
                )
                .unwrap(),
                before
            );
        }
    }

    #[tokio::test]
    async fn cancelled_machine_acquisition_fences_owned_backend_publication() {
        let session = expired_machine_session().await;
        let runtime = oauth_runtime(&session).await;
        let manager = session.manager.lock().await;
        let before = serde_json::to_value(manager.get_credentials().await.unwrap()).unwrap();
        let mut invocation = Box::pin(runtime.acquire_invocation("mcp_remote_write"));
        // Admission owns publication, then suspends at the real session-manager
        // lock. Cancellation must fence even before acquisition can mutate it.
        assert!(futures_util::poll!(invocation.as_mut()).is_pending());
        assert!(runtime.inner.manager.try_lock().is_err());
        drop(invocation);
        assert_eq!(
            serde_json::to_value(manager.get_credentials().await.unwrap()).unwrap(),
            before
        );
        drop(manager);
        assert_eq!(session.lock_tokens().unwrap().applied, "old-machine-access");
        assert_eq!(session.machine_expires.load(Ordering::Acquire), 1);
        assert!(runtime.ensure_healthy().is_err());
        assert!(runtime.inner.manager.try_lock().is_ok());
        let error = runtime
            .acquire_invocation("mcp_remote_write")
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("interrupted"));
    }

    #[tokio::test]
    async fn cancelled_machine_admission_before_publication_preserves_backend_health() {
        let session = expired_machine_session().await;
        let runtime = oauth_runtime(&session).await;
        let backend = runtime.inner.manager.lock().await;
        let mut invocation = Box::pin(runtime.acquire_invocation("mcp_remote_write"));
        // No publication owner exists yet: cancelling a waiter must not fence
        // the backend or strand its per-server operation gate.
        assert!(futures_util::poll!(invocation.as_mut()).is_pending());
        drop(invocation);
        drop(backend);
        assert!(runtime.ensure_healthy().is_ok());
        assert_eq!(session.lock_tokens().unwrap().applied, "old-machine-access");
        assert_eq!(session.machine_expires.load(Ordering::Acquire), 1);
        let error = runtime
            .acquire_invocation("mcp_remote_write")
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("machine MCP auth requires"));
        assert!(runtime.ensure_healthy().is_ok());
    }

    fn recorder_for(runtime: &super::McpRuntime) -> AuthRecorder {
        AuthRecorder {
            healthy: Arc::clone(&runtime.inner.healthy),
            challenges: Arc::clone(&runtime.inner.challenges),
            servers: Arc::clone(&runtime.inner.servers),
            oauth_sessions: Arc::clone(&runtime.inner.oauth_sessions),
            active_replays: Arc::clone(&runtime.inner.active_replays),
            credential_storage: CredentialStorage::Memory,
        }
    }

    struct PanickingCredentialStore {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        inner: InMemoryCredentialStore,
    }

    #[async_trait::async_trait]
    impl CredentialStore for PanickingCredentialStore {
        async fn load(
            &self,
        ) -> Result<Option<StoredCredentials>, rmcp::transport::auth::AuthError> {
            self.entered.notify_one();
            self.release.notified().await;
            panic!("credential backend interrupted its load");
        }
        async fn save(
            &self,
            credentials: StoredCredentials,
        ) -> Result<(), rmcp::transport::auth::AuthError> {
            self.inner.save(credentials).await
        }
        async fn clear(&self) -> Result<(), rmcp::transport::auth::AuthError> {
            self.inner.clear().await
        }
    }

    struct SuspendedFailingCredentialStore {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }
    #[async_trait::async_trait]
    impl CredentialStore for SuspendedFailingCredentialStore {
        async fn load(
            &self,
        ) -> Result<Option<StoredCredentials>, rmcp::transport::auth::AuthError> {
            self.entered.notify_one();
            self.release.notified().await;
            Err(rmcp::transport::auth::AuthError::CredentialStoreError(
                "credential backend unavailable".into(),
            ))
        }
        async fn save(&self, _: StoredCredentials) -> Result<(), rmcp::transport::auth::AuthError> {
            Err(rmcp::transport::auth::AuthError::CredentialStoreError(
                "credential backend unavailable".into(),
            ))
        }
        async fn clear(&self) -> Result<(), rmcp::transport::auth::AuthError> {
            Err(rmcp::transport::auth::AuthError::CredentialStoreError(
                "credential backend unavailable".into(),
            ))
        }
    }

    #[tokio::test]
    async fn cancelled_generation_blocks_admission_until_backend_and_cleanup_settle() {
        let (session, unused_backend, _) = refreshable_oauth_session().await;
        let runtime = oauth_runtime(&session).await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        session
            .manager
            .lock()
            .await
            .set_credential_store(SuspendedFailingCredentialStore {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            });
        let replay = ReplayCleanup::new(
            Some(Arc::clone(&session)),
            runtime.clone(),
            Some(("remote".into(), vec![1])),
        )
        .unwrap();
        let resolving = {
            let recorder = recorder_for(&runtime);
            tokio::spawn(async move { recorder.resolve(tool_auth_request()).await })
        };
        entered.notified().await;
        drop(replay);
        tokio::task::yield_now().await;
        assert!(matches!(
            session.check_usable(),
            Err(OAuthSessionError::CleanupPending)
        ));
        assert!(
            recorder_for(&runtime)
                .resolve(tool_auth_request())
                .await
                .unwrap_err()
                .to_string()
                .contains("cleanup is pending")
        );
        release.notify_one();
        assert!(
            resolving
                .await
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("cancelled or superseded")
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            while matches!(
                session.check_usable(),
                Err(OAuthSessionError::CleanupPending)
            ) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(session.check_usable().is_ok());
        assert!(runtime.inner.challenges.lock().await.is_empty());
        assert!(runtime.inner.active_replays.lock().await.is_empty());
        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::Connected
        ));
        unused_backend.abort();
        assert!(unused_backend.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn detached_backend_panic_isolates_after_resolver_cancellation() {
        let (session, backend, _) = refreshable_oauth_session().await;
        let runtime = oauth_runtime(&session).await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        session
            .manager
            .lock()
            .await
            .set_credential_store(PanickingCredentialStore {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                inner: InMemoryCredentialStore::new(),
            });
        let replay = ReplayCleanup::new(
            Some(Arc::clone(&session)),
            runtime.clone(),
            Some(("remote".into(), vec![1])),
        )
        .unwrap();
        let resolving = {
            let recorder = recorder_for(&runtime);
            tokio::spawn(async move { recorder.resolve(tool_auth_request()).await })
        };
        entered.notified().await;
        resolving.abort();
        assert!(resolving.await.unwrap_err().is_cancelled());
        drop(replay);
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !matches!(session.check_usable(), Err(OAuthSessionError::Isolated)) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(
            !session.tokens.is_poisoned(),
            "terminal state must not rely on sync-mutex poisoning"
        );
        assert!(
            recorder_for(&runtime)
                .resolve(tool_auth_request())
                .await
                .unwrap_err()
                .to_string()
                .contains("isolated")
        );
        assert!(runtime.inner.challenges.lock().await.is_empty());
        assert!(runtime.inner.active_replays.lock().await.is_empty());
        backend.abort();
        assert!(backend.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn isolated_resolver_rejects_without_publishing_authentication() {
        let (session, refresh_server, mut request_seen) = refreshable_oauth_session().await;
        let runtime = oauth_runtime(&session).await;
        let recorder = Arc::new(recorder_for(&runtime));
        let manager = session.manager.lock().await;
        let resolving = {
            let recorder = Arc::clone(&recorder);
            tokio::spawn(async move { recorder.resolve(tool_auth_request()).await })
        };
        tokio::time::timeout(Duration::from_secs(1), async {
            while session.current_generation() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        poison_oauth_tokens(&session);
        drop(manager);
        let error = resolving.await.unwrap().unwrap_err();
        assert!(error.to_string().contains("isolated"));
        assert!(matches!(
            request_seen.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        refresh_server.abort();
        assert!(refresh_server.await.unwrap_err().is_cancelled());
        let mut interactive = tool_auth_request();
        interactive
            .challenge
            .insert("insufficient_scope".into(), Value::Bool(true));
        assert!(
            recorder
                .resolve(interactive)
                .await
                .unwrap_err()
                .to_string()
                .contains("isolated")
        );
        assert!(runtime.inner.challenges.lock().await.is_empty());
        assert!(runtime.inner.active_replays.lock().await.is_empty());
        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::Connected
        ));

        // Exercise production dispatch admission with the real execution scope.
        // An isolated owner must fail before reaching the nested executor.
        use agentkit_core::{SessionId, ToolCallId, TurnId};
        use agentkit_tools_core::{
            AllowAllPermissions, ToolExecutionOutcome, ToolExecutionScope, ToolRequest,
        };
        let tool = McpTool::new(runtime.clone());
        let scope = ToolExecutionScope {
            executor: Arc::clone(&tool.executor),
            session_id: SessionId::new("isolation"),
            turn_id: TurnId::new("turn"),
            permissions: Arc::new(AllowAllPermissions),
            resources: Arc::new(()),
            cancellation: None,
        };
        let request = ToolRequest::new(
            ToolCallId::new("call"),
            ToolName::new("tool"),
            json!({}),
            scope.session_id.clone(),
            scope.turn_id.clone(),
        );
        let call = tool
            .dispatch_call(
                request,
                scope,
                "mcp_remote_write".into(),
                ToolName::new("mcp_remote_write"),
                json!({}),
            )
            .await;
        assert!(matches!(tool.finish_dispatch(call).await,
            ToolExecutionOutcome::FailedBeforeInvocation(error) if error.to_string().contains("isolated")));
        assert!(runtime.inner.challenges.lock().await.is_empty());
        assert!(runtime.inner.active_replays.lock().await.is_empty());
    }

    #[tokio::test]
    async fn isolated_replay_completion_and_drop_clean_only_the_owned_generation() {
        for drop_cleanup in [false, true] {
            let (session, refresh_server, _) = refreshable_oauth_session().await;
            let runtime = oauth_runtime(&session).await;
            let replay = ReplayCleanup::new(
                Some(Arc::clone(&session)),
                runtime.clone(),
                Some(("remote".into(), vec![1])),
            )
            .unwrap();
            assert!(matches!(
                recorder_for(&runtime)
                    .resolve(tool_auth_request())
                    .await
                    .unwrap(),
                AuthResolution::Provided { .. }
            ));
            refresh_server.await.unwrap();
            let generation = session.current_generation();
            assert_eq!(
                runtime.inner.active_replays.lock().await.get("remote"),
                Some(&generation)
            );
            poison_oauth_tokens(&session);
            if drop_cleanup {
                // Drop must work without a current Tokio context and must not unwind.
                std::thread::spawn(move || drop(replay)).join().unwrap();
            } else {
                assert!(matches!(
                    replay
                        .installed()
                        .finish(super::ReplayOutcome::Usable)
                        .await,
                    Err(OAuthSessionError::Isolated)
                ));
            }
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if !runtime
                        .inner
                        .active_replays
                        .lock()
                        .await
                        .contains_key("remote")
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(runtime.inner.challenges.lock().await.is_empty());
            assert!(matches!(
                session.finish_replay(session.current_generation(), true),
                Err(OAuthSessionError::Isolated)
            ));
            assert!(
                recorder_for(&runtime)
                    .resolve(tool_auth_request())
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("isolated")
            );
            assert!(runtime.inner.challenges.lock().await.is_empty());
            assert!(Arc::ptr_eq(
                &runtime.inner.oauth_sessions.lock().await["remote"],
                &session
            ));
        }
    }

    #[tokio::test]
    async fn cancelling_isolated_cleanup_keeps_generation_owned_by_drop() {
        let (session, backend, _) = refreshable_oauth_session().await;
        let runtime = oauth_runtime(&session).await;
        let replay = ReplayCleanup::new(
            Some(Arc::clone(&session)),
            runtime.clone(),
            Some(("remote".into(), vec![1])),
        )
        .unwrap();
        recorder_for(&runtime)
            .resolve(tool_auth_request())
            .await
            .unwrap();
        backend.await.unwrap();
        poison_oauth_tokens(&session);
        let challenges = runtime.inner.challenges.lock().await;
        let mut finishing = Box::pin(replay.installed().finish(super::ReplayOutcome::Usable));
        assert!(futures_util::poll!(finishing.as_mut()).is_pending());
        drop(finishing);
        drop(challenges);
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if runtime.inner.active_replays.lock().await.is_empty() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(runtime.inner.challenges.lock().await.is_empty());
        assert!(
            recorder_for(&runtime)
                .resolve(tool_auth_request())
                .await
                .unwrap_err()
                .to_string()
                .contains("isolated")
        );
    }

    #[tokio::test]
    async fn isolated_cleanup_preserves_replacement_session_with_same_generation() {
        let (old, old_backend, _) = refreshable_oauth_session().await;
        let runtime = oauth_runtime(&old).await;
        let replay = ReplayCleanup::new(
            Some(Arc::clone(&old)),
            runtime.clone(),
            Some(("remote".into(), vec![1])),
        )
        .unwrap();
        recorder_for(&runtime)
            .resolve(tool_auth_request())
            .await
            .unwrap();
        old_backend.await.unwrap();
        poison_oauth_tokens(&old);
        let (replacement, replacement_backend, _) = refreshable_oauth_session().await;
        runtime
            .inner
            .oauth_sessions
            .lock()
            .await
            .insert("remote".into(), Arc::clone(&replacement));
        recorder_for(&runtime)
            .resolve(tool_auth_request())
            .await
            .unwrap();
        replacement_backend.await.unwrap();
        assert_eq!(old.current_generation(), replacement.current_generation());
        assert!(matches!(
            replay.finish(super::ReplayOutcome::Usable).await,
            Err(OAuthSessionError::Isolated)
        ));
        assert_eq!(
            runtime.inner.active_replays.lock().await.get("remote"),
            Some(&replacement.current_generation())
        );
        assert!(runtime.inner.challenges.lock().await.contains_key("remote"));
        assert!(replacement.check_usable().is_ok());
    }

    #[tokio::test]
    async fn poisoned_oauth_tokens_reject_refresh_without_contacting_backend() {
        let (session, refresh_server, mut request_seen) = refreshable_oauth_session().await;
        poison_oauth_tokens(&session);
        assert_eq!(
            session
                .refresh(&CredentialStorage::Memory)
                .await
                .unwrap_err()
                .to_string(),
            OAuthSessionError::Isolated.to_string()
        );
        assert!(matches!(
            session
                .opportunistic_refresh(&CredentialStorage::Memory)
                .await,
            Err(OAuthSessionError::Isolated)
        ));
        assert!(matches!(
            request_seen.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        refresh_server.abort();
        assert!(refresh_server.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn poisoned_oauth_waiters_never_contact_backend() {
        for detached in [false, true] {
            let (session, backend, mut request_seen) = refreshable_oauth_session().await;
            let manager = session.manager.lock().await;
            let waiting = {
                let session = Arc::clone(&session);
                tokio::spawn(async move {
                    if detached {
                        session
                            .opportunistic_refresh(&CredentialStorage::Memory)
                            .await
                            .map(|_| ())
                    } else {
                        session
                            .refresh(&CredentialStorage::Memory)
                            .await
                            .map(|_| ())
                    }
                })
            };
            if detached {
                tokio::time::timeout(Duration::from_secs(1), async {
                    while session.current_generation() == 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            } else {
                tokio::task::yield_now().await;
            }
            poison_oauth_tokens(&session);
            drop(manager);
            assert!(matches!(
                waiting.await.unwrap(),
                Err(OAuthSessionError::Isolated)
            ));
            assert!(matches!(
                request_seen.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            backend.abort();
            assert!(backend.await.unwrap_err().is_cancelled());
        }
    }

    #[tokio::test]
    async fn interrupted_backend_is_fenced_before_queued_waiter_acquires_manager() {
        for (detached_predecessor, detached_waiter, cancel_predecessor) in [
            (false, false, true),
            (false, true, false),
            (true, false, false),
        ] {
            let (session, unused_backend, _) = refreshable_oauth_session().await;
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            session
                .manager
                .lock()
                .await
                .set_credential_store(PanickingCredentialStore {
                    entered: Arc::clone(&entered),
                    release: Arc::clone(&release),
                    inner: InMemoryCredentialStore::new(),
                });
            let predecessor = {
                let session = Arc::clone(&session);
                tokio::spawn(async move {
                    if detached_predecessor {
                        session
                            .opportunistic_refresh(&CredentialStorage::Memory)
                            .await
                            .map(|_| ())
                    } else {
                        session
                            .refresh(&CredentialStorage::Memory)
                            .await
                            .map(|_| ())
                    }
                })
            };
            entered.notified().await;
            let waiter = async {
                if detached_waiter {
                    session
                        .opportunistic_refresh(&CredentialStorage::Memory)
                        .await
                        .map(|_| ())
                } else {
                    session
                        .refresh(&CredentialStorage::Memory)
                        .await
                        .map(|_| ())
                }
            };
            tokio::pin!(waiter);
            assert!(futures_util::poll!(waiter.as_mut()).is_pending());
            if cancel_predecessor || detached_predecessor {
                predecessor.abort();
                assert!(predecessor.await.unwrap_err().is_cancelled());
                if detached_predecessor {
                    release.notify_one();
                }
            } else {
                release.notify_one();
                assert!(predecessor.await.unwrap_err().is_panic());
            }
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(1), waiter)
                    .await
                    .unwrap(),
                Err(OAuthSessionError::Isolated)
            ));
            use futures_util::FutureExt;
            assert!(
                entered.notified().now_or_never().is_none(),
                "queued waiter reentered interrupted credential backend"
            );
            unused_backend.abort();
            assert!(unused_backend.await.unwrap_err().is_cancelled());
        }
    }

    #[tokio::test]
    async fn resolver_lock_wait_cannot_partially_publish_a_challenge() {
        for cancel in [false, true] {
            let (session, backend, _) = refreshable_oauth_session().await;
            let runtime = oauth_runtime(&session).await;
            let active = runtime.inner.active_replays.lock().await;
            let resolving = {
                let recorder = recorder_for(&runtime);
                tokio::spawn(async move { recorder.resolve(tool_auth_request()).await })
            };
            backend.await.unwrap();
            tokio::time::timeout(Duration::from_secs(1), async {
                while runtime.inner.challenges.try_lock().is_ok() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            if cancel {
                resolving.abort();
                assert!(resolving.await.unwrap_err().is_cancelled());
                drop(active);
            } else {
                session.isolate();
                drop(active);
                assert!(
                    resolving
                        .await
                        .unwrap()
                        .unwrap_err()
                        .to_string()
                        .contains("isolated")
                );
            }
            assert!(runtime.inner.challenges.lock().await.is_empty());
            assert!(runtime.inner.active_replays.lock().await.is_empty());
            assert!(matches!(
                runtime.inner.servers.read().await["remote"].status,
                ServerStatus::Connected
            ));
        }
    }

    #[tokio::test]
    async fn cleanup_drop_admission_remains_terminal() {
        let (session, backend, _) = refreshable_oauth_session().await;
        let runtime = oauth_runtime(&session).await;
        let obligation = super::CleanupObligation::claim(&session).unwrap();
        assert!(matches!(
            session.check_usable(),
            Err(OAuthSessionError::CleanupPending)
        ));
        assert!(
            recorder_for(&runtime)
                .resolve(tool_auth_request())
                .await
                .unwrap_err()
                .to_string()
                .contains("cleanup is pending")
        );
        // Exercise the actual lock-free cleanup destructor, not a copied phase transition.
        std::thread::spawn(move || drop(obligation)).join().unwrap();
        assert!(matches!(
            session.check_usable(),
            Err(OAuthSessionError::Isolated)
        ));
        assert!(matches!(
            session.check_completion(session.current_generation()),
            Err(OAuthSessionError::Isolated)
        ));
        assert!(
            recorder_for(&runtime)
                .resolve(tool_auth_request())
                .await
                .unwrap_err()
                .to_string()
                .contains("isolated")
        );
        // Cleanup can still own registry removal for an isolated session; admission
        // must classify isolation ahead of its simultaneously set cleanup flag.
        let terminal_cleanup = super::CleanupObligation::claim(&session).unwrap();
        assert!(matches!(
            session.check_usable(),
            Err(OAuthSessionError::Isolated)
        ));
        drop(terminal_cleanup);
        assert!(runtime.inner.challenges.lock().await.is_empty());
        assert!(runtime.inner.active_replays.lock().await.is_empty());
        backend.abort();
        assert!(backend.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn cleanup_claim_contends_with_reservation_without_isolating() {
        for claim_before_snapshot in [false, true] {
            let (session, backend, _) = refreshable_oauth_session().await;
            let runtime = oauth_runtime(&session).await;
            let obligation = {
                // Reproduce the production reservation boundary: admission passed
                // and tokens are held, but cleanup claims are independent of tokens.
                let tokens = session.lock_tokens().unwrap();
                let before = session
                    .generation
                    .load(std::sync::atomic::Ordering::Acquire);
                let owner = Arc::clone(&session);
                let obligation =
                    std::thread::spawn(move || super::CleanupObligation::claim(&owner))
                        .join()
                        .unwrap()
                        .unwrap();
                let observed = if claim_before_snapshot {
                    session
                        .generation
                        .load(std::sync::atomic::Ordering::Acquire)
                } else {
                    before
                };
                // The two schedules exercise pre-CAS classification and CAS rejection.
                assert!(matches!(
                    session.reserve_generation(observed),
                    Err(OAuthSessionError::CleanupPending)
                ));
                assert!(tokens.pending.is_none());
                assert!(matches!(
                    session.check_usable(),
                    Err(OAuthSessionError::CleanupPending)
                ));
                drop(tokens);
                obligation
            };
            assert!(
                recorder_for(&runtime)
                    .resolve(tool_auth_request())
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("cleanup is pending")
            );
            assert!(runtime.inner.challenges.lock().await.is_empty());
            assert!(runtime.inner.active_replays.lock().await.is_empty());
            obligation.acknowledge().unwrap();
            assert!(session.check_usable().is_ok());
            // Retry through the real callback: contention did not terminally fence
            // the owner or publish an interactive fallback.
            recorder_for(&runtime)
                .resolve(tool_auth_request())
                .await
                .unwrap();
            backend.await.unwrap();
            assert!(session.check_usable().is_ok());
        }
    }

    #[tokio::test]
    async fn stale_reservation_and_refresh_guard_preserve_new_generation() {
        let (session, backend, _) = refreshable_oauth_session().await;
        {
            let tokens = session.lock_tokens().unwrap();
            let first = session
                .reserve_generation(session.current_generation())
                .unwrap();
            let stale = super::RefreshCompletionGuard(Some((Arc::clone(&session), first)));
            let next = session.reserve_generation(first).unwrap();
            assert!(matches!(
                session.reserve_generation(first),
                Err(OAuthSessionError::GenerationRetired)
            ));
            assert!(matches!(
                session.check_completion(first),
                Err(OAuthSessionError::GenerationRetired)
            ));
            drop(stale);
            assert_eq!(session.current_generation(), next);
            assert!(session.check_completion(next).is_ok());
            assert!(session.check_usable().is_ok());
            assert!(tokens.pending.is_none());
        }
        // The same failed CAS must classify an interrupted owner as isolated,
        // rather than stale or ordinary contention.
        let tokens = session.lock_tokens().unwrap();
        let previous = session
            .generation
            .load(std::sync::atomic::Ordering::Acquire);
        let cleanup = super::CleanupObligation::claim(&session).unwrap();
        drop(cleanup);
        assert!(matches!(
            session.reserve_generation(previous),
            Err(OAuthSessionError::Isolated)
        ));
        drop(tokens);
        backend.abort();
        assert!(backend.await.unwrap_err().is_cancelled());
    }

    #[test]
    fn cleanup_executor_shutdown_fences_a_surviving_mcp_owner() {
        for wait_on_lock in [false, true] {
            let executor = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let (runtime, session, held) = executor.block_on(async {
                let (session, backend, _) = refreshable_oauth_session().await;
                let runtime = oauth_runtime(&session).await;
                let replay = ReplayCleanup::new(
                    Some(Arc::clone(&session)),
                    runtime.clone(),
                    Some(("remote".into(), vec![1])),
                )
                .unwrap();
                recorder_for(&runtime)
                    .resolve(tool_auth_request())
                    .await
                    .unwrap();
                backend.await.unwrap();
                let held = if wait_on_lock {
                    Some(Arc::clone(&runtime.inner.challenges).lock_owned().await)
                } else {
                    None
                };
                drop(replay);
                if wait_on_lock {
                    tokio::task::yield_now().await;
                }
                assert!(matches!(
                    session.check_usable(),
                    Err(OAuthSessionError::CleanupPending)
                ));
                // No suspension in the false branch: the cleanup future is unpolled.
                (runtime, session, held)
            });
            drop(executor);
            drop(held);
            assert!(matches!(
                session.check_usable(),
                Err(OAuthSessionError::Isolated)
            ));
            let replacement_executor = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            replacement_executor.block_on(async {
                let before = runtime.inner.challenges.lock().await.clone();
                assert!(
                    recorder_for(&runtime)
                        .resolve(tool_auth_request())
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("isolated")
                );
                assert_eq!(*runtime.inner.challenges.lock().await, before);
                assert!(matches!(
                    session.refresh(&CredentialStorage::Memory).await,
                    Err(OAuthSessionError::Isolated)
                ));
            });
        }
    }

    #[tokio::test]
    async fn obsolete_cleanup_ack_and_drop_do_not_change_replacement_owner() {
        for acknowledge in [false, true] {
            let (old, old_backend, _) = refreshable_oauth_session().await;
            let runtime = oauth_runtime(&old).await;
            recorder_for(&runtime)
                .resolve(tool_auth_request())
                .await
                .unwrap();
            old_backend.await.unwrap();
            let obligation = super::CleanupObligation::claim(&old).unwrap();
            let (replacement, backend, _) = refreshable_oauth_session().await;
            runtime
                .inner
                .oauth_sessions
                .lock()
                .await
                .insert("remote".into(), Arc::clone(&replacement));
            recorder_for(&runtime)
                .resolve(tool_auth_request())
                .await
                .unwrap();
            backend.await.unwrap();
            assert_eq!(old.current_generation(), replacement.current_generation());
            if acknowledge {
                obligation.acknowledge().unwrap();
            } else {
                drop(obligation);
            }
            assert!(replacement.check_usable().is_ok());
            assert!(
                runtime
                    .inner
                    .active_replays
                    .lock()
                    .await
                    .contains_key("remote")
            );
            assert!(runtime.inner.challenges.lock().await.contains_key("remote"));
        }
    }

    #[tokio::test]
    async fn refresh_continues_after_the_calling_future_is_cancelled() {
        let (session, refresh_server, request_seen) = refreshable_oauth_session().await;
        let refreshing = {
            let session = Arc::clone(&session);
            tokio::spawn(async move {
                session
                    .opportunistic_refresh(&CredentialStorage::Memory)
                    .await
            })
        };
        request_seen.await.unwrap();
        refreshing.abort();
        match refreshing.await {
            Err(error) => assert!(error.is_cancelled()),
            Ok(_) => panic!("refresh caller was not cancelled"),
        }
        assert!(
            session
                .finish_replay(session.current_generation(), false)
                .unwrap()
                .is_some()
        );
        refresh_server.await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if session
                    .tokens
                    .lock()
                    .expect("OAuth session tokens are poisoned")
                    .pending
                    .is_none()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            session.refresh(&CredentialStorage::Memory).await.unwrap(),
            "new-access"
        );
    }

    #[tokio::test]
    async fn cancelled_replay_cleanup_does_not_clear_a_newer_challenge() {
        let runtime = super::empty();
        let mut record = connected_oauth_record();
        record.status = ServerStatus::AuthenticationRequired;
        runtime
            .inner
            .servers
            .write()
            .await
            .insert("remote".into(), record);
        let mut challenge = tool_auth_request();
        challenge
            .challenge
            .insert("insufficient_scope".into(), Value::Bool(true));
        runtime
            .inner
            .challenges
            .lock()
            .await
            .insert("remote".into(), challenge);
        let (session, refresh_server, _request_seen) = refreshable_oauth_session().await;
        let refresh = session
            .opportunistic_refresh(&CredentialStorage::Memory)
            .await
            .unwrap();
        refresh_server.await.unwrap();
        let OpportunisticRefresh::Apply { generation, .. } = refresh else {
            panic!("opportunistic refresh was unexpectedly coalesced");
        };
        runtime
            .inner
            .active_replays
            .lock()
            .await
            .insert("remote".into(), generation.wrapping_add(1));

        drop(
            ReplayCleanup::new(
                Some(session),
                runtime.clone(),
                Some(("remote".into(), vec![1])),
            )
            .unwrap(),
        );
        tokio::task::yield_now().await;

        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::AuthenticationRequired
        ));
        assert_eq!(
            runtime.inner.challenges.lock().await["remote"]
                .challenge
                .get("insufficient_scope"),
            Some(&Value::Bool(true))
        );
    }

    #[tokio::test]
    async fn operation_gates_only_serialize_the_same_server() {
        let runtime = super::empty();
        let first = runtime.operation_gate("first").await;
        let same = runtime.operation_gate("first").await;
        let other = runtime.operation_gate("other").await;
        let _held = first.write().await;

        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(25), other.write())
                .await
                .is_ok()
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(25), same.write())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn concurrent_safe_invocations_share_the_reload_gate() {
        let runtime = super::empty();
        let mut record = connected_oauth_record();
        record.url = None;
        runtime
            .inner
            .servers
            .write()
            .await
            .insert("same".into(), record);
        let first = runtime.acquire_invocation("mcp_same_read").await.unwrap();
        let second = tokio::time::timeout(
            Duration::from_millis(25),
            runtime.acquire_invocation("mcp_same_other"),
        )
        .await
        .expect("concurrent-safe MCP invocation was serialized")
        .unwrap();
        drop((first, second));
    }

    #[tokio::test]
    async fn same_name_fingerprint_change_rejects_waiting_invocation() {
        let runtime = super::empty();
        runtime
            .inner
            .servers
            .write()
            .await
            .insert("same".into(), connected_oauth_record());
        let gate = runtime.operation_gate("same").await;
        let held = gate.write().await;
        let waiting = {
            let runtime = runtime.clone();
            tokio::spawn(async move { runtime.acquire_invocation("mcp_same_write").await })
        };
        tokio::time::sleep(Duration::from_millis(25)).await;
        runtime
            .inner
            .servers
            .write()
            .await
            .get_mut("same")
            .unwrap()
            .fingerprint = vec![2];
        drop(held);

        let error = match waiting.await.unwrap() {
            Ok(_) => panic!("waiting invocation accepted a changed fingerprint"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("configuration changed"));
    }

    #[tokio::test]
    async fn rejected_replay_preserves_interactive_auth_recovery() {
        let runtime = super::empty();
        runtime
            .inner
            .servers
            .write()
            .await
            .insert("remote".into(), connected_oauth_record());
        runtime
            .inner
            .challenges
            .lock()
            .await
            .insert("remote".into(), tool_auth_request());
        runtime
            .inner
            .active_replays
            .lock()
            .await
            .insert("remote".into(), 1);

        runtime
            .finish_tool_call(
                "remote",
                &[1],
                1,
                &super::ReplayOutcome::Rejected(None),
                None,
            )
            .await;

        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::AuthenticationRequired
        ));
        assert_eq!(
            runtime.inner.challenges.lock().await["remote"]
                .challenge
                .get("insufficient_scope"),
            Some(&Value::Bool(true))
        );
    }

    #[tokio::test]
    async fn reload_does_not_hold_runtime_locks_while_waiting_for_a_server() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        std::fs::write(&path, r#"{"mcpServers":{}}"#).unwrap();
        let runtime = super::connect(Some(&path), &[], true, CredentialStorage::Memory)
            .await
            .unwrap();
        let gate = runtime.operation_gate("local").await;
        let held = gate.write().await;
        std::fs::write(&path, r#"{"mcpServers":{"local":{"command":"unused"}}}"#).unwrap();
        let reloading = {
            let runtime = runtime.clone();
            tokio::spawn(async move { runtime.reload_config().await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;

        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(100),
                runtime.inner.reload.lock()
            )
            .await
            .is_ok()
        );
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(100),
                runtime.inner.initialization.lock()
            )
            .await
            .is_ok()
        );
        std::fs::write(
            &path,
            r#"{"mcpServers":{"local":{"command":"new-command"}}}"#,
        )
        .unwrap();
        drop(held);
        // The staged snapshot may publish after the gate clears, but config I/O
        // never runs while runtime or operation locks are held. The next
        // boundary observes an edit that arrived during the wait.
        reloading.await.unwrap().unwrap();
        runtime.reload_config().await.unwrap();
    }

    #[tokio::test]
    async fn plugin_generation_reads_remain_available_while_initialization_is_blocked() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let package = directory.path().join("plugin");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(
            package.join("plugin.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"blocked-plugin"}"#,
        )
        .unwrap();
        std::fs::write(
            package.join("mcp.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/mcp.schema.json","mcpServers":{"live":{"type":"streamable-http","url":"https://example.com/mcp"}}}"#,
        )
        .unwrap();
        std::fs::write(&config, "").unwrap();
        let plugins = PluginRuntime::new(
            config.clone(),
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
            ResolvedPlugins::default(),
        );
        let runtime = super::connect_dynamic(
            None::<&Path>,
            plugins.clone(),
            true,
            CredentialStorage::Memory,
        )
        .await
        .unwrap();
        std::fs::write(
            &config,
            format!(
                "[plugins.blocked]\nsource = 'path'\npath = '{}'\n",
                package.display()
            ),
        )
        .unwrap();

        let initialization = runtime.inner.initialization.lock().await;
        let gate = runtime.operation_gate("live").await;
        let reloading = {
            let runtime = runtime.clone();
            tokio::spawn(async move { runtime.reload_config().await })
        };
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if gate.clone().try_read_owned().is_err() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("reload did not reach the initialization guard");

        let generation =
            tokio::time::timeout(Duration::from_millis(100), plugins.generation_lease())
                .await
                .expect("plugin generation reads were blocked by MCP initialization");
        drop(generation);
        drop(initialization);
        reloading.await.unwrap().unwrap();
        assert_eq!(plugins.snapshot().mcp_plugins.len(), 1);
    }

    #[tokio::test]
    async fn unchanged_reload_recreates_stdio_data_dir_prunes_gates_and_releases_retired_snapshots()
    {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let package = directory.path().join("plugin");
        let data_root = directory.path().join("data");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(
            package.join("plugin.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"stdio-plugin"}"#,
        )
        .unwrap();
        std::fs::write(
            package.join("mcp.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/mcp.schema.json","mcpServers":{"local":{"type":"stdio","command":"echo","cwd":"${PLUGIN_DATA}/work"}}}"#,
        )
        .unwrap();
        std::fs::write(
            &config,
            format!(
                "[plugins.stdio]\nsource = 'path'\npath = '{}'\n",
                package.display()
            ),
        )
        .unwrap();
        let plugins = PluginRuntime::load(
            config.clone(),
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            data_root.clone(),
        )
        .await
        .unwrap();
        let runtime = super::connect_dynamic(
            None::<&Path>,
            plugins.clone(),
            true,
            CredentialStorage::Memory,
        )
        .await
        .unwrap();
        let work = plugins.snapshot().mcp_plugins[0].data_dir.join("work");
        assert!(work.is_dir());

        // Deleting a mutable stdio working directory must be recreated on reload even when
        // the plugin snapshot itself did not change.
        std::fs::remove_dir(&work).unwrap();
        assert!(!work.exists());
        runtime.refresh().await.unwrap();
        assert!(work.is_dir());

        // Unchanged poll reloads still prune dead weak operation gates.
        let gate = runtime.operation_gate("local").await;
        assert!(runtime.inner.operations.lock().await.contains_key("local"));
        drop(gate);
        runtime.refresh_for_skill_poll().await.unwrap();
        assert!(!runtime.inner.operations.lock().await.contains_key("local"));

        // Weak identity tracking in ReloadState does not pin retired ResolvedPlugins snapshots.
        let idle = super::connect_dynamic(
            None::<&Path>,
            plugins.clone(),
            true,
            CredentialStorage::Memory,
        )
        .await
        .unwrap();
        let retired = Arc::downgrade(&plugins.snapshot());
        std::fs::write(&config, "").unwrap();
        runtime.refresh().await.unwrap();
        assert!(
            retired.upgrade().is_none(),
            "idle session runtime must not pin retired ResolvedPlugins snapshot"
        );
        drop(idle);
    }

    #[tokio::test]
    async fn queued_reload_rereads_changes_that_arrived_during_the_prior_reload() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let package = directory.path().join("plugin");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(
            package.join("plugin.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"queued-plugin"}"#,
        )
        .unwrap();
        std::fs::write(&config, "").unwrap();
        let plugins = PluginRuntime::new(
            config.clone(),
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
            ResolvedPlugins::default(),
        );
        let runtime = super::connect_dynamic(
            None::<&Path>,
            plugins.clone(),
            true,
            CredentialStorage::Memory,
        )
        .await
        .unwrap();
        let write_mcp = |url: &str| {
            std::fs::write(
                package.join("mcp.json"),
                format!(
                    r#"{{"$schema":"https://agent-plugins.org/schemas/1.0.0/mcp.schema.json","mcpServers":{{"live":{{"type":"streamable-http","url":"{url}"}}}}}}"#
                ),
            )
            .unwrap();
        };
        write_mcp("https://example.com/first");
        std::fs::write(
            &config,
            format!(
                "[plugins.queued]\nsource = 'path'\npath = '{}'\n",
                package.display()
            ),
        )
        .unwrap();

        let generation = plugins.generation_lease().await;
        let gate = runtime.operation_gate("live").await;
        let first = {
            let runtime = runtime.clone();
            tokio::spawn(async move { runtime.reload_config().await })
        };
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if gate.clone().try_read_owned().is_err() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first reload did not reach plugin publication");

        write_mcp("https://example.com/second");
        let second = {
            let runtime = runtime.clone();
            tokio::spawn(async move { runtime.reload_config().await })
        };
        drop(generation);
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();

        assert_eq!(
            runtime.inner.servers.read().await["live"].url.as_deref(),
            Some("https://example.com/second")
        );
    }

    #[tokio::test]
    async fn interrupted_reload_publication_fences_the_surviving_runtime() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        std::fs::write(&path, r#"{"mcpServers":{}}"#).unwrap();
        let runtime = super::connect(Some(&path), &[], true, CredentialStorage::Memory)
            .await
            .unwrap();
        let pending = runtime.inner.pending.lock().await;
        std::fs::write(&path, r#"{"mcpServers":{"local":{"command":"unused"}}}"#).unwrap();
        let worker = {
            let runtime = runtime.clone();
            tokio::spawn(async move { runtime.reload_config_inner(None).await })
        };
        // Backend registration precedes this genuine publication lock boundary.
        tokio::time::timeout(Duration::from_secs(1), async {
            while runtime.inner.challenges.try_lock().is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        worker.abort();
        assert!(worker.await.unwrap_err().is_cancelled());
        drop(pending);
        assert!(runtime.ensure_healthy().is_err());
        assert!(runtime.inner.servers.read().await.is_empty());
        assert!(
            runtime
                .reload_config()
                .await
                .unwrap_err()
                .contains("interrupted")
        );
        assert!(
            runtime
                .search("mcp")
                .await
                .unwrap_err()
                .to_string()
                .contains("interrupted")
        );
        assert!(
            recorder_for(&runtime)
                .resolve(tool_auth_request())
                .await
                .unwrap_err()
                .to_string()
                .contains("interrupted")
        );
    }

    #[test]
    fn abandoned_authorization_worker_is_terminal_across_executors() {
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let runtime = executor.block_on(async {
            let runtime = super::empty();
            let mut record = connected_oauth_record();
            record.status = ServerStatus::AuthenticationRequired;
            runtime
                .inner
                .servers
                .write()
                .await
                .insert("remote".into(), record);
            let pending = pending_authorization().await;
            runtime
                .start_authorization(
                    "remote".into(),
                    vec![1],
                    tool_auth_request(),
                    pending,
                    "session".into(),
                )
                .await
                .unwrap();
            // No subsequent await: the registered worker need not have been polled.
            runtime
        });
        drop(executor);
        let replacement = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        replacement.block_on(async {
            assert!(
                runtime
                    .authorize("remote", "session".into(), super::AuthAction::Authenticate)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("lost its worker")
            );
            assert!(
                recorder_for(&runtime)
                    .resolve(tool_auth_request())
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("lost its worker")
            );
            let response = runtime.search("mcp").await.unwrap();
            assert_eq!(response["servers"][0]["status"], "error");
            assert!(
                response["servers"][0]["error"]
                    .as_str()
                    .unwrap()
                    .contains("lost its worker")
            );
            assert!(runtime.inner.challenges.lock().await.is_empty());
        });
    }

    #[tokio::test]
    async fn cancelled_reload_caller_does_not_strand_completion() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        std::fs::write(&path, r#"{"mcpServers":{}}"#).unwrap();
        let runtime = super::connect(Some(&path), &[], true, CredentialStorage::Memory)
            .await
            .unwrap();
        let gate = runtime.operation_gate("local").await;
        let held = gate.write().await;
        std::fs::write(&path, r#"{"mcpServers":{"local":{"command":"unused"}}}"#).unwrap();
        let epoch = runtime.inner.reload_epoch.load(Ordering::Acquire);
        let caller = {
            let runtime = runtime.clone();
            tokio::spawn(async move { runtime.reload_config().await })
        };
        tokio::time::timeout(Duration::from_secs(1), async {
            while runtime.inner.reload_flight.available_permits() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(25)).await;
        caller.abort();
        drop(held);

        tokio::time::timeout(Duration::from_secs(1), async {
            while runtime.inner.reload_epoch.load(Ordering::Acquire) == epoch {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached reload completion did not publish its epoch");
        assert!(runtime.inner.servers.read().await.contains_key("local"));
        runtime.reload_config().await.unwrap();
    }

    #[test]
    fn overlapping_server_names_are_rejected() {
        let names = BTreeMap::from_iter([("foo".to_string(), ()), ("foo_bar".to_string(), ())]);
        assert!(
            validate_server_names(names.keys())
                .unwrap_err()
                .contains("ambiguous tool names")
        );
    }

    #[test]
    fn matching_requires_a_name_hit_or_full_term_coverage() {
        // A partial description hit no longer pulls in unrelated tools: the
        // query must match the name or cover every term.
        assert!(
            matched(
                "gmail email capabilities",
                vec![spec("mcp_jira_search", "Search email threads")]
            )
            .is_empty()
        );

        // A name hit passes even when other query terms miss.
        let results = matched(
            "gmail send unrelatedterm",
            vec![spec("mcp_gmail_send_email", "Send an email")],
        );
        assert_eq!(results.len(), 1);
        assert!(results[0].1 >= super::SEARCH_MIN_SCORE);

        // Full term coverage passes without a name hit when the score is
        // strong enough.
        let results = matched(
            "project tracker",
            vec![spec("mcp_pm_create", "Create issues in a project tracker")],
        );
        assert_eq!(results.len(), 1);

        // Tools matching no term are never returned.
        assert!(matched("gmail", vec![spec("mcp_echo", "Echo text")]).is_empty());
    }

    fn search_record(description: &str, status: ServerStatus) -> ServerRecord {
        ServerRecord {
            description: description.into(),
            url: None,
            oauth: None,
            static_authorization: false,
            fingerprint: vec![1],
            plugin_owned: false,
            catalog_stale: false,
            catalog_error: None,
            subscription: None,
            discovery_challenges: None,
            attempted_login: None,
            stdio_attempt: None,
            status,
        }
    }

    fn query(value: &str) -> PreparedQuery {
        PreparedQuery::new(value).unwrap()
    }

    #[test]
    fn unconnected_servers_appear_only_on_a_name_match() {
        let records = BTreeMap::from_iter([(
            "linear".to_string(),
            search_record(
                "Issues and project management",
                ServerStatus::AuthenticationRequired,
            ),
        )]);
        let available = BTreeMap::new();

        // Full description coverage is not enough for a server without
        // returned tools.
        let response =
            super::render_search(&query("issues project management"), &records, &available)
                .unwrap();
        assert_eq!(response["servers"], json!([]));
        assert_eq!(response["total_matched"], 0);

        let response = super::render_search(&query("linear"), &records, &available).unwrap();
        assert_eq!(response["servers"][0]["name"], "linear");
        assert_eq!(response["servers"][0]["status"], "authentication_required");
        assert_eq!(response["servers"][0]["available_tool_count"], Value::Null);
        assert_eq!(response["servers"][0]["tools"], json!([]));
    }

    #[test]
    fn search_returns_at_most_five_tools_globally_with_counts() {
        let records = BTreeMap::from_iter([(
            "issues".to_string(),
            search_record("Issue tracker", ServerStatus::Connected),
        )]);
        let specs = (0..8)
            .map(|index| {
                spec(
                    &format!("mcp_issues_tool{index}"),
                    "Create linear issue records",
                )
                .with_output_schema(json!({"type": "object"}))
            })
            .collect::<Vec<_>>();
        let available = BTreeMap::from_iter([("issues".to_string(), specs)]);

        let response = super::render_search(&query("linear issues"), &records, &available).unwrap();
        assert_eq!(response["total_matched"], 8);
        assert_eq!(response["total_returned"], 5);
        assert_eq!(response["truncated"], true);
        let group = &response["servers"][0];
        assert_eq!(group["available_tool_count"], 8);
        assert_eq!(group["matched_tool_count"], 8);
        assert_eq!(group["returned_tool_count"], 5);
        assert_eq!(group["truncated"], true);
        let tools = group["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 5);
        assert_eq!(tools[0]["name"], "mcp_issues_tool0");
        assert!(tools[0].get("input_schema").is_some());
        assert!(
            tools[0].get("output_schema").is_none(),
            "output schemas are omitted from search results"
        );
    }

    #[test]
    fn server_groups_follow_global_rank_and_require_a_returned_tool() {
        let records = BTreeMap::from_iter([
            (
                "alpha".to_string(),
                search_record("File helpers", ServerStatus::Connected),
            ),
            (
                "omega".to_string(),
                search_record("More file helpers", ServerStatus::Connected),
            ),
            (
                "zeta".to_string(),
                search_record("Best file helpers", ServerStatus::Connected),
            ),
            (
                "files-hub".to_string(),
                search_record("Remote files", ServerStatus::AuthenticationRequired),
            ),
        ]);
        let available = BTreeMap::from_iter([
            (
                "alpha".to_string(),
                (1..=5)
                    .map(|index| spec(&format!("mcp_alpha_files{index}"), "Work with files"))
                    .collect::<Vec<_>>(),
            ),
            (
                "omega".to_string(),
                vec![spec("mcp_omega_files9", "Work with files")],
            ),
            (
                "zeta".to_string(),
                vec![spec("mcp_zeta_files", "Work with files")],
            ),
        ]);

        let response = super::render_search(&query("files"), &records, &available).unwrap();
        let names = response["servers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|group| group["name"].as_str().unwrap())
            .collect::<Vec<_>>();
        // The exact-name hit on zeta outranks alpha's prefix hits, so group
        // order follows global rank, not alphabetical order; omega matched
        // but owns no returned top-5 tool, so it is omitted entirely; the
        // strong non-connected name match is appended last.
        assert_eq!(names, ["zeta", "alpha", "files-hub"]);
        assert_eq!(response["servers"][0]["tools"][0]["name"], "mcp_zeta_files");
        assert_eq!(response["servers"][1]["matched_tool_count"], 5);
        assert_eq!(response["servers"][1]["returned_tool_count"], 4);
        assert_eq!(response["servers"][1]["truncated"], true);
        assert_eq!(response["servers"][2]["tools"], json!([]));
        // The omitted server still counts toward the global totals.
        assert_eq!(response["total_matched"], 7);
        assert_eq!(response["total_returned"], 5);
        assert_eq!(response["truncated"], true);
    }

    #[test]
    fn oversized_results_retain_lower_ranked_tools_as_schema_stubs() {
        let records = BTreeMap::from_iter([(
            "files".to_string(),
            search_record("File tools", ServerStatus::Connected),
        )]);
        let available = BTreeMap::from_iter([(
            "files".to_string(),
            vec![
                spec("mcp_files_read", "Read files"),
                ToolSpec::new(
                    ToolName::new("mcp_files_write"),
                    "Write files",
                    json!({"type": "object", "description": "x".repeat(2 * super::SEARCH_RESULT_BYTE_CAP)}),
                ),
            ],
        )]);

        let response = super::render_search(&query("files"), &records, &available).unwrap();
        assert!(
            serde_json::to_vec(&response).unwrap().len() <= super::SEARCH_RESULT_BYTE_CAP,
            "the serialized response respects the byte cap"
        );
        assert_eq!(response["total_matched"], 2);
        assert_eq!(response["total_returned"], 2);
        assert_eq!(response["truncated"], false);
        let group = &response["servers"][0];
        assert_eq!(group["returned_tool_count"], 2);
        assert_eq!(group["truncated"], false);
        assert_eq!(group["tools"][0]["name"], "mcp_files_read");
        assert_eq!(group["tools"][1]["schema_incomplete"], true);
        assert!(group["tools"][1]["schema_ref"].is_string());
    }

    #[test]
    fn oversized_status_only_groups_are_dropped_before_tools() {
        let huge_text = format!(
            "{}🦀{}",
            "x".repeat(super::SEARCH_SERVER_TEXT_BYTE_CAP - 1),
            "y".repeat(super::SEARCH_SERVER_TEXT_BYTE_CAP)
        );
        let mut records = BTreeMap::from_iter([(
            "files".to_string(),
            search_record("File tools", ServerStatus::Connected),
        )]);
        for index in 0..40 {
            records.insert(
                format!("files-status-{index:02}"),
                search_record(&huge_text, ServerStatus::Error(huge_text.clone())),
            );
        }
        let available = BTreeMap::from_iter([(
            "files".to_string(),
            vec![spec("mcp_files_read", "Read files")],
        )]);

        let response = super::render_search(&query("files"), &records, &available).unwrap();
        assert!(serde_json::to_vec(&response).unwrap().len() <= super::SEARCH_RESULT_BYTE_CAP);
        assert_eq!(response["total_matched"], 1);
        assert_eq!(response["total_returned"], 1);
        assert_eq!(response["truncated"], true);
        assert_eq!(response["servers"][0]["name"], "files");
        assert_eq!(response["servers"][0]["tools"][0]["name"], "mcp_files_read");
        let groups = response["servers"].as_array().unwrap();
        assert!(groups.len() > 1 && groups.len() < records.len());
        for group in &groups[1..] {
            let description = group["description"].as_str().unwrap();
            let error = group["error"].as_str().unwrap();
            assert_eq!(description.len(), super::SEARCH_SERVER_TEXT_BYTE_CAP - 1);
            assert_eq!(error.len(), super::SEARCH_SERVER_TEXT_BYTE_CAP - 1);
            assert!(std::str::from_utf8(description.as_bytes()).is_ok());
            assert!(std::str::from_utf8(error.as_bytes()).is_ok());
        }
    }

    #[test]
    fn oversized_compact_listing_reports_tail_omission() {
        let huge_text = format!(
            "{}🦀{}",
            "x".repeat(super::SEARCH_SERVER_TEXT_BYTE_CAP - 1),
            "y".repeat(super::SEARCH_SERVER_TEXT_BYTE_CAP)
        );
        let records = (0..40)
            .map(|index| {
                (
                    format!("server-{index:02}"),
                    search_record(&huge_text, ServerStatus::Error(huge_text.clone())),
                )
            })
            .collect::<BTreeMap<_, _>>();

        let response = super::render_search(&query("McP"), &records, &BTreeMap::new()).unwrap();
        assert!(serde_json::to_vec(&response).unwrap().len() <= super::SEARCH_RESULT_BYTE_CAP);
        assert_eq!(response["total_servers"], records.len());
        let returned = response["returned_servers"].as_u64().unwrap() as usize;
        assert!(returned > 0 && returned < records.len());
        assert_eq!(response["truncated"], true);
        let servers = response["servers"].as_array().unwrap();
        assert_eq!(servers.len(), returned);
        assert_eq!(servers[0]["name"], "server-00");
        assert_eq!(
            servers.last().unwrap()["name"],
            format!("server-{:02}", returned - 1)
        );
        for server in servers {
            let description = server["description"].as_str().unwrap();
            let error = server["error"].as_str().unwrap();
            assert_eq!(description.len(), super::SEARCH_SERVER_TEXT_BYTE_CAP - 1);
            assert_eq!(error.len(), super::SEARCH_SERVER_TEXT_BYTE_CAP - 1);
            assert!(std::str::from_utf8(description.as_bytes()).is_ok());
            assert!(std::str::from_utf8(error.as_bytes()).is_ok());
        }
    }

    #[test]
    fn levenshtein_within_matches_reference_distance() {
        fn reference(left: &str, right: &str) -> usize {
            let r = right.chars().collect::<Vec<_>>();
            let mut prev = (0..=r.len()).collect::<Vec<_>>();
            for (i, lc) in left.chars().enumerate() {
                let mut cur = Vec::with_capacity(r.len() + 1);
                cur.push(i + 1);
                for (j, rc) in r.iter().enumerate() {
                    cur.push(
                        (cur[j] + 1)
                            .min(prev[j + 1] + 1)
                            .min(prev[j] + usize::from(lc != *rc)),
                    );
                }
                prev = cur;
            }
            prev[r.len()]
        }

        let long_a = format!("{}alpha{}", "x".repeat(40), "y".repeat(40));
        let long_b = format!("{}alhpa{}", "x".repeat(40), "y".repeat(40));
        let long_c = format!("{}beta!{}", "x".repeat(40), "y".repeat(40));
        let pairs = [
            ("", ""),
            ("", "a"),
            ("", "ab"),
            ("github", "github"),
            ("github", "githbu"),
            ("request", "reqeust"),
            ("review", "reveiw"),
            ("linear", "linera"),
            ("create", "delete"),
            ("café", "cafe"),
            ("café", "cafés"),
            ("naïve", "naive"),
            ("日本語", "日本"),
            ("日本語", "英語"),
            (long_a.as_str(), long_b.as_str()),
            (long_a.as_str(), long_c.as_str()),
        ];
        for (left, right) in pairs {
            let expected = reference(left, right);
            let left_chars = left.chars().count();
            for limit in 0..=3 {
                assert_eq!(
                    super::levenshtein_within(left, left_chars, right, limit),
                    expected <= limit,
                    "left={left:?} right={right:?} limit={limit} expected_dist={expected}"
                );
            }
        }
    }

    #[test]
    fn prepared_text_matches_reference_lowercase_split() {
        for input in [
            "",
            "---___///",
            "GitHub_Create-PullRequest/v2",
            "  multiple   spaces\tand\nnewlines  ",
            "İstanbul_CAFÉ_ΌΣ",
            "a1_b2 c3",
        ] {
            let lowercase = input.to_lowercase();
            let expected_tokens: Vec<&str> = lowercase
                .split(|c: char| !c.is_alphanumeric())
                .filter(|t| !t.is_empty())
                .collect();
            let expected_normalized = expected_tokens.join(" ");
            let prepared = super::PreparedText::new(input);
            assert_eq!(prepared.normalized, expected_normalized, "input={input:?}");
            assert_eq!(
                prepared.tokens().collect::<Vec<_>>(),
                expected_tokens,
                "input={input:?}"
            );
        }
    }

    #[test]
    fn matching_scores_rank_name_hits_above_description_hits() {
        let results = matched(
            "linear",
            vec![
                spec("mcp_linear_create_issue", "Create an issue"),
                spec("mcp_generic_track", "Linear and Jira integrations"),
            ],
        );
        assert_eq!(results.len(), 2);
        let score = |name: &str| results.iter().find(|(result, _)| result == name).unwrap().1;
        let name_hit = score("mcp_linear_create_issue");
        let description_hit = score("mcp_generic_track");
        assert!(name_hit > description_hit);
        assert!(
            description_hit * 3 < name_hit,
            "the relative gate should drop the description-only hit"
        );
    }

    #[test]
    fn config_is_strict_and_accepts_compatible_transport_types() {
        for config in [
            r#"{"mcpServers":{"legacy":{"command":"server"}}}"#,
            r#"{"mcpServers":{"typed":{"type":"stdio","command":"server"}}}"#,
            r#"{"mcpServers":{"legacy":{"url":"https://mcp.example/mcp"}}}"#,
            r#"{"mcpServers":{"typed":{"type":"streamable-http","url":"https://mcp.example/mcp"}}}"#,
            r#"{"mcpServers":{"typed":{"type":"http","url":"https://mcp.example/mcp"}}}"#,
        ] {
            assert!(serde_json::from_str::<Config>(config).is_ok(), "{config}");
        }
        for config in [
            r#"{"mcpServers":{},"extra":true}"#,
            r#"{"mcpServers":{"bad":{"command":"x","url":"http://localhost"}}}"#,
            r#"{"mcpServers":{"bad":{"type":"http","command":"x"}}}"#,
            r#"{"mcpServers":{"bad":{"type":"stdio","url":"http://localhost"}}}"#,
            r#"{"mcpServers":{"bad":{"type":"sse","url":"http://localhost"}}}"#,
            r#"{"mcpServers":{"bad":{"type":1,"command":"x"}}}"#,
            r#"{"mcpServers":{"bad":{"type":null,"command":"x"}}}"#,
            r#"{"mcpServers":{"bad":{"type":null,"url":"http://localhost"}}}"#,
        ] {
            assert!(serde_json::from_str::<Config>(config).is_err(), "{config}");
        }
    }

    #[test]
    fn stdio_max_line_length_accepts_only_finite_byte_limits() {
        let path = Path::new("mcp.json");
        let config = |value: Option<Value>| {
            let mut config = json!({"mcpServers":{"local":{"command":"server"}}});
            if let Some(value) = value {
                config["mcpServers"]["local"]["max_line_length"] = value;
            }
            serde_json::to_vec(&config).unwrap()
        };
        for (value, expected) in [(None, 64 * 1024 * 1024), (Some(json!(54321)), 54321)] {
            let (prepared, _) = prepare_config(&config(value), path, None).unwrap();
            let McpTransportBinding::Stdio(transport) = &prepared["local"].config.transport else {
                panic!("expected stdio transport");
            };
            assert_eq!(transport.max_line_length, expected);
        }
        for value in [json!(0), json!(usize::MAX)] {
            assert!(matches!(
                prepare_config(&config(Some(value)), path, None),
                Err(error) if error.contains("MCP server local: max_line_length must be between")
            ));
        }
        for value in [json!(null), json!(-1), json!(1.5), json!("1024")] {
            assert!(prepare_config(&config(Some(value)), path, None).is_err());
        }
        assert!(prepare_config(
            br#"{"mcpServers":{"remote":{"url":"https://example.com/mcp","max_line_length":1024}}}"#,
            path,
            None,
        ).is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdio_max_line_length_reload_allows_previously_rejected_frame() {
        let script = r#"
import json, sys
for line in sys.stdin:
    request = json.loads(line)
    if 'id' not in request:
        continue
    response = {'jsonrpc': '2.0', 'id': request['id']}
    if request['method'] == 'initialize':
        response['result'] = {'protocolVersion': '2025-11-25', 'capabilities': {}, 'serverInfo': {'name': 'local', 'version': '1'}}
        print(json.dumps(response) + ' ' * 4096, flush=True)
    else:
        response['error'] = {'code': -32601, 'message': 'Method not found'}
        print(json.dumps(response), flush=True)
"#;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let write_config = |limit| {
            let config = json!({"mcpServers":{"local":{
                "command":"/usr/bin/env", "args":["python3", "-u", "-c", script],
                "max_line_length":limit,
            }}});
            std::fs::write(&path, config.to_string()).unwrap();
        };
        write_config(1024);
        let runtime = super::connect(Some(&path), &[], false, CredentialStorage::Memory)
            .await
            .unwrap();
        let failed = runtime.search("mcp").await.unwrap();
        let server = &failed["servers"][0];
        assert_eq!(server["status"], "error");
        assert!(
            server["error"]
                .as_str()
                .unwrap()
                .contains("stdio line exceeded the 1024-byte limit")
        );
        write_config(8192);
        let recovered = runtime.search("mcp").await.unwrap();
        assert_eq!(recovered["servers"][0]["status"], "authenticated");
    }

    #[test]
    fn project_stdio_resolves_cwd_before_transport_and_fingerprinting() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let path = first.path().join(".mcp.json");

        let missing = br#"{"mcpServers":{"local":{"command":"server"}}}"#;
        let (prepared, _) = prepare_config(missing, &path, Some(first.path())).unwrap();
        let McpTransportBinding::Stdio(transport) = &prepared["local"].config.transport else {
            panic!("expected stdio transport");
        };
        assert_eq!(transport.cwd.as_deref(), Some(first.path()));

        let relative = br#"{"mcpServers":{"local":{"command":"server","cwd":"tools"}}}"#;
        let (prepared, first_entries) =
            prepare_config(relative, &path, Some(first.path())).unwrap();
        let McpTransportBinding::Stdio(transport) = &prepared["local"].config.transport else {
            panic!("expected stdio transport");
        };
        assert_eq!(
            transport.cwd.as_deref(),
            Some(first.path().join("tools").as_path())
        );
        let (_, second_entries) = prepare_config(relative, &path, Some(second.path())).unwrap();
        assert_ne!(first_entries["local"], second_entries["local"]);

        let absolute = first.path().join("absolute");
        let absolute_config = serde_json::to_vec(&json!({
            "mcpServers": {
                "local": {"command": "server", "cwd": absolute}
            }
        }))
        .unwrap();
        let (prepared, first_entries) =
            prepare_config(&absolute_config, &path, Some(first.path())).unwrap();
        let McpTransportBinding::Stdio(transport) = &prepared["local"].config.transport else {
            panic!("expected stdio transport");
        };
        assert_eq!(transport.cwd.as_deref(), Some(absolute.as_path()));
        let (_, second_entries) =
            prepare_config(&absolute_config, &path, Some(second.path())).unwrap();
        assert_eq!(first_entries["local"], second_entries["local"]);
    }

    async fn bearer_challenge_server(
        requests: usize,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..requests {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                assert!(stream.read(&mut request).await.unwrap() > 0);
                stream
                    .write_all(
                        b"HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
            }
        });
        (address, server)
    }

    fn plugin(
        alias: &str,
        root: &std::path::Path,
        servers: Vec<PluginMcpServer>,
    ) -> ResolvedPluginMcp {
        let root = root.canonicalize().unwrap();
        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        ResolvedPluginMcp {
            alias: alias.into(),
            manifest_name: format!("{alias}-manifest"),
            root,
            data_dir,
            servers,
        }
    }

    #[test]
    fn plugin_mcp_expands_stdio_paths() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let plugin = plugin(
            "tools",
            directory.path(),
            vec![PluginMcpServer {
                name: "local".into(),
                transport: PluginMcpTransport::Stdio {
                    command: "./bin/server".into(),
                    args: vec!["${PLUGIN_DATA}/db".into()],
                    env: std::collections::BTreeMap::from_iter([(
                        "ROOT_COPY".into(),
                        "${PLUGIN_ROOT}".into(),
                    )]),
                    cwd: Some("${PLUGIN_DATA}/work".into()),
                },
            }],
        );
        let (prepared, _) = prepare_plugins(&[plugin]).unwrap();
        let McpTransportBinding::Stdio(transport) = &prepared["local"].config.transport else {
            panic!("expected stdio transport");
        };
        assert_eq!(transport.command, root.join("bin/server").to_str().unwrap());
        assert_eq!(transport.args, [root.join("data/db").to_str().unwrap()]);
        assert_eq!(
            transport.cwd.as_deref(),
            Some(root.join("data/work").as_path())
        );
        assert!(
            transport
                .env
                .contains(&("PLUGIN_ROOT".into(), root.to_str().unwrap().into()))
        );
        assert!(
            transport
                .env
                .contains(&("ROOT_COPY".into(), root.to_str().unwrap().into()))
        );
    }

    #[test]
    fn plugin_mcp_skips_sse_and_keeps_sibling_servers() {
        let directory = tempfile::tempdir().unwrap();
        let plugin = plugin(
            "tools",
            directory.path(),
            vec![
                PluginMcpServer {
                    name: "legacy".into(),
                    transport: PluginMcpTransport::Sse {
                        url: "https://example.com/sse".into(),
                        headers: Default::default(),
                    },
                },
                PluginMcpServer {
                    name: "remote".into(),
                    transport: PluginMcpTransport::StreamableHttp {
                        url: "https://example.com/mcp".into(),
                        headers: Default::default(),
                    },
                },
            ],
        );
        let (prepared, entries) = prepare_plugins(&[plugin]).unwrap();
        assert_eq!(prepared.keys().collect::<Vec<_>>(), ["remote"]);
        assert_eq!(entries.keys().collect::<Vec<_>>(), ["remote"]);
    }

    #[test]
    fn plugin_mcp_preserves_transport_defaults_and_http_literals() {
        assert_eq!(
            super::expand_plugin_value(
                "${PLUGIN_ROOT}:${PLUGIN_DATA}",
                "/tmp/${PLUGIN_DATA}/root",
                "/tmp/${PLUGIN_ROOT}/data",
            ),
            "/tmp/${PLUGIN_DATA}/root:/tmp/${PLUGIN_ROOT}/data"
        );

        let directory = tempfile::tempdir().unwrap();
        let plugin = plugin(
            "tools",
            directory.path(),
            vec![
                PluginMcpServer {
                    name: "local".into(),
                    transport: PluginMcpTransport::Stdio {
                        command: "server".into(),
                        args: Vec::new(),
                        env: Default::default(),
                        cwd: None,
                    },
                },
                PluginMcpServer {
                    name: "remote".into(),
                    transport: PluginMcpTransport::StreamableHttp {
                        url: "https://example.com/mcp".into(),
                        headers: std::collections::BTreeMap::from_iter([(
                            "x-path".into(),
                            "${PLUGIN_ROOT}".into(),
                        )]),
                    },
                },
            ],
        );
        let (prepared, _) = prepare_plugins(&[plugin]).unwrap();
        let McpTransportBinding::Stdio(stdio) = &prepared["local"].config.transport else {
            panic!("expected stdio transport");
        };
        assert_eq!(stdio.cwd, None);
        let McpTransportBinding::StreamableHttp(http) = &prepared["remote"].config.transport else {
            panic!("expected HTTP transport");
        };
        assert_eq!(http.url, "https://example.com/mcp");
        assert_eq!(http.headers[0].1.to_str().unwrap(), "${PLUGIN_ROOT}");
    }

    #[test]
    fn duplicate_plugin_mcp_names_keep_first_plugin() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let server = || PluginMcpServer {
            name: "shared".into(),
            transport: PluginMcpTransport::StreamableHttp {
                url: "https://example.com/mcp".into(),
                headers: Default::default(),
            },
        };
        let (prepared, _) = prepare_plugins(&[
            plugin("first", first.path(), vec![server()]),
            plugin("second", second.path(), vec![server()]),
        ])
        .unwrap();
        assert_eq!(prepared.len(), 1);
        assert_eq!(
            prepared["shared"].record.description,
            "first-manifest plugin MCP server"
        );
    }

    #[test]
    fn invalid_first_plugin_mcp_declaration_keeps_name_reserved() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let (prepared, entries) = prepare_plugins(&[
            plugin(
                "first",
                first.path(),
                vec![PluginMcpServer {
                    name: "shared".into(),
                    transport: PluginMcpTransport::Stdio {
                        command: "server".into(),
                        args: Vec::new(),
                        env: Default::default(),
                        cwd: Some("/elsewhere".into()),
                    },
                }],
            ),
            plugin(
                "second",
                second.path(),
                vec![PluginMcpServer {
                    name: "shared".into(),
                    transport: PluginMcpTransport::StreamableHttp {
                        url: "https://example.com/mcp".into(),
                        headers: Default::default(),
                    },
                }],
            ),
        ])
        .unwrap();
        assert!(!prepared.contains_key("shared"));
        assert!(!entries.contains_key("shared"));
    }

    #[test]
    fn plugin_mcp_skips_file_ancestor_paths_and_keeps_siblings() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("bin"), "not a directory").unwrap();
        let stdio = |name: &str, command: &str, cwd: Option<&str>| PluginMcpServer {
            name: name.into(),
            transport: PluginMcpTransport::Stdio {
                command: command.into(),
                args: Vec::new(),
                env: Default::default(),
                cwd: cwd.map(Into::into),
            },
        };
        let plugin = plugin(
            "tools",
            directory.path(),
            vec![
                stdio("bad-cwd", "server", Some("${PLUGIN_ROOT}/bin/work")),
                stdio("bad-command", "./bin/run", None),
                PluginMcpServer {
                    name: "sibling".into(),
                    transport: PluginMcpTransport::StreamableHttp {
                        url: "https://example.com/mcp".into(),
                        headers: Default::default(),
                    },
                },
            ],
        );
        let (prepared, _) = prepare_plugins(&[plugin]).unwrap();
        assert_eq!(prepared.keys().collect::<Vec<_>>(), ["sibling"]);
    }

    #[cfg(unix)]
    #[test]
    fn unavailable_plugin_mcp_data_cwd_fails_preparation() {
        let directory = tempfile::tempdir().unwrap();
        let plugin = plugin(
            "tools",
            directory.path(),
            vec![PluginMcpServer {
                name: "local".into(),
                transport: PluginMcpTransport::Stdio {
                    command: "server".into(),
                    args: Vec::new(),
                    env: Default::default(),
                    cwd: Some("${PLUGIN_DATA}/work".into()),
                },
            }],
        );
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&plugin.data_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        let result = prepare_plugins(std::slice::from_ref(&plugin));
        std::fs::set_permissions(&plugin.data_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn ordered_sources_merge_and_optional_deletion_reveals_lower_layers() {
        let directory = tempfile::tempdir().unwrap();
        let configured = directory.path().join("configured.json");
        let project = directory.path().join(".mcp.json");
        let explicit = directory.path().join("explicit.json");
        std::fs::write(
            &configured,
            r#"{"mcpServers":{"shared":{"command":"missing-configured","description":"configured"},"configured-only":{"command":"missing"}}}"#,
        )
        .unwrap();
        std::fs::write(
            &project,
            r#"{"mcpServers":{"shared":{"type":"stdio","command":"missing-project","description":"project"},"project-only":{"command":"missing"}}}"#,
        )
        .unwrap();
        std::fs::write(
            &explicit,
            r#"{"mcpServers":{"shared":{"command":"missing-explicit","description":"explicit"},"explicit-only":{"command":"missing"}}}"#,
        )
        .unwrap();
        let plugin = plugin(
            "tools",
            directory.path(),
            vec![PluginMcpServer {
                name: "shared".into(),
                transport: PluginMcpTransport::Stdio {
                    command: "missing-plugin".into(),
                    args: Vec::new(),
                    env: Default::default(),
                    cwd: None,
                },
            }],
        );
        let sources = vec![
            ConfigSource::required(configured.clone()),
            ConfigSource::optional_project(project.clone(), directory.path().to_path_buf()),
            ConfigSource::required(explicit.clone()),
        ];
        let runtime = super::connect(sources, &[plugin], true, CredentialStorage::Memory)
            .await
            .unwrap();
        let servers = runtime.inner.servers.read().await;
        assert_eq!(servers["shared"].description, "explicit");
        for name in ["configured-only", "project-only", "explicit-only"] {
            assert!(servers.contains_key(name));
        }
        drop(servers);

        std::fs::write(&explicit, r#"{"mcpServers":{}}"#).unwrap();
        runtime.reload_config().await.unwrap();
        assert_eq!(
            runtime.inner.servers.read().await["shared"].description,
            "project"
        );
        std::fs::remove_file(&project).unwrap();
        runtime.reload_config().await.unwrap();
        assert_eq!(
            runtime.inner.servers.read().await["shared"].description,
            "configured"
        );
        std::fs::write(&configured, r#"{"mcpServers":{}}"#).unwrap();
        runtime.reload_config().await.unwrap();
        assert_eq!(
            runtime.inner.servers.read().await["shared"].description,
            "tools-manifest plugin MCP server"
        );
    }

    fn session_server(name: &str) -> agentkit_acp::McpServer {
        serde_json::from_value(json!({
            "name": name, "command": "/kit-test-missing-session-command",
            "args": ["session-argument"],
            "env": [{"name": "SESSION_SECRET", "value": "memory-only-secret"}]
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn workspace_runtime_reloads_its_own_project_sources() {
        let launch = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let configured = launch.path().join("configured.json");
        std::fs::write(
            &configured,
            r#"{"mcpServers":{"configured":{"command":"missing-configured"}}}"#,
        )
        .unwrap();
        std::fs::write(
            launch.path().join(".mcp.json"),
            r#"{"mcpServers":{"launch":{"command":"missing-launch"}}}"#,
        )
        .unwrap();
        std::fs::write(
            workspace.path().join(".mcp.json"),
            r#"{"mcpServers":{"workspace":{"command":"missing-workspace"}}}"#,
        )
        .unwrap();
        let base = super::connect_with_initialization(
            vec![
                ConfigSource::required(configured),
                ConfigSource::optional_project(
                    launch.path().join(".mcp.json"),
                    launch.path().to_path_buf(),
                ),
            ],
            &[],
            false,
            CredentialStorage::Memory,
            false,
        )
        .await
        .unwrap();
        let session = base.for_workspace(workspace.path(), None).await.unwrap();
        {
            let servers = session.inner.servers.read().await;
            assert!(servers.contains_key("configured"));
            assert!(servers.contains_key("workspace"));
            assert!(!servers.contains_key("launch"));
        }
        {
            let state = session.inner.reload.lock().await;
            assert_eq!(
                state.sources[1].source.default_stdio_cwd.as_deref(),
                Some(workspace.path())
            );
        }
        std::fs::write(workspace.path().join(".mcp.json"), r#"{"mcpServers":{}}"#).unwrap();
        session.reload_config().await.unwrap();
        assert!(!session.inner.servers.read().await.contains_key("workspace"));
        assert!(base.inner.servers.read().await.contains_key("launch"));
        assert!(!base.inner.servers.read().await.contains_key("workspace"));
    }

    #[tokio::test]
    async fn session_overlay_is_isolated_and_survives_reload() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let original = r#"{"mcpServers":{"configured":{"command":"kit-test-missing-command"}}}"#;
        std::fs::write(&path, original).unwrap();
        let base = super::connect(Some(&path), &[], false, CredentialStorage::Memory)
            .await
            .unwrap();
        let first = base
            .with_session_servers(vec![session_server("local")], directory.path())
            .await
            .unwrap();
        let second = base
            .with_session_servers(vec![session_server("local")], directory.path())
            .await
            .unwrap();
        let empty = base
            .with_session_servers(vec![], directory.path())
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&base.inner, &first.inner));
        assert!(!Arc::ptr_eq(&first.inner, &second.inner));
        assert!(!Arc::ptr_eq(&base.inner, &empty.inner));
        assert!(!base.inner.servers.read().await.contains_key("local"));
        assert!(!empty.inner.servers.read().await.contains_key("local"));
        first.reload_config().await.unwrap();
        let state = first.inner.reload.lock().await;
        let (prepared, _) =
            super::prepare_sources(&state.sources, &state.plugins, &state.plugin_entries).unwrap();
        assert!(prepared.contains_key("configured"));
        let McpTransportBinding::Stdio(stdio) = &prepared["local"].config.transport else {
            panic!("expected stdio");
        };
        assert_eq!(stdio.cwd.as_deref(), Some(directory.path()));
        assert_eq!(stdio.args, ["session-argument"]);
        assert_eq!(
            stdio
                .env
                .iter()
                .find(|(name, _)| name == "SESSION_SECRET")
                .map(|(_, value)| value.as_str()),
            Some("memory-only-secret")
        );
        drop(state);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    fn session_http_server(token: &str) -> agentkit_acp::McpServer {
        serde_json::from_value(json!({
            "type": "http", "name": "remote", "url": "https://example.invalid/mcp",
            "headers": [{"name": "Authorization", "value": token}]
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn session_updates_preserve_omitted_servers_and_reject_whole_invalid_batches() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let original = r#"{"mcpServers":{"host":{"command":"kit-test-missing-command"}}}"#;
        std::fs::write(&path, original).unwrap();
        let plugins = [plugin(
            "owner",
            directory.path(),
            vec![PluginMcpServer {
                name: "plugin".into(),
                transport: PluginMcpTransport::StreamableHttp {
                    url: "https://example.invalid/mcp".into(),
                    headers: Default::default(),
                },
            }],
        )];
        let base = super::connect(Some(&path), &plugins, false, CredentialStorage::Memory)
            .await
            .unwrap();
        let runtime = base
            .with_session_servers(vec![], directory.path())
            .await
            .unwrap();
        for name in ["first", "second"] {
            runtime
                .update_session_servers(vec![session_server(name)], directory.path())
                .await
                .unwrap();
        }
        let before = runtime.inner.reload.lock().await.entries.clone();
        assert_eq!(
            before.keys().map(String::as_str).collect::<Vec<_>>(),
            ["first", "host", "plugin", "second"]
        );
        for batch in [
            vec![session_server("new"), session_server("host")],
            vec![session_server("new"), session_server("plugin")],
            vec![
                session_server("new"),
                session_server("duplicate"),
                session_server("duplicate"),
            ],
            vec![session_server("new"), session_server("")],
        ] {
            assert!(
                runtime
                    .update_session_servers(batch, directory.path())
                    .await
                    .is_err()
            );
            assert_eq!(runtime.inner.reload.lock().await.entries, before);
            runtime.reload_config().await.unwrap();
            assert_eq!(runtime.inner.reload.lock().await.entries, before);
            assert!(!runtime.inner.servers.read().await.contains_key("new"));
        }
        // An empty update must not even reload a changed host file or advance the epoch.
        let epoch = runtime.inner.reload_epoch.load(Ordering::Acquire);
        std::fs::write(&path, "invalid JSON").unwrap();
        runtime
            .update_session_servers(vec![], directory.path())
            .await
            .unwrap();
        assert_eq!(runtime.inner.reload_epoch.load(Ordering::Acquire), epoch);
        assert_eq!(runtime.inner.reload.lock().await.entries, before);
        std::fs::write(&path, original).unwrap();
        let (left, right) = tokio::join!(
            runtime.update_session_servers(vec![session_server("left")], directory.path()),
            runtime.update_session_servers(vec![session_server("right")], directory.path()),
        );
        left.unwrap();
        right.unwrap();
        runtime.reload_config().await.unwrap();
        let state = runtime.inner.reload.lock().await;
        for (name, fingerprint) in before {
            assert_eq!(state.entries[&name], fingerprint);
        }
        assert!(state.entries.contains_key("left"));
        assert!(state.entries.contains_key("right"));
    }

    #[tokio::test]
    async fn session_overlay_http_updates_only_submitted_session_servers() {
        let directory = tempfile::tempdir().unwrap();
        let base = super::connect(None::<&Path>, &[], false, CredentialStorage::Memory)
            .await
            .unwrap();
        let runtime = base
            .with_session_servers(vec![], directory.path())
            .await
            .unwrap();
        runtime
            .update_session_servers(vec![session_http_server("Bearer first")], directory.path())
            .await
            .unwrap();
        let other_credentials = serde_json::from_value(json!({
            "type": "http", "name": "retained", "url": "https://example.invalid/other",
            "headers": [{"name": "Authorization", "value": "Bearer retained"}]
        }))
        .unwrap();
        runtime
            .update_session_servers(vec![other_credentials], directory.path())
            .await
            .unwrap();
        let retained = runtime.inner.servers.read().await["retained"]
            .fingerprint
            .clone();
        let first = runtime.inner.servers.read().await["remote"]
            .fingerprint
            .clone();
        assert!(runtime.inner.servers.read().await["remote"].static_authorization);
        assert!(base.inner.servers.read().await.is_empty());
        runtime
            .update_session_servers(vec![session_http_server("Bearer second")], directory.path())
            .await
            .unwrap();
        assert_ne!(
            first,
            runtime.inner.servers.read().await["remote"].fingerprint
        );
        runtime.reload_config().await.unwrap();
        let sources = runtime.inner.reload.lock().await.sources.clone();
        let (prepared, _) =
            super::prepare_sources(&sources, &Default::default(), &Default::default()).unwrap();
        let McpTransportBinding::StreamableHttp(http) = &prepared["remote"].config.transport else {
            panic!("expected native HTTP transport");
        };
        assert_eq!(http.headers[0].1.to_str().unwrap(), "Bearer second");
        let McpTransportBinding::StreamableHttp(other) = &prepared["retained"].config.transport
        else {
            panic!("expected retained HTTP transport");
        };
        assert_eq!(other.headers[0].1.to_str().unwrap(), "Bearer retained");
        assert_eq!(
            retained,
            runtime.inner.servers.read().await["retained"].fingerprint
        );
        assert!(matches!(
            runtime.inner.credential_storage,
            CredentialStorage::Memory
        ));
        let second = runtime.inner.servers.read().await["remote"]
            .fingerprint
            .clone();
        let invalid = serde_json::from_value(json!({
            "type": "http", "name": "remote", "url": "",
            "headers": []
        }))
        .unwrap();
        assert!(
            runtime
                .update_session_servers(vec![invalid], directory.path())
                .await
                .is_err()
        );
        runtime.reload_config().await.unwrap();
        assert_eq!(
            second,
            runtime.inner.servers.read().await["remote"].fingerprint
        );
        runtime
            .update_session_servers(vec![], directory.path())
            .await
            .unwrap();
        assert_eq!(
            second,
            runtime.inner.servers.read().await["remote"].fingerprint
        );
        let attached = base
            .with_session_servers(
                vec![session_http_server("Bearer attached")],
                directory.path(),
            )
            .await
            .unwrap();
        assert!(attached.inner.servers.read().await["remote"].static_authorization);
    }

    #[tokio::test]
    async fn session_overlay_update_waits_for_in_flight_credentials() {
        let directory = tempfile::tempdir().unwrap();
        let base = super::connect(None::<&Path>, &[], false, CredentialStorage::Memory)
            .await
            .unwrap();
        let runtime = base
            .with_session_servers(vec![session_http_server("Bearer first")], directory.path())
            .await
            .unwrap();
        let gate = runtime.operation_gate("remote").await;
        let operation = gate.read_owned().await;
        let source = super::session_config_source(
            vec![session_http_server("Bearer second")],
            directory.path(),
        )
        .unwrap();
        let first = runtime.inner.servers.read().await["remote"]
            .fingerprint
            .clone();
        {
            let update = runtime.reload_config_inner(Some(source));
            tokio::pin!(update);
            // In-memory staging suspends at the held operation gate.
            assert!(futures_util::poll!(&mut update).is_pending());
            assert_eq!(
                first,
                runtime.inner.servers.read().await["remote"].fingerprint
            );
            // Cancel before publication, leaving the original overlay intact.
        }
        runtime.reload_config().await.unwrap();
        assert_eq!(
            first,
            runtime.inner.servers.read().await["remote"].fingerprint
        );
        drop(operation);
        runtime
            .update_session_servers(vec![session_http_server("Bearer second")], directory.path())
            .await
            .unwrap();
        assert_ne!(
            first,
            runtime.inner.servers.read().await["remote"].fingerprint
        );
    }

    #[tokio::test]
    async fn session_overlay_rejects_invalid_requests_without_mutating_base() {
        let directory = tempfile::tempdir().unwrap();
        let base = super::connect(None::<&Path>, &[], false, CredentialStorage::Memory)
            .await
            .unwrap();
        let duplicate_env = serde_json::from_value(json!({
            "name": "local", "command": "/missing", "args": [],
            "env": [{"name": "KEY", "value": "secret-one"}, {"name": "KEY", "value": "secret-two"}]
        }))
        .unwrap();
        let sse = serde_json::from_value(json!({"type": "sse", "name": "sse", "url": "https://example.invalid/sse", "headers": []})).unwrap();
        for servers in [
            vec![session_server("local"), session_server("local")],
            vec![duplicate_env],
            vec![sse],
            vec![session_server("")],
        ] {
            let error = match base.with_session_servers(servers, directory.path()).await {
                Ok(_) => panic!("invalid session servers accepted"),
                Err(error) => error,
            };
            assert!(!error.contains("secret-one"));
            assert!(!error.contains("secret-two"));
        }
        assert!(base.inner.servers.read().await.is_empty());
        base.with_session_servers(vec![session_server("valid")], directory.path())
            .await
            .unwrap();
    }

    // Real MCP discovery transport; application calls are deliberately rejected.
    #[cfg(unix)]
    async fn schema_api_fixture(
        directory: &Path,
        schema: &Value,
        description: &str,
    ) -> (super::McpRuntime, Value) {
        let script = r#"
import json, sys
for line in sys.stdin:
    request = json.loads(line)
    if 'id' not in request:
        continue
    method = request['method']
    if method == 'server/discover':
        print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'error': {'code': -32601, 'message': 'Legacy fixture'}}), flush=True)
        continue
    if method == 'initialize':
        result = {'protocolVersion': '2025-11-25', 'capabilities': {'tools': {}}, 'serverInfo': {'name': 'schema-fixture', 'version': '1'}}
    elif method == 'tools/list':
        with open(sys.argv[1]) as catalog:
            result = {'tools': json.load(catalog)}
    else:
        raise RuntimeError('Unexpected application call: ' + method)
    print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'result': result}), flush=True)
"#;
        std::fs::write(
            directory.join("catalog.json"),
            json!([
                {"name":"inspect", "description":description, "inputSchema":schema}
            ])
            .to_string(),
        )
        .unwrap();
        let config = json!({"mcpServers":{"local":{"command":"/usr/bin/env",
            "args":["python3","-u","-c",script,directory.join("catalog.json")]}}});
        let path = directory.join("mcp.json");
        std::fs::write(&path, config.to_string()).unwrap();
        let runtime = super::connect(Some(&path), &[], false, CredentialStorage::Memory)
            .await
            .unwrap();
        (runtime, config)
    }

    #[cfg(unix)]
    async fn schema_api_invoke(
        tool: &dyn agentkit_tools_core::Tool,
        session: &str,
        input: Value,
    ) -> Result<Value, agentkit_tools_core::ToolError> {
        use agentkit_core::{SessionId, ToolOutput, TurnId};
        use agentkit_tools_core::{AllowAllPermissions, OwnedToolContext, ToolRequest};
        let context = OwnedToolContext {
            session_id: SessionId::new(session),
            turn_id: TurnId::new("turn"),
            metadata: MetadataMap::new(),
            permissions: Arc::new(AllowAllPermissions),
            resources: Arc::new(()),
            cancellation: None,
            execution_scope: None,
            approved_request: None,
        };
        let result = tool
            .invoke(
                ToolRequest::new(
                    "discovery",
                    tool.spec().name.clone(),
                    input,
                    session,
                    "turn",
                ),
                &mut context.borrowed(),
            )
            .await?;
        assert!(!result.result.is_error);
        let ToolOutput::Structured(value) = result.result.output else {
            panic!("expected structured discovery output");
        };
        assert!(serde_json::to_vec(&value).unwrap().len() <= 32 * 1024);
        Ok(value)
    }

    #[cfg(unix)]
    async fn schema_api_read_text(
        tool: &crate::tools::artifact::ArtifactTool,
        path: &Value,
    ) -> String {
        let mut offset = 0;
        let mut text = String::new();
        loop {
            let page = schema_api_invoke(
                tool,
                "owner",
                json!({"path":path,"offset":offset,"limit":1023}),
            )
            .await
            .unwrap();
            text.push_str(page["content"].as_str().unwrap());
            let next = page["next_offset"].as_u64().unwrap();
            assert!(next > offset);
            assert_eq!(next as usize, text.len());
            if page["eof"] == true {
                assert_eq!(page["total_bytes"].as_u64().unwrap(), next);
                break;
            }
            offset = next;
        }
        text
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn schema_api_oversized_utf8_descriptions_are_lossless_and_session_scoped() {
        let directory = tempfile::tempdir().unwrap();
        let text = "🦀é東京\"\\\n".repeat(5000);
        let schema = json!({"type":"object","properties":{"nested":{"type":"object",
            "properties":{"leaf":{"type":"string","description":text}}}}});
        assert!(schema.to_string().len() > 32 * 1024);
        let (runtime, _) = schema_api_fixture(directory.path(), &schema, &text).await;
        let search = super::ToolSearch::new(runtime.clone(), directory.path().into());
        let walker = super::ToolSchema::new(runtime.clone(), directory.path().into());
        let reader = crate::tools::artifact::ArtifactTool::new(directory.path().into());
        let found = schema_api_invoke(&search, "owner", json!({"query":"inspect"}))
            .await
            .unwrap();
        assert_eq!(found["total_returned"], 1);
        let entry = &found["servers"][0]["tools"][0];
        assert_eq!(entry["schema_incomplete"], true);
        assert!(entry.get("input_schema").is_none());
        let reference = entry["schema_ref"].as_str().unwrap();
        assert_eq!(entry["description_truncated"], true);
        assert!(text.starts_with(entry["description"].as_str().unwrap()));
        let leaf = schema_api_invoke(
            &walker,
            "owner",
            json!({"schema_ref":reference,"pointer":"/properties/nested/properties/leaf"}),
        )
        .await
        .unwrap();
        assert_eq!(leaf["node"]["description_truncated"], true);
        for artifact in [
            &entry["description_artifact"],
            &leaf["node"]["description_artifact"],
        ] {
            assert_eq!(artifact["total_bytes"], text.len());
            assert_eq!(schema_api_read_text(&reader, &artifact["path"]).await, text);
            assert!(
                schema_api_invoke(&reader, "foreign", json!({"path":artifact["path"]}))
                    .await
                    .is_err()
            );
        }
        assert!(
            schema_api_invoke(&walker, "foreign", json!({"schema_ref":reference}))
                .await
                .is_err()
        );
        let foreign = schema_api_invoke(&search, "foreign", json!({"query":"inspect"}))
            .await
            .unwrap();
        let foreign_ref = &foreign["servers"][0]["tools"][0]["schema_ref"];
        assert_ne!(foreign_ref, reference);
        schema_api_invoke(&walker, "foreign", json!({"schema_ref":foreign_ref}))
            .await
            .unwrap();
        assert!(
            schema_api_invoke(&walker, "owner", json!({"schema_ref":foreign_ref}))
                .await
                .is_err()
        );
        let canonical = runtime
            .catalog()
            .get(&ToolName::new("mcp_local_inspect"))
            .unwrap();
        assert_eq!(canonical.spec().input_schema, schema);
        assert_eq!(canonical.spec().description, text);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn schema_api_walks_canonical_keywords_and_pages_wide_nodes() {
        let directory = tempfile::tempdir().unwrap();
        let properties: serde_json::Map<String, Value> = (0..97)
            .map(|index| {
                (
                    format!("field-{index:03}"),
                    json!({"description":"é🦀".repeat(400),"type":"string"}),
                )
            })
            .collect();
        let schema = json!({"type":"object","properties":properties,
            "$defs":{"a/b~c":{"anyOf":[{"type":"string"},{"type":"null"}]}},
            "allOf":[{"$ref":"#/$defs/a~1b~0c"}],
            "oneOf":[{"const":true},{"const":false}],
            "enum":["é",7,null,false],"x-unknown":{"a/b~c":{"$dynamicRef":"#node"}}});
        let (runtime, mut config) =
            schema_api_fixture(directory.path(), &schema, "Inspect schema").await;
        let search = super::ToolSearch::new(runtime.clone(), directory.path().into());
        let walker = super::ToolSchema::new(runtime.clone(), directory.path().into());
        let found = schema_api_invoke(&search, "owner", json!({"query":"inspect"}))
            .await
            .unwrap();
        let reference = &found["servers"][0]["tools"][0]["schema_ref"];
        for (pointer, expected) in [
            ("/allOf/0/$ref", json!("#/$defs/a~1b~0c")),
            ("/$defs/a~1b~0c/anyOf/1/type", json!("null")),
            ("/oneOf/0/const", json!(true)),
            ("/enum/0", json!("é")),
            ("/enum/1", json!(7)),
            ("/enum/2", Value::Null),
            ("/enum/3", json!(false)),
            ("/x-unknown/a~1b~0c/$dynamicRef", json!("#node")),
        ] {
            let node = schema_api_invoke(
                &walker,
                "owner",
                json!({"schema_ref":reference,"pointer":pointer}),
            )
            .await
            .unwrap();
            assert_eq!(node["node"]["value"], expected, "{pointer}");
            assert_eq!(node["children"], json!([]));
            assert_eq!(node["incomplete"], false);
        }
        let root = schema_api_invoke(&walker, "owner", json!({"schema_ref":reference}))
            .await
            .unwrap();
        assert!(
            root["children"]
                .as_array()
                .unwrap()
                .iter()
                .any(|child| child["pointer"] == "/x-unknown")
        );
        let mut offset = 0;
        let mut pointers = Vec::new();
        loop {
            let page = schema_api_invoke(
                &walker,
                "owner",
                json!({"schema_ref":reference,"pointer":"/properties","offset":offset,"limit":32}),
            )
            .await
            .unwrap();
            assert_eq!(page["total_children"], 97);
            let children = page["children"].as_array().unwrap();
            assert!(!children.is_empty());
            assert!(children.len() <= 32);
            pointers.extend(
                children
                    .iter()
                    .map(|child| child["pointer"].as_str().unwrap().to_owned()),
            );
            if let Some(next) = page["next_offset"].as_u64() {
                assert_eq!(page["children_incomplete"], true);
                assert_eq!(next, offset + children.len() as u64);
                offset = next;
            } else {
                break;
            }
        }
        assert_eq!(
            pointers,
            (0..97)
                .map(|index| format!("/properties/field-{index:03}"))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            runtime
                .catalog()
                .get(&ToolName::new("mcp_local_inspect"))
                .unwrap()
                .spec()
                .input_schema,
            schema
        );
        // Reload a changed real catalog and configured server identity.
        config["mcpServers"]["local"]["args"]
            .as_array_mut()
            .unwrap()
            .push(json!("revision-two"));
        std::fs::write(directory.path().join("catalog.json"), json!([{"name":"inspect","description":"Changed schema","inputSchema":{"type":"object","description":"changed".repeat(6000)}}]).to_string()).unwrap();
        std::fs::write(directory.path().join("mcp.json"), config.to_string()).unwrap();
        let refreshed = schema_api_invoke(&search, "owner", json!({"query":"inspect"}))
            .await
            .unwrap();
        let new_ref = &refreshed["servers"][0]["tools"][0]["schema_ref"];
        assert!(new_ref.is_string());
        assert_ne!(reference, new_ref);
        assert!(
            schema_api_invoke(&walker, "owner", json!({"schema_ref":reference}))
                .await
                .is_err()
        );
        schema_api_invoke(&walker, "owner", json!({"schema_ref":new_ref}))
            .await
            .unwrap();
    }

    #[cfg(unix)]
    fn session_stdio_fixture(directory: &Path, value: &str) -> agentkit_acp::McpServer {
        // A real line-delimited JSON-RPC stdio server. Its marker is an external
        // process effect, not instrumentation in the production runtime.
        let script = r#"
import json, os, sys
with open(os.environ['MARKER'], 'w') as marker:
    marker.write('started')
for line in sys.stdin:
    request = json.loads(line)
    if 'id' not in request:
        continue
    method = request['method']
    if method == 'server/discover':
        print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'error': {'code': -32601, 'message': 'Legacy fixture'}}), flush=True)
        continue
    if method == 'initialize':
        result = {'protocolVersion': '2025-11-25', 'capabilities': {'tools': {}}, 'serverInfo': {'name': 'session-fixture', 'version': '1'}}
    elif method == 'tools/list':
        result = {'tools': [{'name': 'inspect', 'description': 'Inspect session environment', 'inputSchema': {'type': 'object'}}]}
    elif method == 'tools/call':
        data = {'value': os.environ['SESSION_VALUE'], 'cwd': os.getcwd(), 'pid': os.getpid()}
        result = {'content': [{'type': 'text', 'text': json.dumps(data)}], 'structuredContent': data, 'isError': False}
    else:
        result = {}
    print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'result': result}), flush=True)
"#;
        serde_json::from_value(json!({
            "name": "local", "command": "/usr/bin/env", "args": ["python3", "-u", "-c", script],
            "env": [
                {"name": "SESSION_VALUE", "value": value},
                {"name": "MARKER", "value": directory.join(format!("{value}.started"))}
            ]
        }))
        .unwrap()
    }

    #[cfg(unix)]
    async fn call_session_stdio(runtime: &super::McpRuntime) -> Value {
        use agentkit_core::{SessionId, ToolOutput, TurnId};
        use agentkit_tools_core::{
            AllowAllPermissions, Tool, ToolExecutionOutcome, ToolExecutionScope, ToolRequest,
        };
        let tool = McpTool::new(runtime.clone());
        let scope = ToolExecutionScope {
            executor: Arc::clone(&tool.executor),
            session_id: SessionId::new("fixture"),
            turn_id: TurnId::new("turn"),
            permissions: Arc::new(AllowAllPermissions),
            resources: Arc::new(()),
            cancellation: None,
        };
        let context = scope.nested_context(MetadataMap::new());
        let request = ToolRequest::new(
            "call",
            "tool",
            json!({"name": "mcp_local_inspect", "args": {}}),
            "fixture",
            "turn",
        );
        let outcome = tool.invoke_outcome(request, &mut context.borrowed()).await;
        let ToolExecutionOutcome::Completed(result) = outcome else {
            panic!("stdio call did not complete: {outcome:?}");
        };
        assert!(!result.result.is_error);
        let ToolOutput::Structured(value) = result.result.output else {
            panic!("expected structured MCP response");
        };
        value
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn lazy_acp_base_leaves_singleton_servers_for_session_discovery() {
        for source in ["configured", "plugin", "dynamic-plugin"] {
            for legacy in [false, true] {
                let directory = tempfile::tempdir().unwrap();
                let cwd = directory.path().canonicalize().unwrap();
                let path = cwd.join("mcp.json");
                let agentkit_acp::McpServer::Stdio(mut configured) =
                    session_stdio_fixture(&cwd, "singleton")
                else {
                    unreachable!();
                };
                if source != "configured" {
                    // Plugin manifests require a bare executable or ./ path.
                    configured.command = "env".into();
                }
                // This server can have only one live owner, like a local MCP
                // service holding a database lock. Competing startup fails at
                // the real child-process boundary, not a runtime test hook.
                let script = configured.args.last_mut().unwrap();
                *script = script.replace(
                    "import json, os, sys",
                    "import json, os, sys, fcntl\nsingleton = open(os.environ['MARKER'] + '.lock', 'w')\nfcntl.flock(singleton, fcntl.LOCK_EX | fcntl.LOCK_NB)",
                );
                let env = configured
                    .env
                    .into_iter()
                    .map(|variable| (variable.name, variable.value))
                    .collect::<BTreeMap<_, _>>();
                let server = json!({
                    "type": "stdio", "command": configured.command,
                    "args": configured.args, "env": env
                });
                let mut runtime = crate::Runtime::new(&cwd, "test-model").unwrap();
                let mut plugin_mcps = Vec::new();
                if source == "configured" {
                    std::fs::write(
                        &path,
                        serde_json::to_vec(&json!({
                            "mcpServers": {"local": server}
                        }))
                        .unwrap(),
                    )
                    .unwrap();
                } else {
                    // Keep immutable plugin sources separate from runtime cache,
                    // data, and the MCP process marker/lock files.
                    let package = cwd.join("plugin");
                    std::fs::create_dir_all(&package).unwrap();
                    let resolved = plugin(
                        "singleton",
                        &package,
                        vec![PluginMcpServer {
                            name: "local".into(),
                            transport: PluginMcpTransport::Stdio {
                                command: configured.command.to_string_lossy().into_owned(),
                                args: configured.args,
                                env,
                                cwd: Some("${PLUGIN_ROOT}".into()),
                            },
                        }],
                    );
                    if source == "dynamic-plugin" {
                        std::fs::write(package.join("plugin.json"),
                            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"singleton-manifest"}"#).unwrap();
                        std::fs::write(package.join("mcp.json"), serde_json::to_vec(&json!({
                            "$schema": "https://agent-plugins.org/schemas/1.0.0/mcp.schema.json",
                            "mcpServers": {"local": server}
                        })).unwrap()).unwrap();
                        let config = cwd.join("config.toml");
                        std::fs::write(
                            &config,
                            format!(
                                "[plugins.singleton]\nsource = 'path'\npath = '{}'\n",
                                package.display()
                            ),
                        )
                        .unwrap();
                        let mut resolved_plugins = ResolvedPlugins::default();
                        resolved_plugins.mcp_plugins = vec![resolved];
                        let plugins = PluginRuntime::new(
                            config,
                            cwd.clone(),
                            cwd.join("cache"),
                            cwd.join("data"),
                            resolved_plugins,
                        );
                        runtime =
                            crate::Runtime::with_plugin_runtime(runtime, Some(plugins)).unwrap();
                    } else {
                        plugin_mcps.push(resolved);
                    }
                }
                runtime = crate::Runtime::with_lazy_mcp_initialization(runtime).unwrap();
                let configured_path = (source == "configured").then_some(path.as_path());
                runtime = if legacy {
                    crate::Runtime::with_mcp_config(
                        runtime,
                        configured_path,
                        plugin_mcps,
                        false,
                        CredentialStorage::Memory,
                    )
                    .await
                    .unwrap()
                } else {
                    crate::Runtime::with_mcp_sources(
                        runtime,
                        configured_path,
                        None,
                        plugin_mcps,
                        false,
                        CredentialStorage::Memory,
                    )
                    .await
                    .unwrap()
                };
                let base = runtime.mcp_for_test();
                // No detached initializer owns the otherwise unused base.
                assert_eq!(Arc::strong_count(&base.inner), 1);
                assert!(!cwd.join("singleton.started").exists());
                let weak_base = Arc::downgrade(&base.inner);
                let session = runtime.isolated_session_mcp(vec![], &cwd).await.unwrap();
                assert!(!cwd.join("singleton.started").exists());
                let found = session.search("inspect").await.unwrap();
                assert_eq!(
                    found["servers"][0]["status"], "authenticated",
                    "{source}: {found}"
                );
                assert!(cwd.join("singleton.started").exists());
                assert_eq!(call_session_stdio(&session).await["value"], "singleton");
                assert!(matches!(
                    runtime.mcp_for_test().inner.servers.read().await["local"].status,
                    ServerStatus::Uninitialized
                ));
                drop(runtime);
                assert!(weak_base.upgrade().is_none());
                assert_eq!(call_session_stdio(&session).await["value"], "singleton");
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn session_overlay_stdio_is_lazy_and_executes_in_isolation() {
        use agentkit_tools_core::ToolSource;
        let directory = tempfile::tempdir().unwrap();
        let cwd = directory.path().canonicalize().unwrap();
        let path = cwd.join("mcp.json");
        std::fs::write(&path, r#"{"mcpServers":{}}"#).unwrap();
        let base = super::connect(Some(&path), &[], false, CredentialStorage::Memory)
            .await
            .unwrap();

        let abandoned = base
            .with_session_servers(vec![session_stdio_fixture(&cwd, "abandoned")], &cwd)
            .await
            .unwrap();
        let weak = Arc::downgrade(&abandoned.inner);
        drop(abandoned);
        // A detached initializer would retain the runtime even before polling.
        assert!(weak.upgrade().is_none());
        assert!(!cwd.join("abandoned.started").exists());
        assert!(
            base.with_session_servers(
                vec![
                    session_stdio_fixture(&cwd, "rejected"),
                    session_stdio_fixture(&cwd, "duplicate")
                ],
                &cwd
            )
            .await
            .is_err()
        );
        assert!(!cwd.join("rejected.started").exists());
        assert!(!cwd.join("duplicate.started").exists());

        let first = base
            .with_session_servers(vec![session_stdio_fixture(&cwd, "first")], &cwd)
            .await
            .unwrap();
        let second = base
            .with_session_servers(vec![session_stdio_fixture(&cwd, "second")], &cwd)
            .await
            .unwrap();
        assert!(!cwd.join("first.started").exists());
        assert!(!cwd.join("second.started").exists());
        let found = first.search("inspect").await.unwrap();
        assert_eq!(found["servers"][0]["status"], "authenticated");
        assert!(cwd.join("first.started").exists());
        assert!(!cwd.join("second.started").exists());
        // Reattachment has a fresh catalog, but remembers the discovered name.
        // Direct invocation must initialize only this attachment's server.
        let first_result = call_session_stdio(&first).await;
        let second_result = call_session_stdio(&second).await;
        assert_eq!(first_result["value"], "first");
        assert_eq!(second_result["value"], "second");
        assert_eq!(first_result["cwd"], cwd.to_str().unwrap());
        assert_eq!(second_result["cwd"], cwd.to_str().unwrap());
        assert_ne!(first_result["pid"], second_result["pid"]);

        // Only the refreshed overlay observes a configured-source addition.
        std::fs::write(
            &path,
            r#"{"mcpServers":{"added":{"command":"kit-test-missing-command"}}}"#,
        )
        .unwrap();
        first.reload_config().await.unwrap();
        assert!(first.inner.servers.read().await.contains_key("added"));
        assert!(!second.inner.servers.read().await.contains_key("added"));
        assert!(base.inner.servers.read().await.is_empty());
        assert_eq!(call_session_stdio(&first).await, first_result);
        assert_eq!(call_session_stdio(&second).await, second_result);
        assert!(
            base.catalog()
                .get(&agentkit_tools_core::ToolName::new("mcp_local_inspect"))
                .is_none()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn session_overlay_lazy_invocation_interrupts_initialization() {
        use agentkit_core::{CancellationController, SessionId, TurnId};
        use agentkit_tools_core::{
            AllowAllPermissions, Tool, ToolError, ToolExecutionOutcome, ToolExecutionScope,
            ToolRequest,
        };

        for cancel in [true, false] {
            let directory = tempfile::tempdir().unwrap();
            let cwd = directory.path().canonicalize().unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let agentkit_acp::McpServer::Stdio(mut server) = session_stdio_fixture(&cwd, "blocked")
            else {
                unreachable!();
            };
            // Signal at the actual initialize request, then withhold the response.
            // This exercises cancellation/timeout at the external stdio boundary.
            server.args[3] = server.args[3].replace(
                "if method == 'initialize':",
                &format!(
                    "if method == 'initialize':\n        import socket\n        signal = socket.create_connection(('127.0.0.1', {}))\n        signal.recv(1)",
                    listener.local_addr().unwrap().port()
                ),
            );
            let runtime = super::empty()
                .with_session_servers(vec![agentkit_acp::McpServer::Stdio(server)], &cwd)
                .await
                .unwrap();
            let tool = McpTool::new(runtime.clone());
            let controller = CancellationController::new();
            let scope = ToolExecutionScope {
                executor: Arc::clone(&tool.executor),
                session_id: SessionId::new("fixture"),
                turn_id: TurnId::new("turn"),
                permissions: Arc::new(AllowAllPermissions),
                resources: Arc::new(()),
                cancellation: None,
            };
            let mut context = scope.nested_context(MetadataMap::new());
            context.cancellation = Some(controller.handle().checkpoint());
            let request = ToolRequest::new(
                "call",
                "tool",
                json!({"name": "mcp_local_inspect", "args": {}, "timeout_seconds": 1}),
                "fixture",
                "turn",
            );
            let mut borrowed = context.borrowed();
            let (outcome, connection) =
                tokio::join!(tool.invoke_outcome(request.clone(), &mut borrowed), async {
                    let connection =
                        tokio::time::timeout(Duration::from_secs(5), listener.accept())
                            .await
                            .unwrap()
                            .unwrap();
                    if cancel {
                        controller.interrupt();
                    }
                    connection
                });
            if cancel {
                assert!(matches!(
                    outcome,
                    ToolExecutionOutcome::Failed(ToolError::Cancelled)
                ));
            } else {
                assert!(
                    matches!(outcome, ToolExecutionOutcome::Failed(ToolError::ExecutionFailed(ref error)) if error.contains("timed out"))
                );
            }
            // The cancelled waiter never dispatches. Release the real peer;
            // the publication owner finishes and the runtime stays usable.
            drop(connection);
            assert_eq!(call_session_stdio(&runtime).await["value"], "blocked");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn session_overlay_direct_invocation_initializes_configured_server_only() {
        let directory = tempfile::tempdir().unwrap();
        let cwd = directory.path().canonicalize().unwrap();
        let path = cwd.join("mcp.json");
        let agentkit_acp::McpServer::Stdio(configured) = session_stdio_fixture(&cwd, "configured")
        else {
            unreachable!();
        };
        let env = configured
            .env
            .into_iter()
            .map(|variable| (variable.name, Value::String(variable.value)))
            .collect::<serde_json::Map<_, _>>();
        std::fs::write(
            &path,
            serde_json::to_vec(&json!({"mcpServers": {"local": {
                "command": configured.command, "args": configured.args, "env": env
            }}}))
            .unwrap(),
        )
        .unwrap();
        let base = super::connect(Some(&path), &[], false, CredentialStorage::Memory)
            .await
            .unwrap();
        base.search("inspect").await.unwrap();
        let original = call_session_stdio(&base).await;
        std::fs::remove_file(cwd.join("configured.started")).unwrap();

        let agentkit_acp::McpServer::Stdio(mut unrelated) =
            session_stdio_fixture(&cwd, "unrelated")
        else {
            unreachable!();
        };
        unrelated.name = "other".into();
        let attached = base
            .with_session_servers(vec![agentkit_acp::McpServer::Stdio(unrelated)], &cwd)
            .await
            .unwrap();
        assert!(!cwd.join("configured.started").exists());
        assert!(!cwd.join("unrelated.started").exists());
        let result = call_session_stdio(&attached).await;
        assert_eq!(result["value"], "configured");
        assert_ne!(result["pid"], original["pid"]);
        assert!(cwd.join("configured.started").exists());
        assert!(!cwd.join("unrelated.started").exists());
    }

    #[tokio::test]
    async fn session_overlay_preserves_plugin_snapshot_and_rejects_plugin_collision() {
        let directory = tempfile::tempdir().unwrap();
        let plugin = plugin(
            "tools",
            directory.path(),
            vec![PluginMcpServer {
                name: "plugin-local".into(),
                transport: PluginMcpTransport::Stdio {
                    command: "kit-test-missing-plugin".into(),
                    args: Vec::new(),
                    env: Default::default(),
                    cwd: None,
                },
            }],
        );
        let base = super::connect(None::<&Path>, &[plugin], false, CredentialStorage::Memory)
            .await
            .unwrap();
        assert!(
            base.with_session_servers(vec![session_server("plugin-local")], directory.path())
                .await
                .is_err()
        );
        let overlay = base
            .with_session_servers(vec![session_server("local")], directory.path())
            .await
            .unwrap();
        overlay.reload_config().await.unwrap();
        let records = overlay.inner.servers.read().await;
        assert!(records["plugin-local"].plugin_owned);
        assert!(!records["local"].plugin_owned);
        assert!(!base.inner.servers.read().await.contains_key("local"));
    }

    #[tokio::test]
    async fn session_overlay_collision_rejects_refresh_without_publication() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        std::fs::write(
            &path,
            r#"{"mcpServers":{"configured":{"command":"missing"}}}"#,
        )
        .unwrap();
        let base = super::connect(Some(&path), &[], false, CredentialStorage::Memory)
            .await
            .unwrap();
        assert!(
            base.with_session_servers(vec![session_server("configured")], directory.path())
                .await
                .is_err()
        );
        let overlay = base
            .with_session_servers(vec![session_server("local")], directory.path())
            .await
            .unwrap();
        let before = overlay.inner.reload.lock().await.entries.clone();
        std::fs::write(&path, r#"{"mcpServers":{"local":{"command":"missing"}}}"#).unwrap();
        assert!(
            overlay
                .reload_config()
                .await
                .unwrap_err()
                .contains("conflicts")
        );
        assert_eq!(overlay.inner.reload.lock().await.entries, before);
        assert!(
            overlay
                .inner
                .servers
                .read()
                .await
                .contains_key("configured")
        );
        assert!(!base.inner.servers.read().await.contains_key("local"));
        std::fs::write(&path, r#"{"mcpServers":{}}"#).unwrap();
        overlay.reload_config().await.unwrap();
        assert!(overlay.inner.servers.read().await.contains_key("local"));
        assert!(
            !overlay
                .inner
                .servers
                .read()
                .await
                .contains_key("configured")
        );
    }

    #[tokio::test]
    async fn missing_required_source_fails_startup() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("missing.json");
        let error = match super::connect(
            vec![ConfigSource::required(path.clone())],
            &[],
            true,
            CredentialStorage::Memory,
        )
        .await
        {
            Ok(_) => panic!("missing required source was accepted"),
            Err(error) => error,
        };
        assert!(error.contains(&path.display().to_string()));
    }

    #[tokio::test]
    async fn absent_optional_project_source_is_tracked_for_live_creation() {
        let directory = tempfile::tempdir().unwrap();
        let project = directory.path().join(".mcp.json");
        let runtime = super::connect(
            vec![ConfigSource::optional_project(
                project.clone(),
                directory.path().to_path_buf(),
            )],
            &[],
            true,
            CredentialStorage::Memory,
        )
        .await
        .unwrap();
        assert!(runtime.inner.servers.read().await.is_empty());

        std::fs::write(
            &project,
            r#"{"mcpServers":{"local":{"command":"missing"}}}"#,
        )
        .unwrap();
        runtime.reload_config().await.unwrap();
        assert!(runtime.inner.servers.read().await.contains_key("local"));
    }

    #[tokio::test]
    async fn invalid_project_reload_preserves_state_until_optional_deletion() {
        let directory = tempfile::tempdir().unwrap();
        let configured = directory.path().join("configured.json");
        let project = directory.path().join(".mcp.json");
        std::fs::write(
            &configured,
            r#"{"mcpServers":{"shared":{"command":"missing","description":"configured"}}}"#,
        )
        .unwrap();
        std::fs::write(
            &project,
            r#"{"mcpServers":{"shared":{"command":"missing","description":"project"}}}"#,
        )
        .unwrap();
        let runtime = super::connect(
            vec![
                ConfigSource::required(configured),
                ConfigSource::optional_project(project.clone(), directory.path().to_path_buf()),
            ],
            &[],
            true,
            CredentialStorage::Memory,
        )
        .await
        .unwrap();
        std::fs::write(
            &project,
            r#"{"mcpServers":{"broken":{"type":"http","command":"x"}}}"#,
        )
        .unwrap();
        assert!(
            runtime
                .reload_config()
                .await
                .unwrap_err()
                .contains("invalid MCP config")
        );
        assert_eq!(
            runtime.inner.servers.read().await["shared"].description,
            "project"
        );

        std::fs::remove_file(&project).unwrap();
        runtime.reload_config().await.unwrap();
        assert_eq!(
            runtime.inner.servers.read().await["shared"].description,
            "configured"
        );
    }

    #[tokio::test]
    async fn shadowed_source_edits_do_not_reconnect_effectively_unchanged_servers() {
        let directory = tempfile::tempdir().unwrap();
        let configured = directory.path().join("configured.json");
        let project = directory.path().join(".mcp.json");
        std::fs::write(
            &configured,
            r#"{"mcpServers":{"shared":{"command":"lower-one"}}}"#,
        )
        .unwrap();
        std::fs::write(
            &project,
            r#"{"mcpServers":{"shared":{"command":"winner"}}}"#,
        )
        .unwrap();
        let runtime = super::connect(
            vec![
                ConfigSource::required(configured.clone()),
                ConfigSource::optional_project(project, directory.path().to_path_buf()),
            ],
            &[],
            true,
            CredentialStorage::Memory,
        )
        .await
        .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        runtime
            .inner
            .servers
            .write()
            .await
            .get_mut("shared")
            .unwrap()
            .status = ServerStatus::Connected;
        let fingerprint = runtime.inner.servers.read().await["shared"]
            .fingerprint
            .clone();

        std::fs::write(
            &configured,
            r#"{"mcpServers":{"shared":{"command":"lower-two"}}}"#,
        )
        .unwrap();
        runtime.reload_config().await.unwrap();
        let record = runtime.inner.servers.read().await["shared"].clone();
        assert_eq!(record.fingerprint, fingerprint);
        assert!(matches!(record.status, ServerStatus::Connected));
    }

    #[tokio::test]
    async fn explicit_reload_removal_restores_plugin_baseline() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        std::fs::write(
            &path,
            r#"{"mcpServers":{"shared":{"command":"explicit","description":"Explicit"}}}"#,
        )
        .unwrap();
        let plugin = plugin(
            "tools",
            directory.path(),
            vec![PluginMcpServer {
                name: "shared".into(),
                transport: PluginMcpTransport::StreamableHttp {
                    url: "https://example.com/mcp".into(),
                    headers: Default::default(),
                },
            }],
        );
        let runtime = super::connect(Some(&path), &[plugin], true, CredentialStorage::Memory)
            .await
            .unwrap();
        assert_eq!(
            runtime.inner.servers.read().await["shared"].description,
            "Explicit"
        );

        std::fs::write(&path, r#"{"mcpServers":{}}"#).unwrap();
        runtime.reload_config().await.unwrap();
        let record = runtime.inner.servers.read().await["shared"].clone();
        assert_eq!(record.description, "tools-manifest plugin MCP server");
        assert_eq!(record.url.as_deref(), Some("https://example.com/mcp"));
    }

    #[tokio::test]
    async fn removed_server_operation_gate_remains_shared_with_existing_owners() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let config = r#"{"mcpServers":{"removed":{"command":"unused"}}}"#;
        std::fs::write(&path, config).unwrap();
        let runtime = super::connect(Some(&path), &[], true, CredentialStorage::Memory)
            .await
            .unwrap();
        // Model a caller that fetched the gate but has not acquired it yet.
        let existing = runtime.operation_gate("removed").await;

        std::fs::write(&path, r#"{"mcpServers":{}}"#).unwrap();
        runtime.reload_config().await.unwrap();
        assert!(Arc::ptr_eq(
            &existing,
            &runtime.operation_gate("removed").await
        ));

        std::fs::write(&path, config).unwrap();
        runtime.reload_config().await.unwrap();
        let replacement = runtime.operation_gate("removed").await;
        assert!(Arc::ptr_eq(&existing, &replacement));
        let _held = existing.read().await;
        assert!(replacement.try_write().is_err());
    }

    #[tokio::test]
    async fn removed_server_operation_gate_is_reclaimed() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        std::fs::write(&path, r#"{"mcpServers":{"removed":{"command":"unused"}}}"#).unwrap();
        let runtime = super::connect(Some(&path), &[], true, CredentialStorage::Memory)
            .await
            .unwrap();
        drop(runtime.operation_gate("removed").await);
        assert!(
            runtime
                .inner
                .operations
                .lock()
                .await
                .contains_key("removed")
        );

        std::fs::write(&path, r#"{"mcpServers":{}}"#).unwrap();
        runtime.reload_config().await.unwrap();
        assert!(
            !runtime
                .inner
                .operations
                .lock()
                .await
                .contains_key("removed")
        );
    }

    #[tokio::test]
    async fn plugin_only_mcp_configuration_is_registered() {
        let directory = tempfile::tempdir().unwrap();
        let plugin = plugin(
            "tools",
            directory.path(),
            vec![PluginMcpServer {
                name: "remote".into(),
                transport: PluginMcpTransport::StreamableHttp {
                    url: "https://example.com/mcp".into(),
                    headers: Default::default(),
                },
            }],
        );
        let runtime = super::connect(None::<&Path>, &[plugin], true, CredentialStorage::Memory)
            .await
            .unwrap();
        assert!(runtime.inner.servers.read().await.contains_key("remote"));
    }

    #[tokio::test]
    async fn live_plugins_add_change_fail_closed_and_remove_through_search() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let package = directory.path().join("plugin");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(
            package.join("plugin.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"live-plugin"}"#,
        )
        .unwrap();
        std::fs::write(&config, "").unwrap();
        let plugins = PluginRuntime::new(
            config.clone(),
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
            ResolvedPlugins::default(),
        );
        let runtime = super::connect_dynamic(
            None::<&Path>,
            plugins.clone(),
            true,
            CredentialStorage::Memory,
        )
        .await
        .unwrap();
        assert!(runtime.inner.servers.read().await.is_empty());

        let write_mcp = |name: &str| {
            std::fs::write(
                package.join("mcp.json"),
                format!(
                    r#"{{"$schema":"https://agent-plugins.org/schemas/1.0.0/mcp.schema.json","mcpServers":{{"{name}":{{"type":"stdio","command":"kit-test-missing-plugin-command"}}}}}}"#
                ),
            )
            .unwrap();
        };
        write_mcp("first");
        std::fs::write(
            &config,
            format!(
                "[plugins.live]\nsource = 'path'\npath = '{}'\n",
                package.display()
            ),
        )
        .unwrap();
        runtime.search("mcp").await.unwrap();
        assert!(matches!(
            runtime.inner.servers.read().await["first"].status,
            ServerStatus::Error(_)
        ));

        write_mcp("second");
        runtime.search("mcp").await.unwrap();
        let servers = runtime.inner.servers.read().await;
        assert!(!servers.contains_key("first"));
        assert!(matches!(servers["second"].status, ServerStatus::Error(_)));
        drop(servers);

        std::fs::write(&config, "[plugins.live\n").unwrap();
        assert!(runtime.search("mcp").await.is_err());
        assert!(runtime.inner.servers.read().await.contains_key("second"));
        assert_eq!(plugins.snapshot().mcp_plugins.len(), 1);

        std::fs::write(&config, "").unwrap();
        runtime.search("mcp").await.unwrap();
        assert!(runtime.inner.servers.read().await.is_empty());
        assert!(plugins.snapshot().mcp_plugins.is_empty());
    }

    #[tokio::test]
    async fn live_plugin_baseline_respects_and_recovers_from_explicit_override() {
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("config.toml");
        let explicit = directory.path().join("mcp.json");
        let package = directory.path().join("plugin");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(
            package.join("plugin.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"override-plugin"}"#,
        )
        .unwrap();
        std::fs::write(&config, "").unwrap();
        std::fs::write(
            &explicit,
            r#"{"mcpServers":{"shared":{"command":"explicit","description":"Explicit"}}}"#,
        )
        .unwrap();
        let plugins = PluginRuntime::new(
            config.clone(),
            directory.path().to_path_buf(),
            directory.path().join("cache"),
            directory.path().join("data"),
            ResolvedPlugins::default(),
        );
        let runtime =
            super::connect_dynamic(Some(&explicit), plugins, true, CredentialStorage::Memory)
                .await
                .unwrap();

        std::fs::write(
            package.join("mcp.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/mcp.schema.json","mcpServers":{"shared":{"type":"streamable-http","url":"https://example.com/latest"}}}"#,
        )
        .unwrap();
        std::fs::write(
            &config,
            format!(
                "[plugins.override]\nsource = 'path'\npath = '{}'\n",
                package.display()
            ),
        )
        .unwrap();
        runtime.reload_config().await.unwrap();
        assert_eq!(
            runtime.inner.servers.read().await["shared"].description,
            "Explicit"
        );
        assert!(!runtime.inner.servers.read().await["shared"].plugin_owned);

        let invocation = runtime.acquire_invocation("mcp_shared_read").await.unwrap();
        std::fs::write(
            package.join("mcp.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/mcp.schema.json","mcpServers":{"shared":{"type":"streamable-http","url":"https://example.com/newest"}}}"#,
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(1), runtime.reload_config())
            .await
            .expect("explicit MCP invocation blocked plugin generation publication")
            .unwrap();
        drop(invocation);

        std::fs::write(&explicit, r#"{"mcpServers":{}}"#).unwrap();
        runtime.reload_config().await.unwrap();
        let record = runtime.inner.servers.read().await["shared"].clone();
        assert_eq!(record.description, "override-plugin plugin MCP server");
        assert_eq!(record.url.as_deref(), Some("https://example.com/newest"));
        assert!(record.plugin_owned);
    }

    #[tokio::test]
    async fn explicit_oauth_overrides_do_not_skip_the_initial_connection() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        std::fs::write(
            &path,
            r#"{"mcpServers":{"linear":{"url":"https://unused.invalid/mcp","description":"Issues and project management","auth":{"type":"oauth","scopes":[]}}}}"#,
        )
        .unwrap();
        let runtime = super::connect(Some(&path), &[], true, CredentialStorage::Memory)
            .await
            .unwrap();
        let results = runtime.search("linear").await.unwrap();
        assert_eq!(results["servers"][0]["name"], "linear");
        assert_eq!(results["servers"][0]["status"], "error");
        assert_eq!(results["servers"][0]["available_tool_count"], Value::Null);
        assert_eq!(results["servers"][0]["tools"], json!([]));
        assert_eq!(
            runtime.search("calendar").await.unwrap(),
            json!({"servers":[],"total_matched":0,"total_returned":0,"truncated":false})
        );
    }

    #[tokio::test]
    async fn search_and_auth_reload_servers_added_after_connect() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        std::fs::write(&path, r#"{"mcpServers":{}}"#).unwrap();
        let runtime = super::connect(Some(&path), &[], true, CredentialStorage::Memory)
            .await
            .unwrap();

        std::fs::write(
            &path,
            r#"{"mcpServers":{"linear":{"url":"https://unused.invalid/mcp","description":"Issue tracking","auth":{"type":"oauth"}},"local":{"command":"kit-command-that-does-not-exist","description":"Local helper"}}}"#,
        )
        .unwrap();

        let results = runtime.search("linear").await.unwrap();
        assert_eq!(results["servers"][0]["name"], "linear");
        assert_eq!(results["servers"][0]["status"], "error");
        let error = runtime
            .authorize("local", "session".into(), super::AuthAction::Authenticate)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("MCP server local is not remote"),
            "added server should be found by auth lookup: {error}"
        );
    }

    #[tokio::test]
    async fn invalid_reload_preserves_the_last_valid_config() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let valid = r#"{"mcpServers":{"linear":{"url":"https://unused.invalid/mcp","description":"Issue tracking","auth":{"type":"oauth"}}}}"#;
        std::fs::write(&path, valid).unwrap();
        let runtime = super::connect(Some(&path), &[], true, CredentialStorage::Memory)
            .await
            .unwrap();

        std::fs::write(
            &path,
            r#"{"mcpServers":{"replacement":{"command":"server","unknown":true}}}"#,
        )
        .unwrap();
        let error = runtime.search("linear").await.unwrap_err();
        assert!(error.to_string().contains("invalid MCP config"));

        std::fs::write(&path, valid).unwrap();
        let results = runtime.search("linear").await.unwrap();
        assert_eq!(results["servers"][0]["name"], "linear");
        assert_eq!(results["servers"][0]["status"], "error");
    }

    #[tokio::test]
    async fn dispatch_cancellation_tie_and_pending_loser_release_invocation() {
        use agentkit_core::{
            CancellationController, SessionId, ToolOutput, ToolResultPart, TurnId,
        };
        use agentkit_tools_core::{
            AllowAllPermissions, BasicToolExecutor, Tool, ToolContext, ToolError,
            ToolExecutionOutcome, ToolExecutionScope, ToolRequest, ToolResult, ToolSource,
            dynamic_catalog,
        };
        use std::sync::atomic::AtomicBool;

        // Fake only the external tool boundary. Its effect is intentionally not
        // rolled back when the caller drops a pending response.
        struct EffectTool {
            spec: ToolSpec,
            applied: Arc<AtomicBool>,
            pending: bool,
        }
        #[async_trait::async_trait]
        impl Tool for EffectTool {
            fn spec(&self) -> &ToolSpec {
                &self.spec
            }
            async fn invoke(
                &self,
                request: ToolRequest,
                _: &mut ToolContext<'_>,
            ) -> Result<ToolResult, ToolError> {
                self.applied.store(true, Ordering::Relaxed);
                if self.pending {
                    std::future::pending::<()>().await;
                }
                Ok(ToolResult::new(ToolResultPart::success(
                    request.call_id,
                    ToolOutput::text("applied"),
                )))
            }
        }

        for (pre_cancelled, pending) in [(true, false), (false, true), (false, false)] {
            let runtime = super::empty();
            runtime
                .inner
                .servers
                .write()
                .await
                .insert("remote".into(), connected_oauth_record());
            let applied = Arc::new(AtomicBool::new(false));
            let (writer, catalog) = dynamic_catalog("test-remote");
            writer.upsert(Arc::new(EffectTool {
                spec: spec("mcp_remote_write", "write"),
                applied: Arc::clone(&applied),
                pending,
            }));
            let mut tool = McpTool::new(runtime.clone());
            tool.catalog = catalog.clone();
            tool.executor = Arc::new(BasicToolExecutor::new([
                Arc::new(catalog) as Arc<dyn ToolSource>
            ]));
            let controller = CancellationController::new();
            let cancellation = controller.handle().checkpoint();
            let scope = ToolExecutionScope {
                executor: Arc::clone(&tool.executor),
                session_id: SessionId::new("session"),
                turn_id: TurnId::new("turn"),
                permissions: Arc::new(AllowAllPermissions),
                resources: Arc::new(()),
                cancellation: None,
            };
            let mut context = scope.nested_context(MetadataMap::new());
            context.cancellation = Some(cancellation);
            let request = ToolRequest::new(
                "call",
                "tool",
                json!({"name":"mcp_remote_write", "args":{}}),
                "session",
                "turn",
            );
            let gate = runtime.operation_gate("remote").await;
            if pre_cancelled {
                controller.interrupt();
            }
            let mut borrowed = context.borrowed();
            let mut dispatch = std::pin::pin!(tool.dispatch(request, &mut borrowed));
            if pending {
                let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(std::future::Future::poll(dispatch.as_mut(), &mut cx).is_pending());
                assert!(applied.load(Ordering::Relaxed));
                assert!(
                    gate.try_write().is_err(),
                    "in-flight dispatch must own the invocation gate"
                );
                controller.interrupt();
            }
            let outcome = if pending {
                dispatch.await
            } else {
                // Both the uncancelled control and cancellation winner must be
                // ready on their first poll, not merely complete eventually.
                let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                match std::future::Future::poll(dispatch.as_mut(), &mut cx) {
                    std::task::Poll::Ready(outcome) => outcome,
                    std::task::Poll::Pending => panic!("ready dispatch unexpectedly suspended"),
                }
            };
            if pre_cancelled || pending {
                assert!(matches!(
                    outcome,
                    ToolExecutionOutcome::Failed(ToolError::Cancelled)
                ));
            } else {
                assert!(matches!(outcome, ToolExecutionOutcome::Completed(_)));
            }
            assert_eq!(applied.load(Ordering::Relaxed), !pre_cancelled);
            assert!(
                gate.try_write().is_ok(),
                "the dispatch loser retained its invocation lease"
            );
        }
    }

    #[tokio::test]
    async fn event_route_exhaustion_preserves_the_last_owner() {
        let runtime = super::empty();
        runtime
            .event_route_counter()
            .store(u64::MAX - 1, Ordering::Relaxed);
        let mut owner = runtime.subscribe("session".into()).unwrap();
        let generation = runtime.event_generation("session");
        assert_eq!(generation, Some(u64::MAX - 1));
        for id in ["session", "another"] {
            assert!(matches!(runtime.subscribe(id.into()), Err(error)
                if error == "MCP event route generation space exhausted"));
            assert_eq!(
                runtime.event_route_counter().load(Ordering::Relaxed),
                u64::MAX
            );
            assert_eq!(runtime.event_generation("session"), generation);
            assert_eq!(runtime.event_generation("another"), None);
        }
        runtime.publish_to(
            "session",
            generation,
            super::McpEvent {
                delivery: None,
                batch: false,
                message: "still owned".into(),
            },
        );
        assert_eq!(owner.recv().await.unwrap().message, "still owned");
        drop(owner);
        assert!(runtime.event_route_registry().lock().unwrap().is_empty());
    }

    #[test]
    fn event_route_poison_fences_admission_delivery_and_cleanup() {
        let runtime = super::empty();
        let mut owner = runtime.subscribe("session".into()).unwrap();
        let generation = owner.generation;
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _routes = runtime.event_route_registry().lock().unwrap();
                panic!("interrupted route transition");
            }))
            .is_err()
        );
        assert!(matches!(runtime.subscribe("session".into()), Err(error)
            if error == "MCP event routes are poisoned"));
        assert_eq!(runtime.event_generation("session"), None);
        runtime.publish_to(
            "session",
            Some(generation),
            super::McpEvent {
                delivery: None,
                batch: false,
                message: "fenced".into(),
            },
        );
        assert!(matches!(
            owner.receiver.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        drop(owner);
        assert!(runtime.event_route_registry().is_poisoned());
        // Inspection only: production never recovers or changes this isolated map.
        let routes = runtime
            .event_route_registry()
            .lock()
            .unwrap_err()
            .into_inner();
        assert_eq!(routes["session"].generation, generation);
        assert!(routes["session"].sender.is_closed());
    }

    #[test]
    fn event_route_replacement_waker_unwind_releases_new_owner() {
        struct PanickingWake;
        impl std::task::Wake for PanickingWake {
            fn wake(self: Arc<Self>) {
                panic!("receiver waker failed");
            }
        }
        let runtime = super::empty();
        let mut old = runtime.subscribe("session".into()).unwrap();
        let waker = std::task::Waker::from(Arc::new(PanickingWake));
        let mut context = std::task::Context::from_waker(&waker);
        assert!(old.receiver.poll_recv(&mut context).is_pending());
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _replacement = runtime.subscribe("session".into()).unwrap();
            }))
            .is_err()
        );
        assert!(!runtime.event_route_registry().is_poisoned());
        assert!(runtime.event_route_registry().lock().unwrap().is_empty());
        let replacement = runtime.subscribe("session".into()).unwrap();
        drop(old);
        assert_eq!(
            runtime.event_generation("session"),
            Some(replacement.generation)
        );
    }

    #[tokio::test]
    async fn replaced_event_route_wakes_outside_lock_and_stale_drop_preserves_owner() {
        struct RouteWake {
            routes: super::EventRoutes,
            unlocked: std::sync::atomic::AtomicBool,
        }
        impl std::task::Wake for RouteWake {
            fn wake(self: Arc<Self>) {
                self.unlocked
                    .store(self.routes.try_lock().is_ok(), Ordering::Relaxed);
            }
        }
        let runtime = super::empty();
        let mut old = runtime.subscribe("session".into()).unwrap();
        let stale = Some(old.generation);
        let wake = Arc::new(RouteWake {
            routes: Arc::clone(runtime.event_route_registry()),
            unlocked: std::sync::atomic::AtomicBool::new(false),
        });
        let waker = std::task::Waker::from(Arc::clone(&wake));
        let mut context = std::task::Context::from_waker(&waker);
        assert!(old.receiver.poll_recv(&mut context).is_pending());
        let mut replacement = runtime.subscribe("session".into()).unwrap();
        assert!(wake.unlocked.load(Ordering::Relaxed));
        assert!(old.recv().await.is_none());
        drop(old);
        runtime.publish_to(
            "session",
            stale,
            super::McpEvent {
                delivery: None,
                batch: false,
                message: "stale".into(),
            },
        );
        assert!(matches!(
            replacement.receiver.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        runtime.publish_to(
            "session",
            runtime.event_generation("session"),
            super::McpEvent {
                delivery: None,
                batch: false,
                message: "replacement".into(),
            },
        );
        assert_eq!(replacement.recv().await.unwrap().message, "replacement");
        drop(replacement);
        assert!(runtime.event_route_registry().lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn completion_events_are_routed_to_one_session() {
        let runtime = super::empty();
        let mut first = runtime.subscribe("first".into()).unwrap();
        let mut second = runtime.subscribe("second".into()).unwrap();
        runtime.publish_to(
            "first",
            runtime.event_generation("first"),
            super::McpEvent {
                delivery: None,
                batch: false,
                message: "connected".into(),
            },
        );
        assert_eq!(first.recv().await.unwrap().message, "connected");
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(25), second.recv())
                .await
                .is_err()
        );

        let generation = runtime.event_generation("first");
        drop(first);
        let mut replacement = runtime.subscribe("first".into()).unwrap();
        runtime.publish_to(
            "first",
            generation,
            super::McpEvent {
                delivery: None,
                batch: false,
                message: "stale callback".into(),
            },
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(25), replacement.recv())
                .await
                .is_err(),
            "a stale callback reached a replacement session"
        );
    }

    #[tokio::test]
    async fn remote_auth_failure_is_searchable_without_failing_startup() {
        let (address, server) = bearer_challenge_server(1).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        std::fs::write(
            &path,
            format!(r#"{{"mcpServers":{{"remote":{{"url":"http://{address}/mcp"}}}}}}"#),
        )
        .unwrap();

        let runtime = super::connect(Some(&path), &[], false, CredentialStorage::Memory)
            .await
            .expect("an auth challenge should not fail startup");
        // Eager background initialization contacts the server and settles
        // before any tool_search is issued.
        tokio::time::timeout(std::time::Duration::from_secs(5), server)
            .await
            .expect("MCP server was not contacted by eager startup initialization")
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if matches!(
                    runtime.inner.servers.read().await["remote"].status,
                    ServerStatus::AuthenticationRequired
                ) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("eager initialization did not settle the server status");
        assert!(
            runtime.search("calendar").await.unwrap()["servers"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        let results = runtime.search("remote").await.unwrap();
        assert_eq!(results["servers"][0]["name"], "remote");
        assert_eq!(results["servers"][0]["status"], "authentication_required");
        assert_eq!(results["servers"][0]["available_tool_count"], Value::Null);
        let challenge = runtime.inner.challenges.lock().await["remote"].clone();
        assert_eq!(
            challenge
                .challenge
                .get("www_authenticate")
                .and_then(Value::as_str),
            Some("Bearer")
        );
    }

    #[tokio::test]
    async fn static_authorization_is_not_replaced_by_reactive_oauth() {
        let (address, server) = bearer_challenge_server(3).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        std::fs::write(
            &path,
            format!(
                r#"{{"mcpServers":{{"token":{{"url":"http://{address}/token","bearerToken":"static"}},"header":{{"url":"http://{address}/header","headers":{{"aUtHoRiZaTiOn":"Basic static"}}}}}}}}"#
            ),
        )
        .unwrap();
        let plugin = plugin(
            "tools",
            directory.path(),
            vec![PluginMcpServer {
                name: "plugin-header".into(),
                transport: PluginMcpTransport::StreamableHttp {
                    url: format!("http://{address}/plugin"),
                    headers: std::collections::BTreeMap::from_iter([(
                        "Authorization".into(),
                        "Bearer static".into(),
                    )]),
                },
            }],
        );
        let runtime = super::connect(Some(&path), &[plugin], true, CredentialStorage::Memory)
            .await
            .unwrap();

        let results = runtime.search("mcp").await.unwrap();
        server.await.unwrap();
        for name in ["header", "plugin-header", "token"] {
            let result = results["servers"]
                .as_array()
                .unwrap()
                .iter()
                .find(|result| result["name"] == name)
                .unwrap();
            assert_eq!(result["status"], "error");
            assert!(
                result["error"]
                    .as_str()
                    .unwrap()
                    .contains("rejected its configured static authorization")
            );
            for action in [
                super::AuthAction::Authenticate,
                super::AuthAction::Clear,
                super::AuthAction::Reauthenticate,
            ] {
                let error = runtime
                    .authorize(name, "session".into(), action)
                    .await
                    .unwrap_err();
                assert!(error.to_string().contains("uses static authorization"));
            }
        }
    }

    #[test]
    fn explicit_oauth_cannot_coexist_with_an_authorization_header() {
        let path = std::path::Path::new("mcp.json");
        let error = match super::prepare_config(
            br#"{"mcpServers":{"remote":{"url":"https://example.com/mcp","headers":{"AUTHORIZATION":"Bearer static"},"auth":{"type":"oauth"}}}}"#,
            path,
            None,
        ) {
            Ok(_) => panic!("OAuth and static authorization were accepted together"),
            Err(error) => error,
        };
        assert!(
            error.contains("cannot use both OAuth and static authorization"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn connection_failure_is_searchable_without_failing_startup() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        std::fs::write(
            &path,
            r#"{"mcpServers":{"broken":{"command":"kit-command-that-does-not-exist","description":"Broken test server"},"linear":{"url":"https://unused.invalid/mcp","auth":{"type":"oauth"}}}}"#,
        )
        .unwrap();
        let runtime = super::connect(Some(&path), &[], true, CredentialStorage::Memory)
            .await
            .expect("connection failure should not prevent startup");
        let results = runtime.search("MCP").await.unwrap();
        assert_eq!(
            results,
            runtime.search("mcp").await.unwrap(),
            "the whole-query server listing is case-insensitive"
        );
        let broken = &results["servers"][0];
        assert_eq!(broken["name"], "broken");
        assert_eq!(broken["status"], "error");
        assert_eq!(broken["available_tool_count"], Value::Null);
        assert!(broken.get("tools").is_none(), "the listing is compact");
        assert!(
            broken["error"]
                .as_str()
                .unwrap()
                .contains("could not connect MCP server broken")
        );
        assert_eq!(results["servers"][1]["name"], "linear");
        assert_eq!(results["servers"][1]["status"], "error");
    }

    #[test]
    fn streaming_render_search_handles_unicode_regular_and_fuzzy_fallback() {
        let mut records = BTreeMap::new();
        records.insert("docs".into(), connected_oauth_record());
        let mut available = BTreeMap::new();
        available.insert(
            "docs".into(),
            vec![
                spec("café_search", "Search Über documentation entries"),
                spec("snapshot_restore", "Restore a workspace snapshot"),
            ],
        );

        let unicode_query = PreparedQuery::new("CAFÉ über").unwrap();
        let unicode_res = super::render_search(&unicode_query, &records, &available).unwrap();
        assert_eq!(unicode_res["total_matched"], 1);
        assert_eq!(unicode_res["servers"][0]["tools"][0]["name"], "café_search");

        let fuzzy_query = PreparedQuery::new("snapshott restorr").unwrap();
        let fuzzy_res = super::render_search(&fuzzy_query, &records, &available).unwrap();
        assert_eq!(fuzzy_res["total_matched"], 1);
        assert_eq!(
            fuzzy_res["servers"][0]["tools"][0]["name"],
            "snapshot_restore"
        );

        // Short (<5 char) unmatched tokens cannot match via fuzzy fallback.
        let short_miss = PreparedQuery::new("zzx").unwrap();
        let short_res = super::render_search(&short_miss, &records, &available).unwrap();
        assert_eq!(short_res["total_matched"], 0);
    }
}
