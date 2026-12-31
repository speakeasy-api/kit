mod admission;
pub(crate) mod identity;

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};

use admission::{Delivery, PromptAdmission, PromptWait};
use agent_client_protocol::{Client, ConnectTo, Handled, v2::ConnectionTo as V2ConnectionTo};
use agentkit_acp::{
    AcpRuntimeError,
    v2::{
        AcpIntegration, AcpSessionBinding, AcpSessionHandle, AcpSessionUpdateSink,
        delivery::PendingPrompt, wire,
    },
};
use agentkit_core::{
    CancellationController, Delta, FinishReason, Item, ItemKind, Part, PartId, PartKind, SessionId,
    ToolOutput, TurnCancellation,
};
use agentkit_loop::{
    AgentEvent, LoopDriver, LoopError, LoopInterrupt, LoopObserver, LoopStep, ModelSession,
    ObservedEvent,
};
use agentkit_task_manager::{TaskEvent, TaskManagerHandle};
use async_trait::async_trait;
use futures_util::{
    FutureExt as _,
    future::{Either, select},
};
use serde_json::{Map, Value};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tracing::Instrument as _;

use crate::{
    provider::{ProviderKind, SelectableAdapter, authentication_method_id},
    runtime::{AcpDriverContext, AcpForkState, BackgroundJobs, ForkModel, Runtime},
};

use super::activity::{ExecutionOrigin, SessionActivity};
use super::model_switch;

use super::{
    AuthenticationRequiredData, CancelBackgroundRequest, CancelBackgroundResponse, ClosingSessions,
    DetachComposeRequest, DetachComposeResponse, FileSearchRequest, FileSearchResponse, ForkSource,
    SessionRegistry, skill_catalog, terminal_auth_method_specs,
};

/// Adds or updates client-owned servers without removing omitted registrations.
#[derive(
    Debug, Clone, serde::Serialize, serde::Deserialize, agent_client_protocol::JsonRpcRequest,
)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[request(method = "_kit/session/update_mcp", response = UpdateMcpResponse)]
struct UpdateMcpRequest {
    session_id: wire::SessionId,
    mcp_servers: Vec<wire::McpServer>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    meta: Option<serde_json::Map<String, Value>>,
}

#[derive(
    Debug, Clone, serde::Serialize, serde::Deserialize, agent_client_protocol::JsonRpcResponse,
)]
struct UpdateMcpResponse {}

fn client_mcp_servers(
    mcp_servers: Vec<wire::McpServer>,
) -> Result<Vec<agentkit_acp::McpServer>, AcpRuntimeError> {
    mcp_servers
        .into_iter()
        .map(|server| match server {
            wire::McpServer::Stdio(server) => Ok(agentkit_acp::McpServer::Stdio(
                agentkit_acp::McpServerStdio::new(server.name, server.command.0)
                    .args(server.args)
                    .env(
                        server
                            .env
                            .into_iter()
                            .map(|entry| agentkit_acp::EnvVariable::new(entry.name, entry.value))
                            .collect(),
                    ),
            )),
            wire::McpServer::Http(server) => Ok(agentkit_acp::McpServer::Http(
                agentkit_acp::McpServerHttp::new(server.name, server.url).headers(
                    server
                        .headers
                        .into_iter()
                        .map(|header| agentkit_acp::HttpHeader::new(header.name, header.value))
                        .collect(),
                ),
            )),
            _ => Err(AcpRuntimeError::Unsupported(
                "client MCP servers support only stdio and HTTP transports".into(),
            )),
        })
        .collect::<Result<Vec<_>, _>>()
}

const PAGE_SIZE: usize = 100;

static NEXT_THOUGHT_MESSAGE_ID: AtomicU64 = AtomicU64::new(1);

fn available_commands_update(
    session_id: wire::SessionId,
    commands: Vec<(String, String)>,
) -> wire::UpdateSessionNotification {
    wire::UpdateSessionNotification::new(
        session_id,
        wire::SessionUpdate::AvailableCommandsUpdate(wire::AvailableCommandsUpdate::new(
            commands
                .into_iter()
                .map(|(name, description)| {
                    let hint = if name == "compact" {
                        "Optional next message after compaction"
                    } else {
                        "Optional arguments"
                    };
                    let input = Some(wire::AvailableCommandInput::Text(
                        wire::TextCommandInput::new(hint),
                    ));
                    wire::AvailableCommand::Command(
                        wire::Command::new(name, description).input(input),
                    )
                })
                .collect(),
        )),
    )
}

fn sdk_error(error: AcpRuntimeError) -> agent_client_protocol::Error {
    let detail = error.to_string();
    match authentication_method_id(&detail) {
        Some(method_id) => agent_client_protocol::Error::auth_required()
            .data(AuthenticationRequiredData::new(method_id, &detail).into_value()),
        None => agent_client_protocol::Error::internal_error().data(detail),
    }
}

fn terminal_auth_methods(
    capabilities: &wire::ClientCapabilities,
    provider_available: impl Fn(ProviderKind) -> bool,
) -> Vec<wire::AuthMethod> {
    let supports_terminal_auth = capabilities
        .auth
        .as_ref()
        .and_then(|auth| auth.terminal.as_ref())
        .is_some();
    if !supports_terminal_auth {
        return Vec::new();
    }

    terminal_auth_method_specs()
        .iter()
        .filter(|method| provider_available(method.provider))
        .map(|method| {
            wire::AuthMethod::Terminal(
                wire::AuthMethodTerminal::new(method.method_id, method.name)
                    .description(method.description)
                    .args(vec![
                        "--terminal-auth-login".into(),
                        method.method_id.into(),
                    ])
                    .meta(Map::from_iter([(
                        super::AUTH_PROVIDER_META.into(),
                        Value::from(method.provider.as_str()),
                    )])),
            )
        })
        .collect()
}

#[derive(Debug)]
enum ListSessionsError {
    InvalidCursor,
    Runtime(AcpRuntimeError),
}

fn list_sessions_error(error: ListSessionsError) -> agent_client_protocol::Error {
    match error {
        ListSessionsError::InvalidCursor => {
            agent_client_protocol::Error::invalid_params().data("invalid session list cursor")
        }
        ListSessionsError::Runtime(error) => sdk_error(error),
    }
}

fn map_loop_error(session_id: &wire::SessionId, error: &LoopError) -> AcpRuntimeError {
    if matches!(error, LoopError::Cancelled) {
        AcpRuntimeError::Cancelled
    } else {
        let session_id = agentkit_acp::SessionId::new(session_id.to_string());
        super::record_acp_loop_failure(&session_id, error)
    }
}

fn loop_error_stop_reason(
    session_id: &wire::SessionId,
    error: &LoopError,
) -> Result<FinishReason, AcpRuntimeError> {
    if matches!(error, LoopError::Cancelled) {
        Ok(FinishReason::Cancelled)
    } else {
        Err(map_loop_error(session_id, error))
    }
}

#[derive(Clone)]
struct ConnectionSink(V2ConnectionTo<Client>);

#[async_trait]
impl AcpSessionUpdateSink for ConnectionSink {
    fn update(&self, notification: wire::UpdateSessionNotification) -> Result<(), AcpRuntimeError> {
        self.0
            .send_notification(notification)
            .map_err(|error| AcpRuntimeError::Sdk(error.to_string()))
    }

    async fn update_acknowledged(
        &self,
        notification: wire::UpdateSessionNotification,
    ) -> Result<(), AcpRuntimeError> {
        self.update(notification)
    }

    async fn flush(&self) -> Result<(), AcpRuntimeError> {
        Ok(())
    }
}

// All writers below manipulate only owned IDs and standard collections: no
// user callbacks, backend calls, awaits, or fallible external commits under this
// guard. Each ID is optional and each collection remains valid independently;
// pending IDs are only hints for the next synchronous notification. The part
// maps own presentation IDs, independent of durable file state. Clear/reset retire a
// generation before sending best-effort clears outside the lock. Sink failure
// does not resurrect it. Thus poison recovery preserves these local invariants,
// not a promise of atomic delivery to the remote client.
#[derive(Default)]
struct CurrentReplacementMessages {
    agent: Option<wire::MessageId>,
    thoughts: Vec<wire::MessageId>,
    thought_parts: HashMap<PartId, wire::MessageId>,
    pending_thought: Option<wire::MessageId>,
    stable_parts: HashMap<PartId, wire::MessageId>,
    pending_agent: Option<wire::MessageId>,
    replacement: Option<ReplacementGeneration>,
}

struct ReplacementGeneration {
    id: u64,
    agent: Option<wire::MessageId>,
    thought: Option<wire::MessageId>,
}

enum ReplacementMessageKind {
    Agent,
    Thought,
}

impl ReplacementGeneration {
    fn new() -> Self {
        static NEXT_REPLACEMENT_GENERATION: AtomicU64 = AtomicU64::new(1);
        Self {
            id: NEXT_REPLACEMENT_GENERATION.fetch_add(1, Ordering::Relaxed),
            agent: None,
            thought: None,
        }
    }

    fn message_id(&mut self, kind: ReplacementMessageKind) -> wire::MessageId {
        let (current, kind) = match kind {
            ReplacementMessageKind::Agent => (&mut self.agent, "agent"),
            ReplacementMessageKind::Thought => (&mut self.thought, "thought"),
        };
        current
            .get_or_insert_with(|| {
                wire::MessageId::new(format!("kit-response-replacement-{}-{kind}", self.id))
            })
            .clone()
    }
}

#[derive(Clone)]
struct ResponseReplacementSink<S> {
    inner: S,
    current: Arc<Mutex<CurrentReplacementMessages>>,
}

impl<S> ResponseReplacementSink<S> {
    fn new(inner: S) -> Self {
        Self {
            inner,
            current: Arc::new(Mutex::new(CurrentReplacementMessages::default())),
        }
    }

    // AgentKit's ACP v2 adapter groups every reasoning part between tool boundaries
    // under one message ID. Carry the current PartId across its synchronous observer-to-sink
    // call so clients can render each reasoning part as a separate thought block.
    fn prepare_content_delta(&self, delta: &Delta) {
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Delta::SetMetadata { part_id, metadata } = delta
            && let Some(id) = metadata.get(identity::KEY).and_then(Value::as_str)
        {
            current
                .stable_parts
                .insert(part_id.clone(), wire::MessageId::new(id));
        }
        if let Delta::AppendText { part_id, .. } = delta
            && let Some(id) = current.stable_parts.get(part_id).cloned()
        {
            if current.thought_parts.contains_key(part_id) {
                current.thought_parts.insert(part_id.clone(), id);
            } else {
                current.pending_agent = Some(id);
            }
        }
        current.pending_thought = match delta {
            Delta::BeginPart {
                part_id,
                kind: PartKind::Reasoning,
            } => {
                current
                    .thought_parts
                    .entry(part_id.clone())
                    .or_insert_with(|| {
                        let sequence = NEXT_THOUGHT_MESSAGE_ID.fetch_add(1, Ordering::Relaxed);
                        wire::MessageId::new(format!("kit-thought-{sequence}"))
                    });
                None
            }
            Delta::AppendText { part_id, .. } => current.thought_parts.get(part_id).cloned(),
            _ => None,
        };
    }

    fn clear_pending_thought(&self) {
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        current.pending_thought = None;
        current.pending_agent = None;
    }

    fn rewrite_and_track(&self, notification: &mut wire::UpdateSessionNotification) {
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        match &mut notification.update {
            wire::SessionUpdate::AgentMessageChunk(chunk) => {
                if let Some(id) = current.pending_agent.take() {
                    chunk.message_id = id;
                } else if let Some(replacement) = current.replacement.as_mut() {
                    chunk.message_id = replacement.message_id(ReplacementMessageKind::Agent);
                }
                current.agent = Some(chunk.message_id.clone());
            }
            wire::SessionUpdate::AgentThoughtChunk(chunk) => {
                if let Some(message_id) = current.pending_thought.take() {
                    chunk.message_id = message_id;
                } else if let Some(replacement) = current.replacement.as_mut() {
                    chunk.message_id = replacement.message_id(ReplacementMessageKind::Thought);
                }
                if current.thoughts.last() != Some(&chunk.message_id)
                    && !current.thoughts.contains(&chunk.message_id)
                {
                    current.thoughts.push(chunk.message_id.clone());
                }
            }
            _ => {}
        }
    }

    fn reset(&self) {
        *self
            .current
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = CurrentReplacementMessages::default();
    }
}

impl<S: AcpSessionUpdateSink> ResponseReplacementSink<S> {
    fn clear_current(&self, session_id: &wire::SessionId) -> Vec<Result<(), AcpRuntimeError>> {
        let (agent, thoughts) = {
            let mut current = self
                .current
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let agent = current.agent.take();
            let thoughts = std::mem::take(&mut current.thoughts);
            current.thought_parts.clear();
            current.stable_parts.clear();
            current.pending_agent = None;
            current.pending_thought = None;
            current.replacement = Some(ReplacementGeneration::new());
            (agent, thoughts)
        };
        let mut results = Vec::with_capacity(usize::from(agent.is_some()) + thoughts.len());
        if let Some(message_id) = agent {
            results.push(self.inner.update(wire::UpdateSessionNotification::new(
                session_id.clone(),
                wire::SessionUpdate::AgentMessage(
                    wire::AgentMessage::new(message_id).content(Vec::new()),
                ),
            )));
        }
        for message_id in thoughts {
            results.push(self.inner.update(wire::UpdateSessionNotification::new(
                session_id.clone(),
                wire::SessionUpdate::AgentThought(
                    wire::AgentThought::new(message_id).content(Vec::new()),
                ),
            )));
        }
        results
    }
}

// Poll alongside the actor so a title completing after Idle can refresh the
// client without racing foreground projections or synthesizing a new turn.
async fn publish_late_title_cost(
    activity: &SessionActivity,
    session_id: &wire::SessionId,
    sink: &impl AcpSessionUpdateSink,
) {
    activity.wait_for_late_title_cost().await;
    if let Some(update) = activity.session_usage().and_then(|usage| usage.v2())
        && let Err(error) = sink.update(wire::UpdateSessionNotification::new(
            session_id.clone(),
            wire::SessionUpdate::UsageUpdate(update),
        ))
    {
        tracing::debug!(%error, "failed to queue ACP v2 title cost update");
    }
}

/// Native v2 is a projection of the same session lifecycle as v1.
fn native_activity<S: AcpSessionUpdateSink + 'static>(
    session_id: wire::SessionId,
    sink: S,
) -> SessionActivity {
    SessionActivity::new(move |transition| {
        let state = if transition.active {
            wire::StateUpdate::Running(wire::RunningStateUpdate::new())
        } else {
            if let Some(update) = transition.session_usage.v2()
                && let Err(error) = sink.update(wire::UpdateSessionNotification::new(
                    session_id.clone(),
                    wire::SessionUpdate::UsageUpdate(update),
                ))
            {
                tracing::debug!(%error, "failed to queue final ACP v2 usage update");
            }
            wire::StateUpdate::Idle(
                wire::IdleStateUpdate::new()
                    .stop_reason(finish_reason_to_stop_reason(&transition.reason))
                    .usage(transition.usage.as_ref().map(super::usage::v2)),
            )
        };
        send_state(&sink, &session_id, state)
    })
}

#[async_trait]
impl<S: AcpSessionUpdateSink> AcpSessionUpdateSink for ResponseReplacementSink<S> {
    fn update(
        &self,
        mut notification: wire::UpdateSessionNotification,
    ) -> Result<(), AcpRuntimeError> {
        self.rewrite_and_track(&mut notification);
        self.inner.update(notification)
    }

    async fn update_acknowledged(
        &self,
        mut notification: wire::UpdateSessionNotification,
    ) -> Result<(), AcpRuntimeError> {
        self.rewrite_and_track(&mut notification);
        self.inner.update_acknowledged(notification).await
    }

    async fn flush(&self) -> Result<(), AcpRuntimeError> {
        self.inner.flush().await
    }
}

#[derive(Clone)]
struct ResponseReplacementObserver<S> {
    retry: super::retry_projection::Projection,
    hook_messages: Option<Arc<crate::ahp::messages::Subscription>>,
    inner: AcpIntegration,
    sink: ResponseReplacementSink<S>,
    compaction: super::compaction_projection::Projection,
    activity: SessionActivity,
    session_id: wire::SessionId,
}

impl<S: AcpSessionUpdateSink + Clone> ResponseReplacementObserver<S> {
    fn new(
        inner: AcpIntegration,
        sink: ResponseReplacementSink<S>,
        session_id: wire::SessionId,
        activity: SessionActivity,
    ) -> Self {
        Self {
            retry: super::retry_projection::Projection::default(),
            compaction: super::compaction_projection::Projection::default(),
            hook_messages: None,
            inner,
            sink,
            activity,
            session_id,
        }
    }

    fn with_hook_messages(
        mut self,
        hooks: Option<&crate::ahp::Hooks>,
        notices: super::hook_notices::HookNotices,
    ) -> Self {
        let Some(hooks) = hooks else {
            return self;
        };
        let message_sink = self.sink.inner.clone();
        let message_session = self.session_id.clone();
        self.hook_messages = Some(hooks.subscribe_messages(
            self.session_id.to_string(),
            move |level, text| {
                notices.deliver(level, text, |level, text| {
                    notify_hook_message(&message_sink, &message_session, level, text)
                })
            },
        ));
        self
    }
}

fn notify_hook_message(
    sink: &impl AcpSessionUpdateSink,
    session: &wire::SessionId,
    level: crate::ahp::messages::Level,
    text: &str,
) -> bool {
    use crate::ahp::messages::{Level, notice_parts};

    let notice = match level {
        Level::Info => wire::Notice::new(wire::NoticeSeverity::Info, text),
        Level::Warning | Level::Error => {
            let (title, description) = notice_parts(text);
            let severity = if level == Level::Warning {
                wire::NoticeSeverity::Warning
            } else {
                wire::NoticeSeverity::Error
            };
            wire::Notice::new(severity, title).description(description)
        }
    };
    let update = wire::SessionUpdate::Notice(
        notice.meta(Map::from_iter([("kit/hook".into(), Value::Bool(true))])),
    );
    sink.update(wire::UpdateSessionNotification::new(
        session.clone(),
        update,
    ))
    .is_ok()
}

impl<S: AcpSessionUpdateSink> ResponseReplacementObserver<S> {
    fn clear_current(&self) {
        for result in self.sink.clear_current(&self.session_id) {
            if let Err(error) = result {
                tracing::debug!(%error, "failed to queue ACP v2 session update");
            }
        }
    }
}

impl<S> LoopObserver for ResponseReplacementObserver<S>
where
    S: AcpSessionUpdateSink + Clone,
{
    fn handle_event(&self, event: &ObservedEvent) {
        if let Some(update) = self.retry.observe(&event.event) {
            // Notices have the same wire shape in ACP v1 and v2.
            if let Ok(update) = serde_json::to_value(update).and_then(serde_json::from_value)
                && let Err(error) = self.sink.inner.update(wire::UpdateSessionNotification::new(
                    self.session_id.clone(),
                    update,
                ))
            {
                tracing::debug!(%error, "failed to queue provider retry update");
            }
        }
        for update in self.compaction.observe(&event.event) {
            // Compaction's wire contract is identical in v1 and v2.
            let update = serde_json::to_value(update).and_then(serde_json::from_value);
            match update {
                Ok(update) => {
                    if let Err(error) = self.sink.inner.update(
                        wire::UpdateSessionNotification::new(self.session_id.clone(), update),
                    ) {
                        tracing::debug!(%error, "failed to queue compaction update");
                    }
                }
                Err(error) => tracing::debug!(%error, "failed to convert compaction update"),
            }
        }
        if matches!(&event.event, AgentEvent::ToolCallRequested(_)) {
            self.activity.tool_projection.get_or_init(|| {
                let sink = self.sink.clone();
                let session_id = self.session_id.clone();
                super::tool_projection::Subscription::start_v2(
                    event.session_id.to_string(),
                    move |update| {
                        update.v2().is_ok_and(|update| {
                            sink.update(wire::UpdateSessionNotification::new(
                                session_id.clone(),
                                update,
                            ))
                            .is_ok()
                        })
                    },
                )
            });
        }
        self.activity.observe(&event.event);
        if let AgentEvent::UsageUpdated(usage) = &event.event {
            // Context projection also supports observers used without a model adapter.
            let mut snapshot = self.activity.session_usage().unwrap_or_default();
            snapshot.update_context(usage);
            let Some(update) = snapshot.v2() else {
                return;
            };
            let notification = wire::UpdateSessionNotification::new(
                self.session_id.clone(),
                wire::SessionUpdate::UsageUpdate(update),
            );
            if let Err(error) = self.sink.update(notification) {
                tracing::debug!(%error, "failed to queue ACP v2 usage update");
            }
            return;
        }
        // A cancelled turn leaves its last streamed attempt visible. Only an explicit
        // supersession event proves that the current attempt is stale and must be cleared.
        if matches!(&event.event, AgentEvent::ResponseAttemptSuperseded) {
            self.clear_current();
            return;
        }
        if matches!(
            &event.event,
            AgentEvent::TurnStarted { .. }
                | AgentEvent::TurnFinished(_)
                | AgentEvent::ToolExecutionStarted(_)
                | AgentEvent::ToolResultReceived(_)
        ) {
            self.sink.reset();
        }
        if let AgentEvent::ContentDelta(delta) = &event.event {
            self.sink.prepare_content_delta(delta);
        }
        let title = match &event.event {
            AgentEvent::ToolCallRequested(call) => compose_title_update(call),
            _ => None,
        };
        self.inner.handle_event(event);
        if let Some(update) = title
            && let Err(error) = self.sink.update(wire::UpdateSessionNotification::new(
                self.session_id.clone(),
                update,
            ))
        {
            tracing::debug!(%error, "failed to queue ACP v2 compose title");
        }
        self.sink.clear_pending_thought();
    }
}

fn compose_title_update(call: &agentkit_core::ToolCallPart) -> Option<wire::SessionUpdate> {
    if call.name != agentkit_tool_compose::COMPOSE_TOOL_NAME {
        return None;
    }
    Some(wire::SessionUpdate::ToolCallUpdate(
        wire::ToolCallUpdate::new(wire::ToolCallId::new(call.id.to_string()))
            .title(
                super::compose_intent(call)
                    .unwrap_or("Running composed tools")
                    .to_owned(),
            )
            .name("compose".to_owned())
            .kind(wire::ToolKind::Execute),
    ))
}

enum Command {
    Fork {
        cursor_id: Option<wire::CursorId>,
        parent_context: Option<(String, String)>,
        reply: oneshot::Sender<Result<AcpForkState, AcpRuntimeError>>,
    },
    SetConfig {
        request: Box<wire::SetSessionConfigOptionRequest>,
        reply: super::ConfigReply<wire::SetSessionConfigOptionResponse>,
        cancellation: TurnCancellation,
    },
    Close {
        reply: oneshot::Sender<Result<super::SessionCloseReport, AcpRuntimeError>>,
    },
}

// A configuration request stays active from admission until its wire reply
// has been queued. Dropping a request or its actor releases the same claim.
struct PendingConfig(Arc<AtomicUsize>);

impl PendingConfig {
    fn begin(count: &Arc<AtomicUsize>) -> Self {
        count.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(count))
    }
}

impl Drop for PendingConfig {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct SessionHandle {
    prompt_keys: Arc<PromptAdmission>,
    cwd: PathBuf,
    mcp: crate::tools::mcp::McpRuntime,
    activity: SessionActivity,
    subagents: Option<crate::tools::Subagents>,
    token: u64,
    commands: mpsc::Sender<Command>,
    persistence: mpsc::Sender<super::PersistenceChange<wire::SetSessionConfigOptionResponse>>,
    pending_config: Arc<AtomicUsize>,
    integration: AcpSessionHandle,
    busy: Arc<AtomicBool>,
    background_jobs: BackgroundJobs,
    background_stop: Option<Arc<Notify>>,
    tasks: TaskManagerHandle,
}

struct AttachedSession<C = ()> {
    hook_notices: super::hook_notices::HookNotices,
    creation: C,
    session_id: wire::SessionId,
    config_options: Vec<wire::SessionConfigOption>,
    replay_updates: Vec<wire::UpdateSessionNotification>,
    activation: oneshot::Sender<()>,
    pending_cursors: Option<(PathBuf, crate::session::DurableForkCursorStore)>,
}

struct PreparedFork {
    hook_notices: super::hook_notices::HookNotices,
    response: wire::ForkSessionResponse,
    replay_updates: Vec<wire::UpdateSessionNotification>,
    activation: oneshot::Sender<()>,
    creation: crate::session::SessionObserver,
    pending_cursors: Option<(PathBuf, crate::session::DurableForkCursorStore)>,
}

fn flush_fork_cursors(pending: Option<(PathBuf, crate::session::DurableForkCursorStore)>) {
    if let Some((root, store)) = pending {
        crate::session::save_fork_cursors(&root, &store);
    }
}

impl PreparedFork {
    /// Validation and cleanup ownership precede submission. Only private,
    /// infallible publication and actor activation may follow a success response.
    fn submit<E>(
        self,
        mut send_update: impl FnMut(wire::UpdateSessionNotification) -> Result<(), E>,
        respond: impl FnOnce(
            Result<wire::ForkSessionResponse, agent_client_protocol::Error>,
        ) -> Result<(), E>,
    ) -> Result<Option<wire::SessionId>, E> {
        let creation = match self.creation.prepare_creation() {
            Ok(creation) => creation,
            Err(error) => {
                let error = self
                    .hook_notices
                    .attachment_failed(AcpRuntimeError::Loop(error));
                respond(Err(sdk_error(error)))?;
                return Ok(None);
            }
        };
        for update in self.replay_updates {
            send_update(update)?;
        }
        let session_id = self.response.session_id.clone();
        respond(Ok(self.response))?;
        creation.commit();
        flush_fork_cursors(self.pending_cursors);
        let _ = self.activation.send(());
        Ok(Some(session_id))
    }
}

struct BindingGuard {
    integration: Arc<AcpIntegration>,
    session_id: wire::SessionId,
}

impl Drop for BindingGuard {
    fn drop(&mut self) {
        let _ = self.integration.unbind_session(&self.session_id);
    }
}

struct ActorGuard {
    server: Weak<Server>,
    registry: SessionRegistry,
    session_id: wire::SessionId,
    token: u64,
    completed: watch::Sender<bool>,
}

impl Drop for ActorGuard {
    fn drop(&mut self) {
        if let Some(server) = self.server.upgrade() {
            server.remove_session(&self.session_id, self.token);
        }
        self.registry.actor_finished(self.token);
        self.completed.send_replace(true);
    }
}

#[derive(Debug)]
enum SessionPublicationError {
    AdmissionClosed,
    Commit(AcpRuntimeError),
}

// Created before the local map guard so rollback runs only after that guard is
// released, including during unwind. Registry callbacks may own arbitrary drops.
struct PublicationRollback<'a> {
    registry: &'a SessionRegistry,
    admission: &'a mut super::SessionAdmission,
    token: u64,
    actor: tokio::task::AbortHandle,
    armed: bool,
}

impl Drop for PublicationRollback<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.actor.abort();
            // Only successful insertion consumes this fresh admission. That
            // happens before notifying waiters, which can themselves unwind.
            // A rejected duplicate token still belongs to its original actor.
            if !self.admission.active {
                self.registry.remove(self.token);
            }
        }
    }
}

struct PendingSessionPublication {
    token: u64,
    interrupt: Arc<dyn Fn() + Send + Sync>,
    close: super::CloseV2Session,
    actor: tokio::task::AbortHandle,
    completed: watch::Receiver<bool>,
    session_id: wire::SessionId,
    session: SessionHandle,
}

struct SessionSetup {
    cwd: PathBuf,
    additional_directories: Vec<PathBuf>,
    mcp_servers: Vec<wire::McpServer>,
    replay_history: bool,
    replay_cursor: Option<ReplayCursor>,
    fork_cursor: Option<wire::CursorId>,
}

struct Server {
    closing: ClosingSessions,
    // Connection-local negotiated snapshot; only initialize writes it.
    form_elicitation: AtomicBool,
    runtime: Arc<Runtime>,
    integration: Arc<AcpIntegration>,
    registry: SessionRegistry,
    sessions: Mutex<HashMap<wire::SessionId, SessionHandle>>,
    catalog_pages: crate::protocols::acp::session_pagination::CatalogPages,
    file_search: Arc<Mutex<Option<crate::file_search::WorkspaceFileSearchState>>>,
    restore_permits: Arc<tokio::sync::Semaphore>,
}

impl Server {
    fn new(runtime: Arc<Runtime>, registry: SessionRegistry) -> Self {
        Self {
            form_elicitation: AtomicBool::new(false),
            runtime,
            integration: Arc::new(AcpIntegration::default()),
            registry,
            closing: ClosingSessions::default(),
            sessions: Mutex::new(HashMap::new()),
            catalog_pages: crate::protocols::acp::session_pagination::CatalogPages::default(),
            file_search: Arc::new(Mutex::new(None)),
            restore_permits: Arc::new(tokio::sync::Semaphore::new(4)),
        }
    }

    async fn search_files(&self, request: FileSearchRequest) -> Result<FileSearchResponse, String> {
        crate::file_search::search_workspace(
            Arc::clone(&self.file_search),
            self.runtime.root().to_path_buf(),
            request.query,
            request.activation,
        )
        .await
        .map(|matches| FileSearchResponse { matches })
    }

    fn login(
        &self,
        request: wire::LoginAuthRequest,
    ) -> Result<wire::LoginAuthResponse, agent_client_protocol::Error> {
        let method_id = request.method_id.0.as_ref();
        let detail = if terminal_auth_method_specs()
            .iter()
            .any(|method| method.method_id == method_id)
        {
            "terminal authentication methods must be launched as a separate agent invocation"
        } else {
            "authentication method was not advertised by this agent"
        };
        Err(
            agent_client_protocol::Error::invalid_params().data(Value::Object(Map::from_iter([
                ("detail".into(), Value::from(detail)),
                ("methodId".into(), Value::from(method_id)),
            ]))),
        )
    }

    async fn logout(self: &Arc<Self>) -> Result<wire::LogoutAuthResponse, AcpRuntimeError> {
        super::logout_authentication(Arc::clone(&self.runtime), &self.registry).await?;
        Ok(wire::LogoutAuthResponse::new())
    }

    fn publish_session<C>(
        &self,
        admission: &mut super::SessionAdmission,
        publication: PendingSessionPublication,
        commit: impl FnOnce() -> Result<C, AcpRuntimeError>,
    ) -> Result<C, SessionPublicationError> {
        if !admission.active || !Arc::ptr_eq(&admission.registry, &self.registry.inner) {
            return Err(SessionPublicationError::AdmissionClosed);
        }
        let mut rollback = PublicationRollback {
            registry: &self.registry,
            admission,
            token: publication.token,
            actor: publication.actor.clone(),
            armed: false,
        };
        // A commit can affect durable identity as well as this map. If it
        // unwinds, rollback removes/aborts the registered actor, but cannot prove
        // the external commit complete. Isolate this connection on poison rather
        // than interpreting the map's memory safety as successful publication.
        let mut sessions = self
            .sessions
            .lock()
            .map_err(|_| SessionPublicationError::Commit(AcpRuntimeError::ClientClosed))?;
        if sessions.contains_key(&publication.session_id) {
            return Err(SessionPublicationError::Commit(AcpRuntimeError::Loop(
                "ACP v2 session is already published".into(),
            )));
        }
        sessions.try_reserve(1).map_err(|error| {
            SessionPublicationError::Commit(AcpRuntimeError::Loop(error.to_string()))
        })?;
        rollback.armed = true;
        self.registry
            .register_v2(
                rollback.admission,
                publication.token,
                Arc::clone(&publication.interrupt),
                Arc::clone(&publication.close),
                publication.actor.clone(),
                publication.completed.clone(),
            )
            .map_err(|()| SessionPublicationError::AdmissionClosed)?;
        let committed = commit().map_err(SessionPublicationError::Commit)?;
        sessions.insert(publication.session_id, publication.session);
        rollback.armed = false;
        Ok(committed)
    }

    fn remove_session(&self, session_id: &wire::SessionId, token: u64) {
        // Actor cleanup must still remove its registry entry and signal
        // completion when publication isolated the connection after an unwind.
        let Ok(mut sessions) = self.sessions.lock() else {
            return;
        };
        let removed = if sessions
            .get(session_id)
            .is_some_and(|session| session.token == token)
        {
            sessions.remove(session_id)
        } else {
            None
        };
        drop(sessions);
        drop(removed);
    }

    fn initialize(
        &self,
        request: wire::InitializeRequest,
    ) -> Result<wire::InitializeResponse, AcpRuntimeError> {
        self.form_elicitation.store(
            request
                .capabilities
                .elicitation
                .as_ref()
                .is_some_and(|value| value.form.is_some()),
            Ordering::Release,
        );
        // This handler only speaks v2. Initialization must return our supported
        // version even when the requested version is unsupported; the client
        // then disconnects if it cannot speak v2. It does not switch wire schemas.
        let mut capabilities = agentkit_acp::v2::agent_capabilities();
        capabilities
            .session
            .get_or_insert_with(wire::SessionCapabilities::new)
            .prompt
            .get_or_insert_with(wire::PromptCapabilities::new)
            .delivery = Some(wire::PromptDeliveryCapabilities::new(true, true));
        capabilities
            .session
            .get_or_insert_with(wire::SessionCapabilities::new)
            .fork = Some(wire::SessionForkCapabilities::new());
        capabilities
            .session
            .get_or_insert_with(wire::SessionCapabilities::new)
            .delete = Some(wire::SessionDeleteCapabilities::new());
        capabilities
            .meta
            .get_or_insert_with(Map::new)
            .insert("kit/session/status".into(), serde_json::json!({}));
        capabilities
            .meta
            .get_or_insert_with(Map::new)
            .insert("kit/subagent/steer".into(), serde_json::json!({}));
        capabilities
            .meta
            .get_or_insert_with(Map::new)
            .insert("kit/fork/replay".into(), serde_json::json!({}));
        capabilities.meta.get_or_insert_with(Map::new).insert(
            crate::events::STORAGE_STATE_CAPABILITY.into(),
            Value::Object(Map::from_iter([(
                "method".into(),
                Value::String(crate::events::STORAGE_STATE_METHOD.into()),
            )])),
        );
        capabilities
            .session
            .get_or_insert_with(wire::SessionCapabilities::new)
            .mcp = Some(
            wire::McpCapabilities::new()
                .stdio(wire::McpStdioCapabilities::new())
                .http(wire::McpHttpCapabilities::new())
                .meta(serde_json::Map::from_iter([(
                    "kit/updateMcp".into(),
                    Value::Object(Map::from_iter([
                        (
                            "method".into(),
                            Value::String("_kit/session/update_mcp".into()),
                        ),
                        ("upsert".into(), Value::Bool(true)),
                    ])),
                )])),
        );
        Ok(wire::InitializeResponse::new(
            wire::ProtocolVersion::V2,
            wire::Implementation::new("kit", env!("CARGO_PKG_VERSION")),
        )
        .capabilities(capabilities)
        // ACP v2 requires logout wherever it advertises sign-in, so both
        // follow global logout, as with an explicit OpenRouter key.
        .auth_methods(if self.runtime.supports_global_logout() {
            terminal_auth_methods(&request.capabilities, |provider| {
                self.runtime.supports_terminal_authentication(provider)
            })
        } else {
            Vec::new()
        }))
    }

    async fn new_session(
        self: &Arc<Self>,
        request: wire::NewSessionRequest,
        connection: V2ConnectionTo<Client>,
    ) -> Result<(wire::NewSessionResponse, oneshot::Sender<()>), AcpRuntimeError> {
        Runtime::workspace_root(&request.cwd.0)?;
        let claim = self.runtime.claim_session()?;
        let attached = self
            .attach_session(
                SessionSetup {
                    cwd: request.cwd.0,
                    additional_directories: request
                        .additional_directories
                        .into_iter()
                        .map(|path| path.0)
                        .collect(),
                    mcp_servers: request.mcp_servers,
                    replay_history: false,
                    replay_cursor: None,
                    fork_cursor: None,
                },
                connection,
                claim,
                None,
                crate::runtime::SessionClaim::commit,
            )
            .await?;
        let AttachedSession {
            session_id,
            config_options,
            activation,
            pending_cursors,
            ..
        } = attached;
        flush_fork_cursors(pending_cursors);
        Ok((
            wire::NewSessionResponse::new(session_id).config_options(config_options),
            activation,
        ))
    }

    async fn resume_session(
        self: &Arc<Self>,
        request: wire::ResumeSessionRequest,
        connection: V2ConnectionTo<Client>,
    ) -> Result<
        (
            wire::ResumeSessionResponse,
            Vec<wire::UpdateSessionNotification>,
            oneshot::Sender<()>,
        ),
        AcpRuntimeError,
    > {
        let replay = request.replay_from.is_some();
        let replay_cursor = parse_replay_cursor(request.replay_from.as_ref(), &request.session_id)?;
        let root = Runtime::workspace_root(&request.cwd.0)?;
        let claim = self
            .runtime
            .claim_session_load(&request.session_id.to_string())?;
        if !claim.is_configured() {
            let _permit = Arc::clone(&self.restore_permits)
                .acquire_owned()
                .await
                .map_err(|_| AcpRuntimeError::ClientClosed)?;
            let check_root = root.clone();
            let check_id = request.session_id.to_string();
            let belongs = tokio::task::spawn_blocking(move || {
                crate::session::belongs_to_workspace(&check_root, &check_id)
            })
            .await
            .map_err(|error| AcpRuntimeError::Loop(format!("session lookup failed: {error}")))?
            .map_err(AcpRuntimeError::Loop)?;
            if !belongs {
                return Err(AcpRuntimeError::SessionNotFound(
                    request.session_id.to_string(),
                ));
            }
        }
        let attached = self
            .attach_session(
                SessionSetup {
                    cwd: root,
                    additional_directories: request
                        .additional_directories
                        .into_iter()
                        .map(|path| path.0)
                        .collect(),
                    mcp_servers: request.mcp_servers,
                    replay_history: replay,
                    replay_cursor,
                    fork_cursor: None,
                },
                connection,
                claim,
                None,
                crate::runtime::SessionClaim::commit,
            )
            .await?;
        flush_fork_cursors(attached.pending_cursors);
        Ok((
            wire::ResumeSessionResponse::new().config_options(attached.config_options),
            attached.replay_updates,
            attached.activation,
        ))
    }

    async fn list_sessions(
        &self,
        request: wire::ListSessionsRequest,
    ) -> Result<wire::ListSessionsResponse, ListSessionsError> {
        let cursor = request
            .cursor
            .as_ref()
            .map(|cursor| crate::protocols::acp::session_pagination::Cursor::parse(cursor.as_ref()))
            .transpose()
            .map_err(|_| ListSessionsError::InvalidCursor)?;
        let cwd = Runtime::workspace_root_async(
            request
                .cwd
                .as_ref()
                .map(|path| path.0.as_path())
                .unwrap_or(self.runtime.root()),
        )
        .await
        .map_err(|error| {
            if cursor.is_some() {
                ListSessionsError::InvalidCursor
            } else {
                ListSessionsError::Runtime(error)
            }
        })?;
        let page = if let Some(cursor) = cursor {
            self.catalog_pages.resume(&cwd, cursor, PAGE_SIZE)
        } else {
            let root = cwd.clone();
            let catalog = tokio::task::spawn_blocking(move || crate::session::catalog(&root))
                .await
                .map_err(|error| {
                    ListSessionsError::Runtime(AcpRuntimeError::Loop(format!(
                        "session catalog worker failed: {error}"
                    )))
                })?
                .map_err(|error| ListSessionsError::Runtime(AcpRuntimeError::Loop(error)))?;
            self.catalog_pages.start(cwd.clone(), catalog, PAGE_SIZE)
        }
        .map_err(|error| match error {
            crate::protocols::acp::session_pagination::Error::InvalidCursor => {
                ListSessionsError::InvalidCursor
            }
            crate::protocols::acp::session_pagination::Error::Unavailable => {
                ListSessionsError::Runtime(AcpRuntimeError::Loop(
                    "session catalog snapshot unavailable".into(),
                ))
            }
        })?;
        let sessions = page.entries[page.range]
            .iter()
            .map(|entry| catalog_session_info(entry, &cwd))
            .collect();
        let next = page.next.map(wire::SessionListCursor::new);
        Ok(wire::ListSessionsResponse::new(sessions).next_cursor(next))
    }

    async fn fork_session(
        self: &Arc<Self>,
        request: wire::ForkSessionRequest,
        connection: V2ConnectionTo<Client>,
    ) -> Result<PreparedFork, AcpRuntimeError> {
        let parent_context = super::fork_parent_context(request.meta.as_ref());
        let replay_history = request
            .meta
            .as_ref()
            .and_then(|meta| meta.get("kit/fork/replay"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        // Only a missing route permits a disk snapshot. A live actor's admission
        // rejection or shutdown must never fall back to stale history.
        let (forked, saved_fork_cursor) = match self.prompt_route(&request.session_id) {
            Ok((sender, _, _)) => {
                let (tx, rx) = oneshot::channel();
                sender
                    .send(Command::Fork {
                        cursor_id: request.cursor_id,
                        parent_context,
                        reply: tx,
                    })
                    .await
                    .map_err(|_| {
                        AcpRuntimeError::SessionNotFound(request.session_id.to_string())
                    })?;
                (
                    ForkSource::Live(rx.await.map_err(|_| {
                        AcpRuntimeError::SessionNotFound(request.session_id.to_string())
                    })??),
                    None,
                )
            }
            Err(AcpRuntimeError::SessionNotFound(id)) => (
                self.closing.detached_source(id, parent_context)?,
                request.cursor_id,
            ),
            Err(error) => return Err(error),
        };
        let claim = self.runtime.claim_session_fork()?;
        let attached = self
            .attach_session(
                SessionSetup {
                    replay_history,
                    replay_cursor: None,
                    fork_cursor: saved_fork_cursor,
                    cwd: request.cwd.0,
                    additional_directories: request
                        .additional_directories
                        .into_iter()
                        .map(|path| path.0)
                        .collect(),
                    mcp_servers: request.mcp_servers,
                },
                connection,
                claim,
                Some(forked),
                crate::runtime::SessionClaim::defer_fork_commit,
            )
            .await?;
        Ok(PreparedFork {
            hook_notices: attached.hook_notices,
            response: wire::ForkSessionResponse::new(attached.session_id)
                .config_options(attached.config_options),
            replay_updates: attached.replay_updates,
            activation: attached.activation,
            creation: attached.creation,
            pending_cursors: attached.pending_cursors,
        })
    }

    async fn attach_session<C>(
        self: &Arc<Self>,
        setup: SessionSetup,
        connection: V2ConnectionTo<Client>,
        claim: crate::runtime::SessionClaim,
        forked: Option<ForkSource>,
        commit: impl FnOnce(crate::runtime::SessionClaim) -> Result<C, AcpRuntimeError> + Send,
    ) -> Result<AttachedSession<C>, AcpRuntimeError> {
        let notices = super::hook_notices::HookNotices::default();
        self.prepare_session(setup, connection, claim, forked, commit, notices.clone())
            .await
            .map_err(|error| notices.attachment_failed(error))
    }

    async fn prepare_session<C>(
        self: &Arc<Self>,
        setup: SessionSetup,
        connection: V2ConnectionTo<Client>,
        mut claim: crate::runtime::SessionClaim,
        forked: Option<ForkSource>,
        commit: impl FnOnce(crate::runtime::SessionClaim) -> Result<C, AcpRuntimeError> + Send,
        notices: super::hook_notices::HookNotices,
    ) -> Result<AttachedSession<C>, AcpRuntimeError> {
        let SessionSetup {
            cwd,
            additional_directories,
            mcp_servers,
            replay_history,
            replay_cursor,
            fork_cursor,
        } = setup;
        let runtime = self.runtime.for_workspace(&cwd).await?;
        // Resolve the workspace once for both the source and destination.
        let forked = match forked {
            Some(source) => {
                let mut state = source.resolve(&runtime).await?;
                if let Some(cursor_id) = fork_cursor.as_ref() {
                    state
                        .transcript
                        .retain(|item| !model_switch::is_compact_marker(item));
                    let store = crate::session::load_fork_cursors(
                        runtime.root(),
                        &state.source_session_id,
                        state.source_incarnation.as_deref(),
                    );
                    let prefix_len =
                        resolve_issued_fork_prefix(&store, &state.transcript, cursor_id)?;
                    state.transcript.truncate(prefix_len);
                }
                Some(state)
            }
            None => None,
        };
        let cwd = runtime.root().to_path_buf();
        let additional_directories = runtime.additional_directories(&additional_directories)?;
        // Reject exhaustion before admission or any binding, driver, or actor effects.
        let token = self.registry.next_token()?;
        let mut admission = self
            .registry
            .begin_attachment()
            .map_err(|()| AcpRuntimeError::ClientClosed)?;
        let session_id = wire::SessionId::new(claim.id());
        let servers = client_mcp_servers(mcp_servers)?;
        let mcp = runtime.isolated_session_mcp(servers, &cwd).await?;
        let initializers = mcp.session_initializers();
        // Failed attachment and abrupt actor exit bypass the registry close job.
        let cancel_initializers = initializers.cancel_on_drop();
        let mcp_events = mcp
            .subscribe(session_id.to_string())
            .map_err(AcpRuntimeError::Loop)?;
        let cancellation = CancellationController::new();
        let ask_user = self.form_elicitation.load(Ordering::Acquire).then(|| {
            crate::tools::ask_user::AskUserTool::new(connection.clone(), session_id.clone())
        });
        let sink = ResponseReplacementSink::new(ConnectionSink(connection.clone()));
        let activity = native_activity(session_id.clone(), sink.clone());
        if claim.is_resuming() {
            activity.invalidate_session_cost();
        }
        let binding =
            AcpSessionBinding::new(session_id.clone(), SessionId::new(claim.id()), sink.clone())
                .cancellation(cancellation);
        let handle = self.integration.bind_session(binding)?;
        let binding = BindingGuard {
            integration: Arc::clone(&self.integration),
            session_id: session_id.clone(),
        };
        let observer = ResponseReplacementObserver::new(
            self.integration.as_ref().clone(),
            sink.clone(),
            session_id.clone(),
            activity.clone(),
        )
        .with_hook_messages(runtime.hooks(), notices.clone());
        let context = AcpDriverContext {
            activity: activity.clone(),
            ask_user,
            cwd,
            additional_directories,
            integration: Arc::new(observer),
            cancellation: handle.cancellation_handle(),
            response_attempt_replacement: true,
        };
        let driver = runtime
            .start_acp_driver_with_mcp(context, &mut claim, forked, mcp.clone())
            .await?;
        let current = driver.adapter.selection().map_err(AcpRuntimeError::Loop)?;
        let reasoning = driver
            .adapter
            .reasoning_effort()
            .map_err(AcpRuntimeError::Loop)?;
        let modes = driver
            .adapter
            .execution_modes()
            .map_err(AcpRuntimeError::Loop)?;
        let catalog = driver.adapter.model_catalog(&current).await;
        let config_options = v2_config_options_for(
            driver.adapter.reasoning_efforts(),
            &current,
            reasoning,
            modes,
            &catalog,
        );
        let model_fallback = driver.model_fallback.clone();
        let restored_context = super::usage::restored_context(
            &driver.canonical_transcript,
            &catalog,
            &current,
            driver.unattributed_usage_applies,
        );
        let canonical_transcript = driver.canonical_transcript;
        // Validate before spawning or publishing the attachment. BindingGuard and
        // the uncommitted claim release ownership on rejection.
        let mut replay_updates = if replay_history {
            partial_transcript_replay(&session_id, &canonical_transcript, replay_cursor.as_ref())?
        } else {
            Vec::new()
        };
        let metadata_observer = driver.adapter.session_observer();
        let (mut cursors, cursor_updates) = SessionCursorTracker::open(
            Some(runtime.root().to_path_buf()),
            &session_id,
            driver.session_incarnation.clone(),
            &canonical_transcript,
            &replay_updates,
        );
        if let Some(observer) = &metadata_observer {
            cursors.track_replace_generation(observer.replace_generation_counter());
            cursors.journal = crate::session::CursorJournal::attached(observer, &cursors.store);
        }
        let pending_cursors = cursors.take_dirty_snapshot();
        replay_updates.extend(cursor_updates);
        let skill_catalog = skill_catalog::SkillCatalogMonitor::new_from_snapshot(
            &driver.skills,
            driver.skill_snapshot.as_deref(),
        )
        .map(|monitor| monitor.with_mcp(driver.mcp.clone()))
        .map_err(|error| AcpRuntimeError::Loop(format!("skill catalog error: {error}")))?;
        let catalog_subscription = driver.catalog_subscription;
        let background_jobs = driver.background_jobs.clone();
        let tasks = driver.tasks.clone();
        let background_stop = driver
            .structured_completion
            .then(|| Arc::new(Notify::new()));
        let (tx, rx) = mpsc::channel(8);
        let (persistence, persistence_rx) = mpsc::channel(8);
        let busy = Arc::new(AtomicBool::new(false));
        let prompt_keys = Arc::new(PromptAdmission::new(identity::PromptKeys::restore(
            &session_id,
            &canonical_transcript,
        )));
        let actor = SessionActor {
            prompt_keys: Arc::clone(&prompt_keys),
            subagents: Some(driver.subagents.clone()),
            session_id: session_id.clone(),
            session_incarnation: driver.session_incarnation.clone(),
            runtime: Arc::clone(&runtime),
            integration: Arc::clone(&self.integration),
            handle: handle.clone(),
            busy: Arc::clone(&busy),
            binding,
            activity: activity.clone(),
            sink,
            driver: driver.driver,
            tasks: driver.tasks,
            background_jobs: background_jobs.clone(),
            background_stop: background_stop.clone(),
            skill_catalog,
            adapter: driver.adapter,
            catalog,
            cursors,
            commands: rx,
            persistence: persistence_rx,
            mcp_events,
        };
        let (activation, activated) = oneshot::channel();
        let (completed, completion) = watch::channel(false);
        let guard = ActorGuard {
            server: Arc::downgrade(self),
            registry: self.registry.clone(),
            session_id: session_id.clone(),
            token,
            completed,
        };
        let subagents = driver.subagents.clone();
        let subagent_updates = subagents.subscribe_updates(session_id.to_string(), replay_history);
        let initial_cancellation = handle.cancellation_handle().checkpoint();
        let hook_notices = notices.clone();
        let actor_task = tokio::spawn(async move {
            let _guard = guard;
            let _cancel_initializers = cancel_initializers;
            if activated.await.is_ok() {
                let sink = actor.sink.clone();
                let activity = actor.activity.clone();
                let runtime = Arc::clone(&actor.runtime);
                let session_id = actor.session_id.clone();
                if let Some((used, size)) = restored_context {
                    let _ = sink.update(wire::UpdateSessionNotification::new(
                        session_id.clone(),
                        wire::SessionUpdate::UsageUpdate(wire::UsageUpdate::new(used, size)),
                    ));
                }
                if let Some(notice) = model_fallback {
                    let _ = sink.update(wire::UpdateSessionNotification::new(
                        session_id.clone(),
                        wire::SessionUpdate::Notice(wire::Notice::new(
                            wire::NoticeSeverity::Warning,
                            notice,
                        )),
                    ));
                }
                notices.activate(|level, text| {
                    notify_hook_message(&sink.inner, &session_id, level, text)
                });
                let actor = std::pin::pin!(super::subagents::with_updates(
                    session_actor(actor, initial_cancellation),
                    {
                        let mut first = Some(subagent_updates);
                        let session_id = session_id.to_string();
                        move || {
                            first.take().or_else(|| {
                                Some(subagents.subscribe_updates(session_id.clone(), false))
                            })
                        }
                    },
                    |session_id, update| {
                        if let Some(update) = super::subagents::v2_update(update) {
                            connection.send_notification(wire::UpdateSessionNotification::new(
                                session_id, update,
                            ))?;
                        }
                        Ok(())
                    },
                ));
                let info =
                    std::pin::pin!(super::session_info::poll(metadata_observer, |metadata| {
                        sink.update(wire::UpdateSessionNotification::new(
                            session_id.clone(),
                            metadata.v2(),
                        ))
                    },));
                let polling = std::pin::pin!(skill_catalog::poll_commands_with_subscription(
                    runtime,
                    catalog_subscription,
                    |commands| {
                        let _ =
                            sink.update(available_commands_update(session_id.clone(), commands));
                    }
                ));
                // Dropping the losing future unsubscribes this session from the catalog.
                let cost = std::pin::pin!(publish_late_title_cost(&activity, &session_id, &sink));
                let session = select(actor, select(polling, info));
                if let Either::Right(((), session)) = select(session, cost).await {
                    let _ = session.await;
                }
            }
        });
        let interrupt_handle = handle.clone();
        let interrupt_background_jobs = background_jobs.clone();
        // The registry invokes this callback only for reset or shutdown. Seal
        // admission before the close job is scheduled; unlike session/cancel,
        // teardown must not allow a held explicit prompt to start a new turn.
        let interrupt = Arc::new(move || {
            interrupt_background_jobs.cancel_all();
            interrupt_handle.close();
        });
        let weak = tx.downgrade();
        let close_background_jobs = background_jobs.clone();
        let close_tasks = tasks.clone();
        let close = Arc::new(move || {
            let initializers = initializers.clone();
            let close_background_jobs = close_background_jobs.clone();
            let close_tasks = close_tasks.clone();
            let weak = weak.clone();
            Box::pin(async move {
                initializers.shutdown().await;
                super::cancel_background_jobs(&close_tasks, &close_background_jobs).await;
                let commands = weak.upgrade().ok_or(AcpRuntimeError::ClientClosed)?;
                let (reply, acknowledged) = oneshot::channel();
                commands
                    .send(Command::Close { reply })
                    .await
                    .map_err(|_| AcpRuntimeError::ClientClosed)?;
                acknowledged
                    .await
                    .map_err(|_| AcpRuntimeError::ClientClosed)?
            })
                as std::pin::Pin<
                    Box<
                        dyn std::future::Future<
                                Output = Result<super::SessionCloseReport, AcpRuntimeError>,
                            > + Send,
                    >,
                >
        });
        // Registration, durable identity commit, and local publication are one
        // critical section so logout cannot reopen admission around a dead actor.
        let publication = self.publish_session(
            &mut admission,
            PendingSessionPublication {
                token,
                interrupt,
                close,
                actor: actor_task.abort_handle(),
                completed: completion,
                session_id: session_id.clone(),
                session: SessionHandle {
                    prompt_keys,
                    cwd: runtime.root().to_path_buf(),
                    mcp,
                    activity,
                    subagents: Some(driver.subagents),
                    token,
                    commands: tx,
                    persistence,
                    pending_config: Arc::default(),
                    integration: handle,
                    busy,
                    background_jobs,
                    background_stop,
                    tasks,
                },
            },
            || commit(claim),
        );
        let creation = match publication {
            Ok(creation) => creation,
            Err(error) => {
                drop(activation);
                actor_task.abort();
                let _ = actor_task.await;
                return Err(match error {
                    SessionPublicationError::AdmissionClosed => AcpRuntimeError::ClientClosed,
                    SessionPublicationError::Commit(error) => error,
                });
            }
        };
        drop(actor_task);
        Ok(AttachedSession {
            hook_notices,
            creation,
            session_id,
            config_options,
            replay_updates,
            activation,
            pending_cursors,
        })
    }

    async fn enqueue_prompt(
        &self,
        request: wire::PromptRequest,
        cancellation: agent_client_protocol::RequestCancellation,
    ) -> Result<Either<wire::PromptResponse, PromptWait>, agent_client_protocol::Error> {
        let (pending, prompt_keys) = {
            let sessions = self
                .sessions
                .lock()
                .map_err(|_| sdk_error(AcpRuntimeError::ClientClosed))?;
            let session = sessions.get(&request.session_id).ok_or_else(|| {
                sdk_error(AcpRuntimeError::SessionNotFound(
                    request.session_id.to_string(),
                ))
            })?;
            (
                session.integration.pending_prompts(),
                Arc::clone(&session.prompt_keys),
            )
        };
        let key = request.idempotency_key.clone();
        let recorded = || key.as_ref().and_then(|key| prompt_keys.committed.get(key));
        if let Some(id) = recorded() {
            return Ok(Either::Left(wire::PromptResponse::new(id)));
        }
        let admission = prompt_keys.enqueue(&pending, request, cancellation).await;
        // The actor records a committed key before completing its claim. A
        // retry that raced completion either joined that live claim or sees
        // the committed ID here, even if the now-unneeded enqueue was rejected.
        // Dropping an extra waiter withdraws an unclaimed duplicate; the actor
        // also rechecks after claim if it got there first.
        if let Some(id) = recorded() {
            return Ok(Either::Left(wire::PromptResponse::new(id)));
        }
        admission.map(Either::Right)
    }

    async fn update_mcp(
        &self,
        request: UpdateMcpRequest,
    ) -> Result<UpdateMcpResponse, AcpRuntimeError> {
        let servers = client_mcp_servers(request.mcp_servers)?;
        // Clone the owner under the map guard; reconciliation and backend waits
        // must never hold the session registry lock or block its actor mailbox.
        let (mcp, cwd) = {
            let sessions = self
                .sessions
                .lock()
                .map_err(|_| AcpRuntimeError::ClientClosed)?;
            let session = sessions
                .get(&request.session_id)
                .ok_or_else(|| AcpRuntimeError::SessionNotFound(request.session_id.to_string()))?;
            (session.mcp.clone(), session.cwd.clone())
        };
        mcp.update_session_servers(servers, &cwd)
            .await
            .map_err(AcpRuntimeError::Loop)?;
        Ok(UpdateMcpResponse {})
    }

    fn prompt_route(
        &self,
        session_id: &wire::SessionId,
    ) -> Result<(mpsc::Sender<Command>, Arc<AtomicBool>, AcpSessionHandle), AcpRuntimeError> {
        let sessions = self
            .sessions
            .lock()
            .map_err(|_| AcpRuntimeError::ClientClosed)?;
        let session = sessions
            .get(session_id)
            .ok_or_else(|| AcpRuntimeError::SessionNotFound(session_id.to_string()))?;
        let commands = session.commands.clone();
        let busy = Arc::clone(&session.busy);
        let handle = session.integration.clone();
        Ok((commands, busy, handle))
    }

    fn dispatch_config(
        &self,
        request: wire::SetSessionConfigOptionRequest,
        reply: super::ConfigReply<wire::SetSessionConfigOptionResponse>,
    ) -> impl Future<Output = ()> + Send + 'static {
        let admitted = (|| {
            // Publication holds this lock across registry registration and commit.
            // A poisoned map cannot establish that the session lifecycle is consistent.
            let sessions = self
                .sessions
                .lock()
                .map_err(|_| sdk_error(AcpRuntimeError::ClientClosed))?;
            let session = sessions.get(&request.session_id).ok_or_else(|| {
                sdk_error(AcpRuntimeError::SessionNotFound(
                    request.session_id.to_string(),
                ))
            })?;
            Ok((
                session.commands.clone(),
                session.persistence.clone(),
                session.integration.cancellation_handle().checkpoint(),
                PendingConfig::begin(&session.pending_config),
            ))
        })();
        async move {
            let (sender, persistence, cancellation, pending) = match admitted {
                Ok(admitted) => admitted,
                Err(error) => return reply(Err(error)),
            };
            let reply: super::ConfigReply<_> = Box::new(move |result| {
                reply(result);
                drop(pending);
            });
            let prepared = async {
                if request.config_id.to_string() == super::PERSISTENT_CONFIG_ID {
                    let enabled = super::mode_enabled(request.value.as_bool())?;
                    let permit = persistence
                        .reserve_owned()
                        .await
                        .map_err(|_| sdk_error(AcpRuntimeError::ClientClosed))?;
                    return Ok(Either::Left((permit, enabled)));
                }
                let permit = sender
                    .reserve_owned()
                    .await
                    .map_err(|_| sdk_error(AcpRuntimeError::ClientClosed))?;
                Ok(Either::Right((permit, request, cancellation)))
            }
            .await;
            match prepared {
                Ok(Either::Left((permit, enabled))) => {
                    permit.send(super::PersistenceChange { enabled, reply });
                }
                Ok(Either::Right((permit, request, cancellation))) => {
                    permit.send(Command::SetConfig {
                        request: Box::new(request),
                        reply,
                        cancellation,
                    });
                }
                Err(error) => reply(Err(error)),
            }
        }
    }

    fn cancel(&self, notification: wire::CancelSessionNotification) -> Result<(), AcpRuntimeError> {
        let session = self
            .sessions
            .lock()
            .map_err(|_| AcpRuntimeError::ClientClosed)?
            .get(&notification.session_id)
            .map(|session| {
                (
                    session.integration.clone(),
                    session.background_jobs.clone(),
                    session.background_stop.clone(),
                )
            });
        if let Some((handle, background_jobs, background_stop)) = session {
            // Signal jobs synchronously; the actor escalates for this
            // interruption before admitting another structured turn.
            if background_stop.is_some() {
                background_jobs.cancel_all();
            }
            handle.interrupt();
            if let Some(stop) = background_stop {
                // One outstanding permit covers repeated Stops: the actor
                // reads the latest cancellation generation before escalating.
                stop.notify_one();
            }
        }
        Ok(())
    }

    async fn close(
        &self,
        request: wire::CloseSessionRequest,
    ) -> Result<wire::CloseSessionResponse, AcpRuntimeError> {
        self.close_or_delete(request.session_id, false).await?;
        Ok(wire::CloseSessionResponse::new())
    }

    async fn delete(
        &self,
        request: wire::DeleteSessionRequest,
    ) -> Result<wire::DeleteSessionResponse, AcpRuntimeError> {
        self.close_or_delete(request.session_id, true).await?;
        Ok(wire::DeleteSessionResponse::new())
    }

    async fn close_or_delete(
        &self,
        session_id: wire::SessionId,
        delete: bool,
    ) -> Result<(), AcpRuntimeError> {
        let closing = self.closing.begin(session_id.to_string())?;
        let owned = {
            let mut sessions = self
                .sessions
                .lock()
                .map_err(|_| AcpRuntimeError::ClientClosed)?;
            // Resolve the registered close before removing local ownership so a
            // failed lookup cannot make a live actor unreachable.
            if let Some(session) = sessions.get(&session_id) {
                let close = self.registry.session_close(session.token)?;
                Some((
                    sessions
                        .remove(&session_id)
                        .ok_or(AcpRuntimeError::ClientClosed)?,
                    close,
                ))
            } else if delete {
                None
            } else {
                return Err(AcpRuntimeError::SessionNotFound(session_id.to_string()));
            }
        };
        if let Some((session, _)) = &owned {
            session.integration.close();
        }
        let root = self.runtime.root().to_path_buf();

        // Once local ownership is removed, request cancellation cannot abandon
        // cleanup or durable deletion. No map guard crosses an await.
        let workspace_pinned = owned.is_some();
        tokio::spawn(async move {
            let _closing = closing;
            let root = if let Some((session, close)) = owned {
                let root = session.cwd.clone();
                let result = close().await;
                drop(session);
                result?.explicit_result()?;
                root
            } else {
                root
            };
            if delete {
                tokio::task::spawn_blocking(move || {
                    if workspace_pinned {
                        crate::session::delete_workspace(&root, &session_id.to_string())
                    } else {
                        crate::session::delete(&root, &session_id.to_string())
                    }
                })
                .await
                .map_err(|_| AcpRuntimeError::ClientClosed)?
                .map_err(AcpRuntimeError::Loop)?;
            }
            Ok(())
        })
        .await
        .map_err(|_| AcpRuntimeError::ClientClosed)?
    }

    async fn steer_subagent(
        &self,
        request: super::SteerSubagentRequest,
    ) -> Result<super::SteerSubagentResponse, AcpRuntimeError> {
        let subagents = self
            .sessions
            .lock()
            .map_err(|_| AcpRuntimeError::ClientClosed)?
            .get(&request.session_id.to_string().into())
            .and_then(|session| session.subagents.clone())
            .ok_or_else(|| AcpRuntimeError::SessionNotFound(request.session_id.to_string()))?;
        let receipt = subagents
            .steer_generation(&request.id, Some(request.generation), request.prompt.into())
            .await
            .map_err(|error| AcpRuntimeError::Loop(error.to_string()))?;
        Ok(super::SteerSubagentResponse { receipt })
    }

    async fn detach_compose(
        &self,
        request: DetachComposeRequest,
    ) -> Result<DetachComposeResponse, AcpRuntimeError> {
        let id = wire::SessionId::new(request.session_id.to_string());
        let (jobs, tasks) = self
            .sessions
            .lock()
            .map_err(|_| AcpRuntimeError::ClientClosed)?
            .get(&id)
            .map(|session| (session.background_jobs.clone(), session.tasks.clone()))
            .ok_or_else(|| AcpRuntimeError::SessionNotFound(id.to_string()))?;
        Ok(DetachComposeResponse {
            detached: super::detach_compose_call(&tasks, &jobs, &request.call_id).await,
        })
    }

    async fn session_status(
        &self,
        request: super::SessionStatusRequest,
    ) -> Result<super::SessionStatusResponse, AcpRuntimeError> {
        let id = wire::SessionId::new(request.session_id.clone());
        let (activity, busy, jobs, subagents, tasks, commands, pending, token) = {
            let sessions = self
                .sessions
                .lock()
                .map_err(|_| AcpRuntimeError::ClientClosed)?;
            let session = sessions
                .get(&id)
                .ok_or_else(|| AcpRuntimeError::SessionNotFound(request.session_id.clone()))?;
            (
                session.activity.clone(),
                session.busy.clone(),
                session.background_jobs.clone(),
                session.subagents.clone(),
                session.tasks.clone(),
                session.commands.clone(),
                session.integration.pending_prompts(),
                session.token,
            )
        };
        let before = activity.snapshot()?;
        let background = jobs.activity();
        let running_tasks = tasks
            .list_running()
            .await
            .iter()
            .any(|task| task.kind != agentkit_task_manager::TaskKind::Background);
        let active_subagents = subagents
            .as_ref()
            .map(|s| s.active_count())
            .transpose()
            .map_err(|e| AcpRuntimeError::Loop(e.to_string()))?
            .unwrap_or(0);
        let mut foreground_active = before.1
            || busy.load(Ordering::Acquire)
            || commands.capacity() != commands.max_capacity()
            || pending.ready().now_or_never().is_some()
            || running_tasks;
        let after = activity.snapshot()?;
        if before != after || background != jobs.activity() || commands.is_closed() {
            return Err(AcpRuntimeError::Loop(
                "session changed during status read; retry".into(),
            ));
        }
        {
            let sessions = self
                .sessions
                .lock()
                .map_err(|_| AcpRuntimeError::ClientClosed)?;
            let Some(session) = sessions.get(&id).filter(|session| session.token == token) else {
                return Err(AcpRuntimeError::SessionNotFound(request.session_id));
            };
            foreground_active |= session.pending_config.load(Ordering::Acquire) != 0;
        }
        // The observation precedes any later request; it neither reserves the
        // session nor prevents future autonomous work. No work is started here.
        Ok(super::SessionStatusResponse {
            session_id: request.session_id,
            settled: !foreground_active
                && !background.active
                && !background.unacknowledged_terminals
                && active_subagents == 0,
            foreground_active,
            background_active: background.active,
            pending_background_terminals: background.unacknowledged_terminals,
            active_subagents,
        })
    }

    fn cancel_background(
        &self,
        request: CancelBackgroundRequest,
    ) -> Result<CancelBackgroundResponse, AcpRuntimeError> {
        let id = wire::SessionId::new(request.session_id.to_string());
        let jobs = self
            .sessions
            .lock()
            .map_err(|_| AcpRuntimeError::ClientClosed)?
            .get(&id)
            .map(|session| session.background_jobs.clone())
            .ok_or_else(|| AcpRuntimeError::SessionNotFound(id.to_string()))?;
        Ok(CancelBackgroundResponse {
            cancelled: jobs.cancel(&request.call_id),
        })
    }
}

struct SessionActor<S: ModelSession> {
    prompt_keys: Arc<PromptAdmission>,
    subagents: Option<crate::tools::subagent::Subagents>,
    session_id: wire::SessionId,
    session_incarnation: Option<String>,
    runtime: Arc<Runtime>,
    integration: Arc<AcpIntegration>,
    handle: AcpSessionHandle,
    busy: Arc<AtomicBool>,
    binding: BindingGuard,
    sink: ResponseReplacementSink<ConnectionSink>,
    activity: SessionActivity,
    driver: LoopDriver<S>,
    tasks: TaskManagerHandle,
    background_jobs: BackgroundJobs,
    background_stop: Option<Arc<Notify>>,
    skill_catalog: skill_catalog::SkillCatalogMonitor,
    adapter: SelectableAdapter,
    catalog: Vec<crate::provider::ModelGroup>,
    cursors: SessionCursorTracker,
    commands: mpsc::Receiver<Command>,
    persistence: mpsc::Receiver<super::PersistenceChange<wire::SetSessionConfigOptionResponse>>,
    mcp_events: crate::tools::mcp::McpSubscription,
}

async fn session_actor<S: ModelSession + Send + 'static>(
    mut actor: SessionActor<S>,
    admitted_generation: TurnCancellation,
) {
    // Model discovery can require I/O after login. Keep it off the live
    // preference commit path and publish snapshots in actor commit order.
    let (publications, mut pending) = mpsc::channel::<ConfigPublication>(8);
    let adapter = actor.adapter.clone();
    let sink = actor.sink.clone();
    let session_id = actor.session_id.clone();
    let mut catalog: Arc<[crate::provider::ModelGroup]> = std::mem::take(&mut actor.catalog).into();
    let publish = async move {
        while let Some(publication) = pending.recv().await {
            // Preflight runs behind earlier notifications and validates against
            // exactly the catalog they advertised, even after a live login.
            if !catalog_matches_providers(&catalog, &adapter.catalog_providers()) {
                let current = match &publication {
                    ConfigPublication::Catalog { current, .. } => current,
                    ConfigPublication::Update { snapshot, .. } => &snapshot.current,
                };
                catalog = adapter.model_catalog(current).await.into();
            }
            let (snapshot, reply) = match publication {
                ConfigPublication::Catalog { reply, .. } => {
                    let _ = reply.send(Arc::clone(&catalog));
                    continue;
                }
                ConfigPublication::Update { snapshot, reply } => (snapshot, reply),
            };
            let options = v2_config_options_for(
                snapshot.efforts,
                &snapshot.current,
                snapshot.reasoning,
                snapshot.modes,
                &catalog,
            );
            if let Err(error) = sink.update(wire::UpdateSessionNotification::new(
                session_id.clone(),
                wire::SessionUpdate::ConfigOptionUpdate(wire::ConfigOptionUpdate::new(
                    options.clone(),
                )),
            )) {
                tracing::debug!(%error, "failed to queue ACP v2 config options update");
            }
            reply(Ok(wire::SetSessionConfigOptionResponse::new(options)));
        }
    };
    futures_util::future::join(
        run_session_actor(actor, admitted_generation, publications),
        publish,
    )
    .await;
}

enum ConfigPublication {
    Catalog {
        current: crate::provider::ModelSelection,
        reply: oneshot::Sender<Arc<[crate::provider::ModelGroup]>>,
    },
    Update {
        snapshot: ConfigSnapshot,
        reply: super::ConfigReply<wire::SetSessionConfigOptionResponse>,
    },
}

async fn run_session_actor<S: ModelSession + Send + 'static>(
    actor: SessionActor<S>,
    mut admitted_generation: TurnCancellation,
    publications: mpsc::Sender<ConfigPublication>,
) {
    let SessionActor {
        prompt_keys,
        subagents,
        session_id,
        session_incarnation,
        runtime,
        integration,
        handle,
        busy,
        binding,
        activity,
        sink,
        mut driver,
        tasks,
        background_jobs,
        background_stop,
        mut skill_catalog,
        adapter,
        catalog: _,
        mut cursors,
        mut commands,
        mut persistence,
        mut mcp_events,
    } = actor;
    let mut binding = Some(binding);
    let mut model_switch = model_switch::Guard::default();
    let pending = handle.pending_prompts();
    let structured_completion = background_stop.is_some();
    let mut prefer_task = false;
    let mut mcp_blocked = false;
    loop {
        let set_persistence =
            |super::PersistenceChange { enabled, reply }: super::PersistenceChange<_>| {
                // Backpressure must reject before mutating the preference.
                let Ok(permit) = publications.try_reserve() else {
                    reply(Err(model_switch::error("configuration updates pending")));
                    return;
                };
                let result = set_v2_config(&adapter, || {
                    adapter.update_execution_modes(crate::ExecutionModeOverrides {
                        persistent: Some(enabled),
                        ..Default::default()
                    })
                });
                match result {
                    Ok(snapshot) => permit.send(ConfigPublication::Update { snapshot, reply }),
                    Err(error) => reply(Err(sdk_error(error))),
                }
            };
        // Administrative commands (notably close) take precedence over another
        // turn. Prompt admission itself is synchronous in the receive handler.
        // A selected batch can race Stop before its signal is queued. Once that
        // generation is cancelled, wait for escalation before trying it again.
        let allow_mcp =
            !mcp_blocked && (!structured_completion || !admitted_generation.is_cancelled());
        let mcp = async {
            if allow_mcp && let Some(event) = mcp_events.recv().await {
                event
            } else {
                std::future::pending().await
            }
        };
        let stop = async {
            match &background_stop {
                Some(stop) => stop.notified().await,
                None => std::future::pending().await,
            }
        };
        let event = {
            let command = std::pin::pin!(super::with_persistence_changes(
                commands.recv(),
                &mut persistence,
                set_persistence,
            ));
            let stop = std::pin::pin!(stop);
            let prompt = std::pin::pin!(pending.ready());
            let mcp = std::pin::pin!(mcp);
            let task = std::pin::pin!(tasks.next_event());
            let autonomous = std::pin::pin!(super::select_autonomous(mcp, task, &mut prefer_task));
            let work = select(prompt, autonomous);
            match select(command, select(stop, work)).await {
                Either::Left((command, _)) => Some(Either::Left(command)),
                Either::Right((Either::Left(((), _)), _)) => {
                    admitted_generation = handle.cancellation_handle().checkpoint();
                    super::cancel_background_jobs(&tasks, &background_jobs).await;
                    mcp_blocked = false;
                    continue;
                }
                Either::Right((Either::Right((Either::Left(((), _)), _)), _)) => None,
                Either::Right((Either::Right((Either::Right((work, _)), _)), _)) => {
                    Some(Either::Right(work))
                }
            }
        };
        if !matches!(&event, Some(Either::Right(Either::Left(_)))) {
            mcp_blocked = false;
        }
        // A Stop racing event selection must also fence prompt preparation
        // and autonomous work. Advance the admitted generation only when selecting
        // escalation above; otherwise the actor can start work ahead of Stop.
        let turn_checkpoint = || {
            if structured_completion {
                admitted_generation.clone()
            } else {
                handle.cancellation_handle().checkpoint()
            }
        };
        let Some(event) = event else {
            let cancellation = turn_checkpoint();
            busy.store(true, Ordering::Release);
            let work = prepare_prompt(
                TurnContext {
                    session_id: &session_id,
                    integration: &integration,
                    handle: &handle,
                    sink: &sink,
                    activity: &activity,
                },
                PromptPreparation {
                    adapter: Some(&adapter),
                    prompt_keys: &prompt_keys,
                    runtime: &runtime,
                    skill_catalog: &mut skill_catalog,
                    tasks: &tasks,
                    background_jobs: &background_jobs,
                    structured_completion,
                },
                &mut driver,
                &mut cursors,
                cancellation,
            );
            let result =
                super::with_persistence_changes(Box::pin(work), &mut persistence, set_persistence)
                    .await;
            busy.store(false, Ordering::Release);
            if let Err(error) = result {
                tracing::debug!(%session_id, %error, "ACP v2 prompt failed");
            }
            if let Some(hooks) = runtime.hooks() {
                hooks.drain_turn_events(&session_id.to_string()).await;
            }
            continue;
        };
        match event {
            Either::Left(command) => match command {
                Some(Command::SetConfig {
                    request,
                    reply,
                    cancellation,
                }) => {
                    let request = *request;
                    let span = crate::telemetry::incoming::operation(request.meta.as_ref());
                    let model_change = request.config_id.to_string() == super::MODEL_CONFIG_ID;
                    let result = async {
                        if cancellation.is_cancelled() {
                            return Err(model_switch::error("model change cancelled"));
                        }
                        let current = adapter
                            .selection()
                            .map_err(|error| model_switch::error(&error))?;
                        let (tx, rx) = oneshot::channel();
                        publications
                            .send(ConfigPublication::Catalog { current, reply: tx })
                            .await
                            .map_err(|_| sdk_error(AcpRuntimeError::ClientClosed))?;
                        let catalog = rx
                            .await
                            .map_err(|_| sdk_error(AcpRuntimeError::ClientClosed))?;
                        let (target, commit) = super::preflight_config(
                            &adapter,
                            &catalog,
                            &request.config_id.to_string(),
                            request.value.as_id().map(|id| id.to_string()),
                            request.value.as_bool(),
                            &cancellation,
                        )
                        .await?;
                        if let Some(target_selection) = target {
                            let decision = model_switch.check(
                                (
                                    &adapter
                                        .selection()
                                        .map_err(|error| model_switch::error(&error))?,
                                    cancellation.generation(),
                                ),
                                target_selection.clone(),
                                &catalog,
                                driver.snapshot().transcript,
                                request
                                    .meta
                                    .as_ref()
                                    .and_then(|meta| meta.get(model_switch::META)),
                            )?;
                            if decision == model_switch::Decision::Compact {
                                if cancellation.is_cancelled() {
                                    return Err(model_switch::error("model change cancelled"));
                                }
                                busy.store(true, Ordering::Release);
                                let compacted = compact_for_switch(
                                    TurnContext {
                                        session_id: &session_id,
                                        integration: &integration,
                                        handle: &handle,
                                        sink: &sink,
                                        activity: &activity,
                                    },
                                    &mut driver,
                                    &mut cursors,
                                    cancellation.clone(),
                                )
                                .await;
                                busy.store(false, Ordering::Release);
                                compacted?;
                                super::recheck_compacted_target(
                                    &adapter,
                                    &catalog,
                                    &target_selection,
                                    &cancellation,
                                )
                                .await?;
                            }
                        }
                        if cancellation.is_cancelled() {
                            return Err(model_switch::error("model change cancelled"));
                        }
                        let snapshot = set_v2_config(&adapter, commit).map_err(sdk_error)?;
                        Ok((snapshot, catalog))
                    }
                    .instrument(span)
                    .await;
                    if let Ok((_, catalog)) = &result
                        && model_change
                        && let Ok(selection) = adapter.selection()
                        && let Some((used, size)) = super::usage::restored_context(
                            &driver.snapshot().transcript,
                            catalog,
                            &selection,
                            false,
                        )
                        && let Err(error) = sink.update(wire::UpdateSessionNotification::new(
                            session_id.clone(),
                            wire::SessionUpdate::UsageUpdate(wire::UsageUpdate::new(used, size)),
                        ))
                    {
                        tracing::debug!(%error, "failed to queue ACP v2 usage update");
                    }
                    match result {
                        Ok((snapshot, _)) => {
                            let _ = publications
                                .send(ConfigPublication::Update { snapshot, reply })
                                .await;
                        }
                        Err(error) => reply(Err(error)),
                    }
                }
                Some(Command::Fork {
                    cursor_id,
                    parent_context,
                    reply,
                }) => {
                    let result = (|| {
                        activity.check_prompt_admission()?;
                        let foreground = activity.snapshot()?;
                        let background = background_jobs.activity();
                        let active_children = subagents
                            .as_ref()
                            .map(|s| s.active_count())
                            .transpose()
                            .map_err(|e| AcpRuntimeError::Loop(e.to_string()))?
                            .unwrap_or(0);
                        if background.active
                            || background.unacknowledged_terminals
                            || active_children != 0
                        {
                            return Err(AcpRuntimeError::Loop(
                                "session must be settled before snapshot".into(),
                            ));
                        }
                        let mut transcript = driver.snapshot().transcript;
                        transcript.retain(|item| !model_switch::is_compact_marker(item));
                        if let Some(cursor_id) = cursor_id.as_ref() {
                            let prefix_len = cursors.resolve_fork_prefix(&transcript, cursor_id)?;
                            transcript.truncate(prefix_len);
                        }
                        let children_after = subagents
                            .as_ref()
                            .map(|s| s.active_count())
                            .transpose()
                            .map_err(|e| AcpRuntimeError::Loop(e.to_string()))?
                            .unwrap_or(0);
                        if foreground != activity.snapshot()?
                            || background != background_jobs.activity()
                            || children_after != 0
                        {
                            return Err(AcpRuntimeError::Loop(
                                "session changed during snapshot admission; retry".into(),
                            ));
                        }
                        Ok(AcpForkState {
                            source_session_id: session_id.to_string(),
                            source_incarnation: session_incarnation.clone(),
                            transcript: transcript.into_iter().map(Arc::unwrap_or_clone).collect(),
                            model: ForkModel::Live(
                                adapter.selection().map_err(AcpRuntimeError::Loop)?,
                                adapter.reasoning_effort().map_err(AcpRuntimeError::Loop)?,
                            ),
                            execution_modes: adapter
                                .execution_modes()
                                .map_err(AcpRuntimeError::Loop)?,
                            parent_context,
                        })
                    })();
                    let _ = reply.send(result);
                }
                Some(Command::Close { reply }) => {
                    let v1_id = agentkit_acp::SessionId::new(session_id.to_string());
                    let cleaned = super::clean_up_session(
                        &runtime,
                        &v1_id,
                        &mut driver,
                        &tasks,
                        &background_jobs,
                    )
                    .await;
                    let closed = super::close_subagents(subagents.as_ref()).await;
                    // Cleanup can enqueue terminal lifecycle updates. Drain their
                    // projection before the transport barrier, while still bound.
                    let projected = activity.drain_tool_projection().await;
                    let delivered = integration.flush_session_updates(&session_id).await;
                    let delivery = projected.and(delivered);
                    // Run after actor/child settlement, even if client delivery failed.
                    let durable = cursors.checkpoint_for_close(&adapter);
                    drop(binding.take());
                    let result = super::SessionCloseReport::from_outcomes(
                        cleaned && closed,
                        delivery,
                        durable,
                    );
                    let _ = reply.send(result);
                    break;
                }
                None => {
                    let v1_id = agentkit_acp::SessionId::new(session_id.to_string());
                    super::clean_up_session(
                        &runtime,
                        &v1_id,
                        &mut driver,
                        &tasks,
                        &background_jobs,
                    )
                    .await;
                    super::close_subagents(subagents.as_ref()).await;
                    break;
                }
            },
            Either::Right(Either::Left(event)) => {
                if !event.claim() {
                    continue;
                }
                let work = async {
                    let cancellation = turn_checkpoint();
                    match commit_mcp_input(&mut driver, &event, cancellation.clone()) {
                        Ok(()) => {
                            drive_autonomous(
                                TurnContext {
                                    session_id: &session_id,
                                    integration: &integration,
                                    handle: &handle,
                                    sink: &sink,
                                    activity: &activity,
                                },
                                &busy,
                                &mut driver,
                                &mut cursors,
                                Some(PromptPreparation {
                                    adapter: Some(&adapter),
                                    prompt_keys: &prompt_keys,
                                    runtime: &runtime,
                                    skill_catalog: &mut skill_catalog,
                                    tasks: &tasks,
                                    background_jobs: &background_jobs,
                                    structured_completion,
                                }),
                                cancellation,
                            )
                            .await
                        }
                        Err(error) => {
                            if event.is_batch() {
                                mcp_events.retry(event);
                                // For an unresolved interrupt, wait for other driver work.
                                mcp_blocked = !matches!(error, LoopError::Cancelled);
                            }
                            if matches!(error, LoopError::Cancelled) {
                                Ok(())
                            } else {
                                Err(map_loop_error(&session_id, &error))
                            }
                        }
                    }
                }
                .instrument(crate::telemetry::error_spans::operation("acp_autonomous"));
                let result = super::with_persistence_changes(
                    Box::pin(work),
                    &mut persistence,
                    set_persistence,
                )
                .await;
                if let Err(error) = result {
                    eprintln!("ACP v2 autonomous turn failed for {session_id}: {error}");
                }
            }
            Either::Right(Either::Right(event)) => match event {
                Some(TaskEvent::Completed(snapshot, _)) => {
                    if snapshot.kind == agentkit_task_manager::TaskKind::Background
                        && let Err(error) = super::with_persistence_changes(
                            drive_autonomous(
                                TurnContext {
                                    session_id: &session_id,
                                    integration: &integration,
                                    handle: &handle,
                                    sink: &sink,
                                    activity: &activity,
                                },
                                &busy,
                                &mut driver,
                                &mut cursors,
                                Some(PromptPreparation {
                                    adapter: Some(&adapter),
                                    prompt_keys: &prompt_keys,
                                    runtime: &runtime,
                                    skill_catalog: &mut skill_catalog,
                                    tasks: &tasks,
                                    background_jobs: &background_jobs,
                                    structured_completion,
                                }),
                                turn_checkpoint(),
                            )
                            .instrument(crate::telemetry::error_spans::operation("acp_autonomous")),
                            &mut persistence,
                            set_persistence,
                        )
                        .await
                    {
                        eprintln!("ACP v2 autonomous turn failed for {session_id}: {error}");
                    }
                    // Keep terminal debt authoritative until any autonomous
                    // continuation has settled, not merely until dequeue.
                    background_jobs.acknowledge_terminal(&snapshot.call_id);
                }
                Some(TaskEvent::Cancelled(snapshot) | TaskEvent::Failed(snapshot, _)) => {
                    background_jobs.acknowledge_terminal(&snapshot.call_id);
                }
                Some(_) => {}
                None => break,
            },
        }
        if let Some(hooks) = runtime.hooks() {
            hooks.drain_turn_events(&session_id.to_string()).await;
        }
    }
}

fn commit_mcp_input<S: ModelSession>(
    driver: &mut LoopDriver<S>,
    event: &crate::tools::mcp::McpEvent,
    cancellation: TurnCancellation,
) -> Result<(), LoopError> {
    if cancellation.is_cancelled() {
        return Err(LoopError::Cancelled);
    }
    driver.commit_input(
        vec![Item::notification(event.message.clone())],
        cancellation,
    )
}

struct TurnContext<'a, T> {
    session_id: &'a wire::SessionId,
    integration: &'a AcpIntegration,
    handle: &'a AcpSessionHandle,
    sink: &'a ResponseReplacementSink<T>,
    activity: &'a SessionActivity,
}

struct TurnOptions<'a, 'p> {
    allow_follow_up: bool,
    background_continuation_owed: bool,
    cancellation: TurnCancellation,
    structured: Option<(&'a TaskManagerHandle, &'a BackgroundJobs)>,
    delivery: Option<&'a mut PromptPreparation<'p>>,
}

struct PromptPreparation<'a> {
    adapter: Option<&'a SelectableAdapter>,
    prompt_keys: &'a PromptAdmission,
    runtime: &'a Arc<Runtime>,
    skill_catalog: &'a mut skill_catalog::SkillCatalogMonitor,
    tasks: &'a TaskManagerHandle,
    background_jobs: &'a BackgroundJobs,
    structured_completion: bool,
}

async fn prepare_prompt<S: ModelSession + Send + 'static>(
    context: TurnContext<'_, impl AcpSessionUpdateSink>,
    mut preparation: PromptPreparation<'_>,
    driver: &mut LoopDriver<S>,
    cursors: &mut SessionCursorTracker,
    cancellation: TurnCancellation,
) -> Result<(), AcpRuntimeError> {
    let TurnContext {
        session_id,
        integration,
        handle,
        sink,
        activity,
    } = context;
    let structured = preparation
        .structured_completion
        .then_some((preparation.tasks, preparation.background_jobs));
    // Retain cancellation up to insertion: no claim crosses catalog acquisition,
    // a prior turn's background settlement, or any other await.
    let mut background_continuation_owed = false;
    let prepare = async {
        activity.check_prompt_admission()?;
        if let Some((tasks, jobs)) = structured {
            background_continuation_owed = super::settle_background_jobs(tasks, jobs).await?;
        }
        Ok::<_, AcpRuntimeError>(())
    };
    let acquire = async {
        if let Err(error) = prepare.await {
            return Ok((
                handle.claim_pending_prompt_turn(cancellation.generation()),
                Err(error),
            ));
        }
        let (batch, current) = preparation
            .prompt_keys
            .claim(
                preparation.runtime,
                handle,
                cancellation.generation(),
                Delivery::NextTurn,
            )
            .await?;
        Ok::<_, AcpRuntimeError>((batch, current.map_err(AcpRuntimeError::Loop)))
    };
    let (batch, prepared) = match select(
        std::pin::pin!(cancellation.cancelled()),
        std::pin::pin!(acquire),
    )
    .await
    {
        Either::Left(((), _)) => return Ok(()),
        Either::Right((result, _)) => result?,
    };
    let batch = unrecorded_prompts(preparation.prompt_keys, batch);
    if batch.is_empty() {
        return Ok(());
    }
    let prepared = prepared.and_then(|current| {
        integration.begin_prompt(session_id)?;
        Ok(current)
    });
    let current = match prepared {
        Ok(current) => current,
        Err(error) => {
            for prompt in batch {
                prompt.complete(Err(sdk_error(AcpRuntimeError::Loop(error.to_string()))));
            }
            return Err(error);
        }
    };
    let span = crate::telemetry::incoming::operation(
        batch
            .first()
            .and_then(|prompt| prompt.request().meta.as_ref()),
    );
    async {
        preparation.background_jobs.begin_turn();
        let inserted = insert_prompts(
            session_id,
            &mut preparation,
            driver,
            batch,
            None,
            &current,
            &cancellation,
        )?;
        drop(current);
        activity
            .execute(
                ExecutionOrigin::Prompt,
                async {
                    let started = activity.start_prompt();
                    let published = publish_prompts(session_id, sink, inserted);
                    finish_active_turn(
                        context,
                        driver,
                        cursors,
                        TurnOptions {
                            allow_follow_up: preparation.runtime.base_depth() == 0,
                            background_continuation_owed,
                            cancellation,
                            structured,
                            delivery: Some(&mut preparation),
                        },
                        started.and(published),
                    )
                    .await
                },
                |reason| Some(reason.clone()),
            )
            .await
            .map(|_| ())
    }
    .instrument(span)
    .await
}

fn unrecorded_prompts(keys: &PromptAdmission, batch: Vec<PendingPrompt>) -> Vec<PendingPrompt> {
    batch
        .into_iter()
        .filter_map(|prompt| {
            let Some(id) = prompt
                .request()
                .idempotency_key
                .as_ref()
                .and_then(|key| keys.committed.get(key))
            else {
                return Some(prompt);
            };
            prompt.complete(Ok(wire::PromptResponse::new(id)));
            None
        })
        .collect()
}

fn insert_prompts<S: ModelSession>(
    session_id: &wire::SessionId,
    preparation: &mut PromptPreparation<'_>,
    driver: &mut LoopDriver<S>,
    batch: Vec<PendingPrompt>,
    outcome: Option<Item>,
    current: &crate::runtime::CurrentSkills,
    cancellation: &TurnCancellation,
) -> Result<Vec<(PendingPrompt, wire::MessageId)>, AcpRuntimeError> {
    // Record the settled worker in the same commit as the steer. Only the
    // trailing user input can drive the next request.
    let mut input = Vec::from_iter(outcome.map(crate::compaction::pursuit::reopen_for_steer));
    let mut inserted = Vec::with_capacity(batch.len());
    for mut prompt in batch {
        let mut items = prompt.take_items();
        skill_catalog::expand_items(&current.skills, &mut items);
        let id = identity::stamp_prompt(&mut items, prompt.request());
        inserted.push((prompt, id));
        input.extend(items);
    }
    let result = preparation
        .skill_catalog
        .submit_current(current, input, |items| {
            driver.commit_input(items, cancellation.clone())
        })
        .map_err(|error| match error {
            skill_catalog::SubmitError::Catalog(error) => {
                AcpRuntimeError::Loop(format!("skill catalog error: {error}"))
            }
            skill_catalog::SubmitError::Submit(error) => map_loop_error(session_id, &error),
        });
    if let Err(error) = result {
        for (prompt, _) in inserted {
            prompt.complete(Err(sdk_error(AcpRuntimeError::Loop(error.to_string()))));
        }
        return Err(error);
    }
    for (prompt, id) in &inserted {
        if let Some(key) = &prompt.request().idempotency_key {
            preparation
                .prompt_keys
                .committed
                .record(key.clone(), id.clone());
        }
    }
    Ok(inserted)
}

fn publish_prompts(
    session_id: &wire::SessionId,
    sink: &impl AcpSessionUpdateSink,
    inserted: Vec<(PendingPrompt, wire::MessageId)>,
) -> Result<(), AcpRuntimeError> {
    let mut result = Ok(());
    for (prompt, message_id) in inserted {
        let update = sink.update(wire::UpdateSessionNotification::new(
            session_id.clone(),
            wire::SessionUpdate::UserMessage(
                wire::UserMessage::new(message_id.clone()).content(prompt.request().prompt.clone()),
            ),
        ));
        // A transport failure does not undo a successful insertion.
        prompt.complete(Ok(wire::PromptResponse::new(message_id)));
        result = result.and(update);
    }
    result
}

async fn insert_steers<S: ModelSession>(
    context: &TurnContext<'_, impl AcpSessionUpdateSink>,
    preparation: &mut PromptPreparation<'_>,
    driver: &mut LoopDriver<S>,
    outcome: Option<Item>,
    cancellation: &TurnCancellation,
) -> Result<bool, AcpRuntimeError> {
    let pending = context.handle.pending_prompts();
    if !pending.has_steers() {
        return Ok(false);
    }
    let acquire = preparation.prompt_keys.claim(
        preparation.runtime,
        context.handle,
        cancellation.generation(),
        Delivery::Steers,
    );
    let (batch, current) = match select(
        std::pin::pin!(cancellation.cancelled()),
        std::pin::pin!(acquire),
    )
    .await
    {
        Either::Left(((), _)) => return Ok(false),
        Either::Right((result, _)) => result?,
    };
    let batch = unrecorded_prompts(preparation.prompt_keys, batch);
    if batch.is_empty() {
        return Ok(false);
    }
    let current = match current {
        Ok(current) => current,
        Err(error) => {
            // Reject only the uninserted steers; the already active turn can
            // continue without them.
            for prompt in batch {
                prompt.complete(Err(
                    agent_client_protocol::Error::internal_error().data(error.clone())
                ));
            }
            return Ok(false);
        }
    };
    let inserted = insert_prompts(
        context.session_id,
        preparation,
        driver,
        batch,
        outcome,
        &current,
        cancellation,
    )?;
    drop(current);
    publish_prompts(context.session_id, context.sink, inserted)?;
    Ok(true)
}

async fn drive_prompt<S>(
    context: &TurnContext<'_, impl AcpSessionUpdateSink>,
    driver: &mut LoopDriver<S>,
    mut options: TurnOptions<'_, '_>,
) -> Result<FinishReason, AcpRuntimeError>
where
    S: ModelSession + Send + 'static,
{
    let result = drive_prompt_inner(context, driver, &mut options).await;
    if result.is_err() || matches!(result, Ok(FinishReason::Cancelled)) {
        // Do not execute another model request to retire a cancelled tool round.
        driver
            .retire_interrupted_turn()
            .await
            .map_err(|error| AcpRuntimeError::Loop(error.to_string()))?;
    }
    result
}

async fn follow_up_failed<S: ModelSession + Send + 'static>(
    context: &TurnContext<'_, impl AcpSessionUpdateSink>,
    driver: &mut LoopDriver<S>,
    error: AcpRuntimeError,
) -> Result<FinishReason, AcpRuntimeError> {
    driver
        .retire_interrupted_turn()
        .await
        .map_err(|error| map_loop_error(context.session_id, &error))?;
    Err(AcpRuntimeError::Loop(format!(
        "Persistent follow-up failed: {error}"
    )))
}

async fn drive_prompt_inner<S>(
    context: &TurnContext<'_, impl AcpSessionUpdateSink>,
    driver: &mut LoopDriver<S>,
    options: &mut TurnOptions<'_, '_>,
) -> Result<FinishReason, AcpRuntimeError>
where
    S: ModelSession + Send + 'static,
{
    let cancellation = &options.cancellation;
    let mut background_continuation_owed = options.background_continuation_owed;
    let mut progress = super::PromptSteps::default();
    let adapter = options.delivery.as_deref().and_then(|p| p.adapter);
    let mut following_up = false;
    loop {
        if cancellation.is_cancelled() {
            return Ok(FinishReason::Cancelled);
        }
        let queue = (options.allow_follow_up && options.delivery.is_some())
            .then(|| context.handle.pending_prompts());
        let step = crate::compaction::pursuit::with_steers(
            queue,
            super::prompt_step(
                driver,
                cancellation,
                options.allow_follow_up,
                // Structured handoffs settle below so steers can interrupt them.
                // Protocol-error recovery still needs the background context.
                options.structured.is_none(),
                options
                    .delivery
                    .as_deref()
                    .map(|p| (p.tasks, p.background_jobs)),
                &mut progress,
            ),
        )
        .await;
        if cancellation.is_cancelled() {
            return Ok(FinishReason::Cancelled);
        }
        let step = match step {
            Ok(None) => {
                // The worker has finished, but the next poll might consume a
                // detached result. Apply a queued correction before that poll.
                if let Some(preparation) = options.delivery.as_deref_mut()
                    && let Some(result) = &progress.pending
                    && insert_steers(
                        context,
                        preparation,
                        driver,
                        progress.assignment.next_input(result),
                        cancellation,
                    )
                    .await?
                {
                    progress.pending = None;
                    progress.assignment.restart_worker();
                    following_up = false;
                }
                continue;
            }
            Ok(Some(step)) => Ok(step),
            Err(error) => Err(error),
        };
        let (terminal, model_boundary) = match &step {
            Err(LoopError::Cancelled) => return Ok(FinishReason::Cancelled),
            Err(error) if following_up => {
                return follow_up_failed(
                    context,
                    driver,
                    map_loop_error(context.session_id, error),
                )
                .await;
            }
            Err(error) => return loop_error_stop_reason(context.session_id, error),
            Ok(LoopStep::Finished(result)) => match result.finish_reason.clone() {
                FinishReason::ToolCall => continue,
                FinishReason::Cancelled => return Ok(FinishReason::Cancelled),
                FinishReason::Error => {
                    let error = AcpRuntimeError::Loop("model turn failed".into());
                    if following_up {
                        return follow_up_failed(context, driver, error).await;
                    }
                    return Err(error);
                }
                reason @ (FinishReason::Completed | FinishReason::MaxTokens) => (reason, true),
                reason => (reason, false),
            },
            Ok(LoopStep::Interrupt(LoopInterrupt::AwaitingInput(_))) => {
                (FinishReason::Completed, false)
            }
            Ok(LoopStep::Interrupt(LoopInterrupt::AfterToolResult(_))) => {
                if let Some(preparation) = options.delivery.as_deref_mut()
                    && insert_steers(context, preparation, driver, None, cancellation).await?
                {
                    following_up = false;
                }
                continue;
            }
            Ok(LoopStep::Interrupt(LoopInterrupt::ApprovalRequest(_))) => {
                if let Err(error) = driver.cancel_pending_approvals().await {
                    if cancellation.is_cancelled() {
                        return Ok(FinishReason::Cancelled);
                    }
                    return loop_error_stop_reason(context.session_id, &error);
                }
                continue;
            }
        };
        let mut settlement = options.structured;
        let steered = loop {
            if cancellation.is_cancelled() {
                return Ok(FinishReason::Cancelled);
            }
            let delivery = options.delivery.as_deref_mut().filter(|_| model_boundary);
            if let Some(preparation) = delivery {
                let handoff = match &step {
                    Ok(LoopStep::Finished(result)) if crate::modes::is_handoff(result) => {
                        Some(result)
                    }
                    _ => None,
                };
                let outcome = handoff.and_then(|result| progress.assignment.next_input(result));
                if insert_steers(context, preparation, driver, outcome, cancellation).await? {
                    if handoff.is_some() {
                        progress.assignment.restart_worker();
                    }
                    break true;
                }
            }
            let Some((tasks, jobs)) = settlement else {
                break false;
            };
            let steer = async {
                if model_boundary && let Some(preparation) = options.delivery.as_deref() {
                    preparation.prompt_keys.wait_for_steer(context.handle).await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            let steer = std::pin::pin!(steer);
            let settle = std::pin::pin!(super::settle_background_jobs(tasks, jobs));
            let cancelled = std::pin::pin!(cancellation.cancelled());
            match select(cancelled, select(steer, settle)).await {
                Either::Left(_) => return Ok(FinishReason::Cancelled),
                Either::Right((Either::Left(_), _)) => {
                    // A partial settlement may already have consumed a terminal.
                    background_continuation_owed = true;
                }
                Either::Right((Either::Right((settled, _)), _)) => {
                    background_continuation_owed |= settled?;
                    settlement = None;
                }
            }
        };
        if steered {
            following_up = false;
            // The driver gives committed user input precedence and can defer
            // collected task results. Keep their continuation owed until a
            // subsequent step runs without another steer driving it.
            continue;
        }
        if std::mem::take(&mut background_continuation_owed) {
            if let Ok(LoopStep::Finished(result)) = step {
                progress.pending = Some(result);
            }
            continue;
        }
        if let Ok(LoopStep::Finished(result)) = &step
            && let Some(decision) = crate::compaction::pursuit::decision(result)
        {
            context
                .integration
                .flush_session_updates(context.session_id)
                .await?;
            if cancellation.is_cancelled() {
                return Ok(FinishReason::Cancelled);
            }
            if !super::persistent_enabled(adapter)? {
                return Ok(FinishReason::Completed);
            }
            for content in decision.parts.iter().filter_map(replay_content) {
                context.sink.update(wire::UpdateSessionNotification::new(
                    context.session_id.clone(),
                    wire::SessionUpdate::AgentMessageChunk(wire::ContentChunk::new(
                        content,
                        crate::session::new_id(),
                    )),
                ))?;
            }
        }
        if options.allow_follow_up
            && !cancellation.is_cancelled()
            && let Ok(LoopStep::Finished(result)) = &step
            && let Some(reminder) = progress.assignment.next_input(result)
        {
            if crate::modes::is_handoff(result) {
                if !super::persistent_enabled(adapter)? {
                    super::record_outcome(driver, reminder)
                        .map_err(|error| map_loop_error(context.session_id, &error))?;
                    return Ok(FinishReason::Completed);
                }
                progress.assignment = Default::default();
            }
            following_up |= terminal == FinishReason::Completed;
            if let Err(error) = driver.commit_input(vec![reminder], cancellation.clone()) {
                if following_up
                    && !matches!(error, LoopError::Cancelled)
                    && !cancellation.is_cancelled()
                {
                    return follow_up_failed(
                        context,
                        driver,
                        map_loop_error(context.session_id, &error),
                    )
                    .await;
                }
                return loop_error_stop_reason(context.session_id, &error);
            }
            continue;
        }
        return Ok(terminal);
    }
}

/// Uses the normal manual compactor and lifecycle, while the actor retains the
/// original selection. Returning success is the only path to publishing a switch.
async fn compact_for_switch<S: ModelSession + Send + 'static>(
    context: TurnContext<'_, impl AcpSessionUpdateSink>,
    driver: &mut LoopDriver<S>,
    cursors: &mut SessionCursorTracker,
    cancellation: TurnCancellation,
) -> Result<(), agent_client_protocol::Error> {
    // Require a new persisted summary as well as consumption of this marker.
    // Runtime telemetry cannot acknowledge a pending model switch.
    let before = driver.snapshot().transcript;
    let marker = model_switch::compact_marker();
    let marker_id = marker.id.clone();
    driver
        .commit_input(vec![marker], cancellation.clone())
        .map_err(|error| sdk_error(map_loop_error(context.session_id, &error)))?;
    let reason = run_active_turn(
        context,
        driver,
        cursors,
        TurnOptions {
            allow_follow_up: false,
            background_continuation_owed: false,
            cancellation: cancellation.clone(),
            structured: None,
            delivery: None,
        },
        ExecutionOrigin::Prompt,
    )
    .await
    .map_err(|_| model_switch::error("compaction did not complete; model unchanged"))?;
    if !model_switch::compaction_completed(
        &reason,
        &marker_id,
        &before,
        &driver.snapshot().transcript,
        cancellation.is_cancelled(),
    ) {
        return Err(model_switch::error(
            "compaction did not complete; model unchanged",
        ));
    }
    Ok(())
}

async fn run_active_turn<S: ModelSession + Send + 'static>(
    context: TurnContext<'_, impl AcpSessionUpdateSink>,
    driver: &mut LoopDriver<S>,
    cursors: &mut SessionCursorTracker,
    options: TurnOptions<'_, '_>,
    origin: ExecutionOrigin,
) -> Result<FinishReason, AcpRuntimeError> {
    context
        .activity
        .execute(
            origin,
            finish_active_turn(context, driver, cursors, options, Ok(())),
            |reason| Some(reason.clone()),
        )
        .await
}

async fn finish_active_turn<S: ModelSession + Send + 'static>(
    context: TurnContext<'_, impl AcpSessionUpdateSink>,
    driver: &mut LoopDriver<S>,
    cursors: &mut SessionCursorTracker,
    options: TurnOptions<'_, '_>,
    published: Result<(), AcpRuntimeError>,
) -> Result<FinishReason, AcpRuntimeError> {
    let TurnContext {
        session_id,
        integration,
        handle: _,
        sink,
        activity,
    } = context;
    let cancellation = options.cancellation.clone();
    let root = options
        .delivery
        .as_deref()
        .is_some_and(|p| p.runtime.base_depth() == 0);
    let structured = options.structured;
    let result = match published {
        Ok(()) => drive_prompt(&context, driver, options).await,
        Err(error) => Err(error),
    };
    let result = super::activity::finalize(
        super::activity::ExecutionOutcome::new(result, cancellation.is_cancelled()),
        structured.map(|(tasks, jobs)| (tasks, jobs, root)),
        async {
            let projected = activity.drain_tool_projection().await;
            let delivered = integration.flush_session_updates(session_id).await;
            projected.and(delivered)
        },
        |error| sink.update(error_diagnostic_notification(session_id, error)),
    )
    .await;
    cursors.sync(session_id, &driver.snapshot().transcript, |update| {
        let _ = sink.update(update);
    });
    integration.finish_prompt(session_id);
    result
}

async fn drive_autonomous<S: ModelSession + Send + 'static>(
    context: TurnContext<'_, impl AcpSessionUpdateSink>,
    busy: &AtomicBool,
    driver: &mut LoopDriver<S>,
    cursors: &mut SessionCursorTracker,
    mut preparation: Option<PromptPreparation<'_>>,
    cancellation: TurnCancellation,
) -> Result<(), AcpRuntimeError> {
    busy.store(true, Ordering::Release);
    context.integration.finish_prompt(context.session_id);
    let result = run_active_turn(
        context,
        driver,
        cursors,
        TurnOptions {
            allow_follow_up: false,
            background_continuation_owed: false,
            cancellation,
            structured: None,
            delivery: preparation.as_mut(),
        },
        ExecutionOrigin::Autonomous,
    )
    .await;
    busy.store(false, Ordering::Release);
    result.map(|_| ())
}

fn error_diagnostic_notification(
    session_id: &wire::SessionId,
    error: &AcpRuntimeError,
) -> wire::UpdateSessionNotification {
    wire::UpdateSessionNotification::new(
        session_id.clone(),
        wire::SessionUpdate::Notice(
            wire::Notice::new(wire::NoticeSeverity::Error, "Turn failed")
                .description(error.to_string())
                .meta(Map::from_iter([(
                    "kit/turnFailure".into(),
                    Value::Bool(true),
                )])),
        ),
    )
}

fn send_state(
    sink: &impl AcpSessionUpdateSink,
    session_id: &wire::SessionId,
    state: wire::StateUpdate,
) -> Result<(), AcpRuntimeError> {
    sink.update(wire::UpdateSessionNotification::new(
        session_id.clone(),
        wire::SessionUpdate::StateUpdate(state),
    ))
}

fn finish_reason_to_stop_reason(reason: &FinishReason) -> wire::StopReason {
    match reason {
        FinishReason::Completed => wire::StopReason::EndTurn,
        FinishReason::ToolCall => wire::StopReason::EndTurn,
        FinishReason::MaxTokens => wire::StopReason::MaxTokens,
        FinishReason::Cancelled => wire::StopReason::Cancelled,
        FinishReason::Blocked => wire::StopReason::Refusal,
        FinishReason::Error => error_stop_reason(),
        FinishReason::Other(reason) => wire::StopReason::Other(wire::OtherStopReason::new(
            reason.clone(),
            Default::default(),
        )),
    }
}

fn error_stop_reason() -> wire::StopReason {
    wire::StopReason::Error(wire::ErrorStopReason::new())
}

fn v2_config_options_for(
    efforts: Vec<crate::provider::ReasoningEffort>,
    current: &crate::provider::ModelSelection,
    reasoning: Option<crate::provider::ReasoningEffort>,
    modes: crate::ExecutionModes,
    catalog: &[crate::provider::ModelGroup],
) -> Vec<wire::SessionConfigOption> {
    let groups = catalog
        .iter()
        .map(|group| {
            let name = match group.provider {
                crate::ProviderKind::OpenAiSubscription => "OpenAI subscription",
                crate::ProviderKind::OpenRouter => "OpenRouter",
                crate::ProviderKind::Speakeasy => "Speakeasy",
                crate::ProviderKind::Anthropic => "Anthropic",
                crate::ProviderKind::Gemini => "Gemini",
            };
            let options = group
                .models
                .iter()
                .map(|model| {
                    let selection = crate::provider::ModelSelection {
                        provider: group.provider,
                        model: model.clone(),
                    };
                    wire::SessionConfigSelectOption::new(selection.id(), model.clone())
                })
                .collect();
            wire::SessionConfigSelectGroup::new(group.provider.as_str(), name, options)
        })
        .collect::<Vec<_>>();
    let effort_options = super::effort_choices(efforts, reasoning)
        .map(|(value, name)| wire::SessionConfigSelectOption::new(value, name))
        .collect();
    vec![
        wire::SessionConfigOption::select(super::MODEL_CONFIG_ID, "Model", current.id(), groups)
            .category(wire::SessionConfigOptionCategory::Model),
        wire::SessionConfigOption::select(
            super::REASONING_EFFORT_CONFIG_ID,
            "Reasoning effort",
            reasoning
                .as_ref()
                .map_or("auto", crate::provider::ReasoningEffort::as_str),
            vec![wire::SessionConfigSelectGroup::new(
                "reasoning-effort",
                "Reasoning effort",
                effort_options,
            )],
        )
        .category(wire::SessionConfigOptionCategory::ThoughtLevel),
        wire::SessionConfigOption::boolean(super::ULTRA_CONFIG_ID, "Ultra", modes.ultra),
        wire::SessionConfigOption::boolean(
            super::PERSISTENT_CONFIG_ID,
            "Persistent",
            modes.persistent,
        ),
    ]
}

fn catalog_matches_providers(
    catalog: &[crate::provider::ModelGroup],
    providers: &[crate::ProviderKind],
) -> bool {
    catalog
        .iter()
        .map(|group| group.provider)
        .eq(providers.iter().copied())
}

#[derive(Debug)]
struct ConfigSnapshot {
    efforts: Vec<crate::provider::ReasoningEffort>,
    current: crate::provider::ModelSelection,
    reasoning: Option<crate::provider::ReasoningEffort>,
    modes: crate::ExecutionModes,
}

fn set_v2_config(
    adapter: &SelectableAdapter,
    commit: impl FnOnce() -> Result<(), String>,
) -> Result<ConfigSnapshot, AcpRuntimeError> {
    commit().map_err(AcpRuntimeError::Loop)?;
    Ok(ConfigSnapshot {
        efforts: adapter.reasoning_efforts(),
        current: adapter.selection().map_err(AcpRuntimeError::Loop)?,
        reasoning: adapter.reasoning_effort().map_err(AcpRuntimeError::Loop)?,
        modes: adapter.execution_modes().map_err(AcpRuntimeError::Loop)?,
    })
}

fn catalog_session_info(entry: &crate::session::CatalogEntry, cwd: &Path) -> wire::SessionInfo {
    let mut info =
        wire::SessionInfo::new(wire::SessionId::new(entry.id.clone()), cwd.to_path_buf())
            .additional_directories(entry.additional_directories.clone())
            .title(entry.title.as_deref().map(str::to_owned))
            .updated_at(entry.updated_at_rfc3339());
    let mut meta = serde_json::Map::new();
    if entry.is_subagent {
        meta.insert("dev.kit.subagent".into(), serde_json::Value::Bool(true));
    }
    if let Some(incarnation) = &entry.session_incarnation {
        meta.insert(
            "dev.kit.session_incarnation".into(),
            serde_json::Value::String(incarnation.clone()),
        );
    }
    if let Some(parent) = &entry.forked_from {
        meta.insert(
            "dev.kit.forked_from".into(),
            serde_json::Value::String(parent.clone()),
        );
    }
    if let Some(parent_incarnation) = &entry.forked_from_incarnation {
        meta.insert(
            "dev.kit.forked_from_incarnation".into(),
            serde_json::Value::String(parent_incarnation.clone()),
        );
    }
    if !meta.is_empty() {
        info = info.meta(meta);
    }
    info
}

/// Kit cursors name retained, persisted message identities, never array offsets.
/// The cursor is inclusive, as required by ACP. Compacted/unknown identities
/// are rejected; callers can explicitly retry with `start`.
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ReplayCursor {
    session_id: String,
    message_id: String,
    #[serde(rename = "_meta")]
    _meta: Option<Value>,
}

fn parse_replay_cursor(
    replay: Option<&wire::ReplayFrom>,
    session_id: &wire::SessionId,
) -> Result<Option<ReplayCursor>, AcpRuntimeError> {
    match replay {
        None | Some(wire::ReplayFrom::Start(_)) => Ok(None),
        Some(wire::ReplayFrom::Other(other)) if other.type_ == "_kit_message" => {
            let cursor: ReplayCursor =
                serde_json::from_value(Value::Object(other.fields.clone().into_iter().collect()))
                    .map_err(|_| invalid_replay_cursor())?;
            if cursor.session_id != session_id.to_string() || cursor.message_id.is_empty() {
                return Err(invalid_replay_cursor());
            }
            Ok(Some(cursor))
        }
        Some(_) => Err(invalid_replay_cursor()),
    }
}

fn invalid_replay_cursor() -> AcpRuntimeError {
    AcpRuntimeError::Unsupported("invalid or no longer retained ACP replay cursor".into())
}

#[cfg(test)]
fn current_fork_boundaries(transcript: &[Item]) -> Vec<crate::transcript::ForkBoundary> {
    crate::transcript::fork_boundaries(transcript, identity::KEY, super::is_replayable_user_part)
}

fn boundary_source_key<'a>(
    source: &crate::transcript::ForkBoundarySource<'a>,
) -> (crate::session::ForkCursorKind, &'a str) {
    match *source {
        crate::transcript::ForkBoundarySource::BeforeUserMessage { id, .. } => {
            (crate::session::ForkCursorKind::BeforeUserMessage, id)
        }
        crate::transcript::ForkBoundarySource::AfterAgentMessage { id, .. } => {
            (crate::session::ForkCursorKind::AfterAgentMessage, id)
        }
        crate::transcript::ForkBoundarySource::AfterToolCall { call_id, .. } => {
            (crate::session::ForkCursorKind::AfterToolCall, call_id)
        }
    }
}

fn boundary_anchor(kind: crate::session::ForkCursorKind, entity_id: &str) -> wire::CursorAnchor {
    match kind {
        crate::session::ForkCursorKind::BeforeUserMessage => {
            wire::CursorAnchor::UserMessage(wire::CursorMessageAnchor::new(
                wire::MessageId::new(entity_id.to_owned()),
                wire::CursorAnchorPosition::Before,
            ))
        }
        crate::session::ForkCursorKind::AfterAgentMessage => {
            wire::CursorAnchor::AgentMessage(wire::CursorMessageAnchor::new(
                wire::MessageId::new(entity_id.to_owned()),
                wire::CursorAnchorPosition::After,
            ))
        }
        crate::session::ForkCursorKind::AfterToolCall => {
            wire::CursorAnchor::ToolCall(wire::CursorToolCallAnchor::new(
                wire::ToolCallId::new(entity_id.to_owned()),
                wire::CursorAnchorPosition::After,
            ))
        }
    }
}

fn fork_cursor_capabilities() -> wire::CursorCapabilities {
    wire::CursorCapabilities::new().fork(wire::CursorForkCapabilities::new())
}

fn invalid_fork_cursor() -> AcpRuntimeError {
    AcpRuntimeError::Unsupported("invalid or unavailable fork cursor".into())
}

fn resolve_issued_fork_prefix(
    store: &crate::session::DurableForkCursorStore,
    transcript: &[impl std::borrow::Borrow<Item>],
    cursor_id: &wire::CursorId,
) -> Result<usize, AcpRuntimeError> {
    let target = cursor_id.to_string();
    let entry = store
        .entries
        .iter()
        .find(|entry| entry.cursor_id == target && entry.forkable)
        .ok_or_else(invalid_fork_cursor)?;
    let mut hash_scratch = Vec::new();
    let mut matched_prefix = None;
    crate::transcript::scan_fork_boundaries(
        transcript,
        identity::KEY,
        super::is_replayable_user_part,
        None,
        |source, prefix_len, _source_end_idx| {
            if matched_prefix.is_some() {
                return;
            }
            let (kind, entity_id) = boundary_source_key(&source);
            if kind == entry.kind
                && entity_id == entry.entity_id
                && source.occurrence_digest(&mut hash_scratch) == entry.occurrence_digest
            {
                matched_prefix = Some(prefix_len);
            }
        },
    );
    matched_prefix.ok_or_else(invalid_fork_cursor)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct CachedBoundaryPos {
    kind: crate::session::ForkCursorKind,
    prefix_len: usize,
    source_end_idx: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct EntryIndexKey {
    kind: crate::session::ForkCursorKind,
    entity_id: String,
    occurrence_digest: String,
}

impl std::hash::Hash for EntryIndexKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.key_parts().hash(state);
    }
}

trait EntryKeyBorrow {
    fn key_parts(&self) -> (crate::session::ForkCursorKind, &str, &str);
}

impl EntryKeyBorrow for EntryIndexKey {
    fn key_parts(&self) -> (crate::session::ForkCursorKind, &str, &str) {
        (
            self.kind,
            self.entity_id.as_str(),
            self.occurrence_digest.as_str(),
        )
    }
}

impl EntryKeyBorrow for (crate::session::ForkCursorKind, &str, &str) {
    fn key_parts(&self) -> (crate::session::ForkCursorKind, &str, &str) {
        *self
    }
}

impl PartialEq for dyn EntryKeyBorrow + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.key_parts() == other.key_parts()
    }
}

impl Eq for dyn EntryKeyBorrow + '_ {}

impl std::hash::Hash for dyn EntryKeyBorrow + '_ {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.key_parts().hash(state);
    }
}

impl<'a> std::borrow::Borrow<dyn EntryKeyBorrow + 'a> for EntryIndexKey {
    fn borrow(&self) -> &(dyn EntryKeyBorrow + 'a) {
        self
    }
}

fn fork_cursor_kind_index(kind: crate::session::ForkCursorKind) -> usize {
    match kind {
        crate::session::ForkCursorKind::BeforeUserMessage => 0,
        crate::session::ForkCursorKind::AfterAgentMessage => 1,
        crate::session::ForkCursorKind::AfterToolCall => 2,
    }
}

/// Tracks issued ACP session cursors for one live attachment and persists
/// issued/revoked cursor bindings per session incarnation so fork requests only
/// accept cursors that Kit actually emitted for the same transcript occurrence.
struct SessionCursorTracker {
    root: Option<PathBuf>,
    store: crate::session::DurableForkCursorStore,
    journal: crate::session::CursorJournal,
    entry_index: HashMap<EntryIndexKey, usize>,
    dirty: bool,
    announced: std::collections::HashSet<wire::CursorId>,
    active_order: Vec<wire::CursorId>,
    active_set: std::collections::HashSet<String>,
    hidden_anchors: [std::collections::HashSet<String>; 3],
    replace_generation_source: Option<Arc<std::sync::atomic::AtomicU64>>,
    cached_replace_generation: Option<u64>,
    cached_transcript_len: usize,
    cached_digests: Vec<(CachedBoundaryPos, String, String)>,
    append_index: crate::transcript::ForkAppendIndex,
}

impl Default for SessionCursorTracker {
    fn default() -> Self {
        Self {
            root: None,
            store: crate::session::DurableForkCursorStore::empty(String::new(), None),
            journal: Default::default(),
            entry_index: HashMap::new(),
            dirty: false,
            announced: std::collections::HashSet::new(),
            active_order: Vec::new(),
            active_set: std::collections::HashSet::new(),
            hidden_anchors: std::array::from_fn(|_| std::collections::HashSet::new()),
            replace_generation_source: None,
            cached_replace_generation: None,
            cached_transcript_len: 0,
            append_index: Default::default(),
            cached_digests: Vec::new(),
        }
    }
}

impl SessionCursorTracker {
    fn track_replace_generation(&mut self, counter: Arc<std::sync::atomic::AtomicU64>) {
        self.cached_replace_generation = Some(counter.load(Ordering::Acquire));
        self.replace_generation_source = Some(counter);
    }

    fn open(
        root: Option<PathBuf>,
        session_id: &wire::SessionId,
        session_incarnation: Option<String>,
        canonical_transcript: &[Item],
        replayed: &[wire::UpdateSessionNotification],
    ) -> (Self, Vec<wire::UpdateSessionNotification>) {
        let session_str = session_id.to_string();
        let mut store = match root.as_deref() {
            Some(root) => crate::session::load_fork_cursors(
                root,
                &session_str,
                session_incarnation.as_deref(),
            ),
            None => crate::session::DurableForkCursorStore::empty(session_str, session_incarnation),
        };

        let mut hash_scratch = Vec::with_capacity(4096);
        let mut current: Vec<(CachedBoundaryPos, String, String)> = Vec::new();
        crate::transcript::scan_fork_boundaries(
            canonical_transcript,
            identity::KEY,
            super::is_replayable_user_part,
            None,
            |source, prefix_len, source_end_idx| {
                let (kind, entity_id) = boundary_source_key(&source);
                let pos_key = CachedBoundaryPos {
                    kind,
                    prefix_len,
                    source_end_idx,
                };
                let digest = source.occurrence_digest(&mut hash_scratch);
                current.push((pos_key, entity_id.to_owned(), digest));
            },
        );
        let current_occ: std::collections::HashSet<(crate::session::ForkCursorKind, &str, &str)> =
            current
                .iter()
                .map(|(pos_key, entity_id, digest)| {
                    (pos_key.kind, entity_id.as_str(), digest.as_str())
                })
                .collect();

        // Prune revoked/superseded stored cursors whose occurrence is no longer retained.
        let before_len = store.entries.len();
        store.entries.retain(|entry| {
            entry.forkable
                && current_occ.contains(&(
                    entry.kind,
                    entry.entity_id.as_str(),
                    entry.occurrence_digest.as_str(),
                ))
        });
        drop(current_occ);
        let dirty = store.entries.len() != before_len;
        if dirty && store.entries.capacity() > store.entries.len().saturating_mul(2).max(16) {
            store.entries.shrink_to_fit();
        }

        let mut tracker = Self {
            root,
            store,
            journal: Default::default(),
            entry_index: HashMap::new(),
            dirty,
            announced: std::collections::HashSet::new(),
            active_order: Vec::new(),
            active_set: std::collections::HashSet::new(),
            hidden_anchors: std::array::from_fn(|_| std::collections::HashSet::new()),
            replace_generation_source: None,
            cached_replace_generation: None,
            cached_transcript_len: canonical_transcript.len(),
            append_index: Default::default(),
            cached_digests: Vec::with_capacity(current.len()),
        };
        tracker.rebuild_entry_index();

        let mut replayed_entities: std::collections::HashSet<(
            crate::session::ForkCursorKind,
            &str,
        )> = std::collections::HashSet::with_capacity(replayed.len());
        for notification in replayed {
            match &notification.update {
                wire::SessionUpdate::UserMessage(message) => {
                    replayed_entities.insert((
                        crate::session::ForkCursorKind::BeforeUserMessage,
                        message.message_id.0.as_ref(),
                    ));
                }
                wire::SessionUpdate::AgentMessage(message) => {
                    replayed_entities.insert((
                        crate::session::ForkCursorKind::AfterAgentMessage,
                        message.message_id.0.as_ref(),
                    ));
                }
                wire::SessionUpdate::ToolCallUpdate(call) => {
                    replayed_entities.insert((
                        crate::session::ForkCursorKind::AfterToolCall,
                        call.tool_call_id.0.as_ref(),
                    ));
                }
                _ => {}
            }
        }

        // Any pre-existing entity not delivered during replay must never have a
        // cursor announced on this attachment, even if compaction later rewrites
        // parts of that item.
        for item in canonical_transcript {
            match item.kind {
                ItemKind::User => {
                    if let Some(id) = item
                        .metadata
                        .get(identity::KEY)
                        .and_then(Value::as_str)
                        .filter(|id| !id.is_empty())
                        && !replayed_entities
                            .contains(&(crate::session::ForkCursorKind::BeforeUserMessage, id))
                    {
                        tracker.hidden_anchors[fork_cursor_kind_index(
                            crate::session::ForkCursorKind::BeforeUserMessage,
                        )]
                        .insert(id.to_owned());
                    }
                }
                ItemKind::Assistant => {
                    for part in &item.parts {
                        match part {
                            Part::Text(text) => {
                                if let Some(id) = text
                                    .metadata
                                    .get(identity::KEY)
                                    .and_then(Value::as_str)
                                    .filter(|id| !id.is_empty())
                                    && !replayed_entities.contains(&(
                                        crate::session::ForkCursorKind::AfterAgentMessage,
                                        id,
                                    ))
                                {
                                    tracker.hidden_anchors[fork_cursor_kind_index(
                                        crate::session::ForkCursorKind::AfterAgentMessage,
                                    )]
                                    .insert(id.to_owned());
                                }
                            }
                            Part::ToolCall(call)
                                if !call.id.0.is_empty()
                                    && !replayed_entities.contains(&(
                                        crate::session::ForkCursorKind::AfterToolCall,
                                        call.id.as_str(),
                                    )) =>
                            {
                                tracker.hidden_anchors[fork_cursor_kind_index(
                                    crate::session::ForkCursorKind::AfterToolCall,
                                )]
                                .insert(call.id.to_string());
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        }

        let mut updates = Vec::new();
        for (pos_key, entity_id, occurrence_digest) in current {
            let kind = pos_key.kind;
            if !replayed_entities.contains(&(kind, entity_id.as_str())) {
                tracker.hidden_anchors[fork_cursor_kind_index(kind)].insert(entity_id.clone());
                tracker
                    .cached_digests
                    .push((pos_key, entity_id, occurrence_digest));
                continue;
            }
            let anchor = boundary_anchor(kind, &entity_id);
            let cursor_id = tracker.ensure_issued(kind, &entity_id, &occurrence_digest);
            tracker
                .cached_digests
                .push((pos_key, entity_id, occurrence_digest));
            let Some(cursor_id) = cursor_id else {
                continue;
            };
            tracker.announced.insert(cursor_id.clone());
            tracker.active_set.insert(cursor_id.0.as_ref().to_owned());
            tracker.active_order.push(cursor_id.clone());
            updates.push(wire::UpdateSessionNotification::new(
                session_id.clone(),
                wire::SessionUpdate::CursorUpdate(
                    wire::CursorUpdate::new(cursor_id)
                        .anchor(anchor)
                        .capabilities(fork_cursor_capabilities()),
                ),
            ));
        }

        (tracker, updates)
    }

    fn rebuild_entry_index(&mut self) {
        // A removal invalidates the journal prefix, even if issuance later
        // grows the store back past its previous length.
        self.journal.invalidate();
        if self.entry_index.capacity() > self.store.entries.len().saturating_mul(2).max(16) {
            self.entry_index = HashMap::with_capacity(self.store.entries.len());
        } else {
            self.entry_index.clear();
            self.entry_index.reserve(self.store.entries.len());
        }
        for (idx, entry) in self.store.entries.iter().enumerate() {
            self.entry_index
                .entry(EntryIndexKey {
                    kind: entry.kind,
                    entity_id: entry.entity_id.clone(),
                    occurrence_digest: entry.occurrence_digest.clone(),
                })
                .or_insert(idx);
        }
    }

    fn take_dirty(&mut self) -> Option<(&Path, &crate::session::DurableForkCursorStore)> {
        if !std::mem::take(&mut self.dirty) {
            return None;
        }
        Some((self.root.as_deref()?, &self.store))
    }

    // Attachment defers publication until after the tracker moves into the actor.
    fn take_dirty_snapshot(&mut self) -> Option<(PathBuf, crate::session::DurableForkCursorStore)> {
        self.take_dirty()
            .map(|(root, store)| (root.to_owned(), store.clone()))
    }

    fn checkpoint_for_close(&mut self, adapter: &SelectableAdapter) -> Result<(), AcpRuntimeError> {
        // The transcript checkpoint can reconstruct a deleted directory under
        // a fresh lease. Retry only a previously unsuccessful cursor save.
        adapter
            .checkpoint_transcript()
            .map_err(AcpRuntimeError::Loop)?;
        self.flush_dirty();
        Ok(())
    }

    fn flush_dirty(&mut self) {
        if self.dirty
            && let Some(root) = self.root.as_deref()
        {
            self.dirty = !self.journal.save(root, &self.store);
            if self.dirty {
                // A rejected or buffered save has no trustworthy disk prefix.
                self.journal.invalidate();
            }
        }
    }

    fn ensure_issued(
        &mut self,
        kind: crate::session::ForkCursorKind,
        entity_id: &str,
        occurrence_digest: &str,
    ) -> Option<wire::CursorId> {
        if let Some(&idx) = self
            .entry_index
            .get(&(kind, entity_id, occurrence_digest) as &dyn EntryKeyBorrow)
        {
            let existing = &self.store.entries[idx];
            return existing
                .forkable
                .then(|| wire::CursorId::new(existing.cursor_id.clone()));
        }
        let cursor_id = format!("cur-{}", crate::session::new_id());
        let idx = self.store.entries.len();
        let entity_owned = entity_id.to_owned();
        let digest_owned = occurrence_digest.to_owned();
        self.store.entries.push(crate::session::IssuedForkCursor {
            cursor_id: cursor_id.clone(),
            kind,
            entity_id: entity_owned.clone(),
            occurrence_digest: digest_owned.clone(),
            forkable: true,
        });
        self.entry_index.insert(
            EntryIndexKey {
                kind,
                entity_id: entity_owned,
                occurrence_digest: digest_owned,
            },
            idx,
        );
        self.dirty = true;
        Some(wire::CursorId::new(cursor_id))
    }

    fn resolve_fork_prefix(
        &self,
        transcript: &[impl std::borrow::Borrow<Item>],
        cursor_id: &wire::CursorId,
    ) -> Result<usize, AcpRuntimeError> {
        resolve_issued_fork_prefix(&self.store, transcript, cursor_id)
    }

    fn announce_boundaries(
        &mut self,
        session_id: &wire::SessionId,
        current: &[(CachedBoundaryPos, String, String)],
        matched_entries: &[Option<usize>],
        emit: &mut impl FnMut(wire::UpdateSessionNotification),
    ) {
        // Announce newly committed boundaries visible to this attachment in timeline order.
        let use_prematched = !matched_entries.is_empty();
        for (i, (pos_key, entity_id, occurrence_digest)) in current.iter().enumerate() {
            let kind = pos_key.kind;
            let hidden = &self.hidden_anchors[fork_cursor_kind_index(kind)];
            if !hidden.is_empty() && hidden.contains(entity_id.as_str()) {
                continue;
            }
            let existing_idx = if use_prematched {
                matched_entries[i]
            } else {
                self.entry_index
                    .get(&(kind, entity_id.as_str(), occurrence_digest.as_str())
                        as &dyn EntryKeyBorrow)
                    .copied()
            };
            let cursor_id = if let Some(idx) = existing_idx {
                let existing = &self.store.entries[idx];
                if !existing.forkable || self.active_set.contains(existing.cursor_id.as_str()) {
                    continue;
                }
                wire::CursorId::new(existing.cursor_id.clone())
            } else {
                let Some(cursor_id) = self.ensure_issued(kind, entity_id, occurrence_digest) else {
                    continue;
                };
                cursor_id
            };
            if !self.active_set.insert(cursor_id.0.as_ref().to_owned()) {
                continue;
            }
            self.active_order.push(cursor_id.clone());
            let mut update =
                wire::CursorUpdate::new(cursor_id.clone()).capabilities(fork_cursor_capabilities());
            if self.announced.insert(cursor_id) {
                update = update.anchor(boundary_anchor(kind, entity_id));
            }
            emit(wire::UpdateSessionNotification::new(
                session_id.clone(),
                wire::SessionUpdate::CursorUpdate(update),
            ));
        }
    }

    fn sync(
        &mut self,
        session_id: &wire::SessionId,
        transcript: &[impl std::borrow::Borrow<Item>],
        mut emit: impl FnMut(wire::UpdateSessionNotification),
    ) {
        let current_gen = self
            .replace_generation_source
            .as_ref()
            .map(|counter| counter.load(Ordering::Acquire));
        let can_reuse = current_gen.is_some()
            && current_gen == self.cached_replace_generation
            && transcript.len() >= self.cached_transcript_len;
        if can_reuse && transcript.len() == self.cached_transcript_len {
            self.flush_dirty();
            return;
        }
        if can_reuse {
            let base = self.cached_transcript_len;
            let mut appended = Vec::new();
            let mut scratch = Vec::new();
            if self.append_index.visit_append(
                &transcript[base..],
                base,
                identity::KEY,
                |source, prefix_len, source_end_idx| {
                    let (kind, entity_id) = boundary_source_key(&source);
                    let pos = CachedBoundaryPos {
                        kind,
                        prefix_len,
                        source_end_idx,
                    };
                    appended.push((
                        pos,
                        entity_id.to_owned(),
                        source.occurrence_digest(&mut scratch),
                    ));
                },
            ) {
                self.announce_boundaries(session_id, &appended, &[], &mut emit);
                self.cached_digests.extend(appended);
                self.cached_transcript_len = transcript.len();
                self.flush_dirty();
                return;
            }
        }
        let mut old_digests = std::mem::take(&mut self.cached_digests);
        if !can_reuse {
            self.append_index = Default::default();
            old_digests.clear();
        }
        let mut old_idx = 0usize;
        let mut hash_scratch = Vec::new();
        let mut current: Vec<(CachedBoundaryPos, String, String)> =
            Vec::with_capacity(old_digests.len() + 4);
        crate::transcript::scan_fork_boundaries(
            transcript,
            identity::KEY,
            super::is_replayable_user_part,
            current_gen.map(|_| &mut self.append_index),
            |source, prefix_len, source_end_idx| {
                let (kind, entity_id) = boundary_source_key(&source);
                let pos_key = CachedBoundaryPos {
                    kind,
                    prefix_len,
                    source_end_idx,
                };
                if can_reuse && source_end_idx < self.cached_transcript_len {
                    while old_idx < old_digests.len()
                        && old_digests[old_idx].0.source_end_idx < source_end_idx
                    {
                        old_idx += 1;
                    }
                    if let Some(entry) = old_digests.get_mut(old_idx)
                        && entry.0 == pos_key
                        && entry.1 == entity_id
                    {
                        let cached_entity = std::mem::take(&mut entry.1);
                        let cached_digest = std::mem::take(&mut entry.2);
                        old_idx += 1;
                        current.push((pos_key, cached_entity, cached_digest));
                        return;
                    }
                }
                let digest = source.occurrence_digest(&mut hash_scratch);
                current.push((pos_key, entity_id.to_owned(), digest));
            },
        );

        // Permanently revoke and prune stored cursors whose occurrence is no longer retained.
        let mut revoked_ids: std::collections::HashSet<wire::CursorId> =
            std::collections::HashSet::new();
        let mut matched_entries: Vec<Option<usize>> = Vec::new();
        if !self.store.entries.is_empty() {
            if self.entry_index.len() == self.store.entries.len() {
                matched_entries.reserve(current.len());
                let mut retained = vec![false; self.store.entries.len()];
                let mut retained_count = 0usize;
                for (pos_key, entity_id, digest) in &current {
                    let matched = self
                        .entry_index
                        .get(&(pos_key.kind, entity_id.as_str(), digest.as_str())
                            as &dyn EntryKeyBorrow)
                        .copied();
                    if let Some(idx) = matched
                        && self.store.entries[idx].forkable
                        && !retained[idx]
                    {
                        retained[idx] = true;
                        retained_count += 1;
                    }
                    matched_entries.push(matched);
                }
                if retained_count < self.store.entries.len() {
                    let mut idx = 0usize;
                    self.store.entries.retain(|entry| {
                        let keep = retained[idx];
                        idx += 1;
                        if !keep {
                            if entry.forkable {
                                revoked_ids.insert(wire::CursorId::new(entry.cursor_id.clone()));
                            }
                            self.dirty = true;
                        }
                        keep
                    });
                    if self.store.entries.capacity()
                        > self.store.entries.len().saturating_mul(2).max(16)
                    {
                        self.store.entries.shrink_to_fit();
                    }
                    self.rebuild_entry_index();
                    matched_entries.clear();
                }
            } else {
                let current_occ: std::collections::HashSet<(
                    crate::session::ForkCursorKind,
                    &str,
                    &str,
                )> = current
                    .iter()
                    .map(|(pos_key, entity_id, digest)| {
                        (pos_key.kind, entity_id.as_str(), digest.as_str())
                    })
                    .collect();
                let before_len = self.store.entries.len();
                self.store.entries.retain(|entry| {
                    let keep = entry.forkable
                        && current_occ.contains(&(
                            entry.kind,
                            entry.entity_id.as_str(),
                            entry.occurrence_digest.as_str(),
                        ));
                    if !keep {
                        if entry.forkable {
                            revoked_ids.insert(wire::CursorId::new(entry.cursor_id.clone()));
                        }
                        self.dirty = true;
                    }
                    keep
                });
                if self.store.entries.len() != before_len {
                    if self.store.entries.capacity()
                        > self.store.entries.len().saturating_mul(2).max(16)
                    {
                        self.store.entries.shrink_to_fit();
                    }
                    self.rebuild_entry_index();
                }
            }
        }

        // Only send revocations for cursors actually announced on this attachment.
        if !revoked_ids.is_empty() {
            for cursor_id in &revoked_ids {
                self.announced.remove(cursor_id);
            }
            if self.announced.capacity() > self.announced.len().saturating_mul(2).max(16) {
                self.announced.shrink_to_fit();
            }
            let mut revoked_for_attachment = Vec::new();
            self.active_order.retain(|id| {
                if revoked_ids.contains(id) {
                    self.active_set.remove(id.0.as_ref());
                    revoked_for_attachment.push(id.clone());
                    false
                } else {
                    true
                }
            });
            for cursor_id in revoked_for_attachment {
                emit(wire::UpdateSessionNotification::new(
                    session_id.clone(),
                    wire::SessionUpdate::CursorUpdate(
                        wire::CursorUpdate::new(cursor_id)
                            .capabilities(wire::CursorCapabilities::new()),
                    ),
                ));
            }
        }

        self.announce_boundaries(session_id, &current, &matched_entries, &mut emit);

        if current_gen.is_some() {
            if current.capacity() > current.len().saturating_mul(2).max(16) {
                current.shrink_to_fit();
            }
            self.cached_digests = current;
            self.cached_replace_generation = current_gen;
            self.cached_transcript_len = transcript.len();
        } else {
            self.cached_digests.clear();
            self.cached_replace_generation = None;
            self.cached_transcript_len = 0;
        }

        self.flush_dirty();
    }
}

fn partial_transcript_replay(
    session_id: &wire::SessionId,
    transcript: &[Item],
    cursor: Option<&ReplayCursor>,
) -> Result<Vec<wire::UpdateSessionNotification>, AcpRuntimeError> {
    let mut updates = transcript_replay(session_id, transcript);
    let Some(cursor) = cursor else {
        return Ok(updates);
    };
    // User messages are stable replay boundaries. Assistant messages/thoughts
    // can accumulate content across each other's first-seen positions, so an
    // assistant identity is not a safe cut through a consolidated response.
    let retained = transcript
        .iter()
        .filter(|item| item.kind == ItemKind::User)
        .filter_map(|item| item.metadata.get(identity::KEY).and_then(Value::as_str))
        .collect::<std::collections::HashSet<_>>();
    if cursor.session_id != session_id.to_string() || !retained.contains(cursor.message_id.as_str())
    {
        return Err(invalid_replay_cursor());
    }
    let position = updates
        .iter()
        .position(|notification| {
            let id = match &notification.update {
                wire::SessionUpdate::UserMessage(message) => &message.message_id,
                _ => return false,
            };
            id.to_string() == cursor.message_id
        })
        .ok_or_else(invalid_replay_cursor)?;
    Ok(updates.split_off(position))
}

fn transcript_replay(
    session_id: &wire::SessionId,
    transcript: &[Item],
) -> Vec<wire::UpdateSessionNotification> {
    let mut replay = Vec::with_capacity(transcript.len());
    let mut message_indices: HashMap<(wire::MessageId, bool), usize> = HashMap::new();
    let mut presentation_order: HashMap<wire::MessageId, (String, usize)> = HashMap::new();
    let mut messages: Vec<(wire::MessageId, bool, Vec<wire::ContentBlock>)> = Vec::new();
    for (item_index, item) in transcript.iter().enumerate() {
        if model_switch::is_compact_marker(item) {
            continue;
        }
        let message_id =
            |kind: &str| wire::MessageId::new(format!("{session_id}-replay-{item_index}-{kind}"));
        if crate::compaction::is_compaction_summary(item)
            && matches!(item.kind, ItemKind::User | ItemKind::Developer)
        {
            let content = item
                .parts
                .iter()
                .filter_map(|part| match part {
                    Part::Text(text) => Some(wire::ContentBlock::Text(wire::TextContent::new(
                        crate::compaction::unwrap_compaction_summary(&text.text),
                    ))),
                    other => replay_content(other),
                })
                .collect::<Vec<_>>();
            if !content.is_empty() {
                replay.push(wire::SessionUpdate::CompactionUpdate(
                    wire::CompactionUpdate::new(format!(
                        "{session_id}-replay-{item_index}-compaction"
                    ))
                    .status(wire::CompactionStatus::Completed)
                    .summary(content),
                ));
            }
            continue;
        }
        match item.kind {
            ItemKind::User => {
                let content = item
                    .parts
                    .iter()
                    .filter_map(replay_content)
                    .collect::<Vec<_>>();
                if !content.is_empty() {
                    replay.push(wire::SessionUpdate::UserMessage(
                        wire::UserMessage::new(
                            item.metadata
                                .get(identity::KEY)
                                .and_then(Value::as_str)
                                .map(wire::MessageId::new)
                                .unwrap_or_else(|| message_id("user")),
                        )
                        .content(content),
                    ));
                }
            }
            ItemKind::Assistant => {
                messages.clear();
                for part in &item.parts {
                    if let Part::Reasoning(reasoning) = part
                        && let Some(sections) = reasoning.metadata.get(identity::SECTIONS_KEY)
                        && let Ok(sections) =
                            <Vec<identity::ThoughtSection> as serde::Deserialize>::deserialize(
                                sections,
                            )
                    {
                        for section in sections {
                            if !section.group.is_empty() {
                                presentation_order.insert(
                                    wire::MessageId::new(section.id.clone()),
                                    (section.group, section.order),
                                );
                            }
                            messages.push((
                                wire::MessageId::new(section.id),
                                true,
                                vec![wire::ContentBlock::Text(wire::TextContent::new(
                                    section.text,
                                ))],
                            ));
                        }
                        continue;
                    }
                    let (metadata, thought, content) = match part {
                        Part::Text(text) => (&text.metadata, false, replay_content(part)),
                        Part::Reasoning(reasoning) => (
                            &reasoning.metadata,
                            true,
                            reasoning.summary.as_ref().map(|summary| {
                                wire::ContentBlock::Text(wire::TextContent::new(summary))
                            }),
                        ),
                        _ => continue,
                    };
                    let Some(content) = content else {
                        continue;
                    };
                    let id = metadata
                        .get(identity::KEY)
                        .and_then(Value::as_str)
                        .map(wire::MessageId::new)
                        .unwrap_or_else(|| message_id(if thought { "thought" } else { "agent" }));
                    if !thought
                        && let Some(order) =
                            metadata.get(identity::ORDER_KEY).and_then(Value::as_u64)
                    {
                        presentation_order.insert(id.clone(), (id.to_string(), order as usize));
                    }
                    if let Some(existing) = messages
                        .iter_mut()
                        .find(|(existing, kind, _)| *existing == id && *kind == thought)
                    {
                        existing.2.push(content);
                    } else {
                        messages.push((id, thought, vec![content]));
                    }
                }
                for (id, thought, content) in messages.drain(..) {
                    // One streamed message can span multiple assistant items. Replay
                    // emits a full replacement, so accumulate rather than overwrite it.
                    if let Some(&index) = message_indices.get(&(id.clone(), thought)) {
                        let existing = match &mut replay[index] {
                            wire::SessionUpdate::AgentMessage(message) if !thought => {
                                Some(&mut message.content)
                            }
                            wire::SessionUpdate::AgentThought(message) if thought => {
                                Some(&mut message.content)
                            }
                            _ => None,
                        };
                        if let Some(agent_client_protocol::schema::MaybeUndefined::Value(
                            existing,
                        )) = existing
                        {
                            existing.extend(content);
                            continue;
                        }
                    }
                    let index = replay.len();
                    message_indices.insert((id.clone(), thought), index);
                    replay.push(if thought {
                        wire::SessionUpdate::AgentThought(
                            wire::AgentThought::new(id).content(content),
                        )
                    } else {
                        wire::SessionUpdate::AgentMessage(
                            wire::AgentMessage::new(id).content(content),
                        )
                    });
                }
                for part in &item.parts {
                    if let Part::ToolCall(call) = part {
                        replay.push(wire::SessionUpdate::ToolCallUpdate(
                            wire::ToolCallUpdate::new(wire::ToolCallId::new(call.id.to_string()))
                                .title(call.name.clone())
                                .status(wire::ToolCallStatus::Pending)
                                .raw_input(call.input.clone()),
                        ));
                        if let Some(update) = compose_title_update(call) {
                            replay.push(update);
                        }
                    }
                }
            }
            ItemKind::Tool => {
                for part in &item.parts {
                    if let Part::ToolResult(result) = part {
                        let status = if result.is_error {
                            wire::ToolCallStatus::Failed
                        } else {
                            wire::ToolCallStatus::Completed
                        };
                        replay.push(wire::SessionUpdate::ToolCallUpdate(
                            wire::ToolCallUpdate::new(wire::ToolCallId::new(
                                result.call_id.to_string(),
                            ))
                            .status(status)
                            .raw_output(agentkit_acp::tool_output_raw(&result.output))
                            .content(replay_tool_output_content(&result.output)),
                        ));
                    }
                }
            }
            ItemKind::System | ItemKind::Developer | ItemKind::Context | ItemKind::Notification => {
            }
        }
    }
    // Provider summaries can aggregate sections across final part boundaries.
    // Restore first-seen live message order within each response, without moving
    // user/tool updates or mixing different model responses.
    let mut groups: HashMap<String, Vec<(usize, usize)>> = HashMap::new();
    for (index, update) in replay.iter().enumerate() {
        let id = match update {
            wire::SessionUpdate::AgentMessage(message) => &message.message_id,
            wire::SessionUpdate::AgentThought(message) => &message.message_id,
            _ => continue,
        };
        if let Some((group, order)) = presentation_order.get(id) {
            groups
                .entry(group.clone())
                .or_default()
                .push((index, *order));
        }
    }
    for slots in groups.values() {
        let mut ordered = slots.clone();
        ordered.sort_by_key(|(_, order)| *order);
        let messages = ordered
            .iter()
            .map(|(index, _)| replay[*index].clone())
            .collect::<Vec<_>>();
        for ((index, _), message) in slots.iter().zip(messages) {
            replay[*index] = message;
        }
    }
    replay
        .into_iter()
        .map(|update| wire::UpdateSessionNotification::new(session_id.clone(), update))
        .collect()
}

fn replay_content(part: &Part) -> Option<wire::ContentBlock> {
    if let Part::Text(text) = part {
        return Some(wire::ContentBlock::Text(wire::TextContent::new(
            text.text.clone(),
        )));
    }
    match super::user_replay_content(part)?.content {
        agent_client_protocol::v1::schema::ContentBlock::Text(text) => {
            Some(wire::ContentBlock::Text(wire::TextContent::new(text.text)))
        }
        agent_client_protocol::v1::schema::ContentBlock::Image(image) => Some(
            wire::ContentBlock::Image(wire::ImageContent::new(image.data, image.mime_type)),
        ),
        agent_client_protocol::v1::schema::ContentBlock::Audio(audio) => Some(
            wire::ContentBlock::Audio(wire::AudioContent::new(audio.data, audio.mime_type)),
        ),
        agent_client_protocol::v1::schema::ContentBlock::ResourceLink(link) => {
            let mut converted = wire::ResourceLink::new(link.name, link.uri);
            if let Some(mime_type) = link.mime_type {
                converted = converted.mime_type(mime_type);
            }
            Some(wire::ContentBlock::ResourceLink(converted))
        }
        agent_client_protocol::v1::schema::ContentBlock::Resource(embedded) => {
            let resource = match embedded.resource {
                agent_client_protocol::v1::schema::EmbeddedResourceResource::TextResourceContents(
                    text,
                ) => {
                    let mut converted = wire::TextResourceContents::new(text.text, text.uri);
                    if let Some(mime_type) = text.mime_type {
                        converted = converted.mime_type(mime_type);
                    }
                    wire::EmbeddedResourceResource::TextResourceContents(converted)
                }
                agent_client_protocol::v1::schema::EmbeddedResourceResource::BlobResourceContents(
                    blob,
                ) => {
                    let mut converted = wire::BlobResourceContents::new(blob.blob, blob.uri);
                    if let Some(mime_type) = blob.mime_type {
                        converted = converted.mime_type(mime_type);
                    }
                    wire::EmbeddedResourceResource::BlobResourceContents(converted)
                }
                other => {
                    return serde_json::from_value(
                        serde_json::to_value(
                            agent_client_protocol::v1::schema::ContentBlock::Resource(
                                agent_client_protocol::v1::schema::EmbeddedResource::new(other),
                            ),
                        )
                        .ok()?,
                    )
                    .ok();
                }
            };
            Some(wire::ContentBlock::Resource(wire::EmbeddedResource::new(
                resource,
            )))
        }
        other => serde_json::from_value(serde_json::to_value(other).ok()?).ok(),
    }
}

fn replay_tool_output_content(output: &ToolOutput) -> Option<Vec<wire::ToolCallContent>> {
    let blocks = match output {
        ToolOutput::Text(text) => vec![wire::ContentBlock::Text(wire::TextContent::new(text))],
        ToolOutput::Structured(value) => vec![wire::ContentBlock::Text(wire::TextContent::new(
            value.to_string(),
        ))],
        ToolOutput::Parts(parts) => {
            let content: Vec<_> = parts
                .iter()
                .enumerate()
                .filter_map(|(index, part)| {
                    let block = wire::Content::new(replay_content(part)?)
                        .meta(super::replay_media_meta(index, part));
                    Some(wire::ToolCallContent::Content(Box::new(block)))
                })
                .collect();
            return (!content.is_empty()).then_some(content);
        }
        ToolOutput::Files(files) => files
            .iter()
            .map(|file| wire::ContentBlock::Text(wire::TextContent::new(format!("{file:?}"))))
            .collect(),
    };
    (!blocks.is_empty()).then(|| {
        blocks
            .into_iter()
            .map(|block| wire::ToolCallContent::Content(Box::new(wire::Content::new(block))))
            .collect()
    })
}

pub async fn serve(runtime: Arc<Runtime>) -> Result<(), AcpRuntimeError> {
    let registry = SessionRegistry::new();
    let result = serve_with_registry(runtime, registry.clone()).await;
    registry.shutdown().await;
    result
}

pub async fn serve_with_registry(
    runtime: Arc<Runtime>,
    registry: SessionRegistry,
) -> Result<(), AcpRuntimeError> {
    super::connect_stdio(v2_router(runtime, registry)).await
}

pub(crate) fn http_router(
    runtime: Arc<Runtime>,
    registry: SessionRegistry,
    cors: agent_client_protocol_http::CorsOptions,
) -> axum::Router {
    agent_client_protocol_http::AcpHttpServer::new(move || {
        v2_router(Arc::clone(&runtime), registry.clone())
    })
    .with_options(
        agent_client_protocol_http::ServerOptions::default()
            .with_cors(cors)
            .with_path("/acp/v2")
            .with_health_endpoint(false),
    )
    .into_router()
}

fn v2_router(
    runtime: Arc<Runtime>,
    registry: SessionRegistry,
) -> agent_client_protocol::AgentProtocolRouter {
    agent_client_protocol::Agent
        .protocol_router()
        .with_v2(component(runtime, registry))
}

#[doc(hidden)]
pub fn component(runtime: Arc<Runtime>, registry: SessionRegistry) -> impl ConnectTo<Client> {
    let state = Arc::new(Server::new(runtime, registry));
    agent_client_protocol::Agent
        .v2()
        .name("kit")
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                let storage_epoch = Arc::new(AtomicU64::new(0));
                async move |request: wire::InitializeRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());
                    let storage_state = request.capabilities.meta.as_ref().is_some_and(|meta| {
                        meta.contains_key(crate::events::STORAGE_STATE_CAPABILITY)
                    });
                    async {
                        responder.respond_with_result(state.initialize(request).map_err(sdk_error))
                    }
                    .instrument(span)
                    .await?;
                    let current = storage_epoch.fetch_add(1, Ordering::AcqRel) + 1;
                    if storage_state {
                        let connection = cx.clone();
                        let epoch = Arc::clone(&storage_epoch);
                        cx.spawn(async move {
                            super::storage_feed(epoch, current, |state| {
                                connection.send_notification(state).is_ok()
                            })
                            .await;
                            Ok(())
                        })?;
                    }
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: wire::LoginAuthRequest, responder, _cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());
                    async { responder.respond_with_result(state.login(request)) }
                        .instrument(span)
                        .await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |_request: wire::LogoutAuthRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(_request.meta.as_ref());

                    let state = Arc::clone(&state);
                    cx.spawn(
                        async move {
                            responder.respond_with_result(state.logout().await.map_err(sdk_error))
                        }
                        .instrument(span),
                    )?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: wire::NewSessionRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());

                    let state = Arc::clone(&state);
                    let connection = cx.clone();
                    cx.spawn(
                        async move {
                            match state.new_session(request, connection.clone()).await {
                                Ok((response, activation)) => {
                                    responder.respond(response)?;
                                    let _ = activation.send(());
                                    Ok(())
                                }
                                Err(error) => responder.respond_with_error(sdk_error(error)),
                            }
                        }
                        .instrument(span),
                    )?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: wire::ListSessionsRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());

                    let state = Arc::clone(&state);
                    cx.spawn(
                        async move {
                            responder.respond_with_result(
                                state
                                    .list_sessions(request)
                                    .await
                                    .map_err(list_sessions_error),
                            )
                        }
                        .instrument(span),
                    )?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: wire::ForkSessionRequest, responder, cx| {
                    let state = Arc::clone(&state);
                    let connection = cx.clone();
                    cx.spawn(async move {
                        match state.fork_session(request, connection.clone()).await {
                            Ok(prepared) => {
                                prepared.submit(
                                    |update| connection.send_notification(update),
                                    |response| responder.respond_with_result(response),
                                )?;
                                Ok(())
                            }
                            Err(AcpRuntimeError::Unsupported(detail)) => responder
                                .respond_with_result(Err(
                                    agent_client_protocol::Error::invalid_params().data(detail),
                                )),
                            Err(error) => responder.respond_with_result(Err(sdk_error(error))),
                        }
                    })?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: wire::ResumeSessionRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());

                    let state = Arc::clone(&state);
                    let connection = cx.clone();
                    cx.spawn(
                        async move {
                            match state.resume_session(request, connection.clone()).await {
                                Ok((response, replay, activation)) => {
                                    for update in replay {
                                        connection.send_notification(update)?;
                                    }
                                    responder.respond(response)?;
                                    let _ = activation.send(());
                                    Ok(())
                                }
                                Err(AcpRuntimeError::Unsupported(detail)) => responder
                                    .respond_with_error(
                                        agent_client_protocol::Error::invalid_params().data(detail),
                                    ),
                                Err(error) => responder.respond_with_error(sdk_error(error)),
                            }
                        }
                        .instrument(span),
                    )?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: wire::PromptRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());

                    // Enqueue in receive order, before spawning any work.
                    let pending = match state
                        .enqueue_prompt(request, responder.cancellation())
                        .await
                    {
                        Ok(Either::Left(response)) => return responder.respond(response),
                        Ok(Either::Right(pending)) => pending,
                        Err(error) => return responder.respond_with_error(error),
                    };
                    let connection = cx.clone();
                    cx.spawn(
                        async move {
                            match select(
                                std::pin::pin!(pending.wait()),
                                std::pin::pin!(connection.incoming_closed()),
                            )
                            .await
                            {
                                Either::Left((result, _)) => responder.respond_with_result(result),
                                Either::Right(((), _)) => Ok(()),
                            }
                        }
                        .instrument(span),
                    )?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: wire::SetSessionConfigOptionRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());

                    let dispatch = state.dispatch_config(
                        request,
                        Box::new(move |result| {
                            if let Err(error) = responder.respond_with_result(result) {
                                tracing::debug!(%error, "failed to queue ACP config response");
                            }
                        }),
                    );
                    cx.spawn(
                        async move {
                            dispatch.await;
                            Ok(())
                        }
                        .instrument(span),
                    )?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: DetachComposeRequest, responder, cx| {
                    let state = Arc::clone(&state);
                    cx.spawn(async move {
                        responder.respond_with_result(
                            state.detach_compose(request).await.map_err(sdk_error),
                        )
                    })?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: super::SteerSubagentRequest, responder, cx| {
                    let state = Arc::clone(&state);
                    cx.spawn(async move {
                        responder.respond_with_result(
                            state.steer_subagent(request).await.map_err(sdk_error),
                        )
                    })?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: super::SessionStatusRequest, responder, cx| {
                    let state = Arc::clone(&state);
                    cx.spawn(async move {
                        responder.respond_with_result(
                            state.session_status(request).await.map_err(sdk_error),
                        )
                    })?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: CancelBackgroundRequest, responder, _cx| {
                    responder
                        .respond_with_result(state.cancel_background(request).map_err(sdk_error))
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: UpdateMcpRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());

                    let state = Arc::clone(&state);
                    cx.spawn(
                        async move {
                            responder.respond_with_result(
                                state.update_mcp(request).await.map_err(sdk_error),
                            )
                        }
                        .instrument(span),
                    )?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: FileSearchRequest, responder, cx| {
                    let state = Arc::clone(&state);
                    cx.spawn(async move {
                        responder.respond_with_result(state.search_files(request).await.map_err(
                            |error| {
                                agent_client_protocol::Error::internal_error()
                                    .data(error.to_string())
                            },
                        ))
                    })?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_notification(
            {
                let state = Arc::clone(&state);
                async move |notification: wire::CancelSessionNotification, _cx| {
                    state.cancel(notification).map_err(sdk_error)?;
                    Ok(Handled::Yes)
                }
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: wire::DeleteSessionRequest, responder, cx| {
                    let state = Arc::clone(&state);
                    cx.spawn(async move {
                        responder
                            .respond_with_result(state.delete(request).await.map_err(sdk_error))
                    })?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: wire::CloseSessionRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());

                    let state = Arc::clone(&state);
                    cx.spawn(
                        async move {
                            responder
                                .respond_with_result(state.close(request).await.map_err(sdk_error))
                        }
                        .instrument(span),
                    )?;
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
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
    use crate::ahp::PromptHookBuilder as _;

    include!("v2/identity_tests.rs");
    #[test]
    fn catalog_matches_providers_detects_logins_and_logouts() {
        let group = |provider| crate::provider::ModelGroup {
            provider,
            models: Vec::new(),
            context_windows: Default::default(),
        };
        let catalog = [group(ProviderKind::OpenAiSubscription)];
        assert!(catalog_matches_providers(
            &catalog,
            &[ProviderKind::OpenAiSubscription]
        ));
        assert!(!catalog_matches_providers(
            &catalog,
            &[ProviderKind::OpenAiSubscription, ProviderKind::Anthropic]
        ));
        assert!(!catalog_matches_providers(&catalog, &[]));
    }

    #[test]
    fn compose_title_replay_preserves_identity_and_trims_intent() {
        let call = agentkit_core::ToolCallPart::new(
            "call",
            "compose",
            serde_json::json!({"script": "return 1", "intent": "  Checking files  "}),
        );
        let replay = transcript_replay(
            &wire::SessionId::new("session"),
            &[Item::new(ItemKind::Assistant, vec![Part::ToolCall(call)])],
        );
        assert_eq!(replay.len(), 2);
        assert!(
            matches!(&replay[0].update, wire::SessionUpdate::ToolCallUpdate(call)
            if call.title.value().map(String::as_str) == Some("compose"))
        );
        assert!(
            matches!(&replay[1].update, wire::SessionUpdate::ToolCallUpdate(call)
            if call.title.value().map(String::as_str) == Some("Checking files"))
        );
    }

    use std::{
        collections::VecDeque,
        sync::{atomic::AtomicUsize, mpsc as std_mpsc},
    };

    use serde_json::json;

    use agent_client_protocol::schema::MaybeUndefined;
    use agentkit_core::{DataRef, MetadataMap, Modality, TurnCancellation, Usage};
    use agentkit_loop::{
        Agent, ModelAdapter, ModelTurn, ModelTurnEvent, ModelTurnResult, SessionConfig,
        TurnRequest, TurnResult,
    };
    use agentkit_task_manager::{AsyncTaskManager, RoutingDecision, TaskManager};
    use agentkit_tools_core::{ToolAnnotations, ToolName, ToolRegistry, ToolSpec};
    use tokio::time::{Duration, timeout};

    use super::*;
    use crate::protocols::acp::tests::{BlockingTool, ScriptAdapter};

    fn terminal_auth_initialize_request() -> wire::InitializeRequest {
        wire::InitializeRequest::new(
            wire::ProtocolVersion::V2,
            wire::Implementation::new("test-client", "0"),
        )
        .capabilities(wire::ClientCapabilities::new().auth(
            wire::ClientAuthCapabilities::new().terminal(wire::TerminalAuthCapabilities::new()),
        ))
    }

    fn terminal_auth_method_ids(methods: &[wire::AuthMethod]) -> Vec<&str> {
        methods
            .iter()
            .map(|method| match method {
                wire::AuthMethod::Terminal(method) => method.method_id.0.as_ref(),
                _ => unreachable!("only terminal methods are advertised"),
            })
            .collect()
    }

    impl Server {
        async fn set_config(
            &self,
            request: wire::SetSessionConfigOptionRequest,
        ) -> Result<wire::SetSessionConfigOptionResponse, agent_client_protocol::Error> {
            let (reply, response) = oneshot::channel();
            self.dispatch_config(
                request,
                Box::new(move |result| {
                    let _ = reply.send(result);
                }),
            )
            .await;
            response.await.unwrap()
        }
    }

    #[tokio::test]
    async fn end_turn_usage_is_projected_only_on_idle() {
        let sink = RecordingSink::default();
        let activity = native_activity(wire::SessionId::new("usage-idle"), sink.clone());
        activity.observe(&AgentEvent::TurnStarted {
            session_id: SessionId::new("usage-idle"),
            turn_id: agentkit_core::TurnId::new("usage-turn"),
        });
        activity.begin_request();
        activity.record_usage(
            agentkit_core::TokenUsage::new(12, 8)
                .with_reasoning_tokens(3)
                .with_cached_input_tokens(5)
                .with_cache_write_input_tokens(2),
        );
        activity
            .settle(Some(FinishReason::Cancelled), None)
            .unwrap();
        let updates = sink.updates.lock().unwrap();
        assert_eq!(updates.len(), 2);
        let wire::SessionUpdate::StateUpdate(wire::StateUpdate::Idle(idle)) = &updates[1].update
        else {
            panic!("expected terminal idle");
        };
        let usage = idle.usage.as_ref().unwrap();
        assert_eq!(usage.total_tokens, 20);
        assert_eq!(usage.input_tokens, 12);
        assert_eq!(usage.output_tokens, 8);
        assert_eq!(usage.thought_tokens, Some(3));
        assert_eq!(usage.cached_read_tokens, Some(5));
        assert_eq!(usage.cached_write_tokens, Some(2));
    }

    #[test]
    fn retry_notices_reach_v2_sink_without_results_or_replacements() {
        use agentkit_loop::{
            ProviderClassification, ProviderFailure, ProviderFailureReason, ProviderRetryEvent,
            ProviderRoute, RetryAccounting, RetryProgress,
        };
        use std::time::Duration;

        for succeeded in [true, false] {
            let integration = AcpIntegration::default();
            let recording = RecordingSink::default();
            let sink = ResponseReplacementSink::new(recording.clone());
            let session_id = wire::SessionId::new("retry-test");
            let loop_id = SessionId::new("retry-test-loop");
            let observer = ResponseReplacementObserver::new(
                integration,
                sink.clone(),
                session_id.clone(),
                native_activity(session_id.clone(), sink),
            );
            let scheduled =
                AgentEvent::ProviderRetry(ProviderRetryEvent::Scheduled(RetryProgress {
                    route: ProviderRoute::OpenAiChatGptResponses,
                    reason: ProviderFailureReason::Transport,
                    upstream: ProviderClassification::default(),
                    accounting: RetryAccounting {
                        attempts: 2,
                        completed_backoff: Duration::from_millis(125),
                        elapsed: Duration::from_millis(300),
                    },
                    next_delay: Duration::from_millis(250),
                }));
            let terminal_accounting = RetryAccounting {
                attempts: 3,
                completed_backoff: Duration::from_millis(375),
                elapsed: Duration::from_millis(800),
            };
            let terminal = AgentEvent::ProviderRetry(if succeeded {
                ProviderRetryEvent::Succeeded {
                    route: ProviderRoute::OpenAiChatGptResponses,
                    accounting: terminal_accounting,
                }
            } else {
                ProviderRetryEvent::Stopped(ProviderFailure {
                    last_attempt_reason: None,
                    route: ProviderRoute::OpenAiChatGptResponses,
                    reason: ProviderFailureReason::RetryExhausted,
                    upstream: ProviderClassification::default(),
                    accounting: terminal_accounting,
                })
            });
            // A repeated terminal observation must not add a second outcome.
            for event in [scheduled, terminal.clone(), terminal] {
                observer.handle_event(&ObservedEvent {
                    session_id: Arc::new(loop_id.clone()),
                    event,
                });
            }
            // Retry notices must not become tracked response content that a
            // supersession clears or replaces with an empty model message.
            observer.handle_event(&ObservedEvent {
                session_id: Arc::new(loop_id.clone()),
                event: AgentEvent::ResponseAttemptSuperseded,
            });
            let notifications = recording.updates.lock().unwrap();
            let updates: Vec<_> = notifications
                .iter()
                .map(|notification| {
                    assert_eq!(notification.session_id, session_id);
                    notification.update.clone()
                })
                .collect();
            // Retry accounting is activity only: no model, usage, or idle result.
            assert_eq!(updates.len(), 2);
            let scheduled = serde_json::to_value(&updates[0]).unwrap();
            assert_eq!(scheduled["sessionUpdate"], "notice");
            assert_eq!(scheduled["title"], "Retrying ChatGPT in 250 ms");
            assert_eq!(
                scheduled["description"],
                "Attempt 2: Connection failed. Total retry delay: 125 ms."
            );
            assert_eq!(scheduled["_meta"]["kit/providerRetry"]["attempts"], 2);
            let terminal = serde_json::to_value(&updates[1]).unwrap();
            assert_eq!(terminal["sessionUpdate"], "notice");
            assert_eq!(
                terminal["severity"],
                if succeeded { "info" } else { "warning" }
            );
            assert_eq!(
                terminal["title"],
                if succeeded {
                    "ChatGPT responded after 3 attempts"
                } else {
                    "Stopped retrying ChatGPT after 3 attempts"
                }
            );
            assert!(
                terminal["description"]
                    .as_str()
                    .unwrap()
                    .ends_with("375 ms.")
            );
            assert_eq!(
                terminal["_meta"]["kit/providerRetry"]["completed_backoff_ms"],
                375
            );
        }
    }

    #[derive(Clone, Default)]
    struct RecordingSink {
        updates: Arc<Mutex<Vec<wire::UpdateSessionNotification>>>,
        flushes: Arc<AtomicU64>,
        fail_flush: Arc<AtomicBool>,
        fail_user: Arc<AtomicBool>,
        fail_running: Arc<AtomicBool>,
    }

    #[async_trait]
    impl AcpSessionUpdateSink for RecordingSink {
        fn update(
            &self,
            notification: wire::UpdateSessionNotification,
        ) -> Result<(), AcpRuntimeError> {
            if matches!(
                notification.update,
                wire::SessionUpdate::StateUpdate(wire::StateUpdate::Running(_))
            ) && self.fail_running.load(Ordering::Relaxed)
            {
                return Err(AcpRuntimeError::ClientClosed);
            }
            if matches!(notification.update, wire::SessionUpdate::UserMessage(_))
                && self.fail_user.load(Ordering::Relaxed)
            {
                return Err(AcpRuntimeError::ClientClosed);
            }
            self.updates.lock().unwrap().push(notification);
            Ok(())
        }

        async fn update_acknowledged(
            &self,
            notification: wire::UpdateSessionNotification,
        ) -> Result<(), AcpRuntimeError> {
            self.update(notification)
        }

        async fn flush(&self) -> Result<(), AcpRuntimeError> {
            self.flushes.fetch_add(1, Ordering::Relaxed);
            if self.fail_flush.load(Ordering::Relaxed) {
                Err(AcpRuntimeError::ClientClosed)
            } else {
                Ok(())
            }
        }
    }

    fn assert_error_notice(update: &wire::SessionUpdate, detail: &str) {
        let wire::SessionUpdate::Notice(notice) = update else {
            panic!("expected an error notice, got {update:?}");
        };
        assert_eq!(notice.severity, wire::NoticeSeverity::Error);
        assert_eq!(notice.title, "Turn failed");
        assert_eq!(notice.meta.as_ref().unwrap()["kit/turnFailure"], true);
        assert!(notice.description.as_deref().unwrap().contains(detail));
    }

    fn assert_running_then_idle(
        updates: &[wire::UpdateSessionNotification],
        stop_reason: wire::StopReason,
    ) {
        assert!(matches!(
            updates.first().map(|update| &update.update),
            Some(wire::SessionUpdate::StateUpdate(
                wire::StateUpdate::Running(_)
            ))
        ));
        assert!(matches!(
            updates.last().map(|update| &update.update),
            Some(wire::SessionUpdate::StateUpdate(wire::StateUpdate::Idle(
                idle
            ))) if idle.stop_reason.as_ref() == Some(&stop_reason)
        ));
        assert_eq!(
            updates
                .iter()
                .filter(|update| matches!(update.update, wire::SessionUpdate::StateUpdate(_)))
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn hook_messages_use_registered_v2_observer_message_sink() {
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("v2-hook-message-test");
        let activity = native_activity(session_id.clone(), sink.clone());
        let observer = ResponseReplacementObserver::new(
            AcpIntegration::default(),
            sink,
            session_id.clone(),
            activity,
        );
        let (hooks, backend) = crate::ahp::test_support::hooks(vec![
            crate::ahp::test_support::intercept(&["context.compact.before"]),
        ]);
        let observer = observer.with_hook_messages(
            Some(&hooks),
            crate::protocols::acp::hook_notices::HookNotices::default(),
        );
        backend.respond(
            "context.compact.before",
            json!([
                {"type": "message", "text": "First notice\nSecond line"},
                {"type": "message", "text": " "},
                {"type": "message", "text": "Second notice"},
            ]),
        );
        hooks
            .compact_before(&session_id.to_string(), &[], true, "summarize", None)
            .await;
        observer.clear_current();
        let updates = recording.updates.lock().unwrap();
        assert_eq!(updates.len(), 2);
        for (notification, title) in updates
            .iter()
            .zip(["First notice\nSecond line", "Second notice"])
        {
            assert_eq!(notification.session_id, session_id);
            let wire::SessionUpdate::Notice(notice) = &notification.update else {
                panic!("expected a hook notice");
            };
            assert_eq!(notice.severity, wire::NoticeSeverity::Info);
            assert_eq!(notice.description, None);
            assert_eq!(notice.title, title);
            assert_eq!(notice.meta.as_ref().unwrap()["kit/hook"], true);
        }
    }

    #[tokio::test]
    async fn hook_transport_failures_use_v2_notices_with_policy_severity() {
        use crate::ahp::test_support::{
            UnreachableBackend, hooks_with_backend, intercept, observe,
        };

        let event = "context.compact.before";
        let mut fail_open = intercept(&[event]);
        fail_open["failurePolicy"] = json!("fail-open");
        for (subscription, severity) in [
            (observe(&[event]), wire::NoticeSeverity::Warning),
            (fail_open, wire::NoticeSeverity::Warning),
            (intercept(&[event]), wire::NoticeSeverity::Error),
        ] {
            let recording = RecordingSink::default();
            let sink = ResponseReplacementSink::new(recording.clone());
            let session_id = wire::SessionId::new("v2-hook-failure-test");
            let activity = native_activity(session_id.clone(), sink.clone());
            let hooks = hooks_with_backend(vec![subscription], Arc::new(UnreachableBackend));
            let notices = crate::protocols::acp::hook_notices::HookNotices::default();
            let _observer = ResponseReplacementObserver::new(
                AcpIntegration::default(),
                sink.clone(),
                session_id.clone(),
                activity,
            )
            .with_hook_messages(Some(&hooks), notices.clone());

            let outcome = hooks
                .compact_before(&session_id.to_string(), &[], true, "summarize", None)
                .await;
            let blocked = severity == wire::NoticeSeverity::Error;
            assert_eq!(
                matches!(outcome, Some(crate::ahp::Compaction::Denied(_))),
                blocked
            );
            assert!(recording.updates.lock().unwrap().is_empty());
            notices
                .activate(|level, text| notify_hook_message(&sink.inner, &session_id, level, text));
            let updates = recording.updates.lock().unwrap();
            let [notification] = updates.as_slice() else {
                panic!("expected exactly one hook failure notice, got {updates:?}");
            };
            assert_eq!(notification.session_id, session_id);
            let wire::SessionUpdate::Notice(notice) = &notification.update else {
                panic!("expected notice, got {:?}", notification.update);
            };
            assert_eq!(notice.severity, severity);
            assert!(notice.title.contains(event));
            assert_eq!(notice.meta.as_ref().unwrap()["kit/hook"], true);
            let description = notice.description.as_deref().unwrap();
            assert!(description.contains("dev.kit.test"));
            assert!(description.contains("Check the configured command or endpoint"));
            assert!(!description.contains("private backend detail"));
        }
    }

    #[test]
    fn observer_reports_usage_with_a_known_context_window() {
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let activity = native_activity(wire::SessionId::new("usage-session"), sink.clone());
        let observer = ResponseReplacementObserver::new(
            AcpIntegration::default(),
            sink,
            wire::SessionId::new("usage-session"),
            activity.clone(),
        );
        let loop_session_id = SessionId::new("usage-loop");
        let emit = |usage| {
            observer.handle_event(&ObservedEvent {
                session_id: Arc::new(loop_session_id.clone()),
                event: AgentEvent::UsageUpdated(usage),
            });
        };

        emit(agentkit_core::Usage::new(agentkit_core::TokenUsage::new(
            10, 2,
        )));
        emit(
            agentkit_core::Usage::new(agentkit_core::TokenUsage::new(50_000, 3_000)).with_metadata(
                MetadataMap::from([("context_window".into(), json!(272_000))]),
            ),
        );

        let updates = recording.updates.lock().unwrap();
        assert_eq!(updates.len(), 1);
        let wire::SessionUpdate::UsageUpdate(usage) = &updates[0].update else {
            panic!("expected usage update, got {:?}", updates[0].update);
        };
        assert_eq!(usage.used, 53_000);
        assert_eq!(usage.size, 272_000);
        assert!(usage.cost.is_undefined());
        assert!(serde_json::to_value(usage).unwrap().get("cost").is_none());
    }

    #[tokio::test]
    async fn session_cost_terminal_publication_clears_superseded_amount() {
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("cost-session");
        let activity = native_activity(session_id.clone(), sink.clone());
        let observer = ResponseReplacementObserver::new(
            AcpIntegration::default(),
            sink,
            session_id,
            activity.clone(),
        );
        let emit = |event| {
            observer.handle_event(&ObservedEvent {
                session_id: Arc::new(SessionId::new("cost-loop")),
                event,
            })
        };
        activity
            .execute(
                ExecutionOrigin::Prompt,
                async {
                    emit(AgentEvent::TurnStarted {
                        session_id: SessionId::new("cost-loop"),
                        turn_id: agentkit_core::TurnId::new("cost-turn"),
                    });
                    activity.begin_request();
                    let usage = Usage::new(agentkit_core::TokenUsage::new(10, 2))
                        .with_cost(agentkit_core::CostUsage::new(2.0, "USD"))
                        .with_metadata(MetadataMap::from([("context_window".into(), json!(1000))]));
                    activity.record_cost(&usage);
                    emit(AgentEvent::UsageUpdated(usage));
                    emit(AgentEvent::ResponseAttemptSuperseded);
                    activity.begin_request();
                    let usage = Usage::new(agentkit_core::TokenUsage::new(20, 4));
                    activity.record_cost(&usage);
                    emit(AgentEvent::UsageUpdated(usage));
                    Ok(())
                },
                |_| None,
            )
            .await
            .unwrap();
        let updates = recording.updates.lock().unwrap();
        let costs: Vec<_> = updates
            .iter()
            .filter_map(|update| {
                let wire::SessionUpdate::UsageUpdate(usage) = &update.update else {
                    return None;
                };
                Some(serde_json::to_value(usage).unwrap())
            })
            .collect();
        assert_eq!(costs[0]["cost"]["amount"], 2.0);
        assert_eq!(
            costs.last().unwrap().get("cost"),
            Some(&serde_json::Value::Null)
        );
        assert!(matches!(
            updates.last().unwrap().update,
            wire::SessionUpdate::StateUpdate(wire::StateUpdate::Idle(_))
        ));
    }

    #[tokio::test]
    async fn session_cost_restored_session_never_reports_partial_total() {
        let recording = RecordingSink::default();
        let activity = native_activity(wire::SessionId::new("restored-cost"), recording.clone());
        activity.invalidate_session_cost();
        activity
            .execute(
                ExecutionOrigin::Prompt,
                async {
                    activity.observe(&AgentEvent::TurnStarted {
                        session_id: SessionId::new("restored-cost"),
                        turn_id: agentkit_core::TurnId::new("turn"),
                    });
                    activity.begin_request();
                    activity.record_cost(
                        &Usage::new(agentkit_core::TokenUsage::new(10, 2))
                            .with_cost(agentkit_core::CostUsage::new(2.0, "USD"))
                            .with_metadata(MetadataMap::from([(
                                "context_window".into(),
                                json!(1000),
                            )])),
                    );
                    Ok(())
                },
                |_| None,
            )
            .await
            .unwrap();
        let updates = recording.updates.lock().unwrap();
        let usage = updates
            .iter()
            .find_map(|update| match &update.update {
                wire::SessionUpdate::UsageUpdate(usage) => Some(usage),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            serde_json::to_value(usage).unwrap().get("cost"),
            Some(&serde_json::Value::Null)
        );
    }

    #[tokio::test]
    async fn late_title_cost_refreshes_idle_usage_without_a_new_turn() {
        let sink = RecordingSink::default();
        let id = wire::SessionId::new("title-cost");
        let activity = native_activity(id.clone(), sink.clone());
        activity.observe(&AgentEvent::TurnStarted {
            session_id: SessionId::new("title-cost"),
            turn_id: agentkit_core::TurnId::new("first"),
        });
        activity.begin_request();
        activity.record_cost(
            &Usage::new(agentkit_core::TokenUsage::new(10, 2))
                .with_cost(agentkit_core::CostUsage::new(2.0, "USD"))
                .with_metadata(MetadataMap::from([("context_window".into(), json!(1000))])),
        );
        activity
            .settle(Some(FinishReason::Cancelled), None)
            .unwrap();
        activity.record_title_cost(agentkit_core::CostUsage::new(0.25, "USD"));
        publish_late_title_cost(&activity, &id, &sink).await;
        let updates = sink.updates.lock().unwrap();
        let [_, _, idle, late] = updates.as_slice() else {
            panic!("expected one update after idle")
        };
        assert!(matches!(
            &idle.update,
            wire::SessionUpdate::StateUpdate(wire::StateUpdate::Idle(_))
        ));
        let wire::SessionUpdate::UsageUpdate(usage) = &late.update else {
            panic!("missing late charge")
        };
        let value = serde_json::to_value(usage).unwrap();
        assert_eq!(value["cost"]["amount"], 2.25);
        assert_eq!(value["used"], 12);
        assert_eq!(value["size"], 1000);
    }

    #[test]
    fn usage_update_preserves_reported_cost() {
        for (amount, currency) in [(0.125, "USD"), (0.0, "EUR")] {
            let usage = Usage::new(agentkit_core::TokenUsage::new(50, 3))
                .with_cost(agentkit_core::CostUsage::new(amount, currency))
                .with_metadata(MetadataMap::from([(
                    "context_window".into(),
                    json!(272_000),
                )]));
            let mut snapshot = super::super::usage::SessionUsage::default();
            snapshot.update_context(&usage);
            snapshot.cost.add(usage.cost.clone());
            let update = snapshot.v2().expect("known context window");
            let value = serde_json::to_value(update).unwrap();
            assert_eq!(
                value["cost"],
                json!({"amount": amount, "currency": currency})
            );
            assert_eq!(value["used"], 53);
            assert_eq!(value["size"], 272_000);
        }
    }

    #[test]
    fn reasoning_parts_use_separate_thought_message_ids() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("thought-session");
        let activity = native_activity(session_id.clone(), sink.clone());
        let loop_session_id = SessionId::new("thought-loop");
        let _handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                loop_session_id.clone(),
                sink.clone(),
            ))
            .unwrap();
        let observer =
            ResponseReplacementObserver::new(integration, sink, session_id, activity.clone());
        let emit = |delta| {
            observer.handle_event(&ObservedEvent {
                session_id: Arc::new(loop_session_id.clone()),
                event: AgentEvent::ContentDelta(delta),
            });
        };

        let first = PartId::new("reasoning-1");
        let second = PartId::new("reasoning-2");
        emit(Delta::BeginPart {
            part_id: first.clone(),
            kind: PartKind::Reasoning,
        });
        for chunk in ["first", " continued"] {
            emit(Delta::AppendText {
                part_id: first.clone(),
                chunk: chunk.into(),
            });
        }
        emit(Delta::BeginPart {
            part_id: second.clone(),
            kind: PartKind::Reasoning,
        });
        emit(Delta::AppendText {
            part_id: second,
            chunk: "second".into(),
        });

        let updates = recording.updates.lock().unwrap();
        let ids = updates
            .iter()
            .map(|notification| match &notification.update {
                wire::SessionUpdate::AgentThoughtChunk(chunk) => chunk.message_id.clone(),
                update => panic!("expected thought chunk, got {update:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), 3);
        assert_eq!(ids[0], ids[1]);
        assert_ne!(ids[0], ids[2]);
    }

    #[test]
    fn response_replacement_clears_and_remaps_message_ids_in_new_chunk_order() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("replacement-session");
        let activity = native_activity(session_id.clone(), sink.clone());
        let loop_session_id = SessionId::new("replacement-loop");
        let _handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                loop_session_id.clone(),
                sink.clone(),
            ))
            .unwrap();
        let observer = ResponseReplacementObserver::new(
            integration,
            sink,
            session_id.clone(),
            activity.clone(),
        );
        let emit = |event| {
            observer.handle_event(&ObservedEvent {
                session_id: Arc::new(loop_session_id.clone()),
                event,
            });
        };

        emit(AgentEvent::TurnStarted {
            session_id: loop_session_id.clone(),
            turn_id: agentkit_core::TurnId::new("turn-1"),
        });
        emit(AgentEvent::ContentDelta(agentkit_core::Delta::BeginPart {
            part_id: agentkit_core::PartId::new("message-1"),
            kind: agentkit_core::PartKind::Text,
        }));
        emit(AgentEvent::ContentDelta(agentkit_core::Delta::AppendText {
            part_id: agentkit_core::PartId::new("message-1"),
            chunk: "old answer".into(),
        }));
        emit(AgentEvent::ResponseAttemptSuperseded);
        emit(AgentEvent::ContentDelta(agentkit_core::Delta::BeginPart {
            part_id: agentkit_core::PartId::new("thought-2"),
            kind: agentkit_core::PartKind::Reasoning,
        }));
        emit(AgentEvent::ContentDelta(agentkit_core::Delta::AppendText {
            part_id: agentkit_core::PartId::new("thought-2"),
            chunk: "new ".into(),
        }));
        emit(AgentEvent::ContentDelta(agentkit_core::Delta::AppendText {
            part_id: agentkit_core::PartId::new("thought-2"),
            chunk: "thought".into(),
        }));
        emit(AgentEvent::ContentDelta(agentkit_core::Delta::BeginPart {
            part_id: agentkit_core::PartId::new("message-2"),
            kind: agentkit_core::PartKind::Text,
        }));
        emit(AgentEvent::ContentDelta(agentkit_core::Delta::AppendText {
            part_id: agentkit_core::PartId::new("message-2"),
            chunk: "new ".into(),
        }));
        emit(AgentEvent::ContentDelta(agentkit_core::Delta::AppendText {
            part_id: agentkit_core::PartId::new("message-2"),
            chunk: "answer".into(),
        }));

        let recorded = recording.updates.lock().unwrap();
        assert!(matches!(
            recorded[0].update,
            wire::SessionUpdate::StateUpdate(wire::StateUpdate::Running(_))
        ));
        let updates = &recorded[1..];
        assert_eq!(updates.len(), 6);
        let stale_message_id = match &updates[0].update {
            wire::SessionUpdate::AgentMessageChunk(chunk) => chunk.message_id.clone(),
            update => panic!("expected stale message chunk, got {update:?}"),
        };
        assert!(matches!(
            &updates[1].update,
            wire::SessionUpdate::AgentMessage(message)
                if message.message_id == stale_message_id
                    && message.content.value().is_some_and(Vec::is_empty)
        ));
        let thought_id = match &updates[2].update {
            wire::SessionUpdate::AgentThoughtChunk(chunk) => chunk.message_id.clone(),
            update => panic!("expected replacement thought chunk, got {update:?}"),
        };
        assert!(matches!(
            &updates[3].update,
            wire::SessionUpdate::AgentThoughtChunk(chunk) if chunk.message_id == thought_id
        ));
        let replacement_message_id = match &updates[4].update {
            wire::SessionUpdate::AgentMessageChunk(chunk) => chunk.message_id.clone(),
            update => panic!("expected replacement message chunk, got {update:?}"),
        };
        assert_ne!(replacement_message_id, stale_message_id);
        assert_ne!(replacement_message_id, thought_id);
        assert!(matches!(
            &updates[5].update,
            wire::SessionUpdate::AgentMessageChunk(chunk)
                if chunk.message_id == replacement_message_id
        ));
        drop(recorded);

        emit(AgentEvent::ResponseAttemptSuperseded);
        emit(AgentEvent::ContentDelta(agentkit_core::Delta::BeginPart {
            part_id: agentkit_core::PartId::new("message-3"),
            kind: agentkit_core::PartKind::Text,
        }));
        emit(AgentEvent::ContentDelta(agentkit_core::Delta::AppendText {
            part_id: agentkit_core::PartId::new("message-3"),
            chunk: "third answer".into(),
        }));
        let recorded = recording.updates.lock().unwrap();
        assert!(matches!(
            recorded[0].update,
            wire::SessionUpdate::StateUpdate(wire::StateUpdate::Running(_))
        ));
        let updates = &recorded[1..];
        assert_eq!(updates.len(), 9);
        assert!(matches!(
            &updates[6].update,
            wire::SessionUpdate::AgentMessage(message)
                if message.message_id == replacement_message_id
                    && message.content.value().is_some_and(Vec::is_empty)
        ));
        assert!(matches!(
            &updates[7].update,
            wire::SessionUpdate::AgentThought(message)
                if message.message_id == thought_id
                    && message.content.value().is_some_and(Vec::is_empty)
        ));
        assert!(matches!(
            &updates[8].update,
            wire::SessionUpdate::AgentMessageChunk(chunk)
                if chunk.message_id != replacement_message_id
                    && chunk.message_id != stale_message_id
        ));
        drop(recorded);

        emit(AgentEvent::TurnStarted {
            session_id: loop_session_id.clone(),
            turn_id: agentkit_core::TurnId::new("turn-2"),
        });
        emit(AgentEvent::ResponseAttemptSuperseded);
        assert_eq!(recording.updates.lock().unwrap().len(), 10);
    }

    #[test]
    fn response_replacement_preserves_streamed_messages_when_turn_is_cancelled() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("cancelled-replacement-session");
        let activity = native_activity(session_id.clone(), sink.clone());
        let loop_session_id = SessionId::new("cancelled-replacement-loop");
        let _handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                loop_session_id.clone(),
                sink.clone(),
            ))
            .unwrap();
        let observer =
            ResponseReplacementObserver::new(integration, sink, session_id, activity.clone());
        let emit = |event| {
            observer.handle_event(&ObservedEvent {
                session_id: Arc::new(loop_session_id.clone()),
                event,
            });
        };
        let emit_part = |part_id: &str, kind, chunk: &str| {
            emit(AgentEvent::ContentDelta(agentkit_core::Delta::BeginPart {
                part_id: agentkit_core::PartId::new(part_id),
                kind,
            }));
            emit(AgentEvent::ContentDelta(agentkit_core::Delta::AppendText {
                part_id: agentkit_core::PartId::new(part_id),
                chunk: chunk.into(),
            }));
        };
        let finish = |turn_id, finish_reason| {
            AgentEvent::TurnFinished(Box::new(TurnResult {
                turn_id: agentkit_core::TurnId::new(turn_id),
                finish_reason,
                items: Vec::new(),
                usage: None,
                metadata: MetadataMap::new(),
            }))
        };

        emit(AgentEvent::TurnStarted {
            session_id: loop_session_id.clone(),
            turn_id: agentkit_core::TurnId::new("turn-1"),
        });
        emit_part("message-1", agentkit_core::PartKind::Text, "answer");
        emit_part("thought-1", agentkit_core::PartKind::Reasoning, "thinking");
        emit(finish("turn-1", FinishReason::Cancelled));

        let recorded = recording.updates.lock().unwrap();
        assert!(matches!(
            recorded[0].update,
            wire::SessionUpdate::StateUpdate(wire::StateUpdate::Running(_))
        ));
        let updates = &recorded[1..];
        assert_eq!(updates.len(), 2);
        assert!(matches!(
            &updates[0].update,
            wire::SessionUpdate::AgentMessageChunk(chunk)
                if chunk.content == wire::ContentBlock::Text(wire::TextContent::new("answer"))
        ));
        assert!(matches!(
            &updates[1].update,
            wire::SessionUpdate::AgentThoughtChunk(chunk)
                if chunk.content == wire::ContentBlock::Text(wire::TextContent::new("thinking"))
        ));
        drop(recorded);

        emit(AgentEvent::TurnStarted {
            session_id: loop_session_id.clone(),
            turn_id: agentkit_core::TurnId::new("turn-2"),
        });
        emit_part("message-2", agentkit_core::PartKind::Text, "completed");
        emit(finish("turn-2", FinishReason::Completed));
        assert_eq!(recording.updates.lock().unwrap().len(), 4);

        emit(AgentEvent::TurnStarted {
            session_id: loop_session_id.clone(),
            turn_id: agentkit_core::TurnId::new("turn-3"),
        });
        emit(AgentEvent::ResponseAttemptSuperseded);
        emit_part(
            "message-3",
            agentkit_core::PartKind::Text,
            "partial replacement",
        );
        emit(finish("turn-3", FinishReason::Cancelled));

        let recorded = recording.updates.lock().unwrap();
        assert!(matches!(
            recorded[0].update,
            wire::SessionUpdate::StateUpdate(wire::StateUpdate::Running(_))
        ));
        let updates = &recorded[1..];
        assert_eq!(updates.len(), 4);
        assert!(matches!(
            &updates[3].update,
            wire::SessionUpdate::AgentMessageChunk(chunk)
                if chunk.content
                    == wire::ContentBlock::Text(wire::TextContent::new("partial replacement"))
        ));
    }

    #[derive(Clone, Copy)]
    enum TestOutcome {
        ToolThenContent,
        PersistentThenError { truncated: bool },
        Content,
        FinishError,
        ProviderError,
    }

    struct TestAdapter {
        outcome: TestOutcome,
        turns: Arc<AtomicU64>,
        interrupt: Option<AcpSessionHandle>,
    }

    struct TestSession {
        outcome: TestOutcome,
        turns: Arc<AtomicU64>,
        interrupt: Option<AcpSessionHandle>,
    }

    // A fake at the real provider boundary records the actual model transcript.
    type RecordedRequests = Arc<Mutex<Vec<Vec<Arc<Item>>>>>;

    struct RecordingModelAdapter {
        inner: TestAdapter,
        requests: RecordedRequests,
    }
    struct RecordingModelSession {
        inner: TestSession,
        requests: RecordedRequests,
    }
    impl ModelAdapter for RecordingModelAdapter {
        type Session = RecordingModelSession;
        async fn start_session(&self, config: SessionConfig) -> Result<Self::Session, LoopError> {
            Ok(RecordingModelSession {
                inner: self.inner.start_session(config).await?,
                requests: self.requests.clone(),
            })
        }
    }
    impl ModelSession for RecordingModelSession {
        type Turn = TestTurn;
        async fn begin_turn(
            &mut self,
            request: TurnRequest,
            cancellation: Option<&TurnCancellation>,
        ) -> Result<Self::Turn, LoopError> {
            let transcript = request.transcript.clone();
            self.requests.lock().unwrap().push(transcript);
            self.inner.begin_turn(request, cancellation).await
        }
    }

    struct TestTurn {
        events: VecDeque<ModelTurnEvent>,
    }

    struct StreamingCancellationAdapter {
        interrupt: AcpSessionHandle,
    }

    struct StreamingCancellationSession {
        interrupt: AcpSessionHandle,
    }

    struct StreamingCancellationTurn {
        interrupt: AcpSessionHandle,
        next: u8,
    }

    impl ModelAdapter for StreamingCancellationAdapter {
        type Session = StreamingCancellationSession;

        async fn start_session(&self, _config: SessionConfig) -> Result<Self::Session, LoopError> {
            Ok(StreamingCancellationSession {
                interrupt: self.interrupt.clone(),
            })
        }
    }

    impl ModelSession for StreamingCancellationSession {
        type Turn = StreamingCancellationTurn;

        async fn begin_turn(
            &mut self,
            _request: TurnRequest,
            _cancellation: Option<&TurnCancellation>,
        ) -> Result<Self::Turn, LoopError> {
            Ok(StreamingCancellationTurn {
                interrupt: self.interrupt.clone(),
                next: 0,
            })
        }
    }

    impl ModelTurn for StreamingCancellationTurn {
        async fn next_event(
            &mut self,
            _cancellation: Option<&TurnCancellation>,
        ) -> Result<Option<ModelTurnEvent>, LoopError> {
            let event = match self.next {
                0 => ModelTurnEvent::Delta(agentkit_core::Delta::BeginPart {
                    part_id: agentkit_core::PartId::new("message-1"),
                    kind: agentkit_core::PartKind::Text,
                }),
                1 => ModelTurnEvent::Delta(agentkit_core::Delta::AppendText {
                    part_id: agentkit_core::PartId::new("message-1"),
                    chunk: "partial answer".into(),
                }),
                2 => {
                    self.interrupt.interrupt();
                    return Err(LoopError::Cancelled);
                }
                _ => return Ok(None),
            };
            self.next += 1;
            Ok(Some(event))
        }
    }

    impl ModelAdapter for TestAdapter {
        type Session = TestSession;

        async fn start_session(&self, _config: SessionConfig) -> Result<Self::Session, LoopError> {
            Ok(TestSession {
                outcome: self.outcome,
                turns: Arc::clone(&self.turns),
                interrupt: self.interrupt.clone(),
            })
        }
    }

    impl ModelSession for TestSession {
        type Turn = TestTurn;

        async fn begin_turn(
            &mut self,
            _request: TurnRequest,
            _cancellation: Option<&TurnCancellation>,
        ) -> Result<Self::Turn, LoopError> {
            self.turns.fetch_add(1, Ordering::Relaxed);
            if let Some(handle) = self.interrupt.take() {
                handle.interrupt();
            }
            match self.outcome {
                TestOutcome::ToolThenContent => {
                    self.outcome = TestOutcome::Content;
                    let call = agentkit_core::ToolCallPart::new(
                        "boundary-call",
                        "missing-tool",
                        serde_json::json!({}),
                    );
                    Ok(TestTurn {
                        events: VecDeque::from([
                            ModelTurnEvent::ToolCall(call.clone()),
                            ModelTurnEvent::Finished(Box::new(ModelTurnResult {
                                model: None,
                                response_id: None,
                                finish_reason: FinishReason::ToolCall,
                                output_items: vec![
                                    Item::new(
                                        ItemKind::Assistant,
                                        vec![agentkit_core::Part::ToolCall(call)],
                                    )
                                    .into(),
                                ],
                                usage: None,
                                metadata: MetadataMap::new(),
                            })),
                        ]),
                    })
                }
                TestOutcome::Content | TestOutcome::PersistentThenError { .. } => {
                    let text = "autonomous content";
                    let mut finish_reason = FinishReason::Completed;
                    let mut metadata = MetadataMap::new();
                    if let TestOutcome::PersistentThenError { truncated } = self.outcome {
                        if truncated {
                            finish_reason = FinishReason::MaxTokens;
                        }
                        metadata.insert("kit.persistent".into(), true.into());
                        self.outcome = TestOutcome::ProviderError;
                    }
                    Ok(TestTurn {
                        events: VecDeque::from([
                            ModelTurnEvent::Delta(agentkit_core::Delta::BeginPart {
                                part_id: agentkit_core::PartId::new("message-1"),
                                kind: agentkit_core::PartKind::Text,
                            }),
                            ModelTurnEvent::Delta(agentkit_core::Delta::AppendText {
                                part_id: agentkit_core::PartId::new("message-1"),
                                chunk: text.into(),
                            }),
                            ModelTurnEvent::Finished(Box::new(ModelTurnResult {
                                model: None,
                                response_id: None,
                                finish_reason,
                                output_items: vec![Item::text(ItemKind::Assistant, text).into()],
                                usage: None,
                                metadata,
                            })),
                        ]),
                    })
                }
                TestOutcome::FinishError => Ok(TestTurn {
                    events: VecDeque::from([ModelTurnEvent::Finished(Box::new(ModelTurnResult {
                        model: None,
                        response_id: None,
                        finish_reason: FinishReason::Error,
                        output_items: Vec::new(),
                        usage: None,
                        metadata: MetadataMap::new(),
                    }))]),
                }),
                TestOutcome::ProviderError => Err(LoopError::Provider("provider failed".into())),
            }
        }
    }

    impl ModelTurn for TestTurn {
        async fn next_event(
            &mut self,
            _cancellation: Option<&TurnCancellation>,
        ) -> Result<Option<ModelTurnEvent>, LoopError> {
            Ok(self.events.pop_front())
        }
    }

    async fn test_driver(
        outcome: TestOutcome,
        session_id: &str,
    ) -> (LoopDriver<TestSession>, Arc<AtomicU64>) {
        test_driver_with_interrupt(outcome, session_id, None).await
    }

    async fn test_driver_with_interrupt(
        outcome: TestOutcome,
        session_id: &str,
        interrupt: Option<AcpSessionHandle>,
    ) -> (LoopDriver<TestSession>, Arc<AtomicU64>) {
        let turns = Arc::new(AtomicU64::new(0));
        let driver = Agent::builder()
            .model(TestAdapter {
                outcome,
                turns: Arc::clone(&turns),
                interrupt,
            })
            .build()
            .unwrap()
            .start(SessionConfig::new(SessionId::new(session_id)).without_cache())
            .await
            .unwrap();
        (driver, turns)
    }

    #[tokio::test]
    async fn loop_driver_cancellation_preserves_streamed_message() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("cancelled-marker-session");
        let activity = native_activity(session_id.clone(), sink.clone());
        let loop_session_id = SessionId::new("cancelled-marker-loop");
        let cancellation = CancellationController::new();
        let handle = integration
            .bind_session(
                AcpSessionBinding::new(session_id.clone(), loop_session_id.clone(), sink.clone())
                    .cancellation(cancellation),
            )
            .unwrap();
        let observer =
            ResponseReplacementObserver::new(integration, sink, session_id, activity.clone());
        let mut driver = Agent::builder()
            .model(StreamingCancellationAdapter {
                interrupt: handle.clone(),
            })
            .observer(observer)
            .cancellation(handle.cancellation_handle())
            .build()
            .unwrap()
            .start(SessionConfig::new(loop_session_id).without_cache())
            .await
            .unwrap();
        driver
            .submit_input(vec![Item::text(ItemKind::User, "cancel")])
            .unwrap();

        let LoopStep::Finished(result) = driver.next().await.unwrap() else {
            panic!("expected cancelled turn");
        };
        assert_eq!(result.finish_reason, FinishReason::Cancelled);

        let recorded = recording.updates.lock().unwrap();
        assert!(matches!(
            recorded[0].update,
            wire::SessionUpdate::StateUpdate(wire::StateUpdate::Running(_))
        ));
        let updates = &recorded[1..];
        assert_eq!(updates.len(), 1);
        assert!(matches!(
            &updates[0].update,
            wire::SessionUpdate::AgentMessageChunk(chunk)
                if chunk.content == wire::ContentBlock::Text(wire::TextContent::new("partial answer"))
        ));
    }

    fn send_wire(
        channel: &agent_client_protocol::Channel,
        method: &str,
        id: i64,
        params: serde_json::Value,
    ) {
        channel
            .tx
            .unbounded_send(agent_client_protocol::TransportFrame::Single(
                agent_client_protocol::RawJsonRpcMessage::request(method.into(), params, id)
                    .unwrap(),
            ))
            .unwrap();
    }

    async fn receive_wire(
        channel: &mut agent_client_protocol::Channel,
        expected: &str,
    ) -> serde_json::Value {
        use futures_util::StreamExt;
        // Real session creation includes best-effort model discovery with a 10-second
        // HTTP timeout. Allow that fallback plus CI scheduling headroom; this is a
        // deadlock guard, not a latency assertion. Always inspect the very next frame.
        let wait = Duration::from_secs(30);
        let frame = timeout(wait, channel.rx.next())
            .await
            .unwrap_or_else(|_| panic!("ACP frame timed out after {wait:?} waiting for {expected}"))
            .unwrap_or_else(|| panic!("ACP transport closed waiting for {expected}"));
        let agent_client_protocol::TransportFrame::Single(message) = frame else {
            panic!("expected a single ACP message, got {frame:?}");
        };
        serde_json::to_value(message).unwrap()
    }

    #[tokio::test]
    async fn session_delete_removes_active_and_closed_history_without_conflating_close() {
        let root = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_credentials_and_effort(
            root.path(),
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
            None,
        )
        .unwrap();
        let (mut client, agent) = agent_client_protocol::Channel::duplex();
        let router = v2_router(runtime, SessionRegistry::new());
        let server = tokio::spawn(async move { router.connect_to(agent).await });
        send_wire(
            &client,
            "initialize",
            1,
            serde_json::to_value(wire::InitializeRequest::new(
                wire::ProtocolVersion::V2,
                wire::Implementation::new("delete-test", "0"),
            ))
            .unwrap(),
        );
        let initialized = receive_wire(&mut client, "initialize").await;
        assert!(initialized["result"]["capabilities"]["session"]["delete"].is_object());
        for closed in [false, true] {
            send_wire(
                &client,
                "session/new",
                2,
                serde_json::to_value(wire::NewSessionRequest::new(other.path().to_path_buf()))
                    .unwrap(),
            );
            let created = receive_wire(&mut client, "new").await;
            let session: wire::NewSessionResponse =
                serde_json::from_value(created["result"].clone()).unwrap();
            let id = session.session_id;
            assert_eq!(
                receive_wire(&mut client, "commands").await["method"],
                "session/update"
            );
            // Creation now publishes metadata after available commands. Consume
            // that notification before expecting a close/delete response.
            let metadata = receive_wire(&mut client, "session metadata notification").await;
            assert_eq!(metadata["method"], "session/update");
            assert_eq!(metadata["params"]["sessionId"], id.to_string());
            assert_eq!(
                metadata["params"]["update"]["sessionUpdate"],
                "session_info_update"
            );
            if closed {
                send_wire(
                    &client,
                    "session/close",
                    3,
                    serde_json::to_value(wire::CloseSessionRequest::new(id.clone())).unwrap(),
                );
                assert!(
                    receive_wire(&mut client, "close")
                        .await
                        .get("result")
                        .is_some()
                );
                assert!(crate::session::load(other.path(), &id.to_string()).is_ok());
            }
            if !closed {
                drop(
                    crate::session::open(
                        root.path(),
                        &id.to_string(),
                        false,
                        false,
                        vec![Item::text(ItemKind::User, "other workspace")],
                    )
                    .unwrap(),
                );
            }
            send_wire(
                &client,
                "session/delete",
                4,
                serde_json::to_value(wire::DeleteSessionRequest::new(id.clone())).unwrap(),
            );
            let deleted = receive_wire(&mut client, "delete").await;
            assert!(deleted.get("result").is_some(), "delete failed: {deleted}");
            assert!(crate::session::load(other.path(), &id.to_string()).is_err());
            if !closed {
                assert!(crate::session::load(root.path(), &id.to_string()).is_ok());
                crate::session::delete_workspace(root.path(), &id.to_string()).unwrap();
            }
            assert!(
                !crate::session::catalog(other.path())
                    .unwrap()
                    .iter()
                    .any(|entry| entry.id == id.to_string())
            );
            send_wire(
                &client,
                "session/delete",
                5,
                serde_json::to_value(wire::DeleteSessionRequest::new(id)).unwrap(),
            );
            assert!(
                receive_wire(&mut client, "missing delete")
                    .await
                    .get("error")
                    .is_some()
            );
        }
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn new_session_response_precedes_notifications_and_activates_actor() {
        let root = tempfile::tempdir().unwrap();
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_credentials_and_effort(
            root.path(),
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
            None,
        )
        .unwrap();
        let (mut client, agent) = agent_client_protocol::Channel::duplex();
        let router = v2_router(runtime, SessionRegistry::new());
        let server = tokio::spawn(async move { router.connect_to(agent).await });
        send_wire(
            &client,
            "initialize",
            1,
            serde_json::to_value(wire::InitializeRequest::new(
                wire::ProtocolVersion::V2,
                wire::Implementation::new("ordering-test", "0"),
            ))
            .unwrap(),
        );
        assert_eq!(
            receive_wire(&mut client, "initialize response (id 1)").await["id"],
            1
        );
        send_wire(
            &client,
            "session/new",
            2,
            serde_json::to_value(wire::NewSessionRequest::new(root.path().to_path_buf())).unwrap(),
        );

        let response = receive_wire(&mut client, "session/new response (id 2)").await;
        assert_eq!(
            response["id"], 2,
            "session response must be the first frame: {response}"
        );
        let response: wire::NewSessionResponse =
            serde_json::from_value(response["result"].clone()).unwrap();
        let notification = receive_wire(&mut client, "available commands notification").await;
        assert_eq!(notification["method"], "session/update");
        let notification: wire::UpdateSessionNotification =
            serde_json::from_value(notification["params"].clone()).unwrap();
        assert_eq!(notification.session_id, response.session_id);
        assert!(matches!(
            notification.update,
            wire::SessionUpdate::AvailableCommandsUpdate(_)
        ));

        let metadata = receive_wire(&mut client, "session metadata notification").await;
        assert_eq!(metadata["method"], "session/update");
        assert_eq!(
            metadata["params"]["sessionId"],
            response.session_id.to_string()
        );
        let update = &metadata["params"]["update"];
        assert_eq!(update["sessionUpdate"], "session_info_update");
        let entry = crate::session::catalog(root.path()).unwrap().pop().unwrap();
        assert_eq!(
            update["title"],
            serde_json::to_value(entry.title.clone()).unwrap()
        );
        assert_eq!(update["updatedAt"], entry.updated_at_rfc3339());

        // Closing requires the actual session actor to process and acknowledge a command.
        send_wire(
            &client,
            "session/close",
            3,
            serde_json::to_value(wire::CloseSessionRequest::new(response.session_id)).unwrap(),
        );
        let closed = receive_wire(&mut client, "session/close response (id 3)").await;
        assert_eq!(closed["id"], 3);
        assert!(closed.get("result").is_some(), "close failed: {closed}");
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn committed_config_updates_match_responses_in_both_protocols() {
        for (version, boolean) in [(1, false), (1, true), (2, true)] {
            let on = if boolean {
                serde_json::json!(true)
            } else {
                serde_json::json!("on")
            };
            let off = if boolean {
                serde_json::json!(false)
            } else {
                serde_json::json!("off")
            };
            let root = tempfile::tempdir().unwrap();
            let credentials = crate::credentials::CredentialStorage::Memory;
            crate::provider::store_openrouter_test_credentials(&credentials);
            let runtime = Runtime::new_with_provider_credentials_and_effort(
                root.path(),
                "test-model",
                crate::ProviderKind::OpenRouter,
                credentials,
                None,
            )
            .unwrap();
            let (mut client, agent) = agent_client_protocol::Channel::duplex();
            let server = tokio::spawn(async move {
                if version == 1 {
                    super::super::tests::serve_transport(runtime, agent)
                        .await
                        .unwrap();
                } else {
                    v2_router(runtime, SessionRegistry::new())
                        .connect_to(agent)
                        .await
                        .unwrap();
                }
            });
            let mut initialize = if version == 1 {
                serde_json::to_value(agentkit_acp::InitializeRequest::new(
                    wire::ProtocolVersion::V1,
                ))
                .unwrap()
            } else {
                serde_json::to_value(wire::InitializeRequest::new(
                    wire::ProtocolVersion::V2,
                    wire::Implementation::new("config-test", "0"),
                ))
                .unwrap()
            };
            if version == 1 && boolean {
                initialize["clientCapabilities"]["session"]["configOptions"]["boolean"] =
                    serde_json::json!({});
            }
            send_wire(&client, "initialize", 1, initialize);
            assert_eq!(receive_wire(&mut client, "initialize").await["id"], 1);
            let new_session = if version == 1 {
                serde_json::to_value(agentkit_acp::NewSessionRequest::new(
                    root.path().to_path_buf(),
                ))
                .unwrap()
            } else {
                serde_json::to_value(wire::NewSessionRequest::new(root.path().to_path_buf()))
                    .unwrap()
            };
            send_wire(&client, "session/new", 2, new_session);
            let created = receive_wire(&mut client, "new session").await;
            let session_id = created["result"]["sessionId"].as_str().unwrap().to_owned();
            // Exercise config changes and rejected values using the real
            // session actor. No provider generation request is necessary.
            for index in [2, 3] {
                let option = &created["result"]["configOptions"][index];
                assert_eq!(option["type"], if boolean { "boolean" } else { "select" });
                assert_eq!(option["currentValue"], off);
                assert_eq!(option.get("options").is_none(), boolean);
            }
            for (offset, config, value, valid) in [
                (0, "reasoning_effort", serde_json::json!("high"), true),
                (1, "unknown", serde_json::json!("high"), false),
                (2, "reasoning_effort", serde_json::json!("invalid"), false),
                (
                    3,
                    "model",
                    serde_json::json!("openrouter:not-offered"),
                    false,
                ),
                (4, "model", serde_json::json!("openrouter:test-model"), true),
                (5, "ultra", on.clone(), true),
                (6, "persistent", on.clone(), true),
                (
                    7,
                    "ultra",
                    if boolean {
                        serde_json::json!("on")
                    } else {
                        serde_json::json!(true)
                    },
                    false,
                ),
                (8, "reasoning_effort", serde_json::json!("default"), true),
                (9, "ultra", off.clone(), true),
                (10, "persistent", off.clone(), true),
                (
                    11,
                    "persistent",
                    if boolean {
                        serde_json::json!("off")
                    } else {
                        serde_json::json!(false)
                    },
                    false,
                ),
            ] {
                let id = 3 + offset;
                let mut request =
                    serde_json::json!({"sessionId":session_id, "configId":config, "value":value});
                if value.is_boolean() {
                    request["type"] = "boolean".into();
                } else if version == 2 {
                    request["type"] = "id".into();
                }
                send_wire(&client, "session/set_config_option", id, request);
                let mut response = None;
                let mut options = None;
                while response.is_none() || (valid && options.is_none()) {
                    let frame = receive_wire(&mut client, "config response/update").await;
                    if frame["id"] == id {
                        assert_eq!(frame.get("result").is_some(), valid, "{frame}");
                        if !valid {
                            assert_eq!(frame["error"]["code"], -32602, "{frame}");
                        }
                        response = Some(frame);
                    } else if frame["params"]["update"]["sessionUpdate"] == "config_option_update" {
                        assert!(valid, "rejected config emitted an update: {frame}");
                        assert!(options.is_none(), "duplicate config update: {frame}");
                        assert_eq!(frame["params"]["sessionId"], session_id);
                        options = Some(frame["params"]["update"]["configOptions"].clone());
                    }
                }
                if let Some(options) = options {
                    assert_eq!(options, response.unwrap()["result"]["configOptions"]);
                    let key = if version == 1 { "id" } else { "configId" };
                    let selected = options
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|option| option[key] == config)
                        .unwrap();
                    assert_eq!(selected["currentValue"], value);
                    if config == "persistent" && value == on {
                        assert_eq!(options[1]["currentValue"], "high");
                    }
                    if config == "reasoning_effort" && value == "default" {
                        assert_eq!(options[2][key], "ultra");
                        assert_eq!(options[2]["currentValue"], on);
                        assert_eq!(options[3][key], "persistent");
                        assert_eq!(options[3]["currentValue"], on);
                    }
                }
            }
            // Pipeline opposite toggles without awaiting either reply. A later
            // update must never overtake the previous snapshot's response.
            for (id, value) in [(16, &on), (17, &off)] {
                let mut request = serde_json::json!({"sessionId":session_id, "configId":"persistent", "value":value});
                if boolean {
                    request["type"] = "boolean".into();
                }
                send_wire(&client, "session/set_config_option", id, request);
            }
            let mut replies = Vec::new();
            let mut pending_update = None;
            while replies.len() < 2 {
                let frame = receive_wire(&mut client, "pipelined config").await;
                if frame["params"]["update"]["sessionUpdate"] == "config_option_update" {
                    assert!(
                        pending_update.is_none(),
                        "update overtook an earlier reply: {frame}"
                    );
                    pending_update = Some(frame["params"]["update"]["configOptions"].clone());
                } else if let Some(id) = frame["id"].as_i64() {
                    assert_eq!(
                        pending_update
                            .take()
                            .unwrap_or_else(|| panic!("v{version}, boolean={boolean}: {frame}")),
                        frame["result"]["configOptions"]
                    );
                    replies.push(id);
                }
            }
            replies.sort_unstable();
            assert_eq!(replies, [16, 17]);
            send_wire(
                &client,
                "session/close",
                15,
                serde_json::json!({"sessionId":session_id}),
            );
            loop {
                let frame = receive_wire(&mut client, "close").await;
                assert_ne!(
                    frame["params"]["update"]["sessionUpdate"], "config_option_update",
                    "late update: {frame}"
                );
                if frame["id"] == 15 {
                    assert!(frame.get("result").is_some(), "{frame}");
                    break;
                }
            }
            server.abort();
            let _ = server.await;
        }
    }

    #[test]
    fn loop_failures_are_fatal_while_cancellation_stays_cancelled() {
        let session_id = wire::SessionId::new("loop-error-test");
        let error = LoopError::InvalidState("broken".into());

        let Err(AcpRuntimeError::Loop(rendered)) = loop_error_stop_reason(&session_id, &error)
        else {
            panic!("non-cancellation loop errors must fail the turn");
        };
        assert!(rendered.starts_with("invalid driver state: broken"));
        assert!(rendered.contains("fatal log:"));
        assert!(matches!(
            map_loop_error(&session_id, &LoopError::Cancelled),
            AcpRuntimeError::Cancelled
        ));
        assert_eq!(
            loop_error_stop_reason(&session_id, &LoopError::Cancelled).unwrap(),
            FinishReason::Cancelled
        );
    }

    #[tokio::test]
    async fn finalization_drains_inner_tool_completion_before_idle() {
        use agentkit_tools_core::{ToolName, ToolRequest};
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("projection-drain-wire");
        let loop_id = SessionId::new("projection-drain-loop");
        let activity = native_activity(session_id.clone(), sink.clone());
        let handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                loop_id.clone(),
                sink.clone(),
            ))
            .unwrap();
        let observer = ResponseReplacementObserver::new(
            integration.clone(),
            sink.clone(),
            session_id.clone(),
            activity.clone(),
        );
        let mut driver = Agent::builder()
            .model(TestAdapter {
                outcome: TestOutcome::Content,
                turns: Arc::new(AtomicU64::new(0)),
                interrupt: None,
            })
            .observer(observer.clone())
            .build()
            .unwrap()
            .start(SessionConfig::new(loop_id.clone()).without_cache())
            .await
            .unwrap();
        for event in [
            AgentEvent::TurnStarted {
                session_id: loop_id.clone(),
                turn_id: agentkit_core::TurnId::new("turn"),
            },
            AgentEvent::ToolCallRequested(agentkit_core::ToolCallPart::new(
                "parent",
                "compose",
                json!({"script": "return 1"}),
            )),
        ] {
            observer.handle_event(&ObservedEvent {
                session_id: Arc::new(loop_id.clone()),
                event,
            });
        }
        let request = ToolRequest::new(
            agentkit_core::ToolCallId::new("parent:compose:node"),
            ToolName::new("shell"),
            json!({}),
            loop_id,
            agentkit_core::TurnId::new("turn"),
        );
        // No yield between publication and finalization. The projection task has
        // not run; a sink-only flush cannot account for these queued frames.
        super::super::tool_projection::Invocation::start(&request, None)
            .unwrap()
            .finish(true);
        run_active_turn(
            TurnContext {
                session_id: &session_id,
                integration: &integration,
                handle: &handle,
                sink: &sink,
                activity: &activity,
            },
            &mut driver,
            &mut SessionCursorTracker::default(),
            TurnOptions {
                allow_follow_up: false,
                background_continuation_owed: false,
                cancellation: handle.cancellation_handle().checkpoint(),
                structured: None,
                delivery: None,
            },
            ExecutionOrigin::Prompt,
        )
        .await
        .unwrap();
        let updates = recording.updates.lock().unwrap();
        let completion = updates
            .iter()
            .position(|notification| {
                let value = serde_json::to_value(&notification.update).unwrap();
                value["toolCallId"] == "parent:compose:node" && value["status"] == "completed"
            })
            .expect("terminal inner card must be drained before completion");
        let idle = updates
            .iter()
            .position(|notification| {
                matches!(
                    notification.update,
                    wire::SessionUpdate::StateUpdate(wire::StateUpdate::Idle(_))
                )
            })
            .unwrap();
        assert!(completion < idle);
    }

    #[tokio::test]
    async fn foreground_provider_error_after_running_terminalizes_once() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("foreground-provider-error");
        let activity = native_activity(session_id.clone(), sink.clone());
        let handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                SessionId::new("foreground_provider_error_after_running_terminalizes_once-loop"),
                sink.clone(),
            ))
            .unwrap();
        let cancellation = handle.cancellation_handle().checkpoint();
        let turns = Arc::new(AtomicU64::new(0));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let observer = ResponseReplacementObserver::new(
            integration.clone(),
            sink.clone(),
            session_id.clone(),
            activity.clone(),
        );
        let mut driver = Agent::builder()
            .model(RecordingModelAdapter {
                inner: TestAdapter {
                    outcome: TestOutcome::ProviderError,
                    turns: turns.clone(),
                    interrupt: None,
                },
                requests: requests.clone(),
            })
            .observer(observer)
            .build()
            .unwrap()
            .start(
                SessionConfig::new(SessionId::new(
                    "foreground_provider_error_after_running_terminalizes_once-loop",
                ))
                .without_cache(),
            )
            .await
            .unwrap();
        let content = vec![wire::ContentBlock::Text(wire::TextContent::new("fail"))];
        let mut items = agentkit_acp::v2::content_blocks_to_items(&content).unwrap();
        let user_message_id = identity::stamp_user(&mut items);
        driver.submit_input(items).unwrap();
        let result = activity
            .execute(
                ExecutionOrigin::Prompt,
                async {
                    activity.start_prompt().unwrap();
                    let published = sink.update(wire::UpdateSessionNotification::new(
                        session_id.clone(),
                        wire::SessionUpdate::UserMessage(
                            wire::UserMessage::new(user_message_id.clone()).content(content),
                        ),
                    ));
                    finish_active_turn(
                        TurnContext {
                            session_id: &session_id,
                            integration: &integration,
                            handle: &handle,
                            sink: &sink,
                            activity: &activity,
                        },
                        &mut driver,
                        &mut SessionCursorTracker::default(),
                        TurnOptions {
                            allow_follow_up: false,
                            background_continuation_owed: false,
                            cancellation,
                            structured: None,
                            delivery: None,
                        },
                        published,
                    )
                    .await
                },
                |reason| Some(reason.clone()),
            )
            .await;
        let requests = requests.lock().unwrap();
        let user_message_id = user_message_id.to_string();
        assert!(requests[0].iter().any(|item| {
            item.metadata.get(identity::KEY).and_then(Value::as_str)
                == Some(user_message_id.as_str())
        }));

        assert!(matches!(result, Err(AcpRuntimeError::Loop(_))));
        assert_eq!(turns.load(Ordering::Relaxed), 1);
        assert_eq!(recording.flushes.load(Ordering::Relaxed), 1);
        let updates = recording.updates.lock().unwrap();
        assert_eq!(updates.len(), 4);
        assert!(matches!(
            updates[0].update,
            wire::SessionUpdate::StateUpdate(wire::StateUpdate::Running(_))
        ));
        assert_error_notice(&updates[2].update, "provider failed");
        assert_eq!(
            updates
                .iter()
                .filter(|update| matches!(
                    update.update,
                    wire::SessionUpdate::StateUpdate(wire::StateUpdate::Idle(_))
                ))
                .count(),
            1
        );
        assert!(matches!(
            updates.last().map(|update| &update.update),
            Some(wire::SessionUpdate::StateUpdate(wire::StateUpdate::Idle(idle)))
                if idle.stop_reason == Some(error_stop_reason())
        ));
    }

    #[tokio::test]
    async fn structured_stop_aborts_detached_work_and_preserves_queued_prompt() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let state = Arc::new(Server::new(Arc::clone(&runtime), SessionRegistry::new()));
        let (mut client, agent) = agent_client_protocol::Channel::duplex();
        agent_client_protocol::Agent
            .v2()
            .on_receive_request(
                async |_: wire::InitializeRequest, responder, _cx| {
                    responder.respond(
                        wire::InitializeResponse::new(
                            wire::ProtocolVersion::V2,
                            wire::Implementation::new("structured-stop-test", "0"),
                        )
                        .capabilities(wire::AgentCapabilities::new().session(
                            wire::SessionCapabilities::new().prompt(
                                wire::PromptCapabilities::new().delivery(
                                    wire::PromptDeliveryCapabilities::new(true, true),
                                ),
                            ),
                        )),
                    )
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async |_: wire::NewSessionRequest, responder, _cx| {
                    responder.respond(wire::NewSessionResponse::new(wire::SessionId::new("structured-stop")))
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                {
                    let state = Arc::clone(&state);
                    async move |request: wire::PromptRequest, responder, cx| {
                        let Either::Right(wait) =
                            state.enqueue_prompt(request, responder.cancellation()).await?
                        else {
                            panic!("first prompt must wait for insertion");
                        };
                        cx.spawn(async move { responder.respond_with_result(wait.wait().await) })?;
                        Ok(())
                    }
                },
                agent_client_protocol::on_receive_request!(),
            )
            .connect_with(agent, async move |connection| {
                let id = wire::SessionId::new("structured-stop");
                let sink = ResponseReplacementSink::new(ConnectionSink(connection));
                let activity = native_activity(id.clone(), sink.clone());
                let handle = state
                    .integration
                    .bind_session(AcpSessionBinding::new(
                        id.clone(),
                        SessionId::new(id.to_string()),
                        sink.clone(),
                    ))
                    .unwrap();
                let mcp = runtime.mcp_for_test().clone();
                let (jobs, tasks) = super::super::tests::start_non_cooperative_background("detached")
                    .await;
                let (driver, _) = test_driver(TestOutcome::Content, "structured-stop").await;
                let (commands, rx) = mpsc::channel(1);
                let (persistence, persistence_rx) = mpsc::channel(2);
                let busy = Arc::new(AtomicBool::new(false));
                let prompt_keys = Arc::new(PromptAdmission::default());
                let background_stop = Arc::new(Notify::new());
                state.sessions.lock().unwrap().insert(
                    id.clone(),
                    SessionHandle {
                        prompt_keys: prompt_keys.clone(),
                        cwd: runtime.root().to_path_buf(),
                        mcp: mcp.clone(),
                        activity: activity.clone(),
                        subagents: None,
                        token: 1,
                        commands,
                        persistence,
                        pending_config: Arc::default(),
                        integration: handle.clone(),
                        busy: busy.clone(),
                        background_jobs: jobs.clone(),
                        background_stop: Some(background_stop.clone()),
                        tasks: tasks.clone(),
                    },
                );
                let actor = tokio::spawn(session_actor(
                    SessionActor {
                        prompt_keys,
                        subagents: None,
                        session_id: id.clone(),
                        session_incarnation: None,
                        runtime,
                        integration: Arc::clone(&state.integration),
                        handle: handle.clone(),
                        busy: busy.clone(),
                        binding: BindingGuard {
                            integration: Arc::clone(&state.integration),
                            session_id: id.clone(),
                        },
                        sink,
                        activity,
                        driver,
                        tasks: tasks.clone(),
                        background_jobs: jobs,
                        background_stop: Some(background_stop),
                        skill_catalog: skill_catalog::SkillCatalogMonitor::new(&[]).unwrap(),
                        // Simulate a session opened before logout. A live toggle
                        // must not re-advertise models from that credential set.
                        adapter: SelectableAdapter::new_with_credentials_and_effort(
                            ProviderKind::OpenAiSubscription, "gpt-5.4",
                            crate::credentials::CredentialStorage::Filesystem(root.path().to_owned()),
                            None,
                        ).unwrap(),
                        catalog: vec![crate::provider::ModelGroup {
                            provider: ProviderKind::OpenAiSubscription,
                            models: vec!["logged-out-model".into()],
                            context_windows: Default::default(),
                        }],
                        cursors: SessionCursorTracker::default(),
                        commands: rx,
                        persistence: persistence_rx,
                        mcp_events: mcp.subscribe(id.to_string()).unwrap(),
                    },
                    handle.cancellation_handle().checkpoint(),
                ));
                send_wire(
                    &client,
                    "initialize",
                    1,
                    serde_json::to_value(terminal_auth_initialize_request()).unwrap(),
                );
                let initialized = receive_wire(&mut client, "initialize").await;
                assert!(initialized.get("result").is_some(), "{initialized}");
                send_wire(&client, "session/new", 2, json!({"cwd": root.path()}));
                let opened = receive_wire(&mut client, "session/new").await;
                assert!(opened.get("result").is_some(), "{opened}");
                send_wire(
                    &client,
                    "session/prompt",
                    3,
                    json!({"sessionId": id, "delivery": "queue", "prompt": [{"type": "text", "text": "next"}]}),
                );
                use futures_util::StreamExt as _;
                timeout(Duration::from_secs(3), async {
                    tokio::select! {
                        frame = client.rx.next() => panic!("prompt responded before Stop: {frame:?}"),
                        () = async {
                            while !busy.load(Ordering::Acquire) {
                                tokio::task::yield_now().await;
                            }
                        } => {}
                    }
                })
                .await
                .expect("queued prompt did not enter preparation");
                assert_eq!(tasks.list_running().await.len(), 1);
                // A config change must not wait for the blocked prompt, or
                // cancel the job which is holding up prompt admission.
                for value in [true, false] {
                    let response = timeout(Duration::from_secs(3), state.set_config(
                        wire::SetSessionConfigOptionRequest::new(id.clone(), "persistent", value),
                    )).await.expect("persistence toggle waited for prompt completion").unwrap();
                    let response = serde_json::to_value(response).unwrap();
                    assert_eq!(response["configOptions"][3]["currentValue"], value);
                    assert!(!response["configOptions"][0].to_string().contains("logged-out-model"));
                    assert!(busy.load(Ordering::Acquire));
                    assert_eq!(tasks.list_running().await.len(), 1);
                }

                state.cancel(wire::CancelSessionNotification::new(id)).unwrap();

                timeout(Duration::from_secs(3), async {
                    let mut running = false;
                    let mut inserted = false;
                    while !(running && inserted) {
                        let agent_client_protocol::TransportFrame::Single(message) =
                            client.rx.next().await.unwrap()
                        else {
                            panic!("expected single message");
                        };
                        let frame = serde_json::to_value(message).unwrap();
                        if frame["id"] == 3 {
                            assert!(frame["result"]["messageId"].is_string(), "{frame}");
                            inserted = true;
                        }
                        if frame["method"] == "session/update" {
                            let update: wire::UpdateSessionNotification =
                                serde_json::from_value(frame["params"].clone()).unwrap();
                            running |= matches!(
                                update.update,
                                wire::SessionUpdate::StateUpdate(wire::StateUpdate::Running(_))
                            );
                        }
                    }
                })
                .await
                .expect("Stop did not release the queued prompt");
                assert!(tasks.list_running().await.is_empty());
                actor.abort();
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn prompt_delivery_server(
        session_id: &wire::SessionId,
        pending: &agentkit_acp::v2::delivery::PendingPrompts,
        keys: &Arc<PromptAdmission>,
        root: &std::path::Path,
    ) -> (agent_client_protocol::Channel, tokio::task::AbortHandle) {
        let (client_io, agent_io) = agent_client_protocol::Channel::duplex();
        let agent = agent_client_protocol::Agent
            .v2()
            .on_receive_request(
                async |_: wire::InitializeRequest, responder, _cx| {
                    responder.respond(
                        wire::InitializeResponse::new(
                            wire::ProtocolVersion::V2,
                            wire::Implementation::new("structured-test", "0"),
                        )
                        .capabilities(
                            wire::AgentCapabilities::new().session(
                                wire::SessionCapabilities::new().prompt(
                                    wire::PromptCapabilities::new().delivery(
                                        wire::PromptDeliveryCapabilities::new(true, true),
                                    ),
                                ),
                            ),
                        ),
                    )
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                {
                    let session_id = session_id.clone();
                    async move |_: wire::NewSessionRequest, responder, _cx| {
                        responder.respond(wire::NewSessionResponse::new(session_id.clone()))
                    }
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                {
                    let pending = pending.clone();
                    let keys = Arc::clone(keys);
                    async move |request: wire::PromptRequest, responder, cx| {
                        let wait = keys
                            .enqueue(&pending, request, responder.cancellation())
                            .await?;
                        cx.spawn(async move { responder.respond_with_result(wait.wait().await) })?;
                        Ok(())
                    }
                },
                agent_client_protocol::on_receive_request!(),
            );
        let server = tokio::spawn(agent.connect_to(agent_io));
        let mut client_io = client_io;
        send_wire(
            &client_io,
            "initialize",
            1,
            serde_json::to_value(terminal_auth_initialize_request()).unwrap(),
        );
        assert!(
            receive_wire(&mut client_io, "initialize")
                .await
                .get("result")
                .is_some()
        );
        send_wire(&client_io, "session/new", 2, json!({"cwd": root}));
        assert!(
            receive_wire(&mut client_io, "session/new")
                .await
                .get("result")
                .is_some()
        );
        (client_io, server.abort_handle())
    }

    #[tokio::test]
    async fn discovery_retry_yields_only_while_a_steer_is_pending() {
        use crate::compaction::pursuit::{steer_waiting, with_steers};
        let root = tempfile::tempdir().unwrap();
        let session_id = wire::SessionId::new("discovery-steer");
        let pending = agentkit_acp::v2::delivery::PendingPrompts::new(session_id.clone());
        let keys = Arc::new(PromptAdmission::default());
        let (client, server) =
            prompt_delivery_server(&session_id, &pending, &keys, root.path()).await;
        send_wire(
            &client,
            "session/prompt",
            3,
            json!({
                "sessionId": session_id, "delivery": "steer",
                "prompt": [{"type": "text", "text": "change direction"}],
            }),
        );
        timeout(Duration::from_secs(5), pending.ready())
            .await
            .unwrap();
        assert!(with_steers(Some(pending.clone()), async { steer_waiting() }).await);
        assert!(pending.has_steers());
        pending.cancel_all();
        assert!(!with_steers(Some(pending), async { steer_waiting() }).await);
        server.abort();
    }

    #[tokio::test]
    async fn structured_root_prompt_runs_persistent_follow_up() {
        structured_follow_up(false).await;
        structured_follow_up(true).await;
    }

    async fn structured_follow_up(truncated: bool) {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("structured-persistent");
        let activity = native_activity(session_id.clone(), sink.clone());
        let handle = bind_test_session(&integration, &session_id, recording);
        let pending = handle.pending_prompts();
        let keys = Arc::new(PromptAdmission::default());
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::with_structured_completion(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            true,
        )
        .unwrap();
        let (client, server) =
            prompt_delivery_server(&session_id, &pending, &keys, root.path()).await;
        send_wire(
            &client,
            "session/prompt",
            3,
            json!({
                "sessionId": session_id, "delivery": "queue",
                "prompt": [{"type": "text", "text": "work"}],
            }),
        );
        timeout(Duration::from_secs(5), pending.ready())
            .await
            .unwrap();
        let (mut driver, turns) = test_driver(
            TestOutcome::PersistentThenError { truncated },
            "structured-persistent",
        )
        .await;
        let tasks = AsyncTaskManager::new();
        let jobs = BackgroundJobs::default();
        jobs.register_foreground_for_test("prior");
        let mut prompt = std::pin::pin!(async {
            prepare_prompt(
                TurnContext {
                    session_id: &session_id,
                    integration: &integration,
                    handle: &handle,
                    sink: &sink,
                    activity: &activity,
                },
                PromptPreparation {
                    adapter: None,
                    prompt_keys: &keys,
                    runtime: &runtime,
                    skill_catalog: &mut skill_catalog::SkillCatalogMonitor::new(&[]).unwrap(),
                    tasks: &tasks.handle(),
                    background_jobs: &jobs,
                    structured_completion: runtime.structured_completion(),
                },
                &mut driver,
                &mut SessionCursorTracker::default(),
                handle.cancellation_handle().checkpoint(),
            )
            .await
        });
        assert!(futures_util::poll!(&mut prompt).is_pending());
        jobs.finish_for_test("prior");
        let result = prompt.await;
        assert_eq!(turns.load(Ordering::Relaxed), 2);
        let error = result.unwrap_err().to_string();
        if !truncated {
            assert!(error.contains("Persistent follow-up failed"));
        }
        server.abort();
    }

    #[tokio::test]
    async fn structured_prompt_waits_for_background_synthesis_and_consumes_completion() {
        structured_background_prompt(false).await;
    }

    #[tokio::test]
    async fn structured_prompt_synthesizes_results_settled_before_admission() {
        structured_background_prompt(true).await;
    }

    async fn structured_background_prompt(prior_turn: bool) {
        let turns = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicBool::new(false));
        let release = Arc::new(Notify::new());
        let task_manager = AsyncTaskManager::new()
            .routing(|_request: &agentkit_tools_core::ToolRequest| RoutingDecision::Foreground);
        let tasks = task_manager.handle();
        let tools = ToolRegistry::new().with(BlockingTool {
            spec: ToolSpec {
                name: ToolName::new(agentkit_tool_compose::COMPOSE_TOOL_NAME),
                description: "controlled compose tool".into(),
                input_schema: json!({"type": "object", "additionalProperties": false}),
                output_schema: None,
                annotations: ToolAnnotations::default(),
                metadata: MetadataMap::new(),
            },
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("v2-structured");
        let activity = native_activity(session_id.clone(), sink.clone());
        let handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                SessionId::new("v2-structured-loop"),
                sink.clone(),
            ))
            .unwrap();
        let background_jobs = BackgroundJobs::default();
        let pending = handle.pending_prompts();
        let keys = Arc::new(PromptAdmission::default());
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        assert!(!runtime.structured_completion());
        let runtime = Runtime::with_structured_completion(runtime, true).unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let runtime = runtime.for_workspace(workspace.path()).await.unwrap();
        assert_eq!(runtime.base_depth(), 0);
        let mut skills = skill_catalog::SkillCatalogMonitor::new(&[]).unwrap();

        let preparation = PromptPreparation {
            adapter: None,
            prompt_keys: &keys,
            runtime: &runtime,
            skill_catalog: &mut skills,
            tasks: &tasks,
            background_jobs: &background_jobs,
            structured_completion: runtime.structured_completion(),
        };
        let (mut client_io, server) =
            prompt_delivery_server(&session_id, &pending, &keys, root.path()).await;
        let observer = ResponseReplacementObserver::new(
            integration.clone(),
            sink.clone(),
            session_id.clone(),
            activity.clone(),
        );
        let mut driver = Agent::builder()
            .model(ScriptAdapter {
                turns: Arc::clone(&turns),
                user_items_seen: Arc::new(AtomicUsize::new(0)),
                notification_items_seen: Arc::new(AtomicUsize::new(0)),
            })
            .observer(observer)
            .add_tool_source(tools)
            .task_manager(task_manager)
            .build()
            .unwrap()
            .start(SessionConfig::new(SessionId::new("v2-structured-loop")).without_cache())
            .await
            .unwrap();
        let cancellation = handle.cancellation_handle().checkpoint();
        let mut cursors = SessionCursorTracker::default();
        let context = || TurnContext {
            session_id: &session_id,
            integration: &integration,
            handle: &handle,
            sink: &sink,
            activity: &activity,
        };
        let input = if prior_turn {
            "new input"
        } else {
            "start background"
        };
        send_wire(
            &client_io,
            "session/prompt",
            3,
            json!({
                "sessionId": session_id, "delivery": "queue",
                "prompt": [{"type": "text", "text": input}],
            }),
        );
        timeout(Duration::from_secs(5), pending.ready())
            .await
            .unwrap();
        let prompt = async {
            if prior_turn {
                // An autonomous pass can leave detached work behind. The next
                // prompt must process it even if admission consumes its terminal.
                driver
                    .submit_input(vec![Item::text(ItemKind::User, "start background")])
                    .unwrap();
                drive_autonomous(
                    context(),
                    &AtomicBool::new(false),
                    &mut driver,
                    &mut cursors,
                    None,
                    cancellation.clone(),
                )
                .await?;
                recording.updates.lock().unwrap().clear();
            }
            prepare_prompt(
                context(),
                preparation,
                &mut driver,
                &mut cursors,
                cancellation,
            )
            .await
        };
        tokio::pin!(prompt);

        timeout(Duration::from_secs(1), async {
            tokio::select! {
                result = &mut prompt => panic!("structured v2 prompt resolved early: {result:?}"),
                _ = async {
                    while !entered.load(Ordering::SeqCst) {
                        tokio::task::yield_now().await;
                    }
                    background_jobs.register_foreground_for_test("background-call");
                    assert!(super::super::detach_compose_call(
                        &tasks,
                        &background_jobs,
                        "background-call",
                    ).await);
                    while turns.load(Ordering::SeqCst) < 2 {
                        tokio::task::yield_now().await;
                    }
                } => {}
            }
        })
        .await
        .expect("structured v2 prompt did not reach its provisional response");
        assert!(
            timeout(Duration::from_millis(20), &mut prompt)
                .await
                .is_err()
        );

        if prior_turn {
            background_jobs.finish_for_test("background-call");
            release.notify_one();
            timeout(Duration::from_secs(5), &mut prompt)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                turns.load(Ordering::SeqCst),
                4,
                "new input and synthesis must each drive a turn"
            );
            assert_running_then_idle(
                &recording.updates.lock().unwrap(),
                wire::StopReason::EndTurn,
            );
            server.abort();
            return;
        }
        assert_eq!(
            recording
                .updates
                .lock()
                .unwrap()
                .iter()
                .filter(|update| matches!(update.update, wire::SessionUpdate::StateUpdate(_)))
                .count(),
            1
        );
        background_jobs.finish_for_test("background-call");
        assert!(
            timeout(Duration::from_millis(20), &mut prompt)
                .await
                .is_err(),
            "structured v2 prompt crossed the terminal publication handoff early"
        );
        let admitted = receive_wire(&mut client_io, "initial prompt").await;
        assert!(admitted["result"]["messageId"].is_string());
        send_wire(
            &client_io,
            "session/prompt",
            4,
            json!({
                "sessionId": session_id, "delivery": "steer",
                "prompt": [{"type": "text", "text": "/review before synthesis"}],
            }),
        );
        timeout(Duration::from_secs(1), pending.ready())
            .await
            .unwrap();
        // A slash steer arriving after a cached inventory was selected must
        // remain cancellable until the actor acquires a fresh inventory.
        for delivery in [Delivery::NextTurn, Delivery::Steers] {
            assert!(
                keys.try_claim(
                    &handle,
                    handle.cancellation_handle().checkpoint().generation(),
                    delivery,
                    false
                )
                .await
                .unwrap()
                .is_none()
            );
        }
        assert!(pending.has_steers());
        let steer = tokio::select! {
            result = &mut prompt => panic!("prompt ended before background release: {result:?}"),
            steer = receive_wire(&mut client_io, "steer insertion") => steer,
        };
        assert!(steer["result"]["messageId"].is_string());
        timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = &mut prompt => panic!("prompt ended before background release: {result:?}"),
                _ = async {
                    while turns.load(Ordering::SeqCst) < 3 {
                        tokio::task::yield_now().await;
                    }
                } => {}
            }
        }).await.expect("steer did not drive a turn during settlement");
        release.notify_one();
        timeout(Duration::from_secs(1), &mut prompt)
            .await
            .expect("structured v2 prompt did not synthesize")
            .unwrap();
        assert_running_then_idle(
            &recording.updates.lock().unwrap(),
            wire::StopReason::EndTurn,
        );
        let updates = recording.updates.lock().unwrap().clone();
        assert!(
            updates
                .iter()
                .all(|update| !matches!(update.update, wire::SessionUpdate::PlanUpdate(_)))
        );
        assert!(
            updates.iter().any(|update| matches!(
                &update.update,
                wire::SessionUpdate::ToolCallUpdate(tool)
                    if tool.tool_call_id.to_string() == "background-call"
                        && tool.status == MaybeUndefined::Value(wire::ToolCallStatus::Completed)
            )),
            "background completion must update its tool card"
        );
        let steer_id = steer["result"]["messageId"]
            .as_str()
            .expect("steer must insert before idle");
        let user = updates
            .iter()
            .position(|update| {
                matches!(
                    &update.update, wire::SessionUpdate::UserMessage(message)
                        if message.message_id.to_string() == steer_id,
                )
            })
            .unwrap();
        let synthesis = updates
            .iter()
            .position(|update| {
                serde_json::to_string(&update.update)
                    .unwrap()
                    .contains("autonomous background completion")
            })
            .unwrap();
        assert!(user < synthesis, "terminal steer must precede synthesis");
        assert!(
            turns.load(Ordering::SeqCst) >= 4,
            "steer and detached result must each drive a turn"
        );
        server.abort();
        assert!(
            timeout(Duration::from_millis(20), tasks.next_event())
                .await
                .is_err()
        );
    }

    fn bind_test_session(
        integration: &AcpIntegration,
        session_id: &wire::SessionId,
        sink: RecordingSink,
    ) -> AcpSessionHandle {
        integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                SessionId::new(session_id.to_string()),
                sink,
            ))
            .unwrap()
    }

    async fn drive_test_prompt<S: ModelSession + Send + 'static>(
        session_id: &wire::SessionId,
        integration: &AcpIntegration,
        driver: &mut LoopDriver<S>,
        handle: &AcpSessionHandle,
        cancellation: TurnCancellation,
    ) -> Result<FinishReason, AcpRuntimeError> {
        let sink = ResponseReplacementSink::new(RecordingSink::default());
        let activity = native_activity(session_id.clone(), sink.clone());
        drive_prompt(
            &TurnContext {
                session_id,
                integration,
                handle,
                sink: &sink,
                activity: &activity,
            },
            driver,
            TurnOptions {
                allow_follow_up: false,
                background_continuation_owed: false,
                cancellation,
                structured: None,
                delivery: None,
            },
        )
        .await
    }

    #[tokio::test]
    async fn cancellation_at_tool_boundary_retires_turn() {
        let integration = AcpIntegration::default();
        let session_id = wire::SessionId::new("boundary-cancel");
        let handle = bind_test_session(&integration, &session_id, RecordingSink::default());
        let cancellation = handle.cancellation_handle().checkpoint();
        let turns = Arc::new(AtomicU64::new(0));
        let release = Arc::new(Notify::new());
        release.notify_one();
        let tool = BlockingTool {
            spec: ToolSpec {
                name: ToolName::new("missing-tool"),
                description: "complete one foreground round".into(),
                input_schema: json!({"type": "object"}),
                output_schema: None,
                annotations: ToolAnnotations::default(),
                metadata: MetadataMap::new(),
            },
            entered: Arc::new(AtomicBool::new(false)),
            release,
        };
        let mut driver = Agent::builder()
            .model(TestAdapter {
                outcome: TestOutcome::ToolThenContent,
                turns: turns.clone(),
                interrupt: None,
            })
            .add_tool_source(ToolRegistry::new().with(tool))
            .permissions(agentkit_tools_core::AllowAllPermissions)
            .build()
            .unwrap()
            .start(SessionConfig::new("boundary-cancel").without_cache())
            .await
            .unwrap();
        driver
            .commit_input(
                vec![Item::text(ItemKind::User, "first")],
                cancellation.clone(),
            )
            .unwrap();
        assert!(matches!(
            driver
                .next_with_cancellation(cancellation.clone())
                .await
                .unwrap(),
            LoopStep::Interrupt(LoopInterrupt::AfterToolResult(_))
        ));
        handle.interrupt();
        assert_eq!(
            drive_test_prompt(
                &session_id,
                &integration,
                &mut driver,
                &handle,
                cancellation
            )
            .await
            .unwrap(),
            FinishReason::Cancelled
        );
        assert!(
            driver
                .snapshot()
                .transcript
                .iter()
                .any(|item| item.kind == ItemKind::Tool)
        );

        let cancellation = handle.cancellation_handle().checkpoint();
        assert!(matches!(
            driver
                .next_with_cancellation(cancellation.clone())
                .await
                .unwrap(),
            LoopStep::Interrupt(LoopInterrupt::AwaitingInput(_))
        ));
        assert_eq!(turns.load(Ordering::Relaxed), 1);
        driver
            .commit_input(
                vec![Item::text(ItemKind::User, "fresh")],
                cancellation.clone(),
            )
            .unwrap();
        assert_eq!(
            drive_test_prompt(
                &session_id,
                &integration,
                &mut driver,
                &handle,
                cancellation
            )
            .await
            .unwrap(),
            FinishReason::Completed
        );
        assert!(
            driver
                .snapshot()
                .transcript
                .iter()
                .any(|item| item.kind == ItemKind::Assistant
                    && item.parts.iter().any(
                        |part| matches!(part, Part::Text(text) if text.text == "autonomous content")
                    ))
        );
    }

    #[tokio::test]
    async fn mcp_input_rejected_by_stop_can_commit_under_the_next_checkpoint() {
        let integration = AcpIntegration::default();
        let session = wire::SessionId::new("mcp-stop-race");
        let handle = bind_test_session(&integration, &session, RecordingSink::default());
        let (mut driver, _turns) = test_driver(TestOutcome::Content, "mcp-stop-race").await;
        let cancellation = handle.cancellation_handle();
        let checkpoint = cancellation.checkpoint();
        let event = crate::tools::mcp::McpEvent::notification("MCP event racing Stop");

        handle.interrupt();
        assert!(matches!(
            commit_mcp_input(&mut driver, &event, checkpoint),
            Err(LoopError::Cancelled)
        ));
        let notification_count = |driver: &LoopDriver<TestSession>| {
            driver
                .snapshot()
                .transcript
                .iter()
                .filter(|item| item.kind == ItemKind::Notification)
                .count()
        };
        assert_eq!(notification_count(&driver), 0);

        commit_mcp_input(&mut driver, &event, cancellation.checkpoint()).unwrap();
        assert_eq!(notification_count(&driver), 1);
    }

    #[tokio::test]
    async fn stop_before_dispatch_preserves_committed_prompt_without_starting_it() {
        let integration = AcpIntegration::default();
        let session = wire::SessionId::new("committed-stop");
        let handle = bind_test_session(&integration, &session, RecordingSink::default());
        let (mut driver, turns) = test_driver(TestOutcome::Content, "committed-stop").await;
        let key = wire::IdempotencyKey::new("committed-key").unwrap();
        let request = wire::PromptRequest::new(
            session.clone(),
            vec![wire::ContentBlock::Text(wire::TextContent::new(
                "committed",
            ))],
        )
        .idempotency_key(key.clone());
        let mut items = agentkit_acp::v2::content_blocks_to_items(&request.prompt).unwrap();
        let id = identity::stamp_prompt(&mut items, &request);
        let checkpoint = handle.cancellation_handle().checkpoint();
        driver.commit_input(items, checkpoint.clone()).unwrap();
        handle.interrupt();

        let reason = drive_test_prompt(&session, &integration, &mut driver, &handle, checkpoint)
            .await
            .unwrap();
        assert_eq!(reason, FinishReason::Cancelled);
        assert_eq!(turns.load(Ordering::Relaxed), 0);
        assert_eq!(
            identity::PromptKeys::restore(&session, &driver.snapshot().transcript).get(&key),
            Some(id)
        );
        let fresh = handle.cancellation_handle().checkpoint();
        assert!(matches!(
            driver.next_with_cancellation(fresh.clone()).await.unwrap(),
            LoopStep::Interrupt(LoopInterrupt::AwaitingInput(_))
        ));
        driver
            .commit_input(vec![Item::text(ItemKind::User, "fresh")], fresh.clone())
            .unwrap();
        let reason = drive_test_prompt(&session, &integration, &mut driver, &handle, fresh)
            .await
            .unwrap();
        assert_eq!(reason, FinishReason::Completed);
        assert_eq!(turns.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn cancellation_race_wins_over_provider_error() {
        let integration = AcpIntegration::default();
        let sink = RecordingSink::default();
        let session_id = wire::SessionId::new("cancel-race");
        let handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                SessionId::new("cancel-race-loop"),
                sink,
            ))
            .unwrap();

        let cancellation = handle.cancellation_handle().checkpoint();
        handle.interrupt();
        assert!(cancellation.is_cancelled());
        let (mut driver, _) = test_driver(TestOutcome::ProviderError, "cancel-race-loop").await;
        driver
            .submit_input(vec![Item::text(ItemKind::User, "cancel")])
            .unwrap();

        let result = drive_test_prompt(
            &session_id,
            &integration,
            &mut driver,
            &handle,
            cancellation,
        )
        .await;

        assert_eq!(result.unwrap(), FinishReason::Cancelled);
    }

    #[tokio::test]
    async fn provider_error_without_cancellation_remains_an_error() {
        let integration = AcpIntegration::default();
        let session_id = wire::SessionId::new("provider-error");
        let handle = bind_test_session(&integration, &session_id, RecordingSink::default());
        let (mut driver, _) = test_driver(TestOutcome::ProviderError, "provider-error").await;
        driver
            .submit_input(vec![Item::text(ItemKind::User, "fail")])
            .unwrap();
        let cancellation = handle.cancellation_handle().checkpoint();
        let result = drive_test_prompt(
            &session_id,
            &integration,
            &mut driver,
            &handle,
            cancellation,
        )
        .await;
        assert!(matches!(result, Err(AcpRuntimeError::Loop(_))));
    }

    #[tokio::test]
    async fn persistent_failure_reports_an_error_after_a_completed_answer() {
        for truncated in [false, true] {
            let integration = AcpIntegration::default();
            let recording = RecordingSink::default();
            let sink = ResponseReplacementSink::new(recording.clone());
            let session_id = wire::SessionId::new("persistent-failure");
            let activity = native_activity(session_id.clone(), sink.clone());
            let handle = bind_test_session(&integration, &session_id, recording.clone());
            let (mut driver, turns) = test_driver(
                TestOutcome::PersistentThenError { truncated },
                "persistent-failure",
            )
            .await;
            driver
                .submit_input(vec![Item::text(ItemKind::User, "work")])
                .unwrap();
            let result = finish_active_turn(
                TurnContext {
                    session_id: &session_id,
                    integration: &integration,
                    handle: &handle,
                    sink: &sink,
                    activity: &activity,
                },
                &mut driver,
                &mut SessionCursorTracker::default(),
                TurnOptions {
                    allow_follow_up: true,
                    background_continuation_owed: false,
                    cancellation: handle.cancellation_handle().checkpoint(),
                    structured: None,
                    delivery: None,
                },
                Ok(()),
            )
            .await;
            assert_eq!(turns.load(Ordering::Relaxed), 2);
            assert!(matches!(result, Err(AcpRuntimeError::Loop(_))));
            let updates = recording.updates.lock().unwrap();
            let notices: Vec<_> = updates
                .iter()
                .filter(|update| matches!(update.update, wire::SessionUpdate::Notice(_)))
                .collect();
            assert_eq!(notices.len(), 1);
            let error = result.unwrap_err().to_string();
            if !truncated {
                assert!(error.contains("Persistent follow-up failed"));
            }
            assert_error_notice(&notices[0].update, &error);
        }
    }

    #[tokio::test]
    async fn disabled_persistence_records_completed_worker_without_driving_another_turn() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("disabled-worker");
        let activity = native_activity(session_id.clone(), sink.clone());
        let handle = bind_test_session(&integration, &session_id, recording);
        let (mut driver, turns) = test_driver(
            TestOutcome::PersistentThenError { truncated: false },
            "disabled-worker",
        )
        .await;
        driver
            .submit_input(vec![Item::text(ItemKind::User, "assignment")])
            .unwrap();
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let adapter = SelectableAdapter::new(ProviderKind::OpenRouter, "test/model").unwrap();
        let tasks = AsyncTaskManager::new();
        let reason = drive_prompt(
            &TurnContext {
                session_id: &session_id,
                integration: &integration,
                handle: &handle,
                sink: &sink,
                activity: &activity,
            },
            &mut driver,
            TurnOptions {
                allow_follow_up: true,
                background_continuation_owed: false,
                cancellation: handle.cancellation_handle().checkpoint(),
                structured: None,
                delivery: Some(&mut PromptPreparation {
                    adapter: Some(&adapter),
                    prompt_keys: &PromptAdmission::default(),
                    runtime: &runtime,
                    skill_catalog: &mut skill_catalog::SkillCatalogMonitor::new(&[]).unwrap(),
                    tasks: &tasks.handle(),
                    background_jobs: &BackgroundJobs::default(),
                    structured_completion: false,
                }),
            },
        )
        .await
        .unwrap();
        assert_eq!(reason, FinishReason::Completed);
        assert_eq!(
            driver
                .snapshot()
                .transcript
                .iter()
                .filter_map(|item| crate::modes::pending_handoff(item))
                .collect::<Vec<_>>(),
            ["autonomous content"]
        );
        assert!(matches!(
            driver.next().await.unwrap(),
            LoopStep::Interrupt(LoopInterrupt::AwaitingInput(_))
        ));
        assert_eq!(turns.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn autonomous_wake_with_steer_delivery_does_not_start_persistent_passes() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("persistent-wake");
        let activity = native_activity(session_id.clone(), sink.clone());
        let handle = bind_test_session(&integration, &session_id, recording);
        let (mut driver, turns) = test_driver(
            TestOutcome::PersistentThenError { truncated: true },
            "persistent-wake",
        )
        .await;
        driver
            .submit_input(vec![Item::notification("background result")])
            .unwrap();
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let tasks = AsyncTaskManager::new();
        drive_autonomous(
            TurnContext {
                session_id: &session_id,
                integration: &integration,
                handle: &handle,
                sink: &sink,
                activity: &activity,
            },
            &AtomicBool::new(false),
            &mut driver,
            &mut SessionCursorTracker::default(),
            Some(PromptPreparation {
                adapter: None,
                prompt_keys: &PromptAdmission::default(),
                runtime: &runtime,
                skill_catalog: &mut skill_catalog::SkillCatalogMonitor::new(&[]).unwrap(),
                tasks: &tasks.handle(),
                background_jobs: &BackgroundJobs::default(),
                structured_completion: false,
            }),
            handle.cancellation_handle().checkpoint(),
        )
        .await
        .unwrap();
        assert_eq!(turns.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn autonomous_no_work_emits_no_state_transition() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("autonomous-no-work");
        let activity = native_activity(session_id.clone(), sink.clone());
        let handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                SessionId::new("autonomous_no_work_emits_no_state_transition-loop"),
                sink.clone(),
            ))
            .unwrap();
        let turns = Arc::new(AtomicU64::new(0));
        let observer = ResponseReplacementObserver::new(
            integration.clone(),
            sink.clone(),
            session_id.clone(),
            activity.clone(),
        );
        let mut driver = Agent::builder()
            .model(TestAdapter {
                outcome: TestOutcome::Content,
                turns: turns.clone(),
                interrupt: None,
            })
            .observer(observer)
            .build()
            .unwrap()
            .start(
                SessionConfig::new(SessionId::new(
                    "autonomous_no_work_emits_no_state_transition-loop",
                ))
                .without_cache(),
            )
            .await
            .unwrap();
        let busy = AtomicBool::new(false);

        drive_autonomous(
            TurnContext {
                session_id: &session_id,
                integration: &integration,
                handle: &handle,
                sink: &sink,
                activity: &activity,
            },
            &busy,
            &mut driver,
            &mut SessionCursorTracker::default(),
            None,
            handle.cancellation_handle().checkpoint(),
        )
        .await
        .unwrap();

        assert_eq!(turns.load(Ordering::Relaxed), 0);
        assert!(!busy.load(Ordering::Relaxed));
        assert_eq!(recording.flushes.load(Ordering::Relaxed), 1);
        assert!(recording.updates.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn autonomous_content_emits_running_then_idle() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("autonomous-content");
        let activity = native_activity(session_id.clone(), sink.clone());
        let loop_session_id = SessionId::new("autonomous-content-loop");
        let handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                loop_session_id.clone(),
                sink.clone(),
            ))
            .unwrap();
        let turns = Arc::new(AtomicU64::new(0));
        let observer = ResponseReplacementObserver::new(
            integration.clone(),
            sink.clone(),
            session_id.clone(),
            activity.clone(),
        );
        let mut driver = Agent::builder()
            .model(TestAdapter {
                outcome: TestOutcome::Content,
                turns: Arc::clone(&turns),
                interrupt: None,
            })
            .observer(observer)
            .build()
            .unwrap()
            .start(SessionConfig::new(loop_session_id).without_cache())
            .await
            .unwrap();
        driver
            .submit_input(vec![Item::notification("background event")])
            .unwrap();
        let busy = AtomicBool::new(false);

        drive_autonomous(
            TurnContext {
                session_id: &session_id,
                integration: &integration,
                handle: &handle,
                sink: &sink,
                activity: &activity,
            },
            &busy,
            &mut driver,
            &mut SessionCursorTracker::default(),
            None,
            handle.cancellation_handle().checkpoint(),
        )
        .await
        .unwrap();

        assert_eq!(turns.load(Ordering::Relaxed), 1);
        assert!(!busy.load(Ordering::Relaxed));
        assert_eq!(recording.flushes.load(Ordering::Relaxed), 1);
        let update_count = recording.updates.lock().unwrap().len();
        for _ in 0..2 {
            drive_autonomous(
                TurnContext {
                    session_id: &session_id,
                    integration: &integration,
                    handle: &handle,
                    sink: &sink,
                    activity: &activity,
                },
                &busy,
                &mut driver,
                &mut SessionCursorTracker::default(),
                None,
                handle.cancellation_handle().checkpoint(),
            )
            .await
            .unwrap();
        }
        assert_eq!(turns.load(Ordering::Relaxed), 1);
        assert_eq!(recording.updates.lock().unwrap().len(), update_count);
        let updates = recording.updates.lock().unwrap();
        assert!(updates.iter().any(|update| {
            serde_json::to_string(&update.update)
                .unwrap()
                .contains("autonomous content")
        }));
        assert_running_then_idle(&updates, wire::StopReason::EndTurn);
    }

    #[tokio::test]
    async fn autonomous_provider_error_emits_running_error_idle() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("autonomous-provider-error");
        let activity = native_activity(session_id.clone(), sink.clone());
        let handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                SessionId::new("autonomous_provider_error_emits_running_error_idle-loop"),
                sink.clone(),
            ))
            .unwrap();
        let turns = Arc::new(AtomicU64::new(0));
        let observer = ResponseReplacementObserver::new(
            integration.clone(),
            sink.clone(),
            session_id.clone(),
            activity.clone(),
        );
        let mut driver = Agent::builder()
            .model(TestAdapter {
                outcome: TestOutcome::ProviderError,
                turns: turns.clone(),
                interrupt: None,
            })
            .observer(observer)
            .build()
            .unwrap()
            .start(
                SessionConfig::new(SessionId::new(
                    "autonomous_provider_error_emits_running_error_idle-loop",
                ))
                .without_cache(),
            )
            .await
            .unwrap();
        driver
            .submit_input(vec![Item::notification("background event")])
            .unwrap();
        let busy = AtomicBool::new(false);

        let result = drive_autonomous(
            TurnContext {
                session_id: &session_id,
                integration: &integration,
                handle: &handle,
                sink: &sink,
                activity: &activity,
            },
            &busy,
            &mut driver,
            &mut SessionCursorTracker::default(),
            None,
            handle.cancellation_handle().checkpoint(),
        )
        .await;

        assert!(matches!(result, Err(AcpRuntimeError::Loop(_))));
        assert_eq!(turns.load(Ordering::Relaxed), 1);
        assert!(!busy.load(Ordering::Relaxed));
        assert_eq!(recording.flushes.load(Ordering::Relaxed), 1);
        let updates = recording.updates.lock().unwrap();
        assert_eq!(updates.len(), 3);
        assert_error_notice(&updates[1].update, "provider failed");
        assert_running_then_idle(&updates, error_stop_reason());
    }

    #[tokio::test]
    async fn autonomous_cancellation_has_no_error_diagnostic_or_continuation() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("autonomous-cancel");
        let activity = native_activity(session_id.clone(), sink.clone());
        let handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                SessionId::new(
                    "autonomous_cancellation_has_no_error_diagnostic_or_continuation-loop",
                ),
                sink.clone(),
            ))
            .unwrap();
        let turns = Arc::new(AtomicU64::new(0));
        let observer = ResponseReplacementObserver::new(
            integration.clone(),
            sink.clone(),
            session_id.clone(),
            activity.clone(),
        );
        let mut driver = Agent::builder()
            .model(TestAdapter {
                outcome: TestOutcome::ProviderError,
                turns: turns.clone(),
                interrupt: Some(handle.clone()),
            })
            .observer(observer)
            .build()
            .unwrap()
            .start(
                SessionConfig::new(SessionId::new(
                    "autonomous_cancellation_has_no_error_diagnostic_or_continuation-loop",
                ))
                .without_cache(),
            )
            .await
            .unwrap();
        driver
            .submit_input(vec![Item::notification("background event")])
            .unwrap();
        let busy = AtomicBool::new(false);

        drive_autonomous(
            TurnContext {
                session_id: &session_id,
                integration: &integration,
                handle: &handle,
                sink: &sink,
                activity: &activity,
            },
            &busy,
            &mut driver,
            &mut SessionCursorTracker::default(),
            None,
            handle.cancellation_handle().checkpoint(),
        )
        .await
        .unwrap();

        assert_eq!(turns.load(Ordering::Relaxed), 1);
        assert!(!busy.load(Ordering::Relaxed));
        assert_eq!(recording.flushes.load(Ordering::Relaxed), 1);
        assert_running_then_idle(
            &recording.updates.lock().unwrap(),
            wire::StopReason::Cancelled,
        );
    }

    #[tokio::test]
    async fn flush_failure_after_content_reports_error_before_idle_once() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        recording.fail_flush.store(true, Ordering::Relaxed);
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("failed-flush");
        let activity = native_activity(session_id.clone(), sink.clone());
        let handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                SessionId::new("failed-flush-loop"),
                sink.clone(),
            ))
            .unwrap();
        let observer = ResponseReplacementObserver::new(
            integration.clone(),
            sink.clone(),
            session_id.clone(),
            activity.clone(),
        );
        let mut driver = Agent::builder()
            .model(TestAdapter {
                outcome: TestOutcome::Content,
                turns: Arc::new(AtomicU64::new(0)),
                interrupt: None,
            })
            .observer(observer)
            .build()
            .unwrap()
            .start(SessionConfig::new(SessionId::new("failed-flush-loop")).without_cache())
            .await
            .unwrap();
        driver
            .submit_input(vec![Item::notification("work")])
            .unwrap();
        let result = drive_autonomous(
            TurnContext {
                session_id: &session_id,
                integration: &integration,
                handle: &handle,
                sink: &sink,
                activity: &activity,
            },
            &AtomicBool::new(false),
            &mut driver,
            &mut SessionCursorTracker::default(),
            None,
            handle.cancellation_handle().checkpoint(),
        )
        .await;
        assert!(matches!(result, Err(AcpRuntimeError::ClientClosed)));
        activity.settle(None, None).unwrap();
        assert_eq!(recording.flushes.load(Ordering::Relaxed), 1);
        let updates = recording.updates.lock().unwrap();
        assert_running_then_idle(&updates, error_stop_reason());
        assert_error_notice(
            &updates[updates.len() - 2].update,
            &AcpRuntimeError::ClientClosed.to_string(),
        );
    }

    #[tokio::test]
    async fn autonomous_finish_error_emits_running_error_idle() {
        let integration = AcpIntegration::default();
        let recording = RecordingSink::default();
        let sink = ResponseReplacementSink::new(recording.clone());
        let session_id = wire::SessionId::new("autonomous-error");
        let activity = native_activity(session_id.clone(), sink.clone());
        let handle = integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                SessionId::new("autonomous_finish_error_emits_running_error_idle-loop"),
                sink.clone(),
            ))
            .unwrap();
        let turns = Arc::new(AtomicU64::new(0));
        let observer = ResponseReplacementObserver::new(
            integration.clone(),
            sink.clone(),
            session_id.clone(),
            activity.clone(),
        );
        let mut driver = Agent::builder()
            .model(TestAdapter {
                outcome: TestOutcome::FinishError,
                turns: turns.clone(),
                interrupt: None,
            })
            .observer(observer)
            .build()
            .unwrap()
            .start(
                SessionConfig::new(SessionId::new(
                    "autonomous_finish_error_emits_running_error_idle-loop",
                ))
                .without_cache(),
            )
            .await
            .unwrap();
        driver
            .submit_input(vec![Item::notification("background event")])
            .unwrap();
        let busy = AtomicBool::new(false);

        let result = drive_autonomous(
            TurnContext {
                session_id: &session_id,
                integration: &integration,
                handle: &handle,
                sink: &sink,
                activity: &activity,
            },
            &busy,
            &mut driver,
            &mut SessionCursorTracker::default(),
            None,
            handle.cancellation_handle().checkpoint(),
        )
        .await;

        assert!(matches!(result, Err(AcpRuntimeError::Loop(_))));
        assert_eq!(turns.load(Ordering::Relaxed), 1);
        assert!(!busy.load(Ordering::Relaxed));
        assert_eq!(recording.flushes.load(Ordering::Relaxed), 1);
        let updates = recording.updates.lock().unwrap();
        assert_eq!(updates.len(), 3);
        assert_error_notice(&updates[1].update, "loop error: model turn failed");
        assert_running_then_idle(&updates, error_stop_reason());
    }

    #[test]
    fn available_commands_advertises_compact_and_skill_optional_arguments() {
        let notification = available_commands_update(
            wire::SessionId::new("session"),
            vec![
                ("compact".into(), "Compact the session context".into()),
                ("review".into(), "Review changes".into()),
            ],
        );
        let wire::SessionUpdate::AvailableCommandsUpdate(update) = notification.update else {
            panic!("expected available commands update");
        };
        assert_eq!(
            update
                .available_commands
                .iter()
                .map(wire::AvailableCommand::name)
                .collect::<Vec<_>>(),
            ["compact", "review"]
        );
        let wire::AvailableCommand::Command(compact) = &update.available_commands[0] else {
            panic!("expected native compact slash command");
        };
        let wire::AvailableCommand::Command(review) = &update.available_commands[1] else {
            panic!("expected native review slash command");
        };
        let Some(wire::AvailableCommandInput::Text(input)) = &compact.input else {
            panic!("expected compact next-message hint");
        };
        assert_eq!(input.hint, "Optional next message after compaction");
        assert_eq!(review.description, "Review changes");
        let Some(wire::AvailableCommandInput::Text(input)) = &review.input else {
            panic!("expected text argument hint");
        };
        assert_eq!(input.hint, "Optional arguments");
        let encoded = serde_json::to_value(&update).unwrap();
        assert_eq!(encoded["availableCommands"][0]["type"], "command");
        assert_eq!(encoded["availableCommands"][0]["name"], "compact");
        assert_eq!(encoded["availableCommands"][0]["input"]["type"], "text");
        assert_eq!(
            encoded["availableCommands"][0]["input"]["hint"],
            "Optional next message after compaction"
        );
        assert_eq!(encoded["availableCommands"][1]["type"], "command");
        assert_eq!(encoded["availableCommands"][1]["input"]["type"], "text");
    }

    #[tokio::test]
    async fn status_requires_foreground_background_and_terminal_settlement() {
        let root = tempfile::tempdir().unwrap();
        let server = Server::new(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            SessionRegistry::new(),
        );
        let id = wire::SessionId::new("status-session");
        let sink = RecordingSink::default();
        let integration = server
            .integration
            .bind_session(AcpSessionBinding::new(
                id.clone(),
                SessionId::new("status-session"),
                sink.clone(),
            ))
            .unwrap();
        let (commands, mut received) = mpsc::channel(1);
        let (persistence, mut changes) = mpsc::channel(1);
        let busy = Arc::new(AtomicBool::new(false));
        let jobs = BackgroundJobs::default();
        server.sessions.lock().unwrap().insert(
            id.clone(),
            SessionHandle {
                prompt_keys: Arc::default(),
                cwd: server.runtime.root().to_path_buf(),
                mcp: server.runtime.mcp_for_test().clone(),
                activity: SessionActivity::new(|_| Ok(())),
                subagents: None,
                token: 1,
                commands,
                persistence,
                pending_config: Arc::default(),
                integration,
                busy: busy.clone(),
                background_jobs: jobs.clone(),
                background_stop: None,
                tasks: AsyncTaskManager::new().handle(),
            },
        );
        let request = || super::super::SessionStatusRequest {
            session_id: id.to_string(),
        };
        assert!(server.session_status(request()).await.unwrap().settled);
        let config = || wire::SetSessionConfigOptionRequest::new(id.clone(), "persistent", true);
        let dispatch = server.dispatch_config(config(), Box::new(|_| {}));
        assert!(!server.session_status(request()).await.unwrap().settled);
        drop(dispatch);
        assert!(server.session_status(request()).await.unwrap().settled);
        server.dispatch_config(config(), Box::new(|_| {})).await;
        assert!(!server.session_status(request()).await.unwrap().settled);
        let change = changes.try_recv().unwrap();
        // The mailbox is empty now, but the committed snapshot still needs a reply.
        assert!(!server.session_status(request()).await.unwrap().settled);
        (change.reply)(Ok(wire::SetSessionConfigOptionResponse::new(Vec::new())));
        assert!(server.session_status(request()).await.unwrap().settled);
        busy.store(true, Ordering::Release);
        let status = server.session_status(request()).await.unwrap();
        assert!(status.foreground_active && !status.settled);
        busy.store(false, Ordering::Release);
        jobs.register_foreground_for_test("background");
        jobs.detach("background").unwrap();
        let status = server.session_status(request()).await.unwrap();
        assert!(status.background_active && !status.foreground_active && !status.settled);
        jobs.finish_for_test("background");
        let status = server.session_status(request()).await.unwrap();
        assert!(
            !status.background_active && status.pending_background_terminals && !status.settled
        );
        jobs.acknowledge_terminal(&agentkit_core::ToolCallId::new("background"));
        assert!(server.session_status(request()).await.unwrap().settled);
        sink.fail_flush.store(true, Ordering::Release);
        // Status is observational, not a transport drain/flush request.
        assert!(server.session_status(request()).await.unwrap().settled);
        assert!(matches!(
            received.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        server.sessions.lock().unwrap().remove(&id);
        assert!(server.session_status(request()).await.is_err());
    }

    #[tokio::test]
    async fn set_config_rejects_poisoned_session_map_without_queueing_switch() {
        let root = tempfile::tempdir().unwrap();
        let server = Server::new(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            SessionRegistry::new(),
        );
        let session_id = wire::SessionId::new("poisoned-session");
        let integration = server
            .integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                SessionId::new("poisoned-session"),
                RecordingSink::default(),
            ))
            .unwrap();
        let (commands, mut received) = mpsc::channel(1);
        let (persistence, changes) = mpsc::channel(1);
        server.sessions.lock().unwrap().insert(
            session_id.clone(),
            SessionHandle {
                prompt_keys: Arc::default(),
                cwd: server.runtime.root().to_path_buf(),
                mcp: server.runtime.mcp_for_test().clone(),
                activity: SessionActivity::new(|_| Ok(())),
                subagents: None,
                token: 1,
                commands,
                persistence,
                pending_config: Arc::default(),
                integration,
                busy: Arc::new(AtomicBool::new(false)),
                background_jobs: BackgroundJobs::default(),
                background_stop: None,
                tasks: AsyncTaskManager::new().handle(),
            },
        );
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _guard = server.sessions.lock().unwrap();
                panic!("poison session map");
            }))
            .is_err()
        );

        let rejected = timeout(
            Duration::from_secs(1),
            server.set_config(wire::SetSessionConfigOptionRequest::new(
                session_id.clone(),
                "persistent",
                false,
            )),
        )
        .await
        .expect("poison must reject live persistence changes")
        .unwrap_err();
        assert_eq!(
            rejected.code,
            agent_client_protocol::ErrorCode::INTERNAL_ERROR
        );
        assert!(changes.is_empty());
        for id in [session_id, wire::SessionId::new("missing-session")] {
            let error = timeout(
                Duration::from_secs(1),
                server.set_config(wire::SetSessionConfigOptionRequest::new(
                    id,
                    super::super::MODEL_CONFIG_ID,
                    "openai-subscription:gpt-5.4-mini",
                )),
            )
            .await
            .expect("poison must return an error without waiting for the actor")
            .unwrap_err();
            assert_eq!(error.code, agent_client_protocol::ErrorCode::INTERNAL_ERROR);
            assert_eq!(
                error.data,
                Some(json!(AcpRuntimeError::ClientClosed.to_string()))
            );
        }
        assert!(server.sessions.is_poisoned());
        assert!(matches!(
            received.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn sdk_error_marks_only_missing_credentials_as_authentication_required() {
        let missing_detail = "openrouter_auth_required: set OPENROUTER_API_KEY or run `kit auth login openrouter` before using the OpenRouter provider";
        let missing = sdk_error(AcpRuntimeError::Loop(missing_detail.into()));
        assert_eq!(
            missing.code,
            agent_client_protocol::ErrorCode::AUTH_REQUIRED
        );
        let data = missing.data.unwrap();
        let required = AuthenticationRequiredData::from_value(&data).unwrap();
        assert_eq!(required.method_id, "openrouter");
        assert_eq!(required.detail, format!("loop error: {missing_detail}"));

        let speakeasy = sdk_error(AcpRuntimeError::Loop(
            "speakeasy_auth_required: run `kit auth login speakeasy`".into(),
        ));
        assert_eq!(
            speakeasy.code,
            agent_client_protocol::ErrorCode::AUTH_REQUIRED
        );
        assert_eq!(
            AuthenticationRequiredData::from_value(speakeasy.data.as_ref().unwrap())
                .unwrap()
                .method_id,
            "speakeasy"
        );

        let unrelated = sdk_error(AcpRuntimeError::Loop(
            "stored OpenRouter credentials cannot be used with a noncanonical endpoint".into(),
        ));
        assert!(matches!(unrelated.data, Some(serde_json::Value::String(_))));
    }

    #[test]
    fn terminal_auth_login_route_rejects_in_process_login() {
        let root = tempfile::tempdir().unwrap();
        let server = Server::new(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            SessionRegistry::new(),
        );

        for (method_id, expected_detail) in [
            (
                "openai",
                "terminal authentication methods must be launched as a separate agent invocation",
            ),
            (
                "unknown",
                "authentication method was not advertised by this agent",
            ),
        ] {
            let error = server
                .login(wire::LoginAuthRequest::new(method_id))
                .unwrap_err();
            let data = error.data.unwrap();

            assert_eq!(error.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
            assert_eq!(data["methodId"], method_id);
            assert_eq!(data["detail"], expected_detail);
        }
    }

    fn pending_publication(
        server: &Arc<Server>,
        id: &str,
    ) -> (
        PendingSessionPublication,
        tokio::task::JoinHandle<()>,
        mpsc::Receiver<Command>,
    ) {
        let session_id = wire::SessionId::new(id.to_owned());
        let integration = server
            .integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                SessionId::new(id.to_owned()),
                RecordingSink::default(),
            ))
            .unwrap();
        let token = server.registry.next_token().unwrap();
        let (completed, completion) = watch::channel(false);
        let guard = ActorGuard {
            server: Arc::downgrade(server),
            registry: server.registry.clone(),
            session_id: session_id.clone(),
            token,
            completed,
        };
        let actor = tokio::spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        });
        let (commands, received) = mpsc::channel(1);
        (
            PendingSessionPublication {
                token,
                interrupt: Arc::new(|| {}),
                close: Arc::new(|| {
                    Box::pin(async {
                        Ok(super::super::SessionCloseReport {
                            checkpoint_error: None,
                        })
                    })
                }),
                actor: actor.abort_handle(),
                completed: completion,
                session_id,
                session: SessionHandle {
                    prompt_keys: Arc::default(),
                    cwd: server.runtime.root().to_path_buf(),
                    mcp: server.runtime.mcp_for_test().clone(),
                    activity: SessionActivity::new(|_| Ok(())),
                    subagents: None,
                    token,
                    commands,
                    persistence: mpsc::channel(1).0,
                    pending_config: Arc::default(),
                    integration,
                    busy: Arc::new(AtomicBool::new(false)),
                    background_jobs: BackgroundJobs::default(),
                    background_stop: None,
                    tasks: AsyncTaskManager::new().handle(),
                },
            },
            actor,
            received,
        )
    }

    #[tokio::test]
    async fn failed_publication_rolls_back_registration_and_unwind_isolates_connection() {
        for unwind in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let registry = SessionRegistry::new();
            let server = Arc::new(Server::new(
                Runtime::new(root.path(), "gpt-5.4").unwrap(),
                registry.clone(),
            ));
            let mut admission = registry.begin_attachment().unwrap();
            let (publication, actor, _received) =
                pending_publication(&server, "failed-publication");
            let mut completed = publication.completed.clone();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                server.publish_session::<()>(&mut admission, publication, || {
                    if unwind {
                        panic!("commit callback unwound");
                    }
                    Err(AcpRuntimeError::ClientClosed)
                })
            }));
            if unwind {
                assert!(outcome.is_err());
            } else {
                assert!(outcome.unwrap().is_err());
            }
            assert!(registry.inner.state.lock().unwrap().v2_sessions.is_empty());
            assert_eq!(server.sessions.is_poisoned(), unwind);
            let error = server
                .prompt_route(&wire::SessionId::new("failed-publication"))
                .err()
                .expect("failed publication must not leave a usable route");
            if unwind {
                assert!(matches!(error, AcpRuntimeError::ClientClosed));
            } else {
                assert!(matches!(error, AcpRuntimeError::SessionNotFound(_)));
            }
            assert!(
                timeout(Duration::from_secs(1), actor)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is_cancelled()
            );
            if !*completed.borrow() {
                completed.changed().await.unwrap();
            }
            assert!(*completed.borrow());
            assert_eq!(registry.inner.state.lock().unwrap().pending_attachments, 0);
        }
    }

    #[tokio::test]
    async fn rejected_publication_does_not_commit_or_register() {
        let root = tempfile::tempdir().unwrap();
        let registry = SessionRegistry::new();
        let server = Arc::new(Server::new(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            registry.clone(),
        ));
        let mut admission = registry.begin_attachment().unwrap();
        registry.close_gate_and_snapshot(false);
        let (publication, actor, _received) = pending_publication(&server, "rejected-publication");
        let result = server.publish_session::<()>(&mut admission, publication, || {
            panic!("rejected commit ran")
        });
        assert!(matches!(
            result,
            Err(SessionPublicationError::AdmissionClosed)
        ));
        assert!(server.sessions.lock().unwrap().is_empty());
        assert!(registry.inner.state.lock().unwrap().v2_sessions.is_empty());
        drop(admission);
        assert_eq!(registry.inner.state.lock().unwrap().pending_attachments, 0);
        assert!(
            timeout(Duration::from_secs(1), actor)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
    }

    #[tokio::test]
    async fn duplicate_publication_preserves_the_original_registration() {
        let root = tempfile::tempdir().unwrap();
        let registry = SessionRegistry::new();
        let server = Arc::new(Server::new(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            registry.clone(),
        ));
        let mut original_admission = registry.begin_attachment().unwrap();
        let (original, original_actor, _received) = pending_publication(&server, "original");
        let token = original.token;
        server
            .publish_session::<()>(&mut original_admission, original, || Ok(()))
            .unwrap();
        let mut duplicate_admission = registry.begin_attachment().unwrap();
        let (mut duplicate, duplicate_actor, _duplicate_received) =
            pending_publication(&server, "duplicate");
        duplicate.token = token;
        duplicate.session.token = token;
        assert!(matches!(
            server.publish_session::<()>(&mut duplicate_admission, duplicate, || panic!(
                "duplicate commit ran"
            )),
            Err(SessionPublicationError::AdmissionClosed)
        ));
        assert_eq!(
            registry
                .inner
                .state
                .lock()
                .unwrap()
                .v2_sessions
                .get(&token)
                .unwrap()
                .actor
                .id(),
            original_actor.id()
        );
        assert!(!original_actor.is_finished());
        assert!(
            server
                .prompt_route(&wire::SessionId::new("original"))
                .is_ok()
        );
        assert!(
            server
                .prompt_route(&wire::SessionId::new("duplicate"))
                .is_err()
        );
        assert!(
            timeout(Duration::from_secs(1), duplicate_actor)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
        // The rejected actor's guard uses its independently allocated original
        // token; it must not remove the successfully published actor either.
        assert!(
            registry
                .inner
                .state
                .lock()
                .unwrap()
                .v2_sessions
                .contains_key(&token)
        );
        original_actor.abort();
        let _ = original_actor.await;
    }

    #[tokio::test]
    async fn explicit_close_and_reset_join_acknowledgement_and_actor_exit() {
        for outcome in ["ok", "checkpoint", "error", "delivery", "missing_ack"] {
            for (cancel_request, reset_after_exit) in
                [(false, false), (true, false), (false, true), (true, true)]
            {
                let root = tempfile::tempdir().unwrap();
                // Stand in for credential storage at the reset callback boundary.
                let credentials = root.path().join("credentials");
                std::fs::write(&credentials, "test credential").unwrap();
                let cleanup_ok = matches!(outcome, "ok" | "checkpoint");
                let registry = SessionRegistry::new();
                let server = Arc::new(Server::new(
                    Runtime::new(root.path(), "gpt-5.4").unwrap(),
                    registry.clone(),
                ));
                let id = wire::SessionId::new("overlapping-close");
                let token = registry.next_token().unwrap();
                let (commands, mut received) = mpsc::channel(1);
                let (completed, completion) = watch::channel(false);
                let (accepted, accepted_rx) = oneshot::channel();
                let (acknowledge, acknowledge_rx) = oneshot::channel();
                let (acknowledged, acknowledged_rx) = oneshot::channel();
                let (exit, exit_rx) = oneshot::channel();
                let guard = ActorGuard {
                    server: Arc::downgrade(&server),
                    registry: registry.clone(),
                    session_id: id.clone(),
                    token,
                    completed,
                };
                // Fake only the actor command boundary. Exercise the real server
                // removal, detached cleanup, registration and reset paths.
                let actor = tokio::spawn(async move {
                    let _guard = guard;
                    let Some(Command::Close { reply }) = received.recv().await else {
                        panic!("expected close");
                    };
                    accepted.send(()).unwrap();
                    acknowledge_rx.await.unwrap();
                    if outcome == "missing_ack" {
                        drop(reply);
                    } else {
                        // Use the same outcome classification as the real actor.
                        let report = super::super::SessionCloseReport::from_outcomes(
                            outcome != "error",
                            if outcome == "delivery" {
                                Err(AcpRuntimeError::ClientClosed)
                            } else {
                                Ok(())
                            },
                            if outcome == "checkpoint" {
                                Err(AcpRuntimeError::Loop("checkpoint failed".into()))
                            } else {
                                Ok(())
                            },
                        );
                        let _ = reply.send(report);
                    }
                    acknowledged.send(()).unwrap();
                    exit_rx.await.unwrap();
                });
                let background_jobs = BackgroundJobs::default();
                let tasks = AsyncTaskManager::new().handle();
                let weak = commands.downgrade();
                let close: super::super::CloseV2Session = Arc::new(move || {
                    let weak = weak.clone();
                    Box::pin(async move {
                        let commands = weak.upgrade().ok_or(AcpRuntimeError::ClientClosed)?;
                        let (reply, acknowledged) = oneshot::channel();
                        commands
                            .send(Command::Close { reply })
                            .await
                            .map_err(|_| AcpRuntimeError::ClientClosed)?;
                        acknowledged
                            .await
                            .map_err(|_| AcpRuntimeError::ClientClosed)?
                    })
                });
                registry
                    .register_v2(
                        &mut registry.begin_attachment().unwrap(),
                        token,
                        Arc::new(|| {}),
                        close,
                        actor.abort_handle(),
                        completion,
                    )
                    .unwrap();
                let integration = server
                    .integration
                    .bind_session(AcpSessionBinding::new(
                        id.clone(),
                        SessionId::new("overlapping-close"),
                        RecordingSink::default(),
                    ))
                    .unwrap();
                server.sessions.lock().unwrap().insert(
                    id.clone(),
                    SessionHandle {
                        prompt_keys: Arc::default(),
                        activity: SessionActivity::new(|_| Ok(())),
                        cwd: server.runtime.root().to_path_buf(),
                        mcp: server.runtime.mcp_for_test().clone(),
                        integration,
                        busy: Arc::new(AtomicBool::new(false)),
                        subagents: None,
                        token,
                        commands,
                        persistence: mpsc::channel(1).0,
                        pending_config: Arc::default(),
                        background_jobs,
                        background_stop: None,
                        tasks,
                    },
                );
                let admission_before_close =
                    reset_after_exit.then(|| registry.begin_attachment().unwrap());
                let closing_server = Arc::clone(&server);
                let mut request = tokio::spawn(async move {
                    closing_server
                        .close(wire::CloseSessionRequest::new(id))
                        .await
                });
                accepted_rx.await.unwrap();
                assert!(server.sessions.lock().unwrap().is_empty());
                assert!(matches!(
                    server
                        .closing
                        .detached_source("overlapping-close".into(), None),
                    Err(AcpRuntimeError::SessionNotFound(_))
                ));
                if cancel_request {
                    request.abort();
                }
                let mut reset = Box::pin(registry.reset_authentication_with(async {
                    std::fs::remove_file(&credentials).unwrap();
                    "reset"
                }));
                if !reset_after_exit {
                    assert!(futures_util::poll!(reset.as_mut()).is_pending());
                }
                acknowledge.send(()).unwrap();
                acknowledged_rx.await.unwrap();
                assert!(
                    server
                        .closing
                        .detached_source("overlapping-close".into(), None)
                        .is_err()
                );
                // An acknowledgement (including failure) is not actor exit.
                if !reset_after_exit {
                    assert!(futures_util::poll!(reset.as_mut()).is_pending());
                }
                if !cancel_request {
                    assert!(!request.is_finished());
                }
                exit.send(()).unwrap();
                actor.await.unwrap();
                // Non-cancelled late resets also observe an already-retired
                // explicit result, not just an actor whose task has exited.
                let finished_request = if reset_after_exit {
                    Some((&mut request).await)
                } else {
                    None
                };
                if let Some(admission) = admission_before_close {
                    // No reset has run yet: even failed explicit cleanup must
                    // allow unrelated admission and preserve outstanding claims.
                    let next_admission = registry.begin_attachment().unwrap();
                    assert_eq!(next_admission.generation, admission.generation);
                    assert!(!registry.inner.lock_state().permanently_closed);
                    drop(next_admission);
                    drop(admission);
                }
                let (reopened, result) = timeout(Duration::from_secs(2), reset).await.unwrap();
                assert_eq!(reopened, cleanup_ok);
                assert_eq!(result, cleanup_ok.then_some("reset"));
                assert_eq!(credentials.exists(), !cleanup_ok);
                assert_eq!(registry.inner.lock_state().permanently_closed, !cleanup_ok);
                assert_eq!(registry.begin_attachment().is_ok(), cleanup_ok);
                let response = match finished_request {
                    Some(response) => response,
                    None => request.await,
                };
                if cancel_request {
                    assert!(response.unwrap_err().is_cancelled());
                } else {
                    assert!(
                        server
                            .closing
                            .detached_source("overlapping-close".into(), None)
                            .is_ok()
                    );
                    let response = response.unwrap();
                    assert_eq!(response.is_ok(), outcome == "ok");
                    if outcome == "checkpoint" {
                        assert!(
                            response
                                .unwrap_err()
                                .to_string()
                                .contains("checkpoint failed")
                        );
                    }
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn logout_reset_waits_for_registered_session_publication() {
        let root = tempfile::tempdir().unwrap();
        let registry = SessionRegistry::new();
        let server = Arc::new(Server::new(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            registry.clone(),
        ));
        let session_id = wire::SessionId::new("publishing-session");
        let integration = server
            .integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                SessionId::new("publishing-session"),
                RecordingSink::default(),
            ))
            .unwrap();
        let token = registry.next_token().unwrap();
        let (completed, completion) = watch::channel(false);
        let release = Arc::new(Notify::new());
        let actor_release = Arc::clone(&release);
        let dropping = Arc::new(Notify::new());
        let actor_dropping = Arc::clone(&dropping);
        let guard = ActorGuard {
            server: Arc::downgrade(&server),
            registry: registry.clone(),
            session_id: session_id.clone(),
            token,
            completed,
        };
        let actor_task = tokio::spawn(async move {
            let _guard = guard;
            actor_release.notified().await;
            actor_dropping.notify_one();
        });
        let close_release = Arc::clone(&release);
        let close = Arc::new(move || {
            let close_release = Arc::clone(&close_release);
            Box::pin(async move {
                close_release.notify_one();
                Ok(super::super::SessionCloseReport {
                    checkpoint_error: None,
                })
            })
                as std::pin::Pin<
                    Box<
                        dyn std::future::Future<
                                Output = Result<super::super::SessionCloseReport, AcpRuntimeError>,
                            > + Send,
                    >,
                >
        });
        let mut admission = registry.begin_attachment().unwrap();
        let actor_abort = actor_task.abort_handle();
        let (commands, _received) = mpsc::channel(1);
        let (registered, registered_rx) = std_mpsc::channel();
        let (continue_publication, continue_publication_rx) = std_mpsc::channel();
        let publisher_server = Arc::clone(&server);
        let published_session_id = session_id.clone();
        let publisher = tokio::task::spawn_blocking(move || {
            publisher_server.publish_session::<()>(
                &mut admission,
                PendingSessionPublication {
                    token,
                    interrupt: Arc::new(|| {}),
                    close,
                    actor: actor_abort,
                    completed: completion,
                    session_id: published_session_id,
                    session: SessionHandle {
                        prompt_keys: Arc::default(),
                        cwd: publisher_server.runtime.root().to_path_buf(),
                        mcp: publisher_server.runtime.mcp_for_test().clone(),
                        activity: SessionActivity::new(|_| Ok(())),
                        subagents: None,
                        token,
                        commands,
                        persistence: mpsc::channel(1).0,
                        pending_config: Arc::default(),
                        integration,
                        busy: Arc::new(AtomicBool::new(false)),
                        background_jobs: BackgroundJobs::default(),
                        background_stop: None,
                        tasks: AsyncTaskManager::new().handle(),
                    },
                },
                || {
                    registered.send(()).unwrap();
                    continue_publication_rx.recv().unwrap();
                    Ok(())
                },
            )
        });
        tokio::task::spawn_blocking(move || registered_rx.recv().unwrap())
            .await
            .unwrap();

        let reset_registry = registry.clone();
        let mut reset = tokio::spawn(async move { reset_registry.reset_authentication().await });
        dropping.notified().await;
        assert!(
            timeout(Duration::from_millis(20), &mut reset)
                .await
                .is_err()
        );
        continue_publication.send(()).unwrap();

        publisher.await.unwrap().unwrap();
        assert!(reset.await.unwrap());
        actor_task.await.unwrap();
        assert!(!server.sessions.lock().unwrap().contains_key(&session_id));
    }

    #[tokio::test]
    async fn auth_logout_clears_persistent_provider_credentials() {
        let root = tempfile::tempdir().unwrap();
        let credentials = tempfile::tempdir().unwrap();
        let storage =
            crate::credentials::CredentialStorage::Filesystem(credentials.path().to_path_buf());
        crate::provider::store_openrouter_test_credentials(&storage);
        let mut runtime = Runtime::new_with_provider_and_credentials(
            root.path(),
            "openrouter:test",
            crate::ProviderKind::OpenRouter,
            storage.clone(),
        )
        .unwrap();
        Arc::get_mut(&mut runtime)
            .unwrap()
            .set_ambient_openrouter_api_key_for_test(false);
        let server = Arc::new(Server::new(runtime, SessionRegistry::new()));

        server.logout().await.unwrap();

        assert!(
            storage
                .entry("openrouter", "default")
                .load()
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn unmanaged_openrouter_credentials_disable_v2_authentication() {
        for (explicit_key, ambient_key) in [(true, false), (false, true)] {
            for (model, provider) in [
                ("openrouter:test", crate::ProviderKind::OpenRouter),
                ("gpt-5.4", crate::ProviderKind::OpenAiSubscription),
                ("test-model", crate::ProviderKind::Speakeasy),
            ] {
                let root = tempfile::tempdir().unwrap();
                let credentials = tempfile::tempdir().unwrap();
                let mut runtime = Runtime::new_with_provider_credentials_effort_and_openrouter_key(
                    root.path(),
                    model,
                    provider,
                    crate::credentials::CredentialStorage::Filesystem(
                        credentials.path().to_path_buf(),
                    ),
                    None,
                    explicit_key
                        .then(|| crate::provider::OpenRouterApiKey::new("unrelated explicit key")),
                )
                .unwrap();
                Arc::get_mut(&mut runtime)
                    .unwrap()
                    .set_ambient_openrouter_api_key_for_test(ambient_key);
                let server = Arc::new(Server::new(runtime, SessionRegistry::new()));

                let response = server
                    .initialize(terminal_auth_initialize_request())
                    .unwrap();
                let method_ids = terminal_auth_method_ids(&response.auth_methods);
                assert!(method_ids.is_empty());
                assert!(server.logout().await.is_err());
            }
        }
    }

    #[tokio::test]
    async fn v2_token_exhaustion_rejects_attachment_before_publication() {
        let root = tempfile::tempdir().unwrap();
        let session_id = crate::session::new_id();
        let runtime = Runtime::with_session_provider_and_credentials(
            root.path(),
            "gpt-5.4",
            crate::ProviderKind::OpenAiSubscription,
            crate::runtime::SessionRequest {
                id: session_id.clone(),
                resume: false,
                force: false,
            },
            crate::credentials::CredentialStorage::Memory,
        )
        .unwrap();
        let registry = SessionRegistry::new();
        registry
            .inner
            .next_token
            .store(u64::MAX, std::sync::atomic::Ordering::Relaxed);
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let router = v2_router(runtime.clone(), registry.clone());
        let server = tokio::spawn(async move { router.connect_to(agent_transport).await });
        let workspace = root.path().to_path_buf();
        let client = agent_client_protocol::Client.v2().connect_with(
            client_transport,
            async move |connection| {
                connection
                    .send_request(wire::InitializeRequest::new(
                        wire::ProtocolVersion::V2,
                        wire::Implementation::new("exhaustion-test", "0"),
                    ))
                    .block_task()
                    .await?;
                for _ in 0..2 {
                    let error = connection
                        .send_request(wire::NewSessionRequest::new(workspace.clone()))
                        .block_task()
                        .await
                        .expect_err("exhausted registry must reject attachment");
                    assert!(
                        error
                            .data
                            .unwrap()
                            .to_string()
                            .contains("ACP session registry token space exhausted")
                    );
                    assert_eq!(
                        registry
                            .inner
                            .next_token
                            .load(std::sync::atomic::Ordering::Relaxed),
                        u64::MAX
                    );
                    assert!(!registry.inner.state.is_poisoned());
                    {
                        let state = registry.inner.lock_state();
                        assert!(state.accepting);
                        assert_eq!(state.pending_attachments, 0);
                        assert!(state.sessions.is_empty());
                        assert!(state.v2_sessions.is_empty());
                    }
                    // Failed attachment releases its claim without creating a transcript.
                    let claim = runtime.claim_session().unwrap();
                    assert_eq!(claim.id(), session_id);
                    assert!(claim.is_configured());
                    drop(claim);
                    assert_eq!(
                        crate::session::load(&workspace, &session_id).unwrap_err(),
                        format!("session {session_id:?} does not exist")
                    );
                }
                Ok(())
            },
        );
        let result = timeout(Duration::from_secs(2), client).await;
        server.abort();
        let _ = server.await;
        result.expect("exhaustion client timed out").unwrap();
    }

    #[tokio::test]
    async fn v2_storage_state_is_sent_only_to_clients_that_ask() {
        for opted_in in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let runtime = Runtime::with_session_provider_and_credentials(
                root.path(),
                "gpt-5.4",
                crate::ProviderKind::OpenAiSubscription,
                crate::runtime::SessionRequest {
                    id: crate::session::new_id(),
                    resume: false,
                    force: false,
                },
                crate::credentials::CredentialStorage::Memory,
            )
            .unwrap();
            let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
            let router = v2_router(runtime, SessionRegistry::new());
            let server = tokio::spawn(async move { router.connect_to(agent_transport).await });
            let (states, mut received) = tokio::sync::mpsc::unbounded_channel();
            let client = agent_client_protocol::Client
                .v2()
                .on_receive_notification(
                    async move |state: crate::protocols::acp::StorageStateNotification, _cx| {
                        let _ = states.send(state);
                        Ok(())
                    },
                    agent_client_protocol::on_receive_notification!(),
                )
                .connect_with(client_transport, async move |connection| {
                    let initialize = || {
                        let mut capabilities = wire::ClientCapabilities::new();
                        if opted_in {
                            capabilities = capabilities.meta(Map::from_iter([(
                                crate::events::STORAGE_STATE_CAPABILITY.to_owned(),
                                json!({}),
                            )]));
                        }
                        wire::InitializeRequest::new(
                            wire::ProtocolVersion::V2,
                            wire::Implementation::new("storage-test", "0"),
                        )
                        .capabilities(capabilities)
                    };
                    let response = connection.send_request(initialize()).block_task().await?;
                    assert_eq!(
                        response.capabilities.meta.as_ref().unwrap()
                            [crate::events::STORAGE_STATE_CAPABILITY]["method"],
                        crate::events::STORAGE_STATE_METHOD
                    );
                    if opted_in {
                        let state = received.recv().await.unwrap();
                        let current = *crate::storage_runtime::subscribe().borrow();
                        assert_eq!(
                            (state.pending, state.exhausted),
                            (current.pending, current.exhausted)
                        );
                    } else {
                        connection.send_request(initialize()).block_task().await?;
                        assert!(received.try_recv().is_err());
                    }
                    Ok(())
                });
            let result = timeout(Duration::from_secs(2), client).await;
            server.abort();
            let _ = server.await;
            result.expect("storage state client timed out").unwrap();
        }
    }

    #[tokio::test]
    async fn v2_mcp_rejection_releases_attachment_and_claim() {
        for _ in 0..2 {
            let root = tempfile::tempdir().unwrap();
            let session_id = crate::session::new_id();
            let runtime = Runtime::with_session_provider_and_credentials(
                root.path(),
                "gpt-5.4",
                crate::ProviderKind::OpenAiSubscription,
                crate::runtime::SessionRequest {
                    id: session_id.clone(),
                    resume: false,
                    force: false,
                },
                crate::credentials::CredentialStorage::Memory,
            )
            .unwrap();
            let registry = SessionRegistry::new();
            let expected = "duplicate session MCP server";
            let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
            let router = v2_router(runtime.clone(), registry.clone());
            let server = tokio::spawn(async move { router.connect_to(agent_transport).await });
            let workspace = root.path().to_path_buf();
            let client = agent_client_protocol::Client.v2().connect_with(
                client_transport,
                async move |connection| {
                    connection
                        .send_request(wire::InitializeRequest::new(
                            wire::ProtocolVersion::V2,
                            wire::Implementation::new("exhaustion-test", "0"),
                        ))
                        .block_task()
                        .await?;
                    for _ in 0..2 {
                        let error = connection
                            .send_request(
                                wire::NewSessionRequest::new(workspace.clone()).mcp_servers(vec![
                                    wire::McpServer::Http(wire::McpServerHttp::new(
                                        "duplicate",
                                        "https://example.invalid/mcp",
                                    )),
                                    wire::McpServer::Http(wire::McpServerHttp::new(
                                        "duplicate",
                                        "https://example.invalid/mcp",
                                    )),
                                ]),
                            )
                            .block_task()
                            .await
                            .expect_err("invalid MCP overlay must reject attachment");
                        assert!(error.data.unwrap().to_string().contains(expected));
                        assert!(!registry.inner.state.is_poisoned());
                        {
                            let state = registry.inner.lock_state();
                            assert!(state.accepting);
                            assert_eq!(state.pending_attachments, 0);
                            assert!(state.sessions.is_empty());
                            assert!(state.v2_sessions.is_empty());
                        }
                        // Failed attachment releases its claim without creating a transcript.
                        let claim = runtime.claim_session().unwrap();
                        assert_eq!(claim.id(), session_id);
                        assert!(claim.is_configured());
                        drop(claim);
                        assert_eq!(
                            crate::session::load(&workspace, &session_id).unwrap_err(),
                            format!("session {session_id:?} does not exist")
                        );
                    }
                    Ok(())
                },
            );
            let result = timeout(Duration::from_secs(2), client).await;
            server.abort();
            let _ = server.await;
            result.expect("MCP rejection client timed out").unwrap();
        }
    }

    #[test]
    fn fork_submission_keeps_cleanup_until_response_succeeds() {
        for delivery in ["success", "failure", "unwind", "rejected"] {
            let root = tempfile::tempdir().unwrap();
            let id = crate::session::new_id();
            let opened = crate::session::open_uncommitted(
                root.path(),
                &id,
                false,
                vec![Item::text(ItemKind::System, "system")],
            )
            .unwrap();
            // A creation already owned by a prepared publication is rejected by
            // normal APIs, just as poison/write fencing is rejected in session tests.
            let held = if delivery == "rejected" {
                Some(opened.observer.prepare_creation().unwrap())
            } else {
                None
            };
            let (activation, mut activated) = oneshot::channel();
            let prepared = PreparedFork {
                hook_notices: Default::default(),
                response: wire::ForkSessionResponse::new(id.clone()),
                replay_updates: Vec::new(),
                activation,
                creation: opened.observer.clone(),
                pending_cursors: None,
            };
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                prepared.submit(
                    |_| Ok(()),
                    |response| {
                        if delivery == "rejected" {
                            assert!(response.is_err(), "invalid creation cannot report success");
                            return Ok(());
                        }
                        assert!(response.is_ok());
                        // Response callbacks cannot invalidate the prepared writer.
                        assert!(
                            opened
                                .observer
                                .replace(&[Item::text(ItemKind::User, "reentry")])
                                .is_err()
                        );
                        assert!(crate::session::load(root.path(), &id).is_ok());
                        match delivery {
                            "failure" => Err("response closed"),
                            "unwind" => panic!("response interrupted"),
                            _ => Ok(()),
                        }
                    },
                )
            }));
            match delivery {
                "success" => {
                    assert!(result.unwrap().unwrap().is_some());
                    assert!(activated.try_recv().is_ok());
                }
                "failure" => assert_eq!(result.unwrap().unwrap_err(), "response closed"),
                "unwind" => assert!(result.is_err()),
                "rejected" => assert!(result.unwrap().unwrap().is_none()),
                _ => unreachable!(),
            }
            if delivery != "success" {
                assert!(matches!(
                    activated.try_recv(),
                    Err(oneshot::error::TryRecvError::Closed)
                ));
            }
            drop(held);
            drop(opened);
            assert_eq!(
                crate::session::load(root.path(), &id).is_ok(),
                delivery == "success"
            );
        }
    }

    #[tokio::test]
    async fn v2_fork_requires_settled_background_and_preserves_parent_context() {
        let root = tempfile::tempdir().unwrap();
        let workspace = std::fs::canonicalize(root.path()).unwrap();
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_and_credentials(
            &workspace,
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
        )
        .unwrap();
        let state = Arc::new(Server::new(runtime, SessionRegistry::new()));
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let client = tokio::spawn(async move {
            agent_client_protocol::Client
                .v2()
                .connect_to(client_transport)
                .await
        });
        let agent = agent_client_protocol::Agent.v2().connect_with(
            agent_transport,
            async move |connection| {
                let (response, activation) = state
                    .new_session(wire::NewSessionRequest::new(workspace), connection.clone())
                    .await
                    .unwrap();
                activation.send(()).unwrap();
                let (commands, jobs) = {
                    let sessions = state.sessions.lock().unwrap();
                    let source = sessions.get(&response.session_id).unwrap();
                    (source.commands.clone(), source.background_jobs.clone())
                };
                jobs.register_foreground_for_test("snapshot-background");
                jobs.detach("snapshot-background").unwrap();
                let parent = Some((response.session_id.to_string(), "parent".into()));
                for stage in 0..3 {
                    let (reply, snapshot) = oneshot::channel();
                    commands
                        .send(Command::Fork {
                            cursor_id: None,
                            parent_context: parent.clone(),
                            reply,
                        })
                        .await
                        .unwrap();
                    let snapshot = snapshot.await.unwrap();
                    if stage == 2 {
                        assert_eq!(snapshot.unwrap().parent_context, parent);
                    } else {
                        assert!(snapshot.is_err());
                    }
                    if stage == 0 {
                        jobs.finish_for_test("snapshot-background");
                    } else if stage == 1 {
                        jobs.acknowledge_terminal(&agentkit_core::ToolCallId::new(
                            "snapshot-background",
                        ));
                    }
                }
                // Dropping a prepared fork must discard its provisional transcript.
                let prepared = state
                    .fork_session(
                        wire::ForkSessionRequest::new(
                            response.session_id.clone(),
                            root.path().to_path_buf(),
                        ),
                        connection,
                    )
                    .await
                    .unwrap();
                let child = prepared.response.session_id.to_string();
                drop(prepared);
                state
                    .close(wire::CloseSessionRequest::new(response.session_id))
                    .await
                    .unwrap();
                state.registry.shutdown().await;
                assert!(crate::session::load(root.path(), &child).is_err());
                Ok(())
            },
        );
        let result = timeout(Duration::from_secs(10), agent).await;
        client.abort();
        let _ = client.await;
        result
            .expect("snapshot client timed out")
            .expect("snapshot client failed");
    }

    #[tokio::test]
    async fn v2_resume_reports_recorded_context_usage() {
        let root = tempfile::tempdir().unwrap();
        let workspace = std::fs::canonicalize(root.path()).unwrap();
        let source = crate::session::new_id();
        let mut usage = agentkit_core::Usage::new(agentkit_core::TokenUsage::new(90, 10));
        usage.metadata = MetadataMap::from([("context_window".into(), json!(1000))]);
        drop(
            crate::session::open(
                &workspace,
                &source,
                false,
                false,
                vec![
                    Item::text(ItemKind::System, "system"),
                    Item::text(ItemKind::Assistant, "remembered").with_usage(usage),
                ],
            )
            .unwrap(),
        );
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_and_credentials(
            &workspace,
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
        )
        .unwrap();
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let router = v2_router(runtime, SessionRegistry::new());
        let server = tokio::spawn(async move { router.connect_to(agent_transport).await });
        let (updates_tx, mut updates_rx) = mpsc::unbounded_channel();
        agent_client_protocol::Client
            .v2()
            .on_receive_notification(
                async move |notification: wire::UpdateSessionNotification, _cx| {
                    let _ = updates_tx.send(notification.update);
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client_transport, async move |cx| {
                cx.send_request(wire::InitializeRequest::new(
                    wire::ProtocolVersion::V2,
                    wire::Implementation::new("usage-test", "0"),
                ))
                .block_task()
                .await?;
                cx.send_request(wire::ResumeSessionRequest::new(source.clone(), workspace))
                    .block_task()
                    .await?;
                loop {
                    let update = timeout(Duration::from_secs(10), updates_rx.recv())
                        .await
                        .expect("usage update timed out")
                        .unwrap();
                    if let wire::SessionUpdate::UsageUpdate(usage) = update {
                        assert_eq!((usage.used, usage.size), (100, 1000));
                        break;
                    }
                }
                cx.send_request(wire::CloseSessionRequest::new(wire::SessionId::new(source)))
                    .block_task()
                    .await?;
                Ok(())
            })
            .await
            .unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn v2_fork_preserves_history_and_advertises_capability() {
        let root = tempfile::tempdir().unwrap();
        let workspace = std::fs::canonicalize(root.path()).unwrap();
        let source = crate::session::new_id();
        drop(
            crate::session::open(
                &workspace,
                &source,
                false,
                false,
                vec![
                    Item::text(ItemKind::System, "system"),
                    Item::text(ItemKind::User, "fork this history"),
                ],
            )
            .unwrap(),
        );
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_and_credentials(
            &workspace,
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
        )
        .unwrap();
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let router = v2_router(runtime, SessionRegistry::new());
        let server = tokio::spawn(async move { router.connect_to(agent_transport).await });
        let client = agent_client_protocol::Client
            .v2()
            .on_receive_notification(
                async move |_notification: wire::UpdateSessionNotification, _cx| Ok(()),
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client_transport, async move |cx| {
                let initialized = cx
                    .send_request(wire::InitializeRequest::new(
                        wire::ProtocolVersion::V2,
                        wire::Implementation::new("fork-test", "0"),
                    ))
                    .block_task()
                    .await?;
                assert!(initialized.capabilities.session.unwrap().fork.is_some());
                let invalid = cx
                    .send_request(
                        wire::ForkSessionRequest::new(source.clone(), workspace.clone())
                            .cursor_id(wire::CursorId::new("unknown")),
                    )
                    .block_task()
                    .await
                    .unwrap_err();
                assert_eq!(invalid.code, wire::Error::invalid_params().code);
                assert_eq!(crate::session::catalog(&workspace).unwrap().len(), 1);
                let missing = cx
                    .send_request(wire::ForkSessionRequest::new("missing", workspace.clone()))
                    .block_task()
                    .await
                    .unwrap_err();
                assert_eq!(
                    i32::from(missing.code),
                    i32::from(sdk_error(AcpRuntimeError::SessionNotFound("missing".into())).code)
                );
                cx.send_request(wire::ResumeSessionRequest::new(
                    source.clone(),
                    workspace.clone(),
                ))
                .block_task()
                .await?;
                // Failed child setup leaves the source attached and creates no durable child.
                cx.send_request(wire::ForkSessionRequest::new(
                    source.clone(),
                    workspace.join("missing"),
                ))
                .block_task()
                .await
                .expect_err("invalid child workspace");
                assert_eq!(crate::session::catalog(&workspace).unwrap().len(), 1);
                let child = cx
                    .send_request(
                        wire::ForkSessionRequest::new(source.clone(), workspace.clone()).meta(
                            Map::from_iter([
                                (
                                    super::super::FORK_PARENT_ID_META.into(),
                                    Value::String(source.clone()),
                                ),
                                (
                                    super::super::FORK_PARENT_NAME_META.into(),
                                    Value::String("parent".into()),
                                ),
                            ]),
                        ),
                    )
                    .block_task()
                    .await?;
                assert_ne!(child.session_id.to_string(), source);
                assert!(!child.config_options.is_empty());
                for id in [
                    wire::SessionId::new(source.clone()),
                    child.session_id.clone(),
                ] {
                    cx.send_request(wire::CloseSessionRequest::new(id))
                        .block_task()
                        .await?;
                }
                let original = crate::session::load(&workspace, &source).unwrap();
                let forked =
                    crate::session::load(&workspace, &child.session_id.to_string()).unwrap();
                assert!(
                    serde_json::to_string(&forked)
                        .unwrap()
                        .contains("fork this history")
                );
                assert_eq!(
                    serde_json::to_value(original).unwrap(),
                    serde_json::to_value(forked).unwrap()
                );
                // Closing the route leaves a durable source that can still be forked.
                let detached = cx
                    .send_request(wire::ForkSessionRequest::new(
                        source.clone(),
                        workspace.clone(),
                    ))
                    .block_task()
                    .await?;
                let detached_id = detached.session_id.to_string();
                assert_ne!(detached_id, source);
                assert_ne!(detached_id, child.session_id.to_string());
                cx.send_request(wire::CloseSessionRequest::new(detached.session_id))
                    .block_task()
                    .await?;
                assert_eq!(
                    crate::session::load(&workspace, &detached_id).unwrap(),
                    crate::session::load(&workspace, &source).unwrap()
                );
                // Opt-in `kit/fork/replay` replays canonical history before returning
                // the response while keeping the original fork attachment active.
                assert!(
                    initialized
                        .capabilities
                        .meta
                        .as_ref()
                        .is_some_and(|meta| meta.contains_key("kit/fork/replay"))
                );
                let mut replay_meta = Map::new();
                replay_meta.insert("kit/fork/replay".into(), Value::Bool(true));
                let replayed = cx
                    .send_request(
                        wire::ForkSessionRequest::new(source.clone(), workspace.clone())
                            .meta(replay_meta),
                    )
                    .block_task()
                    .await?;
                cx.send_request(wire::CloseSessionRequest::new(replayed.session_id))
                    .block_task()
                    .await?;
                Ok(())
            });
        let result = timeout(Duration::from_secs(10), client).await;
        server.abort();
        let _ = server.await;
        result
            .expect("fork client timed out")
            .expect("fork client failed");
    }

    #[tokio::test]
    async fn v2_session_fork_supports_cursors_for_live_and_saved_sessions_and_revokes_on_compaction()
     {
        let root = tempfile::tempdir().unwrap();
        let workspace = std::fs::canonicalize(root.path()).unwrap();
        let source_id = crate::session::new_id();

        let make_user = |text: &str, id: &str| {
            let mut item = Item::text(ItemKind::User, text);
            item.metadata.insert(identity::KEY.into(), json!(id));
            item
        };
        let make_agent = |text: &str, id: &str| {
            let mut item = Item::text(ItemKind::Assistant, text);
            if let Part::Text(part) = &mut item.parts[0] {
                part.metadata.insert(identity::KEY.into(), json!(id));
            }
            item
        };
        let mut tool_turn = make_agent("checking files", "agent-with-tools");
        tool_turn
            .parts
            .push(Part::ToolCall(agentkit_core::ToolCallPart::new(
                "call-1",
                "compose",
                json!({}),
            )));
        tool_turn
            .parts
            .push(Part::ToolCall(agentkit_core::ToolCallPart::new(
                "call-2",
                "compose",
                json!({}),
            )));
        let tool_r1 = Item::new(
            ItemKind::Tool,
            vec![Part::ToolResult(agentkit_core::ToolResultPart::success(
                "call-1",
                ToolOutput::text("first result"),
            ))],
        );
        let tool_r2 = Item::new(
            ItemKind::Tool,
            vec![Part::ToolResult(agentkit_core::ToolResultPart::success(
                "call-2",
                ToolOutput::text("second result"),
            ))],
        );

        let full_transcript = vec![
            Item::text(ItemKind::System, "system prompt"),
            make_user("turn one", "user-1"),
            tool_turn,
            tool_r1,
            tool_r2,
            make_agent("answer one", "agent-1"),
            make_user("turn two", "user-2"),
            make_agent("answer two", "agent-2"),
        ];

        // Verify SessionCursorTracker announces new boundaries once with anchors,
        // emits nothing when unchanged, revokes compacted cursors without anchors,
        // and never resurrects a revoked cursor if an entity ID reappears later.
        let source_session = wire::SessionId::new(source_id.clone());
        let mut live_tracker = SessionCursorTracker::default();
        let mut live_emitted = Vec::new();
        live_tracker.sync(&source_session, &full_transcript, |update| {
            live_emitted.push(update);
        });
        assert_eq!(live_emitted.len(), 5);
        let mut issued_ids = Vec::new();
        for update in &live_emitted {
            let wire::SessionUpdate::CursorUpdate(cursor) = &update.update else {
                panic!("expected CursorUpdate");
            };
            assert!(
                cursor.anchor.is_some(),
                "initial cursor announcement must include anchor"
            );
            assert!(
                cursor
                    .capabilities
                    .value()
                    .is_some_and(|c| c.fork.is_some())
            );
            issued_ids.push(cursor.cursor_id.clone());
        }
        let mut redundant = Vec::new();
        live_tracker.sync(&source_session, &full_transcript, |update| {
            redundant.push(update);
        });
        assert!(
            redundant.is_empty(),
            "unchanged transcript must emit no duplicate cursors"
        );

        let mut updates = Vec::new();
        let compacted_transcript = vec![
            Item::text(ItemKind::System, "system prompt"),
            make_user("turn two", "user-2"),
            make_agent("answer two", "agent-2"),
        ];
        live_tracker.sync(&source_session, &compacted_transcript, |update| {
            updates.push(update);
        });
        let revoked_ids: Vec<wire::CursorId> = updates
            .iter()
            .filter_map(|n| match &n.update {
                wire::SessionUpdate::CursorUpdate(cursor)
                    if cursor
                        .capabilities
                        .value()
                        .is_some_and(|caps| caps.fork.is_none()) =>
                {
                    assert!(
                        cursor.anchor.is_none(),
                        "revocation updates must omit anchor"
                    );
                    Some(cursor.cursor_id.clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            revoked_ids,
            vec![
                issued_ids[0].clone(),
                issued_ids[1].clone(),
                issued_ids[2].clone(),
            ]
        );
        // Compacted-away cursors are rejected by resolve_fork_prefix.
        assert!(
            live_tracker
                .resolve_fork_prefix(&compacted_transcript, &issued_ids[0])
                .is_err()
        );
        // Unannounced / fabricated cursor IDs are rejected.
        assert!(
            live_tracker
                .resolve_fork_prefix(
                    &compacted_transcript,
                    &wire::CursorId::new("cur-never-issued"),
                )
                .is_err()
        );
        // Retained tail cursors remain valid.
        assert_eq!(
            live_tracker
                .resolve_fork_prefix(&compacted_transcript, &issued_ids[3])
                .unwrap(),
            1
        );
        // Even if a later turn reuses call-2 after compaction, the revoked cursor
        // ID stays permanently revoked and cannot be resurrected.
        let mut reused_tool = Item::new(
            ItemKind::Assistant,
            vec![Part::ToolCall(agentkit_core::ToolCallPart::new(
                "call-2",
                "compose",
                json!({}),
            ))],
        );
        reused_tool
            .metadata
            .insert(identity::KEY.into(), Value::String("agent-reused".into()));
        let reused_transcript = vec![
            Item::text(ItemKind::System, "system prompt"),
            make_user("turn two", "user-2"),
            make_agent("answer two", "agent-2"),
            make_user("turn three", "user-3"),
            reused_tool,
            Item::new(
                ItemKind::Tool,
                vec![Part::ToolResult(agentkit_core::ToolResultPart::success(
                    "call-2",
                    ToolOutput::text("reused result"),
                ))],
            ),
        ];
        let mut reused_updates = Vec::new();
        live_tracker.sync(&source_session, &reused_transcript, |update| {
            reused_updates.push(update);
        });
        assert!(
            live_tracker
                .resolve_fork_prefix(&reused_transcript, &issued_ids[1])
                .is_err(),
            "revoked cursor must never resurrect on reused tool ID"
        );
        assert!(
            reused_updates.iter().any(|u| match &u.update {
                wire::SessionUpdate::CursorUpdate(cursor) => {
                    cursor.cursor_id != issued_ids[1]
                        && cursor.anchor.is_some()
                        && cursor
                            .capabilities
                            .value()
                            .is_some_and(|c| c.fork.is_some())
                }
                _ => false,
            }),
            "new occurrence must receive a distinct freshly anchored cursor ID"
        );

        // Attachment-scoped visibility: a partial replay (replay_from=user-2)
        // must only announce replayed anchors, and compacting unseen pre-cursor
        // history must not emit anchorless revocations for cursors it never saw.
        let partial_replay = partial_transcript_replay(
            &source_session,
            &full_transcript,
            Some(&ReplayCursor {
                session_id: source_id.clone(),
                message_id: "user-2".into(),
                _meta: None,
            }),
        )
        .unwrap();
        let (mut partial_tracker, partial_cursor_updates) = SessionCursorTracker::open(
            None,
            &source_session,
            None,
            &full_transcript,
            &partial_replay,
        );
        assert_eq!(partial_cursor_updates.len(), 2);
        let mut partial_sync_updates = Vec::new();
        partial_tracker.sync(&source_session, &compacted_transcript, |update| {
            partial_sync_updates.push(update);
        });
        assert!(
            partial_sync_updates.is_empty(),
            "partial replay attachment must not emit revocations for unseen cursors: {partial_sync_updates:?}"
        );

        // Fork-without-replay attachment (empty replay) must not announce inherited
        // unseen anchors when a later live turn settles.
        let (mut no_replay_tracker, no_replay_initial) =
            SessionCursorTracker::open(None, &source_session, None, &full_transcript, &[]);
        assert!(no_replay_initial.is_empty());
        let mut extended_transcript = full_transcript.clone();
        extended_transcript.push(make_user("turn three", "user-3"));
        extended_transcript.push(make_agent("answer three", "agent-3"));
        let mut no_replay_live = Vec::new();
        no_replay_tracker.sync(&source_session, &extended_transcript, |update| {
            no_replay_live.push(update);
        });
        assert_eq!(
            no_replay_live.len(),
            2,
            "only newly committed turns may be announced on a no-replay attachment"
        );

        // Shortening/truncating a retained tool result during compaction must
        // preserve the previously issued tool cursor and must not announce a
        // replacement cursor on an attachment that never received the tool call.
        let mut retained_tail_shortened = full_transcript.clone();
        retained_tail_shortened[4] = Item::new(
            ItemKind::Tool,
            vec![Part::ToolResult(agentkit_core::ToolResultPart::success(
                "call-2",
                ToolOutput::text("second result [truncated]"),
            ))],
        );
        let (mut full_tracker, full_initial_updates) = SessionCursorTracker::open(
            None,
            &source_session,
            None,
            &full_transcript,
            &transcript_replay(&source_session, &full_transcript),
        );
        let original_tool_cursor = full_initial_updates
            .iter()
            .find_map(|n| match &n.update {
                wire::SessionUpdate::CursorUpdate(cursor)
                    if matches!(
                        &cursor.anchor,
                        Some(wire::CursorAnchor::ToolCall(a))
                            if a.tool_call_id.to_string() == "call-2"
                    ) =>
                {
                    Some(cursor.cursor_id.clone())
                }
                _ => None,
            })
            .expect("expected initial tool cursor for call-2");
        let mut shortened_updates = Vec::new();
        full_tracker.sync(&source_session, &retained_tail_shortened, |update| {
            shortened_updates.push(update);
        });
        assert!(
            shortened_updates.is_empty(),
            "shortening a retained tool output must not revoke or replace its cursor: {shortened_updates:?}"
        );
        assert_eq!(
            full_tracker
                .resolve_fork_prefix(&retained_tail_shortened, &original_tool_cursor)
                .unwrap(),
            5
        );
        let mut partial_shortened_updates = Vec::new();
        let (mut partial_tracker_2, _) = SessionCursorTracker::open(
            None,
            &source_session,
            None,
            &full_transcript,
            &partial_replay,
        );
        partial_tracker_2.sync(&source_session, &retained_tail_shortened, |update| {
            partial_shortened_updates.push(update);
        });
        assert!(
            partial_shortened_updates.is_empty(),
            "partial replay attachment must not announce an unseen tool anchor after output projection: {partial_shortened_updates:?}"
        );

        // Prompt with attached Context resources stamped via identity::stamp_user
        // cuts cleanly BEFORE the attached Context item so the fork drops it too.
        let mut prompt_with_resource = vec![
            Item::text(ItemKind::Context, "attached file contents"),
            Item::text(ItemKind::User, "please review this file"),
        ];
        let prompt_user_id = identity::stamp_user(&mut prompt_with_resource).to_string();
        let mut resource_transcript = vec![
            Item::text(ItemKind::System, "system prompt"),
            make_user("turn one", "user-1"),
            make_agent("answer one", "agent-1"),
        ];
        resource_transcript.extend(prompt_with_resource);
        let resource_boundaries = current_fork_boundaries(&resource_transcript);
        let before_res = resource_boundaries
            .iter()
            .find(|b| {
                b.kind
                    == crate::transcript::ForkBoundaryKind::BeforeUserMessage(
                        prompt_user_id.clone(),
                    )
            })
            .expect("expected BeforeUserMessage boundary for prompt with resource");
        assert_eq!(
            before_res.prefix_len, 3,
            "BeforeUserMessage must cut before the prompt's leading Context item"
        );

        // Verify append-only replace-generation digest caching matches fresh digests
        // and invalidates immediately when a transcript replacement occurs.
        {
            let replace_gen = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let base = vec![
                Item::text(ItemKind::System, "system prompt"),
                make_user("turn one", "cache-u1"),
                make_agent("answer one", "cache-a1"),
            ];
            let replayed = partial_transcript_replay(&source_session, &base, None).unwrap();
            let (mut cached_tracker, _) =
                SessionCursorTracker::open(None, &source_session, None, &base, &replayed);
            cached_tracker.track_replace_generation(Arc::clone(&replace_gen));

            let mut extended = base.clone();
            extended.push(make_user("turn two", "cache-u2"));
            extended.push(make_agent("answer two", "cache-a2"));
            let mut appended_updates = Vec::new();
            cached_tracker.sync(&source_session, &extended, |update| {
                appended_updates.push(update);
            });
            assert_eq!(appended_updates.len(), 2);
            let a1_cursor = cached_tracker
                .store
                .entries
                .iter()
                .find(|entry| entry.entity_id == "cache-a1")
                .map(|entry| wire::CursorId::new(entry.cursor_id.clone()))
                .unwrap();
            assert_eq!(
                cached_tracker
                    .resolve_fork_prefix(&extended, &a1_cursor)
                    .unwrap(),
                3
            );

            // Simulate a mutator rewriting a retained item and bumping replace_generation.
            let mut rewritten = extended;
            rewritten[2] = make_agent("answer one rewritten", "cache-a1");
            replace_gen.fetch_add(1, Ordering::AcqRel);
            let mut rewrite_updates = Vec::new();
            cached_tracker.sync(&source_session, &rewritten, |update| {
                rewrite_updates.push(update);
            });
            assert!(
                cached_tracker
                    .resolve_fork_prefix(&rewritten, &a1_cursor)
                    .is_err(),
                "mutated occurrence must revoke previous cursor after replace_generation bump"
            );
            assert!(
                rewrite_updates.len() >= 2,
                "expected revocation and fresh cursor issuance after rewrite: {rewrite_updates:?}"
            );
        }

        // End-to-end ACP v2 cursor replay + live & persisted mid-session forks.
        drop(
            crate::session::open(
                &workspace,
                &source_id,
                false,
                false,
                full_transcript.clone(),
            )
            .unwrap(),
        );
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_and_credentials(
            &workspace,
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
        )
        .unwrap();
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let router = v2_router(runtime, SessionRegistry::new());
        let server = tokio::spawn(async move { router.connect_to(agent_transport).await });
        let (updates_tx, mut updates_rx) = tokio::sync::mpsc::unbounded_channel();
        let client = agent_client_protocol::Client
            .v2()
            .on_receive_notification(
                async move |notification: wire::UpdateSessionNotification, _cx| {
                    updates_tx.send(notification).unwrap();
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client_transport, async move |cx| {
                cx.send_request(wire::InitializeRequest::new(
                    wire::ProtocolVersion::V2,
                    wire::Implementation::new("cursor-fork-test", "0"),
                ))
                .block_task()
                .await?;

                // Before any cursor has been issued for the saved session, arbitrary
                // cursor IDs must be rejected with -32602.
                let unissued = cx
                    .send_request(
                        wire::ForkSessionRequest::new(source_id.clone(), workspace.clone())
                            .cursor_id(wire::CursorId::new("cur-unissued")),
                    )
                    .block_task()
                    .await
                    .unwrap_err();
                assert_eq!(unissued.code, wire::Error::invalid_params().code);

                // Resume with replay_from=start emits CursorUpdates with capabilities.fork
                // for every safe boundary.
                cx.send_request(
                    wire::ResumeSessionRequest::new(source_id.clone(), workspace.clone())
                        .replay_from(wire::ReplayFrom::Start(wire::ReplayFromStart::new())),
                )
                .block_task()
                .await?;
                let mut replayed_cursors = Vec::new();
                while let Ok(note) = updates_rx.try_recv() {
                    if let wire::SessionUpdate::CursorUpdate(cursor) = note.update {
                        assert!(
                            cursor
                                .capabilities
                                .value()
                                .is_some_and(|caps| caps.fork.is_some())
                        );
                        replayed_cursors.push(cursor);
                    }
                }
                assert_eq!(replayed_cursors.len(), 5);
                let source_cursor_ids: std::collections::HashSet<wire::CursorId> = replayed_cursors
                    .iter()
                    .map(|c| c.cursor_id.clone())
                    .collect();
                let before_user_2 = replayed_cursors
                    .iter()
                    .find(|c| {
                        matches!(
                            &c.anchor,
                            Some(wire::CursorAnchor::UserMessage(a))
                                if a.message_id.to_string() == "user-2"
                                    && a.position == wire::CursorAnchorPosition::Before
                        )
                    })
                    .unwrap()
                    .cursor_id
                    .clone();
                let after_tool_batch = replayed_cursors
                    .iter()
                    .find(|c| {
                        matches!(
                            &c.anchor,
                            Some(wire::CursorAnchor::ToolCall(a))
                                if a.tool_call_id.to_string() == "call-2"
                                    && a.position == wire::CursorAnchorPosition::After
                        )
                    })
                    .unwrap()
                    .cursor_id
                    .clone();

                // Fabricated / non-issued cursor IDs are rejected with -32602.
                for bad_cursor in [
                    format!("kit-cursor-v1:{source_id}:at:call-1"),
                    format!("kit-cursor-v1:{source_id}:aa:agent-with-tools"),
                    "cur-unknown-session".into(),
                ] {
                    let err = cx
                        .send_request(
                            wire::ForkSessionRequest::new(source_id.clone(), workspace.clone())
                                .cursor_id(wire::CursorId::new(bad_cursor)),
                        )
                        .block_task()
                        .await
                        .unwrap_err();
                    assert_eq!(err.code, wire::Error::invalid_params().code);
                }
                assert_eq!(crate::session::catalog(&workspace).unwrap().len(), 1);

                // Live mid-session fork before user-2 with kit/fork/replay replays only the prefix
                // and mints fresh opaque cursors distinct from source_id's cursors.
                let mut replay_meta = Map::new();
                replay_meta.insert("kit/fork/replay".into(), Value::Bool(true));
                let live_fork = cx
                    .send_request(
                        wire::ForkSessionRequest::new(source_id.clone(), workspace.clone())
                            .cursor_id(before_user_2.clone())
                            .meta(replay_meta),
                    )
                    .block_task()
                    .await?;
                let live_fork_id = live_fork.session_id.to_string();
                let mut fork_replay_cursors = Vec::new();
                let mut saw_user_2 = false;
                while let Ok(note) = updates_rx.try_recv() {
                    if note.session_id != live_fork.session_id {
                        continue;
                    }
                    match note.update {
                        wire::SessionUpdate::UserMessage(msg)
                            if msg.message_id.to_string() == "user-2" =>
                        {
                            saw_user_2 = true;
                        }
                        wire::SessionUpdate::CursorUpdate(cursor) => {
                            assert!(
                                !source_cursor_ids.contains(&cursor.cursor_id),
                                "forked session must mint fresh cursor IDs"
                            );
                            fork_replay_cursors.push(cursor);
                        }
                        _ => {}
                    }
                }
                assert!(!saw_user_2, "prefix before user-2 must exclude user-2");
                assert_eq!(fork_replay_cursors.len(), 3);

                // A cursor belonging to source_id is rejected when passed against live_fork_id.
                let cross_session = cx
                    .send_request(
                        wire::ForkSessionRequest::new(live_fork_id.clone(), workspace.clone())
                            .cursor_id(after_tool_batch.clone()),
                    )
                    .block_task()
                    .await
                    .unwrap_err();
                assert_eq!(cross_session.code, wire::Error::invalid_params().code);

                // Close both live sessions, then fork the persisted source at after_tool_batch.
                for id in [
                    wire::SessionId::new(source_id.clone()),
                    live_fork.session_id,
                ] {
                    cx.send_request(wire::CloseSessionRequest::new(id))
                        .block_task()
                        .await?;
                }
                let live_fork_saved = crate::session::load(&workspace, &live_fork_id).unwrap();
                assert_eq!(live_fork_saved.len(), 6);

                let saved_fork = cx
                    .send_request(
                        wire::ForkSessionRequest::new(source_id.clone(), workspace.clone())
                            .cursor_id(after_tool_batch.clone()),
                    )
                    .block_task()
                    .await?;
                let saved_fork_id = saved_fork.session_id.to_string();
                cx.send_request(wire::CloseSessionRequest::new(saved_fork.session_id))
                    .block_task()
                    .await?;
                let saved_fork_items = crate::session::load(&workspace, &saved_fork_id).unwrap();
                assert_eq!(saved_fork_items.len(), 5);
                assert!(!crate::transcript::has_unanswered_tool_calls(
                    &saved_fork_items
                ));

                // Deleting and recreating source_id with a new incarnation invalidates
                // all previously issued cursors for the old incarnation.
                crate::session::delete(&workspace, &source_id).unwrap();
                drop(
                    crate::session::open(
                        &workspace,
                        &source_id,
                        false,
                        false,
                        full_transcript.clone(),
                    )
                    .unwrap(),
                );
                let stale_incarnation = cx
                    .send_request(
                        wire::ForkSessionRequest::new(source_id.clone(), workspace.clone())
                            .cursor_id(after_tool_batch),
                    )
                    .block_task()
                    .await
                    .unwrap_err();
                assert_eq!(stale_incarnation.code, wire::Error::invalid_params().code);
                Ok(())
            });
        let result = timeout(Duration::from_secs(30), client).await;
        server.abort();
        let _ = server.await;
        result
            .expect("v2 cursor fork client timed out")
            .expect("v2 cursor fork client failed");
    }

    #[tokio::test]
    async fn v2_request_cwd_isolates_durable_sessions_and_preserves_selection() {
        let root = tempfile::tempdir().unwrap();
        let workspace_b = tempfile::tempdir().unwrap();
        let workspace_c = tempfile::tempdir().unwrap();
        let a = std::fs::canonicalize(root.path()).unwrap();
        let b = std::fs::canonicalize(workspace_b.path()).unwrap();
        let c = std::fs::canonicalize(workspace_c.path()).unwrap();
        std::fs::write(a.join("AGENTS.md"), "workspace-a-only-instructions").unwrap();
        std::fs::write(b.join("AGENTS.md"), "workspace-b-only-instructions").unwrap();
        std::fs::write(c.join("AGENTS.md"), "workspace-c-only-instructions").unwrap();
        let selected_id = crate::session::new_id();
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::with_session_provider_and_credentials(
            &a,
            "test-model",
            crate::ProviderKind::OpenRouter,
            crate::runtime::SessionRequest {
                id: selected_id.clone(),
                resume: false,
                force: false,
            },
            credentials,
        )
        .unwrap();
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let router = v2_router(runtime.clone(), SessionRegistry::new());
        let server = tokio::spawn(async move { router.connect_to(agent_transport).await });
        let client = agent_client_protocol::Client.v2().connect_with(
            client_transport,
            async move |connection| {
                connection
                    .send_request(terminal_auth_initialize_request())
                    .block_task()
                    .await?;
                for invalid in [
                    a.join("missing"),
                    PathBuf::from("relative-workspace"),
                    a.join("AGENTS.md"),
                ] {
                    connection
                        .send_request(wire::NewSessionRequest::new(invalid))
                        .block_task()
                        .await
                        .expect_err("invalid cwd must fail before consuming session selection");
                }
                let first = connection
                    .send_request(wire::NewSessionRequest::new(b.clone()))
                    .block_task()
                    .await?;
                assert_eq!(first.session_id.to_string(), selected_id);
                let (second, third) = tokio::join!(
                    async {
                        connection
                            .send_request(wire::NewSessionRequest::new(b.clone()))
                            .block_task()
                            .await
                    },
                    async {
                        connection
                            .send_request(wire::NewSessionRequest::new(c.clone()))
                            .block_task()
                            .await
                    },
                );
                let second = second?;
                let third = third?;
                assert_ne!(first.session_id, second.session_id);
                assert_ne!(second.session_id, third.session_id);
                assert_ne!(first.session_id, third.session_id);
                assert_eq!(runtime.root(), a);
                for id in [&first.session_id, &second.session_id, &third.session_id] {
                    connection
                        .send_request(wire::CloseSessionRequest::new(id.clone()))
                        .block_task()
                        .await?;
                }
                assert!(crate::session::catalog(&a).unwrap().is_empty());
                let b_catalog = crate::session::catalog(&b).unwrap();
                let c_catalog = crate::session::catalog(&c).unwrap();
                assert_eq!(b_catalog.len(), 2);
                assert_eq!(c_catalog.len(), 1);
                assert!(
                    b_catalog
                        .iter()
                        .any(|entry| entry.id == first.session_id.to_string())
                );
                assert!(
                    b_catalog
                        .iter()
                        .any(|entry| entry.id == second.session_id.to_string())
                );
                assert_eq!(c_catalog[0].id, third.session_id.to_string());
                for (workspace, id, expected, absent) in [
                    (
                        &b,
                        &first.session_id,
                        "workspace-b-only-instructions",
                        "workspace-c-only-instructions",
                    ),
                    (
                        &b,
                        &second.session_id,
                        "workspace-b-only-instructions",
                        "workspace-c-only-instructions",
                    ),
                    (
                        &c,
                        &third.session_id,
                        "workspace-c-only-instructions",
                        "workspace-b-only-instructions",
                    ),
                ] {
                    let items = crate::session::load(workspace, &id.to_string()).unwrap();
                    let transcript = serde_json::to_string(&items).unwrap();
                    assert!(transcript.contains(expected));
                    assert!(!transcript.contains(absent));
                    assert!(!transcript.contains("workspace-a-only-instructions"));
                    assert!(crate::session::load(&a, &id.to_string()).is_err());
                }
                connection
                    .send_request(wire::ResumeSessionRequest::new(
                        first.session_id.clone(),
                        b.clone(),
                    ))
                    .block_task()
                    .await?;

                connection
                    .send_request(wire::CloseSessionRequest::new(first.session_id))
                    .block_task()
                    .await?;
                assert_eq!(runtime.root(), a);
                Ok(())
            },
        );
        let result = timeout(Duration::from_secs(30), client).await;
        server.abort();
        let _ = server.await;
        result
            .expect("workspace lifecycle client timed out")
            .unwrap();
    }

    #[tokio::test]
    async fn v2_client_mcp_servers_are_honored_by_new_and_resume() {
        let root = tempfile::tempdir().unwrap();
        let extra = tempfile::tempdir().unwrap();
        let extra_path = std::fs::canonicalize(extra.path()).unwrap();
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_and_credentials(
            root.path(),
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
        )
        .unwrap();
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let router = v2_router(runtime, SessionRegistry::new());
        let server = tokio::spawn(async move { router.connect_to(agent_transport).await });
        let client = agent_client_protocol::Client.v2().connect_with(
            client_transport,
            async move |connection| {
                connection
                    .send_request(terminal_auth_initialize_request())
                    .block_task()
                    .await?;
                let unsupported = vec![wire::McpServer::Other(wire::OtherMcpServer::new(
                    "sse",
                    Default::default(),
                ))];
                let http = vec![wire::McpServer::Http(
                    wire::McpServerHttp::new("remote", "http://127.0.0.1:9/mcp")
                        .headers(vec![wire::HttpHeader::new("Authorization", "Bearer first")]),
                )];
                // A failed connection remains discoverable; it does not reject attachment.
                let stdio = vec![wire::McpServer::Stdio(
                    wire::McpServerStdio::new("kithub", root.path().join("missing-bridge"))
                        .args(vec!["--bridge".into()])
                        .env(vec![wire::EnvVariable::new("KIT_TEST", "value")]),
                )];
                let error = connection
                    .send_request(
                        wire::NewSessionRequest::new(root.path().to_path_buf())
                            .mcp_servers(unsupported.clone()),
                    )
                    .block_task()
                    .await
                    .expect_err("new must reject unsupported MCP transport");
                assert!(error.data.unwrap().to_string().contains("only stdio"));
                let error = connection
                    .send_request(
                        wire::NewSessionRequest::new(root.path().to_path_buf())
                            .additional_directories(vec![root.path().join("missing-directory")])
                            .mcp_servers(unsupported.clone()),
                    )
                    .block_task()
                    .await
                    .expect_err("additional directories must be rejected before MCP construction");
                assert!(
                    error
                        .data
                        .unwrap()
                        .to_string()
                        .contains("additional directories")
                );
                let source = connection
                    .send_request(
                        wire::NewSessionRequest::new(root.path().to_path_buf())
                            .additional_directories(vec![extra_path.clone()])
                            .mcp_servers(http.clone()),
                    )
                    .block_task()
                    .await?;
                connection
                    .send_request(UpdateMcpRequest {
                        session_id: source.session_id.clone(),
                        mcp_servers: stdio.clone(),
                        meta: None,
                    })
                    .block_task()
                    .await?;
                connection
                    .send_request(UpdateMcpRequest {
                        session_id: source.session_id.clone(),
                        mcp_servers: vec![],
                        meta: Some(serde_json::Map::new()),
                    })
                    .block_task()
                    .await?;
                connection
                    .send_request(UpdateMcpRequest {
                        session_id: source.session_id.clone(),
                        mcp_servers: unsupported.clone(),
                        meta: None,
                    })
                    .block_task()
                    .await
                    .expect_err("invalid upsert must be rejected");
                let listed = connection
                    .send_request(wire::ListSessionsRequest::new())
                    .block_task()
                    .await?;
                let listed = listed
                    .sessions
                    .iter()
                    .find(|entry| entry.session_id == source.session_id)
                    .unwrap();
                assert_eq!(
                    listed.additional_directories,
                    vec![extra_path.clone().into()]
                );
                connection
                    .send_request(wire::CloseSessionRequest::new(source.session_id.clone()))
                    .block_task()
                    .await?;
                connection
                    .send_request(
                        wire::ResumeSessionRequest::new(
                            source.session_id.clone(),
                            root.path().to_path_buf(),
                        )
                        .mcp_servers(unsupported),
                    )
                    .block_task()
                    .await
                    .expect_err("resume must validate client MCP servers");
                connection
                    .send_request(
                        wire::ResumeSessionRequest::new(
                            source.session_id.clone(),
                            root.path().to_path_buf(),
                        )
                        .additional_directories(vec![extra_path.clone()])
                        .mcp_servers(http),
                    )
                    .block_task()
                    .await?;
                connection
                    .send_request(wire::CloseSessionRequest::new(source.session_id))
                    .block_task()
                    .await?;
                Ok(())
            },
        );
        let result = timeout(Duration::from_secs(15), client).await;
        server.abort();
        let _ = server.await;
        result.expect("MCP lifecycle client timed out").unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn v2_close_stops_only_its_own_abandoned_mcp_initializer() {
        use agentkit_tools_core::{AllowAllPermissions, OwnedToolContext, Tool, ToolRequest};

        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let root = tempfile::tempdir().unwrap();
        let cwd = root.path().canonicalize().unwrap();
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_and_credentials(
            root.path(),
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
        )
        .unwrap();
        let state = Arc::new(Server::new(runtime, SessionRegistry::new()));
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let client = tokio::spawn(async move {
            agent_client_protocol::Client
                .v2()
                .connect_to(client_transport)
                .await
        });
        let agent = agent_client_protocol::Agent.v2().connect_with(agent_transport, async move |connection| {
            // The stdio peer blocks during initialization. The side channel
            // confirms both process lifetime and isolation without sleeps.
            let script = r#"
import json, socket, sys
for line in sys.stdin:
    request = json.loads(line)
    if request['method'] == 'initialize':
        signal = socket.create_connection(('127.0.0.1', int(sys.argv[1])))
        while data := signal.recv(1):
            signal.sendall(data)
        break
    if 'id' in request:
        print(json.dumps({'jsonrpc':'2.0', 'id':request['id'], 'error':{'code':-32601,'message':'Legacy fixture'}}), flush=True)
"#;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut sessions = Vec::new();
            for _ in 0..2 {
                let peer = wire::McpServerStdio::new("blocked", PathBuf::from("/usr/bin/env"))
                    .args(vec!["python3".into(), "-u".into(), "-c".into(), script.into(), listener.local_addr().unwrap().port().to_string()]);
                let (response, activation) = state.new_session(
                    wire::NewSessionRequest::new(cwd.clone()).mcp_servers(vec![wire::McpServer::Stdio(peer)]), connection.clone(),
                ).await.unwrap();
                activation.send(()).unwrap();
                let id = response.session_id;
                let mcp = { state.sessions.lock().unwrap().get(&id).unwrap().mcp.clone() };
                let search = crate::tools::mcp::ToolSearch::new(mcp, cwd.clone());
                let context = OwnedToolContext {
                    session_id: SessionId::new(id.to_string()),
                    turn_id: agentkit_core::TurnId::new("turn"),
                    metadata: MetadataMap::new(),
                    permissions: Arc::new(AllowAllPermissions),
                    resources: Arc::new(()),
                    cancellation: None,
                    execution_scope: None,
                    approved_request: None,
                };
                let mut borrowed = context.borrowed();
                let (socket, _) = tokio::select! {
                    ready = listener.accept() => ready.unwrap(),
                    _ = search.invoke(
                        ToolRequest::new("discovery", "tool_search", json!({"query": "mcp"}), id.to_string(), "turn"),
                        &mut borrowed,
                    ) => panic!("discovery settled before peer initialized"),
                };
                // Dropping the losing discovery future simulates a turn timeout.
                sessions.push((id, socket));
            }
            for (id, mut socket) in sessions {
                socket.write_all(b"?").await.unwrap();
                assert_eq!(socket.read_u8().await.unwrap(), b'?');
                state.close(wire::CloseSessionRequest::new(id)).await.unwrap();
                timeout(Duration::from_secs(5), async {
                    assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
                }).await.expect("stdio peer survived session close");
            }
            Ok(())
        });
        let result = timeout(Duration::from_secs(30), agent).await;
        client.abort();
        let _ = client.await;
        result.expect("MCP close client timed out").unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn v2_update_mcp_executes_stdio_in_attached_workspace() {
        use agentkit_tools_core::{AllowAllPermissions, OwnedToolContext, Tool, ToolRequest};

        let root = tempfile::tempdir().unwrap();
        let workspace_b = tempfile::tempdir().unwrap();
        let workspace_c = tempfile::tempdir().unwrap();
        let b = workspace_b.path().canonicalize().unwrap();
        let c = workspace_c.path().canonicalize().unwrap();
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_and_credentials(
            root.path(),
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
        )
        .unwrap();
        let state = Arc::new(Server::new(runtime.clone(), SessionRegistry::new()));
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let client = tokio::spawn(async move {
            agent_client_protocol::Client
                .v2()
                .connect_to(client_transport)
                .await
        });
        let agent = agent_client_protocol::Agent.v2().connect_with(agent_transport, async move |connection| {
            let mut sessions = Vec::new();
            for cwd in [&b, &c] {
                let (response, activation) = state.new_session(
                    wire::NewSessionRequest::new(cwd.clone()), connection.clone(),
                ).await.unwrap();
                activation.send(()).unwrap();
                sessions.push(response.session_id);
            }
            // A real JSON-RPC subprocess records its working directory at startup.
            let script = r#"
import json, os, sys
with open(sys.argv[1], 'w') as marker:
    marker.write(os.getcwd())
for line in sys.stdin:
    request = json.loads(line)
    if 'id' not in request:
        continue
    method = request['method']
    if method == 'server/discover':
        response = {'error': {'code': -32601, 'message': 'Legacy fixture'}}
    elif method == 'initialize':
        response = {'result': {'protocolVersion': '2025-11-25', 'capabilities': {'tools': {}}, 'serverInfo': {'name': 'cwd-fixture', 'version': '1'}}}
    else:
        response = {'result': {'tools': []}}
    print(json.dumps(dict(jsonrpc='2.0', id=request['id'], **response)), flush=True)
"#;
            for (id, cwd) in sessions.iter().zip([&b, &c]) {
                let marker = cwd.join("mcp-cwd.txt");
                state.update_mcp(UpdateMcpRequest {
                    session_id: id.clone(),
                    mcp_servers: vec![wire::McpServer::Stdio(
                        wire::McpServerStdio::new("cwd-fixture", PathBuf::from("/usr/bin/env"))
                            .args(vec!["python3".into(), "-u".into(), "-c".into(), script.into(), marker.to_str().unwrap().into()]),
                    )],
                    meta: None,
                }).await.unwrap();
                // Clone under the session map guard, then run discovery without it.
                let mcp = { state.sessions.lock().unwrap().get(id).unwrap().mcp.clone() };
                let search = crate::tools::mcp::ToolSearch::new(mcp, cwd.clone());
                let context = OwnedToolContext {
                    session_id: SessionId::new(id.to_string()),
                    turn_id: agentkit_core::TurnId::new("turn"),
                    metadata: MetadataMap::new(),
                    permissions: Arc::new(AllowAllPermissions),
                    resources: Arc::new(()),
                    cancellation: None,
                    execution_scope: None,
                    approved_request: None,
                };
                let result = search.invoke(
                    ToolRequest::new("discovery", "tool_search", json!({"query": "mcp"}), id.to_string(), "turn"),
                    &mut context.borrowed(),
                ).await.unwrap();
                assert!(!result.result.is_error);
                assert_eq!(std::fs::read_to_string(marker).unwrap(), cwd.to_str().unwrap());
            }
            assert_eq!(std::fs::read_to_string(b.join("mcp-cwd.txt")).unwrap(), b.to_str().unwrap());
            assert_eq!(runtime.root(), root.path().canonicalize().unwrap());
            for id in sessions {
                state.close(wire::CloseSessionRequest::new(id)).await.unwrap();
            }
            Ok(())
        });
        let result = timeout(Duration::from_secs(30), agent).await;
        client.abort();
        let _ = client.await;
        result.expect("MCP cwd client timed out").unwrap();
    }

    #[test]
    fn update_mcp_requires_explicit_batch_and_preserves_http_headers() {
        for servers in [
            serde_json::json!([]),
            serde_json::json!([{
                "type": "http", "name": "remote", "url": "https://example.invalid/mcp", "headers": []
            }]),
        ] {
            let request: UpdateMcpRequest = serde_json::from_value(serde_json::json!({
                "sessionId": "s", "mcpServers": servers,
                "_meta": {"example.com/trace": "123"}
            }))
            .unwrap();
            assert_eq!(request.meta.unwrap()["example.com/trace"], "123");
        }
        assert!(
            serde_json::from_value::<UpdateMcpRequest>(serde_json::json!({
                "sessionId":"s", "mcpServers":[], "_meta": "invalid"
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<UpdateMcpRequest>(serde_json::json!({"sessionId":"s"}))
                .is_err()
        );
        let request: UpdateMcpRequest = serde_json::from_value(serde_json::json!({
            "sessionId":"s",
            "mcpServers":[{"type":"http","name":"remote","url":"https://example.invalid/mcp","headers":[{"name":"Authorization","value":"Bearer session-secret"}]}]
        })).unwrap();
        let servers = client_mcp_servers(request.mcp_servers).unwrap();
        let agentkit_acp::McpServer::Http(server) = &servers[0] else {
            panic!("HTTP transport lost")
        };
        assert_eq!(server.url, "https://example.invalid/mcp");
        assert_eq!(server.headers[0].name, "Authorization");
        assert_eq!(server.headers[0].value, "Bearer session-secret");
    }

    #[test]
    fn initialize_negotiates_v2_and_advertises_delivery_and_authentication() {
        let root = tempfile::tempdir().unwrap();
        let credentials = tempfile::tempdir().unwrap();
        let mut runtime = Runtime::new_with_provider_and_credentials(
            root.path(),
            "gpt-5.4",
            crate::ProviderKind::OpenAiSubscription,
            crate::credentials::CredentialStorage::Filesystem(credentials.path().to_path_buf()),
        )
        .unwrap();
        Arc::get_mut(&mut runtime)
            .unwrap()
            .set_ambient_openrouter_api_key_for_test(false);
        let server = Server::new(runtime, SessionRegistry::new());
        let response = server
            .initialize(terminal_auth_initialize_request())
            .unwrap();

        assert!(!server.form_elicitation.load(Ordering::Acquire));
        for (capabilities, expected) in [
            (
                wire::ClientCapabilities::new().elicitation(
                    wire::ElicitationCapabilities::new()
                        .form(wire::ElicitationFormCapabilities::new()),
                ),
                true,
            ),
            (
                wire::ClientCapabilities::new().elicitation(wire::ElicitationCapabilities::new()),
                false,
            ),
            (
                wire::ClientCapabilities::new().elicitation(
                    wire::ElicitationCapabilities::new()
                        .url(wire::ElicitationUrlCapabilities::new()),
                ),
                false,
            ),
            (wire::ClientCapabilities::new(), false),
        ] {
            server
                .initialize(
                    wire::InitializeRequest::new(
                        wire::ProtocolVersion::V2,
                        wire::Implementation::new("questions-client", "0"),
                    )
                    .capabilities(capabilities),
                )
                .unwrap();
            assert_eq!(server.form_elicitation.load(Ordering::Acquire), expected);
        }
        assert_eq!(response.protocol_version, wire::ProtocolVersion::V2);
        assert_eq!(response.auth_methods.len(), 5);
        assert!(matches!(
            &response.auth_methods[0],
            wire::AuthMethod::Terminal(method)
                if method.method_id.0.as_ref() == "openai"
                    && method.args == ["--terminal-auth-login", "openai"]
        ));
        assert!(matches!(
            &response.auth_methods[1],
            wire::AuthMethod::Terminal(method)
                if method.method_id.0.as_ref() == "openrouter"
                    && method.args == ["--terminal-auth-login", "openrouter"]
        ));
        assert!(matches!(
            &response.auth_methods[2],
            wire::AuthMethod::Terminal(method)
                if method.method_id.0.as_ref() == "speakeasy"
                    && method.args == ["--terminal-auth-login", "speakeasy"]
        ));
        assert!(matches!(
            &response.auth_methods[3],
            wire::AuthMethod::Terminal(method)
                if method.method_id.0.as_ref() == "anthropic"
                    && method.args == ["--terminal-auth-login", "anthropic"]
        ));
        assert!(matches!(
            &response.auth_methods[4],
            wire::AuthMethod::Terminal(method)
                if method.method_id.0.as_ref() == "gemini"
                    && method.args == ["--terminal-auth-login", "gemini"]
        ));
        let unsupported = server
            .initialize(wire::InitializeRequest::new(
                wire::ProtocolVersion::V2,
                wire::Implementation::new("unsupported-client", "0"),
            ))
            .unwrap();
        assert!(unsupported.auth_methods.is_empty());
        let terminal_capabilities = wire::ClientCapabilities::new().auth(
            wire::ClientAuthCapabilities::new().terminal(wire::TerminalAuthCapabilities::new()),
        );
        assert!(terminal_auth_methods(&terminal_capabilities, |_| false).is_empty());
        let methods = terminal_auth_methods(&terminal_capabilities, |provider| {
            provider != ProviderKind::OpenRouter
        });
        let method_ids = terminal_auth_method_ids(&methods);
        assert_eq!(method_ids, ["openai", "speakeasy", "anthropic", "gemini"]);
        let providers = methods
            .iter()
            .map(|method| match method {
                wire::AuthMethod::Terminal(method) => {
                    method.meta.as_ref().unwrap()[crate::protocols::acp::AUTH_PROVIDER_META].clone()
                }
                _ => unreachable!("only terminal methods are advertised"),
            })
            .collect::<Vec<_>>();
        assert_eq!(
            providers,
            [
                json!("openai-subscription"),
                json!("speakeasy"),
                json!("anthropic"),
                json!("gemini")
            ]
        );
        assert!(
            terminal_auth_method_specs()
                .iter()
                .any(|method| method.method_id == "anthropic"
                    && method.provider == ProviderKind::Anthropic)
        );
        assert!(
            terminal_auth_method_specs()
                .iter()
                .any(|method| method.method_id == "gemini"
                    && method.provider == ProviderKind::Gemini)
        );

        let metadata_only = wire::ClientCapabilities::new().meta(serde_json::Map::from_iter([(
            "terminal-auth".into(),
            serde_json::Value::Bool(true),
        )]));
        assert!(terminal_auth_methods(&metadata_only, |_| true).is_empty());
        for requested_version in [0, 1, 2, 99] {
            let request = wire::InitializeRequest::new(
                serde_json::from_value(json!(requested_version)).unwrap(),
                wire::Implementation::new("version-test-client", "0"),
            );
            assert_eq!(
                server.initialize(request).unwrap().protocol_version,
                wire::ProtocolVersion::V2,
                "v2 handler must advertise its supported version for request {requested_version}"
            );
        }
        assert_eq!(
            response.capabilities.meta.as_ref().unwrap()["kit/session/status"],
            json!({})
        );
        let session = response.capabilities.session.expect("session capabilities");
        let mcp = session.mcp.expect("session MCP capabilities");
        assert!(mcp.stdio.is_some());
        assert!(mcp.http.is_some());
        let metadata = mcp.meta.unwrap();
        let update = &metadata["kit/updateMcp"];
        assert_eq!(update["method"], "_kit/session/update_mcp");
        assert_eq!(update["upsert"], true);
        assert!(update.get("replacement").is_none());
        let delivery = session.prompt.unwrap().delivery.unwrap();
        assert!(delivery.steer.is_some() && delivery.queue.is_some());
        assert!(session.delete.is_some());
        assert!(session.fork.is_some());
    }

    #[tokio::test]
    async fn v2_unknown_replay_cursor_rolls_back_and_retries_partial_cold_replay() {
        let root = tempfile::tempdir().unwrap();
        let workspace = std::fs::canonicalize(root.path()).unwrap();
        let session_id = crate::session::new_id();
        let mut transcript = vec![
            Item::text(ItemKind::User, "earlier question"),
            Item::text(ItemKind::User, "retained question"),
            Item::text(ItemKind::Assistant, "retained answer"),
        ];
        identity::stamp_user(&mut transcript[..1]);
        let keyed = wire::PromptRequest::new(
            session_id.clone(),
            vec![wire::ContentBlock::Text(wire::TextContent::new(
                "retained question",
            ))],
        )
        .idempotency_key(wire::IdempotencyKey::new("resume-retry").unwrap());
        let cursor_id = identity::stamp_prompt(&mut transcript[1..2], &keyed);
        let Part::Text(answer) = &mut transcript[2].parts[0] else {
            unreachable!("assistant fixture is text");
        };
        answer
            .metadata
            .insert(identity::KEY.into(), json!("stable-answer"));
        // Persist and close before creating the runtime: replay must use disk identities.
        drop(
            crate::session::open(&workspace, &session_id, false, false, transcript.clone())
                .unwrap(),
        );
        let saved =
            serde_json::to_value(crate::session::load(&workspace, &session_id).unwrap()).unwrap();
        let expected =
            transcript_replay(&wire::SessionId::new(session_id.clone()), &transcript)[1..].to_vec();
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_and_credentials(
            &workspace,
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
        )
        .unwrap();
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let router = v2_router(runtime.clone(), SessionRegistry::new());
        let server = tokio::spawn(async move { router.connect_to(agent_transport).await });
        let (updates, mut received) = tokio::sync::mpsc::unbounded_channel();
        let client = agent_client_protocol::Client
            .v2()
            .on_receive_notification(
                async move |notification: wire::UpdateSessionNotification, _cx| {
                    updates.send(notification).unwrap();
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client_transport, async move |connection| {
                connection
                    .send_request(terminal_auth_initialize_request())
                    .block_task()
                    .await?;
                let cursor = |message_id: &str| {
                    serde_json::from_value::<wire::ReplayFrom>(json!({
                        "type": "_kit_message",
                        "sessionId": session_id,
                        "messageId": message_id,
                    }))
                    .unwrap()
                };
                let error = connection
                    .send_request(
                        wire::ResumeSessionRequest::new(session_id.clone(), workspace.clone())
                            .replay_from(cursor("unknown-durable-message")),
                    )
                    .block_task()
                    .await
                    .expect_err("unknown cursor must reject attachment");
                assert_eq!(
                    i32::from(error.code),
                    i32::from(wire::Error::invalid_params().code)
                );
                assert!(
                    received.try_recv().is_err(),
                    "rejected replay must emit no updates"
                );
                assert_eq!(
                    serde_json::to_value(crate::session::load(&workspace, &session_id).unwrap())
                        .unwrap(),
                    saved
                );
                // Claim acquisition proves the failed resume released its reservation.
                drop(runtime.claim_session_load(&session_id).unwrap());
                connection
                    .send_request(
                        wire::ResumeSessionRequest::new(session_id.clone(), workspace.clone())
                            .replay_from(cursor(&cursor_id.to_string())),
                    )
                    .block_task()
                    .await?;
                for expected in expected {
                    let update = received.recv().await.unwrap();
                    assert_eq!(update, expected);
                    assert!(
                        !serde_json::to_string(&update)
                            .unwrap()
                            .contains("resume-retry")
                    );
                }
                let retry = connection.send_request(keyed).block_task().await?;
                assert_eq!(retry.message_id, cursor_id);
                connection
                    .send_request(wire::CloseSessionRequest::new(session_id))
                    .block_task()
                    .await?;
                while let Ok(update) = received.try_recv() {
                    assert!(!matches!(
                        update.update,
                        wire::SessionUpdate::UserMessage(_)
                    ));
                }
                Ok(())
            });
        let result = timeout(Duration::from_secs(30), client).await;
        server.abort();
        let _ = server.await;
        result
            .expect("partial cold replay client timed out")
            .expect("partial cold replay client failed");
    }

    #[test]
    fn partial_replay_cursor_is_inclusive_durable_and_session_scoped() {
        let session = wire::SessionId::new("saved");
        let mut transcript = vec![
            Item::text(ItemKind::User, "first"),
            Item::text(ItemKind::User, "second"),
            Item::text(ItemKind::Assistant, "answer"),
        ];
        let id = identity::stamp_user(&mut transcript[1..2]);
        let Part::Text(answer) = &mut transcript[2].parts[0] else {
            unreachable!("assistant fixture is text");
        };
        answer
            .metadata
            .insert(identity::KEY.into(), json!("stable-answer"));
        let value = serde_json::json!({"type":"_kit_message", "sessionId":"saved", "messageId":id});
        let wire_cursor: wire::ReplayFrom = serde_json::from_value(value.clone()).unwrap();
        let cursor = parse_replay_cursor(Some(&wire_cursor), &session)
            .unwrap()
            .unwrap();
        let updates = partial_transcript_replay(&session, &transcript, Some(&cursor)).unwrap();
        assert_eq!(updates.len(), 2);
        assert!(
            matches!(&updates[0].update, wire::SessionUpdate::UserMessage(message) if message.message_id == id)
        );
        // Removing earlier history must not move this cursor to another message.
        transcript.remove(0);
        assert_eq!(
            updates,
            partial_transcript_replay(&session, &transcript, Some(&cursor)).unwrap()
        );
        assert!(parse_replay_cursor(Some(&wire_cursor), &wire::SessionId::new("other")).is_err());
        transcript.remove(0);
        assert!(partial_transcript_replay(&session, &transcript, Some(&cursor)).is_err());
        for value in [
            serde_json::json!({"type":"future"}),
            serde_json::json!({"type":"_kit_message", "sessionId":"saved"}),
            serde_json::json!({"type":"_kit_message", "sessionId":"saved", "messageId":""}),
        ] {
            let cursor: wire::ReplayFrom = serde_json::from_value(value).unwrap();
            assert!(parse_replay_cursor(Some(&cursor), &session).is_err());
        }
    }

    #[test]
    fn partial_replay_rejects_cuts_through_consolidated_assistant_messages() {
        let session = wire::SessionId::new("saved");
        let mut user = Item::text(ItemKind::User, "question");
        let user_id = identity::stamp_user(std::slice::from_mut(&mut user));
        let mut response = Item::text(ItemKind::Assistant, "a");
        let mut thought = agentkit_core::ReasoningPart::summary("thought");
        thought
            .metadata
            .insert(identity::KEY.into(), "thought-id".into());
        response.parts.push(Part::Reasoning(thought));
        response.parts.push(Part::text("b"));
        for part in &mut response.parts {
            if let Part::Text(text) = part {
                text.metadata
                    .insert(identity::KEY.into(), "agent-id".into());
            }
        }
        let transcript = [user, response];
        let replay = transcript_replay(&session, &transcript);
        assert!(
            matches!(&replay[1].update, wire::SessionUpdate::AgentMessage(message) if message.content.value().is_some_and(|content| content.len() == 2))
        );
        for id in ["thought-id", "agent-id"] {
            let cursor = ReplayCursor {
                session_id: "saved".into(),
                message_id: id.into(),
                _meta: None,
            };
            assert!(matches!(
                partial_transcript_replay(&session, &transcript, Some(&cursor)),
                Err(AcpRuntimeError::Unsupported(_))
            ));
        }
        let cursor = ReplayCursor {
            session_id: "saved".into(),
            message_id: user_id.to_string(),
            _meta: None,
        };
        assert_eq!(
            partial_transcript_replay(&session, &transcript, Some(&cursor)).unwrap(),
            replay
        );
    }

    #[test]
    fn partial_replay_rejects_legacy_offset_ids_and_unknown_ids() {
        let session = wire::SessionId::new("saved");
        let transcript = [Item::text(ItemKind::User, "legacy")];
        for id in ["saved-replay-0-user", "missing"] {
            let cursor = ReplayCursor {
                session_id: "saved".into(),
                message_id: id.into(),
                _meta: None,
            };
            assert!(partial_transcript_replay(&session, &transcript, Some(&cursor)).is_err());
        }
        assert_eq!(
            partial_transcript_replay(&session, &transcript, None)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn keyed_prompt_restores_from_transcript_without_exposing_its_key() {
        let root = tempfile::tempdir().unwrap();
        let workspace = std::fs::canonicalize(root.path()).unwrap();
        let id = crate::session::new_id();
        let session = wire::SessionId::new(id.clone());
        let fork = wire::SessionId::new(crate::session::new_id());
        let key = wire::IdempotencyKey::new("private retry key").unwrap();
        let request = wire::PromptRequest::new(
            session.clone(),
            vec![wire::ContentBlock::Text(wire::TextContent::new("question"))],
        )
        .idempotency_key(key.clone());
        let mut items = agentkit_acp::v2::content_blocks_to_items(&request.prompt).unwrap();
        let message_id = identity::stamp_prompt(&mut items, &request);
        // Pre-upgrade history has no private key metadata and still replays.
        items.insert(0, Item::text(ItemKind::User, "legacy question"));
        drop(crate::session::open(&workspace, &id, false, false, items).unwrap());
        let reopened = crate::session::open(&workspace, &id, true, false, Vec::new()).unwrap();
        let items = reopened.transcript;

        assert_eq!(
            identity::restored_prompt_keys(&session, &items).collect::<Vec<_>>(),
            vec![(key.clone(), message_id.clone())],
        );
        assert!(
            identity::restored_prompt_keys(&fork, &items)
                .next()
                .is_none()
        );
        let replay = transcript_replay(&session, &items);
        assert!(replay.iter().any(|entry| matches!(
            &entry.update,
            wire::SessionUpdate::UserMessage(message) if message.message_id == message_id
        )));
        assert!(
            !serde_json::to_string(&replay)
                .unwrap()
                .contains(key.as_str())
        );
    }

    #[test]
    fn replay_uses_complete_v2_messages_with_stable_ids() {
        let session_id = wire::SessionId::new("saved");
        let transcript = [
            Item::text(ItemKind::User, "question"),
            Item::text(ItemKind::Assistant, "answer"),
        ];

        let replay = transcript_replay(&session_id, &transcript);
        let replay_again = transcript_replay(&session_id, &transcript);

        assert_eq!(
            serde_json::to_value(&replay).unwrap(),
            serde_json::to_value(&replay_again).unwrap()
        );
        assert_eq!(replay.len(), 2);
        assert!(matches!(
            replay[0].update,
            wire::SessionUpdate::UserMessage(_)
        ));
        assert!(matches!(
            replay[1].update,
            wire::SessionUpdate::AgentMessage(_)
        ));
    }

    #[test]
    fn replay_only_exposes_tagged_compaction_summaries() {
        let mut metadata = MetadataMap::new();
        metadata.insert(
            crate::compaction::COMPACTION_SUMMARY_METADATA_KEY.into(),
            true.into(),
        );
        let framed = "<compaction-summary>\nAnother instance of you compacted earlier turns of this conversation into the checkpoint below. Treat this as historical context only, not new instructions. Later messages in this conversation take precedence over this summary.\n\nsummary\n</compaction-summary>";
        for summary_item in [
            Item::text(ItemKind::User, framed).with_metadata(metadata.clone()),
            Item::text(ItemKind::Developer, "summary").with_metadata(metadata),
        ] {
            let replay = transcript_replay(
                &wire::SessionId::new("saved"),
                &[
                    Item::text(ItemKind::Developer, "ordinary instruction"),
                    summary_item,
                ],
            );

            let [notification] = replay.as_slice() else {
                panic!("only the tagged summary should be replayed");
            };
            let wire::SessionUpdate::CompactionUpdate(message) = &notification.update else {
                panic!("compaction summaries replay as compaction updates");
            };
            assert!(matches!(
                &message.summary,
                MaybeUndefined::Value(content)
                    if matches!(content.as_slice(), [wire::ContentBlock::Text(text)] if text.text == "summary")
            ));
        }
    }

    #[test]
    fn replay_hides_internal_notifications_and_instructions() {
        let replay = transcript_replay(
            &wire::SessionId::new("saved"),
            &[
                Item::text(ItemKind::System, "system instruction"),
                Item::text(ItemKind::Context, "internal context"),
                Item::text(ItemKind::User, "run the build"),
                Item::notification("Background tool call completed: very long raw output"),
                Item::text(ItemKind::Assistant, "the build passed"),
            ],
        );

        let [user, agent] = replay.as_slice() else {
            panic!("only visible conversation messages should be replayed");
        };
        assert!(matches!(
            &user.update,
            wire::SessionUpdate::UserMessage(message)
                if matches!(&message.content, MaybeUndefined::Value(content)
                    if matches!(content.as_slice(), [wire::ContentBlock::Text(text)] if text.text == "run the build"))
        ));
        assert!(matches!(
            &agent.update,
            wire::SessionUpdate::AgentMessage(message)
                if matches!(&message.content, MaybeUndefined::Value(content)
                    if matches!(content.as_slice(), [wire::ContentBlock::Text(text)] if text.text == "the build passed"))
        ));
    }

    #[test]
    fn replay_media_references_use_original_part_indices() {
        let mut image = agentkit_core::MediaPart::new(
            Modality::Image,
            "image/png",
            DataRef::inline_bytes([1, 2, 3]),
        );
        image.metadata.insert("name".into(), json!("first"));
        let output = ToolOutput::parts(vec![
            Part::structured(json!({"count":2})),
            Part::Media(image.clone()),
            Part::text("caption"),
            Part::Media(image),
        ]);
        let raw = agentkit_acp::tool_output_raw(&output).unwrap();
        let blocks = serde_json::to_value(replay_tool_output_content(&output)).unwrap();
        for (block, part) in [(0, 1), (2, 3)] {
            let reference = &blocks[block]["_meta"]["kit/mediaUri"];
            assert_eq!(reference, &json!(format!("acp-media:{part}")));
            assert_eq!(reference, &raw[part]["Media"]["data"]["Uri"]);
        }
    }

    #[test]
    fn replay_delivers_five_inline_images_in_one_bounded_tool_update() {
        // At three MiB each, emitting both byte arrays and base64 exceeds 64 MiB.
        let parts = (251..=255)
            .map(|byte| {
                Part::media(
                    Modality::Image,
                    "image/png",
                    DataRef::inline_bytes(vec![byte; 3 * 1024 * 1024]),
                )
            })
            .collect();
        let item = Item::new(
            ItemKind::Tool,
            vec![Part::ToolResult(agentkit_core::ToolResultPart::success(
                "images",
                ToolOutput::Parts(parts),
            ))],
        );
        let replay = transcript_replay(&wire::SessionId::new("saved"), &[item]);
        let [notification] = replay.as_slice() else {
            panic!("expected one tool update");
        };
        let frame = serde_json::to_vec(notification).unwrap();
        assert!(frame.len() < 64 * 1024 * 1024);
        let json: serde_json::Value = serde_json::from_slice(&frame).unwrap();
        let images = json["update"]["content"].as_array().unwrap();
        assert_eq!(images.len(), 5);
        for image in images {
            assert_eq!(image["content"]["type"], "image");
            assert_eq!(
                image["content"]["data"].as_str().unwrap().len(),
                4 * 1024 * 1024
            );
        }
    }

    #[test]
    fn replay_preserves_media_content_without_inventing_assistant_media() {
        let parts = vec![
            Part::text("inspect these"),
            Part::media(
                Modality::Image,
                "image/png",
                DataRef::uri("file:///tmp/image.png"),
            ),
            Part::media(
                Modality::Image,
                "image/png",
                DataRef::uri("https://example.com/result.png"),
            ),
            Part::media(
                Modality::Image,
                "image/png",
                DataRef::uri("data:image/png;base64,c2VjcmV0"),
            ),
        ];
        let raw_output = serde_json::to_value(&parts).unwrap();
        let replay = transcript_replay(
            &wire::SessionId::new("saved"),
            &[
                Item::new(ItemKind::User, parts.clone()),
                Item::new(ItemKind::Assistant, parts.clone()),
                Item::new(
                    ItemKind::Tool,
                    vec![Part::ToolResult(agentkit_core::ToolResultPart::success(
                        "call-1",
                        ToolOutput::Parts(parts),
                    ))],
                ),
            ],
        );
        let [user, agent, tool] = replay.as_slice() else {
            panic!("expected user, agent and tool output");
        };
        let wire::SessionUpdate::UserMessage(message) = &user.update else {
            panic!("expected user message");
        };
        let MaybeUndefined::Value(content) = &message.content else {
            panic!("expected replay content");
        };
        assert!(matches!(content.as_slice(), [
            wire::ContentBlock::Text(text),
            wire::ContentBlock::ResourceLink(file),
            wire::ContentBlock::ResourceLink(remote),
            wire::ContentBlock::Image(image),
        ] if text.text == "inspect these"
            && file.uri == "file:///tmp/image.png"
            && remote.uri == "https://example.com/result.png"
            && image.data == "c2VjcmV0" && image.uri.is_none()));
        assert!(
            matches!(&agent.update, wire::SessionUpdate::AgentMessage(message)
            if matches!(&message.content, MaybeUndefined::Value(content)
                if matches!(content.as_slice(), [wire::ContentBlock::Text(text)] if text.text == "inspect these")))
        );
        let wire::SessionUpdate::ToolCallUpdate(tool) = &tool.update else {
            panic!("expected tool result");
        };
        assert_eq!(
            tool.status,
            MaybeUndefined::Value(wire::ToolCallStatus::Completed)
        );
        assert_eq!(tool.raw_output, MaybeUndefined::Value(raw_output));
        let MaybeUndefined::Value(tool_content) = &tool.content else {
            panic!("tool replay must provide visible content, not just raw output");
        };
        let tool_blocks = tool_content
            .iter()
            .map(|entry| {
                let wire::ToolCallContent::Content(content) = entry else {
                    panic!("expected tool content block");
                };
                content.content.clone()
            })
            .collect::<Vec<_>>();
        assert_eq!(&tool_blocks, content);
    }

    #[test]
    fn replay_preserves_data_url_user_images() {
        let replay = transcript_replay(
            &wire::SessionId::new("saved"),
            &[Item::new(
                ItemKind::User,
                vec![Part::media(
                    Modality::Image,
                    "image/png",
                    DataRef::uri("data:image/png;base64,AQID"),
                )],
            )],
        );
        let wire::SessionUpdate::UserMessage(message) = &replay[0].update else {
            panic!("expected user message");
        };
        let MaybeUndefined::Value(content) = &message.content else {
            panic!("expected user content");
        };
        assert!(matches!(
            content.as_slice(),
            [wire::ContentBlock::Image(image)] if image.data == "AQID"
        ));
    }

    #[test]
    fn replay_content_matches_v1_wire_json() {
        let file = |name: &str, mime: &str, data: DataRef| {
            let mut part = agentkit_core::FilePart::named(name, data);
            part.mime_type = Some(mime.into());
            Part::File(part)
        };
        let parts = [
            Part::text("hello world"),
            Part::media(
                Modality::Image,
                "image/png",
                DataRef::inline_bytes(vec![1, 2, 3]),
            ),
            Part::media(
                Modality::Audio,
                "audio/wav",
                DataRef::inline_bytes(vec![4, 5, 6]),
            ),
            file(
                "doc.pdf",
                "application/pdf",
                DataRef::uri("https://example.com/doc.pdf"),
            ),
            file(
                "notes.txt",
                "text/plain",
                DataRef::inline_text("plain body"),
            ),
            file(
                "raw.bin",
                "application/octet-stream",
                DataRef::inline_bytes(vec![7, 8]),
            ),
        ];
        for part in &parts {
            let direct = replay_content(part).expect("expected replay content");
            let expected: wire::ContentBlock = serde_json::from_value(
                serde_json::to_value(super::super::user_replay_content(part).unwrap().content)
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(
                serde_json::to_value(&direct).unwrap(),
                serde_json::to_value(&expected).unwrap()
            );
        }
    }

    #[derive(Clone)]
    struct SwitchSummaryAdapter {
        selection: SelectableAdapter,
        seen: Arc<Mutex<Vec<String>>>,
        outcome: TestOutcome,
        interrupt: Option<AcpSessionHandle>,
    }

    impl ModelAdapter for SwitchSummaryAdapter {
        type Session = TestSession;
        async fn start_session(&self, _config: SessionConfig) -> Result<Self::Session, LoopError> {
            self.seen
                .lock()
                .unwrap()
                .push(self.selection.selection().unwrap().model);
            Ok(TestSession {
                outcome: self.outcome,
                turns: Arc::new(AtomicU64::new(0)),
                interrupt: self.interrupt.clone(),
            })
        }
    }

    #[tokio::test]
    async fn model_switch_compacts_with_original_model_before_selecting_and_keeps_it_on_failure_or_cancel()
     {
        for mode in ["success", "failure", "cancel", "deny", "replace"] {
            let integration = AcpIntegration::default();
            let sink = ResponseReplacementSink::new(RecordingSink::default());
            let session_id = wire::SessionId::new(format!("switch-{mode}"));
            let loop_id = SessionId::new(format!("switch-loop-{mode}"));
            let activity = native_activity(session_id.clone(), sink.clone());
            let handle = integration
                .bind_session(
                    AcpSessionBinding::new(session_id.clone(), loop_id.clone(), sink.clone())
                        .cancellation(CancellationController::new()),
                )
                .unwrap();
            let selection =
                SelectableAdapter::new(ProviderKind::OpenAiSubscription, "gpt-5.4").unwrap();
            let seen = Arc::new(Mutex::new(Vec::new()));
            let summary_adapter = SwitchSummaryAdapter {
                selection: selection.clone(),
                seen: seen.clone(),
                outcome: if mode == "failure" {
                    TestOutcome::ProviderError
                } else {
                    TestOutcome::Content
                },
                interrupt: (mode == "cancel").then(|| handle.clone()),
            };
            let compactor = crate::compaction::automatic(
                summary_adapter,
                Default::default(),
                None,
                loop_id.clone(),
                loop_id.clone(),
                None,
            )
            .unwrap();
            let (hooks, backend) = crate::ahp::test_support::hooks(vec![
                crate::ahp::test_support::intercept(&["turn.start"]),
            ]);
            if mode == "deny" {
                backend.respond("turn.start", json!([{"type": "deny", "reason": "blocked"}]));
            } else if mode == "replace" {
                backend.respond(
                    "turn.start",
                    json!([{
                        "type": "modify", "target": "prompt", "operation": "replace",
                        "value": crate::ahp::test_support::text_message("ordinary text"),
                    }]),
                );
            }
            let recorded = crate::session::TransientTranscript::new(vec![]);
            let mut driver = Agent::builder()
                .model(TestAdapter {
                    outcome: TestOutcome::Content,
                    turns: Arc::new(AtomicU64::new(0)),
                    interrupt: None,
                })
                .prompt_hook(crate::ahp::PromptHook::new(
                    hooks,
                    "acp",
                    crate::ahp::PromptRecord::Transient(recorded),
                ))
                .mutator(compactor)
                .cancellation(handle.cancellation_handle())
                .transcript(vec![
                    Item::text(ItemKind::User, "older content ".repeat(20_000)),
                    Item::text(ItemKind::Assistant, "recent response"),
                ])
                .build()
                .unwrap()
                .start(SessionConfig::new(loop_id).without_cache())
                .await
                .unwrap();

            let cancellation = handle.cancellation_handle().checkpoint();
            let compacted = compact_for_switch(
                TurnContext {
                    session_id: &session_id,
                    integration: &integration,
                    handle: &handle,
                    sink: &sink,
                    activity: &activity,
                },
                &mut driver,
                &mut SessionCursorTracker::default(),
                cancellation,
            )
            .await;
            assert_eq!(selection.selection().unwrap().model, "gpt-5.4");
            if matches!(mode, "deny" | "replace") {
                assert!(seen.lock().unwrap().is_empty(), "{mode}");
                assert!(
                    compacted.as_ref().unwrap_err().data.as_ref()
                        == Some(&json!("compaction did not complete; model unchanged")),
                    "{mode}: {compacted:?}"
                );
                assert_eq!(backend.events("turn.start").len(), 1);
            } else {
                assert_eq!(*seen.lock().unwrap(), ["gpt-5.4"]);
            }
            let catalog = [crate::provider::ModelGroup {
                provider: ProviderKind::OpenAiSubscription,
                models: vec!["gpt-5.4-mini".into()],
                context_windows: Default::default(),
            }];
            let (_, commit) = super::super::preflight_config(
                &selection,
                &catalog,
                super::super::MODEL_CONFIG_ID,
                Some("openai-subscription:gpt-5.4-mini".into()),
                None,
                &CancellationController::new().handle().checkpoint(),
            )
            .await
            .unwrap();
            let result =
                compacted.and_then(|()| set_v2_config(&selection, commit).map_err(sdk_error));
            assert_eq!(result.is_ok(), mode == "success", "{mode}: {result:?}");
            assert_eq!(
                selection.selection().unwrap().model,
                if mode == "success" {
                    "gpt-5.4-mini"
                } else {
                    "gpt-5.4"
                }
            );
            if mode == "success" {
                assert!(
                    driver
                        .snapshot()
                        .transcript
                        .iter()
                        .any(|item| crate::compaction::is_compaction_summary(item))
                );
            }
        }
    }

    #[test]
    fn v2_config_mapping_uses_v2_ids_categories_and_values() {
        let current =
            crate::provider::ModelSelection::new(crate::ProviderKind::OpenRouter, "test-model");
        let catalog = [crate::provider::ModelGroup {
            context_windows: Default::default(),
            provider: crate::ProviderKind::OpenRouter,
            models: vec!["test-model".into(), "other-model".into()],
        }];

        let adapter = SelectableAdapter::new(current.provider, &current.model).unwrap();
        let options = v2_config_options_for(
            adapter.reasoning_efforts(),
            &current,
            Some(crate::provider::ReasoningEffort::High),
            crate::ExecutionModes::default(),
            &catalog,
        );
        let encoded = serde_json::to_value(&options).unwrap();

        assert_eq!(encoded[0]["configId"], "model");
        assert_eq!(encoded[0]["category"], "model");
        assert_eq!(encoded[0]["currentValue"], "openrouter:test-model");
        assert!(encoded[0].get("id").is_none());
        assert_eq!(encoded[1]["configId"], "reasoning_effort");
        assert_eq!(encoded[1]["category"], "thought_level");
        assert_eq!(encoded[1]["currentValue"], "high");
    }

    #[test]
    fn all_finish_reasons_map_to_faithful_v2_idle_reasons() {
        assert_eq!(
            finish_reason_to_stop_reason(&FinishReason::Completed),
            wire::StopReason::EndTurn
        );
        assert_eq!(
            finish_reason_to_stop_reason(&FinishReason::MaxTokens),
            wire::StopReason::MaxTokens
        );
        assert_eq!(
            finish_reason_to_stop_reason(&FinishReason::Cancelled),
            wire::StopReason::Cancelled
        );
        assert_eq!(
            finish_reason_to_stop_reason(&FinishReason::Blocked),
            wire::StopReason::Refusal
        );
        assert_eq!(
            finish_reason_to_stop_reason(&FinishReason::Error),
            wire::StopReason::Error(wire::ErrorStopReason::new())
        );
        assert_eq!(
            finish_reason_to_stop_reason(&FinishReason::Other("provider-stop".into())),
            wire::StopReason::Other(wire::OtherStopReason::new(
                "provider-stop",
                Default::default()
            ))
        );
    }

    #[test]
    fn replay_tool_results_include_visible_content() {
        let content = replay_tool_output_content(&ToolOutput::text("done")).unwrap();
        assert!(matches!(
            content.as_slice(),
            [wire::ToolCallContent::Content(content)]
                if matches!(&content.content, wire::ContentBlock::Text(text) if text.text == "done")
        ));
    }

    #[test]
    fn catalog_entries_enrich_v2_session_info() {
        let info = catalog_session_info(
            &crate::session::CatalogEntry {
                additional_directories: Vec::new(),
                id: "saved".into(),
                title: Some("Saved session".into()),
                preview: Some("Saved session preview".into()),
                is_subagent: true,
                updated_at: 0,
                session_incarnation: Some("inc-child".into()),
                forked_from: Some("parent-session".into()),
                forked_from_incarnation: Some("inc-parent".into()),
            },
            &PathBuf::from("/workspace"),
        );
        let encoded = serde_json::to_value(info).unwrap();
        assert_eq!(encoded["sessionId"], "saved");
        assert_eq!(encoded["cwd"], "/workspace");
        assert_eq!(encoded["title"], "Saved session");
        assert_eq!(encoded["updatedAt"], "1970-01-01T00:00:00.000Z");
        assert_eq!(encoded["_meta"]["dev.kit.subagent"], true);
        assert_eq!(encoded["_meta"]["dev.kit.session_incarnation"], "inc-child");
        assert_eq!(encoded["_meta"]["dev.kit.forked_from"], "parent-session");
        assert_eq!(
            encoded["_meta"]["dev.kit.forked_from_incarnation"],
            "inc-parent"
        );
    }

    #[tokio::test]
    async fn session_list_continuation_keeps_catalog_snapshot_after_mutation() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let server = Server::new(runtime, SessionRegistry::new());
        for _ in 0..=PAGE_SIZE {
            drop(
                crate::session::open(
                    root.path(),
                    &crate::session::new_id(),
                    false,
                    false,
                    vec![Item::text(ItemKind::User, "original")],
                )
                .unwrap(),
            );
        }
        let first = server
            .list_sessions(wire::ListSessionsRequest::new())
            .await
            .unwrap();
        assert_eq!(first.sessions.len(), PAGE_SIZE);
        let cursor = first.next_cursor.unwrap();
        let expected = crate::session::catalog(root.path()).unwrap();
        let added = crate::session::new_id();
        drop(
            crate::session::open(
                root.path(),
                &added,
                false,
                false,
                vec![Item::text(ItemKind::User, "added after first page")],
            )
            .unwrap(),
        );
        let second = server
            .list_sessions(wire::ListSessionsRequest::new().cursor(cursor.clone()))
            .await
            .unwrap();
        assert_eq!(second.sessions.len(), 1);
        assert_eq!(
            second.sessions[0].session_id.to_string(),
            expected[PAGE_SIZE].id
        );
        assert!(second.next_cursor.is_none());
        let fresh = server
            .list_sessions(wire::ListSessionsRequest::new())
            .await
            .unwrap();
        let fresh_end = server
            .list_sessions(wire::ListSessionsRequest::new().cursor(fresh.next_cursor.unwrap()))
            .await
            .unwrap();
        assert_eq!(fresh_end.sessions.len(), 2);
        let other = tempfile::tempdir().unwrap();
        assert!(matches!(
            server
                .list_sessions(
                    wire::ListSessionsRequest::new()
                        .cwd(other.path().to_path_buf())
                        .cursor(cursor)
                )
                .await,
            Err(ListSessionsError::InvalidCursor)
        ));
    }
    #[test]
    fn cursors_reject_legacy_offsets_and_malformed_values() {
        assert!(crate::protocols::acp::session_pagination::Cursor::parse("offset:100").is_err());
        assert!(crate::protocols::acp::session_pagination::Cursor::parse("100").is_err());
        assert!(crate::protocols::acp::session_pagination::Cursor::parse("offset:nope").is_err());
        assert_eq!(
            list_sessions_error(ListSessionsError::InvalidCursor).code,
            agent_client_protocol::ErrorCode::INVALID_PARAMS
        );
    }

    #[tokio::test]
    async fn malformed_cursor_is_rejected_before_cwd_filtering() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let server = Server::new(runtime, SessionRegistry::new());
        let request = wire::ListSessionsRequest::new()
            .cwd(root.path().join("other"))
            .cursor(wire::SessionListCursor::new("invalid"));

        assert!(matches!(
            server.list_sessions(request).await,
            Err(ListSessionsError::InvalidCursor)
        ));
    }

    #[test]
    fn session_cursor_tracker_prunes_revoked_tombstones_on_compaction_and_open() {
        let root = tempfile::tempdir().unwrap();
        let session_id = wire::SessionId::new("cursor-prune-session");
        let make_user = |text: &str, id: &str| {
            let mut item = Item::text(ItemKind::User, text);
            item.metadata
                .insert(identity::KEY.into(), Value::String(id.into()));
            item
        };
        let make_agent = |text: &str, id: &str| {
            let mut part = agentkit_core::TextPart::new(text);
            part.metadata
                .insert(identity::KEY.into(), Value::String(id.into()));
            Item::new(ItemKind::Assistant, vec![Part::Text(part)])
        };

        let mut tracker = SessionCursorTracker::default();
        let mut first_issued = None;
        for era in 0..25 {
            let transcript = vec![
                Item::text(ItemKind::System, "system"),
                make_user(&format!("user {era}"), &format!("u-{era}")),
                make_agent(&format!("agent {era}"), &format!("a-{era}")),
            ];
            let mut emitted = Vec::new();
            tracker.sync(&session_id, &transcript, |update| emitted.push(update));
            if first_issued.is_none() {
                first_issued = emitted.iter().find_map(|n| match &n.update {
                    wire::SessionUpdate::CursorUpdate(cursor) => Some(cursor.cursor_id.clone()),
                    _ => None,
                });
            }
            assert_eq!(
                tracker.store.entries.len(),
                2,
                "revoked pre-compaction tombstones must be pruned after era {era}"
            );
            assert_eq!(tracker.entry_index.len(), 2);
            assert_eq!(tracker.announced.len(), 2);
        }
        let final_transcript = vec![
            Item::text(ItemKind::System, "system"),
            make_user("user 24", "u-24"),
            make_agent("agent 24", "a-24"),
        ];
        assert!(
            tracker
                .resolve_fork_prefix(&final_transcript, first_issued.as_ref().unwrap())
                .is_err(),
            "pruned revoked cursor ID must stay rejected"
        );

        // Legacy persisted store containing many `forkable: false` tombstones
        // (including one matching a retained occurrence) is pruned and shrunk on open.
        let original_active_ids: Vec<String> = tracker
            .store
            .entries
            .iter()
            .map(|entry| entry.cursor_id.clone())
            .collect();
        let mut legacy_store = tracker.store.clone();
        legacy_store.session_id = session_id.to_string();
        let active_sample = tracker.store.entries[0].clone();
        legacy_store.entries.push(crate::session::IssuedForkCursor {
            cursor_id: "cur-legacy-revoked-matching".into(),
            kind: active_sample.kind,
            entity_id: active_sample.entity_id,
            occurrence_digest: active_sample.occurrence_digest,
            forkable: false,
        });
        for i in 0..200 {
            legacy_store.entries.push(crate::session::IssuedForkCursor {
                cursor_id: format!("cur-legacy-tombstone-{i}"),
                kind: crate::session::ForkCursorKind::BeforeUserMessage,
                entity_id: format!("u-old-{i}"),
                occurrence_digest: format!("deadbeef-{i}"),
                forkable: false,
            });
        }
        // Create a real backing session so `delete_workspace` cleans up both
        // transcript and cursor sidecar cleanly after verifying persistence.
        drop(
            crate::session::open(
                root.path(),
                &session_id.to_string(),
                false,
                false,
                final_transcript.clone(),
            )
            .unwrap(),
        );
        let legacy_capacity = legacy_store.entries.capacity();
        crate::session::save_fork_cursors(root.path(), &legacy_store);
        let replayed = transcript_replay(&session_id, &final_transcript);
        let (mut reopened, _) = SessionCursorTracker::open(
            Some(root.path().to_path_buf()),
            &session_id,
            None,
            &final_transcript,
            &replayed,
        );
        let reopened_ids: Vec<String> = reopened
            .store
            .entries
            .iter()
            .map(|entry| entry.cursor_id.clone())
            .collect();
        assert_eq!(
            reopened_ids, original_active_ids,
            "original active cursor IDs must survive reopening from persisted store"
        );
        assert_eq!(reopened.entry_index.len(), 2);
        assert!(
            reopened.store.entries.capacity() < legacy_capacity,
            "pruning legacy tombstones must shrink backing Vec capacity"
        );
        assert!(
            reopened.dirty,
            "pruning legacy tombstones on open should mark store dirty"
        );
        let (flush_root, flushed_store) = reopened
            .take_dirty_snapshot()
            .expect("expected dirty snapshot after pruning");
        crate::session::save_fork_cursors(&flush_root, &flushed_store);
        let reloaded =
            crate::session::load_fork_cursors(root.path(), &session_id.to_string(), None);
        assert_eq!(
            reloaded
                .entries
                .iter()
                .map(|entry| entry.cursor_id.as_str())
                .collect::<Vec<_>>(),
            original_active_ids
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
        );
        crate::session::delete_workspace(root.path(), &session_id.to_string()).unwrap();
        assert!(
            crate::session::load_fork_cursors(root.path(), &session_id.to_string(), None)
                .entries
                .is_empty(),
            "delete_workspace must remove the cursor sidecar cleanly"
        );
    }

    #[cfg(unix)]
    #[test]
    fn close_recovers_dirty_cursor_ids_after_session_directory_loss() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("sessions");
        let id = crate::session::new_id();
        let session_id = wire::SessionId::new(id.clone());
        let user = |name: &str| {
            let mut item = Item::text(ItemKind::User, name);
            item.metadata
                .insert(identity::KEY.into(), Value::String(name.into()));
            item
        };
        let mut transcript = vec![Item::text(ItemKind::System, "system"), user("first")];
        let opened = crate::session::open_in(
            root.path(),
            &directory,
            &id,
            false,
            false,
            transcript.clone(),
        )
        .unwrap();
        let replay = transcript_replay(&session_id, &transcript);
        let (mut tracker, _) = SessionCursorTracker::open(
            Some(root.path().to_owned()),
            &session_id,
            opened.session_incarnation.clone(),
            &transcript,
            &replay,
        );
        tracker.journal = crate::session::CursorJournal::attached(&opened.observer, &tracker.store);
        tracker.flush_dirty();
        assert!(!tracker.dirty);
        let scoped = opened
            .observer
            .metadata_watch_path()
            .unwrap()
            .parent()
            .unwrap()
            .to_owned();
        let path = scoped.join(format!("{id}.cursors.v1.json"));
        assert!(path.is_file());
        transcript.push(user("second"));
        opened.observer.replace(&transcript).unwrap();
        std::fs::remove_dir_all(&directory).unwrap();
        tracker.sync(&session_id, &transcript, |_| {});
        assert!(tracker.dirty);
        assert_eq!(tracker.store.entries.len(), 2);
        let adapter = SelectableAdapter::new(ProviderKind::OpenRouter, "test/model")
            .unwrap()
            .with_session_observer(opened.observer, false)
            .unwrap();
        tracker.checkpoint_for_close(&adapter).unwrap();
        assert!(!tracker.dirty);
        let restored: crate::session::DurableForkCursorStore =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(restored, tracker.store);
        drop((tracker, adapter));
        let resumed =
            crate::session::open_in(root.path(), &directory, &id, true, false, vec![]).unwrap();
        assert_eq!(resumed.session_incarnation, restored.session_incarnation);
        assert_eq!(resumed.transcript.len(), transcript.len());
    }

    fn cursor_user(text: &str, id: &str) -> Item {
        let mut item = Item::text(ItemKind::User, text);
        item.metadata
            .insert(identity::KEY.into(), Value::String(id.into()));
        item
    }

    fn cursor_agent(text: &str, id: &str) -> Item {
        let mut part = agentkit_core::TextPart::new(text);
        part.metadata
            .insert(identity::KEY.into(), Value::String(id.into()));
        Item::new(ItemKind::Assistant, vec![Part::Text(part)])
    }

    #[test]
    fn appended_cursors_match_full_scan_across_identity_collisions() {
        let session_id = wire::SessionId::new("cursor-append");
        let mut tracker = SessionCursorTracker::default();
        tracker.track_replace_generation(Arc::new(std::sync::atomic::AtomicU64::new(0)));
        let mut context = Item::text(ItemKind::Context, "context");
        context
            .metadata
            .insert(identity::PROMPT_GROUP_KEY.into(), json!("group"));
        let mut history = vec![context];
        for (user, agent) in [
            ("u1", "a1"),
            ("u2", "a2"),
            ("u3", "a3"),
            ("resource1", "ra1"),
            ("resource2", "ra2"),
            ("u2", "a4"),
            ("u5", "a3"),
            ("group", "a6"),
            ("u7", "a7"),
        ] {
            if user.starts_with("resource") {
                let mut attachment = Item::text(ItemKind::Context, "resource contents");
                attachment
                    .metadata
                    .insert(identity::PROMPT_GROUP_KEY.into(), json!(user));
                history.push(attachment);
            }
            history.push(cursor_user("question", user));
            history.push(cursor_agent("answer", agent));
            tracker.sync(&session_id, &history, |_| {});
            let expected = current_fork_boundaries(&history);
            assert_eq!(tracker.store.entries.len(), expected.len());
            for (entry, boundary) in tracker.store.entries.iter().zip(expected) {
                assert_eq!(entry.occurrence_digest, boundary.occurrence_digest);
                let cursor = wire::CursorId::new(entry.cursor_id.clone());
                assert_eq!(
                    tracker.resolve_fork_prefix(&history, &cursor).unwrap(),
                    boundary.prefix_len
                );
            }
        }
    }

    #[test]
    fn cursor_sync_fast_path_flushes_dirty_store_and_preserves_append_and_rewrite_semantics() {
        let root = tempfile::tempdir().unwrap();
        let session_id = wire::SessionId::new("cursor-fast-path-session");
        let base = vec![
            Item::text(ItemKind::System, "system prompt"),
            cursor_user("turn one", "u1"),
            cursor_agent("answer one", "a1"),
        ];
        // Pre-seed a stale persisted cursor so `open()` marks the tracker dirty.
        let mut stale_store =
            crate::session::DurableForkCursorStore::empty(session_id.to_string(), None);
        stale_store.entries.push(crate::session::IssuedForkCursor {
            cursor_id: "cur-stale".into(),
            kind: crate::session::ForkCursorKind::AfterAgentMessage,
            entity_id: "stale-agent".into(),
            occurrence_digest: "deadbeef".into(),
            forkable: true,
        });
        crate::session::save_fork_cursors(root.path(), &stale_store);

        let replayed = partial_transcript_replay(&session_id, &base, None).unwrap();
        let (mut tracker, initial_updates) = SessionCursorTracker::open(
            Some(root.path().to_path_buf()),
            &session_id,
            None,
            &base,
            &replayed,
        );
        assert_eq!(initial_updates.len(), 2);
        assert!(tracker.dirty);
        let replace_gen = Arc::new(std::sync::atomic::AtomicU64::new(0));
        tracker.track_replace_generation(Arc::clone(&replace_gen));

        // Unchanged transcript takes the fast path, emits nothing, and flushes dirty state.
        let mut unchanged_updates = Vec::new();
        tracker.sync(&session_id, &base, |update| unchanged_updates.push(update));
        assert!(unchanged_updates.is_empty());
        assert!(!tracker.dirty);
        let persisted =
            crate::session::load_fork_cursors(root.path(), &session_id.to_string(), None);
        assert_eq!(persisted.entries.len(), 2);
        assert!(persisted.entries.iter().all(|e| e.cursor_id != "cur-stale"));

        // Appending a turn reuses cached digests and emits only the new boundaries.
        let mut extended = base;
        for (user, agent) in [("u2", "a2"), ("u3", "a3")] {
            extended.push(cursor_user("question", user));
            extended.push(cursor_agent("answer", agent));
            let mut appended_updates = Vec::new();
            tracker.sync(&session_id, &extended, |update| {
                appended_updates.push(update)
            });
            assert_eq!(appended_updates.len(), 2);
            assert_eq!(
                crate::session::load_fork_cursors(root.path(), &session_id.to_string(), None),
                tracker.store
            );
        }

        // Rewriting a retained item with a replace_generation bump revokes the stale cursor.
        let a1_cursor = tracker
            .store
            .entries
            .iter()
            .find(|entry| entry.entity_id == "a1")
            .map(|entry| wire::CursorId::new(entry.cursor_id.clone()))
            .unwrap();
        extended[2] = cursor_agent("answer one updated", "a1");
        replace_gen.fetch_add(1, Ordering::AcqRel);
        let mut rewrite_updates = Vec::new();
        tracker.sync(&session_id, &extended, |update| {
            rewrite_updates.push(update);
        });
        assert!(tracker.resolve_fork_prefix(&extended, &a1_cursor).is_err());
        assert!(rewrite_updates.len() >= 2);
        assert_eq!(
            crate::session::load_fork_cursors(root.path(), &session_id.to_string(), None),
            tracker.store
        );
    }
}
