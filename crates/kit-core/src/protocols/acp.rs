use std::{
    collections::HashMap,
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use agent_client_protocol::v1::schema::UsageUpdate;
use agent_client_protocol::{Client, ConnectTo, Handled, v1::ConnectionTo};
use agenthooksprotocol::SessionEndInputOutcome;
use agentkit_acp::{
    AcpClientHandle, AcpClientMessage, AcpIntegration, AcpRuntimeError, AcpSessionBinding,
    AgentAuthCapabilities, AudioContent, AuthMethod, AuthMethodTerminal, AuthenticateRequest,
    AuthenticateResponse, AutoDenyResolver, AvailableCommand, AvailableCommandsUpdate,
    BlobResourceContents, CancelNotification, CloseSessionRequest, CloseSessionResponse,
    ContentBlock, ContentChunk, DeleteSessionRequest, DeleteSessionResponse, EmbeddedResource,
    EmbeddedResourceResource, ForkSessionRequest, ForkSessionResponse, ImageContent,
    InitializeRequest, InitializeResponse, ListSessionsRequest, ListSessionsResponse,
    LoadSessionRequest, LoadSessionResponse, LogoutCapabilities, LogoutRequest, LogoutResponse,
    NewSessionRequest, NewSessionResponse, Notice, NoticeSeverity, PromptCapabilities,
    PromptRequest, PromptResponse, ResourceLink, SessionAdditionalDirectoriesCapabilities,
    SessionCapabilities, SessionCloseCapabilities, SessionConfigOption,
    SessionConfigOptionCategory, SessionConfigSelectGroup, SessionConfigSelectOption,
    SessionDeleteCapabilities, SessionForkCapabilities, SessionInfo, SessionListCapabilities,
    SessionNotification, SessionUpdate, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse, TextContent, TextResourceContents, ToolCallStatus,
    ToolCallUpdateFields,
};
use agentkit_core::{
    CancellationController, DataRef, FinishReason, Item, ItemKind, MediaPart, MetadataMap,
    Modality, Part, SessionId as AgentkitSessionId, ToolOutput,
};
use agentkit_loop::{
    AgentEvent, LoopDriver, LoopError, LoopInterrupt, LoopObserver, LoopStep, ModelSession,
    ObservedEvent,
};
use agentkit_task_manager::{TaskEvent, TaskManagerHandle};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use futures_util::{
    FutureExt as _,
    future::{Either, select},
};
use serde::{Deserialize, Serialize};
#[cfg(test)]
use serde_json::json;
use serde_json::{Map, Value};
use tokio::{
    sync::{Notify, mpsc, oneshot, watch},
    task::{AbortHandle, JoinSet},
    time::timeout,
};
use tracing::Instrument as _;

pub(crate) mod activity;
mod compaction_projection;
mod hook_notices;
#[doc(hidden)]
pub mod model_switch;
pub(crate) mod retry_projection;
mod session_info;
mod session_pagination;
mod skill_catalog;
pub(crate) const ORIGINAL_COMMAND: &str = "kit.original_command";
mod subagents;
pub(crate) mod tool_projection;
pub(crate) mod usage;
pub mod v2;

use crate::{
    provider::{
        ModelGroup, ModelSelection, ProviderKind, ReasoningEffort, SelectableAdapter,
        authentication_method_id,
    },
    runtime::{
        AcpDriverContext, AcpForkState, BackgroundJobs, DetachRegistration, ForkModel, Runtime,
    },
};

const ULTRA_CONFIG_ID: &str = "ultra";
const PERSISTENT_CONFIG_ID: &str = "persistent";
#[doc(hidden)]
pub const MODEL_CONFIG_ID: &str = "model";
#[doc(hidden)]
pub const REASONING_EFFORT_CONFIG_ID: &str = "reasoning_effort";
const SESSION_LIST_PAGE_SIZE: usize = 100;
const FORK_PARENT_ID_META: &str = "kit.subagent.parent_id";
const FORK_PARENT_NAME_META: &str = "kit.subagent.parent_name";
const AUTH_REQUIRED_KIND: &str = "authentication_required";
const AUTHENTICATION_RESET_TIMEOUT: Duration = Duration::from_secs(45);

#[doc(hidden)]
pub struct AuthenticationRequiredData<'a> {
    pub method_id: &'a str,
    pub detail: &'a str,
}

impl<'a> AuthenticationRequiredData<'a> {
    pub fn new(method_id: &'a str, detail: &'a str) -> Self {
        Self { method_id, detail }
    }

    pub fn from_value(value: &'a serde_json::Value) -> Option<Self> {
        let data = value.as_object()?;
        (data.get("kind")?.as_str()? == AUTH_REQUIRED_KIND).then_some(Self {
            method_id: data.get("methodId")?.as_str()?,
            detail: data.get("detail")?.as_str()?,
        })
    }

    pub fn into_value(self) -> serde_json::Value {
        Value::Object(Map::from_iter([
            ("kind".into(), Value::from(AUTH_REQUIRED_KIND)),
            ("methodId".into(), Value::from(self.method_id)),
            ("detail".into(), Value::from(self.detail)),
        ]))
    }
}

/// Terminal auth method metadata naming the provider the method signs in to.
#[doc(hidden)]
pub const AUTH_PROVIDER_META: &str = "kit/provider";

pub(crate) struct TerminalAuthMethodSpec {
    pub(crate) method_id: &'static str,
    pub(crate) name: &'static str,
    pub(crate) description: &'static str,
    pub(crate) provider: ProviderKind,
}

const TERMINAL_AUTH_METHODS: &[TerminalAuthMethodSpec] = &[
    TerminalAuthMethodSpec {
        method_id: "openai",
        name: "Sign in with ChatGPT",
        description: "Authenticate Kit with a ChatGPT subscription",
        provider: ProviderKind::OpenAiSubscription,
    },
    TerminalAuthMethodSpec {
        method_id: "openrouter",
        name: "Sign in with OpenRouter",
        description: "Authenticate Kit with OpenRouter",
        provider: ProviderKind::OpenRouter,
    },
    TerminalAuthMethodSpec {
        method_id: "speakeasy",
        name: "Sign in with Speakeasy",
        description: "Authenticate Kit with Speakeasy",
        provider: ProviderKind::Speakeasy,
    },
    TerminalAuthMethodSpec {
        method_id: "anthropic",
        name: "Sign in with Anthropic",
        description: "Authenticate Kit with an Anthropic API key",
        provider: ProviderKind::Anthropic,
    },
    TerminalAuthMethodSpec {
        method_id: "gemini",
        name: "Sign in with Gemini",
        description: "Authenticate Kit with a Gemini API key",
        provider: ProviderKind::Gemini,
    },
];

pub(crate) fn terminal_auth_method_specs() -> &'static [TerminalAuthMethodSpec] {
    TERMINAL_AUTH_METHODS
}

fn terminal_auth_methods(
    capabilities: &agentkit_acp::ClientCapabilities,
    provider_available: impl Fn(ProviderKind) -> bool,
) -> Vec<AuthMethod> {
    let supports_terminal_auth = capabilities.auth.terminal
        || capabilities
            .meta
            .as_ref()
            .and_then(|meta| meta.get("terminal-auth"))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
    if !supports_terminal_auth {
        return Vec::new();
    }

    terminal_auth_method_specs()
        .iter()
        .filter(|method| provider_available(method.provider))
        .map(|method| {
            AuthMethod::Terminal(
                AuthMethodTerminal::new(method.method_id, method.name)
                    .description(method.description)
                    .args(vec![
                        "--terminal-auth-login".into(),
                        method.method_id.into(),
                    ]),
            )
        })
        .collect()
}

fn available_commands_update(
    session_id: agentkit_acp::SessionId,
    commands: Vec<(String, String)>,
) -> SessionNotification {
    SessionNotification::new(
        session_id,
        SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(
            commands
                .into_iter()
                .map(|(name, description)| {
                    let hint = if name == "compact" {
                        "Optional next message after compaction"
                    } else {
                        "Optional arguments"
                    };
                    let input = Some(agentkit_acp::AvailableCommandInput::Unstructured(
                        agentkit_acp::UnstructuredCommandInput::new(hint),
                    ));
                    AvailableCommand::new(name, description).input(input)
                })
                .collect(),
        )),
    )
}

/// Compose keeps its tool identity in the initial call and publishes presentation
/// metadata as a title patch, shared by live events and transcript replay.
pub(super) fn compose_intent(call: &agentkit_core::ToolCallPart) -> Option<&str> {
    (call.name == agentkit_tool_compose::COMPOSE_TOOL_NAME)
        .then(|| call.input.get("intent").and_then(Value::as_str))
        .flatten()
        .map(str::trim)
        .filter(|intent| !intent.is_empty())
}

fn compose_title_update(call: &agentkit_core::ToolCallPart) -> Option<SessionUpdate> {
    if call.name != agentkit_tool_compose::COMPOSE_TOOL_NAME {
        return None;
    }
    Some(SessionUpdate::ToolCallUpdate(
        agentkit_acp::ToolCallUpdate::new(
            agentkit_acp::ToolCallId::new(call.id.to_string()),
            ToolCallUpdateFields::new()
                .title(
                    compose_intent(call)
                        .unwrap_or("Running composed tools")
                        .to_owned(),
                )
                .name("compose".to_owned())
                .kind(agentkit_acp::ToolKind::Execute),
        ),
    ))
}

fn transcript_replay(
    session_id: &agentkit_acp::SessionId,
    transcript: &[Item],
    compaction: bool,
) -> Vec<SessionNotification> {
    let mut replay = Vec::new();
    for (index, item) in transcript.iter().enumerate() {
        if compaction && crate::compaction::is_compaction_summary(item) {
            let summary = item
                .parts
                .iter()
                .filter_map(|part| match part {
                    Part::Text(text) => Some(ContentBlock::Text(TextContent::new(
                        crate::compaction::unwrap_compaction_summary(&text.text),
                    ))),
                    other => user_replay_content(other).map(|chunk| chunk.content),
                })
                .collect::<Vec<_>>();
            replay.push(SessionNotification::new(
                session_id.clone(),
                SessionUpdate::CompactionUpdate(
                    agent_client_protocol::v1::schema::CompactionUpdate::new(
                        format!("{session_id}-replay-{index}-compaction"),
                        agent_client_protocol::v1::schema::CompactionStatus::Completed,
                    )
                    .summary(summary),
                ),
            ));
            continue;
        }
        if model_switch::is_compact_marker(item) {
            continue;
        }
        for part in &item.parts {
            let update = match item.kind {
                ItemKind::User | ItemKind::Developer
                    if crate::compaction::is_compaction_summary(item) =>
                {
                    match part {
                        Part::Text(text) => Some(SessionUpdate::AgentMessageChunk(
                            ContentChunk::new(ContentBlock::Text(TextContent::new(
                                crate::compaction::unwrap_compaction_summary(&text.text),
                            ))),
                        )),
                        other => assistant_replay_update(other),
                    }
                }
                ItemKind::User => user_replay_content(part).map(SessionUpdate::UserMessageChunk),
                ItemKind::Assistant => assistant_replay_update(part),
                ItemKind::Tool => tool_replay_update(part),
                ItemKind::System
                | ItemKind::Developer
                | ItemKind::Context
                | ItemKind::Notification => None,
            };
            if let Some(update) = update {
                replay.push(SessionNotification::new(session_id.clone(), update));
                if let Part::ToolCall(call) = part
                    && let Some(update) = compose_title_update(call)
                {
                    replay.push(SessionNotification::new(session_id.clone(), update));
                }
            }
        }
    }
    replay
}

/// Borrowed check matching [`user_replay_content`] without cloning text or
/// re-encoding inline media payloads.
pub(super) fn is_replayable_user_part(part: &Part) -> bool {
    matches!(part, Part::Text(_) | Part::Media(_) | Part::File(_))
}

pub(super) fn user_replay_content(part: &Part) -> Option<ContentChunk> {
    let content = match part {
        Part::Text(text) => ContentBlock::Text(TextContent::new(text.text.clone())),
        Part::Media(media) => media_replay_content(media),
        Part::File(file) => {
            data_ref_replay_content(file.name.as_deref(), file.mime_type.as_deref(), &file.data)
        }
        Part::Structured(_)
        | Part::Reasoning(_)
        | Part::ToolCall(_)
        | Part::ToolResult(_)
        | Part::Custom(_) => return None,
    };
    Some(ContentChunk::new(content))
}

fn assistant_replay_update(part: &Part) -> Option<SessionUpdate> {
    match part {
        Part::Text(text) => Some(SessionUpdate::AgentMessageChunk(ContentChunk::new(
            ContentBlock::Text(TextContent::new(text.text.clone())),
        ))),
        Part::Reasoning(reasoning) => reasoning.summary.as_ref().map(|summary| {
            SessionUpdate::AgentThoughtChunk(ContentChunk::new(ContentBlock::Text(
                TextContent::new(summary.clone()),
            )))
        }),
        Part::ToolCall(call) => Some(SessionUpdate::ToolCall(
            agentkit_acp::ToolCall::new(
                agentkit_acp::ToolCallId::new(call.id.to_string()),
                call.name.clone(),
            )
            .status(ToolCallStatus::Pending)
            .raw_input(call.input.clone()),
        )),
        Part::Media(_)
        | Part::File(_)
        | Part::Structured(_)
        | Part::ToolResult(_)
        | Part::Custom(_) => None,
    }
}

fn tool_replay_update(part: &Part) -> Option<SessionUpdate> {
    let Part::ToolResult(result) = part else {
        return None;
    };
    let status = if result.is_error {
        ToolCallStatus::Failed
    } else {
        ToolCallStatus::Completed
    };
    Some(SessionUpdate::ToolCallUpdate(
        agentkit_acp::ToolCallUpdate::new(
            agentkit_acp::ToolCallId::new(result.call_id.to_string()),
            ToolCallUpdateFields::new()
                .status(status)
                .raw_output(agentkit_acp::tool_output_raw(&result.output))
                .content(replay_tool_media(&result.output)),
        ),
    ))
}

// AgentKit's acp-media:N references use source positions, before unsupported
// or structured parts are filtered from the visible content.
fn replay_media_meta(index: usize, part: &Part) -> Option<Map<String, Value>> {
    matches!(part, Part::Media(_)).then(|| {
        Map::from_iter([(
            "kit/mediaUri".into(),
            Value::String(format!("acp-media:{index}")),
        )])
    })
}

// V1 previously sent raw output only. Add visible content for payloads that
// AgentKit moves out of rawOutput. Bare MCP text may already be base64.
fn projected_media(part: &Part) -> bool {
    let Part::Media(media) = part else {
        return false;
    };
    match &media.data {
        DataRef::InlineBytes(_) => true,
        DataRef::InlineText(text) => text
            .strip_prefix("data:")
            .and_then(|url| url.split_once(','))
            .is_some_and(|(header, data)| {
                header.split(';').any(|s| s.eq_ignore_ascii_case("base64"))
                    && !text.contains('#')
                    && !data.contains('%')
            }),
        DataRef::Uri(_) | DataRef::Handle(_) => false,
    }
}

fn replay_link(part: &Part) -> bool {
    let data = match part {
        Part::Media(media) => &media.data,
        Part::File(file) => &file.data,
        _ => return false,
    };
    match data {
        DataRef::Handle(_) => true,
        DataRef::Uri(uri) => !uri
            .get(..5)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("data:")),
        DataRef::InlineText(_) | DataRef::InlineBytes(_) => false,
    }
}

fn replay_tool_media(output: &ToolOutput) -> Option<Vec<agentkit_acp::ToolCallContent>> {
    let ToolOutput::Parts(parts) = output else {
        return None;
    };
    if !parts.iter().any(projected_media) {
        return None;
    }
    Some(
        parts
            .iter()
            .enumerate()
            .filter_map(|(index, part)| {
                if !matches!(part, Part::Text(_)) && !projected_media(part) && !replay_link(part) {
                    return None;
                }
                let block = user_replay_content(part)?.content;
                Some(agentkit_acp::ToolCallContent::Content(
                    agentkit_acp::Content::new(block).meta(replay_media_meta(index, part)),
                ))
            })
            .collect(),
    )
}

fn media_replay_content(media: &MediaPart) -> ContentBlock {
    let payload = data_ref_base64_payload(&media.data);
    match (media.modality, payload) {
        (Modality::Image, Some(payload)) => {
            ContentBlock::Image(ImageContent::new(payload, media.mime_type.clone()))
        }
        (Modality::Audio, Some(payload)) => {
            ContentBlock::Audio(AudioContent::new(payload, media.mime_type.clone()))
        }
        (Modality::Image | Modality::Audio | Modality::Video | Modality::Binary, _) => {
            data_ref_replay_content(None, Some(&media.mime_type), &media.data)
        }
    }
}

fn data_ref_replay_content(
    name: Option<&str>,
    mime_type: Option<&str>,
    data: &DataRef,
) -> ContentBlock {
    match data {
        DataRef::Uri(uri) => {
            let mut link = ResourceLink::new(name.unwrap_or(uri), uri.clone());
            if let Some(mime_type) = mime_type {
                link = link.mime_type(mime_type.to_string());
            }
            ContentBlock::ResourceLink(link)
        }
        DataRef::Handle(handle) => {
            let uri = format!("artifact://{handle}");
            let mut link = ResourceLink::new(name.unwrap_or(&uri), uri.clone());
            if let Some(mime_type) = mime_type {
                link = link.mime_type(mime_type.to_string());
            }
            ContentBlock::ResourceLink(link)
        }
        DataRef::InlineText(text) if mime_type.is_none_or(|mime| mime.starts_with("text/")) => {
            let mut resource = TextResourceContents::new(
                text.clone(),
                format!("agentkit://session-replay/{}", name.unwrap_or("content")),
            );
            if let Some(mime_type) = mime_type {
                resource = resource.mime_type(mime_type.to_string());
            }
            ContentBlock::Resource(EmbeddedResource::new(
                EmbeddedResourceResource::TextResourceContents(resource),
            ))
        }
        _ => {
            let mut resource = BlobResourceContents::new(
                data_ref_base64_payload(data).unwrap_or_default(),
                format!("agentkit://session-replay/{}", name.unwrap_or("content")),
            );
            if let Some(mime_type) = mime_type {
                resource = resource.mime_type(mime_type.to_string());
            }
            ContentBlock::Resource(EmbeddedResource::new(
                EmbeddedResourceResource::BlobResourceContents(resource),
            ))
        }
    }
}

fn data_ref_base64_payload(data: &DataRef) -> Option<String> {
    match data {
        DataRef::InlineText(text) => {
            Some(data_url_base64_payload(text).unwrap_or_else(|| BASE64.encode(text.as_bytes())))
        }
        DataRef::InlineBytes(bytes) => Some(BASE64.encode(bytes)),
        DataRef::Uri(uri) => data_url_base64_payload(uri),
        DataRef::Handle(_) => None,
    }
}

fn data_url_base64_payload(text: &str) -> Option<String> {
    let data_url = text.strip_prefix("data:")?;
    let (metadata, payload) = data_url.split_once(',')?;
    if metadata
        .split(';')
        .any(|segment| segment.eq_ignore_ascii_case("base64"))
    {
        Some(payload.to_string())
    } else {
        percent_decode(payload).map(|decoded| BASE64.encode(decoded.as_bytes()))
    }
}

fn percent_decode(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                let hi = *bytes.get(i + 1)?;
                let lo = *bytes.get(i + 2)?;
                decoded.push((hex_value(hi)? << 4) | hex_value(lo)?);
                i += 3;
            }
            byte => {
                decoded.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8(decoded).ok()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Generation-checked steering of one live direct subagent.
#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize, agent_client_protocol::JsonRpcRequest)]
#[request(method = "kit/subagent/steer", response = SteerSubagentResponse)]
pub struct SteerSubagentRequest {
    pub session_id: agentkit_acp::SessionId,
    pub id: String,
    pub generation: u64,
    pub prompt: String,
}

#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize, agent_client_protocol::JsonRpcResponse)]
pub struct SteerSubagentResponse {
    pub receipt: serde_json::Value,
}

/// Read-only current work observation; not a reservation or execution checkpoint.
#[derive(Debug, Clone, Serialize, Deserialize, agent_client_protocol::JsonRpcRequest)]
#[request(method = "kit/session/status", response = SessionStatusResponse)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SessionStatusRequest {
    pub session_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, agent_client_protocol::JsonRpcResponse)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SessionStatusResponse {
    pub session_id: String,
    pub settled: bool,
    pub foreground_active: bool,
    pub background_active: bool,
    pub pending_background_terminals: bool,
    pub active_subagents: usize,
}

/// Kit-private ACP extension used by the bundled TUI to stop one detached call.
#[derive(Debug, Clone, Serialize, Deserialize, agent_client_protocol::JsonRpcRequest)]
#[request(method = "kit/background/cancel", response = CancelBackgroundResponse)]
pub(crate) struct CancelBackgroundRequest {
    pub session_id: agentkit_acp::SessionId,
    pub call_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, agent_client_protocol::JsonRpcResponse)]
pub(crate) struct CancelBackgroundResponse {
    pub cancelled: bool,
}

/// Kit-private ACP extension used by the bundled TUI to detach one running compose call.
#[derive(Debug, Clone, Serialize, Deserialize, agent_client_protocol::JsonRpcRequest)]
#[request(method = "kit/compose/detach", response = DetachComposeResponse)]
pub(crate) struct DetachComposeRequest {
    pub session_id: agentkit_acp::SessionId,
    pub call_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, agent_client_protocol::JsonRpcResponse)]
pub(crate) struct DetachComposeResponse {
    pub detached: bool,
}

/// Kit-private ACP extension used by clients for server-owned workspace search.
#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize, agent_client_protocol::JsonRpcRequest)]
#[request(method = "kit/files/search", response = FileSearchResponse)]
pub struct FileSearchRequest {
    pub query: String,
    pub activation: u64,
}

#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize, agent_client_protocol::JsonRpcResponse)]
pub struct FileSearchResponse {
    pub matches: Vec<crate::file_search::FileMatch>,
}

/// Kit-private ACP notification that keeps the bundled TUI synchronized with
/// turns started autonomously by background task results.
#[derive(Debug, Clone, Serialize, Deserialize, agent_client_protocol::JsonRpcNotification)]
#[notification(method = "kit/turn/state")]
pub(crate) struct TurnStateNotification {
    pub session_id: agentkit_acp::SessionId,
    pub turn_id: u64,
    pub active: bool,
    pub error: Option<String>,
}

/// Kit-private process-wide durability state for clients that advertise
/// [`crate::events::STORAGE_STATE_CAPABILITY`]: the current value after each
/// `initialize`, then the latest value whenever it differs from the last sent.
#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize, agent_client_protocol::JsonRpcNotification)]
#[notification(method = "_kit/storage/state")]
pub struct StorageStateNotification {
    pub pending: bool,
    pub exhausted: bool,
}

/// One feed per connection: a later `initialize` advances `epoch` and retires
/// the feed an earlier one started.
async fn storage_feed(
    epoch: Arc<AtomicU64>,
    current: u64,
    mut send: impl FnMut(StorageStateNotification) -> bool,
) {
    let mut state = crate::storage_runtime::subscribe();
    let mut sent = None;
    loop {
        let latest = *state.borrow_and_update();
        if epoch.load(Ordering::Acquire) != current {
            return;
        }
        if sent != Some(latest) {
            if !send(StorageStateNotification {
                pending: latest.pending,
                exhausted: latest.exhausted,
            }) {
                return;
            }
            sent = Some(latest);
        }
        if state.changed().await.is_err() {
            return;
        }
    }
}

fn sdk_error(error: AcpRuntimeError) -> agent_client_protocol::Error {
    let detail = error.to_string();
    match authentication_method_id(&detail) {
        Some(method_id) => agent_client_protocol::Error::auth_required()
            .data(AuthenticationRequiredData::new(method_id, &detail).into_value()),
        None => agent_client_protocol::Error::internal_error().data(detail),
    }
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

enum Command {
    Prompt {
        request: PromptRequest,
        reply: oneshot::Sender<Result<PromptResponse, AcpRuntimeError>>,
    },
    Cancel,
    SetConfig {
        request: SetSessionConfigOptionRequest,
        cancellation: agentkit_core::TurnCancellation,
        reply: ConfigReply<SetSessionConfigOptionResponse>,
    },
    Fork {
        parent_context: Option<(String, String)>,
        reply: oneshot::Sender<Result<AcpForkState, AcpRuntimeError>>,
    },
    Close {
        reply: oneshot::Sender<Result<SessionCloseReport, AcpRuntimeError>>,
    },
}

// Persistence is a preference, not a cancellation request. The same actor
// owns configuration during idle and active turns. Only this bounded mailbox
// is polled alongside the prompt; model switches, forks and close stay queued.
struct PersistenceChange<R> {
    enabled: bool,
    reply: ConfigReply<R>,
}

fn invalid_config(message: &str) -> agent_client_protocol::Error {
    agent_client_protocol::Error::invalid_params().data(message.to_owned())
}

fn mode_enabled(value: Option<bool>) -> Result<bool, agent_client_protocol::Error> {
    value.ok_or_else(|| invalid_config("execution mode requires a boolean value"))
}

// Queue the wire response in the same publication step as its notification.
// A separate waiter could otherwise send an older snapshot after a newer one.
type ConfigReply<R> = Box<dyn FnOnce(Result<R, agent_client_protocol::Error>) + Send>;

async fn with_persistence_changes<F: Future, R>(
    work: F,
    changes: &mut mpsc::Receiver<PersistenceChange<R>>,
    apply: impl Fn(PersistenceChange<R>),
) -> F::Output {
    tokio::pin!(work);
    loop {
        match select(std::pin::pin!(changes.recv()), work.as_mut()).await {
            Either::Left((Some(change), _)) => {
                apply(change);
            }
            Either::Left((None, _)) => return work.await,
            Either::Right((result, _)) => return result,
        }
    }
}

struct SessionHandle {
    cwd: PathBuf,
    subagents: Option<crate::tools::Subagents>,
    token: u64,
    commands: mpsc::Sender<Command>,
    persistence: mpsc::Sender<PersistenceChange<SetSessionConfigOptionResponse>>,
    background_jobs: BackgroundJobs,
    structured_completion: bool,
    tasks: TaskManagerHandle,
}

#[derive(Clone)]
struct RegisteredSession {
    token: u64,
    session_id: agentkit_acp::SessionId,
    integration: Arc<AcpIntegration>,
    background_jobs: BackgroundJobs,
    tasks: TaskManagerHandle,
    commands: mpsc::WeakSender<Command>,
    actor: AbortHandle,
    completed: watch::Receiver<bool>,
}

/// A successful outer result proves cleanup and delivery, not persistence.
/// Registry teardown consumes that proof plus actor exit; explicit close also
/// requires the checkpoint below. Keep checkpoint errors out of cleanup_failed.
#[derive(Clone, Debug)]
pub(super) struct SessionCloseReport {
    checkpoint_error: Option<String>,
}

impl SessionCloseReport {
    fn from_outcomes(
        cleaned: bool,
        delivery: Result<(), AcpRuntimeError>,
        checkpoint: Result<(), AcpRuntimeError>,
    ) -> Result<Self, AcpRuntimeError> {
        delivery?;
        if !cleaned {
            return Err(AcpRuntimeError::Loop(
                "session close cleanup did not complete".into(),
            ));
        }
        Ok(Self {
            checkpoint_error: checkpoint.err().map(|error| error.to_string()),
        })
    }

    fn explicit_result(self) -> Result<(), AcpRuntimeError> {
        match self.checkpoint_error {
            Some(error) => Err(AcpRuntimeError::Loop(error)),
            None => Ok(()),
        }
    }
}

type CloseV2Session = Arc<
    dyn Fn() -> Pin<
            Box<dyn Future<Output = Result<SessionCloseReport, AcpRuntimeError>> + Send + 'static>,
        > + Send
        + Sync
        + 'static,
>;

// Each registration owns one lazy close operation. Clones join the same
// acknowledgement AND actor completion; dropping a waiter cannot restart it.
fn shared_session_close(
    close: impl Future<Output = Result<SessionCloseReport, AcpRuntimeError>> + Send + 'static,
    mut completed: watch::Receiver<bool>,
    registry: Weak<SessionRegistryInner>,
    token: u64,
) -> SharedSessionClose {
    let started = Arc::new(AtomicBool::new(false));
    let closing = Arc::clone(&started);
    let close = async move {
        closing.store(true, Ordering::Release);
        let result = close.await.map_err(|error| error.to_string());
        let completion = completed
            .wait_for(|done| *done)
            .await
            .map(|_| ())
            .map_err(|_| AcpRuntimeError::ClientClosed.to_string());
        let result = result.and_then(|report| completion.map(|()| report));
        if let Some(registry) = registry.upgrade() {
            let mut state = registry.lock_state();
            state.cleanup_failed |= result.is_err();
            let close = state.closes.remove(&token);
            drop(state);
            drop(close);
        }
        result
    }
    .boxed()
    .shared();
    SharedSessionClose {
        started,
        operation: Arc::new(move || {
            let close = close.clone();
            Box::pin(async move { close.await.map_err(AcpRuntimeError::Loop) })
        }),
    }
}

#[derive(Clone)]
struct SharedSessionClose {
    started: Arc<AtomicBool>,
    operation: CloseV2Session,
}

#[derive(Clone)]
struct RegisteredV2Session {
    token: u64,
    interrupt: Arc<dyn Fn() + Send + Sync>,
    actor: AbortHandle,
    completed: watch::Receiver<bool>,
}

struct RegistryState {
    accepting: bool,
    permanently_closed: bool,
    // Retired cleanup/completion failures constrain teardown, not normal admission.
    cleanup_failed: bool,
    generation: u64,
    pending_attachments: usize,
    sessions: HashMap<u64, RegisteredSession>,
    v2_sessions: HashMap<u64, RegisteredV2Session>,
    closes: HashMap<u64, SharedSessionClose>,
}

impl RegistryState {
    fn close_gate(&mut self, permanently: bool) {
        self.accepting = false;
        self.permanently_closed |= permanently;
        if let Some(generation) = self.generation.checked_add(1) {
            self.generation = generation;
        } else {
            // Never let an old admission become current again through wraparound.
            self.permanently_closed = true;
        }
    }
}

struct SessionRegistryInner {
    next_token: AtomicU64,
    lifecycle: tokio::sync::Mutex<()>,
    attachments_changed: Notify,
    state: Mutex<RegistryState>,
}

impl SessionRegistryInner {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, RegistryState> {
        self.state.lock().unwrap_or_else(|poisoned| {
            // This registry owns only admission bookkeeping and live handle indexes,
            // not the durable v2 publication commit. All writers below finish their
            // in-memory transitions without callbacks, wakeups, arbitrary drops, or
            // awaits: admission counts are checked before incrementing; completion
            // consumes a validated admission; insertion rejects existing tokens;
            // each insertion publishes its matching shared close without fallible
            // callbacks. Actor removal retains started closes until their shared
            // result records failure monotonically and retires ownership without
            // changing admission. Only teardown consumes that failure. Other
            // removal extracts both owners; gate closure cannot wrap its generation.
            // Snapshots clone only concrete Arc/channel/handle types. Reopening
            // happens only after teardown and the external reset have succeeded;
            // cancellation or panic before then leaves admission closed. Thus unwind
            // cannot leave a partial transition or imply an external commit succeeded.
            // In particular, actor/admission destructors must work after poison too.
            let state = poisoned.into_inner();
            self.state.clear_poison();
            state
        })
    }
}

pub(super) struct SessionAdmission {
    generation: u64,
    active: bool,
    registry: Arc<SessionRegistryInner>,
}

impl SessionAdmission {
    fn complete(&mut self, state: &mut RegistryState) {
        state.pending_attachments = state.pending_attachments.saturating_sub(1);
        self.active = false;
    }
}

impl Drop for SessionAdmission {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let registry = Arc::clone(&self.registry);
        let mut state = registry.lock_state();
        state.pending_attachments = state.pending_attachments.saturating_sub(1);
        self.active = false;
        drop(state);
        registry.attachments_changed.notify_waiters();
    }
}

/// Coordinates shutdown across stdio and all connection-scoped HTTP ACP components.
#[derive(Clone)]
pub struct SessionRegistry {
    inner: Arc<SessionRegistryInner>,
}

impl SessionRegistry {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(SessionRegistryInner {
                next_token: AtomicU64::new(1),
                lifecycle: tokio::sync::Mutex::new(()),
                attachments_changed: Notify::new(),
                state: Mutex::new(RegistryState {
                    accepting: true,
                    permanently_closed: false,
                    cleanup_failed: false,
                    generation: 0,
                    pending_attachments: 0,
                    sessions: HashMap::new(),
                    v2_sessions: HashMap::new(),
                    closes: HashMap::new(),
                }),
            }),
        }
    }

    pub(super) fn next_token(&self) -> Result<u64, AcpRuntimeError> {
        self.inner
            .next_token
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |token| {
                token.checked_add(1)
            })
            .map_err(|_| AcpRuntimeError::Loop("ACP session registry token space exhausted".into()))
    }

    fn begin_attachment(&self) -> Result<SessionAdmission, ()> {
        let mut state = self.inner.lock_state();
        if !state.accepting {
            return Err(());
        }
        state.pending_attachments = state.pending_attachments.checked_add(1).ok_or(())?;
        Ok(SessionAdmission {
            generation: state.generation,
            active: true,
            registry: Arc::clone(&self.inner),
        })
    }

    fn register(
        &self,
        admission: &mut SessionAdmission,
        session: RegisteredSession,
    ) -> Result<(), ()> {
        let closing = session.clone();
        let close = shared_session_close(
            async move {
                cancel_background_jobs(&closing.tasks, &closing.background_jobs).await;
                let commands = closing
                    .commands
                    .upgrade()
                    .ok_or(AcpRuntimeError::ClientClosed)?;
                let (reply, acknowledged) = oneshot::channel();
                commands
                    .send(Command::Close { reply })
                    .await
                    .map_err(|_| AcpRuntimeError::ClientClosed)?;
                acknowledged
                    .await
                    .map_err(|_| AcpRuntimeError::ClientClosed)?
            },
            session.completed.clone(),
            Arc::downgrade(&self.inner),
            session.token,
        );
        let mut state = self.inner.lock_state();
        if !admission.active
            || !Arc::ptr_eq(&self.inner, &admission.registry)
            || !state.accepting
            || state.generation != admission.generation
            || state.sessions.contains_key(&session.token)
            || state.v2_sessions.contains_key(&session.token)
            || state.closes.contains_key(&session.token)
        {
            return Err(());
        }
        state.closes.insert(session.token, close);
        state.sessions.insert(session.token, session);
        admission.complete(&mut state);
        drop(state);
        self.inner.attachments_changed.notify_waiters();
        Ok(())
    }

    pub(super) fn register_v2(
        &self,
        admission: &mut SessionAdmission,
        token: u64,
        interrupt: Arc<dyn Fn() + Send + Sync>,
        close: CloseV2Session,
        actor: AbortHandle,
        completed: watch::Receiver<bool>,
    ) -> Result<(), ()> {
        let close = shared_session_close(
            async move { close().await },
            completed.clone(),
            Arc::downgrade(&self.inner),
            token,
        );
        let mut state = self.inner.lock_state();
        if !admission.active
            || !Arc::ptr_eq(&self.inner, &admission.registry)
            || !state.accepting
            || state.generation != admission.generation
            || state.sessions.contains_key(&token)
            || state.v2_sessions.contains_key(&token)
            || state.closes.contains_key(&token)
        {
            return Err(());
        }
        state.closes.insert(token, close);
        state.v2_sessions.insert(
            token,
            RegisteredV2Session {
                token,
                interrupt,
                actor,
                completed,
            },
        );
        admission.complete(&mut state);
        drop(state);
        self.inner.attachments_changed.notify_waiters();
        Ok(())
    }

    pub(super) fn remove(&self, token: u64) {
        self.remove_registration(token, false);
    }

    fn actor_finished(&self, token: u64) {
        self.remove_registration(token, true);
    }

    fn remove_registration(&self, token: u64, retain_started_close: bool) {
        let mut state = self.inner.lock_state();
        let session = state.sessions.remove(&token);
        let v2_session = state.v2_sessions.remove(&token);
        // An actor can exit before the close waiter observes its result. Keep
        // started closes visible to reset until the shared operation records
        // success or remembers failure for the next teardown.
        let retain = retain_started_close
            && state
                .closes
                .get(&token)
                .is_some_and(|close| close.started.load(Ordering::Acquire));
        let close = if retain {
            None
        } else {
            state.closes.remove(&token)
        };
        drop(state);
        // Captured callback state can reenter the registry or panic on final drop.
        drop(session);
        drop(v2_session);
        drop(close);
    }

    fn session_close(&self, token: u64) -> Result<CloseV2Session, AcpRuntimeError> {
        self.inner
            .lock_state()
            .closes
            .get(&token)
            .map(|close| {
                // Claim under registry exclusion, before the detached task can
                // be scheduled or the actor can retire its registration.
                close.started.store(true, Ordering::Release);
                Arc::clone(&close.operation)
            })
            .ok_or(AcpRuntimeError::ClientClosed)
    }

    fn close_gate_and_snapshot(
        &self,
        permanently: bool,
    ) -> (
        Vec<RegisteredSession>,
        Vec<RegisteredV2Session>,
        Vec<CloseV2Session>,
    ) {
        let mut state = self.inner.lock_state();
        state.close_gate(permanently);
        (
            state.sessions.values().cloned().collect(),
            state.v2_sessions.values().cloned().collect(),
            state
                .closes
                .values()
                .map(|close| Arc::clone(&close.operation))
                .collect(),
        )
    }

    async fn wait_for_pending_attachments(&self) {
        loop {
            let changed = self.inner.attachments_changed.notified();
            if self.inner.lock_state().pending_attachments == 0 {
                return;
            }
            changed.await;
        }
    }

    pub async fn shutdown(&self) {
        self.close_sessions_with_timeout(Duration::from_secs(5), false, || async {})
            .await;
    }

    async fn reset_authentication_with<T>(
        &self,
        reset: impl std::future::Future<Output = T>,
    ) -> (bool, Option<T>) {
        self.close_sessions_with_timeout(Duration::from_secs(5), true, || reset)
            .await
    }

    async fn close_sessions_with_timeout<T, F, Fut>(
        &self,
        limit: Duration,
        reopen: bool,
        after_close: F,
    ) -> (bool, Option<T>)
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = T>,
    {
        let _lifecycle = match timeout(limit, self.inner.lifecycle.lock()).await {
            Ok(lifecycle) => lifecycle,
            Err(_) => {
                if !reopen {
                    let mut state = self.inner.lock_state();
                    state.close_gate(true);
                }
                return (false, None);
            }
        };
        let (sessions, v2_sessions, closes) = self.close_gate_and_snapshot(!reopen);
        for session in &sessions {
            session.background_jobs.cancel_all();
            let _ = session.integration.interrupt_session(&session.session_id);
        }
        for session in &v2_sessions {
            (session.interrupt)();
        }

        let mut closing = JoinSet::<Result<bool, ()>>::new();
        for close in closes {
            closing.spawn(async move {
                // Persistence errors are for explicit close. Successful cleanup
                // and actor exit suffice to permit credential deletion.
                close().await.map_err(|_| ())?;
                Ok(true)
            });
        }

        let mut cleanup_failed = false;
        let graceful = matches!(
            timeout(limit, async {
                let mut completed = true;
                while let Some(result) = closing.join_next().await {
                    cleanup_failed |= !matches!(result, Ok(Ok(true)));
                    completed &= matches!(result, Ok(Ok(true)));
                }
                self.wait_for_pending_attachments().await;
                completed
            })
            .await,
            Ok(true)
        );
        let teardown_complete = if !graceful {
            // Aborting an actor establishes termination, not successful domain
            // cleanup. Retain every failed/cancelled close outcome separately
            // while waiting for positive actor completion.
            closing.abort_all();
            for session in &sessions {
                if !*session.completed.borrow() {
                    session.actor.abort();
                }
            }
            for session in &v2_sessions {
                if !*session.completed.borrow() {
                    session.actor.abort();
                }
            }
            while let Some(result) = closing.join_next().await {
                cleanup_failed |= !matches!(result, Ok(Ok(true)));
            }
            matches!(
                timeout(limit, async {
                    for mut session in sessions.iter().cloned() {
                        if session.completed.wait_for(|done| *done).await.is_err() {
                            return false;
                        }
                    }
                    for mut session in v2_sessions.iter().cloned() {
                        if session.completed.wait_for(|done| *done).await.is_err() {
                            return false;
                        }
                    }
                    self.wait_for_pending_attachments().await;
                    true
                })
                .await,
                Ok(true)
            )
        } else {
            true
        };
        for session in &sessions {
            self.remove(session.token);
        }
        for session in &v2_sessions {
            self.remove(session.token);
        }
        // Actor completion proves residency ended, not that domain cleanup
        // succeeded. Never overwrite failed or unacknowledged cleanup with it.
        // A failed explicit close may have retired its result before this
        // snapshot. Remembered failure must still prevent credential reset,
        // without having closed admission during ordinary explicit cleanup.
        let teardown_complete = teardown_complete && !cleanup_failed && {
            let state = self.inner.lock_state();
            !state.cleanup_failed && (!reopen || !state.permanently_closed)
        };
        if !teardown_complete {
            self.inner.lock_state().permanently_closed = true;
        }
        let output = if teardown_complete {
            Some(after_close().await)
        } else {
            None
        };
        let mut reopened = false;
        if reopen && teardown_complete {
            let mut state = self.inner.lock_state();
            state.accepting = !state.permanently_closed;
            reopened = state.accepting;
        }
        (teardown_complete && (!reopen || reopened), output)
    }
}

impl Default for SessionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

enum AuthenticationReset<T> {
    Completed(bool, Option<T>),
    TimedOut,
    Failed(tokio::task::JoinError),
}

async fn bounded_authentication_reset<T>(
    registry: SessionRegistry,
    reset: impl std::future::Future<Output = T> + Send + 'static,
    limit: Duration,
) -> AuthenticationReset<T>
where
    T: Send + 'static,
{
    let task = tokio::spawn(async move { registry.reset_authentication_with(reset).await });
    match timeout(limit, task).await {
        Ok(Ok((complete, output))) => AuthenticationReset::Completed(complete, output),
        Ok(Err(error)) => AuthenticationReset::Failed(error),
        Err(_) => AuthenticationReset::TimedOut,
    }
}

async fn logout_authentication(
    runtime: Arc<Runtime>,
    registry: &SessionRegistry,
) -> Result<(), AcpRuntimeError> {
    if !runtime.supports_global_logout() {
        return Err(AcpRuntimeError::Loop(
            "authentication cannot be logged out while credentials are ephemeral or explicitly configured"
                .into(),
        ));
    }
    let logout = async move {
        match tokio::task::spawn_blocking(move || runtime.logout_authentication()).await {
            Ok(result) => result.map_err(|error| error.to_string()),
            Err(error) => Err(format!("authentication logout task failed: {error}")),
        }
    };
    let (reset, logout) = match bounded_authentication_reset(
        registry.clone(),
        logout,
        AUTHENTICATION_RESET_TIMEOUT,
    )
    .await
    {
        AuthenticationReset::Completed(reset, logout) => (reset, logout),
        AuthenticationReset::TimedOut => {
            return Err(AcpRuntimeError::Loop(
                "authentication logout timed out; session admission remains paused until credential deletion finishes"
                    .into(),
            ));
        }
        AuthenticationReset::Failed(error) => {
            return Err(AcpRuntimeError::Loop(format!(
                "authentication logout task failed: {error}"
            )));
        }
    };
    if !reset {
        return Err(AcpRuntimeError::Loop(
            "authentication logout could not finish session teardown".into(),
        ));
    }
    let logout = logout.ok_or_else(|| {
        AcpRuntimeError::Loop("authentication reset did not run credential deletion".into())
    })?;
    match logout {
        Ok(()) => Ok(()),
        Err(error) => Err(AcpRuntimeError::Loop(format!(
            "{error}; active ACP sessions were reset because credential state may have changed"
        ))),
    }
}

struct SessionSetup {
    replay_history: bool,
    cwd: PathBuf,
    additional_directories: Vec<PathBuf>,
    mcp_servers: Vec<agentkit_acp::McpServer>,
}

struct AttachedSession<C> {
    hook_notices: hook_notices::HookNotices,
    session_id: agentkit_acp::SessionId,
    config_options: Vec<SessionConfigOption>,
    canonical_transcript: Vec<Item>,
    activation: oneshot::Sender<()>,
    creation: C,
}

struct PreparedLoad {
    response: LoadSessionResponse,
    replay: Vec<SessionNotification>,
    activation: oneshot::Sender<()>,
}

struct PreparedFork {
    hook_notices: hook_notices::HookNotices,
    response: ForkSessionResponse,
    activation: oneshot::Sender<()>,
    creation: crate::session::SessionObserver,
}

impl PreparedFork {
    /// Validation and cleanup ownership precede submission. Only private,
    /// infallible publication and actor activation may follow a success response.
    fn submit<E>(
        self,
        respond: impl FnOnce(Result<ForkSessionResponse, agent_client_protocol::Error>) -> Result<(), E>,
    ) -> Result<Option<agentkit_acp::SessionId>, E> {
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
        let session_id = self.response.session_id.clone();
        respond(Ok(self.response))?;
        creation.commit();
        let _ = self.activation.send(());
        Ok(Some(session_id))
    }
}

/// Owns an ACP integration binding for an in-flight request or live actor.
/// Dropping either owner must release the durable identity.
struct SessionBindingGuard {
    integration: Arc<AcpIntegration>,
    session_id: agentkit_acp::SessionId,
}

/// v1 retains standard prompt responses; autonomous intervals use the extension.
fn legacy_activity(
    session_id: agentkit_acp::SessionId,
    notify: impl Fn(TurnStateNotification) -> Result<(), AcpRuntimeError> + Send + Sync + 'static,
) -> activity::SessionActivity {
    activity::SessionActivity::new(move |transition| {
        if transition.origin == activity::ExecutionOrigin::Autonomous {
            notify(TurnStateNotification {
                session_id: session_id.clone(),
                turn_id: transition.id,
                active: transition.active,
                error: transition.error,
            })?;
        }
        Ok(())
    })
}

#[derive(Clone)]
struct ResponseInterruptionNoticeObserver {
    retry: Option<retry_projection::Projection>,
    compaction: Option<compaction_projection::Projection>,
    hook_messages: Option<Arc<crate::ahp::messages::Subscription>>,
    inner: AcpIntegration,
    client: AcpClientHandle,
    activity: activity::SessionActivity,
    session_id: agentkit_acp::SessionId,
}

impl ResponseInterruptionNoticeObserver {
    fn new(
        inner: AcpIntegration,
        client: AcpClientHandle,
        session_id: agentkit_acp::SessionId,
        activity: activity::SessionActivity,
    ) -> Self {
        Self {
            retry: None,
            compaction: None,
            hook_messages: None,
            activity,
            inner,
            client,
            session_id,
        }
    }

    fn with_retry_notices(mut self, enabled: bool) -> Self {
        self.retry = enabled.then(retry_projection::Projection::default);
        self
    }

    fn with_compaction(mut self, enabled: bool) -> Self {
        self.compaction = enabled.then(compaction_projection::Projection::default);
        self
    }

    fn with_hook_messages(
        mut self,
        hooks: Option<&crate::ahp::Hooks>,
        notices: hook_notices::HookNotices,
        notices_supported: bool,
    ) -> Self {
        let Some(hooks) = hooks else {
            return self;
        };
        let message_client = self.client.clone();
        let message_session = self.session_id.clone();
        self.hook_messages = Some(hooks.subscribe_messages(
            self.session_id.to_string(),
            move |level, text| {
                if level != crate::ahp::messages::Level::Info && !notices_supported {
                    return false;
                }
                notices.deliver(level, text, |level, text| {
                    notify_hook_message(&message_client, &message_session, level, text)
                })
            },
        ));
        self
    }
}

fn notify_hook_message(
    client: &AcpClientHandle,
    session: &agentkit_acp::SessionId,
    level: crate::ahp::messages::Level,
    text: &str,
) -> bool {
    use crate::ahp::messages::{Level, notice_parts};

    let notice = match level {
        Level::Info => Notice::new(NoticeSeverity::Info, text),
        Level::Warning | Level::Error => {
            let (title, description) = notice_parts(text);
            let severity = if level == Level::Warning {
                NoticeSeverity::Warning
            } else {
                NoticeSeverity::Error
            };
            Notice::new(severity, title).description(description).meta(
                [("kit/hookFailure".to_owned(), serde_json::Value::Bool(true))]
                    .into_iter()
                    .collect::<serde_json::Map<_, _>>(),
            )
        }
    };
    client
        .notify_session(SessionNotification::new(
            session.clone(),
            SessionUpdate::Notice(notice),
        ))
        .is_ok()
}

impl LoopObserver for ResponseInterruptionNoticeObserver {
    fn handle_event(&self, event: &ObservedEvent) {
        if let Some(retry) = &self.retry
            && let Some(update) = retry.observe(&event.event)
            && let Err(error) = self
                .client
                .notify_session(SessionNotification::new(self.session_id.clone(), update))
        {
            tracing::debug!(%error, "failed to queue provider retry update");
        }
        if let Some(compaction) = &self.compaction {
            for update in compaction.observe(&event.event) {
                if let Err(error) = self
                    .client
                    .notify_session(SessionNotification::new(self.session_id.clone(), update))
                {
                    tracing::debug!(%error, "failed to queue compaction update");
                }
            }
        }
        if matches!(&event.event, AgentEvent::ToolCallRequested(_)) {
            self.activity.tool_projection.get_or_init(|| {
                let client = self.client.clone();
                let session_id = self.session_id.clone();
                tool_projection::Subscription::start(event.session_id.to_string(), move |update| {
                    update.v1().is_ok_and(|update| {
                        client
                            .notify_session(SessionNotification::new(session_id.clone(), update))
                            .is_ok()
                    })
                })
            });
        }
        self.activity.observe(&event.event);
        if matches!(&event.event, AgentEvent::ResponseAttemptSuperseded) {
            let notification = SessionNotification::new(
                self.session_id.clone(),
                SessionUpdate::Notice(Notice::new(NoticeSeverity::Warning, "Response interrupted")),
            );
            if let Err(error) = self.client.notify_session(notification) {
                tracing::debug!(%error, "failed to queue ACP v1 interruption notice");
            }
            return;
        }
        let title = match &event.event {
            AgentEvent::ToolCallRequested(call) => compose_title_update(call),
            _ => None,
        };
        self.inner.handle_event(event);
        if let Some(update) = title
            && let Err(error) = self
                .client
                .notify_session(SessionNotification::new(self.session_id.clone(), update))
        {
            tracing::debug!(%error, "failed to queue ACP v1 compose title");
        }
    }
}

impl SessionBindingGuard {
    fn new(integration: Arc<AcpIntegration>, session_id: agentkit_acp::SessionId) -> Self {
        Self {
            integration,
            session_id,
        }
    }
}

impl Drop for SessionBindingGuard {
    fn drop(&mut self) {
        let _ = self.integration.unbind_session(&self.session_id);
    }
}

struct SessionActorGuard {
    server: Weak<Server>,
    registry: SessionRegistry,
    session_id: agentkit_acp::SessionId,
    token: u64,
    completed: watch::Sender<bool>,
}

impl Drop for SessionActorGuard {
    fn drop(&mut self) {
        if let Some(server) = self.server.upgrade() {
            server.remove_session(&self.session_id, self.token);
        }
        self.registry.actor_finished(self.token);
        self.completed.send_replace(true);
    }
}

#[derive(Debug)]
enum LegacyPublicationError {
    AdmissionClosed,
    Commit(AcpRuntimeError),
}

// Declared before the map guard: rollback runs after map exclusion is released,
// including on unwind. Consuming a fresh admission proves registry ownership.
struct SessionPublicationRollback<'a> {
    registry: &'a SessionRegistry,
    admission: &'a mut SessionAdmission,
    token: u64,
    actor: AbortHandle,
    armed: bool,
}

impl Drop for SessionPublicationRollback<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.actor.abort();
            // Registration consumes admission before notifying waiters. A
            // rejection must not unregister a different actor with this token.
            if !self.admission.active {
                self.registry.remove(self.token);
            }
        }
    }
}

enum ForkSource {
    Live(AcpForkState),
    Saved {
        id: String,
        parent_context: Option<(String, String)>,
    },
}

impl ForkSource {
    async fn resolve(self, runtime: &Runtime) -> Result<AcpForkState, AcpRuntimeError> {
        match self {
            Self::Live(state) => Ok(state),
            Self::Saved { id, parent_context } => runtime.persisted_fork(id, parent_context).await,
        }
    }
}

// Close removes the local route before waiting for the actor. Reserve its ID
// first and transfer the reservation to the cancellation-independent cleanup.
#[derive(Clone, Default)]
struct ClosingSessions(Arc<Mutex<std::collections::HashSet<String>>>);

struct ClosingSession {
    sessions: ClosingSessions,
    id: String,
}

impl ClosingSessions {
    fn begin(&self, id: String) -> Result<ClosingSession, AcpRuntimeError> {
        let mut ids = self.0.lock().map_err(|_| AcpRuntimeError::ClientClosed)?;
        if !ids.insert(id.clone()) {
            return Err(AcpRuntimeError::SessionNotFound(id));
        }
        Ok(ClosingSession {
            sessions: self.clone(),
            id,
        })
    }

    fn detached_source(
        &self,
        id: String,
        parent_context: Option<(String, String)>,
    ) -> Result<ForkSource, AcpRuntimeError> {
        if self
            .0
            .lock()
            .map_err(|_| AcpRuntimeError::ClientClosed)?
            .contains(&id)
        {
            return Err(AcpRuntimeError::SessionNotFound(id));
        }
        Ok(ForkSource::Saved { id, parent_context })
    }
}

impl Drop for ClosingSession {
    fn drop(&mut self) {
        // Poison isolates this connection: subsequent admissions fail closed.
        if let Ok(mut ids) = self.sessions.0.lock() {
            ids.remove(&self.id);
        }
    }
}

struct Server {
    closing: ClosingSessions,
    // Connection-local snapshot. Only initialize writes; a new connection starts disabled.
    subagent_updates: AtomicBool,
    boolean_config: AtomicBool,
    notices_supported: AtomicBool,
    form_elicitation: AtomicBool,
    compaction_updates: AtomicBool,
    runtime: Arc<Runtime>,
    integration: Arc<AcpIntegration>,
    registry: SessionRegistry,
    sessions: Mutex<HashMap<agentkit_acp::SessionId, SessionHandle>>,
    catalog_pages: session_pagination::CatalogPages,
    file_search: Arc<Mutex<Option<crate::file_search::WorkspaceFileSearchState>>>,
}

impl Server {
    fn new(runtime: Arc<Runtime>, integration: AcpIntegration, registry: SessionRegistry) -> Self {
        Self {
            subagent_updates: AtomicBool::new(false),
            boolean_config: AtomicBool::new(false),
            notices_supported: AtomicBool::new(false),
            form_elicitation: AtomicBool::new(false),
            compaction_updates: AtomicBool::new(false),
            runtime,
            integration: Arc::new(integration),
            registry,
            closing: ClosingSessions::default(),
            sessions: Mutex::new(HashMap::new()),
            catalog_pages: session_pagination::CatalogPages::default(),
            file_search: Arc::new(Mutex::new(None)),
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

    fn authenticate(
        &self,
        request: AuthenticateRequest,
    ) -> Result<AuthenticateResponse, agent_client_protocol::Error> {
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

    async fn logout(self: &Arc<Self>) -> Result<LogoutResponse, AcpRuntimeError> {
        logout_authentication(Arc::clone(&self.runtime), &self.registry).await?;
        Ok(LogoutResponse::new())
    }

    fn publish_session<T>(
        &self,
        admission: &mut SessionAdmission,
        registered: RegisteredSession,
        session: SessionHandle,
        commit: impl FnOnce() -> Result<T, AcpRuntimeError>,
    ) -> Result<T, LegacyPublicationError> {
        if !admission.active || !Arc::ptr_eq(&admission.registry, &self.registry.inner) {
            return Err(LegacyPublicationError::AdmissionClosed);
        }
        let mut rollback = SessionPublicationRollback {
            registry: &self.registry,
            admission,
            token: registered.token,
            actor: registered.actor.clone(),
            armed: false,
        };
        // The commit coordinates durable identity with this local map. An
        // unwind leaves that outcome unknown: isolate the connection on poison,
        // but still abort and unregister the actor after releasing this guard.
        let mut sessions = self
            .sessions
            .lock()
            .map_err(|_| LegacyPublicationError::Commit(AcpRuntimeError::ClientClosed))?;
        if sessions.contains_key(&registered.session_id) {
            return Err(LegacyPublicationError::Commit(AcpRuntimeError::Loop(
                "ACP session is already published".into(),
            )));
        }
        sessions.try_reserve(1).map_err(|error| {
            LegacyPublicationError::Commit(AcpRuntimeError::Loop(error.to_string()))
        })?;
        let session_id = registered.session_id.clone();
        rollback.armed = true;
        self.registry
            .register(rollback.admission, registered)
            .map_err(|()| LegacyPublicationError::AdmissionClosed)?;
        let committed = commit().map_err(LegacyPublicationError::Commit)?;
        sessions.insert(session_id, session);
        rollback.armed = false;
        Ok(committed)
    }

    fn remove_session(&self, session_id: &agentkit_acp::SessionId, token: u64) {
        // Cleanup must still unregister and signal completion after a commit
        // unwind poisoned the map. Do not inspect uncertain publication state.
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

    async fn initialize(&self, request: InitializeRequest) -> InitializeResponse {
        self.boolean_config.store(
            request
                .client_capabilities
                .session
                .as_ref()
                .and_then(|session| session.config_options.as_ref())
                .is_some_and(|options| options.boolean.is_some()),
            Ordering::Release,
        );
        self.notices_supported.store(
            request
                .client_capabilities
                .session
                .as_ref()
                .is_some_and(|session| session.notices.is_some()),
            Ordering::Release,
        );
        self.compaction_updates.store(
            request
                .client_capabilities
                .session
                .as_ref()
                .is_some_and(|session| session.compaction.is_some()),
            Ordering::Release,
        );
        self.subagent_updates.store(
            request.client_capabilities.subagents.is_some(),
            Ordering::Release,
        );
        self.form_elicitation.store(
            request
                .client_capabilities
                .elicitation
                .as_ref()
                .is_some_and(|value| value.form.is_some()),
            Ordering::Release,
        );
        let logout_authentication = self.runtime.supports_global_logout();
        InitializeResponse::new(agent_client_protocol::schema::ProtocolVersion::V1)
            .agent_capabilities(capabilities(logout_authentication))
            .auth_methods(terminal_auth_methods(
                &request.client_capabilities,
                |provider| self.runtime.supports_terminal_authentication(provider),
            ))
            .agent_info(agentkit_acp::Implementation::new(
                self.integration.name().to_string(),
                self.integration.version().to_string(),
            ))
    }

    async fn new_session(
        self: &Arc<Self>,
        request: NewSessionRequest,
        connection: ConnectionTo<Client>,
    ) -> Result<(NewSessionResponse, oneshot::Sender<()>), AcpRuntimeError> {
        // session/new retains the configured-or-generated selection semantics.
        Runtime::workspace_root(&request.cwd)?;
        let claim = self.runtime.claim_session()?;
        let attached = self
            .attach_session(
                SessionSetup {
                    replay_history: false,
                    cwd: request.cwd,
                    additional_directories: request.additional_directories,
                    mcp_servers: request.mcp_servers,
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
            ..
        } = attached;
        Ok((
            NewSessionResponse::new(session_id).config_options(Some(config_options)),
            activation,
        ))
    }

    async fn list_sessions(
        &self,
        request: ListSessionsRequest,
    ) -> Result<ListSessionsResponse, ListSessionsError> {
        let cursor = request
            .cursor
            .as_ref()
            .map(|cursor| session_pagination::Cursor::parse(cursor.as_ref()))
            .transpose()
            .map_err(|_| ListSessionsError::InvalidCursor)?;
        let cwd =
            Runtime::workspace_root_async(request.cwd.as_deref().unwrap_or(self.runtime.root()))
                .await
                .map_err(|error| {
                    if cursor.is_some() {
                        ListSessionsError::InvalidCursor
                    } else {
                        ListSessionsError::Runtime(error)
                    }
                })?;
        let page = if let Some(cursor) = cursor {
            self.catalog_pages
                .resume(&cwd, cursor, SESSION_LIST_PAGE_SIZE)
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
            self.catalog_pages
                .start(cwd.clone(), catalog, SESSION_LIST_PAGE_SIZE)
        }
        .map_err(|error| match error {
            session_pagination::Error::InvalidCursor => ListSessionsError::InvalidCursor,
            session_pagination::Error::Unavailable => ListSessionsError::Runtime(
                AcpRuntimeError::Loop("session catalog snapshot unavailable".into()),
            ),
        })?;
        let sessions = page.entries[page.range]
            .iter()
            .map(|entry| {
                SessionInfo::new(entry.id.clone(), cwd.clone())
                    .additional_directories(entry.additional_directories.clone())
                    .title(entry.title.as_deref().map(str::to_owned))
                    .updated_at(entry.updated_at_rfc3339())
            })
            .collect();
        let mut response = ListSessionsResponse::new(sessions);
        response.next_cursor = page.next;
        Ok(response)
    }

    async fn load_session(
        self: &Arc<Self>,
        request: LoadSessionRequest,
        connection: ConnectionTo<Client>,
    ) -> Result<PreparedLoad, AcpRuntimeError> {
        let claim = self
            .runtime
            .claim_session_load(&request.session_id.to_string())?;
        let attached = self
            .attach_session(
                SessionSetup {
                    replay_history: true,
                    cwd: request.cwd,
                    additional_directories: request.additional_directories,
                    mcp_servers: request.mcp_servers,
                },
                connection,
                claim,
                None,
                crate::runtime::SessionClaim::commit,
            )
            .await?;
        let replay = transcript_replay(
            &attached.session_id,
            &attached.canonical_transcript,
            self.compaction_updates.load(Ordering::Acquire),
        );
        Ok(PreparedLoad {
            response: LoadSessionResponse::new().config_options(Some(attached.config_options)),
            replay,
            activation: attached.activation,
        })
    }

    async fn fork_session(
        self: &Arc<Self>,
        request: ForkSessionRequest,
        connection: ConnectionTo<Client>,
    ) -> Result<PreparedFork, AcpRuntimeError> {
        let parent_context = fork_parent_context(request.meta.as_ref());
        // Only a missing route permits a disk snapshot. A live actor's admission
        // rejection or shutdown must never fall back to stale history.
        let forked = match self.sender(&request.session_id).await {
            Ok(sender) => {
                let (tx, rx) = oneshot::channel();
                sender
                    .send(Command::Fork {
                        parent_context,
                        reply: tx,
                    })
                    .await
                    .map_err(|_| {
                        AcpRuntimeError::SessionNotFound(request.session_id.to_string())
                    })?;
                ForkSource::Live(rx.await.map_err(|_| {
                    AcpRuntimeError::SessionNotFound(request.session_id.to_string())
                })??)
            }
            Err(AcpRuntimeError::SessionNotFound(id)) => {
                self.closing.detached_source(id, parent_context)?
            }
            Err(error) => return Err(error),
        };
        let claim = self.runtime.claim_session_fork()?;
        let attached = self
            .attach_session(
                SessionSetup {
                    replay_history: false,
                    cwd: request.cwd,
                    additional_directories: request.additional_directories,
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
            response: ForkSessionResponse::new(attached.session_id)
                .config_options(Some(attached.config_options)),
            activation: attached.activation,
            creation: attached.creation,
        })
    }

    async fn attach_session<C>(
        self: &Arc<Self>,
        setup: SessionSetup,
        connection: ConnectionTo<Client>,
        claim: crate::runtime::SessionClaim,
        forked: Option<ForkSource>,
        commit: impl FnOnce(crate::runtime::SessionClaim) -> Result<C, AcpRuntimeError> + Send,
    ) -> Result<AttachedSession<C>, AcpRuntimeError> {
        let notices = hook_notices::HookNotices::default();
        self.prepare_session(setup, connection, claim, forked, commit, notices.clone())
            .await
            .map_err(|error| notices.attachment_failed(error))
    }

    async fn prepare_session<C>(
        self: &Arc<Self>,
        setup: SessionSetup,
        connection: ConnectionTo<Client>,
        mut claim: crate::runtime::SessionClaim,
        forked: Option<ForkSource>,
        commit: impl FnOnce(crate::runtime::SessionClaim) -> Result<C, AcpRuntimeError> + Send,
        notices: hook_notices::HookNotices,
    ) -> Result<AttachedSession<C>, AcpRuntimeError> {
        let SessionSetup {
            replay_history,
            cwd,
            additional_directories,
            mcp_servers,
        } = setup;
        // Validate path serialization before admission or any binding/actor effects.
        serde_json::to_value(&cwd).map_err(|error| AcpRuntimeError::Sdk(error.to_string()))?;
        serde_json::to_value(&additional_directories)
            .map_err(|error| AcpRuntimeError::Sdk(error.to_string()))?;
        let runtime = self.runtime.for_workspace(&cwd).await?;
        // Resolve the workspace once for both the source and destination.
        let forked = match forked {
            Some(source) => Some(source.resolve(&runtime).await?),
            None => None,
        };
        let cwd = runtime.root().to_path_buf();
        let cwd_metadata =
            serde_json::to_value(&cwd).map_err(|error| AcpRuntimeError::Sdk(error.to_string()))?;
        let additional_directories = runtime.additional_directories(&additional_directories)?;
        let directories_metadata = serde_json::to_value(&additional_directories)
            .map_err(|error| AcpRuntimeError::Sdk(error.to_string()))?;
        // Reject exhaustion before admission or any binding, driver, or actor effects.
        let token = self.registry.next_token()?;
        let mut admission = self
            .registry
            .begin_attachment()
            .map_err(|()| AcpRuntimeError::ClientClosed)?;
        // Claim the durable identity before binding ACP so every layer uses
        // the same id and any bind failure releases the selection or reservation.
        let session_id = agentkit_acp::SessionId::new(claim.id());
        let agentkit_session_id = AgentkitSessionId::new(claim.id());
        // Client overlays own their manager, catalog, reload state, and event routes.
        let mcp = runtime.session_mcp(mcp_servers, &cwd).await?;
        let mcp_events = mcp
            .subscribe(session_id.to_string())
            .map_err(AcpRuntimeError::Loop)?;
        if crate::resilient_fs::shutdown_token().is_cancelled() {
            return Err(AcpRuntimeError::ClientClosed);
        }
        let cancellation = CancellationController::new();
        let shutdown_bridge =
            crate::runtime::StorageCancellationBridge::new(cancellation.clone(), None);
        let (client, messages) = AcpClientHandle::channel();
        let output = PromptOutput::new(client.clone());
        tokio::spawn(drain_client_messages(
            messages,
            connection.clone(),
            output.separate.clone(),
        ));
        // Lifecycle notifications enter the SDK queue synchronously. Running is
        // enqueued before the observer can produce content; finalization flushes
        // the content drain before enqueuing Idle on this same SDK queue.
        let activity_connection = connection.clone();
        let activity = legacy_activity(session_id.clone(), move |state| {
            activity_connection
                .send_notification(state)
                .map_err(|error| AcpRuntimeError::Sdk(error.to_string()))
        });

        let mut metadata = MetadataMap::new();
        metadata.insert("acp.cwd".into(), cwd_metadata);
        metadata.insert("acp.additional_directories".into(), directories_metadata);
        let binding =
            AcpSessionBinding::new(session_id.clone(), agentkit_session_id, client.clone())
                .cancellation(cancellation)
                .workspace(cwd.clone(), additional_directories.clone())
                .metadata(metadata);
        let handle = self
            .integration
            .bind_session(binding)
            .map_err(|error| record_acp_runtime_failure(&session_id, "session_bind", error))?;
        let binding = SessionBindingGuard::new(Arc::clone(&self.integration), session_id.clone());
        let notices_supported = self.notices_supported.load(Ordering::Acquire);
        let observer = ResponseInterruptionNoticeObserver::new(
            self.integration.as_ref().clone(),
            client.clone(),
            session_id.clone(),
            activity.clone(),
        )
        .with_retry_notices(notices_supported)
        .with_compaction(self.compaction_updates.load(Ordering::Acquire))
        .with_hook_messages(runtime.hooks(), notices.clone(), notices_supported);
        let context = AcpDriverContext {
            activity: activity.clone(),
            ask_user: self.form_elicitation.load(Ordering::Acquire).then(|| {
                crate::tools::ask_user::AskUserTool::new_v1(connection.clone(), session_id.clone())
            }),
            cwd,
            additional_directories,
            integration: Arc::new(observer),
            cancellation: handle.cancellation_handle(),
            // Even notice-capable v1 clients cannot retract published chunks.
            response_attempt_replacement: false,
        };
        let driver = match runtime
            .start_acp_driver_with_mcp(context, &mut claim, forked, mcp)
            .await
        {
            Ok(driver) => driver,
            Err(error) => {
                return Err(record_acp_runtime_failure(
                    &session_id,
                    "session_start",
                    error,
                ));
            }
        };
        let current = driver
            .adapter
            .selection()
            .map_err(|error| record_acp_runtime_failure(&session_id, "model_selection", error))?;
        let reasoning_effort = driver
            .adapter
            .reasoning_effort()
            .map_err(|error| record_acp_runtime_failure(&session_id, "reasoning_effort", error))?;
        let modes = driver
            .adapter
            .execution_modes()
            .map_err(|error| record_acp_runtime_failure(&session_id, "execution_modes", error))?;
        let catalog = driver.adapter.model_catalog(&current).await;
        let boolean_config = self.boolean_config.load(Ordering::Acquire);
        let config_options = config_options_for(
            &driver.adapter,
            &current,
            reasoning_effort,
            modes,
            &catalog,
            boolean_config,
        );
        let model_fallback = driver.model_fallback.clone();
        let restored_context = usage::restored_context(
            &driver.canonical_transcript,
            &catalog,
            &current,
            driver.unattributed_usage_applies,
        );
        let background_jobs = driver.background_jobs.clone();
        let tasks = driver.tasks.clone();
        let structured_completion = driver.structured_completion;
        let skill_catalog = skill_catalog::SkillCatalogMonitor::new_from_snapshot(
            &driver.skills,
            driver.skill_snapshot.as_deref(),
        )
        .map(|monitor| monitor.with_mcp(driver.mcp.clone()))
        .map_err(|error| record_acp_runtime_failure(&session_id, "skill_catalog", error))?;
        let catalog_subscription = driver.catalog_subscription;
        let (tx, rx) = mpsc::channel(8);
        let (persistence, persistence_rx) = mpsc::channel(8);
        let metadata_observer = driver.adapter.session_observer();
        let actor = SessionActor {
            boolean_config,
            output,
            subagents: Some(driver.subagents.clone()),
            session_id: session_id.clone(),
            session_incarnation: driver.session_incarnation.clone(),
            runtime: Arc::clone(&runtime),
            integration: Arc::clone(&self.integration),
            binding,
            driver: driver.driver,
            tasks: driver.tasks,
            background_jobs: background_jobs.clone(),
            structured_completion,
            skill_catalog,
            adapter: driver.adapter,
            catalog,
            commands: rx,
            persistence: persistence_rx,
            activity,
            mcp_events,
        };
        let (activation, activated) = oneshot::channel();
        let (completed, completion) = watch::channel(false);
        let guard = SessionActorGuard {
            server: Arc::downgrade(self),
            registry: self.registry.clone(),
            session_id: session_id.clone(),
            token,
            completed,
        };
        let subagents = self
            .subagent_updates
            .load(Ordering::Acquire)
            .then(|| driver.subagents.clone());
        let subagent_parent = session_id.to_string();
        let subagent_updates = subagents
            .as_ref()
            .map(|subagents| subagents.subscribe_updates(subagent_parent.clone(), replay_history));
        let hook_notices = notices.clone();
        let actor_task = tokio::spawn(async move {
            let _shutdown_bridge = shutdown_bridge;
            let _guard = guard;
            if activated.await.is_ok() {
                let runtime = Arc::clone(&actor.runtime);
                let session_id = actor.session_id.clone();
                // Clients discard non-transcript updates during replay, so these
                // follow the response rather than joining the replay stream.
                if let Some((used, size)) = restored_context {
                    let _ = connection.send_notification(SessionNotification::new(
                        session_id.clone(),
                        SessionUpdate::UsageUpdate(UsageUpdate::new(used, size)),
                    ));
                }
                if let Some(notice) = model_fallback.filter(|_| notices_supported) {
                    let _ = connection.send_notification(SessionNotification::new(
                        session_id.clone(),
                        SessionUpdate::Notice(Notice::new(NoticeSeverity::Warning, notice)),
                    ));
                }
                notices
                    .activate(|level, text| notify_hook_message(&client, &session_id, level, text));
                let actor = std::pin::pin!(subagents::with_updates(
                    session_actor(actor),
                    {
                        let mut first = subagent_updates;
                        move || {
                            first.take().or_else(|| {
                                subagents.as_ref().map(|subagents| {
                                    subagents.subscribe_updates(subagent_parent.clone(), false)
                                })
                            })
                        }
                    },
                    |session_id, update| {
                        // A child negotiates notice support independently. Do not
                        // forward that update type to a v1 parent without support.
                        if !notices_supported && update["sessionUpdate"] == "notice" {
                            return Ok(());
                        }
                        if let Some(update) = subagents::v1_update(update) {
                            connection
                                .send_notification(SessionNotification::new(session_id, update))?;
                        }
                        Ok(())
                    },
                ));
                let info = std::pin::pin!(session_info::poll(metadata_observer, |metadata| {
                    connection.send_notification(SessionNotification::new(
                        session_id.clone(),
                        metadata.v1(),
                    ))
                },));
                let polling = std::pin::pin!(skill_catalog::poll_commands_with_subscription(
                    runtime,
                    catalog_subscription,
                    |commands| {
                        let _ = connection.send_notification(available_commands_update(
                            session_id.clone(),
                            commands,
                        ));
                    }
                ));
                // Dropping the losing future unsubscribes this session from the catalog.
                let _ = select(actor, select(polling, info)).await;
            }
        });
        let registered = RegisteredSession {
            token,
            session_id: session_id.clone(),
            integration: Arc::clone(&self.integration),
            background_jobs: background_jobs.clone(),
            tasks: tasks.clone(),
            commands: tx.downgrade(),
            actor: actor_task.abort_handle(),
            completed: completion,
        };

        // Shutdown either closes the gate before registration or snapshots this
        // actor. The helper rolls back after releasing the local map on failure.
        let publication = self.publish_session(
            &mut admission,
            registered,
            SessionHandle {
                cwd: runtime.root().to_path_buf(),
                subagents: Some(driver.subagents),
                token,
                commands: tx,
                persistence,
                background_jobs,
                structured_completion,
                tasks,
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
                    LegacyPublicationError::AdmissionClosed => AcpRuntimeError::ClientClosed,
                    LegacyPublicationError::Commit(error) => {
                        record_acp_runtime_failure(&session_id, "session_commit", error)
                    }
                });
            }
        };
        drop(actor_task);
        Ok(AttachedSession {
            hook_notices,
            session_id,
            config_options,
            canonical_transcript: driver.canonical_transcript,
            activation,
            creation,
        })
    }

    async fn prompt(&self, request: PromptRequest) -> Result<PromptResponse, AcpRuntimeError> {
        let sender = self.sender(&request.session_id).await?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(Command::Prompt { request, reply: tx })
            .await
            .map_err(|_| AcpRuntimeError::ClientClosed)?;
        rx.await.map_err(|_| AcpRuntimeError::ClientClosed)?
    }

    async fn dispatch_config(
        &self,
        request: SetSessionConfigOptionRequest,
        reply: ConfigReply<SetSessionConfigOptionResponse>,
    ) {
        let prepared = async {
            let mut request = request;
            let id = request.config_id.to_string();
            if matches!(id.as_str(), ULTRA_CONFIG_ID | PERSISTENT_CONFIG_ID)
                && !self.boolean_config.load(Ordering::Acquire)
            {
                let enabled = match request
                    .value
                    .as_value_id()
                    .map(ToString::to_string)
                    .as_deref()
                {
                    Some("on") => true,
                    Some("off") => false,
                    _ => return Err(invalid_config("execution mode requires on or off")),
                };
                request.value = enabled.into();
            }
            if id == PERSISTENT_CONFIG_ID {
                let enabled = mode_enabled(request.value.as_bool())?;
                let sender = self
                    .sessions
                    .lock()
                    .map_err(|_| sdk_error(AcpRuntimeError::ClientClosed))?
                    .get(&request.session_id)
                    .map(|session| session.persistence.clone())
                    .ok_or_else(|| {
                        sdk_error(AcpRuntimeError::SessionNotFound(
                            request.session_id.to_string(),
                        ))
                    })?;
                let permit = sender
                    .reserve_owned()
                    .await
                    .map_err(|_| sdk_error(AcpRuntimeError::ClientClosed))?;
                return Ok(Either::Left((permit, enabled)));
            }
            let sender = self.sender(&request.session_id).await.map_err(sdk_error)?;
            let cancellation = self
                .integration
                .cancellation_handle(&request.session_id)
                .map_err(sdk_error)?
                .checkpoint();
            let permit = sender
                .reserve_owned()
                .await
                .map_err(|_| sdk_error(AcpRuntimeError::ClientClosed))?;
            Ok(Either::Right((permit, request, cancellation)))
        }
        .await;
        match prepared {
            Ok(Either::Left((permit, enabled))) => {
                permit.send(PersistenceChange { enabled, reply });
            }
            Ok(Either::Right((permit, request, cancellation))) => {
                permit.send(Command::SetConfig {
                    request,
                    reply,
                    cancellation,
                });
            }
            Err(error) => reply(Err(error)),
        }
    }

    async fn cancel(&self, notification: CancelNotification) -> Result<(), AcpRuntimeError> {
        // Interrupt out of band because the actor may currently be inside
        // `driver.next()`. The queued marker preserves command ordering once
        // that call settles.
        let (sender, background_jobs, tasks, structured_completion) = self
            .sessions
            .lock()
            .map_err(|_| AcpRuntimeError::ClientClosed)?
            .get(&notification.session_id)
            .map(|session| {
                (
                    session.commands.clone(),
                    session.background_jobs.clone(),
                    session.tasks.clone(),
                    session.structured_completion,
                )
            })
            .ok_or_else(|| AcpRuntimeError::SessionNotFound(notification.session_id.to_string()))?;
        self.integration
            .interrupt_session(&notification.session_id)?;
        if structured_completion {
            cancel_background_jobs(&tasks, &background_jobs).await;
        }
        sender
            .send(Command::Cancel)
            .await
            .map_err(|_| AcpRuntimeError::ClientClosed)
    }

    async fn close(
        &self,
        request: CloseSessionRequest,
    ) -> Result<CloseSessionResponse, AcpRuntimeError> {
        self.close_or_delete(request.session_id, false).await?;
        Ok(CloseSessionResponse::new())
    }

    async fn delete(
        &self,
        request: DeleteSessionRequest,
    ) -> Result<DeleteSessionResponse, AcpRuntimeError> {
        self.close_or_delete(request.session_id, true).await?;
        Ok(DeleteSessionResponse::new())
    }

    async fn close_or_delete(
        &self,
        session_id: agentkit_acp::SessionId,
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
        let root = self.runtime.root().to_path_buf();
        let integration = Arc::clone(&self.integration);
        // Once local ownership is removed, request cancellation cannot abandon
        // cleanup or durable deletion. No map guard crosses an await.
        let workspace_pinned = owned.is_some();
        tokio::spawn(async move {
            let _closing = closing;
            let root = if let Some((session, close)) = owned {
                let root = session.cwd.clone();
                let _ = integration.interrupt_session(&session_id);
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

    async fn sender(
        &self,
        session_id: &agentkit_acp::SessionId,
    ) -> Result<mpsc::Sender<Command>, AcpRuntimeError> {
        // Publication holds this lock across registry registration and commit.
        // A poisoned map cannot establish that the session lifecycle is consistent.
        self.sessions
            .lock()
            .map_err(|_| AcpRuntimeError::ClientClosed)?
            .get(session_id)
            .map(|session| session.commands.clone())
            .ok_or_else(|| AcpRuntimeError::SessionNotFound(session_id.to_string()))
    }

    async fn steer_subagent(
        &self,
        request: SteerSubagentRequest,
    ) -> Result<SteerSubagentResponse, AcpRuntimeError> {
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
        Ok(SteerSubagentResponse { receipt })
    }

    async fn detach_compose(
        &self,
        request: DetachComposeRequest,
    ) -> Result<DetachComposeResponse, AcpRuntimeError> {
        let (background_jobs, tasks) = self
            .sessions
            .lock()
            .map_err(|_| AcpRuntimeError::ClientClosed)?
            .get(&request.session_id)
            .map(|session| (session.background_jobs.clone(), session.tasks.clone()))
            .ok_or_else(|| AcpRuntimeError::SessionNotFound(request.session_id.to_string()))?;
        Ok(DetachComposeResponse {
            detached: detach_compose_call(&tasks, &background_jobs, &request.call_id).await,
        })
    }

    async fn cancel_background(
        &self,
        request: CancelBackgroundRequest,
    ) -> Result<CancelBackgroundResponse, AcpRuntimeError> {
        let background_jobs = self
            .sessions
            .lock()
            .map_err(|_| AcpRuntimeError::ClientClosed)?
            .get(&request.session_id)
            .map(|session| session.background_jobs.clone())
            .ok_or_else(|| AcpRuntimeError::SessionNotFound(request.session_id.to_string()))?;
        Ok(CancelBackgroundResponse {
            cancelled: background_jobs.cancel(&request.call_id),
        })
    }
}

pub(super) async fn detach_compose_call(
    tasks: &TaskManagerHandle,
    background_jobs: &BackgroundJobs,
    call_id: &str,
) -> bool {
    let Some(task) = tasks.list_running().await.into_iter().find(|task| {
        task.call_id.as_str() == call_id
            && task.tool_name == agentkit_tool_compose::COMPOSE_TOOL_NAME
            && task.kind == agentkit_task_manager::TaskKind::Foreground
    }) else {
        return false;
    };
    match background_jobs.detach(call_id) {
        Some(DetachRegistration::AlreadyDetached) => true,
        Some(DetachRegistration::Registered) => {
            if tasks.detach(task.id).await.is_err() {
                background_jobs.restore_foreground(call_id);
                return false;
            }
            true
        }
        None => false,
    }
}

struct PromptOutput {
    client: AcpClientHandle,
    separate: Arc<AtomicBool>,
}

impl PromptOutput {
    fn new(client: AcpClientHandle) -> Self {
        Self {
            client,
            separate: Arc::default(),
        }
    }
}

struct SessionActor<S: ModelSession> {
    boolean_config: bool,
    output: PromptOutput,
    subagents: Option<crate::tools::subagent::Subagents>,
    session_id: agentkit_acp::SessionId,
    session_incarnation: Option<String>,
    runtime: Arc<Runtime>,
    integration: Arc<AcpIntegration>,
    binding: SessionBindingGuard,
    driver: LoopDriver<S>,
    tasks: TaskManagerHandle,
    background_jobs: BackgroundJobs,
    structured_completion: bool,
    skill_catalog: skill_catalog::SkillCatalogMonitor,
    adapter: SelectableAdapter,
    catalog: Vec<ModelGroup>,
    commands: mpsc::Receiver<Command>,
    persistence: mpsc::Receiver<PersistenceChange<SetSessionConfigOptionResponse>>,
    activity: activity::SessionActivity,
    mcp_events: crate::tools::mcp::McpSubscription,
}

// Alternate between ready autonomous sources, without delaying a lone source.
// Callers still give commands (and ACP v2 Stop/prompt admission) priority.
async fn select_autonomous<M, T>(
    mcp: M,
    task: T,
    prefer_task: &mut bool,
) -> Either<M::Output, T::Output>
where
    M: std::future::Future + Unpin,
    T: std::future::Future + Unpin,
{
    let selected = if *prefer_task {
        match select(task, mcp).await {
            Either::Left((event, _)) => Either::Right(event),
            Either::Right((event, _)) => Either::Left(event),
        }
    } else {
        match select(mcp, task).await {
            Either::Left((event, _)) => Either::Left(event),
            Either::Right((event, _)) => Either::Right(event),
        }
    };
    *prefer_task = matches!(selected, Either::Left(_));
    selected
}

async fn session_actor<S: ModelSession>(actor: SessionActor<S>) {
    let SessionActor {
        boolean_config,
        output,
        subagents,
        session_id,
        session_incarnation,
        runtime,
        integration,
        binding,
        mut driver,
        tasks,
        background_jobs,
        structured_completion,
        mut skill_catalog,
        adapter,
        catalog,
        mut commands,
        mut persistence,
        activity,
        mut mcp_events,
    } = actor;
    let mut binding = Some(binding);
    let mut model_switch = model_switch::Guard::default();
    let mut prefer_task = false;
    let mut mcp_blocked = false;
    loop {
        let set_persistence = |PersistenceChange { enabled, reply }: PersistenceChange<_>| {
            let response = set_config(&adapter, &catalog, boolean_config, || {
                adapter.update_execution_modes(crate::ExecutionModeOverrides {
                    persistent: Some(enabled),
                    ..Default::default()
                })
            })
            .map_err(sdk_error);
            reply(response);
        };
        // A queued cancellation must prevent an autonomous continuation from starting.
        let event = {
            let command = std::pin::pin!(with_persistence_changes(
                commands.recv(),
                &mut persistence,
                set_persistence,
            ));
            let mcp = std::pin::pin!(async {
                if !mcp_blocked && let Some(event) = mcp_events.recv().await {
                    event
                } else {
                    std::future::pending().await
                }
            });
            let task = std::pin::pin!(tasks.next_event());
            let work = std::pin::pin!(select_autonomous(mcp, task, &mut prefer_task));
            match select(command, work).await {
                Either::Left((command, _)) => Either::Left(command),
                Either::Right((work, _)) => Either::Right(work),
            }
        }; // Drop the owning futures before handlers reborrow receivers/driver.
        if !matches!(&event, Either::Right(Either::Left(_))) {
            mcp_blocked = false;
        }
        match event {
            Either::Left(command) => match command {
                Some(Command::Prompt { request, reply }) => {
                    let span = crate::telemetry::incoming::operation(request.meta.as_ref());
                    let work = activity
                        .execute(
                            activity::ExecutionOrigin::Prompt,
                            drive_runtime_prompt(
                                &session_id,
                                &runtime,
                                &integration,
                                &mut skill_catalog,
                                &mut driver,
                                request,
                                &tasks,
                                &background_jobs,
                                structured_completion,
                                &output,
                                Some(&adapter),
                                &activity,
                            ),
                            |reason| Some(reason.clone()),
                        )
                        .instrument(span);
                    let result =
                        with_persistence_changes(Box::pin(work), &mut persistence, set_persistence)
                            .await;
                    let response = result.and_then(|reason| {
                        let usage = activity.completed_usage()?;
                        agentkit_acp::finish_reason_to_stop_reason(&reason).map(|reason| {
                            PromptResponse::new(reason).usage(usage.as_ref().map(usage::v1))
                        })
                    });
                    let _ = reply.send(response);
                }
                // The server already interrupted the shared controller; this
                // marker only establishes its serialized actor position.
                Some(Command::Cancel) => {}
                Some(Command::SetConfig {
                    request,
                    reply,
                    cancellation,
                }) => {
                    let span = crate::telemetry::incoming::operation(request.meta.as_ref());
                    let model_change = request.config_id.to_string() == MODEL_CONFIG_ID;
                    let result = async {
                        if cancellation.is_cancelled() {
                            return Err(model_switch::error("model change cancelled"));
                        }
                        let (target, commit) = preflight_config(
                            &adapter,
                            &catalog,
                            &request.config_id.to_string(),
                            request.value.as_value_id().map(|id| id.to_string()),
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
                                let before = driver.snapshot().transcript;
                                let marker = model_switch::compact_marker();
                                let marker_id = marker.id.clone();
                                match driver.commit_input(vec![marker], cancellation.clone()) {
                                    Ok(()) => {}
                                    Err(LoopError::Cancelled) => {
                                        return Err(model_switch::error("model change cancelled"));
                                    }
                                    Err(error) => {
                                        return Err(sdk_error(record_acp_loop_failure(
                                            &session_id,
                                            &error,
                                        )));
                                    }
                                }
                                let reason = activity
                                    .execute(
                                        activity::ExecutionOrigin::Prompt,
                                        drive_finalized_with_cancellation(
                                            &session_id,
                                            &integration,
                                            &mut driver,
                                            None,
                                            None,
                                            &activity,
                                            cancellation.clone(),
                                        ),
                                        |reason| Some(reason.clone()),
                                    )
                                    .await
                                    .map_err(|_| {
                                        model_switch::error(
                                            "compaction did not complete; model unchanged",
                                        )
                                    })?;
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
                                recheck_compacted_target(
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
                        set_config(&adapter, &catalog, boolean_config, commit).map_err(sdk_error)
                    }
                    .instrument(span)
                    .await;
                    if result.is_ok()
                        && model_change
                        && let Ok(selection) = adapter.selection()
                        && let Some((used, size)) = usage::restored_context(
                            &driver.snapshot().transcript,
                            &catalog,
                            &selection,
                            false,
                        )
                        && let Err(error) = output.client.notify_session(SessionNotification::new(
                            session_id.clone(),
                            SessionUpdate::UsageUpdate(UsageUpdate::new(used, size)),
                        ))
                    {
                        tracing::debug!(%error, "failed to queue ACP usage update");
                    }
                    reply(result);
                }
                Some(Command::Fork {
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
                    let cleaned = clean_up_session(
                        &runtime,
                        &session_id,
                        &mut driver,
                        &tasks,
                        &background_jobs,
                    )
                    .await;
                    let closed = close_subagents(subagents.as_ref()).await;
                    // Cleanup can enqueue terminal lifecycle updates. Drain their
                    // projection before the transport barrier, while still bound.
                    let projected = activity.drain_tool_projection().await;
                    let delivered = integration.flush_session_updates(&session_id).await;
                    let delivery = projected.and(delivered);
                    // Run after actor/child settlement, even if client delivery failed.
                    let durable = adapter
                        .checkpoint_transcript()
                        .map_err(AcpRuntimeError::Loop);
                    // A close acknowledgement means the actor-owned binding is
                    // already gone, so callers can immediately reuse the id.
                    drop(binding.take());
                    let result =
                        SessionCloseReport::from_outcomes(cleaned && closed, delivery, durable);
                    let _ = reply.send(result);
                    break;
                }
                None => {
                    clean_up_session(&runtime, &session_id, &mut driver, &tasks, &background_jobs)
                        .await;
                    close_subagents(subagents.as_ref()).await;
                    break;
                }
            },
            Either::Right(Either::Left(event)) => {
                if !event.claim() {
                    continue;
                }
                let result = match driver
                    .submit_input(vec![Item::notification(event.message.clone())])
                {
                    Ok(()) => {
                        with_persistence_changes(
                            drive_unsolicited(&session_id, &integration, &mut driver, &activity),
                            &mut persistence,
                            set_persistence,
                        )
                        .await
                    }
                    Err(error) => {
                        if event.is_batch() {
                            mcp_events.retry(event);
                            // Rejection requires driver progress before another attempt.
                            mcp_blocked = true;
                        }
                        Err(AcpRuntimeError::Loop(error.to_string()))
                    }
                };
                if let Err(error) = result {
                    eprintln!("autonomous MCP continuation failed for {session_id}: {error}");
                }
            }
            // Task events remain queued while a prompt is being driven, so a
            // completion cannot be lost in the prompt-to-idle transition.
            Either::Right(Either::Right(event)) => match event {
                Some(TaskEvent::Completed(snapshot, _)) => {
                    if snapshot.kind == agentkit_task_manager::TaskKind::Background {
                        let result = with_persistence_changes(
                            drive_unsolicited(&session_id, &integration, &mut driver, &activity),
                            &mut persistence,
                            set_persistence,
                        )
                        .await;
                        if let Err(error) = result {
                            eprintln!(
                                "autonomous ACP continuation failed for {session_id}: {error}"
                            );
                        }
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

fn effort_choices(
    mut efforts: Vec<ReasoningEffort>,
    current: Option<ReasoningEffort>,
) -> impl Iterator<Item = (String, String)> {
    // Keep the current selection representable if discovery changes on resume.
    if let Some(selected) = current.filter(ReasoningEffort::is_level)
        && !efforts.contains(&selected)
    {
        efforts.push(selected);
    }
    [
        ("auto".into(), "Automatic".into()),
        ("default".into(), "Default".into()),
    ]
    .into_iter()
    .chain(efforts.into_iter().map(|effort| {
        let id = effort.as_str();
        let mut label = id.to_owned();
        if let Some(initial) = label.get_mut(..1) {
            initial.make_ascii_uppercase();
        }
        (id.to_owned(), label)
    }))
}

fn config_options_for(
    adapter: &SelectableAdapter,
    current: &ModelSelection,
    reasoning_effort: Option<ReasoningEffort>,
    modes: crate::ExecutionModes,
    catalog: &[ModelGroup],
    boolean_config: bool,
) -> Vec<SessionConfigOption> {
    let toggle = |id: &'static str, name: &'static str, enabled| {
        if boolean_config {
            SessionConfigOption::boolean(id, name, enabled)
        } else {
            SessionConfigOption::select(
                id,
                name,
                if enabled { "on" } else { "off" },
                vec![
                    SessionConfigSelectOption::new("off", "Off"),
                    SessionConfigSelectOption::new("on", "On"),
                ],
            )
        }
    };
    let groups = catalog
        .iter()
        .map(|group| {
            let provider = group.provider.as_str();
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
                    let selection = ModelSelection {
                        provider: group.provider,
                        model: model.clone(),
                    };
                    SessionConfigSelectOption::new(selection.id(), model.clone())
                })
                .collect();
            SessionConfigSelectGroup::new(provider, name, options)
        })
        .collect::<Vec<_>>();
    let effort_options = effort_choices(adapter.reasoning_efforts(), reasoning_effort)
        .map(|(value, name)| SessionConfigSelectOption::new(value, name))
        .collect();
    vec![
        SessionConfigOption::select(MODEL_CONFIG_ID, "Model", current.id(), groups)
            .category(SessionConfigOptionCategory::Model),
        SessionConfigOption::select(
            REASONING_EFFORT_CONFIG_ID,
            "Reasoning effort",
            reasoning_effort
                .as_ref()
                .map_or("auto", ReasoningEffort::as_str)
                .to_owned(),
            vec![SessionConfigSelectGroup::new(
                "reasoning-effort",
                "Reasoning effort",
                effort_options,
            )],
        )
        .category(SessionConfigOptionCategory::ThoughtLevel),
        toggle(ULTRA_CONFIG_ID, "Ultra", modes.ultra),
        toggle(PERSISTENT_CONFIG_ID, "Persistent", modes.persistent),
    ]
}

// Compaction may outlive a login change. Recheck the target under the
// current credentials, then use the original revision-guarded commit.
async fn recheck_compacted_target(
    adapter: &SelectableAdapter,
    catalog: &[ModelGroup],
    target: &ModelSelection,
    cancellation: &agentkit_core::TurnCancellation,
) -> Result<(), agent_client_protocol::Error> {
    if target.provider == crate::ProviderKind::OpenAiSubscription {
        let (_, _verified) = preflight_config(
            adapter,
            catalog,
            MODEL_CONFIG_ID,
            Some(target.id()),
            None,
            cancellation,
        )
        .await?;
    }
    Ok(())
}

type ConfigCommit<'a> = Box<dyn FnOnce() -> Result<(), String> + Send + 'a>;

async fn preflight_config<'a>(
    adapter: &'a SelectableAdapter,
    catalog: &[ModelGroup],
    config_id: &str,
    value: Option<String>,
    enabled: Option<bool>,
    cancellation: &agentkit_core::TurnCancellation,
) -> Result<(Option<ModelSelection>, ConfigCommit<'a>), agent_client_protocol::Error> {
    if config_id == ULTRA_CONFIG_ID {
        let enabled = mode_enabled(enabled)?;
        if cancellation.is_cancelled() {
            return Err(model_switch::error("configuration change cancelled"));
        }
        let patch = crate::ExecutionModeOverrides {
            ultra: Some(enabled),
            ..Default::default()
        };
        return Ok((
            None,
            Box::new(move || adapter.update_execution_modes(patch)),
        ));
    }
    let value = value.ok_or_else(|| invalid_config("selection requires an id value"))?;
    let (target, effort) = match config_id {
        MODEL_CONFIG_ID => {
            let model = ModelSelection::from_id(&value).map_err(|error| invalid_config(&error))?;
            if !catalog.iter().any(|group| {
                group.provider == model.provider && group.models.contains(&model.model)
            }) {
                return Err(invalid_config("model is not in the advertised catalog"));
            }
            (Some(model), None)
        }
        REASONING_EFFORT_CONFIG_ID => {
            let effort =
                ReasoningEffort::from_id(&value).map_err(|error| invalid_config(&error))?;
            if let Some(level) = effort.filter(ReasoningEffort::is_level)
                && !adapter.reasoning_efforts().contains(&level)
                && adapter
                    .reasoning_effort()
                    .map_err(|error| model_switch::error(&error))?
                    != effort
            {
                return Err(invalid_config("reasoning effort is not advertised"));
            }
            (None, effort)
        }
        _ => return Err(invalid_config("unknown session configuration option")),
    };
    let cancelled = std::pin::pin!(cancellation.cancelled());
    let preflight = std::pin::pin!(adapter.preflight_selection(target.clone(), effort));
    let commit = match futures_util::future::select(cancelled, preflight).await {
        futures_util::future::Either::Left(((), _)) => {
            return Err(model_switch::error("model change cancelled"));
        }
        futures_util::future::Either::Right((result, _)) => {
            result.map_err(|error| model_switch::error(&error))?
        }
    };
    if cancellation.is_cancelled() {
        return Err(model_switch::error("model change cancelled"));
    }
    Ok((target, Box::new(commit)))
}

fn set_config(
    adapter: &SelectableAdapter,
    catalog: &[ModelGroup],
    boolean_config: bool,
    commit: impl FnOnce() -> Result<(), String>,
) -> Result<SetSessionConfigOptionResponse, AcpRuntimeError> {
    commit().map_err(AcpRuntimeError::Loop)?;
    let selection = adapter.selection().map_err(AcpRuntimeError::Loop)?;
    let reasoning_effort = adapter.reasoning_effort().map_err(AcpRuntimeError::Loop)?;
    Ok(SetSessionConfigOptionResponse::new(config_options_for(
        adapter,
        &selection,
        reasoning_effort,
        adapter.execution_modes().map_err(AcpRuntimeError::Loop)?,
        catalog,
        boolean_config,
    )))
}

pub(super) async fn settle_background_jobs(
    tasks: &TaskManagerHandle,
    background_jobs: &BackgroundJobs,
) -> Result<bool, AcpRuntimeError> {
    let initial = background_jobs.activity();
    let mut observed_activity = false;
    loop {
        let activity = background_jobs.activity();
        let running = tasks
            .list_running()
            .await
            .into_iter()
            .any(|task| task.kind == agentkit_task_manager::TaskKind::Background);
        let stable = background_jobs.activity();
        if stable.generation != activity.generation {
            observed_activity = true;
            continue;
        }
        observed_activity |= stable.background_started > initial.background_started
            || stable.active
            || running
            || stable.unacknowledged_terminals;
        if !stable.active && !running && !stable.unacknowledged_terminals {
            return Ok(observed_activity);
        }
        let event = {
            let activity = std::pin::pin!(background_jobs.activity_after(stable.generation));
            let task = std::pin::pin!(async {
                if running || stable.unacknowledged_terminals {
                    tasks.next_event().await
                } else {
                    std::future::pending().await
                }
            });
            // A generation change wins over a task event; refresh both guards
            // on the next iteration rather than waiting on a stale snapshot.
            match select(activity, task).await {
                Either::Left((_activity, _pending)) => Either::Left(()),
                Either::Right((event, _pending)) => Either::Right(event),
            }
        };
        match event {
            Either::Left(()) => {}
            Either::Right(event) => match event {
                Some(
                    TaskEvent::Completed(snapshot, _)
                    | TaskEvent::Cancelled(snapshot)
                    | TaskEvent::Failed(snapshot, _),
                ) => {
                    background_jobs.acknowledge_terminal(&snapshot.call_id);
                }
                Some(_) => {}
                None => {
                    return Err(AcpRuntimeError::Loop(
                        "background task event stream closed before quiescence".into(),
                    ));
                }
            },
        }
    }
}

pub(super) async fn cancel_background_jobs(
    tasks: &TaskManagerHandle,
    background_jobs: &BackgroundJobs,
) {
    background_jobs.cancel_all();
    let _ = timeout(
        Duration::from_millis(100),
        background_jobs.wait_for_quiescence(),
    )
    .await;
    for task in tasks.list_running().await {
        if task.kind == agentkit_task_manager::TaskKind::Background {
            let _ = tasks.cancel(task.id).await;
        }
    }
}

pub(super) async fn close_subagents(subagents: Option<&crate::tools::subagent::Subagents>) -> bool {
    if let Some(subagents) = subagents
        && let Err(error) = subagents.shutdown().await
    {
        eprintln!("failed to close ACP subagents: {error}");
        return false;
    }
    true
}

pub(super) async fn clean_up_session<S: ModelSession>(
    runtime: &Runtime,
    session_id: &agentkit_acp::SessionId,
    driver: &mut LoopDriver<S>,
    tasks: &TaskManagerHandle,
    background_jobs: &BackgroundJobs,
) -> bool {
    let mut cleaned = true;
    cancel_background_jobs(tasks, background_jobs).await;
    for task in tasks.list_running().await {
        if let Err(error) = tasks.cancel(task.id).await {
            cleaned = false;
            eprintln!("failed to cancel ACP task for {session_id}: {error}");
        }
    }
    if tokio::time::timeout(
        Duration::from_secs(1),
        background_jobs.wait_for_quiescence(),
    )
    .await
    .is_err()
    {
        cleaned = false;
        eprintln!("ACP background cleanup timed out for {session_id}");
    }
    if let Err(error) = driver.cancel_pending_approvals().await {
        cleaned = false;
        eprintln!("failed to cancel ACP approvals for {session_id}: {error}");
    }
    if let Some(hooks) = runtime.hooks() {
        hooks
            .session_end(&session_id.to_string(), SessionEndInputOutcome::Completed)
            .await;
    }
    cleaned
}

fn record_acp_runtime_failure(
    session_id: &agentkit_acp::SessionId,
    code: &str,
    error: impl ToString,
) -> AcpRuntimeError {
    let rendered = error.to_string();
    match crate::fatal::record_runtime_error(
        &session_id.to_string(),
        crate::fatal::Surface::Acp,
        code,
    ) {
        Ok(path) => AcpRuntimeError::Loop(format!("{rendered}; fatal log: {}", path.display())),
        Err(log_error) => {
            eprintln!("could not store fatal error log for {session_id}: {log_error}");
            AcpRuntimeError::Loop(rendered)
        }
    }
}

fn record_acp_loop_failure(
    session_id: &agentkit_acp::SessionId,
    error: &LoopError,
) -> AcpRuntimeError {
    let rendered = crate::fatal::render_loop_error(error);
    match crate::fatal::record_loop_error(
        &session_id.to_string(),
        crate::fatal::Surface::Acp,
        error,
    ) {
        Ok(Some(path)) => {
            AcpRuntimeError::Loop(format!("{rendered}; fatal log: {}", path.display()))
        }
        Ok(None) => AcpRuntimeError::Loop(rendered),
        Err(log_error) => {
            eprintln!("could not store fatal error log for {session_id}: {log_error}");
            AcpRuntimeError::Loop(rendered)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn drive_runtime_prompt<S: ModelSession>(
    session_id: &agentkit_acp::SessionId,
    runtime: &Arc<Runtime>,
    integration: &AcpIntegration,
    skill_catalog: &mut skill_catalog::SkillCatalogMonitor,
    driver: &mut LoopDriver<S>,
    request: PromptRequest,
    tasks: &TaskManagerHandle,
    background_jobs: &BackgroundJobs,
    structured_completion: bool,
    output: &PromptOutput,
    adapter: Option<&SelectableAdapter>,
    activity: &activity::SessionActivity,
) -> Result<FinishReason, AcpRuntimeError> {
    let cancellation = integration.cancellation_handle(session_id)?.checkpoint();
    let structured = if structured_completion {
        let pending = settle_background_jobs(tasks, background_jobs).await?;
        if cancellation.is_cancelled() {
            return Ok(FinishReason::Cancelled);
        }
        Some(StructuredPrompt {
            tasks,
            jobs: background_jobs,
            root: runtime.base_depth() == 0,
            pending,
        })
    } else {
        None
    };
    let mut items = integration.input_port().prompt_to_items(&request)?;
    let current = skill_catalog::prepare_items(runtime, &mut items)
        .await
        .map_err(AcpRuntimeError::Loop)?;
    if cancellation.is_cancelled() {
        return Ok(FinishReason::Cancelled);
    }
    background_jobs.begin_turn();
    skill_catalog
        .submit_current(&current, items, |items| driver.submit_input(items))
        .map_err(|error| match error {
            skill_catalog::SubmitError::Catalog(error) => {
                record_acp_runtime_failure(session_id, "skill_catalog", error)
            }
            skill_catalog::SubmitError::Submit(error) => {
                record_acp_loop_failure(session_id, &error)
            }
        })?;
    drop(current);
    drive_finalized_with_cancellation(
        session_id,
        integration,
        driver,
        Some((output, tasks, background_jobs, adapter)),
        structured,
        activity,
        cancellation,
    )
    .await
}

async fn drive_unsolicited<S: ModelSession>(
    session_id: &agentkit_acp::SessionId,
    integration: &AcpIntegration,
    driver: &mut LoopDriver<S>,
    activity: &activity::SessionActivity,
) -> Result<(), AcpRuntimeError> {
    activity
        .execute(
            activity::ExecutionOrigin::Autonomous,
            drive_finalized(session_id, integration, driver, None, None, activity),
            |reason| Some(reason.clone()),
        )
        .instrument(crate::telemetry::error_spans::operation("acp_autonomous"))
        .await
        .map(|_| ())
}

#[derive(Clone, Copy)]
struct StructuredPrompt<'a> {
    tasks: &'a TaskManagerHandle,
    jobs: &'a BackgroundJobs,
    root: bool,
    // Fresh user input can defer a result already collected during preparation.
    pending: bool,
}

impl StructuredPrompt<'_> {
    async fn needs_continuation(&mut self) -> Result<bool, AcpRuntimeError> {
        let settled = settle_background_jobs(self.tasks, self.jobs).await?;
        Ok(std::mem::take(&mut self.pending) || settled)
    }
}

type PromptDrive<'a> = (
    &'a PromptOutput,
    &'a TaskManagerHandle,
    &'a BackgroundJobs,
    Option<&'a SelectableAdapter>,
);

async fn drive_finalized<S: ModelSession>(
    session_id: &agentkit_acp::SessionId,
    integration: &AcpIntegration,
    driver: &mut LoopDriver<S>,
    prompt: Option<PromptDrive<'_>>,
    structured: Option<StructuredPrompt<'_>>,
    activity: &activity::SessionActivity,
) -> Result<FinishReason, AcpRuntimeError> {
    let cancellation = integration.cancellation_handle(session_id)?.checkpoint();
    drive_finalized_with_cancellation(
        session_id,
        integration,
        driver,
        prompt,
        structured,
        activity,
        cancellation,
    )
    .await
}

async fn drive_finalized_with_cancellation<S: ModelSession>(
    session_id: &agentkit_acp::SessionId,
    integration: &AcpIntegration,
    driver: &mut LoopDriver<S>,
    prompt: Option<PromptDrive<'_>>,
    structured: Option<StructuredPrompt<'_>>,
    activity: &activity::SessionActivity,
    cancellation: agentkit_core::TurnCancellation,
) -> Result<FinishReason, AcpRuntimeError> {
    let result = drive_domain_until_pause_with_cancellation(
        session_id,
        integration,
        driver,
        prompt,
        structured,
        cancellation.clone(),
    )
    .await;
    activity::finalize(
        activity::ExecutionOutcome::new(result, cancellation.is_cancelled()),
        structured.map(|s| (s.tasks, s.jobs, s.root)),
        async {
            let projected = activity.drain_tool_projection().await;
            let delivered = integration.flush_session_updates(session_id).await;
            projected.and(delivered)
        },
        |_| Ok(()),
    )
    .await
}

async fn finish_failed_pass<S: ModelSession>(
    session_id: &agentkit_acp::SessionId,
    driver: &mut LoopDriver<S>,
    following_up: Option<&PromptOutput>,
    cancellation: &agentkit_core::TurnCancellation,
    error: AcpRuntimeError,
) -> Result<FinishReason, AcpRuntimeError> {
    let Some(output) = following_up else {
        return Err(error);
    };
    driver
        .retire_interrupted_turn()
        .await
        .map_err(|error| record_acp_loop_failure(session_id, &error))?;
    if cancellation.is_cancelled() {
        return Ok(FinishReason::Cancelled);
    }
    output.client.notify_session(SessionNotification::new(
        session_id.clone(),
        SessionUpdate::Notice(Notice::new(
            NoticeSeverity::Warning,
            format!("Persistent follow-up failed: {error}"),
        )),
    ))?;
    Err(error)
}

#[derive(Default)]
struct PromptSteps {
    assignment: crate::modes::Assignment,
    pending: Option<agentkit_loop::TurnResult>,
}

fn persistent_enabled(adapter: Option<&SelectableAdapter>) -> Result<bool, AcpRuntimeError> {
    adapter
        .map(SelectableAdapter::execution_modes)
        .transpose()
        .map(|modes| modes.is_none_or(|m| m.persistent))
        .map_err(AcpRuntimeError::Loop)
}

// commit_input appends synchronously. A retired checkpoint records the
// settled outcome without authorizing inference on a later, unrelated wake.
fn record_outcome<S: ModelSession>(
    driver: &mut LoopDriver<S>,
    marker: Item,
) -> Result<(), LoopError> {
    let controller = CancellationController::new();
    let checkpoint = controller.handle().checkpoint();
    controller.interrupt();
    driver.commit_input(vec![marker], checkpoint)
}

// None returns a completed worker boundary to the caller for steer delivery.
// Even after settlement, probe once for results queued during the last turn.
async fn prompt_step<S: ModelSession>(
    driver: &mut LoopDriver<S>,
    cancellation: &agentkit_core::TurnCancellation,
    allow_follow_up: bool,
    settle_handoff: bool,
    background: Option<(&TaskManagerHandle, &BackgroundJobs)>,
    progress: &mut PromptSteps,
) -> Result<Option<LoopStep>, LoopError> {
    let mut failed = None;
    loop {
        // Box the per-step driver future once per turn/tool step rather than
        // boxing every streamed `next_event` token, keeping ACP worker stacks
        // small in debug builds with zero per-token heap allocation.
        let step = progress
            .assignment
            .step(
                allow_follow_up,
                Box::pin(driver.next_with_cancellation(cancellation.clone())),
            )
            .await;
        if matches!(
            step,
            Ok(LoopStep::Interrupt(LoopInterrupt::AwaitingInput(_)))
        ) {
            if let Some(error) = failed {
                return Err(error);
            }
            if let Some(result) = progress.pending.take() {
                return Ok(Some(LoopStep::Finished(result)));
            }
        }
        // A real step supersedes the provisional result; an empty probe above
        // must preserve its stop reason and any Persistent reminder.
        progress.pending = None;
        let Some((tasks, jobs)) = background.filter(|_| allow_follow_up) else {
            return step.map(Some);
        };
        match step {
            Ok(LoopStep::Finished(result))
                if settle_handoff && crate::modes::is_handoff(&result) =>
            {
                progress.pending = Some(result);
                failed = None;
            }
            // Probe only for detached results; never replay the user input.
            Err(error) if failed.is_none() && progress.assignment.can_probe_detached(&error) => {
                failed = Some(error);
            }
            other => return other.map(Some),
        }
        match select(
            std::pin::pin!(cancellation.cancelled()),
            std::pin::pin!(settle_background_jobs(tasks, jobs)),
        )
        .await
        {
            Either::Left(((), _)) => return Err(LoopError::Cancelled),
            Either::Right((result, _)) => {
                result.map_err(|error| LoopError::InvalidState(error.to_string()))?;
            }
        }
        if failed.is_none() {
            return Ok(None);
        }
    }
}

async fn drive_domain_until_pause_with_cancellation<S: ModelSession>(
    session_id: &agentkit_acp::SessionId,
    integration: &AcpIntegration,
    driver: &mut LoopDriver<S>,
    prompt: Option<PromptDrive<'_>>,
    structured: Option<StructuredPrompt<'_>>,
    cancellation: agentkit_core::TurnCancellation,
) -> Result<FinishReason, AcpRuntimeError> {
    let follow_up = prompt.filter(|_| structured.is_none_or(|s| s.root));
    let mut structured = structured;
    let follow_up_output = follow_up.map(|(output, ..)| output);
    let adapter = follow_up.and_then(|(_, _, _, adapter)| adapter);
    let mut progress = PromptSteps::default();
    let mut following_up = None;
    loop {
        let step = match prompt_step(
            driver,
            &cancellation,
            follow_up_output.is_some(),
            true,
            follow_up.map(|(_, tasks, jobs, _)| (tasks, jobs)),
            &mut progress,
        )
        .await
        {
            Ok(None) => continue,
            Ok(Some(step)) => step,
            Err(LoopError::Cancelled) => {
                driver
                    .retire_interrupted_turn()
                    .await
                    .map_err(|error| record_acp_loop_failure(session_id, &error))?;
                return Ok(FinishReason::Cancelled);
            }
            Err(error) => {
                return finish_failed_pass(
                    session_id,
                    driver,
                    following_up,
                    &cancellation,
                    record_acp_loop_failure(session_id, &error),
                )
                .await;
            }
        };
        if cancellation.is_cancelled() {
            driver
                .retire_interrupted_turn()
                .await
                .map_err(|error| record_acp_loop_failure(session_id, &error))?;
            return Ok(FinishReason::Cancelled);
        }
        match step {
            LoopStep::Finished(result) => {
                if result.finish_reason == FinishReason::ToolCall {
                    continue;
                }
                if result.finish_reason == FinishReason::Error {
                    return finish_failed_pass(
                        session_id,
                        driver,
                        following_up,
                        &cancellation,
                        AcpRuntimeError::Loop("model turn failed".into()),
                    )
                    .await;
                }
                if let Some(state) = &mut structured
                    && state.needs_continuation().await?
                {
                    progress.pending = Some(result);
                    continue;
                }
                if let Some(output) = follow_up_output
                    && let Some(decision) = crate::compaction::pursuit::decision(&result)
                {
                    integration.flush_session_updates(session_id).await?;
                    if cancellation.is_cancelled() {
                        return Ok(FinishReason::Cancelled);
                    }
                    if !persistent_enabled(adapter)? {
                        return Ok(FinishReason::Completed);
                    }
                    for update in decision.parts.iter().filter_map(assistant_replay_update) {
                        output
                            .client
                            .notify_session(SessionNotification::new(session_id.clone(), update))?;
                    }
                }
                if let Some(output) = follow_up_output
                    && let Some(reminder) = progress.assignment.next_input(&result)
                {
                    if result.finish_reason == FinishReason::Completed {
                        if crate::modes::is_handoff(&result) {
                            integration.flush_session_updates(session_id).await?;
                            if cancellation.is_cancelled() {
                                return Ok(FinishReason::Cancelled);
                            }
                            if !persistent_enabled(adapter)? {
                                record_outcome(driver, reminder)
                                    .map_err(|error| record_acp_loop_failure(session_id, &error))?;
                                return Ok(FinishReason::Completed);
                            }
                        }
                        progress.assignment = Default::default();
                        following_up = Some(output);
                        output.separate.store(true, Ordering::Release);
                    }
                    if cancellation.is_cancelled() {
                        return Ok(FinishReason::Cancelled);
                    }
                    if let Err(error) = driver.commit_input(vec![reminder], cancellation.clone()) {
                        if matches!(error, LoopError::Cancelled) {
                            return Ok(FinishReason::Cancelled);
                        }
                        return finish_failed_pass(
                            session_id,
                            driver,
                            following_up,
                            &cancellation,
                            record_acp_loop_failure(session_id, &error),
                        )
                        .await;
                    }
                    continue;
                }
                return Ok(result.finish_reason);
            }
            LoopStep::Interrupt(LoopInterrupt::AwaitingInput(_)) => {
                if let Some(state) = &mut structured
                    && state.needs_continuation().await?
                {
                    continue;
                }
                return Ok(FinishReason::Completed);
            }
            LoopStep::Interrupt(LoopInterrupt::AfterToolResult(_)) => continue,
            LoopStep::Interrupt(LoopInterrupt::ApprovalRequest(pending)) => {
                let decision = integration
                    .resolve_approval(session_id, pending.request.clone())
                    .await?;
                let decision = decision.to_agentkit_decision().ok_or_else(|| {
                    AcpRuntimeError::Unsupported(
                        "patched approval is not supported by Kit ACP".into(),
                    )
                })?;
                match pending.request.call_id {
                    Some(call_id) => driver.resolve_approval_for(call_id, decision),
                    None => driver.resolve_approval(decision),
                }
                .map_err(|error| AcpRuntimeError::Loop(error.to_string()))?;
            }
        }
    }
}

/// The SDK can retain its outgoing task after input EOF. Observe EOF ourselves
/// so the serve supervisor can stop HTTP and perform final storage recovery.
async fn connect_stdio(component: impl ConnectTo<Client>) -> Result<(), AcpRuntimeError> {
    use std::io::{BufRead as _, Write as _};
    // A dedicated OS thread does not hold Tokio runtime teardown hostage if a
    // termination signal arrives while stdin is idle.
    let (send, receive) = tokio::sync::mpsc::channel(16);
    std::thread::Builder::new()
        .name("kit-acp-stdin".into())
        .spawn(move || {
            for line in std::io::stdin().lock().lines() {
                if send.blocking_send(line).is_err() {
                    break;
                }
            }
        })
        .map_err(|error| AcpRuntimeError::Sdk(error.to_string()))?;
    let eof = tokio_util::sync::CancellationToken::new();
    let incoming =
        futures_util::stream::unfold((receive, eof.clone()), async |(mut receive, eof)| {
            match receive.recv().await {
                Some(line) => Some((line, (receive, eof))),
                None => {
                    eof.cancel();
                    None
                }
            }
        });
    const MAX_BATCH_FRAMES: usize = 64;
    const MAX_BATCH_BYTES: usize = 64 * 1024;
    const BASE_BATCH_CAPACITY: usize = 4096;

    enum Outgoing {
        Line(String),
        Flush(tokio::sync::oneshot::Sender<std::io::Result<()>>),
    }

    let (send, mut receive) = tokio::sync::mpsc::channel::<Outgoing>(64);
    let flush_tx = send.clone();
    // Leaf mutex written once by the stdout thread immediately before exiting
    // on write error, and read only after the channel closes.
    let write_error = Arc::new(std::sync::Mutex::new(None::<std::io::Error>));
    let thread_error = Arc::clone(&write_error);
    let (failed_tx, failed_rx) = tokio::sync::oneshot::channel::<std::io::Error>();
    std::thread::Builder::new()
        .name("kit-acp-stdout".into())
        .spawn(move || {
            let mut failed_tx = Some(failed_tx);
            let mut batch = Vec::with_capacity(BASE_BATCH_CAPACITY);
            while let Some(first) = receive.blocking_recv() {
                batch.clear();
                let mut frames = 0usize;
                let mut pending_flush = None;
                match first {
                    Outgoing::Line(line) => {
                        batch.extend_from_slice(line.as_bytes());
                        batch.push(b'\n');
                        frames = 1;
                    }
                    Outgoing::Flush(reply) => {
                        pending_flush = Some(reply);
                    }
                }
                if pending_flush.is_none() {
                    while frames < MAX_BATCH_FRAMES && batch.len() < MAX_BATCH_BYTES {
                        match receive.try_recv() {
                            Ok(Outgoing::Line(line)) => {
                                batch.extend_from_slice(line.as_bytes());
                                batch.push(b'\n');
                                frames += 1;
                            }
                            Ok(Outgoing::Flush(reply)) => {
                                pending_flush = Some(reply);
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                }
                let result = if batch.is_empty() {
                    Ok(())
                } else {
                    let mut stdout = std::io::stdout().lock();
                    stdout.write_all(&batch).and_then(|()| stdout.flush())
                };
                if batch.capacity() > MAX_BATCH_BYTES {
                    batch.clear();
                    batch.shrink_to(BASE_BATCH_CAPACITY);
                }
                match result {
                    Ok(()) => {
                        if let Some(reply) = pending_flush {
                            let _ = reply.send(Ok(()));
                        }
                    }
                    Err(err) => {
                        let kind = err.kind();
                        let message = err.to_string();
                        if let Some(reply) = pending_flush {
                            let _ = reply.send(Err(std::io::Error::new(kind, message.clone())));
                        }
                        if let Ok(mut guard) = thread_error.lock() {
                            *guard = Some(std::io::Error::new(kind, message));
                        }
                        if let Some(tx) = failed_tx.take() {
                            let _ = tx.send(err);
                        }
                        break;
                    }
                }
            }
        })
        .map_err(|error| AcpRuntimeError::Sdk(error.to_string()))?;
    let outgoing = futures_util::sink::unfold(
        (send, Arc::clone(&write_error)),
        async |(send, write_error), line: String| {
            if send.send(Outgoing::Line(line)).await.is_err() {
                let err = write_error
                    .lock()
                    .ok()
                    .and_then(|mut guard| guard.take())
                    .unwrap_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            "ACP stdout writer closed",
                        )
                    });
                return Err(err);
            }
            Ok::<_, std::io::Error>((send, write_error))
        },
    );
    let transport = agent_client_protocol::Lines::new(Box::pin(outgoing), Box::pin(incoming));
    enum StdioOutcome {
        Connection(Result<(), agent_client_protocol::Error>),
        Eof,
        WriteError(std::io::Error),
    }
    // On a tie, report the connection outcome before EOF, and surface async
    // stdout write failures even when stdin stays open with no further sends.
    let outcome = {
        let connection = std::pin::pin!(component.connect_to(transport));
        let eof = std::pin::pin!(eof.cancelled());
        let writer_failed = std::pin::pin!(async {
            match failed_rx.await {
                Ok(err) => err,
                Err(_) => std::future::pending().await,
            }
        });
        match select(connection, select(writer_failed, eof)).await {
            Either::Left((result, _pending)) => StdioOutcome::Connection(result),
            Either::Right((Either::Left((err, _)), _)) => StdioOutcome::WriteError(err),
            Either::Right((Either::Right(((), _)), _)) => StdioOutcome::Eof,
        }
    };
    let take_writer_error = || {
        write_error
            .lock()
            .ok()
            .and_then(|mut guard| guard.take())
            .map(|error| AcpRuntimeError::Sdk(error.to_string()))
    };
    let flush_stdout = async |flush_tx: tokio::sync::mpsc::Sender<Outgoing>| {
        let (reply, flushed) = tokio::sync::oneshot::channel();
        if flush_tx.send(Outgoing::Flush(reply)).await.is_err() {
            return match take_writer_error() {
                Some(err) => Err(err),
                None => Err(AcpRuntimeError::Sdk("ACP stdout writer closed".into())),
            };
        }
        drop(flush_tx);
        match flushed.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(AcpRuntimeError::Sdk(error.to_string())),
            Err(_) => match take_writer_error() {
                Some(err) => Err(err),
                None => Err(AcpRuntimeError::Sdk("ACP stdout writer closed".into())),
            },
        }
    };
    match outcome {
        StdioOutcome::Connection(Ok(())) | StdioOutcome::Eof => flush_stdout(flush_tx).await,
        StdioOutcome::Connection(Err(error)) => {
            drop(flush_tx);
            Err(AcpRuntimeError::Sdk(error.to_string()))
        }
        StdioOutcome::WriteError(error) => {
            drop(flush_tx);
            Err(AcpRuntimeError::Sdk(error.to_string()))
        }
    }
}

pub async fn serve(runtime: Arc<Runtime>) -> Result<(), AcpRuntimeError> {
    serve_with_registry(runtime, SessionRegistry::new()).await
}

pub async fn serve_with_registry(
    runtime: Arc<Runtime>,
    registry: SessionRegistry,
) -> Result<(), AcpRuntimeError> {
    let component = component(runtime, registry.clone())?;
    let shutdown = crate::resilient_fs::shutdown_token();
    let result = {
        let connection = std::pin::pin!(connect_stdio(component));
        let shutdown = std::pin::pin!(shutdown.cancelled());
        // Deterministically prefer the connection outcome on a tie, one of the
        // former unbiased race's allowed outcomes. Drop it before registry cleanup.
        match select(connection, shutdown).await {
            Either::Left((result, _pending)) => result,
            Either::Right(((), _pending)) => Ok(()),
        }
    };
    registry.shutdown().await;
    result
}

// The HTTP SDK requires an infallible factory. Carry construction failure to
// its fallible connection boundary instead of panicking or sharing a server's
// integration binding map between connections.
struct HttpConnection(Result<agent_client_protocol::AgentProtocolRouter, AcpRuntimeError>);

impl ConnectTo<Client> for HttpConnection {
    async fn connect_to(
        self,
        client: impl ConnectTo<agent_client_protocol::Agent>,
    ) -> Result<(), agent_client_protocol::Error> {
        self.0.map_err(sdk_error)?.connect_to(client).await
    }
}

pub(crate) fn http_router(
    runtime: Arc<Runtime>,
    registry: SessionRegistry,
    cors: agent_client_protocol_http::CorsOptions,
    health_endpoint: bool,
) -> axum::Router {
    agent_client_protocol_http::AcpHttpServer::new(move || {
        HttpConnection(component(Arc::clone(&runtime), registry.clone()).map(|v1| {
            agent_client_protocol::Agent
                .protocol_router()
                .with_v1(v1)
                .with_v2(v2::component(Arc::clone(&runtime), registry.clone()))
        }))
    })
    .with_options(
        agent_client_protocol_http::ServerOptions::default()
            .with_cors(cors)
            .with_health_endpoint(health_endpoint),
    )
    .into_router()
}

fn component(
    runtime: Arc<Runtime>,
    registry: SessionRegistry,
) -> Result<impl ConnectTo<agent_client_protocol::Client>, AcpRuntimeError> {
    let integration = AcpIntegration::builder()
        .name("kit")
        .approval_resolver(AutoDenyResolver)
        .build()?;
    let state = Arc::new(Server::new(runtime, integration, registry));
    Ok(agent_client_protocol::Agent
        .v1()
        .name("kit")
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                let storage_epoch = Arc::new(AtomicU64::new(0));
                async move |request: InitializeRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());
                    let storage_state =
                        request
                            .client_capabilities
                            .meta
                            .as_ref()
                            .is_some_and(|meta| {
                                meta.contains_key(crate::events::STORAGE_STATE_CAPABILITY)
                            });
                    async { responder.respond(state.initialize(request).await) }
                        .instrument(span)
                        .await?;
                    let current = storage_epoch.fetch_add(1, Ordering::AcqRel) + 1;
                    if storage_state {
                        let connection = cx.clone();
                        let epoch = Arc::clone(&storage_epoch);
                        cx.spawn(async move {
                            storage_feed(epoch, current, |state| {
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
                async move |request: AuthenticateRequest, responder, _cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());
                    async { responder.respond_with_result(state.authenticate(request)) }
                        .instrument(span)
                        .await
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |_request: LogoutRequest, responder, cx| {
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
                async move |request: NewSessionRequest, responder, cx| {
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
                                Err(error) => responder.respond_with_result(Err(sdk_error(error))),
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
                async move |request: LoadSessionRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());

                    let state = Arc::clone(&state);
                    let connection = cx.clone();
                    cx.spawn(
                        async move {
                            match state.load_session(request, connection.clone()).await {
                                Ok(prepared) => {
                                    for notification in prepared.replay {
                                        connection.send_notification(notification)?;
                                    }
                                    responder.respond(prepared.response)?;
                                    // Once success is reported, retain and activate the session even
                                    // if the optional post-response command update cannot be sent.
                                    let _ = prepared.activation.send(());
                                    Ok(())
                                }
                                Err(error) => responder.respond_with_result(Err(sdk_error(error))),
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
                async move |request: ForkSessionRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());

                    let state = Arc::clone(&state);
                    let connection = cx.clone();
                    cx.spawn(
                        async move {
                            match state.fork_session(request, connection.clone()).await {
                                Ok(prepared) => {
                                    prepared.submit(|response| {
                                        responder.respond_with_result(response)
                                    })?;
                                    Ok(())
                                }
                                Err(error) => responder.respond_with_result(Err(sdk_error(error))),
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
                async move |request: ListSessionsRequest, responder, cx| {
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
                async move |request: PromptRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());

                    let state = Arc::clone(&state);
                    cx.spawn(
                        async move {
                            responder
                                .respond_with_result(state.prompt(request).await.map_err(sdk_error))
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
                async move |request: SetSessionConfigOptionRequest, responder, cx| {
                    let span = crate::telemetry::incoming::span(request.meta.as_ref());

                    let state = Arc::clone(&state);
                    let connection = cx.clone();
                    let session_id = request.session_id.clone();
                    cx.spawn(
                        async move {
                            // Use the responder's SDK queue directly. The observer
                            // bridge drains asynchronously and can lag a later reply.
                            state.dispatch_config(request, Box::new(move |result| {
                                if let Ok(response) = &result {
                                    let update = agentkit_acp::ConfigOptionUpdate::new(
                                        response.config_options.clone(),
                                    );
                                    let notification = SessionNotification::new(
                                        session_id, SessionUpdate::ConfigOptionUpdate(update),
                                    );
                                    if let Err(error) = connection.send_notification(notification) {
                                        tracing::debug!(%error, "failed to queue ACP config options update");
                                    }
                                }
                                if let Err(error) = responder.respond_with_result(result) {
                                    tracing::debug!(%error, "failed to queue ACP config response");
                                }
                            })).await;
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
                async move |request: SteerSubagentRequest, responder, cx| {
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
                async move |request: CancelBackgroundRequest, responder, cx| {
                    let state = Arc::clone(&state);
                    cx.spawn(async move {
                        responder.respond_with_result(
                            state.cancel_background(request).await.map_err(sdk_error),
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
                async move |notification: CancelNotification, _cx| {
                    state.cancel(notification).await.map_err(sdk_error)?;
                    Ok(Handled::Yes)
                }
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            {
                let state = Arc::clone(&state);
                async move |request: DeleteSessionRequest, responder, cx| {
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
                async move |request: CloseSessionRequest, responder, cx| {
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
        ))
}

fn fork_parent_context(
    meta: Option<&serde_json::Map<String, serde_json::Value>>,
) -> Option<(String, String)> {
    let meta = meta?;
    let id = meta.get(FORK_PARENT_ID_META)?.as_str()?;
    let name = meta.get(FORK_PARENT_NAME_META)?.as_str()?;
    crate::session::validate_id(id).ok()?;
    if name.is_empty()
        || name.len() > 32
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_graphic() || byte == b' ')
    {
        return None;
    }
    Some((id.into(), name.into()))
}

fn capabilities(logout_authentication: bool) -> agentkit_acp::AgentCapabilities {
    let capabilities = agentkit_acp::AgentCapabilities::new()
        .meta(Map::from_iter([
            ("kit/subagent/steer".into(), serde_json::json!({})),
            (
                crate::events::STORAGE_STATE_CAPABILITY.into(),
                Value::Object(Map::from_iter([(
                    "method".into(),
                    Value::String(crate::events::STORAGE_STATE_METHOD.into()),
                )])),
            ),
        ]))
        .load_session(true)
        .mcp_capabilities(agentkit_acp::McpCapabilities::new().http(true))
        .prompt_capabilities(
            PromptCapabilities::new()
                .image(true)
                .audio(true)
                .embedded_context(true),
        )
        .session_capabilities(
            SessionCapabilities::new()
                .list(SessionListCapabilities::new())
                .fork(SessionForkCapabilities::new())
                .additional_directories(SessionAdditionalDirectoriesCapabilities::new())
                .close(SessionCloseCapabilities::new())
                .delete(SessionDeleteCapabilities::new()),
        );
    if logout_authentication {
        capabilities.auth(AgentAuthCapabilities::new().logout(LogoutCapabilities::new()))
    } else {
        capabilities
    }
}

fn separate_follow_up(update: &mut SessionUpdate, separate: &AtomicBool) {
    if let SessionUpdate::AgentMessageChunk(chunk) = update
        && let ContentBlock::Text(text) = &mut chunk.content
        && !text.text.is_empty()
        && separate.swap(false, Ordering::AcqRel)
    {
        text.text.insert_str(0, "\n\n");
    }
}

async fn drain_client_messages(
    mut messages: mpsc::UnboundedReceiver<AcpClientMessage>,
    connection: ConnectionTo<Client>,
    separate: Arc<AtomicBool>,
) {
    let mut failed = false;
    while let Some(message) = messages.recv().await {
        match message {
            AcpClientMessage::SessionNotification(mut notification) => {
                separate_follow_up(&mut notification.update, &separate);
                // The local client queue can accept an update just before the
                // SDK connection closes. Retain only redacted hook guidance.
                let hook = match &notification.update {
                    SessionUpdate::Notice(notice)
                        if notice
                            .meta
                            .as_ref()
                            .and_then(|meta| meta.get("kit/hookFailure"))
                            .and_then(serde_json::Value::as_bool)
                            == Some(true) =>
                    {
                        Some(notice.clone())
                    }
                    _ => None,
                };
                if connection.send_notification(notification).is_err() {
                    failed = true;
                    if let Some(notice) = hook {
                        use crate::ahp::messages::{Level, fallback};
                        let level = if notice.severity == NoticeSeverity::Error {
                            Level::Error
                        } else {
                            Level::Warning
                        };
                        fallback(
                            level,
                            &format!(
                                "{}\n{}",
                                notice.title,
                                notice.description.unwrap_or_default()
                            ),
                        );
                    }
                }
            }
            AcpClientMessage::Flush { response } => {
                // A silent follow-up must not affect the next prompt.
                separate.store(false, Ordering::Release);
                if !failed {
                    let _ = response.send(());
                }
            }
            AcpClientMessage::PermissionRequest { request, response } => {
                let connection = connection.clone();
                tokio::spawn(async move {
                    let result = connection
                        .send_request(request)
                        .block_task()
                        .await
                        .map_err(|error| AcpRuntimeError::Sdk(error.to_string()));
                    let _ = response.send(result);
                });
            }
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
pub(crate) mod test_support {
    use super::*;

    /// Exercises the notification envelope over a real ACP connection using
    /// the child's live runtime-owned stream replay.
    pub(crate) async fn assert_stream_route(manager: crate::tools::Subagents, child: String) {
        let mut rx = manager.subscribe_updates("parent".into(), true);
        let mut updates = Vec::new();
        while let Ok((owner, update)) = rx.try_recv() {
            if owner == child {
                updates.push(update);
            }
        }
        assert!(!updates.is_empty());
        let (agent_transport, client_transport) = agent_client_protocol::Channel::duplex();
        let (received, mut notifications) = mpsc::unbounded_channel();
        let client = agent_client_protocol::Client.v1().on_receive_notification(
            async move |update: SessionNotification, _cx| {
                received.send(update).unwrap();
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        );
        let client_task = tokio::spawn(client.connect_to(client_transport));
        agent_client_protocol::Agent
            .v1()
            .connect_with(agent_transport, async move |connection| {
                connection.send_notification(SessionNotification::new(
                    "parent",
                    SessionUpdate::SubagentUpdate(agent_client_protocol::v1::schema::SubagentUpdate::new(child.clone())),
                ))?;
                for update in updates {
                    if let Some(update) = subagents::v1_update(update) {
                        connection.send_notification(SessionNotification::new(child.clone(), update))?;
                    }
                }
                let association = notifications.recv().await.unwrap();
                assert!(matches!(association.update, SessionUpdate::SubagentUpdate(update) if update.session_id.to_string() == child));
                let content = notifications.recv().await.unwrap();
                assert_eq!(content.session_id.to_string(), child);
                Ok(())
            })
            .await
            .unwrap();
        client_task.abort();
        let _ = client_task.await;
    }

    impl SessionRegistry {
        pub(super) async fn reset_authentication(&self) -> bool {
            self.reset_authentication_with(async {}).await.0
        }

        pub(super) async fn shutdown_with_timeout(&self, limit: Duration) {
            self.close_sessions_with_timeout(limit, false, || async {})
                .await;
        }
    }
}

#[cfg(test)]
async fn request_persistence<R: Send + 'static>(
    sender: mpsc::Sender<PersistenceChange<R>>,
    enabled: bool,
) -> Result<R, agent_client_protocol::Error> {
    let (tx, rx) = oneshot::channel();
    sender
        .send(PersistenceChange {
            enabled,
            reply: Box::new(move |result| {
                let _ = tx.send(result);
            }),
        })
        .await
        .map_err(|_| sdk_error(AcpRuntimeError::ClientClosed))?;
    rx.await
        .map_err(|_| sdk_error(AcpRuntimeError::ClientClosed))?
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
pub(super) mod tests {
    use std::{
        collections::VecDeque,
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    use agent_client_protocol::{Channel, schema::ProtocolVersion};
    use agentkit_core::{
        DataRef, Delta, Item, ItemKind, Modality, Part, PartId, PartKind, ToolCallId, ToolCallPart,
        ToolOutput, ToolResultPart, TurnCancellation,
    };
    use agentkit_loop::{
        Agent, LoopError, ModelAdapter, ModelTurn, ModelTurnEvent, ModelTurnResult, SessionConfig,
        TurnRequest,
    };
    use agentkit_task_manager::{
        AsyncTaskManager, RoutingDecision, TaskLaunchRequest, TaskManager, TaskStartContext,
    };
    use agentkit_tools_core::{
        AllowAllPermissions, BasicToolExecutor, OwnedToolContext, Tool, ToolAnnotations,
        ToolContext, ToolExecutor, ToolName, ToolRegistry, ToolRequest, ToolResult, ToolSource,
        ToolSpec,
    };
    use async_trait::async_trait;
    use tokio::{
        sync::Notify,
        time::{Duration, timeout},
    };

    use super::*;
    use agentkit_acp::StopReason;

    pub(super) async fn serve_transport(
        runtime: Arc<Runtime>,
        transport: impl ConnectTo<agent_client_protocol::Agent> + 'static,
    ) -> Result<(), AcpRuntimeError> {
        let registry = SessionRegistry::new();
        let result = component(runtime, registry.clone())?
            .connect_to(transport)
            .await
            .map_err(|error| AcpRuntimeError::Sdk(error.to_string()));
        registry.shutdown().await;
        result
    }

    fn test_activity(
        id: agentkit_acp::SessionId,
        tx: mpsc::UnboundedSender<TurnStateNotification>,
    ) -> activity::SessionActivity {
        legacy_activity(id, move |state| {
            tx.send(state).map_err(|_| AcpRuntimeError::ClientClosed)
        })
    }

    #[test]
    fn rejected_fork_deferral_releases_configured_new_and_load_claims() {
        for load in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let runtime = Runtime::with_session(
                root.path(),
                "gpt-5.4",
                crate::runtime::SessionRequest {
                    id: "selected".into(),
                    resume: false,
                    force: false,
                },
            )
            .unwrap();
            let claim = if load {
                runtime.claim_session_load("selected").unwrap()
            } else {
                runtime.claim_session().unwrap()
            };
            assert!(claim.is_configured());
            assert!(claim.defer_fork_commit().is_err());
            let retry = runtime.claim_session().unwrap();
            assert_eq!(retry.id(), "selected");
            assert!(retry.is_configured());
            assert!(crate::session::load(root.path(), "selected").is_err());
        }
    }

    #[test]
    fn invalid_runtime_telemetry_is_rejected_before_shared_runtime_reconfiguration() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let invalid = crate::telemetry::Settings {
            message_content_max_messages: 0,
            ..Default::default()
        };
        let error = Runtime::with_telemetry(runtime.clone(), invalid)
            .err()
            .unwrap();
        assert!(error.contains("otel_message_content_max_messages"));
        // Rejection leaves the original runtime privately owned and configurable.
        let runtime = Runtime::with_telemetry(runtime, Default::default()).unwrap();
        assert_eq!(runtime.base_depth(), 0);
    }

    #[test]
    fn unopened_fork_cannot_transfer_cleanup_ownership() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let claim = runtime.claim_session_fork().unwrap();
        let id = claim.id().to_owned();
        assert!(claim.defer_fork_commit().is_err());
        assert!(crate::session::load(root.path(), &id).is_err());
        let next = runtime.claim_session_fork().unwrap();
        assert_ne!(next.id(), id);
        assert!(next.is_fork());
    }

    impl Server {
        async fn set_config(
            &self,
            request: SetSessionConfigOptionRequest,
        ) -> Result<SetSessionConfigOptionResponse, agent_client_protocol::Error> {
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
    async fn http_connection_propagates_integration_construction_failure() {
        let failure = AcpIntegration::builder().build().err().unwrap();
        let expected = sdk_error(AcpRuntimeError::MissingField("name"));
        let actual = HttpConnection(Err(failure))
            .connect_to(agent_client_protocol::Client.v1())
            .await
            .unwrap_err();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn lifecycle_transport_orders_running_partial_content_and_error_idle() {
        let (client_transport, agent_transport) = Channel::duplex();
        let (events, mut received) = mpsc::unbounded_channel();
        let content_events = events.clone();
        let client = tokio::spawn(async move {
            agent_client_protocol::Client
                .v1()
                .on_receive_notification(
                    async move |state: TurnStateNotification, _cx| {
                        events
                            .send(if state.active { "running" } else { "idle" })
                            .unwrap();
                        if !state.active {
                            assert!(state.error.is_some());
                        }
                        Ok(())
                    },
                    agent_client_protocol::on_receive_notification!(),
                )
                .on_receive_notification(
                    async move |_content: SessionNotification, _cx| {
                        content_events.send("content").unwrap();
                        Ok(())
                    },
                    agent_client_protocol::on_receive_notification!(),
                )
                .connect_to(client_transport)
                .await
        });
        agent_client_protocol::Agent
            .v1()
            .connect_with(agent_transport, async move |connection| {
                let id = agentkit_acp::SessionId::new("ordered");
                let lifecycle_connection = connection.clone();
                let activity = legacy_activity(id.clone(), move |state| {
                    lifecycle_connection
                        .send_notification(state)
                        .map_err(|error| AcpRuntimeError::Sdk(error.to_string()))
                });
                let (content, messages) = AcpClientHandle::channel();
                let result = activity
                    .execute(
                        activity::ExecutionOrigin::Autonomous,
                        async {
                            activity.observe(&AgentEvent::TurnStarted {
                                session_id: AgentkitSessionId::new("ordered"),
                                turn_id: agentkit_core::TurnId::new("first"),
                            });
                            content.notify_session(SessionNotification::new(
                                id,
                                SessionUpdate::AgentMessageChunk(ContentChunk::new(
                                    ContentBlock::Text(TextContent::new("partial")),
                                )),
                            ))?;
                            // Deliberately delay the content drain. Idle must await it,
                            // including when the operation fails after partial output.
                            tokio::spawn(drain_client_messages(
                                messages,
                                connection.clone(),
                                Arc::default(),
                            ));
                            activity::finalize(
                                activity::ExecutionOutcome::new(
                                    Err(AcpRuntimeError::Loop("approval failed".into())),
                                    false,
                                ),
                                None,
                                content.flush(),
                                |_| Ok(()),
                            )
                            .await
                        },
                        |reason| Some(reason.clone()),
                    )
                    .await;
                assert!(result.is_err());
                for expected in ["running", "content", "idle"] {
                    assert_eq!(
                        timeout(Duration::from_secs(2), received.recv())
                            .await
                            .unwrap(),
                        Some(expected)
                    );
                }
                Ok(())
            })
            .await
            .unwrap();
        client.abort();
    }

    #[test]
    fn terminal_auth_methods_require_client_support() {
        assert!(
            terminal_auth_methods(&agentkit_acp::ClientCapabilities::new(), |_| true).is_empty()
        );

        let capabilities = agentkit_acp::ClientCapabilities::new()
            .auth(agentkit_acp::AuthCapabilities::new().terminal(true));
        assert!(terminal_auth_methods(&capabilities, |_| false).is_empty());
        let methods = terminal_auth_methods(&capabilities, |_| true);
        assert_eq!(methods.len(), 5);
        assert!(matches!(
            &methods[0],
            AuthMethod::Terminal(method)
                if method.id.0.as_ref() == "openai"
                    && method.args == ["--terminal-auth-login", "openai"]
        ));
        assert!(matches!(
            &methods[1],
            AuthMethod::Terminal(method)
                if method.id.0.as_ref() == "openrouter"
                    && method.args == ["--terminal-auth-login", "openrouter"]
        ));
        assert!(matches!(
            &methods[2],
            AuthMethod::Terminal(method)
                if method.id.0.as_ref() == "speakeasy"
                    && method.args == ["--terminal-auth-login", "speakeasy"]
        ));

        let methods = terminal_auth_methods(&capabilities, |provider| {
            provider != ProviderKind::OpenRouter
        });
        let method_ids = methods
            .iter()
            .map(|method| match method {
                AuthMethod::Terminal(method) => method.id.0.as_ref(),
                _ => unreachable!("only terminal methods are advertised"),
            })
            .collect::<Vec<_>>();
        assert_eq!(method_ids, ["openai", "speakeasy", "anthropic", "gemini"]);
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
    }

    #[test]
    fn v1_logout_capability_is_independent_from_terminal_authentication_methods() {
        let client = agentkit_acp::ClientCapabilities::new()
            .auth(agentkit_acp::AuthCapabilities::new().terminal(true));

        assert!(capabilities(false).auth.logout.is_none());
        assert!(
            !terminal_auth_methods(&client, |provider| { provider != ProviderKind::OpenRouter })
                .is_empty()
        );
    }

    #[tokio::test]
    async fn v1_subagent_capabilities_reset_on_initialize_and_new_connections() {
        let root = tempfile::tempdir().unwrap();
        let create_server = || {
            Server::new(
                Runtime::new(root.path(), "gpt-5.4").unwrap(),
                AcpIntegration::builder()
                    .name("subagent-test")
                    .approval_resolver(AutoDenyResolver)
                    .build()
                    .unwrap(),
                SessionRegistry::new(),
            )
        };
        let server = create_server();
        assert!(!server.subagent_updates.load(Ordering::Acquire));
        for (capabilities, supported) in [
            (json!({"subagents": {}}), true),
            (json!({"subagents": null}), false),
            (json!({"subagents": {}}), true),
            (json!({}), false),
        ] {
            let request = serde_json::from_value(json!({
                "protocolVersion":1, "clientCapabilities": capabilities,
            }))
            .unwrap();
            server.initialize(request).await;
            assert_eq!(server.subagent_updates.load(Ordering::Acquire), supported);
        }
        assert!(!create_server().subagent_updates.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn v1_retry_notice_capabilities_reset_on_initialize_and_new_connections() {
        let root = tempfile::tempdir().unwrap();
        let create_server = || {
            Server::new(
                Runtime::new(root.path(), "gpt-5.4").unwrap(),
                AcpIntegration::builder()
                    .name("retry-capability-test")
                    .approval_resolver(AutoDenyResolver)
                    .build()
                    .unwrap(),
                SessionRegistry::new(),
            )
        };
        let server = create_server();
        assert!(!server.notices_supported.load(Ordering::Acquire));
        for (capabilities, supported) in [
            (json!({"session":{"notices":{}}}), true),
            (json!({"session":{"notices":null}}), false),
            (json!({"session":{"notices":{}}}), true),
            (json!({"session":{}}), false),
            (json!({"session":{"notices":{}}}), true),
            (json!({}), false),
        ] {
            server
                .initialize(
                    serde_json::from_value(
                        json!({"protocolVersion":1,"clientCapabilities":capabilities}),
                    )
                    .unwrap(),
                )
                .await;
            assert_eq!(server.notices_supported.load(Ordering::Acquire), supported);
        }
        assert!(!create_server().notices_supported.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn v1_compaction_capabilities_reset_on_initialize_and_new_connections() {
        let root = tempfile::tempdir().unwrap();
        let create_server = || {
            Server::new(
                Runtime::new(root.path(), "gpt-5.4").unwrap(),
                AcpIntegration::builder()
                    .name("compaction-test")
                    .approval_resolver(AutoDenyResolver)
                    .build()
                    .unwrap(),
                SessionRegistry::new(),
            )
        };
        let server = create_server();
        assert!(!server.compaction_updates.load(Ordering::Acquire));
        for (capabilities, supported) in [
            (json!({"session": {"compaction": {}}}), true),
            (json!({"session": {"compaction": null}}), false),
            (json!({"session": {"compaction": {}}}), true),
            (json!({}), false),
        ] {
            let request = serde_json::from_value(json!({
                "protocolVersion":1, "clientCapabilities": capabilities,
            }))
            .unwrap();
            server.initialize(request).await;
            assert_eq!(server.compaction_updates.load(Ordering::Acquire), supported);
        }
        assert!(!create_server().compaction_updates.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn v1_form_capabilities_reset_on_initialize_and_new_connections() {
        let root = tempfile::tempdir().unwrap();
        let create_server = || {
            Server::new(
                Runtime::new(root.path(), "gpt-5.4").unwrap(),
                AcpIntegration::builder()
                    .name("form-test")
                    .approval_resolver(AutoDenyResolver)
                    .build()
                    .unwrap(),
                SessionRegistry::new(),
            )
        };
        let server = create_server();
        assert!(!server.form_elicitation.load(Ordering::Acquire));
        for (capabilities, supported) in [
            (json!({"elicitation": {"form": {}}}), true),
            (json!({"elicitation": {"url": {}}}), false),
            (json!({"elicitation": {"form": {}}}), true),
            (json!({}), false),
        ] {
            let request = serde_json::from_value(json!({
                "protocolVersion":1, "clientCapabilities": capabilities,
            }))
            .unwrap();
            server.initialize(request).await;
            assert_eq!(server.form_elicitation.load(Ordering::Acquire), supported);
        }
        assert!(!create_server().form_elicitation.load(Ordering::Acquire));
    }

    #[test]
    fn v1_authentication_errors_and_terminal_login_use_protocol_codes() {
        let error = sdk_error(AcpRuntimeError::Loop(
            "speakeasy_auth_required: run `kit auth login speakeasy`".into(),
        ));
        assert_eq!(error.code, agent_client_protocol::ErrorCode::AUTH_REQUIRED);

        let root = tempfile::tempdir().unwrap();
        let server = Server::new(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            AcpIntegration::builder()
                .name("auth-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap(),
            SessionRegistry::new(),
        );
        for method_id in ["openai", "unknown"] {
            let error = server
                .authenticate(AuthenticateRequest::new(method_id))
                .unwrap_err();
            assert_eq!(error.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);
            assert_eq!(error.data.unwrap()["methodId"], method_id);
        }
    }

    #[tokio::test]
    async fn failed_partial_logout_still_resets_active_sessions() {
        let root = tempfile::tempdir().unwrap();
        let credentials = tempfile::tempdir().unwrap();
        let storage =
            crate::credentials::CredentialStorage::Filesystem(credentials.path().to_path_buf());
        storage.make_entry_undeletable_for_test("openrouter", "default");
        storage
            .entry("speakeasy", "default")
            .save(b"removed")
            .unwrap();
        let mut runtime = Runtime::new_with_provider_and_credentials(
            root.path(),
            "gpt-5.4",
            crate::ProviderKind::OpenAiSubscription,
            storage.clone(),
        )
        .unwrap();
        Arc::get_mut(&mut runtime)
            .unwrap()
            .set_ambient_openrouter_api_key_for_test(false);
        let registry = SessionRegistry::new();
        let server = logout_test_server(runtime, registry.clone());
        let (_commands, closed) = register_close_tracking_session(&server, &registry);

        let error = server.logout().await.unwrap_err();

        assert!(
            error
                .to_string()
                .contains("could not remove OpenRouter credentials")
        );
        assert!(closed.load(Ordering::SeqCst));
        assert!(
            storage
                .entry("speakeasy", "default")
                .load()
                .unwrap()
                .is_none()
        );
        assert!(registry.begin_attachment().is_ok());
    }

    #[tokio::test]
    async fn unsupported_logout_preserves_active_sessions() {
        let root = tempfile::tempdir().unwrap();
        let credentials = tempfile::tempdir().unwrap();
        let runtime = Runtime::new_with_provider_credentials_effort_and_openrouter_key(
            root.path(),
            "openrouter:test",
            crate::ProviderKind::OpenRouter,
            crate::credentials::CredentialStorage::Filesystem(credentials.path().to_path_buf()),
            None,
            Some(crate::provider::OpenRouterApiKey::new("explicit")),
        )
        .unwrap();
        let registry = SessionRegistry::new();
        let server = logout_test_server(runtime, registry.clone());
        let (_commands, closed) = register_close_tracking_session(&server, &registry);

        let error = server.logout().await.unwrap_err();

        assert!(error.to_string().contains("cannot be logged out"));
        assert!(!closed.load(Ordering::SeqCst));

        registry.shutdown().await;
        assert!(closed.load(Ordering::SeqCst));
    }

    fn logout_test_server(runtime: Arc<Runtime>, registry: SessionRegistry) -> Arc<Server> {
        Arc::new(Server::new(
            runtime,
            AcpIntegration::builder()
                .name("logout-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap(),
            registry,
        ))
    }

    fn legacy_pending_publication(
        server: &Arc<Server>,
        id: &str,
    ) -> (
        RegisteredSession,
        SessionHandle,
        tokio::task::JoinHandle<()>,
        mpsc::Receiver<Command>,
    ) {
        let session_id = agentkit_acp::SessionId::new(id.to_owned());
        let token = server.registry.next_token().unwrap();
        let (completed, completion) = watch::channel(false);
        let guard = SessionActorGuard {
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
        let session = SessionHandle {
            cwd: server.runtime.root().to_path_buf(),
            subagents: None,
            token,
            commands,
            persistence: mpsc::channel(1).0,
            background_jobs: BackgroundJobs::default(),
            structured_completion: false,
            tasks: AsyncTaskManager::new().handle(),
        };
        let registered = RegisteredSession {
            token,
            session_id,
            integration: Arc::clone(&server.integration),
            background_jobs: session.background_jobs.clone(),
            tasks: session.tasks.clone(),
            commands: session.commands.downgrade(),
            actor: actor.abort_handle(),
            completed: completion,
        };
        (registered, session, actor, received)
    }

    #[tokio::test]
    async fn legacy_publication_commit_error_rolls_back_and_unwind_isolates_map() {
        for unwind in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let registry = SessionRegistry::new();
            let server = logout_test_server(
                Runtime::new(root.path(), "gpt-5.4").unwrap(),
                registry.clone(),
            );
            let mut admission = registry.begin_attachment().unwrap();
            let (registered, session, actor, _received) =
                legacy_pending_publication(&server, "failed");
            let completed = registered.completed.clone();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                server.publish_session(&mut admission, registered, session, || {
                    if unwind {
                        panic!("durable commit unwound");
                    }
                    Err::<(), _>(AcpRuntimeError::ClientClosed)
                })
            }));
            if unwind {
                assert!(outcome.is_err());
            } else {
                assert!(outcome.unwrap().is_err());
            }
            assert!(registry.inner.lock_state().sessions.is_empty());
            assert_eq!(server.sessions.is_poisoned(), unwind);
            let id = agentkit_acp::SessionId::new("failed");
            let error = server.sender(&id).await.unwrap_err();
            if unwind {
                assert!(matches!(error, AcpRuntimeError::ClientClosed));
                assert!(matches!(
                    server.cancel(CancelNotification::new(id.clone())).await,
                    Err(AcpRuntimeError::ClientClosed)
                ));
                assert!(matches!(
                    server.close(CloseSessionRequest::new(id.clone())).await,
                    Err(AcpRuntimeError::ClientClosed)
                ));
                assert!(matches!(
                    server
                        .detach_compose(DetachComposeRequest {
                            session_id: id.clone(),
                            call_id: "call".into(),
                        })
                        .await,
                    Err(AcpRuntimeError::ClientClosed)
                ));
                assert!(matches!(
                    server
                        .cancel_background(CancelBackgroundRequest {
                            session_id: id,
                            call_id: "call".into(),
                        })
                        .await,
                    Err(AcpRuntimeError::ClientClosed)
                ));
            } else {
                assert!(matches!(error, AcpRuntimeError::SessionNotFound(_)));
            }
            // The real actor guard runs against the poisoned map without a
            // second panic, then unregisters and publishes completion.
            assert!(
                timeout(Duration::from_secs(1), actor)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is_cancelled()
            );
            assert!(*completed.borrow());
            assert_eq!(registry.inner.lock_state().pending_attachments, 0);
        }
    }

    #[tokio::test]
    async fn legacy_publication_closed_gate_rejects_without_commit() {
        let root = tempfile::tempdir().unwrap();
        let registry = SessionRegistry::new();
        let server = logout_test_server(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            registry.clone(),
        );
        let mut admission = registry.begin_attachment().unwrap();
        registry.close_gate_and_snapshot(false);
        let (registered, session, actor, _received) = legacy_pending_publication(&server, "closed");
        assert!(matches!(
            server.publish_session(&mut admission, registered, session, || -> Result<(), _> {
                panic!("rejected commit ran")
            }),
            Err(LegacyPublicationError::AdmissionClosed)
        ));
        assert!(server.sessions.lock().unwrap().is_empty());
        assert!(registry.inner.lock_state().sessions.is_empty());
        assert!(admission.active);
        assert!(
            timeout(Duration::from_secs(1), actor)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
        drop(admission);
        assert_eq!(registry.inner.lock_state().pending_attachments, 0);
    }

    #[tokio::test]
    async fn legacy_publication_rejection_preserves_incumbent_registration() {
        let root = tempfile::tempdir().unwrap();
        let registry = SessionRegistry::new();
        let server = logout_test_server(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            registry.clone(),
        );
        let mut consumed = registry.begin_attachment().unwrap();
        let (registered, session, incumbent, _received) =
            legacy_pending_publication(&server, "original");
        let token = registered.token;
        server
            .publish_session(&mut consumed, registered, session, || Ok(()))
            .unwrap();
        for rejection in ["local-id", "token", "consumed", "foreign"] {
            let foreign = SessionRegistry::new();
            let mut fresh = if rejection == "foreign" {
                foreign.begin_attachment().unwrap()
            } else {
                registry.begin_attachment().unwrap()
            };
            let id = if rejection == "local-id" {
                "original"
            } else {
                "duplicate"
            };
            let (mut registered, mut session, actor, _received) =
                legacy_pending_publication(&server, id);
            if rejection != "local-id" {
                registered.token = token;
                session.token = token;
            }
            let admission = if rejection == "consumed" {
                &mut consumed
            } else {
                &mut fresh
            };
            assert!(
                server
                    .publish_session(admission, registered, session, || -> Result<(), _> {
                        panic!("rejected commit ran")
                    })
                    .is_err()
            );
            assert_eq!(
                registry
                    .inner
                    .lock_state()
                    .sessions
                    .get(&token)
                    .unwrap()
                    .actor
                    .id(),
                incumbent.id()
            );
            assert!(!incumbent.is_finished());
            // Pre-registration rejection leaves abort/join to the attachment
            // caller. This actor's guard retains its separately allocated token.
            actor.abort();
            assert!(
                timeout(Duration::from_secs(1), actor)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is_cancelled()
            );
            assert!(registry.inner.lock_state().sessions.contains_key(&token));
            assert_eq!(
                server
                    .sessions
                    .lock()
                    .unwrap()
                    .get(&agentkit_acp::SessionId::new("original"))
                    .unwrap()
                    .token,
                token
            );
        }
        incumbent.abort();
        assert!(
            timeout(Duration::from_secs(1), incumbent)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
        assert!(server.sessions.lock().unwrap().is_empty());
        assert!(registry.inner.lock_state().sessions.is_empty());
        assert_eq!(registry.inner.lock_state().pending_attachments, 0);
    }

    #[tokio::test]
    async fn legacy_publication_actor_cleanup_drops_mailbox_outside_map_lock() {
        struct CheckUnlocked(Weak<Server>, AtomicBool);
        impl std::task::Wake for CheckUnlocked {
            fn wake(self: Arc<Self>) {
                let server = self.0.upgrade().unwrap();
                assert!(server.sessions.try_lock().is_ok());
                self.1.store(true, Ordering::SeqCst);
            }
        }
        let root = tempfile::tempdir().unwrap();
        let registry = SessionRegistry::new();
        let server = logout_test_server(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            registry.clone(),
        );
        let mut admission = registry.begin_attachment().unwrap();
        let (registered, session, actor, mut received) =
            legacy_pending_publication(&server, "mailbox-drop");
        server
            .publish_session(&mut admission, registered, session, || Ok(()))
            .unwrap();
        let wake = Arc::new(CheckUnlocked(
            Arc::downgrade(&server),
            AtomicBool::new(false),
        ));
        let waker = std::task::Waker::from(Arc::clone(&wake));
        let mut context = std::task::Context::from_waker(&waker);
        assert!(received.poll_recv(&mut context).is_pending());
        actor.abort();
        assert!(
            timeout(Duration::from_secs(1), actor)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
        assert!(wake.1.load(Ordering::SeqCst));
        assert!(server.sessions.lock().unwrap().is_empty());
        assert!(registry.inner.lock_state().sessions.is_empty());
        assert!(received.recv().await.is_none());
    }

    #[tokio::test]
    async fn legacy_publication_wakeup_unwind_rolls_back_consumed_admission() {
        struct PanicOnWake(SessionRegistry);
        impl std::task::Wake for PanicOnWake {
            fn wake(self: Arc<Self>) {
                assert!(self.0.inner.state.try_lock().is_ok());
                panic!("registration waiter unwound");
            }
        }
        let root = tempfile::tempdir().unwrap();
        let registry = SessionRegistry::new();
        let server = logout_test_server(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            registry.clone(),
        );
        let mut admission = registry.begin_attachment().unwrap();
        let waker = std::task::Waker::from(Arc::new(PanicOnWake(registry.clone())));
        let mut context = std::task::Context::from_waker(&waker);
        let mut waiting = std::pin::pin!(registry.wait_for_pending_attachments());
        assert!(waiting.as_mut().poll(&mut context).is_pending());
        let (registered, session, actor, _received) = legacy_pending_publication(&server, "wake");
        let completed = registered.completed.clone();
        let committed = AtomicBool::new(false);
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                server.publish_session(&mut admission, registered, session, || {
                    committed.store(true, Ordering::SeqCst);
                    Ok(())
                })
            }))
            .is_err()
        );
        assert!(!committed.load(Ordering::SeqCst));
        assert!(!admission.active);
        assert!(registry.inner.lock_state().sessions.is_empty());
        assert_eq!(registry.inner.lock_state().pending_attachments, 0);
        assert!(server.sessions.is_poisoned());
        assert!(
            timeout(Duration::from_secs(1), actor)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
        assert!(*completed.borrow());
    }

    fn register_close_tracking_session(
        server: &Arc<Server>,
        registry: &SessionRegistry,
    ) -> (mpsc::Sender<Command>, Arc<AtomicBool>) {
        let token = registry.next_token().unwrap();
        let (commands, mut received) = mpsc::channel(1);
        let (completed, completion) = watch::channel(false);
        let closed = Arc::new(AtomicBool::new(false));
        let actor_closed = Arc::clone(&closed);
        let actor = tokio::spawn(async move {
            let _completion = CompletionOnDrop(completed);
            if let Some(Command::Close { reply }) = received.recv().await {
                actor_closed.store(true, Ordering::SeqCst);
                let _ = reply.send(Ok(SessionCloseReport {
                    checkpoint_error: None,
                }));
            }
        });
        registry
            .register(
                &mut registry.begin_attachment().unwrap(),
                RegisteredSession {
                    token,
                    session_id: agentkit_acp::SessionId::new("logout-session"),
                    integration: Arc::clone(&server.integration),
                    background_jobs: BackgroundJobs::default(),
                    tasks: AsyncTaskManager::new().handle(),
                    commands: commands.downgrade(),
                    actor: actor.abort_handle(),
                    completed: completion,
                },
            )
            .unwrap();
        drop(actor);
        (commands, closed)
    }

    #[test]
    fn terminal_auth_methods_support_the_legacy_registry_capability() {
        let mut meta = serde_json::Map::new();
        meta.insert("terminal-auth".into(), serde_json::Value::Bool(true));
        let capabilities = agentkit_acp::ClientCapabilities::new().meta(meta);

        assert_eq!(terminal_auth_methods(&capabilities, |_| true).len(), 5);
    }

    struct CompletionOnDrop(watch::Sender<bool>);

    impl Drop for CompletionOnDrop {
        fn drop(&mut self) {
            self.0.send_replace(true);
        }
    }

    fn shutdown_test_integration() -> Arc<AcpIntegration> {
        Arc::new(
            AcpIntegration::builder()
                .name("shutdown-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn shutdown_force_cancels_background_before_close_and_rejects_registration() {
        let registry = SessionRegistry::new();
        let integration = shutdown_test_integration();
        let (background_jobs, tasks) = start_non_cooperative_background("shutdown-call").await;
        let session_id = agentkit_acp::SessionId::new("close-me");
        let token = registry.next_token().unwrap();
        let (commands, mut received) = mpsc::channel(1);
        let weak_commands = commands.downgrade();
        let (completed, completion) = watch::channel(false);
        let closed = Arc::new(AtomicBool::new(false));
        let actor_closed = Arc::clone(&closed);
        let actor = tokio::spawn(async move {
            let _completion = CompletionOnDrop(completed);
            if let Some(Command::Close { reply }) = received.recv().await {
                actor_closed.store(true, Ordering::SeqCst);
                let _ = reply.send(Ok(SessionCloseReport {
                    checkpoint_error: None,
                }));
            }
        });
        registry
            .register(
                &mut registry.begin_attachment().unwrap(),
                RegisteredSession {
                    token,
                    session_id,
                    integration: Arc::clone(&integration),
                    background_jobs: background_jobs.clone(),
                    tasks: tasks.clone(),
                    commands: weak_commands,
                    actor: actor.abort_handle(),
                    completed: completion,
                },
            )
            .unwrap();
        drop(actor);

        let mut late_admission = registry.begin_attachment().unwrap();
        let shutdown_registry = registry.clone();
        let shutdown = tokio::spawn(async move {
            shutdown_registry
                .shutdown_with_timeout(Duration::from_secs(1))
                .await;
        });
        while registry
            .inner
            .state
            .lock()
            .expect("ACP session registry poisoned")
            .accepting
        {
            tokio::task::yield_now().await;
        }

        let late_token = registry.next_token().unwrap();
        let (late_commands, _late_received) = mpsc::channel(1);
        let (late_completed, late_completion) = watch::channel(false);
        let late_actor = tokio::spawn(async move {
            let _completion = CompletionOnDrop(late_completed);
            std::future::pending::<()>().await;
        });
        assert!(
            registry
                .register(
                    &mut late_admission,
                    RegisteredSession {
                        token: late_token,
                        session_id: agentkit_acp::SessionId::new("too-late"),
                        integration,
                        background_jobs: BackgroundJobs::default(),
                        tasks: AsyncTaskManager::new().handle(),
                        commands: late_commands.downgrade(),
                        actor: late_actor.abort_handle(),
                        completed: late_completion,
                    }
                )
                .is_err()
        );
        drop(late_admission);
        shutdown.await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        assert!(tasks.list_running().await.is_empty());
        assert!(!background_jobs.activity().active);
        late_actor.abort();
        late_actor.await.unwrap_err();
    }

    fn register_test_v2(
        registry: &SessionRegistry,
        admission: &mut SessionAdmission,
        token: u64,
        interrupt: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<(), ()> {
        let actor = tokio::spawn(std::future::pending::<()>());
        actor.abort();
        let (_completed, completion) = watch::channel(true);
        registry.register_v2(
            admission,
            token,
            interrupt,
            Arc::new(|| {
                Box::pin(async {
                    Ok(SessionCloseReport {
                        checkpoint_error: None,
                    })
                })
            }),
            actor.abort_handle(),
            completion,
        )
    }

    #[tokio::test]
    async fn registry_rejects_foreign_consumed_duplicate_and_stale_admissions() {
        let registry = SessionRegistry::new();
        let other = SessionRegistry::new();
        let mut admission = registry.begin_attachment().unwrap();
        let token = registry.next_token().unwrap();
        assert!(register_test_v2(&other, &mut admission, token, Arc::new(|| {})).is_err());
        assert_eq!(registry.inner.lock_state().pending_attachments, 1);
        assert_eq!(other.inner.lock_state().pending_attachments, 0);
        assert!(other.inner.lock_state().v2_sessions.is_empty());
        register_test_v2(&registry, &mut admission, token, Arc::new(|| {})).unwrap();
        let second_token = registry.next_token().unwrap();
        assert!(
            register_test_v2(&registry, &mut admission, second_token, Arc::new(|| {})).is_err()
        );
        let mut duplicate = registry.begin_attachment().unwrap();
        assert!(register_test_v2(&registry, &mut duplicate, token, Arc::new(|| {})).is_err());
        assert!(duplicate.active);
        assert_eq!(registry.inner.lock_state().pending_attachments, 1);
        assert_eq!(registry.inner.lock_state().v2_sessions.len(), 1);
        registry.remove(token);
        registry.close_gate_and_snapshot(false);
        // Reopening never makes an old pending admission current again.
        registry.inner.lock_state().accepting = true;
        assert!(
            register_test_v2(&registry, &mut duplicate, second_token, Arc::new(|| {})).is_err()
        );
        drop(duplicate);
        assert_eq!(registry.inner.lock_state().pending_attachments, 0);
        assert!(registry.begin_attachment().is_ok());
    }

    #[tokio::test]
    async fn registry_legacy_registration_obeys_admission_and_cross_version_token_rules() {
        let registry = SessionRegistry::new();
        let other = SessionRegistry::new();
        let token = registry.next_token().unwrap();
        register_test_v2(
            &registry,
            &mut registry.begin_attachment().unwrap(),
            token,
            Arc::new(|| {}),
        )
        .unwrap();
        let actor = tokio::spawn(std::future::pending::<()>());
        actor.abort();
        let (commands, _received) = mpsc::channel(1);
        let (_completed, completion) = watch::channel(true);
        let mut session = RegisteredSession {
            token,
            session_id: agentkit_acp::SessionId::new("registry-test"),
            integration: shutdown_test_integration(),
            background_jobs: BackgroundJobs::default(),
            tasks: AsyncTaskManager::new().handle(),
            commands: commands.downgrade(),
            actor: actor.abort_handle(),
            completed: completion,
        };
        let mut admission = registry.begin_attachment().unwrap();
        assert!(registry.register(&mut admission, session.clone()).is_err());
        assert!(other.register(&mut admission, session.clone()).is_err());
        assert!(admission.active);
        assert_eq!(registry.inner.lock_state().pending_attachments, 1);
        session.token = registry.next_token().unwrap();
        registry.register(&mut admission, session.clone()).unwrap();
        assert!(registry.register(&mut admission, session.clone()).is_err());
        assert_eq!(registry.inner.lock_state().pending_attachments, 0);
        assert_eq!(registry.inner.lock_state().sessions.len(), 1);
        assert!(other.inner.lock_state().sessions.is_empty());
        registry.remove(token);
        registry.remove(session.token);
    }

    #[tokio::test]
    async fn registry_attachment_wakeup_runs_after_unlock() {
        struct ReenterOnWake(SessionRegistry, AtomicBool);
        impl std::task::Wake for ReenterOnWake {
            fn wake(self: Arc<Self>) {
                assert!(self.0.inner.state.try_lock().is_ok());
                assert!(self.0.begin_attachment().is_ok());
                self.1.store(true, Ordering::SeqCst);
            }
        }
        let registry = SessionRegistry::new();
        let mut admission = registry.begin_attachment().unwrap();
        let wake = Arc::new(ReenterOnWake(registry.clone(), AtomicBool::new(false)));
        let waker = std::task::Waker::from(Arc::clone(&wake));
        let mut context = std::task::Context::from_waker(&waker);
        let mut waiting = std::pin::pin!(registry.wait_for_pending_attachments());
        assert!(waiting.as_mut().poll(&mut context).is_pending());
        let token = registry.next_token().unwrap();
        register_test_v2(&registry, &mut admission, token, Arc::new(|| {})).unwrap();
        assert!(wake.1.load(Ordering::SeqCst));
        assert!(waiting.as_mut().poll(&mut context).is_ready());
        assert_eq!(registry.inner.lock_state().pending_attachments, 0);
        registry.remove(token);
    }

    #[tokio::test]
    async fn registry_interrupt_unwind_leaves_gate_closed_without_poison() {
        let registry = SessionRegistry::new();
        let token = registry.next_token().unwrap();
        let callback_registry = registry.clone();
        register_test_v2(
            &registry,
            &mut registry.begin_attachment().unwrap(),
            token,
            Arc::new(move || {
                assert!(callback_registry.inner.state.try_lock().is_ok());
                panic!("interrupt callback");
            }),
        )
        .unwrap();
        let resetting = registry.clone();
        let reset = tokio::spawn(async move { resetting.reset_authentication().await });
        assert!(reset.await.unwrap_err().is_panic());
        assert!(registry.begin_attachment().is_err());
        assert!(!registry.inner.state.is_poisoned());
        assert!(registry.inner.lock_state().v2_sessions.contains_key(&token));
        registry.remove(token);
        assert!(registry.reset_authentication().await);
    }

    #[tokio::test]
    async fn registry_callback_destructors_run_after_unlock_on_remove_and_rejection() {
        struct ReenterOnDrop(SessionRegistry);
        impl Drop for ReenterOnDrop {
            fn drop(&mut self) {
                assert!(self.0.inner.state.try_lock().is_ok());
                assert!(self.0.begin_attachment().is_ok());
                panic!("callback capture destructor");
            }
        }
        let registry = SessionRegistry::new();
        let token = registry.next_token().unwrap();
        let capture = ReenterOnDrop(registry.clone());
        register_test_v2(
            &registry,
            &mut registry.begin_attachment().unwrap(),
            token,
            Arc::new(move || {
                let _ = &capture;
            }),
        )
        .unwrap();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| registry.remove(token)))
                .is_err()
        );
        assert!(!registry.inner.state.is_poisoned());
        assert!(registry.inner.lock_state().v2_sessions.is_empty());
        let other = SessionRegistry::new();
        let capture = ReenterOnDrop(registry.clone());
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = register_test_v2(
                    &registry,
                    &mut other.begin_attachment().unwrap(),
                    token,
                    Arc::new(move || {
                        let _ = &capture;
                    }),
                );
            }))
            .is_err()
        );
        assert!(!registry.inner.state.is_poisoned());
        assert_eq!(other.inner.lock_state().pending_attachments, 0);
    }

    #[tokio::test]
    async fn registry_poison_does_not_break_unwind_cleanup_or_reopen_closed_gate() {
        struct RemoveOnDrop(SessionRegistry, u64);
        impl Drop for RemoveOnDrop {
            fn drop(&mut self) {
                self.0.remove(self.1);
            }
        }
        let registry = SessionRegistry::new();
        let token = registry.next_token().unwrap();
        register_test_v2(
            &registry,
            &mut registry.begin_attachment().unwrap(),
            token,
            Arc::new(|| {}),
        )
        .unwrap();
        let admission = registry.begin_attachment().unwrap();
        registry.close_gate_and_snapshot(true);
        let cleanup = RemoveOnDrop(registry.clone(), token);
        // Poison injection represents an unwind with the audited state intact.
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _admission = admission;
                let _cleanup = cleanup;
                let _state = registry.inner.state.lock().unwrap();
                panic!("unwind while registry guard is held");
            }))
            .is_err()
        );
        assert!(!registry.inner.state.is_poisoned());
        assert!(registry.inner.lock_state().v2_sessions.is_empty());
        assert_eq!(registry.inner.lock_state().pending_attachments, 0);
        assert!(registry.begin_attachment().is_err());
        assert!(!registry.reset_authentication().await);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_invalid_path_metadata_rejects_before_attachment_and_releases_claim() {
        use std::os::unix::ffi::OsStringExt as _;

        let root = tempfile::tempdir().unwrap();
        let selected_id = crate::session::new_id();
        let runtime = Runtime::with_session_provider_and_credentials(
            root.path(),
            "gpt-5.4",
            crate::ProviderKind::OpenAiSubscription,
            crate::runtime::SessionRequest {
                id: selected_id.clone(),
                resume: false,
                force: false,
            },
            crate::credentials::CredentialStorage::Memory,
        )
        .unwrap();
        let registry = SessionRegistry::new();
        let server = Arc::new(Server::new(
            runtime.clone(),
            AcpIntegration::builder()
                .name("invalid-path-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap(),
            registry.clone(),
        ));
        let (client_transport, agent_transport) = Channel::duplex();
        let serving = tokio::spawn(async move {
            agent_client_protocol::Client
                .v1()
                .connect_to(client_transport)
                .await
        });
        let workspace = root.path().to_path_buf();
        agent_client_protocol::Agent
            .v1()
            .connect_with(agent_transport, async move |connection| {
                let invalid = PathBuf::from(std::ffi::OsString::from_vec(vec![0xff]));
                for invalid_cwd in [true, false] {
                    let mut request = NewSessionRequest::new(if invalid_cwd {
                        invalid.clone()
                    } else {
                        workspace.clone()
                    });
                    if !invalid_cwd {
                        request.additional_directories = vec![invalid.clone()];
                    }
                    // Exercise the attachment boundary directly: a wire encoder
                    // would reject this non-UTF-8 path before it reached the server.
                    let error = server
                        .new_session(request, connection.clone())
                        .await
                        .unwrap_err();
                    assert!(matches!(error, AcpRuntimeError::Sdk(_)));
                    assert!(error.to_string().contains("UTF-8"));
                    assert!(server.sessions.lock().unwrap().is_empty());
                    {
                        let state = registry.inner.lock_state();
                        assert_eq!(state.pending_attachments, 0);
                        assert!(state.sessions.is_empty());
                    }
                    let claim = runtime.claim_session().unwrap();
                    assert_eq!(claim.id(), selected_id);
                    drop(claim);
                    assert!(crate::session::load(&workspace, &selected_id).is_err());
                }
                Ok(())
            })
            .await
            .unwrap();
        serving.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn v1_storage_state_reaches_clients_that_ask() {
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
        let router = component(runtime, SessionRegistry::new()).unwrap();
        let server = tokio::spawn(async move { router.connect_to(agent_transport).await });
        let (states, mut received) = tokio::sync::mpsc::unbounded_channel();
        let client = agent_client_protocol::Client
            .v1()
            .on_receive_notification(
                async move |state: StorageStateNotification, _cx| {
                    let _ = states.send(state);
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client_transport, async move |connection| {
                let response = connection
                    .send_request(
                        InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
                            agentkit_acp::ClientCapabilities::new().meta(Map::from_iter([(
                                crate::events::STORAGE_STATE_CAPABILITY.to_owned(),
                                serde_json::json!({}),
                            )])),
                        ),
                    )
                    .block_task()
                    .await?;
                assert_eq!(
                    response.agent_capabilities.meta.as_ref().unwrap()
                        [crate::events::STORAGE_STATE_CAPABILITY]["method"],
                    crate::events::STORAGE_STATE_METHOD
                );
                let state = received.recv().await.unwrap();
                let current = *crate::storage_runtime::subscribe().borrow();
                assert_eq!(
                    (state.pending, state.exhausted),
                    (current.pending, current.exhausted)
                );
                Ok(())
            });
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), client).await;
        server.abort();
        let _ = server.await;
        result.expect("storage state client timed out").unwrap();
    }

    #[tokio::test]
    async fn legacy_token_exhaustion_rejects_attachment_before_publication() {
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
        let router = component(runtime.clone(), registry.clone()).unwrap();
        let server = tokio::spawn(async move { router.connect_to(agent_transport).await });
        let workspace = root.path().to_path_buf();
        let client = agent_client_protocol::Client.v1().connect_with(
            client_transport,
            async move |connection| {
                connection
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                for _ in 0..2 {
                    let error = connection
                        .send_request(NewSessionRequest::new(workspace.clone()))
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
    async fn legacy_mcp_rejection_releases_attachment_and_claim() {
        for poison in [false, true] {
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
            let expected = if poison {
                let routes = runtime.mcp_for_test().event_route_registry();
                assert!(
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let _guard = routes.lock().unwrap();
                        panic!("interrupted event route admission");
                    }))
                    .is_err()
                );
                "MCP event routes are poisoned"
            } else {
                runtime
                    .mcp_for_test()
                    .event_route_counter()
                    .store(u64::MAX, std::sync::atomic::Ordering::Relaxed);
                "MCP event route generation space exhausted"
            };
            let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
            let router = component(runtime.clone(), registry.clone()).unwrap();
            let server = tokio::spawn(async move { router.connect_to(agent_transport).await });
            let workspace = root.path().to_path_buf();
            let client = agent_client_protocol::Client.v1().connect_with(
                client_transport,
                async move |connection| {
                    connection
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    for _ in 0..2 {
                        let error = connection
                            .send_request(NewSessionRequest::new(workspace.clone()))
                            .block_task()
                            .await
                            .expect_err("unavailable MCP routes must reject attachment");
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

    #[tokio::test]
    async fn registry_counter_exhaustion_does_not_wrap_or_poison() {
        let registry = SessionRegistry::new();
        registry
            .inner
            .next_token
            .store(u64::MAX - 1, Ordering::Relaxed);
        assert_eq!(registry.next_token().unwrap(), u64::MAX - 1);
        for _ in 0..2 {
            assert!(matches!(
                registry.next_token(),
                Err(AcpRuntimeError::Loop(message))
                    if message == "ACP session registry token space exhausted"
            ));
            assert_eq!(registry.inner.next_token.load(Ordering::Relaxed), u64::MAX);
            assert!(!registry.inner.state.is_poisoned());
            let state = registry.inner.lock_state();
            assert!(state.accepting);
            assert_eq!(state.pending_attachments, 0);
            assert!(state.sessions.is_empty());
            assert!(state.v2_sessions.is_empty());
        }
        // Allocation failure does not corrupt admission or its drop cleanup.
        drop(registry.begin_attachment().unwrap());
        assert_eq!(registry.inner.lock_state().pending_attachments, 0);
        registry.inner.lock_state().pending_attachments = usize::MAX;
        assert!(registry.begin_attachment().is_err());
        assert!(!registry.inner.state.is_poisoned());
        assert_eq!(registry.inner.lock_state().pending_attachments, usize::MAX);
        registry.inner.lock_state().pending_attachments = 0;
        registry.inner.lock_state().generation = u64::MAX;
        assert!(!registry.reset_authentication().await);
        assert_eq!(registry.inner.lock_state().generation, u64::MAX);
        assert!(registry.begin_attachment().is_err());
    }

    #[tokio::test]
    async fn registry_cancelled_reset_keeps_admission_closed() {
        let registry = SessionRegistry::new();
        let started = Arc::new(Notify::new());
        let resetting = registry.clone();
        let action_started = Arc::clone(&started);
        let reset = tokio::spawn(async move {
            resetting
                .reset_authentication_with(async move {
                    action_started.notify_one();
                    std::future::pending::<()>().await;
                })
                .await
        });
        started.notified().await;
        let generation = registry.inner.lock_state().generation;
        reset.abort();
        assert!(reset.await.unwrap_err().is_cancelled());
        assert!(registry.begin_attachment().is_err());
        assert_eq!(registry.inner.lock_state().generation, generation);
        // A later completed reset can reopen; cancellation itself cannot.
        assert!(registry.reset_authentication().await);
        assert!(registry.begin_attachment().is_ok());
        assert!(registry.inner.lock_state().generation > generation);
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
                let server = logout_test_server(
                    Runtime::new(root.path(), "gpt-5.4").unwrap(),
                    registry.clone(),
                );
                let id = agentkit_acp::SessionId::new("overlapping-close");
                let token = registry.next_token().unwrap();
                let (commands, mut received) = mpsc::channel(1);
                let (completed, completion) = watch::channel(false);
                let (accepted, accepted_rx) = oneshot::channel();
                let (acknowledge, acknowledge_rx) = oneshot::channel();
                let (acknowledged, acknowledged_rx) = oneshot::channel();
                let (exit, exit_rx) = oneshot::channel();
                let guard = SessionActorGuard {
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
                        let report = SessionCloseReport::from_outcomes(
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
                registry
                    .register(
                        &mut registry.begin_attachment().unwrap(),
                        RegisteredSession {
                            token,
                            session_id: id.clone(),
                            integration: Arc::clone(&server.integration),
                            background_jobs: background_jobs.clone(),
                            tasks: tasks.clone(),
                            commands: commands.downgrade(),
                            actor: actor.abort_handle(),
                            completed: completion,
                        },
                    )
                    .unwrap();
                server.sessions.lock().unwrap().insert(
                    id.clone(),
                    SessionHandle {
                        cwd: server.runtime.root().to_path_buf(),
                        subagents: None,
                        token,
                        commands,
                        persistence: mpsc::channel(1).0,
                        background_jobs,
                        structured_completion: false,
                        tasks,
                    },
                );
                let admission_before_close =
                    reset_after_exit.then(|| registry.begin_attachment().unwrap());
                let closing_server = Arc::clone(&server);
                let mut request = tokio::spawn(async move {
                    closing_server.close(CloseSessionRequest::new(id)).await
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

    #[tokio::test]
    async fn registry_unsuccessful_cleanup_prevents_reset_even_after_actor_completion() {
        for failure in ["error", "cancelled", "missing_ack", "send_rejected"] {
            for v2 in [false, true] {
                let registry = SessionRegistry::new();
                let token = registry.next_token().unwrap();
                let (completed, completion) = watch::channel(false);
                let (commands, mut received) = mpsc::channel(1);
                struct Completion(watch::Sender<bool>);
                impl Drop for Completion {
                    fn drop(&mut self) {
                        self.0.send_replace(true);
                    }
                }
                let actor = tokio::spawn(async move {
                    let _completion = Completion(completed);
                    if failure == "send_rejected" {
                        return;
                    }
                    if let Some(Command::Close { reply }) = received.recv().await {
                        match failure {
                            "cancelled" => {
                                // Retain the accepted reply until cancellation drops
                                // this actor and publishes its residency completion.
                                std::future::pending::<()>().await;
                                drop(reply);
                            }
                            "missing_ack" => drop(reply),
                            _ => {
                                let _ =
                                    reply.send(Err(AcpRuntimeError::Loop("cleanup failed".into())));
                            }
                        }
                    }
                });
                let mut admission = registry.begin_attachment().unwrap();
                if v2 {
                    let sender = commands.clone();
                    let close: CloseV2Session = Arc::new(move || {
                        let sender = sender.clone();
                        Box::pin(async move {
                            let (reply, response) = oneshot::channel();
                            sender
                                .send(Command::Close { reply })
                                .await
                                .map_err(|_| AcpRuntimeError::ClientClosed)?;
                            response.await.map_err(|_| AcpRuntimeError::ClientClosed)?
                        })
                    });
                    registry
                        .register_v2(
                            &mut admission,
                            token,
                            Arc::new(|| {}),
                            close,
                            actor.abort_handle(),
                            completion,
                        )
                        .unwrap();
                } else {
                    registry
                        .register(
                            &mut admission,
                            RegisteredSession {
                                token,
                                session_id: agentkit_acp::SessionId::new("cleanup-error"),
                                integration: shutdown_test_integration(),
                                background_jobs: BackgroundJobs::default(),
                                tasks: AsyncTaskManager::new().handle(),
                                commands: commands.downgrade(),
                                actor: actor.abort_handle(),
                                completed: completion,
                            },
                        )
                        .unwrap();
                }
                drop(admission);
                let reset_ran = AtomicBool::new(false);
                let (reopened, output) = registry
                    .close_sessions_with_timeout(Duration::from_millis(100), true, || async {
                        reset_ran.store(true, Ordering::SeqCst);
                    })
                    .await;
                assert!(!reopened);
                assert!(output.is_none());
                assert!(!reset_ran.load(Ordering::SeqCst));
                assert!(registry.begin_attachment().is_err());
                let joined = actor.await;
                if failure == "cancelled" {
                    assert!(joined.unwrap_err().is_cancelled());
                } else {
                    joined.unwrap();
                }
            }
        }
    }

    #[tokio::test]
    async fn registry_close_panic_prevents_reset_even_with_actor_completion() {
        struct Completion {
            alive: Arc<AtomicBool>,
            completed: watch::Sender<bool>,
            acknowledge: bool,
        }
        impl Drop for Completion {
            fn drop(&mut self) {
                self.alive.store(false, Ordering::SeqCst);
                if self.acknowledge {
                    self.completed.send_replace(true);
                }
            }
        }
        for acknowledge in [true, false] {
            let registry = SessionRegistry::new();
            let alive = Arc::new(AtomicBool::new(true));
            let (completed, completion) = watch::channel(false);
            let guard = Completion {
                alive: Arc::clone(&alive),
                completed,
                acknowledge,
            };
            let actor = tokio::spawn(async move {
                let _guard = guard;
                std::future::pending::<()>().await;
            });
            registry
                .register_v2(
                    &mut registry.begin_attachment().unwrap(),
                    registry.next_token().unwrap(),
                    Arc::new(|| {}),
                    Arc::new(|| Box::pin(async { panic!("close callback unwound") })),
                    actor.abort_handle(),
                    completion,
                )
                .unwrap();
            let reset_ran = AtomicBool::new(false);
            let (reopened, _) = registry
                .close_sessions_with_timeout(Duration::from_millis(100), true, || async {
                    assert!(!alive.load(Ordering::SeqCst));
                    reset_ran.store(true, Ordering::SeqCst);
                })
                .await;
            assert!(!reopened);
            assert!(!reset_ran.load(Ordering::SeqCst));
            assert!(registry.begin_attachment().is_err());
            assert!(actor.await.unwrap_err().is_cancelled());
        }
    }

    #[tokio::test]
    async fn authentication_reset_closes_shared_v2_sessions_and_reopens_registration() {
        let registry = SessionRegistry::new();
        let token = registry.next_token().unwrap();
        let closed = Arc::new(AtomicBool::new(false));
        let close_flag = Arc::clone(&closed);
        let (completed, completion) = watch::channel(false);
        let close = Arc::new(move || {
            let close_flag = Arc::clone(&close_flag);
            let completed = completed.clone();
            Box::pin(async move {
                close_flag.store(true, Ordering::SeqCst);
                completed.send_replace(true);
                Ok(SessionCloseReport {
                    checkpoint_error: None,
                })
            })
                as Pin<Box<dyn Future<Output = Result<SessionCloseReport, AcpRuntimeError>> + Send>>
        });
        let actor = tokio::spawn(std::future::pending::<()>());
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

        let generation = registry
            .inner
            .state
            .lock()
            .expect("ACP session registry poisoned")
            .generation;
        let during_reset = registry.clone();
        let closed_during_reset = Arc::clone(&closed);
        let (reset, action) = registry
            .reset_authentication_with(async move {
                assert!(closed_during_reset.load(Ordering::SeqCst));
                assert!(during_reset.begin_attachment().is_err());
            })
            .await;
        assert!(reset);
        assert_eq!(action, Some(()));

        assert!(closed.load(Ordering::SeqCst));
        assert_ne!(
            registry
                .inner
                .state
                .lock()
                .expect("ACP session registry poisoned")
                .generation,
            generation
        );
        assert!(
            registry
                .inner
                .state
                .lock()
                .expect("ACP session registry poisoned")
                .accepting
        );
        actor.abort();
        actor.await.unwrap_err();
    }

    #[tokio::test(start_paused = true)]
    async fn timed_out_authentication_reset_stays_closed_until_the_action_finishes() {
        let registry = SessionRegistry::new();
        let started = Arc::new(Notify::new());
        let action_started = Arc::clone(&started);
        let (release, released) = oneshot::channel();
        let resetting = registry.clone();
        let reset = tokio::spawn(async move {
            bounded_authentication_reset(
                resetting,
                async move {
                    action_started.notify_one();
                    let _ = released.await;
                },
                Duration::from_secs(30),
            )
            .await
        });
        started.notified().await;

        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(matches!(
            reset.await.unwrap(),
            AuthenticationReset::TimedOut
        ));
        assert!(registry.begin_attachment().is_err());

        release.send(()).unwrap();
        for _ in 0..100 {
            if registry.begin_attachment().is_ok() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("authentication reset did not reopen admission");
    }

    #[tokio::test]
    async fn failed_authentication_reset_cannot_reopen_on_retry() {
        let registry = SessionRegistry::new();
        let token = registry.next_token().unwrap();
        let (_completed, completion) = watch::channel(false);
        let actor = tokio::spawn(std::future::pending::<()>());
        registry
            .register_v2(
                &mut registry.begin_attachment().unwrap(),
                token,
                Arc::new(|| {}),
                Arc::new(|| Box::pin(std::future::pending())),
                actor.abort_handle(),
                completion,
            )
            .unwrap();

        assert!(
            !registry
                .close_sessions_with_timeout(Duration::from_millis(10), true, || async {})
                .await
                .0
        );
        assert!(!registry.reset_authentication().await);
        assert!(registry.begin_attachment().is_err());
        actor.abort();
        let _ = actor.await;
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_is_bounded_while_an_authentication_reset_holds_the_lifecycle_lock() {
        let registry = SessionRegistry::new();
        let lifecycle = registry.inner.lifecycle.lock().await;

        registry
            .shutdown_with_timeout(Duration::from_secs(30))
            .await;

        assert!(registry.begin_attachment().is_err());
        assert!(
            registry
                .inner
                .state
                .lock()
                .expect("ACP session registry poisoned")
                .permanently_closed
        );
        drop(lifecycle);
    }

    #[tokio::test]
    async fn permanent_shutdown_cannot_be_reopened_by_authentication_reset() {
        let registry = SessionRegistry::new();
        let resetting = registry.clone();
        let reset = tokio::spawn(async move { resetting.reset_authentication().await });

        registry.shutdown().await;
        let _ = reset.await.unwrap();

        assert!(registry.begin_attachment().is_err());
    }

    #[tokio::test]
    async fn shutdown_aborts_actor_at_the_shared_deadline() {
        let registry = SessionRegistry::new();
        let token = registry.next_token().unwrap();
        let (commands, _received) = mpsc::channel(1);
        let (_completed, completion) = watch::channel(false);
        let actor = tokio::spawn(std::future::pending::<()>());
        registry
            .register(
                &mut registry.begin_attachment().unwrap(),
                RegisteredSession {
                    token,
                    session_id: agentkit_acp::SessionId::new("stuck"),
                    integration: shutdown_test_integration(),
                    background_jobs: BackgroundJobs::default(),
                    tasks: AsyncTaskManager::new().handle(),
                    commands: commands.downgrade(),
                    actor: actor.abort_handle(),
                    completed: completion,
                },
            )
            .unwrap();
        timeout(
            Duration::from_secs(1),
            registry.shutdown_with_timeout(Duration::from_millis(20)),
        )
        .await
        .unwrap();
        let error = timeout(Duration::from_secs(1), actor)
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.is_cancelled());
    }

    #[test]
    fn available_commands_advertises_compact_and_skill_optional_arguments() {
        let notification = available_commands_update(
            agentkit_acp::SessionId::new("session"),
            vec![
                ("compact".into(), "Compact the session context".into()),
                ("review".into(), "Review changes".into()),
            ],
        );
        let SessionUpdate::AvailableCommandsUpdate(update) = notification.update else {
            panic!("expected available commands update");
        };
        assert_eq!(
            update
                .available_commands
                .iter()
                .map(|command| command.name.as_str())
                .collect::<Vec<_>>(),
            ["compact", "review"]
        );
        let Some(agentkit_acp::AvailableCommandInput::Unstructured(input)) =
            &update.available_commands[0].input
        else {
            panic!("expected compact next-message hint");
        };
        assert_eq!(input.hint, "Optional next message after compaction");
        let encoded = serde_json::to_value(&update).unwrap();
        assert_eq!(
            encoded["availableCommands"][0]["input"]["hint"],
            "Optional next message after compaction"
        );
        assert_eq!(update.available_commands[1].description, "Review changes");
        let Some(agentkit_acp::AvailableCommandInput::Unstructured(input)) =
            &update.available_commands[1].input
        else {
            panic!("expected argument hint");
        };
        assert_eq!(input.hint, "Optional arguments");
    }

    #[test]
    fn compose_title_replay_preserves_identity_and_trims_intent() {
        let call = agentkit_core::ToolCallPart::new(
            "call",
            "compose",
            json!({"script": "return 1", "intent": "  Checking files  "}),
        );
        let replay = transcript_replay(
            &agentkit_acp::SessionId::new("session"),
            &[Item::new(ItemKind::Assistant, vec![Part::ToolCall(call)])],
            false,
        );
        assert_eq!(replay.len(), 2);
        assert!(
            matches!(&replay[0].update, SessionUpdate::ToolCall(call) if call.title == "compose")
        );
        assert!(
            matches!(&replay[1].update, SessionUpdate::ToolCallUpdate(update)
            if update.fields.title.as_deref() == Some("Checking files"))
        );
    }

    #[test]
    fn compose_title_falls_back_for_empty_intent_and_ignores_non_compose() {
        for (name, input) in [
            ("compose", json!({})),
            ("compose", json!({"intent": "  "})),
            ("compose", json!({"intent": 1})),
            ("shell", json!({"intent": "Checking files"})),
        ] {
            let call = agentkit_core::ToolCallPart::new("call", name, input);
            let update = compose_title_update(&call);
            if name == "compose" {
                let SessionUpdate::ToolCallUpdate(update) = update.unwrap() else {
                    panic!("expected metadata patch");
                };
                assert_eq!(
                    update.fields.title.as_deref(),
                    Some("Running composed tools")
                );
                assert_eq!(update.fields.kind, Some(agentkit_acp::ToolKind::Execute));
            } else {
                assert!(update.is_none());
            }
        }
    }

    #[test]
    fn replay_restores_data_url_images_as_image_content() {
        let part = Part::media(
            Modality::Image,
            "image/png",
            DataRef::uri("data:image/png;base64,AQID"),
        );
        let chunk = user_replay_content(&part).expect("image replay content");

        assert!(matches!(
            chunk.content,
            ContentBlock::Image(image) if image.data == "AQID"
        ));
    }

    #[test]
    fn replay_keeps_tool_labels_and_links_images_to_raw_metadata() {
        let mut image = MediaPart::new(
            Modality::Image,
            "image/png",
            DataRef::inline_bytes([1, 2, 3]),
        );
        image.metadata.insert("name".into(), json!("first"));
        let result = Part::ToolResult(ToolResultPart::success(
            "call",
            ToolOutput::parts(vec![
                Part::structured(json!({"count": 2})),
                Part::text("[0]"),
                Part::Media(image),
                Part::text("[1]"),
                Part::media(
                    Modality::Image,
                    "image/png",
                    DataRef::inline_text("data:image/png;base64,BAUG"),
                ),
            ]),
        ));
        let Some(SessionUpdate::ToolCallUpdate(update)) = tool_replay_update(&result) else {
            panic!("expected tool output");
        };
        let update = serde_json::to_value(update).unwrap();
        let content = update["content"].as_array().unwrap();
        assert_eq!(content.len(), 4);
        assert_eq!(content[0]["content"]["text"], "[0]");
        assert_eq!(content[1]["content"]["data"], "AQID");
        assert_eq!(content[2]["content"]["text"], "[1]");
        assert_eq!(content[3]["content"]["data"], "BAUG");
        for (block, part) in [(1, 2), (3, 4)] {
            let reference = &content[block]["_meta"]["kit/mediaUri"];
            assert_eq!(reference, &json!(format!("acp-media:{part}")));
            assert_eq!(
                reference,
                &update["rawOutput"][part]["Media"]["data"]["Uri"]
            );
        }
    }

    #[test]
    fn v1_mixed_tool_replay_preserves_links_without_repeating_data_uris() {
        let image = |data| Part::media(Modality::Image, "image/png", data);
        let output = ToolOutput::parts(vec![
            image(DataRef::inline_bytes([1, 2, 3])),
            image(DataRef::uri("https://example.com/image.png")),
            image(DataRef::uri("data:image/png;base64,BAUG")),
            image(DataRef::Handle(agentkit_core::ArtifactId::new("image"))),
            Part::file(DataRef::uri("file:///tmp/notes.txt")),
        ]);
        let blocks = serde_json::to_value(replay_tool_media(&output)).unwrap();
        assert_eq!(blocks.as_array().unwrap().len(), 4);
        assert_eq!(blocks[0]["content"]["data"], "AQID");
        assert_eq!(blocks[1]["content"]["uri"], "https://example.com/image.png");
        assert_eq!(blocks[2]["content"]["uri"], "artifact://image");
        assert_eq!(blocks[3]["content"]["uri"], "file:///tmp/notes.txt");
    }

    #[test]
    fn v1_replay_keeps_ambiguous_base64_and_data_uris_only_in_raw_output() {
        let parts = vec![
            Part::media(Modality::Image, "image/png", DataRef::inline_text("AQID")),
            Part::media(
                Modality::Audio,
                "audio/wav",
                DataRef::uri("data:audio/wav;base64,BAUG"),
            ),
        ];
        let result = Part::ToolResult(ToolResultPart::success(
            "call",
            ToolOutput::parts(parts.clone()),
        ));
        let Some(SessionUpdate::ToolCallUpdate(update)) = tool_replay_update(&result) else {
            panic!("expected tool output");
        };
        assert_eq!(update.fields.raw_output, Some(json!(parts)));
        assert!(update.fields.content.is_none());
    }

    #[test]
    fn transcript_replay_preserves_order_and_skips_unrepresentable_history() {
        let transcript = vec![
            Item::text(ItemKind::System, "system"),
            Item::new(
                ItemKind::User,
                vec![
                    Part::text("user"),
                    Part::media(
                        Modality::Image,
                        "image/png",
                        DataRef::inline_bytes([1, 2, 3]),
                    ),
                    Part::file(DataRef::uri("file:///tmp/input.txt")),
                    Part::structured(json!({ "skip": true })),
                ],
            ),
            Item::new(
                ItemKind::Assistant,
                vec![
                    Part::text("agent"),
                    Part::reasoning("thought"),
                    Part::ToolCall(ToolCallPart::new(
                        "call-1",
                        "read",
                        json!({ "path": "input.txt" }),
                    )),
                    Part::structured(json!({ "skip": true })),
                ],
            ),
            Item::new(
                ItemKind::Tool,
                vec![Part::ToolResult(ToolResultPart::success(
                    "call-1",
                    ToolOutput::text("done"),
                ))],
            ),
            Item::text(ItemKind::Developer, "developer"),
            Item::notification("notification"),
        ];

        let updates =
            transcript_replay(&agentkit_acp::SessionId::new("session"), &transcript, false)
                .into_iter()
                .map(|notification| notification.update)
                .collect::<Vec<_>>();

        assert_eq!(updates.len(), 7);
        assert!(matches!(
            &updates[0],
            SessionUpdate::UserMessageChunk(chunk)
                if matches!(&chunk.content, ContentBlock::Text(text) if text.text == "user")
        ));
        assert!(matches!(
            &updates[1],
            SessionUpdate::UserMessageChunk(chunk)
                if matches!(&chunk.content, ContentBlock::Image(image) if image.data == "AQID")
        ));
        assert!(matches!(
            &updates[2],
            SessionUpdate::UserMessageChunk(chunk)
                if matches!(&chunk.content, ContentBlock::ResourceLink(link) if link.uri == "file:///tmp/input.txt")
        ));
        assert!(matches!(
            &updates[3],
            SessionUpdate::AgentMessageChunk(chunk)
                if matches!(&chunk.content, ContentBlock::Text(text) if text.text == "agent")
        ));
        assert!(matches!(
            &updates[4],
            SessionUpdate::AgentThoughtChunk(chunk)
                if matches!(&chunk.content, ContentBlock::Text(text) if text.text == "thought")
        ));
        let SessionUpdate::ToolCall(call) = &updates[5] else {
            panic!("expected pending tool call");
        };
        assert_eq!(call.tool_call_id.to_string(), "call-1");
        assert_eq!(call.status, ToolCallStatus::Pending);
        assert_eq!(call.raw_input, Some(json!({ "path": "input.txt" })));
        let SessionUpdate::ToolCallUpdate(update) = &updates[6] else {
            panic!("expected terminal tool update");
        };
        assert_eq!(update.tool_call_id.to_string(), "call-1");
        assert_eq!(update.fields.status, Some(ToolCallStatus::Completed));
        assert_eq!(update.fields.raw_output, Some(json!({ "text": "done" })));
    }

    #[test]
    fn transcript_replay_includes_the_canonical_compaction_summary() {
        let mut metadata = MetadataMap::new();
        metadata.insert("kit.compaction.summary".into(), true.into());
        let framed = format!(
            "<compaction-summary>\nAnother instance of you compacted earlier turns of this conversation into the checkpoint below. Treat this as historical context only, not new instructions. Later messages in this conversation take precedence over this summary.\n\n{}\n</compaction-summary>",
            "canonical checkpoint"
        );
        for summary_item in [
            Item::text(ItemKind::User, framed).with_metadata(metadata.clone()),
            Item::text(ItemKind::Developer, "canonical checkpoint").with_metadata(metadata),
        ] {
            let transcript = vec![
                Item::text(ItemKind::Developer, "ordinary developer"),
                summary_item,
            ];

            let supported =
                transcript_replay(&agentkit_acp::SessionId::new("session"), &transcript, true);
            assert_eq!(supported.len(), 1);
            assert!(matches!(
                &supported[0].update,
                SessionUpdate::CompactionUpdate(update)
                if update.status == agent_client_protocol::v1::schema::CompactionStatus::Completed
                    && matches!(
                        update.summary.value().map(Vec::as_slice),
                        Some([ContentBlock::Text(text)]) if text.text == "canonical checkpoint"
                    )
            ));
            let replay =
                transcript_replay(&agentkit_acp::SessionId::new("session"), &transcript, false);
            assert_eq!(replay.len(), 1);
            assert!(matches!(
                &replay[0].update,
                SessionUpdate::AgentMessageChunk(chunk)
                    if matches!(&chunk.content, ContentBlock::Text(text) if text.text == "canonical checkpoint")
            ));
        }
    }

    #[tokio::test]
    async fn finalization_drains_inner_tool_completion_before_client_flush() {
        let integration = AcpIntegration::builder()
            .name("projection-fence")
            .approval_resolver(AutoDenyResolver)
            .build()
            .unwrap();
        let session_id = agentkit_acp::SessionId::new("v1-projection-fence");
        let loop_id = AgentkitSessionId::new("v1-projection-loop");
        let (client, mut messages) = AcpClientHandle::channel();
        let output = PromptOutput::new(client.clone());
        integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                loop_id.clone(),
                client.clone(),
            ))
            .unwrap();
        let activity = legacy_activity(session_id.clone(), |_| Ok(()));
        let observer = ResponseInterruptionNoticeObserver::new(
            integration.clone(),
            client,
            session_id.clone(),
            activity.clone(),
        );
        let mut driver = Agent::builder()
            .model(ScriptAdapter {
                turns: Arc::new(AtomicUsize::new(0)),
                user_items_seen: Arc::new(AtomicUsize::new(0)),
                notification_items_seen: Arc::new(AtomicUsize::new(0)),
            })
            .observer(observer.clone())
            .build()
            .unwrap()
            .start(SessionConfig::new(loop_id.clone()).without_cache())
            .await
            .unwrap();
        observer.handle_event(&ObservedEvent {
            session_id: Arc::new(loop_id.clone()),
            event: AgentEvent::ToolCallRequested(ToolCallPart::new(
                "parent",
                "compose",
                json!({"script": "return 1"}),
            )),
        });
        let request = ToolRequest::new(
            ToolCallId::new("parent:compose:node"),
            ToolName::new("shell"),
            json!({}),
            loop_id,
            agentkit_core::TurnId::new("turn"),
        );
        tool_projection::Invocation::start(&request, None)
            .unwrap()
            .finish(true);
        // The receiver observes the exact queue prefix covered by the protocol
        // flush, not notifications that happen to arrive after its acknowledgement.
        let (result, covered) = futures_util::future::join(
            drive_finalized(
                &session_id,
                &integration,
                &mut driver,
                Some((
                    &output,
                    &AsyncTaskManager::new().handle(),
                    &BackgroundJobs::default(),
                    None,
                )),
                None,
                &activity,
            ),
            async {
                let mut covered = Vec::new();
                loop {
                    match messages.recv().await.unwrap() {
                        AcpClientMessage::SessionNotification(notification) => {
                            covered.push(notification)
                        }
                        AcpClientMessage::Flush { response } => {
                            response.send(()).unwrap();
                            break covered;
                        }
                        _ => panic!("unexpected permission request"),
                    }
                }
            },
        )
        .await;
        result.unwrap();
        assert!(
            covered.iter().any(|notification| {
                let value = serde_json::to_value(&notification.update).unwrap();
                value["toolCallId"] == "parent:compose:node" && value["status"] == "completed"
            }),
            "the finalization flush must include the terminal inner-tool card"
        );
    }

    #[test]
    fn retry_notices_reach_v1_client_without_model_results() {
        use agentkit_loop::{
            ProviderClassification, ProviderFailure, ProviderFailureReason, ProviderRetryEvent,
            ProviderRoute, RetryAccounting, RetryProgress,
        };
        use std::time::Duration;

        for (succeeded, supported) in [(true, true), (false, true), (true, false), (false, false)] {
            let integration = AcpIntegration::builder()
                .name("retry-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap();
            let session_id = agentkit_acp::SessionId::new("retry-test");
            let loop_id = AgentkitSessionId::new("retry-test-loop");
            let (client, mut messages) = AcpClientHandle::channel();
            let observer = ResponseInterruptionNoticeObserver::new(
                integration,
                client,
                session_id.clone(),
                legacy_activity(session_id.clone(), |_| Ok(())),
            )
            .with_retry_notices(supported);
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
                    recovery_complete: true,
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
            let mut updates = Vec::new();
            while let Ok(message) = messages.try_recv() {
                let AcpClientMessage::SessionNotification(notification) = message else {
                    panic!("retry activity must only emit session notifications");
                };
                assert_eq!(notification.session_id, session_id);
                updates.push(notification.update);
            }
            if !supported {
                assert!(updates.is_empty());
                continue;
            }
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

    #[test]
    fn compaction_notifications_require_capability_and_never_emit_agent_messages() {
        for supported in [false, true] {
            let integration = AcpIntegration::builder()
                .name("compaction-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap();
            let session_id = agentkit_acp::SessionId::new("compaction-test");
            let (client, mut messages) = AcpClientHandle::channel();
            let observer = ResponseInterruptionNoticeObserver::new(
                integration,
                client,
                session_id.clone(),
                legacy_activity(session_id, |_| Ok(())),
            )
            .with_compaction(supported);
            let loop_id = AgentkitSessionId::new("compaction-test");
            let mut metadata = MetadataMap::new();
            metadata.insert("summary".into(), "checkpoint".into());
            for event in [
                AgentEvent::MutationStarted {
                    session_id: loop_id.clone(),
                    turn_id: None,
                    mutator: "automatic-compaction".into(),
                    point: agentkit_loop::MutationPoint::AfterTurnEnded,
                },
                AgentEvent::MutationFinished {
                    session_id: loop_id.clone(),
                    turn_id: None,
                    mutator: "automatic-compaction".into(),
                    dirty: true,
                    metadata,
                },
            ] {
                observer.handle_event(&ObservedEvent {
                    session_id: Arc::new(loop_id.clone()),
                    event,
                });
            }
            let mut updates = Vec::new();
            while let Ok(AcpClientMessage::SessionNotification(notification)) = messages.try_recv()
            {
                updates.push(notification.update);
            }
            if supported {
                assert!(matches!(
                    updates.as_slice(),
                    [
                        SessionUpdate::CompactionUpdate(_),
                        SessionUpdate::CompactionSummaryChunk(_),
                        SessionUpdate::CompactionUpdate(_)
                    ]
                ));
            } else {
                assert!(updates.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn hook_message_uses_registered_v1_observer_notice_sink() {
        let integration = AcpIntegration::builder()
            .name("hook-message-test")
            .approval_resolver(AutoDenyResolver)
            .build()
            .unwrap();
        let session_id = agentkit_acp::SessionId::new("v1-hook-message-test");
        let (client, mut messages) = AcpClientHandle::channel();
        let observer = ResponseInterruptionNoticeObserver::new(
            integration,
            client,
            session_id.clone(),
            legacy_activity(session_id.clone(), |_| Ok(())),
        );
        let (hooks, backend) = crate::ahp::test_support::hooks(vec![
            crate::ahp::test_support::intercept(&["context.compact.before"]),
        ]);
        let _observer =
            observer.with_hook_messages(Some(&hooks), hook_notices::HookNotices::default(), false);
        backend.respond(
            "context.compact.before",
            json!([{"type": "message", "text": "Compaction hook notice\nSecond line"}]),
        );
        hooks
            .compact_before(&session_id.to_string(), &[], true, "summarize", None)
            .await;

        let AcpClientMessage::SessionNotification(notification) = messages.try_recv().unwrap()
        else {
            panic!("expected hook notification");
        };
        assert_eq!(notification.session_id, session_id);
        let SessionUpdate::Notice(notice) = notification.update else {
            panic!("hook message must use the v1 notice presentation");
        };
        assert_eq!(notice.severity, NoticeSeverity::Info);
        assert_eq!(notice.title, "Compaction hook notice\nSecond line");
        assert_eq!(notice.description, None);
        assert!(messages.try_recv().is_err());
    }

    #[tokio::test]
    async fn v1_startup_hook_failure_waits_for_activation_and_requires_notices_capability() {
        use crate::ahp::test_support::{UnreachableBackend, hooks_with_backend, observe};

        let root = tempfile::tempdir().unwrap();
        let integration = AcpIntegration::builder()
            .name("startup-hook-failure-test")
            .approval_resolver(AutoDenyResolver)
            .build()
            .unwrap();
        let server = Server::new(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            integration.clone(),
            SessionRegistry::new(),
        );
        let event = "session.start";
        for (capabilities, supported) in [
            (json!({}), false),
            (json!({"session": null}), false),
            (json!({"session": {}}), false),
            (json!({"session": {"notices": null}}), false),
            (json!({"session": {"notices": {}}}), true),
        ] {
            server
                .initialize(
                    serde_json::from_value(json!({
                        "protocolVersion": 1, "clientCapabilities": capabilities,
                    }))
                    .unwrap(),
                )
                .await;
            let notices = hook_notices::HookNotices::default();
            let session_id = agentkit_acp::SessionId::new("v1-startup-hook-failure-test");
            let (client, mut messages) = AcpClientHandle::channel();
            let hooks = hooks_with_backend(vec![observe(&[event])], Arc::new(UnreachableBackend));
            let _observer = ResponseInterruptionNoticeObserver::new(
                integration.clone(),
                client.clone(),
                session_id.clone(),
                legacy_activity(session_id.clone(), |_| Ok(())),
            )
            .with_hook_messages(
                Some(&hooks),
                notices.clone(),
                server.notices_supported.load(Ordering::Acquire),
            );
            let adapter = crate::ahp::HookedAdapter::new(
                CancelAdapter,
                Some(hooks.clone()),
                agenthooksprotocol::SessionStartInputTrigger::Startup,
            )
            .with_background_session_start(true);
            let _session = adapter
                .start_session(SessionConfig::new(session_id.to_string()).without_cache())
                .await
                .unwrap();
            hooks
                .wait_session_start(&session_id.to_string())
                .await
                .unwrap();
            assert!(messages.try_recv().is_err());

            notices.activate(|level, text| notify_hook_message(&client, &session_id, level, text));
            if supported {
                let AcpClientMessage::SessionNotification(notification) =
                    messages.try_recv().unwrap()
                else {
                    panic!("expected hook notification");
                };
                assert_eq!(notification.session_id, session_id);
                let SessionUpdate::Notice(notice) = notification.update else {
                    panic!("expected hook failure notice");
                };
                assert_eq!(notice.severity, NoticeSeverity::Warning);
                assert!(notice.title.contains(event));
                let description = notice.description.unwrap();
                assert!(description.contains("dev.kit.test"));
                assert!(description.contains("Check the configured command or endpoint"));
                assert!(!description.contains("private backend detail"));
            }
            assert!(messages.try_recv().is_err());
        }
    }

    #[test]
    fn follow_up_separates_only_the_first_visible_v1_chunk() {
        let separate = AtomicBool::new(false);
        let text = |value: &str| ContentChunk::new(ContentBlock::Text(TextContent::new(value)));
        let message = |value: &str| {
            let mut update = SessionUpdate::AgentMessageChunk(text(value));
            separate_follow_up(&mut update, &separate);
            let SessionUpdate::AgentMessageChunk(chunk) = update else {
                unreachable!()
            };
            let ContentBlock::Text(text) = chunk.content else {
                unreachable!()
            };
            text.text
        };
        assert_eq!(message("cut"), "cut");
        assert_eq!(message("off"), "off");
        separate.store(true, Ordering::Release);
        separate_follow_up(
            &mut SessionUpdate::AgentThoughtChunk(text("checking")),
            &separate,
        );
        assert_eq!(message(""), "");
        assert_eq!(message("One check"), "\n\nOne check");
        assert_eq!(message(" failed."), " failed.");
    }

    #[tokio::test]
    async fn response_interruption_marker_becomes_v1_warning_before_replacement() {
        let integration = AcpIntegration::builder()
            .name("response-interruption-test")
            .approval_resolver(AutoDenyResolver)
            .build()
            .unwrap();
        let session_id = agentkit_acp::SessionId::new("v1-interruption");
        let loop_session_id = AgentkitSessionId::new("v1-interruption-loop");
        let (client, mut messages) = AcpClientHandle::channel();
        integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                loop_session_id.clone(),
                client.clone(),
            ))
            .unwrap();
        let observer = ResponseInterruptionNoticeObserver::new(
            integration.clone(),
            client,
            session_id.clone(),
            test_activity(session_id.clone(), mpsc::unbounded_channel().0),
        );
        let emit = |event| {
            observer.handle_event(&ObservedEvent {
                session_id: Arc::new(loop_session_id.clone()),
                event,
            });
        };
        emit(AgentEvent::ResponseAttemptSuperseded);
        emit(AgentEvent::ContentDelta(Delta::BeginPart {
            part_id: PartId::new("replacement"),
            kind: PartKind::Text,
        }));
        emit(AgentEvent::ContentDelta(Delta::AppendText {
            part_id: PartId::new("replacement"),
            chunk: "fresh response".into(),
        }));

        let Some(AcpClientMessage::SessionNotification(notice)) = messages.recv().await else {
            panic!("expected interruption notice");
        };
        let SessionUpdate::Notice(notice) = notice.update else {
            panic!("expected notice before replacement output");
        };
        assert_eq!(notice.severity, NoticeSeverity::Warning);
        assert_eq!(notice.title, "Response interrupted");

        let Some(AcpClientMessage::SessionNotification(replacement)) = messages.recv().await else {
            panic!("expected replacement output");
        };
        assert!(matches!(
            replacement.update,
            SessionUpdate::AgentMessageChunk(chunk)
                if matches!(&chunk.content, ContentBlock::Text(text) if text.text == "fresh response")
        ));
        integration.unbind_session(&session_id).unwrap();
    }

    #[test]
    fn dropping_an_in_flight_binding_guard_releases_the_durable_identity() {
        let integration = Arc::new(
            AcpIntegration::builder()
                .name("binding-guard-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap(),
        );
        let session_id = agentkit_acp::SessionId::new("s-binding-guard");
        let agentkit_session_id = AgentkitSessionId::new("s-binding-guard");
        let (client, _messages) = AcpClientHandle::channel();
        integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                agentkit_session_id.clone(),
                client,
            ))
            .unwrap();

        drop(SessionBindingGuard::new(
            Arc::clone(&integration),
            session_id.clone(),
        ));

        let (client, _messages) = AcpClientHandle::channel();
        integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                agentkit_session_id,
                client,
            ))
            .expect("dropped request left the durable identity bound");
        integration.unbind_session(&session_id).unwrap();
    }

    pub(super) struct ScriptAdapter {
        pub(super) turns: Arc<AtomicUsize>,
        pub(super) user_items_seen: Arc<AtomicUsize>,
        pub(super) notification_items_seen: Arc<AtomicUsize>,
    }

    pub(super) struct ScriptSession {
        turns: Arc<AtomicUsize>,
        user_items_seen: Arc<AtomicUsize>,
        notification_items_seen: Arc<AtomicUsize>,
    }

    pub(super) struct ScriptTurn {
        events: VecDeque<ModelTurnEvent>,
    }

    struct CancelAdapter;
    struct CancelSession;

    impl ModelAdapter for CancelAdapter {
        type Session = CancelSession;

        async fn start_session(&self, _config: SessionConfig) -> Result<Self::Session, LoopError> {
            Ok(CancelSession)
        }
    }

    impl ModelSession for CancelSession {
        type Turn = ScriptTurn;

        async fn begin_turn(
            &mut self,
            _request: TurnRequest,
            _cancellation: Option<&TurnCancellation>,
        ) -> Result<Self::Turn, LoopError> {
            Err(LoopError::Cancelled)
        }
    }

    impl ModelAdapter for ScriptAdapter {
        type Session = ScriptSession;

        async fn start_session(&self, _config: SessionConfig) -> Result<Self::Session, LoopError> {
            Ok(ScriptSession {
                turns: Arc::clone(&self.turns),
                user_items_seen: Arc::clone(&self.user_items_seen),
                notification_items_seen: Arc::clone(&self.notification_items_seen),
            })
        }
    }

    impl ModelSession for ScriptSession {
        type Turn = ScriptTurn;

        async fn begin_turn(
            &mut self,
            request: TurnRequest,
            _cancellation: Option<&TurnCancellation>,
        ) -> Result<Self::Turn, LoopError> {
            let turn = self.turns.fetch_add(1, Ordering::SeqCst) + 1;
            self.user_items_seen.store(
                request
                    .transcript
                    .iter()
                    .filter(|item| item.kind == ItemKind::User)
                    .count(),
                Ordering::SeqCst,
            );
            self.notification_items_seen.store(
                request
                    .transcript
                    .iter()
                    .filter(|item| item.kind == ItemKind::Notification)
                    .count(),
                Ordering::SeqCst,
            );
            let called = request.transcript.iter().any(|item| {
                item.parts
                    .iter()
                    .any(|part| matches!(part, Part::ToolCall(_)))
            });
            let events = if turn >= 3 {
                let text = "autonomous background completion";
                VecDeque::from([
                    ModelTurnEvent::Delta(Delta::BeginPart {
                        part_id: PartId::new("answer"),
                        kind: PartKind::Text,
                    }),
                    ModelTurnEvent::Delta(Delta::AppendText {
                        part_id: PartId::new("answer"),
                        chunk: text.into(),
                    }),
                    ModelTurnEvent::Finished(Box::new(ModelTurnResult {
                        model: None,
                        response_id: None,
                        finish_reason: FinishReason::Completed,
                        output_items: vec![Item::text(ItemKind::Assistant, text).into()],
                        usage: None,
                        metadata: MetadataMap::new(),
                    })),
                ])
            } else if called {
                let text = "compose detached";
                VecDeque::from([
                    ModelTurnEvent::Delta(Delta::BeginPart {
                        part_id: PartId::new("detached"),
                        kind: PartKind::Text,
                    }),
                    ModelTurnEvent::Delta(Delta::AppendText {
                        part_id: PartId::new("detached"),
                        chunk: text.into(),
                    }),
                    ModelTurnEvent::Finished(Box::new(ModelTurnResult {
                        model: None,
                        response_id: None,
                        finish_reason: FinishReason::Completed,
                        output_items: vec![Item::text(ItemKind::Assistant, text).into()],
                        usage: None,
                        metadata: MetadataMap::new(),
                    })),
                ])
            } else {
                let call = ToolCallPart {
                    id: ToolCallId::new("background-call"),
                    name: agentkit_tool_compose::COMPOSE_TOOL_NAME.into(),
                    input: json!({}),
                    metadata: MetadataMap::new(),
                };
                VecDeque::from([
                    ModelTurnEvent::ToolCall(call.clone()),
                    ModelTurnEvent::Finished(Box::new(ModelTurnResult {
                        model: None,
                        response_id: None,
                        finish_reason: FinishReason::ToolCall,
                        output_items: vec![
                            Item::new(ItemKind::Assistant, vec![Part::ToolCall(call)]).into(),
                        ],
                        usage: None,
                        metadata: MetadataMap::new(),
                    })),
                ])
            };
            Ok(ScriptTurn { events })
        }
    }

    impl ModelTurn for ScriptTurn {
        async fn next_event(
            &mut self,
            _cancellation: Option<&TurnCancellation>,
        ) -> Result<Option<ModelTurnEvent>, LoopError> {
            Ok(self.events.pop_front())
        }
    }

    fn blocking_tools(entered: &Arc<AtomicBool>, release: &Arc<Notify>) -> ToolRegistry {
        ToolRegistry::new().with(BlockingTool {
            spec: ToolSpec {
                name: ToolName::new(agentkit_tool_compose::COMPOSE_TOOL_NAME),
                description: "controlled compose tool".into(),
                input_schema: json!({"type": "object", "additionalProperties": false}),
                output_schema: None,
                annotations: ToolAnnotations::default(),
                metadata: MetadataMap::new(),
            },
            entered: Arc::clone(entered),
            release: Arc::clone(release),
        })
    }

    pub(super) struct BlockingTool {
        pub(super) spec: ToolSpec,
        pub(super) entered: Arc<AtomicBool>,
        pub(super) release: Arc<Notify>,
    }

    #[async_trait]
    impl Tool for BlockingTool {
        fn spec(&self) -> &ToolSpec {
            &self.spec
        }

        async fn invoke(
            &self,
            request: agentkit_tools_core::ToolRequest,
            _ctx: &mut ToolContext<'_>,
        ) -> Result<ToolResult, agentkit_tools_core::ToolError> {
            self.entered.store(true, Ordering::SeqCst);
            self.release.notified().await;
            Ok(ToolResult {
                result: ToolResultPart {
                    call_id: request.call_id,
                    output: ToolOutput::Text("background done".into()),
                    is_error: false,
                    metadata: MetadataMap::new(),
                },
                duration: None,
                metadata: MetadataMap::new(),
            })
        }
    }

    struct FinishBackgroundOnDrop {
        jobs: BackgroundJobs,
        call_id: String,
    }

    impl Drop for FinishBackgroundOnDrop {
        fn drop(&mut self) {
            self.jobs.finish_for_test(&self.call_id);
        }
    }

    struct NonCooperativeTool {
        spec: ToolSpec,
        entered: Arc<AtomicBool>,
        jobs: BackgroundJobs,
    }

    #[async_trait]
    impl Tool for NonCooperativeTool {
        fn spec(&self) -> &ToolSpec {
            &self.spec
        }

        async fn invoke(
            &self,
            request: ToolRequest,
            _ctx: &mut ToolContext<'_>,
        ) -> Result<ToolResult, agentkit_tools_core::ToolError> {
            let _finish = FinishBackgroundOnDrop {
                jobs: self.jobs.clone(),
                call_id: request.call_id.to_string(),
            };
            self.entered.store(true, Ordering::SeqCst);
            std::future::pending::<()>().await;
            unreachable!()
        }
    }

    struct FailingBackgroundTool {
        spec: ToolSpec,
        jobs: BackgroundJobs,
    }

    #[async_trait]
    impl Tool for FailingBackgroundTool {
        fn spec(&self) -> &ToolSpec {
            &self.spec
        }

        async fn invoke(
            &self,
            request: ToolRequest,
            _ctx: &mut ToolContext<'_>,
        ) -> Result<ToolResult, agentkit_tools_core::ToolError> {
            let _finish = FinishBackgroundOnDrop {
                jobs: self.jobs.clone(),
                call_id: request.call_id.to_string(),
            };
            Err(agentkit_tools_core::ToolError::Unavailable(
                "fast failure".into(),
            ))
        }
    }

    fn background_task_context(executor: Arc<dyn ToolExecutor>) -> TaskStartContext {
        TaskStartContext {
            executor,
            tool_context: OwnedToolContext {
                session_id: agentkit_core::SessionId::new("background-session"),
                turn_id: agentkit_core::TurnId::new("background-turn"),
                metadata: MetadataMap::new(),
                permissions: Arc::new(AllowAllPermissions),
                resources: Arc::new(()),
                cancellation: None,
                execution_scope: None,
                approved_request: None,
            },
        }
    }

    fn background_task_request(call_id: &str, tool_name: &str) -> TaskLaunchRequest {
        TaskLaunchRequest::plain(
            None,
            ToolRequest {
                call_id: ToolCallId::new(call_id),
                tool_name: ToolName::new(tool_name),
                input: json!({}),
                session_id: agentkit_core::SessionId::new("background-session"),
                turn_id: agentkit_core::TurnId::new("background-turn"),
                metadata: MetadataMap::new(),
            },
        )
    }

    pub(super) async fn start_non_cooperative_background(
        call_id: &str,
    ) -> (BackgroundJobs, TaskManagerHandle) {
        let jobs = BackgroundJobs::default();
        jobs.register_foreground_for_test(call_id);
        assert_eq!(jobs.detach(call_id), Some(DetachRegistration::Registered));
        let entered = Arc::new(AtomicBool::new(false));
        let tools = ToolRegistry::new().with(NonCooperativeTool {
            spec: ToolSpec {
                name: ToolName::new("non-cooperative"),
                description: "ignores cooperative cancellation".into(),
                input_schema: json!({"type": "object"}),
                output_schema: None,
                annotations: ToolAnnotations::default(),
                metadata: MetadataMap::new(),
            },
            entered: Arc::clone(&entered),
            jobs: jobs.clone(),
        });
        let executor: Arc<dyn ToolExecutor> = Arc::new(BasicToolExecutor::new([
            Arc::new(tools) as Arc<dyn ToolSource>
        ]));
        let manager =
            AsyncTaskManager::new().routing(|_request: &ToolRequest| RoutingDecision::Background);
        let tasks = manager.handle();
        manager
            .start_task(
                background_task_request(call_id, "non-cooperative"),
                background_task_context(executor),
            )
            .await
            .unwrap();
        timeout(Duration::from_secs(1), async {
            while !entered.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("non-cooperative task did not start");
        (jobs, tasks)
    }

    #[tokio::test]
    async fn set_config_rejects_poisoned_session_map_without_queueing_switch() {
        let root = tempfile::tempdir().unwrap();
        let server = Server::new(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            AcpIntegration::builder()
                .name("poison-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap(),
            SessionRegistry::new(),
        );
        let session_id = agentkit_acp::SessionId::new("poisoned-session");
        let (client, _messages) = AcpClientHandle::channel();
        server
            .integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                AgentkitSessionId::new("poisoned-session"),
                client,
            ))
            .unwrap();
        let (commands, mut received) = mpsc::channel(1);
        let (persistence, changes) = mpsc::channel(1);
        server.sessions.lock().unwrap().insert(
            session_id.clone(),
            SessionHandle {
                cwd: server.runtime.root().to_path_buf(),
                subagents: None,
                token: 1,
                commands,
                persistence,
                background_jobs: BackgroundJobs::default(),
                structured_completion: false,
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
            server.set_config(SetSessionConfigOptionRequest::new(
                session_id.clone(),
                "persistent",
                "off",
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
        for id in [session_id, agentkit_acp::SessionId::new("missing-session")] {
            let error = timeout(
                Duration::from_secs(1),
                server.set_config(SetSessionConfigOptionRequest::new(
                    id,
                    MODEL_CONFIG_ID,
                    "openai-subscription:gpt-5.4-mini",
                )),
            )
            .await
            .expect("poison must return an error without waiting for the actor")
            .unwrap_err();
            assert_eq!(error.code, agent_client_protocol::ErrorCode::INTERNAL_ERROR);
            assert_eq!(
                error.data,
                Some(serde_json::json!(AcpRuntimeError::ClientClosed.to_string()))
            );
        }
        assert!(server.sessions.is_poisoned());
        assert!(matches!(
            received.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn depth_zero_cancel_leaves_detached_background_running() {
        root_cancel(false).await;
    }

    #[tokio::test]
    async fn structured_cancel_interrupts_before_waiting_for_background_cleanup() {
        root_cancel(true).await;
    }

    async fn root_cancel(structured: bool) {
        let (jobs, tasks) = start_non_cooperative_background("root-call").await;
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let integration = AcpIntegration::builder()
            .name("root-cancel-test")
            .approval_resolver(AutoDenyResolver)
            .build()
            .unwrap();
        let session_id = agentkit_acp::SessionId::new("root-cancel-session");
        let (client, _messages) = AcpClientHandle::channel();
        integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                AgentkitSessionId::new("root-cancel-session"),
                client,
            ))
            .unwrap();
        let server = Server::new(runtime, integration, SessionRegistry::new());
        let (commands, mut received) = mpsc::channel(1);
        server.sessions.lock().unwrap().insert(
            session_id.clone(),
            SessionHandle {
                cwd: server.runtime.root().to_path_buf(),
                subagents: None,
                token: 1,
                commands,
                persistence: mpsc::channel(1).0,
                background_jobs: jobs.clone(),
                structured_completion: structured,
                tasks: tasks.clone(),
            },
        );

        let checkpoint = server
            .integration
            .cancellation_handle(&session_id)
            .unwrap()
            .checkpoint();
        let mut cancel = std::pin::pin!(server.cancel(CancelNotification::new(session_id)));
        if structured {
            assert!(futures_util::poll!(&mut cancel).is_pending());
            assert!(
                checkpoint.is_cancelled(),
                "interruption must precede cleanup"
            );
        }
        cancel.await.unwrap();
        assert!(matches!(received.recv().await, Some(Command::Cancel)));
        if !structured {
            assert!(!jobs.is_cancelled_for_test("root-call"));
            assert!(!tasks.list_running().await.is_empty());
            cancel_background_jobs(&tasks, &jobs).await;
        }
        timeout(
            Duration::from_secs(1),
            settle_background_jobs(&tasks, &jobs),
        )
        .await
        .unwrap()
        .unwrap();
    }

    #[tokio::test]
    async fn settlement_wakes_on_activity_when_task_event_guard_is_disabled() {
        let jobs = BackgroundJobs::default();
        jobs.register_foreground_for_test("foreground-call");
        let manager = AsyncTaskManager::new();
        let tasks = manager.handle();
        let mut settlement = std::pin::pin!(settle_background_jobs(&tasks, &jobs));
        // There is active foreground work, but no background task or terminal
        // debt. Only a fresh activity generation can wake this settlement.
        assert!(futures_util::poll!(&mut settlement).is_pending());
        jobs.finish_for_test("foreground-call");
        assert!(
            timeout(Duration::from_secs(1), settlement)
                .await
                .unwrap()
                .unwrap()
        );
        assert!(!jobs.activity().active);
    }

    #[tokio::test]
    async fn failed_background_terminal_settles_after_fast_completion() {
        let jobs = BackgroundJobs::default();
        jobs.register_foreground_for_test("failed-call");
        assert_eq!(
            jobs.detach("failed-call"),
            Some(DetachRegistration::Registered)
        );
        let tools = ToolRegistry::new().with(FailingBackgroundTool {
            spec: ToolSpec {
                name: ToolName::new("fast-failure"),
                description: "fails immediately".into(),
                input_schema: json!({"type": "object"}),
                output_schema: None,
                annotations: ToolAnnotations::default(),
                metadata: MetadataMap::new(),
            },
            jobs: jobs.clone(),
        });
        let executor: Arc<dyn ToolExecutor> = Arc::new(BasicToolExecutor::new([
            Arc::new(tools) as Arc<dyn ToolSource>
        ]));
        let manager =
            AsyncTaskManager::new().routing(|_request: &ToolRequest| RoutingDecision::Background);
        let tasks = manager.handle();
        manager
            .start_task(
                background_task_request("failed-call", "fast-failure"),
                background_task_context(executor),
            )
            .await
            .unwrap();

        assert!(
            timeout(
                Duration::from_secs(1),
                settle_background_jobs(&tasks, &jobs)
            )
            .await
            .expect("failed background terminal did not settle")
            .unwrap()
        );
        assert!(tasks.list_running().await.is_empty());
    }

    #[tokio::test]
    async fn non_cooperative_background_is_force_cancelled_before_settlement() {
        let (jobs, tasks) = start_non_cooperative_background("stuck-call").await;

        timeout(
            Duration::from_secs(1),
            cancel_background_jobs(&tasks, &jobs),
        )
        .await
        .expect("bounded background cancellation hung");
        assert!(tasks.list_running().await.is_empty());
        assert!(
            timeout(
                Duration::from_secs(1),
                settle_background_jobs(&tasks, &jobs)
            )
            .await
            .expect("forced cancellation did not settle")
            .unwrap()
        );
    }

    #[tokio::test]
    async fn cancelled_driver_returns_normal_cancelled_prompt_response() {
        let integration = Arc::new(
            AcpIntegration::builder()
                .name("cancel-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap(),
        );
        let acp_session_id = agentkit_acp::SessionId::new("s-cancel-session");
        let agentkit_session_id = AgentkitSessionId::new("s-cancel-session");
        let (client, mut messages) = AcpClientHandle::channel();
        let output = PromptOutput::new(client.clone());
        integration
            .bind_session(AcpSessionBinding::new(
                acp_session_id.clone(),
                agentkit_session_id.clone(),
                client,
            ))
            .unwrap();
        let drain = tokio::spawn(async move {
            while let Some(message) = messages.recv().await {
                if let AcpClientMessage::Flush { response } = message {
                    let _ = response.send(());
                }
            }
        });
        let mut driver = Agent::builder()
            .model(CancelAdapter)
            .observer(integration.as_ref().clone())
            .build()
            .unwrap()
            .start(SessionConfig::new(agentkit_session_id).without_cache())
            .await
            .unwrap();

        let task_manager = AsyncTaskManager::new();
        let tasks = task_manager.handle();
        let background_jobs = BackgroundJobs::default();
        let mut skill_catalog = skill_catalog::SkillCatalogMonitor::new(&[]).unwrap();
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let response = drive_runtime_prompt(
            &acp_session_id,
            &runtime,
            &integration,
            &mut skill_catalog,
            &mut driver,
            PromptRequest::new(
                acp_session_id.clone(),
                vec![agentkit_acp::ContentBlock::Text(
                    agentkit_acp::TextContent::new("cancel me"),
                )],
            ),
            &tasks,
            &background_jobs,
            false,
            &output,
            None,
            &legacy_activity(acp_session_id.clone(), |_| Ok(())),
        )
        .await
        .expect("cancellation must be an ACP response, not an RPC error");

        assert_eq!(
            agentkit_acp::finish_reason_to_stop_reason(&response).unwrap(),
            StopReason::Cancelled
        );
        drain.abort();
    }

    #[tokio::test]
    async fn prompt_without_coordinator_refreshes_plugin_skill_catalog() {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("config.toml");
        std::fs::write(&config, "").unwrap();
        let plugins = crate::plugins::PluginRuntime::load(
            config.clone(),
            root.path().to_path_buf(),
            root.path().join("cache"),
            root.path().join("data"),
        )
        .await
        .unwrap();
        let runtime = Runtime::with_plugin_runtime(
            Runtime::new(root.path(), "gpt-5.4").unwrap(),
            Some(plugins),
        )
        .unwrap();
        let runtime = Runtime::with_mcp_config(
            runtime,
            None,
            Vec::new(),
            false,
            crate::tools::mcp::CredentialStorage::Memory,
        )
        .await
        .unwrap();
        let baseline = runtime.current_skills().await.unwrap();
        let mut skill_catalog = skill_catalog::SkillCatalogMonitor::new(&baseline.skills).unwrap();
        drop(baseline);

        let package = root.path().join("plugin");
        let skill = package.join("skills/live-skill");
        std::fs::create_dir_all(&skill).unwrap();
        std::fs::write(
            package.join("plugin.json"),
            r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"live-plugin"}"#,
        )
        .unwrap();
        std::fs::write(
            skill.join("SKILL.md"),
            "---\nname: live-skill\ndescription: Live skill.\n---\nbody\n",
        )
        .unwrap();
        std::fs::write(
            &config,
            format!(
                "[plugins.live]\nsource = 'path'\npath = '{}'\n",
                package.display()
            ),
        )
        .unwrap();

        let integration = Arc::new(
            AcpIntegration::builder()
                .name("plugin-refresh-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap(),
        );
        let acp_session_id = agentkit_acp::SessionId::new("s-plugin-refresh");
        let agentkit_session_id = AgentkitSessionId::new("s-plugin-refresh");
        let (client, mut messages) = AcpClientHandle::channel();
        let output = PromptOutput::new(client.clone());
        integration
            .bind_session(AcpSessionBinding::new(
                acp_session_id.clone(),
                agentkit_session_id.clone(),
                client,
            ))
            .unwrap();
        let drain = tokio::spawn(async move {
            while let Some(message) = messages.recv().await {
                if let AcpClientMessage::Flush { response } = message {
                    let _ = response.send(());
                }
            }
        });
        let turns = Arc::new(AtomicUsize::new(2));
        let notification_items_seen = Arc::new(AtomicUsize::new(0));
        let mut driver = Agent::builder()
            .model(ScriptAdapter {
                turns,
                user_items_seen: Arc::new(AtomicUsize::new(0)),
                notification_items_seen: Arc::clone(&notification_items_seen),
            })
            .observer(integration.as_ref().clone())
            .build()
            .unwrap()
            .start(SessionConfig::new(agentkit_session_id).without_cache())
            .await
            .unwrap();
        let task_manager = AsyncTaskManager::new();
        let tasks = task_manager.handle();
        let response = drive_runtime_prompt(
            &acp_session_id,
            &runtime,
            &integration,
            &mut skill_catalog,
            &mut driver,
            PromptRequest::new(
                acp_session_id.clone(),
                vec![agentkit_acp::ContentBlock::Text(
                    agentkit_acp::TextContent::new("use the new skill"),
                )],
            ),
            &tasks,
            &BackgroundJobs::default(),
            false,
            &output,
            None,
            &legacy_activity(acp_session_id.clone(), |_| Ok(())),
        )
        .await
        .unwrap();
        assert_eq!(response, FinishReason::Completed);
        assert_eq!(notification_items_seen.load(Ordering::SeqCst), 1);
        drain.abort();

        // Once polling is live, ordinary input uses the published copy. A
        // slash invocation must instead see removal at the path source.
        let _catalog = runtime.subscribe_catalog().await;
        let mut items = [Item::text(ItemKind::User, "/live-skill")];
        skill_catalog::prepare_items(&runtime, &mut items)
            .await
            .unwrap();
        assert!(matches!(&items[0].parts[0], Part::Text(text) if text.text.contains("body")));
        std::fs::remove_dir_all(&skill).unwrap();
        let mut items = [Item::text(ItemKind::User, "/live-skill")];
        skill_catalog::prepare_items(&runtime, &mut items)
            .await
            .unwrap();
        assert!(matches!(&items[0].parts[0], Part::Text(text) if text.text == "/live-skill"));
    }

    #[derive(Clone)]
    struct BrokenStream {
        visible: bool,
        interrupted: Option<Vec<Arc<Item>>>,
        release: Arc<Notify>,
        detach: bool,
    }

    impl ModelAdapter for BrokenStream {
        type Session = Self;

        async fn start_session(&self, _: SessionConfig) -> Result<Self, LoopError> {
            Ok(self.clone())
        }
    }

    impl ModelSession for BrokenStream {
        type Turn = ScriptTurn;

        async fn begin_turn(
            &mut self,
            mut request: TurnRequest,
            _: Option<&TurnCancellation>,
        ) -> Result<ScriptTurn, LoopError> {
            let follow_up = crate::ExecutionModes {
                persistent: true,
                ..Default::default()
            }
            .apply(&mut request);
            let mut script = ScriptSession {
                turns: Default::default(),
                user_items_seen: Default::default(),
                notification_items_seen: Default::default(),
            };
            if std::mem::take(&mut self.detach) {
                return script.begin_turn(request, None).await;
            }
            if !self.visible && request.transcript.last().unwrap().kind == ItemKind::User {
                return Err(agentkit_loop::inference::StopReason::InvalidInput.error());
            }
            self.release.notify_one();
            match &mut self.interrupted {
                None => {
                    if self.visible {
                        self.interrupted = Some(Vec::new());
                        return Ok(ScriptTurn {
                            events: VecDeque::from([
                                ModelTurnEvent::Delta(Delta::BeginPart {
                                    part_id: PartId::new("partial"),
                                    kind: PartKind::Text,
                                }),
                                ModelTurnEvent::Delta(Delta::AppendText {
                                    part_id: PartId::new("partial"),
                                    chunk: "partial".into(),
                                }),
                            ]),
                        });
                    }
                    self.interrupted = Some(request.transcript);
                    return Ok(ScriptTurn {
                        events: VecDeque::new(),
                    });
                }
                Some(previous) if !previous.is_empty() => {
                    assert_eq!(&request.transcript, previous);
                    previous.clear();
                }
                Some(_) => assert_eq!(
                    request.transcript.last().unwrap().kind,
                    ItemKind::Notification
                ),
            }
            assert!(
                !request
                    .transcript
                    .iter()
                    .any(|item| crate::modes::is_marker(item))
            );
            let mut turn = script.begin_turn(request, None).await?;
            let mut finished = turn.events.pop_back();
            follow_up.stamp(&mut finished);
            turn.events.extend(finished);
            Ok(turn)
        }
    }

    #[tokio::test]
    async fn persistent_replay_does_not_consume_unrelated_results() {
        check_interrupted_worker(false).await;
    }

    #[tokio::test]
    async fn persistent_irrevocable_output_requires_a_detached_result() {
        check_interrupted_worker(true).await;
    }

    async fn check_interrupted_worker(visible: bool) {
        for (detach, settle_handoff) in [(false, false), (true, false), (false, true), (true, true)]
        {
            let entered = Arc::new(AtomicBool::new(false));
            let release = Arc::new(Notify::new());
            let manager =
                AsyncTaskManager::new().routing(|_: &agentkit_tools_core::ToolRequest| {
                    RoutingDecision::ForegroundThenDetachAfter(Duration::ZERO)
                });
            let tasks = manager.handle();
            let tools = blocking_tools(&entered, &release);
            let mut driver = Agent::builder()
                .model(BrokenStream {
                    visible,
                    release,
                    detach,
                    interrupted: None,
                })
                .add_tool_source(tools)
                .task_manager(manager)
                .input(vec![Item::text(ItemKind::User, "start")])
                .build()
                .unwrap()
                .start(SessionConfig::new("persistent-stream").without_cache())
                .await
                .unwrap();
            let jobs = BackgroundJobs::default();
            let cancellation = agentkit_core::CancellationController::new()
                .handle()
                .checkpoint();
            let result = timeout(Duration::from_secs(3), async {
                let mut progress = PromptSteps::default();
                loop {
                    let step = match prompt_step(
                        &mut driver,
                        &cancellation,
                        true,
                        settle_handoff,
                        Some((&tasks, &jobs)),
                        &mut progress,
                    )
                    .await
                    {
                        Ok(None) => continue,
                        Ok(Some(step)) => Ok(step),
                        Err(error) => Err(error),
                    };
                    match &step {
                        Ok(LoopStep::Interrupt(LoopInterrupt::AfterToolResult(_))) => continue,
                        Ok(LoopStep::Finished(r)) if r.finish_reason == FinishReason::ToolCall => {
                            continue;
                        }
                        _ => break step,
                    }
                }
            })
            .await
            .unwrap();
            if detach {
                assert!(
                    matches!(result, Ok(LoopStep::Finished(r)) if crate::modes::is_handoff(&r))
                );
            } else {
                use agentkit_loop::ProviderFailureReason as Reason;
                let expected = if visible {
                    Reason::Protocol
                } else {
                    Reason::InvalidRequest
                };
                assert!(
                    matches!(result, Err(LoopError::ProviderFailure(f)) if f.reason == expected)
                );
            }
        }
    }

    #[derive(Clone)]
    struct TruncatedWorker;

    impl ModelAdapter for TruncatedWorker {
        type Session = Self;

        async fn start_session(&self, _: SessionConfig) -> Result<Self, LoopError> {
            Ok(self.clone())
        }
    }

    impl ModelSession for TruncatedWorker {
        type Turn = ScriptTurn;

        async fn begin_turn(
            &mut self,
            request: TurnRequest,
            _: Option<&TurnCancellation>,
        ) -> Result<ScriptTurn, LoopError> {
            let resumed = request
                .transcript
                .last()
                .is_some_and(|item| crate::modes::is_marker(item));
            assert_eq!(crate::compaction::pursuit::eligible(), !resumed);
            let mut event = ModelTurnEvent::Finished(Box::new(ModelTurnResult {
                model: None,
                response_id: None,
                finish_reason: if resumed {
                    FinishReason::Completed
                } else {
                    FinishReason::MaxTokens
                },
                output_items: vec![Item::text(ItemKind::Assistant, "work").into()],
                usage: None,
                metadata: MetadataMap::new(),
            }));
            if !resumed {
                crate::ExecutionModes {
                    persistent: true,
                    ..Default::default()
                }
                .follow_up()
                .stamp_event(&mut event);
            }
            Ok(ScriptTurn {
                events: VecDeque::from([event]),
            })
        }
    }

    #[tokio::test]
    async fn structured_root_resumes_truncated_worker_and_honors_preparation_cancel() {
        let id = agentkit_acp::SessionId::new("structured-worker");
        let loop_id = AgentkitSessionId::new("structured-worker");
        let integration = AcpIntegration::builder()
            .name("structured-worker")
            .approval_resolver(AutoDenyResolver)
            .build()
            .unwrap();
        let (client, mut messages) = AcpClientHandle::channel();
        let output = PromptOutput::new(client.clone());
        integration
            .bind_session(AcpSessionBinding::new(id.clone(), loop_id.clone(), client))
            .unwrap();
        let drain = tokio::spawn(async move {
            while let Some(message) = messages.recv().await {
                if let AcpClientMessage::Flush { response } = message {
                    let _ = response.send(());
                }
            }
        });
        let mut driver = Agent::builder()
            .model(TruncatedWorker)
            .build()
            .unwrap()
            .start(SessionConfig::new(loop_id).without_cache())
            .await
            .unwrap();
        let manager = AsyncTaskManager::new();
        let tasks = manager.handle();
        let jobs = BackgroundJobs::default();
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let mut skills = skill_catalog::SkillCatalogMonitor::new(&[]).unwrap();
        let activity = legacy_activity(id.clone(), |_| Ok(()));
        for cancel in [true, false] {
            let request = PromptRequest::new(
                id.clone(),
                vec![agentkit_acp::ContentBlock::Text(
                    agentkit_acp::TextContent::new("work"),
                )],
            );
            let mut prompt = std::pin::pin!(drive_runtime_prompt(
                &id,
                &runtime,
                &integration,
                &mut skills,
                &mut driver,
                request,
                &tasks,
                &jobs,
                true,
                &output,
                None,
                &activity
            ));
            jobs.register_foreground_for_test("prior");
            assert!(futures_util::poll!(&mut prompt).is_pending());
            if cancel {
                integration.interrupt_session(&id).unwrap();
            }
            jobs.finish_for_test("prior");
            let reason = timeout(Duration::from_secs(2), prompt)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                reason,
                if cancel {
                    FinishReason::Cancelled
                } else {
                    FinishReason::Completed
                }
            );
        }
        assert!(
            driver
                .snapshot()
                .transcript
                .iter()
                .any(|item| crate::modes::is_marker(item))
        );
        drain.abort();
    }

    #[tokio::test]
    async fn structured_prompt_waits_for_background_completion_and_synthesis() {
        structured_background_prompt(false).await;
    }

    #[tokio::test]
    async fn structured_prompt_synthesizes_results_settled_during_preparation() {
        structured_background_prompt(true).await;
    }

    async fn structured_background_prompt(prior_turn: bool) {
        let turns = Arc::new(AtomicUsize::new(0));
        let user_items_seen = Arc::new(AtomicUsize::new(0));
        let notification_items_seen = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicBool::new(false));
        let release = Arc::new(Notify::new());
        let integration = Arc::new(
            AcpIntegration::builder()
                .name("structured-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap(),
        );
        let acp_session_id = agentkit_acp::SessionId::new("s-structured-session");
        let agentkit_session_id = AgentkitSessionId::new("s-structured-session");
        let (client, mut messages) = AcpClientHandle::channel();
        let output = PromptOutput::new(client.clone());
        integration
            .bind_session(AcpSessionBinding::new(
                acp_session_id.clone(),
                agentkit_session_id.clone(),
                client,
            ))
            .unwrap();
        let drain = tokio::spawn(async move {
            while let Some(message) = messages.recv().await {
                if let AcpClientMessage::Flush { response } = message {
                    let _ = response.send(());
                }
            }
        });

        let task_manager = AsyncTaskManager::new()
            .routing(|_request: &agentkit_tools_core::ToolRequest| RoutingDecision::Foreground);
        let tasks = task_manager.handle();
        let tools = blocking_tools(&entered, &release);
        let mut driver = Agent::builder()
            .model(ScriptAdapter {
                turns: Arc::clone(&turns),
                user_items_seen,
                notification_items_seen,
            })
            .add_tool_source(tools)
            .task_manager(task_manager)
            .observer(integration.as_ref().clone())
            .build()
            .unwrap()
            .start(SessionConfig::new(agentkit_session_id).without_cache())
            .await
            .unwrap();
        let background_jobs = BackgroundJobs::default();
        let mut skill_catalog = skill_catalog::SkillCatalogMonitor::new(&[]).unwrap();
        let request = PromptRequest::new(
            acp_session_id.clone(),
            vec![agentkit_acp::ContentBlock::Text(
                agentkit_acp::TextContent::new("start one background call"),
            )],
        );
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let activity = legacy_activity(acp_session_id.clone(), |_| Ok(()));
        let prompt = async {
            let request = if prior_turn {
                // Like an autonomous turn, the first pass leaves detached work running.
                drive_runtime_prompt(
                    &acp_session_id,
                    &runtime,
                    &integration,
                    &mut skill_catalog,
                    &mut driver,
                    request,
                    &tasks,
                    &background_jobs,
                    false,
                    &output,
                    None,
                    &activity,
                )
                .await?;
                PromptRequest::new(
                    acp_session_id.clone(),
                    vec![agentkit_acp::ContentBlock::Text(
                        agentkit_acp::TextContent::new("another question"),
                    )],
                )
            } else {
                request
            };
            drive_runtime_prompt(
                &acp_session_id,
                &runtime,
                &integration,
                &mut skill_catalog,
                &mut driver,
                request,
                &tasks,
                &background_jobs,
                true,
                &output,
                None,
                &activity,
            )
            .await
        };
        tokio::pin!(prompt);

        timeout(Duration::from_secs(1), async {
            tokio::select! {
                response = &mut prompt => panic!("structured prompt resolved before its task started: {response:?}"),
                _ = async {
                    while !entered.load(Ordering::SeqCst) {
                        tokio::task::yield_now().await;
                    }
                    background_jobs.register_foreground_for_test("background-call");
                    assert!(detach_compose_call(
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
        .expect("structured prompt did not reach its provisional response");
        assert!(
            timeout(Duration::from_millis(20), &mut prompt)
                .await
                .is_err()
        );

        // The compose guard can disappear before the task manager publishes its
        // result. Structured completion must wait through that handoff.
        background_jobs.finish_for_test("background-call");
        assert!(
            timeout(Duration::from_millis(20), &mut prompt)
                .await
                .is_err(),
            "structured prompt crossed the terminal publication handoff early"
        );
        release.notify_one();
        let response = timeout(Duration::from_secs(1), &mut prompt)
            .await
            .expect("structured prompt did not synthesize the background result")
            .unwrap();
        assert_eq!(
            agentkit_acp::finish_reason_to_stop_reason(&response).unwrap(),
            StopReason::EndTurn
        );
        assert_eq!(turns.load(Ordering::SeqCst), if prior_turn { 4 } else { 3 });
        drain.abort();
    }

    #[tokio::test]
    async fn legacy_activity_ignores_empty_wakes_and_coalesces_real_continuations() {
        let session_id = agentkit_acp::SessionId::new("legacy-activity");
        let loop_id = AgentkitSessionId::new("legacy-activity-loop");
        let integration = AcpIntegration::builder()
            .name("legacy-activity-test")
            .approval_resolver(AutoDenyResolver)
            .build()
            .unwrap();
        let (client, mut messages) = AcpClientHandle::channel();
        let output = PromptOutput::new(client.clone());
        integration
            .bind_session(AcpSessionBinding::new(
                session_id.clone(),
                loop_id.clone(),
                client.clone(),
            ))
            .unwrap();
        let drain = tokio::spawn(async move {
            while let Some(message) = messages.recv().await {
                if let AcpClientMessage::Flush { response } = message {
                    let _ = response.send(());
                }
            }
        });
        let (notifications, mut states) = mpsc::unbounded_channel();
        let activity = test_activity(session_id.clone(), notifications);
        // Start the script at its plain content response, with no tool prerequisite.
        let turns = Arc::new(AtomicUsize::new(2));
        let mut driver = Agent::builder()
            .model(ScriptAdapter {
                turns: turns.clone(),
                user_items_seen: Arc::new(AtomicUsize::new(0)),
                notification_items_seen: Arc::new(AtomicUsize::new(0)),
            })
            .observer(ResponseInterruptionNoticeObserver::new(
                integration.clone(),
                client,
                session_id.clone(),
                activity.clone(),
            ))
            .build()
            .unwrap()
            .start(SessionConfig::new(loop_id).without_cache())
            .await
            .unwrap();

        for _ in 0..2 {
            drive_unsolicited(&session_id, &integration, &mut driver, &activity)
                .await
                .unwrap();
        }
        assert_eq!(turns.load(Ordering::SeqCst), 2);
        assert!(states.try_recv().is_err());

        driver
            .submit_input(vec![Item::notification("background result")])
            .unwrap();
        drive_unsolicited(&session_id, &integration, &mut driver, &activity)
            .await
            .unwrap();
        let started = states.try_recv().unwrap();
        let ended = states.try_recv().unwrap();
        assert!(started.active && !ended.active);
        assert_eq!(started.turn_id, 1);
        assert_eq!(started.turn_id, ended.turn_id);
        assert!(ended.error.is_none());
        drive_unsolicited(&session_id, &integration, &mut driver, &activity)
            .await
            .unwrap();
        assert_eq!(turns.load(Ordering::SeqCst), 3);
        assert!(states.try_recv().is_err());

        // Foreground uses the very same reducer, but retains standard v1 response
        // semantics without extension notifications (while sharing session activity IDs).
        driver
            .submit_input(vec![Item::text(ItemKind::User, "foreground")])
            .unwrap();
        let response = drive_finalized(
            &session_id,
            &integration,
            &mut driver,
            Some((
                &output,
                &AsyncTaskManager::new().handle(),
                &BackgroundJobs::default(),
                None,
            )),
            None,
            &activity,
        )
        .await
        .unwrap();
        activity.settle(None, None).unwrap();
        assert_eq!(
            agentkit_acp::finish_reason_to_stop_reason(&response).unwrap(),
            StopReason::EndTurn
        );
        assert!(states.try_recv().is_err());

        // Multiple logical turns drained within one autonomous interval do not
        // publish an intermediate terminal state or allocate another turn ID.
        let mut started = None;
        activity
            .execute(
                activity::ExecutionOrigin::Autonomous,
                async {
                    for text in ["first continuation", "second continuation"] {
                        driver.submit_input(vec![Item::notification(text)]).unwrap();
                        drive_finalized(
                            &session_id,
                            &integration,
                            &mut driver,
                            None,
                            None,
                            &activity,
                        )
                        .await
                        .unwrap();
                    }
                    let event = states.try_recv().unwrap();
                    assert!(event.active);
                    assert_eq!(event.turn_id, 3);
                    assert!(states.try_recv().is_err());
                    started = Some(event);
                    Err::<(), _>(AcpRuntimeError::Loop("terminal error".into()))
                },
                |_| None,
            )
            .await
            .unwrap_err();
        let started = started.unwrap();
        let ended = states.try_recv().unwrap();
        assert!(!ended.active);
        assert_eq!(ended.turn_id, started.turn_id);
        assert!(ended.error.as_deref().unwrap().contains("terminal error"));
        activity.settle(None, None).unwrap();
        assert!(states.try_recv().is_err());
        assert_eq!(turns.load(Ordering::SeqCst), 6);
        drain.abort();
    }

    #[tokio::test]
    async fn foreground_compose_detaches_out_of_band_and_completes_autonomously() {
        let turns = Arc::new(AtomicUsize::new(0));
        let user_items_seen = Arc::new(AtomicUsize::new(0));
        let notification_items_seen = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicBool::new(false));
        let release = Arc::new(Notify::new());
        let integration = Arc::new(
            AcpIntegration::builder()
                .name("actor-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap(),
        );
        let acp_session_id = agentkit_acp::SessionId::new("s-actor-session");
        let agentkit_session_id = AgentkitSessionId::new("s-actor-session");
        let (client, mut messages) = AcpClientHandle::channel();
        let cancellation = CancellationController::new();
        integration
            .bind_session(
                AcpSessionBinding::new(
                    acp_session_id.clone(),
                    agentkit_session_id.clone(),
                    client.clone(),
                )
                .cancellation(cancellation.clone()),
            )
            .unwrap();

        let (updates_tx, mut updates_rx) = mpsc::unbounded_channel();
        let drain = tokio::spawn(async move {
            while let Some(message) = messages.recv().await {
                match message {
                    AcpClientMessage::SessionNotification(notification) => {
                        let _ = updates_tx.send(notification);
                    }
                    AcpClientMessage::Flush { response } => {
                        let _ = response.send(());
                    }
                    AcpClientMessage::PermissionRequest { .. } => {
                        panic!("auto-deny must not ask the ACP client for permission");
                    }
                }
            }
        });

        let task_manager = AsyncTaskManager::new()
            .routing(|_request: &agentkit_tools_core::ToolRequest| RoutingDecision::Foreground);
        let tasks = task_manager.handle();
        let background_jobs = BackgroundJobs::default();
        let tools = blocking_tools(&entered, &release);
        let (turn_states_tx, mut turn_states_rx) = mpsc::unbounded_channel();
        let observed_handoff = Arc::new(AtomicBool::new(false));
        let handoff = observed_handoff.clone();
        let observed_jobs = background_jobs.clone();
        let activity = legacy_activity(acp_session_id.clone(), move |notification| {
            if notification.active && !handoff.swap(true, Ordering::SeqCst) {
                assert!(
                    observed_jobs.activity().unacknowledged_terminals,
                    "background completion ownership vanished before the autonomous start"
                );
            }
            turn_states_tx
                .send(notification)
                .map_err(|_| AcpRuntimeError::ClientClosed)
        });
        let driver = Agent::builder()
            .model(ScriptAdapter {
                turns: Arc::clone(&turns),
                user_items_seen: Arc::clone(&user_items_seen),
                notification_items_seen: Arc::clone(&notification_items_seen),
            })
            .add_tool_source(tools)
            .task_manager(task_manager)
            .observer(integration.as_ref().clone())
            .observer(activity.clone())
            .cancellation(cancellation.handle())
            .build()
            .unwrap()
            .start(SessionConfig::new(agentkit_session_id).without_cache())
            .await
            .unwrap();
        let (commands_tx, commands_rx) = mpsc::channel(8);
        let (persistence_tx, persistence_rx) = mpsc::channel(1);

        let test_mcp = crate::tools::mcp::empty();
        let mcp_events = test_mcp.subscribe(acp_session_id.to_string()).unwrap();
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let skills = runtime.current_skills().await.unwrap();
        let actor = tokio::spawn(session_actor(SessionActor {
            boolean_config: true,
            output: PromptOutput::new(client),
            subagents: None,
            session_id: acp_session_id.clone(),
            session_incarnation: None,
            runtime,
            integration: Arc::clone(&integration),
            binding: SessionBindingGuard::new(Arc::clone(&integration), acp_session_id.clone()),
            driver,
            tasks: tasks.clone(),
            background_jobs: background_jobs.clone(),
            structured_completion: false,
            skill_catalog: skill_catalog::SkillCatalogMonitor::new(&skills.skills).unwrap(),
            adapter: SelectableAdapter::new(crate::ProviderKind::OpenAiSubscription, "gpt-5.4")
                .unwrap(),
            catalog: Vec::new(),
            commands: commands_rx,
            persistence: persistence_rx,
            activity,
            mcp_events,
        }));

        let (reply_tx, reply_rx) = oneshot::channel();
        commands_tx
            .send(Command::Prompt {
                request: PromptRequest::new(
                    acp_session_id.clone(),
                    vec![agentkit_acp::ContentBlock::Text(
                        agentkit_acp::TextContent::new("start one background call"),
                    )],
                ),
                reply: reply_tx,
            })
            .await
            .unwrap();
        while !entered.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        for enabled in [true, false] {
            let response = timeout(
                Duration::from_secs(1),
                super::request_persistence(persistence_tx.clone(), enabled),
            )
            .await
            .expect("live mode change waited for foreground tool")
            .unwrap();
            assert_eq!(
                serde_json::to_value(response).unwrap()["configOptions"][3]["currentValue"],
                enabled
            );
        }
        background_jobs.register_foreground_for_test("background-call");
        assert!(detach_compose_call(&tasks, &background_jobs, "background-call").await);
        assert!(background_jobs.is_detached_for_test("background-call"));
        timeout(Duration::from_secs(1), reply_rx)
            .await
            .expect("prompt remained blocked after the out-of-band detach")
            .unwrap()
            .unwrap();
        assert_eq!(turns.load(Ordering::SeqCst), 2);

        background_jobs.finish_for_test("background-call");
        release.notify_one();
        let completed = timeout(Duration::from_secs(1), async {
            loop {
                let completed = tasks.list_completed().await;
                if !completed.is_empty() {
                    break completed;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached compose did not complete");
        assert_eq!(
            completed[0].kind,
            agentkit_task_manager::TaskKind::Background
        );
        let mut completed_tool = false;
        let notification = timeout(Duration::from_secs(1), async {
            loop {
                let notification = updates_rx.recv().await.expect("update stream closed");
                assert!(!matches!(notification.update, SessionUpdate::Plan(_)));
                if let SessionUpdate::ToolCallUpdate(update) = &notification.update {
                    completed_tool |= update.tool_call_id.to_string() == "background-call"
                        && update.fields.status == Some(agentkit_acp::ToolCallStatus::Completed);
                }
                if let agentkit_acp::SessionUpdate::AgentMessageChunk(chunk) = &notification.update
                    && let agentkit_acp::ContentBlock::Text(text) = &chunk.content
                    && text.text == "autonomous background completion"
                {
                    break notification;
                }
            }
        })
        .await
        .expect("completion did not produce an unsolicited agent update");
        assert_eq!(notification.session_id.to_string(), "s-actor-session");
        assert!(
            completed_tool,
            "background completion must update its tool card"
        );
        assert!(observed_handoff.load(Ordering::SeqCst));
        let started = turn_states_rx.recv().await.expect("missing turn start");
        let ended = turn_states_rx.recv().await.expect("missing turn end");
        assert!(started.active);
        assert!(!ended.active);
        assert_eq!(started.turn_id, ended.turn_id);
        assert_eq!(started.session_id, acp_session_id);
        assert_eq!(turns.load(Ordering::SeqCst), 3);
        assert_eq!(
            user_items_seen.load(Ordering::SeqCst),
            1,
            "autonomous progress must not insert synthetic user content"
        );

        test_mcp.publish(
            &acp_session_id.to_string(),
            crate::tools::mcp::McpEvent::notification("MCP server linear connected"),
        );
        let mcp_started = turn_states_rx.recv().await.expect("missing MCP turn start");
        let mcp_ended = turn_states_rx.recv().await.expect("missing MCP turn end");
        assert!(mcp_started.active);
        assert!(!mcp_ended.active);
        assert_eq!(turns.load(Ordering::SeqCst), 4);
        assert_eq!(notification_items_seen.load(Ordering::SeqCst), 2);
        assert_eq!(user_items_seen.load(Ordering::SeqCst), 1);

        // Snapshot admission must not confuse foreground Idle with detached
        // work or an unconsumed completion. Reads never start another turn.
        background_jobs.register_foreground_for_test("snapshot-background");
        background_jobs.detach("snapshot-background").unwrap();
        for stage in 0..3 {
            let (reply, result) = oneshot::channel();
            commands_tx
                .send(Command::Fork {
                    parent_context: None,
                    reply,
                })
                .await
                .unwrap();
            let snapshot = result.await.unwrap();
            assert_eq!(snapshot.is_ok(), stage == 2);
            if stage == 0 {
                background_jobs.finish_for_test("snapshot-background");
            } else if stage == 1 {
                background_jobs
                    .acknowledge_terminal(&agentkit_core::ToolCallId::new("snapshot-background"));
            }
        }

        let (close_tx, close_rx) = oneshot::channel();
        commands_tx
            .send(Command::Close { reply: close_tx })
            .await
            .unwrap();
        timeout(Duration::from_secs(1), close_rx)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let (client, _messages) = AcpClientHandle::channel();
        integration
            .bind_session(AcpSessionBinding::new(
                acp_session_id.clone(),
                AgentkitSessionId::new(acp_session_id.to_string()),
                client,
            ))
            .expect("actor exit left the durable identity bound");
        integration.unbind_session(&acp_session_id).unwrap();
        timeout(Duration::from_secs(1), actor)
            .await
            .unwrap()
            .unwrap();
        drain.abort();
    }

    #[tokio::test]
    async fn model_config_switches_the_shared_session_adapter() {
        let adapter =
            SelectableAdapter::new(crate::ProviderKind::OpenAiSubscription, "gpt-5.4").unwrap();
        let catalog = vec![ModelGroup {
            context_windows: Default::default(),
            provider: crate::ProviderKind::OpenAiSubscription,
            models: vec!["gpt-5.4".into(), "gpt-5.4-mini".into()],
        }];

        let (_, commit) = preflight_config(
            &adapter,
            &catalog,
            MODEL_CONFIG_ID,
            Some("openai-subscription:gpt-5.4-mini".into()),
            None,
            &CancellationController::new().handle().checkpoint(),
        )
        .await
        .unwrap();
        let response = set_config(&adapter, &catalog, true, commit).unwrap();

        assert_eq!(adapter.selection().unwrap().model, "gpt-5.4-mini");
        assert_eq!(adapter.reasoning_effort().unwrap(), None);
        assert_eq!(response.config_options.len(), 4);
    }

    #[tokio::test]
    async fn subscription_preflight_requires_a_catalog_for_explicit_effort_only() {
        let credentials = tempfile::tempdir().unwrap();
        let adapter = SelectableAdapter::new_with_credentials_and_effort(
            crate::ProviderKind::OpenAiSubscription,
            "gpt-5.4",
            crate::credentials::CredentialStorage::Filesystem(credentials.path().to_owned()),
            Some(ReasoningEffort::Low),
        )
        .unwrap();
        let catalog = [ModelGroup {
            context_windows: Default::default(),
            provider: crate::ProviderKind::OpenAiSubscription,
            models: vec!["gpt-5.4".into(), "gpt-5.4-mini".into()],
        }];
        let cancellation = CancellationController::new().handle().checkpoint();
        for (config, value) in [
            (REASONING_EFFORT_CONFIG_ID, "high"),
            (MODEL_CONFIG_ID, "openai-subscription:gpt-5.4-mini"),
        ] {
            assert!(
                preflight_config(
                    &adapter,
                    &catalog,
                    config,
                    Some(value.into()),
                    None,
                    &cancellation
                )
                .await
                .is_err()
            );
            assert_eq!(adapter.selection_revision().unwrap(), 0);
            assert_eq!(adapter.selection().unwrap().model, "gpt-5.4");
            assert_eq!(
                adapter.reasoning_effort().unwrap(),
                Some(ReasoningEffort::Low)
            );
        }
        let (_, clear) = preflight_config(
            &adapter,
            &catalog,
            REASONING_EFFORT_CONFIG_ID,
            Some("default".into()),
            None,
            &cancellation,
        )
        .await
        .unwrap();
        clear().unwrap();
        assert_eq!(
            adapter.reasoning_effort().unwrap(),
            Some(ReasoningEffort::ProviderDefault)
        );
    }

    #[tokio::test]
    async fn subscription_preflight_does_not_reuse_another_credential_bindings_catalog() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let credentials = tempfile::tempdir().unwrap();
        let native = SelectableAdapter::new_with_credentials(
            crate::ProviderKind::OpenAiSubscription,
            "gpt-5.4",
            crate::credentials::CredentialStorage::Filesystem(credentials.path().to_owned()),
        )
        .unwrap();
        // The clone shares the selection and cache, but resolves different credentials.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = native.clone().with_inference(
            crate::provider::inference::test_support::subscription_proxy(format!(
                "http://{}/responses",
                listener.local_addr().unwrap()
            )),
        );
        let high = Some(ReasoningEffort::High);
        let (result, ()) = tokio::join!(proxy.preflight_selection(None, high), async {
            let (mut stream, _) = timeout(Duration::from_secs(10), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(stream.read_u8().await.unwrap());
            }
            let body = r#"{"models":[{"slug":"gpt-5.4","supported_reasoning_levels":[{"effort":"high"}]}]}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });
        let commit = result.unwrap();
        assert_eq!(native.reasoning_efforts(), [ReasoningEffort::High]);
        assert!(native.preflight_selection(None, high).await.is_err());
        assert_eq!(native.reasoning_effort().unwrap(), None);
        commit().unwrap();
        assert_eq!(proxy.reasoning_effort().unwrap(), high);

        let target = proxy.selection().unwrap();
        let models = [ModelGroup {
            provider: target.provider,
            models: vec![target.model.clone()],
            context_windows: Default::default(),
        }];
        let cancellation = CancellationController::new().handle().checkpoint();
        recheck_compacted_target(&proxy, &models, &target, &cancellation)
            .await
            .unwrap();
        assert!(
            recheck_compacted_target(&native, &models, &target, &cancellation)
                .await
                .is_err()
        );
        assert_eq!(native.selection_revision().unwrap(), 1);
    }

    #[tokio::test]
    async fn stale_config_preflight_cannot_overwrite_a_later_selection() {
        let adapter =
            SelectableAdapter::new(crate::ProviderKind::OpenAiSubscription, "gpt-5.4").unwrap();
        let clear = adapter.preflight_selection(None, None).await.unwrap();
        let target = ModelSelection::from_id("openai-subscription:gpt-5.4-mini").unwrap();
        adapter.select(target.clone()).unwrap();
        assert!(clear().is_err());
        assert_eq!(adapter.selection().unwrap(), target);
        assert_eq!(adapter.selection_revision().unwrap(), 1);
    }

    #[test]
    fn reasoning_effort_choices_follow_the_catalog_and_preserve_the_selection() {
        let extra = ReasoningEffort::from_id("xhigh").unwrap().unwrap();
        let choices = effort_choices(vec![extra, ReasoningEffort::Low], Some(extra));
        assert_eq!(
            choices.collect::<Vec<_>>(),
            [
                ("auto".into(), "Automatic".into()),
                ("default".into(), "Default".into()),
                ("xhigh".into(), "Xhigh".into()),
                ("low".into(), "Low".into()),
            ]
        );
        assert_eq!(effort_choices(vec![], None).count(), 2);
        assert_eq!(
            effort_choices(vec![], Some(ReasoningEffort::ProviderDefault)).count(),
            2
        );
        assert_eq!(
            effort_choices(vec![], Some(extra)).last().unwrap().0,
            "xhigh"
        );
    }

    #[tokio::test]
    async fn reasoning_effort_config_updates_independently_and_advertises_thought_level() {
        let adapter = SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
            crate::ProviderKind::OpenRouter,
            "test-model",
            crate::credentials::CredentialStorage::Memory,
            None,
            Some(crate::provider::OpenRouterApiKey::new("explicit")),
        )
        .unwrap();
        let catalog = vec![ModelGroup {
            context_windows: Default::default(),
            provider: crate::ProviderKind::OpenRouter,
            models: vec!["test-model".into()],
        }];

        let (_, commit) = preflight_config(
            &adapter,
            &catalog,
            REASONING_EFFORT_CONFIG_ID,
            Some("high".into()),
            None,
            &CancellationController::new().handle().checkpoint(),
        )
        .await
        .unwrap();
        let response = set_config(&adapter, &catalog, true, commit).unwrap();
        assert_eq!(adapter.selection().unwrap().model, "test-model");
        assert_eq!(
            adapter.reasoning_effort().unwrap(),
            Some(ReasoningEffort::High)
        );
        assert_eq!(response.config_options.len(), 4);
        let options = serde_json::to_value(response.config_options).unwrap();
        assert_eq!(options[1]["id"], REASONING_EFFORT_CONFIG_ID);
        assert_eq!(options[1]["category"], "thought_level");
        assert_eq!(options[1]["currentValue"], "high");

        let (_, commit) = preflight_config(
            &adapter,
            &catalog,
            REASONING_EFFORT_CONFIG_ID,
            Some("default".into()),
            None,
            &CancellationController::new().handle().checkpoint(),
        )
        .await
        .unwrap();
        let response = set_config(&adapter, &catalog, true, commit).unwrap();
        assert_eq!(
            adapter.reasoning_effort().unwrap(),
            Some(ReasoningEffort::ProviderDefault)
        );
        let options = serde_json::to_value(response.config_options).unwrap();
        assert_eq!(options[1]["currentValue"], "default");
        let (_, commit) = preflight_config(
            &adapter,
            &catalog,
            REASONING_EFFORT_CONFIG_ID,
            Some("auto".into()),
            None,
            &CancellationController::new().handle().checkpoint(),
        )
        .await
        .unwrap();
        let response = set_config(&adapter, &catalog, true, commit).unwrap();
        assert_eq!(adapter.reasoning_effort().unwrap(), None);
        let options = serde_json::to_value(response.config_options).unwrap();
        assert_eq!(options[1]["currentValue"], "auto");
    }

    #[tokio::test]
    async fn load_reports_recorded_context_usage() {
        let root = tempfile::tempdir().unwrap();
        let session_id = crate::session::new_id();
        let mut usage = agentkit_core::Usage::new(agentkit_core::TokenUsage::new(90, 10));
        usage.metadata = agentkit_core::MetadataMap::from([("context_window".into(), 1000.into())]);
        drop(
            crate::session::open(
                root.path(),
                &session_id,
                false,
                false,
                vec![
                    Item::text(ItemKind::System, "system"),
                    Item::text(ItemKind::User, "remember me"),
                    Item::text(ItemKind::Assistant, "remembered").with_usage(usage),
                ],
            )
            .unwrap(),
        );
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
        let (client_transport, agent_transport) = Channel::duplex();
        let server = tokio::spawn(serve_transport(runtime, agent_transport));
        let (updates_tx, mut updates_rx) = mpsc::unbounded_channel();
        let workspace = root.path().to_path_buf();
        agent_client_protocol::Client
            .v1()
            .on_receive_notification(
                async move |notification: SessionNotification, _cx| {
                    let _ = updates_tx.send(notification.update);
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client_transport, async move |connection| {
                connection
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                connection
                    .send_request(LoadSessionRequest::new(session_id.clone(), workspace))
                    .block_task()
                    .await?;
                loop {
                    let update = timeout(Duration::from_secs(10), updates_rx.recv())
                        .await
                        .expect("usage update timed out")
                        .unwrap();
                    if let SessionUpdate::UsageUpdate(usage) = update {
                        assert_eq!((usage.used, usage.size), (100, 1000));
                        break;
                    }
                }
                connection
                    .send_request(CloseSessionRequest::new(session_id))
                    .block_task()
                    .await?;
                Ok(())
            })
            .await
            .unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn fresh_server_forks_persisted_session_without_loading_parent() {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().to_path_buf();
        let parent = crate::session::new_id();
        // A different ACP process may still own the writer lock.
        let source = crate::session::open(
            &workspace,
            &parent,
            false,
            false,
            vec![
                Item::text(ItemKind::System, "system"),
                Item::text(ItemKind::User, "remember me"),
                Item::text(ItemKind::Assistant, "remembered"),
            ],
        )
        .unwrap();

        let modes = crate::ExecutionModes {
            ultra: true,
            persistent: false,
        };
        source.observer.set_execution_modes(modes).unwrap();
        let other = tempfile::tempdir().unwrap();
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_and_credentials(
            other.path(),
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
        )
        .unwrap();
        let parent_id = parent.clone();
        let (client_transport, agent_transport) = Channel::duplex();
        let server = tokio::spawn(serve_transport(runtime, agent_transport));

        agent_client_protocol::Client
            .v1()
            .connect_with(client_transport, async move |connection| {
                connection
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                connection
                    .send_request(ForkSessionRequest::new(
                        crate::session::new_id(),
                        workspace.clone(),
                    ))
                    .block_task()
                    .await
                    .expect_err("missing parent must not create a session");
                connection
                    .send_request(ForkSessionRequest::new(parent.clone(), other.path().to_path_buf()))
                    .block_task()
                    .await
                    .expect_err("parent must belong to the requested workspace");
                assert!(crate::session::catalog(other.path()).unwrap().is_empty());
                assert_eq!(crate::session::catalog(&workspace).unwrap().len(), 1);

                let fork = connection
                    .send_request(ForkSessionRequest::new(parent.clone(), workspace.clone()))
                    .block_task()
                    .await?;
                let child = fork.session_id.to_string();
                assert_ne!(child, parent);
                connection
                    .send_request(CloseSessionRequest::new(fork.session_id))
                    .block_task()
                    .await?;
                let saved = crate::session::fork_snapshot(&workspace, &child).unwrap().unwrap();
                assert_eq!(saved.execution_modes, Some(modes));
                let items = saved.items;
                for (kind, expected) in [
                    (ItemKind::User, "remember me"),
                    (ItemKind::Assistant, "remembered"),
                ] {
                    assert!(items.iter().any(|item| {
                        item.kind == kind
                            && matches!(item.parts.as_slice(), [Part::Text(text)] if text.text == expected)
                    }));
                }
                Ok(())
            })
            .await
            .unwrap();
        server.abort();
        assert_eq!(
            crate::session::load(root.path(), &parent_id).unwrap(),
            source.transcript
        );
    }

    #[tokio::test]
    async fn close_then_load_replays_before_response_and_returns_config_options() {
        let root = tempfile::tempdir().unwrap();
        let session_id = crate::session::new_id();
        let opened = crate::session::open(
            root.path(),
            &session_id,
            false,
            false,
            vec![
                Item::text(ItemKind::System, "system"),
                Item::text(ItemKind::User, "remember me"),
                Item::text(ItemKind::Assistant, "remembered"),
            ],
        )
        .unwrap();
        drop(opened);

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
        let (client_transport, agent_transport) = Channel::duplex();
        let server = tokio::spawn(serve_transport(runtime, agent_transport));
        let (updates_tx, mut updates_rx) = mpsc::unbounded_channel();
        let workspace = root.path().to_path_buf();
        let cleanup_session_id = session_id.clone();

        agent_client_protocol::Client
            .v1()
            .on_receive_notification(
                async move |notification: SessionNotification, _cx| {
                    let _ = updates_tx.send(notification.update);
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client_transport, async move |connection| {
                connection
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;

                let first = connection
                    .send_request(LoadSessionRequest::new(
                        session_id.clone(),
                        workspace.clone(),
                    ))
                    .block_task()
                    .await?;
                let first_options = first.config_options.expect("load config options");
                assert!(!first_options.is_empty());
                assert!(matches!(
                    updates_rx.try_recv(),
                    Ok(SessionUpdate::UserMessageChunk(_))
                ));
                assert!(matches!(
                    updates_rx.try_recv(),
                    Ok(SessionUpdate::AgentMessageChunk(_))
                ));
                let mut commands_seen = false;
                let mut metadata_seen = false;
                for _ in 0..2 {
                    match timeout(Duration::from_secs(10), updates_rx.recv())
                        .await
                        .expect("initial updates timed out")
                        .unwrap()
                    {
                        SessionUpdate::AvailableCommandsUpdate(_) => commands_seen = true,
                        SessionUpdate::SessionInfoUpdate(info) => {
                            let value = serde_json::to_value(info).unwrap();
                            let entry = crate::session::catalog(&workspace).unwrap().pop().unwrap();
                            assert_eq!(value["title"], "remember me");
                            assert_eq!(value["updatedAt"], entry.updated_at_rfc3339());
                            metadata_seen = true;
                        }
                        other => panic!("unexpected initial update: {other:?}"),
                    }
                }
                assert!(commands_seen && metadata_seen);

                connection
                    .send_request(CloseSessionRequest::new(session_id.clone()))
                    .block_task()
                    .await?;

                let second = connection
                    .send_request(LoadSessionRequest::new(
                        session_id.clone(),
                        workspace.clone(),
                    ))
                    .block_task()
                    .await?;
                assert_eq!(second.config_options, Some(first_options));
                assert!(matches!(
                    updates_rx.try_recv(),
                    Ok(SessionUpdate::UserMessageChunk(_))
                ));
                assert!(matches!(
                    updates_rx.try_recv(),
                    Ok(SessionUpdate::AgentMessageChunk(_))
                ));
                let mut commands_seen = false;
                let mut metadata_seen = false;
                for _ in 0..2 {
                    match timeout(Duration::from_secs(10), updates_rx.recv())
                        .await
                        .expect("initial updates timed out")
                        .unwrap()
                    {
                        SessionUpdate::AvailableCommandsUpdate(_) => commands_seen = true,
                        SessionUpdate::SessionInfoUpdate(info) => {
                            let value = serde_json::to_value(info).unwrap();
                            let entry = crate::session::catalog(&workspace).unwrap().pop().unwrap();
                            assert_eq!(value["title"], "remember me");
                            assert_eq!(value["updatedAt"], entry.updated_at_rfc3339());
                            metadata_seen = true;
                        }
                        other => panic!("unexpected initial update: {other:?}"),
                    }
                }
                assert!(commands_seen && metadata_seen);
                connection
                    .send_request(CloseSessionRequest::new(session_id.clone()))
                    .block_task()
                    .await?;
                Ok(())
            })
            .await
            .unwrap();

        server.abort();
        let _ = server.await;
        if let Some(home) = std::env::var_os("HOME") {
            let directory = PathBuf::from(home).join(".kit/sessions");
            let _ = std::fs::remove_file(directory.join(format!("{cleanup_session_id}.jsonl")));
            let _ = std::fs::remove_file(directory.join(format!("{cleanup_session_id}.lock")));
        }
    }

    #[tokio::test]
    async fn registry_shutdown_closes_real_session_and_rejects_reattach() {
        let root = tempfile::tempdir().unwrap();
        let session_id = crate::session::new_id();
        let opened = crate::session::open(
            root.path(),
            &session_id,
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        drop(opened);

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
        let registry = SessionRegistry::new();
        let (client_transport, agent_transport) = Channel::duplex();
        let server_registry = registry.clone();
        let server_runtime = Arc::clone(&runtime);
        let server = tokio::spawn(async move {
            component(server_runtime, server_registry)
                .unwrap()
                .connect_to(agent_transport)
                .await
        });
        let workspace = root.path().to_path_buf();
        let client_session_id = session_id.clone();
        let (attached, attached_rx) = oneshot::channel();
        let (proceed, proceed_rx) = oneshot::channel();
        let client = tokio::spawn(async move {
            agent_client_protocol::Client
                .v1()
                .connect_with(client_transport, async move |connection| {
                    connection
                        .send_request(InitializeRequest::new(ProtocolVersion::V1))
                        .block_task()
                        .await?;
                    connection
                        .send_request(LoadSessionRequest::new(
                            client_session_id.clone(),
                            workspace.clone(),
                        ))
                        .block_task()
                        .await?;
                    let _ = attached.send(());
                    let _ = proceed_rx.await;

                    let rejected = connection
                        .send_request(LoadSessionRequest::new(client_session_id, workspace))
                        .block_task()
                        .await;
                    assert!(
                        rejected.is_err(),
                        "closed registry accepted a new attachment"
                    );
                    Ok(())
                })
                .await
        });

        // Starting a real ACP session can exceed two seconds when the full test suite
        // is competing for CPU on CI. Keep a generous bound so genuine hangs still fail.
        timeout(Duration::from_secs(10), attached_rx)
            .await
            .expect("real ACP session did not attach")
            .unwrap();
        assert_eq!(
            registry
                .inner
                .state
                .lock()
                .expect("ACP session registry poisoned")
                .sessions
                .len(),
            1
        );

        registry.shutdown_with_timeout(Duration::from_secs(1)).await;
        {
            let state = registry
                .inner
                .state
                .lock()
                .expect("ACP session registry poisoned");
            assert!(!state.accepting);
            assert!(state.sessions.is_empty());
        }
        proceed.send(()).unwrap();
        timeout(Duration::from_secs(10), client)
            .await
            .expect("ACP client did not observe shutdown")
            .unwrap()
            .unwrap();

        let claim = runtime
            .claim_session_load(&session_id)
            .expect("shutdown left the durable session identity claimed");
        drop(claim);
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn load_errors_do_not_poison_the_next_new_session() {
        let root = tempfile::tempdir().unwrap();
        let selected_id = crate::session::new_id();
        let active_id = crate::session::new_id();
        let active = crate::session::open(
            root.path(),
            &active_id,
            false,
            false,
            vec![Item::text(ItemKind::System, "system")],
        )
        .unwrap();
        crate::provider::store_openrouter_test_credentials(
            &crate::credentials::CredentialStorage::Memory,
        );
        let runtime = Runtime::with_session_and_provider(
            root.path(),
            "test-model",
            crate::ProviderKind::OpenRouter,
            crate::runtime::SessionRequest {
                id: selected_id.clone(),
                resume: false,
                force: true,
            },
        )
        .unwrap();
        let (client_transport, agent_transport) = Channel::duplex();
        let server = tokio::spawn(serve_transport(runtime, agent_transport));
        let workspace = root.path().to_path_buf();
        let requested_selected_id = selected_id.clone();
        let requested_active_id = active_id.clone();

        agent_client_protocol::Client
            .v1()
            .on_receive_notification(
                async move |_notification: SessionNotification, _cx| Ok(()),
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client_transport, async move |connection| {
                connection
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                connection
                    .send_request(LoadSessionRequest::new(
                        "missing-session",
                        workspace.clone(),
                    ))
                    .block_task()
                    .await
                    .expect_err("unknown session load must fail");
                connection
                    .send_request(LoadSessionRequest::new(
                        requested_active_id,
                        workspace.clone(),
                    ))
                    .block_task()
                    .await
                    .expect_err("actively locked session load must fail");
                connection
                    .send_request(LoadSessionRequest::new(
                        requested_selected_id.clone(),
                        workspace.clone(),
                    ))
                    .block_task()
                    .await
                    .expect_err("missing matching configured session must fail to load");

                let created = connection
                    .send_request(NewSessionRequest::new(workspace))
                    .block_task()
                    .await?;
                assert_eq!(created.session_id.to_string(), requested_selected_id);
                connection
                    .send_request(CloseSessionRequest::new(created.session_id))
                    .block_task()
                    .await?;
                Ok(())
            })
            .await
            .unwrap();

        drop(active);
        server.abort();
        let _ = server.await;
        if let Some(home) = std::env::var_os("HOME") {
            let directory = PathBuf::from(home).join(".kit/sessions");
            for id in [selected_id, active_id] {
                let _ = std::fs::remove_file(directory.join(format!("{id}.jsonl")));
                let _ = std::fs::remove_file(directory.join(format!("{id}.lock")));
            }
        }
    }

    #[tokio::test]
    async fn session_list_continuation_keeps_catalog_snapshot_after_mutation() {
        let root = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(root.path(), "gpt-5.4").unwrap();
        let server = Server::new(
            runtime,
            AcpIntegration::builder()
                .name("pagination-test")
                .approval_resolver(AutoDenyResolver)
                .build()
                .unwrap(),
            SessionRegistry::new(),
        );
        for _ in 0..=SESSION_LIST_PAGE_SIZE {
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
            .list_sessions(ListSessionsRequest::new())
            .await
            .unwrap();
        assert_eq!(first.sessions.len(), SESSION_LIST_PAGE_SIZE);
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
            .list_sessions(ListSessionsRequest::new().cursor(cursor.clone()))
            .await
            .unwrap();
        assert_eq!(second.sessions.len(), 1);
        assert_eq!(
            second.sessions[0].session_id.to_string(),
            expected[SESSION_LIST_PAGE_SIZE].id
        );
        assert!(second.next_cursor.is_none());
        let fresh = server
            .list_sessions(ListSessionsRequest::new())
            .await
            .unwrap();
        let fresh_end = server
            .list_sessions(ListSessionsRequest::new().cursor(fresh.next_cursor.unwrap()))
            .await
            .unwrap();
        assert_eq!(fresh_end.sessions.len(), 2);
        let other = tempfile::tempdir().unwrap();
        assert!(matches!(
            server
                .list_sessions(
                    ListSessionsRequest::new()
                        .cwd(other.path().to_path_buf())
                        .cursor(cursor)
                )
                .await,
            Err(ListSessionsError::InvalidCursor)
        ));
    }
    #[test]
    fn session_list_cursors_reject_legacy_offsets_and_malformed_values() {
        assert!(session_pagination::Cursor::parse("offset:100").is_err());
        assert!(session_pagination::Cursor::parse("100").is_err());
        assert!(session_pagination::Cursor::parse("offset:nope").is_err());
        assert_eq!(
            list_sessions_error(ListSessionsError::InvalidCursor).code,
            agent_client_protocol::ErrorCode::INVALID_PARAMS
        );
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
                response: ForkSessionResponse::new(id.clone()),
                activation,
                creation: opened.observer.clone(),
            };
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                prepared.submit(|response| {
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
                })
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
    async fn legacy_request_cwd_isolates_durable_sessions_and_preserves_selection() {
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
        let runtime = Runtime::with_lazy_mcp_initialization(runtime).unwrap();
        let runtime = Runtime::with_mcp_sources(
            runtime,
            None,
            None,
            Vec::new(),
            false,
            crate::credentials::CredentialStorage::Memory,
        )
        .await
        .unwrap();
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let server = tokio::spawn(serve_transport(runtime.clone(), agent_transport));
        let client = agent_client_protocol::Client
            .v1()
            .on_receive_notification(
                async move |_notification: SessionNotification, _cx| Ok(()),
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client_transport, async move |connection| {
                connection
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                for invalid in [
                    a.join("missing"),
                    PathBuf::from("relative-workspace"),
                    a.join("AGENTS.md"),
                ] {
                    connection
                        .send_request(NewSessionRequest::new(invalid))
                        .block_task()
                        .await
                        .expect_err("invalid cwd must fail before consuming session selection");
                }
                // Workspace preparation can fail after reserving the configured
                // identity. The failed attempt must restore that reservation.
                std::fs::write(b.join(".mcp.json"), "not valid JSON").unwrap();
                connection
                    .send_request(NewSessionRequest::new(b.clone()))
                    .block_task()
                    .await
                    .expect_err("invalid workspace MCP must reject attachment");
                assert!(crate::session::catalog(&b).unwrap().is_empty());
                std::fs::remove_file(b.join(".mcp.json")).unwrap();
                let first = connection
                    .send_request(NewSessionRequest::new(b.clone()))
                    .block_task()
                    .await?;
                assert_eq!(first.session_id.to_string(), selected_id);
                let (second, third) = tokio::join!(
                    async {
                        connection
                            .send_request(NewSessionRequest::new(b.clone()))
                            .block_task()
                            .await
                    },
                    async {
                        connection
                            .send_request(NewSessionRequest::new(c.clone()))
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
                        .send_request(CloseSessionRequest::new(id.clone()))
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
                    .send_request(LoadSessionRequest::new(first.session_id.clone(), b.clone()))
                    .block_task()
                    .await?;
                let fork = connection
                    .send_request(ForkSessionRequest::new(first.session_id.clone(), b.clone()))
                    .block_task()
                    .await?;
                assert_ne!(fork.session_id, first.session_id);
                connection
                    .send_request(CloseSessionRequest::new(fork.session_id.clone()))
                    .block_task()
                    .await?;
                let fork_items = crate::session::load(&b, &fork.session_id.to_string()).unwrap();
                assert!(
                    serde_json::to_string(&fork_items)
                        .unwrap()
                        .contains("workspace-b-only-instructions")
                );
                assert!(crate::session::load(&a, &fork.session_id.to_string()).is_err());
                connection
                    .send_request(CloseSessionRequest::new(first.session_id))
                    .block_task()
                    .await?;
                assert_eq!(runtime.root(), a);
                Ok(())
            });
        let result = timeout(Duration::from_secs(30), client).await;
        server.abort();
        let _ = server.await;
        result
            .expect("workspace lifecycle client timed out")
            .unwrap();
    }

    #[tokio::test]
    async fn client_mcp_servers_are_honored_by_new_load_and_fork() {
        use agentkit_acp::{McpServer, McpServerHttp, McpServerStdio};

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
        let (client_transport, agent_transport) = Channel::duplex();
        let server = tokio::spawn(serve_transport(runtime, agent_transport));
        agent_client_protocol::Client
            .v1()
            .on_receive_notification(
                async move |_notification: SessionNotification, _cx| Ok(()),
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client_transport, async move |connection| {
                connection
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let unsupported = vec![McpServer::Http(McpServerHttp::new("kithub", ""))];
                // Missing executables remain discoverable connection failures; they
                // must not prevent attachment or leak into another session.
                let stdio = vec![McpServer::Stdio(McpServerStdio::new(
                    "kithub",
                    root.path().join("missing-bridge"),
                ))];
                connection
                    .send_request(
                        NewSessionRequest::new(root.path().to_path_buf())
                            .mcp_servers(unsupported.clone()),
                    )
                    .block_task()
                    .await
                    .expect_err("new must validate client MCP servers");
                let source = connection
                    .send_request(
                        NewSessionRequest::new(root.path().to_path_buf())
                            .additional_directories(vec![extra_path.clone()])
                            .mcp_servers(stdio.clone()),
                    )
                    .block_task()
                    .await?;
                let listed = connection
                    .send_request(ListSessionsRequest::new())
                    .block_task()
                    .await?;
                let listed = listed
                    .sessions
                    .iter()
                    .find(|entry| entry.session_id == source.session_id)
                    .unwrap();
                assert_eq!(listed.additional_directories, vec![extra_path.clone()]);
                connection
                    .send_request(
                        ForkSessionRequest::new(
                            source.session_id.clone(),
                            root.path().to_path_buf(),
                        )
                        .mcp_servers(unsupported.clone()),
                    )
                    .block_task()
                    .await
                    .expect_err("fork must validate client MCP servers");
                let fork = connection
                    .send_request(
                        ForkSessionRequest::new(
                            source.session_id.clone(),
                            root.path().to_path_buf(),
                        )
                        .additional_directories(vec![extra_path.clone()])
                        .mcp_servers(stdio.clone()),
                    )
                    .block_task()
                    .await?;
                connection
                    .send_request(CloseSessionRequest::new(fork.session_id))
                    .block_task()
                    .await?;
                connection
                    .send_request(CloseSessionRequest::new(source.session_id.clone()))
                    .block_task()
                    .await?;
                connection
                    .send_request(
                        LoadSessionRequest::new(
                            source.session_id.clone(),
                            root.path().to_path_buf(),
                        )
                        .mcp_servers(unsupported),
                    )
                    .block_task()
                    .await
                    .expect_err("load must validate client MCP servers");
                connection
                    .send_request(
                        LoadSessionRequest::new(
                            source.session_id.clone(),
                            root.path().to_path_buf(),
                        )
                        .additional_directories(vec![extra_path.clone()])
                        .mcp_servers(stdio),
                    )
                    .block_task()
                    .await?;
                connection
                    .send_request(CloseSessionRequest::new(source.session_id))
                    .block_task()
                    .await?;
                Ok(())
            })
            .await
            .unwrap();
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn session_delete_removes_active_and_closed_history_without_conflating_close() {
        let root = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_and_credentials(
            root.path(),
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
        )
        .unwrap();
        let (client_transport, agent_transport) = Channel::duplex();
        let server = tokio::spawn(serve_transport(runtime, agent_transport));
        agent_client_protocol::Client
            .v1()
            .connect_with(client_transport, async move |connection| {
                let initialized = connection
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                assert!(
                    initialized
                        .agent_capabilities
                        .session_capabilities
                        .delete
                        .is_some()
                );
                for closed in [false, true] {
                    let session = connection
                        .send_request(NewSessionRequest::new(other.path().to_path_buf()))
                        .block_task()
                        .await?;
                    let id = session.session_id;
                    if closed {
                        connection
                            .send_request(CloseSessionRequest::new(id.clone()))
                            .block_task()
                            .await?;
                        assert!(crate::session::load(other.path(), &id.to_string()).is_ok());
                    }
                    if !closed {
                        // Same ID in a different workspace must not redirect an
                        // owned actor's deletion away from its recorded cwd.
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
                    connection
                        .send_request(DeleteSessionRequest::new(id.clone()))
                        .block_task()
                        .await?;
                    assert!(crate::session::load(other.path(), &id.to_string()).is_err());
                    if !closed {
                        assert!(crate::session::load(root.path(), &id.to_string()).is_ok());
                        crate::session::delete_workspace(root.path(), &id.to_string()).unwrap();
                    }
                    let listed = connection
                        .send_request(ListSessionsRequest::new().cwd(other.path().to_path_buf()))
                        .block_task()
                        .await?;
                    assert!(!listed.sessions.iter().any(|entry| entry.session_id == id));
                    connection
                        .send_request(LoadSessionRequest::new(
                            id.clone(),
                            other.path().to_path_buf(),
                        ))
                        .block_task()
                        .await
                        .expect_err("deleted history must not load");
                    connection
                        .send_request(DeleteSessionRequest::new(id))
                        .block_task()
                        .await
                        .expect_err("unknown deletion must not succeed");
                }
                Ok(())
            })
            .await
            .unwrap();
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn kit_server_advertises_supported_session_discovery_restoration_and_forking() {
        let root = tempfile::tempdir().unwrap();
        let credentials = crate::credentials::CredentialStorage::Memory;
        crate::provider::store_openrouter_test_credentials(&credentials);
        let runtime = Runtime::new_with_provider_and_credentials(
            root.path(),
            "test-model",
            crate::ProviderKind::OpenRouter,
            credentials,
        )
        .unwrap();
        let (client_transport, agent_transport) = Channel::duplex();
        let server = tokio::spawn(serve_transport(runtime, agent_transport));

        agent_client_protocol::Client
            .v1()
            .connect_with(client_transport, async move |connection| {
                let initialized = connection
                    .send_request(InitializeRequest::new(ProtocolVersion::V2))
                    .block_task()
                    .await?;
                assert_eq!(initialized.protocol_version, ProtocolVersion::V1);
                assert!(initialized.agent_capabilities.load_session);
                assert!(initialized.agent_capabilities.mcp_capabilities.http);
                let sessions = &initialized.agent_capabilities.session_capabilities;
                assert!(sessions.list.is_some());
                assert!(sessions.resume.is_none());
                assert!(sessions.fork.is_some());

                let listed = connection
                    .send_request(ListSessionsRequest::new().cwd(root.path().to_path_buf()))
                    .block_task()
                    .await?;
                assert!(listed.sessions.is_empty());
                let error = connection
                    .send_request(
                        ListSessionsRequest::new()
                            .cwd(root.path().join("other"))
                            .cursor("invalid"),
                    )
                    .block_task()
                    .await
                    .expect_err("malformed list cursor must fail");
                assert_eq!(error.code, agent_client_protocol::ErrorCode::INVALID_PARAMS);

                connection
                    .send_request(ForkSessionRequest::new(
                        "missing",
                        root.path().to_path_buf(),
                    ))
                    .block_task()
                    .await
                    .expect_err("an unknown fork source must fail");

                let source = connection
                    .send_request(NewSessionRequest::new(root.path().to_path_buf()))
                    .block_task()
                    .await?;
                connection
                    .send_request(SetSessionConfigOptionRequest::new(
                        source.session_id.clone(),
                        ULTRA_CONFIG_ID,
                        "on",
                    ))
                    .block_task()
                    .await?;
                let configured = connection
                    .send_request(SetSessionConfigOptionRequest::new(
                        source.session_id.clone(),
                        REASONING_EFFORT_CONFIG_ID,
                        "high",
                    ))
                    .block_task()
                    .await?;
                let fork = connection
                    .send_request(ForkSessionRequest::new(
                        source.session_id.clone(),
                        root.path().to_path_buf(),
                    ))
                    .block_task()
                    .await?;
                assert_ne!(fork.session_id, source.session_id);
                assert_eq!(fork.config_options, Some(configured.config_options));
                connection
                    .send_request(CloseSessionRequest::new(fork.session_id))
                    .block_task()
                    .await?;
                connection
                    .send_request(CloseSessionRequest::new(source.session_id))
                    .block_task()
                    .await?;
                Ok(())
            })
            .await
            .unwrap();

        server.abort();
        let _ = server.await;
    }

    #[test]
    fn trace_context_reaches_v1_and_v2_ingress_spans() {
        use futures_util::StreamExt as _;
        for version in [1, 2] {
            let (dispatch, spans, _provider) = crate::telemetry::incoming::tests::capture();
            tracing::dispatcher::with_default(&dispatch, || {
                tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                    let root = tempfile::tempdir().unwrap();
                    let runtime = Runtime::new_with_provider_and_credentials(
                        root.path(), "gpt-5.4", crate::ProviderKind::OpenAiSubscription,
                        crate::credentials::CredentialStorage::Memory,
                    ).unwrap();
                    let registry = SessionRegistry::new();
                    let router = agent_client_protocol::Agent.protocol_router()
                        .with_v1(component(runtime.clone(), registry.clone()).unwrap())
                        .with_v2(v2::component(runtime, registry));
                    let (mut client, agent) = agent_client_protocol::Channel::duplex();
                    let server = tokio::spawn(async move { router.connect_to(agent).await });
                    let mut params = serde_json::json!({
                        "protocolVersion": version,
                        "clientInfo": {"name": "trace-test", "version": "0"},
                        "clientCapabilities": {},
                        "_meta": {
                            "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                            "tracestate": "vendor=ok",
                            "baggage": "secret=private",
                            "authorization": "private"
                        }
                    });
                    if version == 2 {
                        let info = params.as_object_mut().unwrap().remove("clientInfo").unwrap();
                        params["info"] = info;
                        params.as_object_mut().unwrap().remove("clientCapabilities");
                    }
                    client.tx.unbounded_send(agent_client_protocol::TransportFrame::Single(
                        agent_client_protocol::RawJsonRpcMessage::request("initialize".into(), params, 1_i64).unwrap(),
                    )).unwrap();
                    let response = tokio::time::timeout(std::time::Duration::from_secs(10), client.rx.next()).await.unwrap().unwrap();
                    let agent_client_protocol::TransportFrame::Single(response) = response else { panic!("expected single response") };
                    let response = serde_json::to_value(response).unwrap();
                    assert!(response.get("result").is_some(), "{response}");
                    drop(client);
                    tokio::time::timeout(std::time::Duration::from_secs(10), server).await.unwrap().unwrap().unwrap();
                });
            });
            let requests = spans
                .try_iter()
                .filter(|span| span.name == "acp.request")
                .collect::<Vec<_>>();
            assert_eq!(requests.len(), 1, "v{version}");
            let span = &requests[0];
            assert_eq!(
                span.span_context.trace_id().to_string(),
                "4bf92f3577b34da6a3ce929d0e0e4736"
            );
            assert_eq!(span.parent_span_id.to_string(), "00f067aa0ba902b7");
            assert!(!format!("{:?}", span.attributes).contains("private"));
        }
    }
}

#[cfg(test)]
mod subscription_tests;
