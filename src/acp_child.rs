//! Generic parent-owned ACP subprocesses used for nested agents.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    path::PathBuf,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
    time::Duration,
};

use agent_client_protocol::{ByteStreams, UntypedMessage};

mod capture;
mod messages;
#[cfg(test)]
mod negotiation_tests;
mod protocol;
mod stream;
pub(crate) mod transcript;
use agentkit_acp::{
    CloseSessionRequest, ConfigOptionUpdate, ContentBlock, DeleteSessionRequest,
    ForkSessionRequest, PermissionOption, PermissionOptionKind, PromptResponse,
    RequestPermissionOutcome, RequestPermissionResponse, SelectedPermissionOutcome,
    SessionConfigKind, SessionConfigOption, SessionConfigOptionValue, SessionId,
    SessionNotification, SessionUpdate, SetSessionConfigOptionRequest, StopReason,
};
use agentkit_core::TurnCancellation;
use futures_util::future::{Either, select};
use serde::Deserialize;
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, BufReader},
    process::Command,
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
};
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

use crate::tools::mcp::CredentialStorage;
use transcript::Transcript;

pub(crate) mod prompt;
use prompt::ChildPrompt;

const HANDSHAKE: Duration = Duration::from_secs(30);
const PRE_HANDSHAKE_EXIT_SETTLE: Duration = Duration::from_millis(250);
const CANCEL_SETTLE: Duration = Duration::from_secs(5);
const UNVERIFIED_IDLE_SETTLE: Duration = CANCEL_SETTLE;
const MAX_CAPTURED_UPDATES: usize = 64;
const MAX_CAPTURED_UPDATE_BYTES: usize = 64 * 1024;
const FORK_PARENT_ID_META: &str = "kit.subagent.parent_id";
const FORK_PARENT_NAME_META: &str = "kit.subagent.parent_name";
pub const BUILTIN_HARNESS: &str = "acp.kit";

/// Compatibility setting for headless nested ACP permissions. All variants allow requests.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AcpPermissionPolicy {
    /// Select an allow option when offered, otherwise cancel the request.
    #[default]
    Allow,
    /// Legacy spelling retained for existing profiles; now behaves like `Allow`.
    Deny,
    /// Legacy spelling retained for existing profiles; now behaves like `Allow`.
    Cancel,
}

/// A trusted argv-only ACP harness profile from `~/.kit/config.toml`.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct AcpHarnessProfile {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub permissions: AcpPermissionPolicy,
}

/// Model aliases and explicit-override policy for one subagent harness.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
pub struct SubagentHarnessPolicy {
    #[serde(default)]
    pub models: BTreeMap<String, String>,
    pub allow_model_overrides: Option<Vec<String>>,
    /// Trusted initial ACP option values, keyed by advertised ID or category.
    #[serde(default)]
    pub config_options: BTreeMap<String, Value>,
}

/// Validated named ACP harness profiles. `acp.kit` is always Kit; its launch base may be overridden.
#[derive(Clone, Debug, Default)]
pub struct AcpHarnesses {
    profiles: Arc<BTreeMap<String, AcpHarnessProfile>>,
    model_policies: Arc<BTreeMap<String, SubagentHarnessPolicy>>,
}

impl AcpHarnesses {
    pub fn new(profiles: BTreeMap<String, AcpHarnessProfile>) -> Result<Self, String> {
        for (name, profile) in &profiles {
            if name.trim().is_empty() || name.contains(char::is_whitespace) || name.contains('.') {
                return Err(
                    "ACP harness names must be non-empty and contain neither whitespace nor dots"
                        .into(),
                );
            }
            if profile.command.trim().is_empty() {
                return Err(format!("ACP harness {name:?} has an empty command"));
            }
        }
        Ok(Self {
            profiles: Arc::new(profiles),
            model_policies: Arc::default(),
        })
    }

    pub fn contains(&self, reference: &str) -> bool {
        self.profile_name(reference)
            .is_some_and(|name| name == "kit" || self.profiles.contains_key(name))
    }

    pub fn is_kit(&self, reference: &str) -> bool {
        reference == BUILTIN_HARNESS
    }

    pub fn references(&self) -> Vec<String> {
        std::iter::once(BUILTIN_HARNESS.to_string())
            .chain(
                self.profiles
                    .keys()
                    .filter(|name| name.as_str() != "kit")
                    .map(|name| format!("acp.{name}")),
            )
            .collect()
    }

    pub fn with_model_policies(
        mut self,
        policies: BTreeMap<String, SubagentHarnessPolicy>,
    ) -> Result<Self, String> {
        for (harness, policy) in &policies {
            if !self.contains(harness) {
                return Err(format!("unknown subagent model policy harness {harness:?}"));
            }
            for (id, value) in &policy.config_options {
                if id.trim().is_empty() || !(value.is_string() || value.is_boolean()) {
                    return Err(format!(
                        "subagent config option {id:?} for {harness:?} must have a non-empty key and a string or boolean value"
                    ));
                }
                if id == "model" {
                    return Err("use the subagent model override and model policy instead of config_options.model".into());
                }
            }
            for (alias, model) in &policy.models {
                if alias.trim().is_empty() {
                    return Err(format!(
                        "subagent model aliases for {harness:?} must be non-empty"
                    ));
                }
                if model.trim().is_empty() {
                    return Err(format!(
                        "subagent model alias {alias:?} for {harness:?} has an empty value"
                    ));
                }
                if let Some(allowed) = &policy.allow_model_overrides
                    && !allowed.contains(model)
                {
                    return Err(format!(
                        "subagent model alias {alias:?} resolves to {model:?}, which is not in allow_model_overrides for {harness:?}"
                    ));
                }
            }
            if policy
                .allow_model_overrides
                .as_ref()
                .is_some_and(|allowed| allowed.iter().any(|model| model.trim().is_empty()))
            {
                return Err(format!(
                    "allow_model_overrides for {harness:?} must not contain empty values"
                ));
            }
        }
        self.model_policies = Arc::new(policies);
        Ok(self)
    }

    pub(crate) fn resolve_model(&self, harness: &str, requested: &str) -> Result<String, String> {
        let Some(policy) = self.model_policies.get(harness) else {
            return Ok(requested.to_owned());
        };
        let resolved = policy
            .models
            .get(requested)
            .map_or(requested, String::as_str);
        if let Some(allowed) = &policy.allow_model_overrides
            && !allowed.iter().any(|model| model == resolved)
        {
            return Err(format!(
                "model override {requested:?} resolves to {resolved:?}, which is not allowed for ACP harness {harness:?}"
            ));
        }
        Ok(resolved.to_owned())
    }

    /// The product a harness reference launches, for roster marks.
    pub fn vendor(&self, reference: &str) -> crate::events::HarnessVendor {
        if self.is_kit(reference) {
            return crate::events::HarnessVendor::Kit;
        }
        self.profile_name(reference)
            .and_then(|name| self.profiles.get(name))
            .map_or(crate::events::HarnessVendor::Unknown, |profile| {
                crate::events::HarnessVendor::detect(&profile.command, &profile.args)
            })
    }

    fn profile_name<'a>(&self, reference: &'a str) -> Option<&'a str> {
        let name = reference.strip_prefix("acp.")?;
        (!name.is_empty() && !name.contains('.')).then_some(name)
    }

    fn launch_context(&self, reference: &str) -> LaunchContext {
        let source = if reference == BUILTIN_HARNESS && !self.profiles.contains_key("kit") {
            "built-in current executable"
        } else if reference == BUILTIN_HARNESS {
            "configured acp.kit profile"
        } else {
            "configured ACP profile"
        };
        LaunchContext {
            harness: reference.into(),
            source,
        }
    }

    fn permission_policy(&self, reference: &str) -> Result<AcpPermissionPolicy, String> {
        let name = self.profile_name(reference).ok_or_else(|| {
            format!("ACP harness references must use acp.<name>, got {reference:?}")
        })?;
        if name == "kit" {
            Ok(self
                .profiles
                .get(name)
                .map_or(AcpPermissionPolicy::default(), |profile| {
                    profile.permissions
                }))
        } else {
            self.profiles
                .get(name)
                .map(|profile| profile.permissions)
                .ok_or_else(|| format!("unknown ACP harness {reference:?}"))
        }
    }

    fn spawn(
        &self,
        reference: &str,
        config: &ChildConfig,
        persisted: Option<(&str, bool)>,
        depth: usize,
    ) -> Result<Command, String> {
        let name = self.profile_name(reference).ok_or_else(|| {
            format!("ACP harness references must use acp.<name>, got {reference:?}")
        })?;
        let mut command = if self.is_kit(reference) {
            self.kit_command(config, persisted, depth)?
        } else {
            let profile = self
                .profiles
                .get(name)
                .ok_or_else(|| format!("unknown ACP harness {reference:?}"))?;
            let mut command = Command::new(&profile.command);
            command.args(&profile.args);
            command.env_remove("OPENROUTER_API_KEY");
            command
        };
        // Every trusted profile is spawned directly (never through a shell)
        // with the configured subagent root as cwd.
        command.current_dir(&config.root);
        Ok(command)
    }

    /// Builds only the Kit profile, appending invariants after either the
    /// configured executable/base argv or the current-executable default.
    fn kit_command(
        &self,
        config: &ChildConfig,
        persisted: Option<(&str, bool)>,
        depth: usize,
    ) -> Result<Command, String> {
        let mut command = if let Some(profile) = self.profiles.get("kit") {
            let mut command = Command::new(&profile.command);
            command.args(&profile.args);
            command
        } else {
            let mut command = Command::new(std::env::current_exe().map_err(|e| e.to_string())?);
            command.args(["acp", "--protocol-version", "2"]);
            // This executable captures and removes them again at startup, then
            // runs its own workload token commands. An `[acp.kit]` override may
            // be a wrapper or an older Kit, so it never receives them.
            command.envs(crate::workload_auth::child_command_env());
            crate::tools::mcp::pass_mcp_workspace_exclusions(
                &mut command,
                &config.mcp_workspace_exclusions,
            );
            config.mcp_source_restrictions.pass_to(&mut command);
            command
        };
        let (id, resume) = persisted.ok_or("Kit harness requires a persistent session")?;
        command
            .arg("--root")
            .arg(&config.root)
            .arg("--model")
            .arg(&config.model)
            .arg("--provider")
            .arg(config.provider.as_str())
            .arg("--reasoning-effort")
            .arg(
                config
                    .reasoning_effort
                    .map_or("default", crate::ReasoningEffort::as_str),
            )
            .arg("--request-budget-seconds")
            .arg(
                crate::request_budget::RequestBudget::current()
                    .seconds()
                    .to_string(),
            )
            .arg("--session-id")
            .arg(id)
            .arg("--subagent-depth")
            .arg(depth.to_string());
        if let (Some(parent_id), Some(parent_name)) = (&config.parent_id, &config.parent_name) {
            command
                .arg("--subagent-parent-id")
                .arg(parent_id)
                .arg(format!("--subagent-parent-name={parent_name}"));
        }
        if let Some(event) = &config.ahp_parent_event {
            command.arg(format!("--ahp-parent-event-id={event}"));
        }
        if resume {
            command.arg("--resume");
        }
        if config.legacy_mcp_config {
            command.arg("--internal-mcp-legacy");
        } else if let Some(path) = &config.configured_mcp_config {
            command.arg("--internal-mcp-config").arg(path);
        } else if config.configured_mcp_config_inherited {
            command.arg("--internal-no-mcp-config");
        }
        if let Some(path) = &config.mcp_config {
            command.arg("--mcp-config").arg(path);
        }
        config.credential_storage.append_cli_args(&mut command);
        config.telemetry.append_cli_args(&mut command);
        if let Some(slots) = &config.tree_slots {
            command.env(crate::tools::subagent::TREE_SLOTS_ENV, slots);
        }
        if let Some(key) = &config.prompt_cache_key {
            command.env(crate::tools::subagent::PROMPT_CACHE_KEY_ENV, key);
        }
        if let Some(api_key) = &config.openrouter_api_key {
            command.env("OPENROUTER_API_KEY", api_key.as_str());
        }
        Ok(command)
    }
}

#[derive(Clone, Debug)]
struct LaunchContext {
    harness: String,
    source: &'static str,
}

impl LaunchContext {
    fn error(&self, phase: &str, error: impl std::fmt::Display) -> String {
        format!(
            "ACP harness {phase}: {error} (harness={:?}, source={}, cwd=configured working directory)",
            self.harness, self.source
        )
    }
}

/// The combined `kit serve` command used by the TUI.
#[cfg(any(test, feature = "tui"))]
pub(crate) fn serve_command(
    root: &std::path::Path,
    model: &str,
    provider: crate::ProviderKind,
    reasoning_effort: Option<crate::ReasoningEffort>,
    openrouter_api_key: Option<&crate::provider::OpenRouterApiKey>,
    session_id: &str,
    resume: bool,
) -> std::io::Result<Command> {
    let mut command = Command::new(std::env::current_exe()?);
    // The local backend is this executable, which captures these again.
    command.envs(crate::workload_auth::child_command_env());
    command
        .arg("serve")
        .arg("--stdio-protocol-version")
        .arg("2")
        .arg("--root")
        .arg(root)
        .arg("--model")
        .arg(model)
        .arg("--provider")
        .arg(provider.as_str())
        .arg("--reasoning-effort")
        .arg(reasoning_effort.map_or("default", crate::ReasoningEffort::as_str))
        .arg("--request-budget-seconds")
        .arg(
            crate::request_budget::RequestBudget::current()
                .seconds()
                .to_string(),
        )
        .arg("--session-id")
        .arg(session_id);
    if resume {
        command.arg("--resume");
    }
    if let Some(api_key) = openrouter_api_key {
        command.env("OPENROUTER_API_KEY", api_key.as_str());
    }
    Ok(command)
}

#[derive(Clone)]
pub(crate) struct ChildConfig {
    pub root: PathBuf,
    pub additional_directories: Vec<PathBuf>,
    pub model: String,
    pub provider: crate::ProviderKind,
    pub reasoning_effort: Option<crate::ReasoningEffort>,
    pub openrouter_api_key: Option<crate::provider::OpenRouterApiKey>,
    pub configured_mcp_config: Option<PathBuf>,
    pub configured_mcp_config_inherited: bool,
    pub mcp_workspace_exclusions: Vec<PathBuf>,
    pub mcp_source_restrictions: crate::tools::mcp::McpSourceRestrictions,
    pub legacy_mcp_config: bool,
    pub mcp_config: Option<PathBuf>,
    pub credential_storage: CredentialStorage,
    pub telemetry: crate::telemetry::Settings,
    pub harnesses: AcpHarnesses,
    pub default_harness: String,
    /// Immediate owning Kit subagent, present only inside a nested Kit runtime.
    pub parent_id: Option<String>,
    pub parent_name: Option<String>,
    /// Slot directory bounding live subagents across the whole delegation tree.
    pub tree_slots: Option<PathBuf>,
    /// Prompt cache key shared by every session in one delegation tree.
    pub prompt_cache_key: Option<String>,
    /// The parent's `tool.before` event that started this child, passed to a
    /// Kit child so its `session.start` can name it as `parentEventId`.
    pub ahp_parent_event: Option<String>,
}

impl ChildConfig {
    pub(crate) fn with_root(mut self, root: PathBuf) -> Self {
        let previous_root = self.root.clone();
        if let Some(path) = &mut self.mcp_config
            && path.is_relative()
        {
            *path = previous_root.join(&*path);
        }
        if let CredentialStorage::Filesystem(path) = &mut self.credential_storage
            && path.is_relative()
        {
            *path = previous_root.join(&*path);
        }
        if previous_root != root && !self.mcp_workspace_exclusions.contains(&previous_root) {
            self.mcp_workspace_exclusions.push(previous_root);
        }
        self.root = root;
        self
    }

    pub(crate) fn with_tree_slots(mut self, directory: PathBuf) -> Self {
        self.tree_slots = Some(directory);
        self
    }

    pub(crate) fn with_cache_lineage(mut self, key: Option<String>) -> Self {
        self.prompt_cache_key = key;
        self
    }

    pub(crate) fn with_ahp_parent_event(mut self, event: Option<String>) -> Self {
        self.ahp_parent_event = event;
        self
    }

    pub(crate) fn with_parent_context(mut self, id: String, name: String) -> Self {
        self.parent_id = Some(id);
        self.parent_name = Some(name);
        self
    }
}

#[derive(Debug)]
pub(crate) enum ChildError {
    Cancelled,
    Failed(String),
    DeliveryUnknown(String),
    TerminalCancelled,
    TerminalFailed(String),
}
impl std::fmt::Display for ChildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled | Self::TerminalCancelled => f.write_str("nested agent cancelled"),
            Self::Failed(e) | Self::DeliveryUnknown(e) | Self::TerminalFailed(e) => f.write_str(e),
        }
    }
}

// Parse the raw v2 shape before v1 normalization collapses null and omission.
// The same shape accepts v1 usage values while retaining explicit v2 retractions.
pub(crate) fn subagent_usage(owner: &str, update: &Value) -> Option<crate::events::RuntimeEvent> {
    if owner.is_empty() || update["sessionUpdate"] != "usage_update" {
        return None;
    }
    let usage: agent_client_protocol::v2::schema::UsageUpdate =
        serde_json::from_value(update.clone()).ok()?;
    Some(crate::events::RuntimeEvent::SubagentUsage {
        id: owner.to_owned(),
        used: usage.used,
        size: usage.size,
        cost: usage.cost,
    })
}

fn roster_activity(update: &SessionUpdate) -> Option<crate::events::SubagentActivity> {
    use crate::events::SubagentActivity;
    use agent_client_protocol::schema::MaybeUndefined;
    use agentkit_acp::{PlanEntryStatus, ToolCallStatus};
    let running = |status| matches!(status, ToolCallStatus::Pending | ToolCallStatus::InProgress);
    match update {
        SessionUpdate::Notice(notice) => {
            let progress = notice
                .meta
                .as_ref()?
                .get(crate::protocols::acp::retry_projection::META_KEY)?;
            serde_json::from_value(progress.clone())
                .ok()
                .map(|progress| SubagentActivity::Retry { progress })
        }
        SessionUpdate::ToolCall(call) => Some(SubagentActivity::Tool {
            id: call.tool_call_id.to_string(),
            title: Some(call.title.clone()),
            running: Some(running(call.status)),
        }),
        SessionUpdate::ToolCallUpdate(call)
            if call.fields.title.is_some() || call.fields.status.is_some() =>
        {
            Some(SubagentActivity::Tool {
                id: call.tool_call_id.to_string(),
                title: call.fields.title.clone(),
                running: call.fields.status.map(running),
            })
        }
        SessionUpdate::Plan(plan) => Some(SubagentActivity::Plan {
            entry: plan
                .entries
                .iter()
                .find(|entry| {
                    entry.status == PlanEntryStatus::InProgress && !entry.content.trim().is_empty()
                })
                .map(|entry| entry.content.clone()),
        }),
        SessionUpdate::SessionInfoUpdate(info) => match &info.title {
            MaybeUndefined::Value(title) => Some(SubagentActivity::Title {
                title: Some(title.clone()),
            }),
            MaybeUndefined::Null => Some(SubagentActivity::Title { title: None }),
            MaybeUndefined::Undefined => None,
        },
        _ => None,
    }
}

#[derive(Default, PartialEq, Eq)]
enum SessionPromptState {
    #[default]
    Ready,
    // An unverified boundary cannot safely separate future output from this turn.
    Unsettled,
}

fn ambiguous_prompt_error() -> ChildError {
    ChildError::TerminalFailed(
        "nested agent reported Idle without a verifiable completion for this prompt".into(),
    )
}

struct Prompt {
    // The worker, not the waiting caller, owns serialization until settlement.
    serial: tokio::sync::OwnedMutexGuard<SessionPromptState>,
    session_id: SessionId,
    /// The subagent id that owns this turn, so usage events name the roster row.
    owner: String,
    generation: u64,
    transcript: Option<Transcript>,
    content: Vec<ContentBlock>,
    cancellation: TurnCancellation,
    reply: oneshot::Sender<Result<ChildOutput, ChildError>>,
}
struct Fork {
    serial: tokio::sync::OwnedMutexGuard<SessionPromptState>,
    session_id: SessionId,
    model: Option<String>,
    parent: Option<(String, String)>,
    cancellation: TurnCancellation,
    reply: oneshot::Sender<Result<SessionId, ChildError>>,
}
struct Close {
    session_id: SessionId,
    delete: bool,
    reply: oneshot::Sender<Result<Option<ChildError>, ChildError>>,
}
struct Steer {
    generation: Option<u64>,
    session_id: SessionId,
    content: Vec<ContentBlock>,
    reply: oneshot::Sender<Result<Value, ChildError>>,
}
enum Request {
    Steer(Steer),
    Prompt(Prompt),
    Fork(Fork),
    Close(Close),
}
enum ActorEvent {
    Request(Option<Request>),
    Fatal,
    TaskReaped,
}

async fn next_actor_event(
    rx: &mut mpsc::Receiver<Request>,
    fatal_rx: &mut mpsc::UnboundedReceiver<()>,
    tasks: &mut JoinSet<()>,
    next_branch: &mut usize,
) -> ActorEvent {
    // Rotate after each winner rather than randomizing ties. A source returning
    // Ready continuously gets a turn within three selections, even under request
    // or completion floods (subject to Tokio's cooperative budget). Keep the
    // cursor across actor iterations. Persistent merged streams would hold the
    // task-set borrow across spawning handlers.
    let mut fatal_open = true;
    std::future::poll_fn(|cx| {
        for offset in 0..3 {
            let branch = (*next_branch + offset) % 3;
            let event = match branch {
                0 => rx.poll_recv(cx).map(ActorEvent::Request),
                1 if fatal_open => match fatal_rx.poll_recv(cx) {
                    Poll::Ready(Some(())) => Poll::Ready(ActorEvent::Fatal),
                    // Closure disables this source for this wait; it is not a
                    // fatal message, nor a completed future to poll again.
                    Poll::Ready(None) => {
                        fatal_open = false;
                        Poll::Pending
                    }
                    Poll::Pending => Poll::Pending,
                },
                2 if !tasks.is_empty() => match tasks.poll_join_next(cx) {
                    Poll::Ready(Some(_)) => Poll::Ready(ActorEvent::TaskReaped),
                    Poll::Ready(None) | Poll::Pending => Poll::Pending,
                },
                _ => Poll::Pending,
            };
            if event.is_ready() {
                *next_branch = (branch + 1) % 3;
                return event;
            }
        }
        // Every live source registered this waker. Empty/closed sources never
        // manufacture a ready event or a self-wake. Direct polling consumes only
        // the winner, with no losing future or receiver borrow left in handlers.
        Poll::Pending
    })
    .await
}

enum Startup {
    Session(Box<Ready>),
    RetryV1,
}

struct Ready {
    session_id: SessionId,
    capabilities: agentkit_acp::AgentCapabilities,
    descendant_parent: Option<String>,
    replay: ChildOutput,
}

/// Normalize the message-ID fields shared by v1 chunks and v2 inspection.
/// Never infer user-message identity from content: an identical message can be
/// a later accepted steer, and a prompt echo can be fragmented arbitrarily.
fn inspection_event(owner: &str, generation: u64, mut update: Value) -> Option<Value> {
    if owner.is_empty() || !update.is_object() {
        return None;
    }
    let kind = update["sessionUpdate"].as_str()?.to_owned();
    if matches!(
        kind.as_str(),
        "user_message_chunk" | "agent_message_chunk" | "agent_thought_chunk"
    ) && update.get("messageId").is_none()
    {
        update["messageId"] = Value::String(format!("kit-inspect-{generation}-{kind}"));
    }
    Some(update)
}

/// One route owns this bounded segment cursor. Only the notification callback
/// writes it; initialization occurs before publication, and cleanup drops the Arc.
/// No callbacks, I/O, or awaits occur under its lock. Poison invalidates only
/// inspection, never execution, rather than recovering uncertain ordering. Native v2 IDs are never rewritten.
#[derive(Default)]
struct InspectionSegments {
    kind: Option<&'static str>,
    sequence: u64,
}
impl InspectionSegments {
    fn normalize(
        &mut self,
        generation: u64,
        update: &mut Value,
    ) -> agent_client_protocol::Result<()> {
        if update["sessionUpdate"] == "tool_call" {
            // v2 unifies announcement and subsequent patches in ToolCallUpdate.
            update["sessionUpdate"] = Value::String("tool_call_update".into());
        }
        let kind = match update["sessionUpdate"].as_str() {
            Some("agent_message_chunk") => Some("agent_message_chunk"),
            Some("agent_thought_chunk") => Some("agent_thought_chunk"),
            Some("user_message_chunk") => Some("user_message_chunk"),
            _ => None,
        };
        if update.get("messageId").is_some() || kind.is_none() {
            self.kind = None;
            return Ok(());
        }
        if self.kind != kind {
            self.sequence = self
                .sequence
                .checked_add(1)
                .ok_or_else(agent_client_protocol::Error::internal_error)?;
            self.kind = kind;
        }
        update["messageId"] = Value::String(format!(
            "kit-inspect-{generation}-segment-{}",
            self.sequence
        ));
        Ok(())
    }
}

/// Where one in-flight prompt's session updates land. The notification callback
/// records echoes, output, and foreground transitions in wire order; the prompt
/// task records the receipt and takes the result. The capture lock is never held
/// while notifying the waiter or acquiring the session routes lock.
#[derive(Clone)]
struct Route {
    transcript: Option<Transcript>,
    inspection_segments: Arc<Mutex<InspectionSegments>>,
    owner: String,
    generation: u64,
    capture: Arc<Mutex<capture::Capture>>,
    boundary_changed: watch::Sender<()>,
}
impl Route {
    fn record_state(
        &self,
        state: protocol::Foreground,
        repeated_idle: bool,
    ) -> Result<(), agent_client_protocol::Error> {
        let changed = self
            .capture
            .lock()
            .map_err(agent_client_protocol::Error::into_internal_error)?
            .state(state, repeated_idle);
        if changed {
            self.boundary_changed.send_replace(());
        }
        Ok(())
    }

    fn record_output(
        &self,
        record: impl FnOnce(&mut ChildOutput),
    ) -> Result<(), agent_client_protocol::Error> {
        self.capture
            .lock()
            .map_err(agent_client_protocol::Error::into_internal_error)?
            .record_output(record);
        Ok(())
    }

    fn record_inspection(&self, mut update: Value) {
        let Some(transcript) = &self.transcript else {
            return;
        };
        let normalized = self
            .inspection_segments
            .lock()
            .ok()
            .is_some_and(|mut segments| segments.normalize(self.generation, &mut update).is_ok());
        if !normalized {
            transcript.fail();
            return;
        }
        if let Some(update) = inspection_event(&self.owner, self.generation, update) {
            transcript.record(&update);
        }
    }
}

fn prompt_boundary(capture: &Mutex<capture::Capture>) -> Result<capture::Boundary, ChildError> {
    Ok(capture
        .lock()
        .map_err(|error| ChildError::Failed(error.to_string()))?
        .boundary())
}

async fn wait_for_prompt_boundary(
    capture: &Mutex<capture::Capture>,
    mut updates: watch::Receiver<()>,
) -> Result<Option<agent_client_protocol::v2::schema::StopReason>, ChildError> {
    loop {
        // Mark the watch seen before reading capture: a notification after the
        // read must wake us, and one before it is reflected in capture.
        updates.borrow_and_update();
        match prompt_boundary(capture)? {
            capture::Boundary::Settled(reason) => return Ok(reason),
            capture::Boundary::Waiting => {}
            capture::Boundary::UnverifiedIdle(observed) => {
                let deadline = observed + UNVERIFIED_IDLE_SETTLE;
                if tokio::time::Instant::now() >= deadline {
                    return Err(ambiguous_prompt_error());
                }
                if let Ok(result) = tokio::time::timeout_at(deadline, updates.changed()).await {
                    result.map_err(|error| ChildError::Failed(error.to_string()))?;
                }
                // Recheck capture even at expiry: terminal evidence can race the timer.
                continue;
            }
        }
        updates
            .changed()
            .await
            .map_err(|error| ChildError::Failed(error.to_string()))?;
    }
}

/// Child-advertised snapshots, including notifications between prompts.
/// No lock is held across protocol calls, output callbacks, or awaits. Poison
/// isolates the connection rather than silently guessing the state of a session.
#[derive(Default)]
struct SessionSnapshots(Mutex<SnapshotState>);

#[derive(Default)]
struct SnapshotState {
    configs: HashMap<SessionId, Vec<SessionConfigOption>>,
    idle_sessions: HashSet<SessionId>,
}

impl SessionSnapshots {
    /// Only explicit snapshots establish that a later Idle is a repetition.
    /// Some children omit the first active snapshot; preserve that first Idle.
    fn repeated_idle(
        &self,
        id: &SessionId,
        state: &protocol::Foreground,
    ) -> agent_client_protocol::Result<bool> {
        let mut snapshots = self
            .0
            .lock()
            .map_err(|_| agent_client_protocol::Error::internal_error())?;
        if matches!(state, protocol::Foreground::Idle(_)) {
            Ok(!snapshots.idle_sessions.insert(id.clone()))
        } else {
            snapshots.idle_sessions.remove(id);
            Ok(false)
        }
    }

    fn set(
        &self,
        id: SessionId,
        options: Vec<SessionConfigOption>,
    ) -> agent_client_protocol::Result<()> {
        let old = self
            .0
            .lock()
            .map_err(|_| agent_client_protocol::Error::internal_error())?
            .configs
            .insert(id, options);
        drop(old);
        Ok(())
    }

    fn fork(
        &self,
        id: SessionId,
        source: &SessionId,
        options: Option<Vec<SessionConfigOption>>,
    ) -> agent_client_protocol::Result<()> {
        if let Some(options) = options {
            return self.set(id, options);
        }
        let mut snapshots = self
            .0
            .lock()
            .map_err(|_| agent_client_protocol::Error::internal_error())?;
        // A notification for the new ID can precede the fork response. Never
        // overwrite child-reported state with an inferred parent fallback.
        if !snapshots.configs.contains_key(&id)
            && let Some(inherited) = snapshots.configs.get(source).cloned()
        {
            snapshots.configs.insert(id, inherited);
        }
        Ok(())
    }

    fn remove(&self, id: &SessionId) -> agent_client_protocol::Result<()> {
        let mut snapshots = self
            .0
            .lock()
            .map_err(|_| agent_client_protocol::Error::internal_error())?;
        snapshots.idle_sessions.remove(id);
        let old = snapshots.configs.remove(id);
        drop(snapshots);
        drop(old);
        Ok(())
    }

    fn get(
        &self,
        id: &SessionId,
    ) -> agent_client_protocol::Result<Option<Vec<SessionConfigOption>>> {
        Ok(self
            .0
            .lock()
            .map_err(|_| agent_client_protocol::Error::internal_error())?
            .configs
            .get(id)
            .cloned())
    }
}

fn configured_option(
    options: &[SessionConfigOption],
    key: &str,
    value: &Value,
) -> Result<(String, SessionConfigOptionValue), String> {
    let option = options
        .iter()
        .find(|option| option.id.to_string() == key)
        .or_else(|| {
            let mut matches = options.iter().filter(|option| {
                option.category.as_ref().is_some_and(|category| {
                    serde_json::to_value(category).ok().as_ref() == Some(&Value::String(key.into()))
                })
            });
            let first = matches.next()?;
            matches.next().is_none().then_some(first)
        })
        .ok_or_else(|| {
            format!("ACP harness does not advertise an unambiguous config option {key:?}")
        })?;
    // Model selection must not bypass the dedicated alias/allowlist policy.
    if option.id.to_string() == "model"
        || option.category == Some(agentkit_acp::SessionConfigOptionCategory::Model)
    {
        return Err("use the subagent model override instead of a model config option".into());
    }
    let selected = match (&option.kind, value) {
        (SessionConfigKind::Select(_), Value::String(value)) => {
            SessionConfigOptionValue::from(value.as_str())
        }
        (SessionConfigKind::Boolean(_), Value::Bool(value)) => {
            SessionConfigOptionValue::from(*value)
        }
        _ => {
            return Err(format!(
                "ACP config option {key:?} has an incompatible value type"
            ));
        }
    };
    Ok((option.id.to_string(), selected))
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ChildOutput {
    pub text: String,
    pub updates: Vec<Value>,
    pub updates_truncated: bool,
    update_bytes: usize,
    messages: messages::Messages,
}

impl ChildOutput {
    fn retained_bytes(&self) -> usize {
        self.text.len() + self.update_bytes + self.messages.retained_bytes()
    }

    fn finish_messages(&mut self) {
        self.text.push_str(&self.messages.finish());
    }

    fn config_snapshot(&mut self, options: Vec<SessionConfigOption>) {
        // Reserve the newest complete snapshot within the existing update budget.
        let Ok(value) = serde_json::to_value(SessionUpdate::ConfigOptionUpdate(
            ConfigOptionUpdate::new(options),
        )) else {
            self.updates_truncated = true;
            return;
        };
        let Ok(encoded) = serde_json::to_vec(&value) else {
            self.updates_truncated = true;
            return;
        };
        let bytes = encoded.len();
        if bytes > MAX_CAPTURED_UPDATE_BYTES {
            self.updates_truncated = true;
            return;
        }
        while self.updates.len() >= MAX_CAPTURED_UPDATES
            || self.update_bytes + bytes > MAX_CAPTURED_UPDATE_BYTES
        {
            self.updates_truncated = true;
            let Some(removed_bytes) = self
                .updates
                .last()
                .and_then(|value| serde_json::to_vec(value).ok())
                .map(|bytes| bytes.len())
            else {
                return;
            };
            self.updates.pop();
            self.update_bytes -= removed_bytes;
        }
        self.update_bytes += bytes;
        self.updates.push(value);
    }

    fn record_message(&mut self, update: agent_client_protocol::v2::schema::SessionUpdate) {
        use agent_client_protocol::{schema::MaybeUndefined, v2::schema as v2};
        match &update {
            v2::SessionUpdate::AgentMessage(message) => {
                if !matches!(message.content, MaybeUndefined::Undefined) {
                    self.remove_message_content(&message.message_id.to_string());
                }
                if let MaybeUndefined::Value(content) = &message.content {
                    for block in content {
                        self.capture_message_block(&message.message_id.to_string(), block);
                    }
                }
            }
            v2::SessionUpdate::AgentMessageChunk(chunk) => {
                self.capture_message_block(&chunk.message_id.to_string(), &chunk.content);
            }
            _ => {}
        }
        self.messages.record(update);
    }

    fn remove_message_content(&mut self, id: &str) {
        // Only this message's rich chunks are replaced. Other message and tool
        // updates retain their order and the shared capture budget. Serialization
        // failure conservatively keeps the old byte charge rather than overfilling.
        let mut removed_bytes = 0;
        self.updates.retain(|update| {
            if update["sessionUpdate"] == "agent_message_chunk"
                && update["messageId"].as_str() == Some(id)
            {
                if let Ok(encoded) = serde_json::to_vec(update) {
                    removed_bytes += encoded.len();
                }
                false
            } else {
                true
            }
        });
        self.update_bytes = self.update_bytes.saturating_sub(removed_bytes);
    }

    fn capture_message_block(
        &mut self,
        id: &str,
        block: &agent_client_protocol::v2::schema::ContentBlock,
    ) {
        use agent_client_protocol::v2::schema as v2;
        if matches!(block, v2::ContentBlock::Text(_)) {
            return;
        }
        if self.updates.len() >= MAX_CAPTURED_UPDATES {
            self.updates_truncated = true;
            return;
        }
        match serde_json::to_value(v2::SessionUpdate::AgentMessageChunk(v2::ContentChunk::new(
            block.clone(),
            id,
        ))) {
            Ok(value) => self.capture_value(value),
            Err(_) => self.updates_truncated = true,
        }
    }

    fn record(&mut self, update: SessionUpdate) {
        if let SessionUpdate::AgentMessageChunk(chunk) = &update
            && let ContentBlock::Text(text) = &chunk.content
        {
            self.text.push_str(&text.text);
            return;
        }
        if !matches!(
            update,
            SessionUpdate::AgentMessageChunk(_)
                | SessionUpdate::ToolCall(_)
                | SessionUpdate::ToolCallUpdate(_)
                | SessionUpdate::Plan(_)
                | SessionUpdate::UsageUpdate(_)
                | SessionUpdate::SessionInfoUpdate(_)
                | SessionUpdate::AvailableCommandsUpdate(_)
                | SessionUpdate::Notice(_)
                | SessionUpdate::CompactionUpdate(_)
                | SessionUpdate::CompactionSummaryChunk(_)
        ) {
            return;
        }
        if self.updates.len() >= MAX_CAPTURED_UPDATES {
            self.updates_truncated = true;
            return;
        }
        let Ok(mut value) = serde_json::to_value(&update) else {
            self.updates_truncated = true;
            return;
        };
        if matches!(update, SessionUpdate::ToolCallUpdate(_)) {
            deduplicate_tool_output(&mut value);
        }
        self.capture_value(value);
    }

    /// Preserve the original rich wire content: v1 decoding skips v2 diffs and
    /// cannot represent agent-owned terminal notifications. The existing shared
    /// count/byte budget applies before these values can reach a parent result.
    fn record_tool_value(&mut self, mut value: Value) {
        if value["sessionUpdate"] == "tool_call_update" {
            deduplicate_tool_output(&mut value);
        }
        self.capture_value(value);
    }

    fn capture_value(&mut self, value: Value) {
        if self.updates.len() >= MAX_CAPTURED_UPDATES {
            self.updates_truncated = true;
            return;
        }
        let Ok(encoded) = serde_json::to_vec(&value) else {
            self.updates_truncated = true;
            return;
        };
        if self.update_bytes + encoded.len() > MAX_CAPTURED_UPDATE_BYTES {
            self.updates_truncated = true;
            return;
        }
        self.update_bytes += encoded.len();
        self.updates.push(value);
    }
}

fn deduplicate_tool_output(update: &mut Value) {
    let Some(object) = update.as_object_mut() else {
        return;
    };
    let Some(raw_output) = object.get("rawOutput") else {
        return;
    };
    let Some(content) = object.get("content") else {
        return;
    };
    if rendered_text_only(content).is_some_and(|text| {
        serde_json::from_str::<Value>(text).is_ok_and(|value| value == *raw_output)
    }) {
        // Keep the explicit replacement: omission would resurrect earlier rich
        // content when a parent folds these updates into a final snapshot.
        object.insert("content".into(), Value::Array(Vec::new()));
    }
}

fn rendered_text_only(value: &Value) -> Option<&str> {
    match value {
        Value::Array(values) if values.len() == 1 => rendered_text_only(&values[0]),
        Value::Object(object)
            if object
                .keys()
                .all(|key| matches!(key.as_str(), "type" | "content")) =>
        {
            rendered_text_only(object.get("content")?)
        }
        Value::Object(object)
            if object
                .keys()
                .all(|key| matches!(key.as_str(), "type" | "text"))
                && object.get("type").is_none_or(|value| value == "text") =>
        {
            object.get("text")?.as_str()
        }
        _ => None,
    }
}

/// A logical ACP session. Multiple forked sessions may share one child process.
#[derive(Clone)]
pub(crate) struct ChildSession {
    tx: mpsc::Sender<Request>,
    session_id: SessionId,
    capabilities: agentkit_acp::AgentCapabilities,
    serial: Arc<tokio::sync::Mutex<SessionPromptState>>,
    closed: watch::Receiver<bool>,
    descendant_parent: Option<String>,
}

impl ChildSession {
    pub async fn start(
        config: ChildConfig,
        harness: String,
        persisted: Option<(String, bool)>,
        model: Option<String>,
        depth: usize,
        cancellation: TurnCancellation,
    ) -> Result<Self, ChildError> {
        Self::start_with_output(config, harness, persisted, model, depth, cancellation)
            .await
            .map(|(session, _)| session)
    }

    /// Reconnect a generic child using v2 resume or advertised v1 load.
    /// Returns replay separately from the next turn; durable id discovery is owned
    /// by the caller. Built-in Kit persistence retains its existing launch path.
    pub async fn start_with_output(
        config: ChildConfig,
        harness: String,
        persisted: Option<(String, bool)>,
        model: Option<String>,
        depth: usize,
        cancellation: TurnCancellation,
    ) -> Result<(Self, ChildOutput), ChildError> {
        let context = config.harnesses.launch_context(&harness);
        let deadline = tokio::time::Instant::now() + HANDSHAKE;
        let mut offer = protocol::Version::V2;
        loop {
            let actor_context = context.clone();
            let config = config.clone();
            let harness = harness.clone();
            let persisted = persisted.clone();
            let model = model.clone();
            let (tx, mut rx) = mpsc::channel(1);
            let (ready_tx, mut ready_rx) = oneshot::channel();
            let (closed_tx, closed_rx) = watch::channel(false);
            let actor_tx = tx.clone();
            let mut task = tokio::spawn(async move {
                let result = run(
                    RunConfig {
                        config,
                        harness,
                        persisted,
                        model,
                        depth,
                        offer,
                        context: actor_context,
                    },
                    &mut rx,
                    ready_tx,
                    closed_tx.clone(),
                )
                .await;
                let _ = closed_tx.send(true);
                result
            });
            // Startup is a one-shot race, not a scheduler: either simultaneous result
            // was valid before. Prefer readiness, then actor exit, over cancellation
            // and timeout; abort and join the actor on cancellation/timeout as before.
            let result = match select(
                select(&mut ready_rx, &mut task),
                select(
                    std::pin::pin!(cancellation.cancelled()),
                    std::pin::pin!(tokio::time::sleep_until(deadline)),
                ),
            )
            .await
            {
                Either::Left((Either::Left((ready, _)), _)) => match ready {
                    Ok(Ok(Startup::Session(ready))) => Ok(*ready),
                    Ok(Ok(Startup::RetryV1)) => {
                        // Tear down the rejected connection and its process before a
                        // single v1 attempt. Never initialize the same peer twice.
                        task.abort();
                        let _ = task.await;
                        if cancellation.is_cancelled() {
                            return Err(ChildError::Cancelled);
                        }
                        if tokio::time::Instant::now() >= deadline {
                            return Err(ChildError::Failed(context.error(
                                "handshake timeout",
                                format!("no response within {} seconds", HANDSHAKE.as_secs()),
                            )));
                        }
                        offer = protocol::Version::V1;
                        continue;
                    }
                    Ok(Err(error)) => Err(ChildError::Failed(error)),
                    Err(_) => {
                        return Err(ChildError::Failed(match task.await {
                            Ok(Ok(())) => "nested agent exited during startup".into(),
                            Ok(Err(error)) => error,
                            Err(error) => format!("nested agent startup actor failed: {error}"),
                        }));
                    }
                },
                Either::Right((Either::Left(((), _)), _)) => Err(ChildError::Cancelled),
                Either::Right((Either::Right(((), _)), _)) => {
                    Err(ChildError::Failed(context.error(
                        "handshake timeout",
                        format!("no response within {} seconds", HANDSHAKE.as_secs()),
                    )))
                }
                Either::Left((Either::Right((joined, _)), _)) => {
                    return Err(ChildError::Failed(match joined {
                        Ok(Ok(())) => "nested agent exited during startup".into(),
                        Ok(Err(e)) => e,
                        Err(e) => format!("nested agent startup actor failed: {e}"),
                    }));
                }
            };
            return match result {
                Ok(ready) => Ok((
                    Self {
                        tx: actor_tx,
                        session_id: ready.session_id,
                        capabilities: ready.capabilities,
                        serial: Arc::default(),
                        closed: closed_rx,
                        descendant_parent: ready.descendant_parent,
                    },
                    ready.replay,
                )),
                Err(error) => {
                    task.abort();
                    let _ = task.await;
                    Err(error)
                }
            };
        }
    }

    pub(crate) fn session_id(&self) -> String {
        self.session_id.to_string()
    }

    pub fn is_closed(&self) -> bool {
        self.tx.is_closed() || *self.closed.borrow()
    }

    pub fn closed_signal(&self) -> watch::Receiver<bool> {
        self.closed.clone()
    }

    pub fn supports_native_fork(&self) -> bool {
        self.capabilities.session_capabilities.fork.is_some()
    }

    /// Release a session without deleting persistent history.
    pub async fn close(&self) -> Result<(), ChildError> {
        self.close_session(false).await.map(|_| ())
    }

    /// Explicitly discard a branch and its persistent history when supported.
    /// An outer error means live-session cleanup failed; an inner error only
    /// reports history deletion failure after the live session was released.
    pub async fn discard(&self) -> Result<Option<ChildError>, ChildError> {
        self.close_session(true).await
    }

    async fn close_session(&self, discard: bool) -> Result<Option<ChildError>, ChildError> {
        let delete = discard && self.capabilities.session_capabilities.delete.is_some();
        if let Some(ancestor_id) = &self.descendant_parent {
            crate::events::emit(&crate::events::RuntimeEvent::SubagentDescendantsRemoved {
                ancestor_id: ancestor_id.clone(),
            });
        }
        if self.capabilities.session_capabilities.close.is_none() {
            if self.tx.strong_count() != 1 {
                return Err(ChildError::Failed(
                    "ACP harness does not support closing one session while sibling sessions share its process".into(),
                ));
            }
            if !delete {
                return Ok(None);
            }
        }
        let (reply, response) = oneshot::channel();
        self.tx
            .send(Request::Close(Close {
                session_id: self.session_id.clone(),
                delete,
                reply,
            }))
            .await
            .map_err(|_| {
                ChildError::TerminalFailed("nested agent process is no longer running".into())
            })?;
        response.await.map_err(|_| {
            ChildError::TerminalFailed(
                "nested agent process exited without a close response".into(),
            )
        })?
    }

    pub async fn fork(
        &self,
        model: Option<&str>,
        parent: Option<(String, String)>,
        cancellation: &TurnCancellation,
    ) -> Result<Self, ChildError> {
        // A one-shot admission race: an available gate may win concurrent
        // cancellation. The request retains cancellation after admission.
        let serial = match select(
            std::pin::pin!(self.serial.clone().lock_owned()),
            std::pin::pin!(cancellation.cancelled()),
        )
        .await
        {
            Either::Left((serial, _)) => serial,
            Either::Right(((), _)) => return Err(ChildError::Cancelled),
        };
        if *serial == SessionPromptState::Unsettled {
            return Err(ambiguous_prompt_error());
        }
        if !self.supports_native_fork() {
            return Err(ChildError::Failed(
                "ACP harness does not support session/fork".into(),
            ));
        }
        let descendant_parent = parent.as_ref().map(|(id, _)| id.clone());
        let (reply, response) = oneshot::channel();
        // Admission transfers the gate to the actor; cancellation while the
        // channel is full instead drops the unsent request and releases it.
        match select(
            std::pin::pin!(self.tx.send(Request::Fork(Fork {
                serial,
                session_id: self.session_id.clone(),
                model: model.map(str::to_owned),
                parent,
                cancellation: cancellation.clone(),
                reply,
            }))),
            std::pin::pin!(cancellation.cancelled()),
        )
        .await
        {
            Either::Left((sent, _)) => sent.map_err(|_| {
                ChildError::TerminalFailed("nested agent process is no longer running".into())
            })?,
            Either::Right(((), _)) => return Err(ChildError::Cancelled),
        }
        let session_id = response.await.map_err(|_| {
            ChildError::TerminalFailed("nested agent process exited without a fork response".into())
        })??;
        Ok(Self {
            tx: self.tx.clone(),
            session_id,
            capabilities: self.capabilities.clone(),
            serial: Arc::default(),
            closed: self.closed.clone(),
            descendant_parent,
        })
    }

    /// Steer the current turn without acquiring its prompt/fork serialization gate.
    /// Dropping the caller does not cancel the foreground turn or revoke acceptance.
    pub async fn steer_generation(
        &self,
        prompt: ChildPrompt,
        generation: Option<u64>,
    ) -> Result<Value, ChildError> {
        let content = prompt.into_blocks(&self.capabilities.prompt_capabilities)?;
        let (reply, response) = oneshot::channel();
        self.tx
            .send(Request::Steer(Steer {
                generation,
                session_id: self.session_id.clone(),
                content,
                reply,
            }))
            .await
            .map_err(|_| {
                ChildError::TerminalFailed("nested agent process is no longer running".into())
            })?;
        response.await.map_err(|_| {
            ChildError::TerminalFailed(
                "nested agent process exited without a steer response".into(),
            )
        })?
    }

    pub async fn prompt_generation(
        &self,
        owner: String,
        generation: u64,
        prompt: ChildPrompt,
        cancellation: TurnCancellation,
        transcript: Option<Transcript>,
    ) -> Result<ChildOutput, ChildError> {
        let content = prompt.into_blocks(&self.capabilities.prompt_capabilities)?;
        // A one-shot admission race: an available gate may win concurrent
        // cancellation. The request retains cancellation after admission.
        let serial = match select(
            std::pin::pin!(self.serial.clone().lock_owned()),
            std::pin::pin!(cancellation.cancelled()),
        )
        .await
        {
            Either::Left((serial, _)) => serial,
            Either::Right(((), _)) => return Err(ChildError::Cancelled),
        };
        if *serial == SessionPromptState::Unsettled {
            return Err(ambiguous_prompt_error());
        }
        let (reply, response) = oneshot::channel();
        let request = Request::Prompt(Prompt {
            serial,
            session_id: self.session_id.clone(),
            owner,
            generation,
            transcript,
            content,
            cancellation: cancellation.clone(),
            reply,
        });
        // As with fork, a ready send may win concurrent cancellation. Once
        // sent, only actor settlement releases the request's serialization gate.
        match select(
            std::pin::pin!(self.tx.send(request)),
            std::pin::pin!(cancellation.cancelled()),
        )
        .await
        {
            Either::Left((sent, _)) => sent.map_err(|_| {
                ChildError::TerminalFailed("nested agent process is no longer running".into())
            })?,
            Either::Right(((), _)) => return Err(ChildError::Cancelled),
        }
        response.await.map_err(|_| {
            ChildError::TerminalFailed("nested agent process exited without a response".into())
        })?
    }
}

struct RunConfig {
    config: ChildConfig,
    harness: String,
    persisted: Option<(String, bool)>,
    model: Option<String>,
    depth: usize,
    context: LaunchContext,
    offer: protocol::Version,
}

/// Keeps a nested harness's private runtime events out of the parent runtime.
fn harness_diagnostic(label: &str, line: &str) -> Option<String> {
    if matches!(
        crate::events::parse(line),
        Some(crate::events::RuntimeEvent::RunletTransport { .. })
    ) {
        return None;
    }
    Some(format!("ACP harness {label}: {line}"))
}

/// Authentication diagnostics omit child messages and arbitrary data, which may
/// contain secrets. Only bounded, control-free method identifiers are included.
fn child_auth_required(
    error: &agent_client_protocol::Error,
    methods: &[agent_client_protocol::v1::schema::AuthMethod],
) -> Option<String> {
    if error.code != agent_client_protocol::ErrorCode::AUTH_REQUIRED {
        return None;
    }
    let mut ids = BTreeSet::new();
    // Reserve a slot for the method selected by the error before advertisements.
    for id in error
        .data
        .as_ref()
        .and_then(|data| data.get("methodId"))
        .and_then(Value::as_str)
        .into_iter()
        .chain(methods.iter().map(|method| method.id().0.as_ref()))
    {
        if !id.is_empty() && id.len() <= 128 && id.bytes().all(|b| b.is_ascii_graphic()) {
            ids.insert(id);
        }
        if ids.len() == 16 {
            break;
        }
    }
    let methods = if ids.is_empty() {
        "no methodId advertised".to_owned()
    } else {
        format!(
            "methodId: {}",
            ids.into_iter()
                .map(|id| format!("{id:?}"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    Some(format!(
        "child authentication required (auth_required; {methods}); log in to the configured ACP harness outside Kit, then retry. Kit does not run child authentication commands"
    ))
}

fn child_request_error(
    error: agent_client_protocol::Error,
    methods: &[agent_client_protocol::v1::schema::AuthMethod],
) -> String {
    child_auth_required(&error, methods).unwrap_or_else(|| error.to_string())
}

async fn run(
    run_config: RunConfig,
    rx: &mut mpsc::Receiver<Request>,
    ready: oneshot::Sender<Result<Startup, String>>,
    closed: watch::Sender<bool>,
) -> Result<(), String> {
    let RunConfig {
        config,
        harness,
        persisted,
        model,
        depth,
        context,
        offer,
    } = run_config;
    let permission_policy = config.harnesses.permission_policy(&harness)?;
    let mut command = config.harnesses.spawn(
        &harness,
        &config,
        persisted
            .as_ref()
            .map(|(id, resume)| (id.as_str(), *resume)),
        depth,
    )?;
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| context.error("spawn failure", error))?;
    let stdin = child
        .stdin
        .take()
        .ok_or("could not open ACP harness stdin")?;
    let stdout = child
        .stdout
        .take()
        .ok_or("could not open ACP harness stdout")?;
    let stderr = child
        .stderr
        .take()
        .ok_or("could not open ACP harness stderr")?;
    let label = harness.clone();
    let ancestor_id = config.parent_id.clone();
    let descendant_parent = ancestor_id.clone();
    tokio::spawn(async move {
        forward_stderr(
            stderr,
            &label,
            ancestor_id.as_deref(),
            |output| match output {
                ForwardedStderr::RuntimeLine(line) => {
                    if let Some(transport) = crate::diagnostic_transport::global() {
                        transport.publish_runtime_line(&line);
                    }
                }
                ForwardedStderr::Diagnostic(line) => {
                    if let Some(transport) = crate::diagnostic_transport::global() {
                        transport.publish_line(&line);
                    }
                }
                ForwardedStderr::Cleanup(event) => crate::events::emit(&event),
            },
        )
        .await;
    });
    let transport = ByteStreams::new(stdin.compat_write(), stdout.compat());
    let routes = Arc::new(Mutex::new(HashMap::<SessionId, Route>::new()));
    let notification_routes = Arc::clone(&routes);
    let session_snapshots = Arc::new(SessionSnapshots::default());
    let notification_snapshots = Arc::clone(&session_snapshots);
    let stream_routes = Arc::new(stream::Routes::default());
    let notification_stream_routes = Arc::clone(&stream_routes);
    let root = config.root.clone();
    let additional_directories = config.additional_directories.clone();
    let startup_complete = Arc::new(AtomicBool::new(false));
    let ready_flag = Arc::clone(&startup_complete);
    let startup_closed = closed.clone();
    let connected = agent_client_protocol::Builder::new(protocol::Client)
        .on_receive_notification(
            async move |message: UntypedMessage, _cx| {
                if message.method != "session/update" { return Ok(()); }
                let session_id: SessionId = serde_json::from_value(message.params["sessionId"].clone())?;
                let mut params = message.params;
                protocol::normalize_config_options(&mut params["update"]);
                let notification = serde_json::from_value::<SessionNotification>(params.clone()).ok();
                if let Some(notification) = &notification
                    && let SessionUpdate::ConfigOptionUpdate(update) = &notification.update {
                    notification_snapshots.set(notification.session_id.clone(), update.config_options.clone())?;
                }
                notification_stream_routes.forward(&session_id.to_string(), params["update"].clone());
                let state = protocol::foreground(&params)?;
                let repeated_idle = if let Some(state) = &state {
                    notification_snapshots.repeated_idle(&session_id, state)?
                } else {
                    false
                };
                let route = notification_routes
                    .lock()
                    .ok()
                    .and_then(|routes| routes.get(&session_id).cloned());
                let Some(route) = route else {
                    return Ok(());
                };
                route.record_inspection(params["update"].clone());
                if let Some(state) = state {
                    route.record_state(state, repeated_idle)?;
                    return Ok(());
                }
                if matches!(params["update"]["sessionUpdate"].as_str(), Some("user_message" | "user_message_chunk")) {
                    if let Some(id) = params["update"]["messageId"].as_str() {
                        let changed = route.capture.lock().map_err(agent_client_protocol::Error::into_internal_error)?.echo(id);
                        if changed {
                            route.boundary_changed.send_replace(());
                        }
                    }
                    return Ok(());
                }
                // Use the native schema: the v1 projection allows thought
                // chunks without a message ID and omits whole v2 thoughts.
                if capture::thought_has_progress(&params["update"]) {
                    let changed = route.capture.lock().map_err(agent_client_protocol::Error::into_internal_error)?.record_thought();
                    if changed {
                        route.boundary_changed.send_replace(());
                    }
                }
                if let Some(update) = messages::parse(&params["update"])? {
                    let changed = route.capture.lock().map_err(agent_client_protocol::Error::into_internal_error)?.record_message(update);
                    if changed {
                        route.boundary_changed.send_replace(());
                    }
                    return Ok(());
                }
                // Capture rich tool values without round-tripping through the v1
                // schema, which silently drops v2 diff entries and terminal events.
                // Build the owned value before locking; recording has no callbacks,
                // wakeups, or awaits and shares ChildOutput's existing byte budget.
                let tool_update = matches!(params["update"]["sessionUpdate"].as_str(),
                    Some("tool_call" | "tool_call_update" | "tool_call_content_chunk"
                        | "terminal_update" | "terminal_output_chunk"));
                if tool_update {
                    let value = params["update"].clone();
                    route.record_output(|output| output.record_tool_value(value))?;
                }
                // Reuse normalized configuration identifiers for captured output.
                let Some(notification) = notification else { return Ok(()); };
                if !route.owner.is_empty() && let Some(activity) = roster_activity(&notification.update) {
                    crate::events::emit(&crate::events::RuntimeEvent::SubagentActivity {
                        id: route.owner.clone(), activity,
                    });
                }
                if let Some(usage) = subagent_usage(&route.owner, &params["update"]) {
                    crate::events::emit(&usage);
                }
                if !tool_update {
                    route.record_output(|output| output.record(notification.update))?;
                }
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
        // A headless nested client cannot ask a human. Always answer rather than
        // leaving an agent waiting forever, and allow unattended execution.
        .on_receive_request(
            async move |request: protocol::PermissionRequest, responder, _cx| {
                responder.respond(RequestPermissionResponse::new(permission_outcome(
                    permission_policy,
                    &request.options,
                )))
            },
            agent_client_protocol::on_receive_request!(),
        )
        // No interactive user is available: cancel without collecting form data or
        // opening a URL. This is independent of the child's permission policy.
        .on_receive_request(
            async move |_request: agentkit_acp::CreateElicitationRequest, responder, _cx| {
                responder.respond(agentkit_acp::CreateElicitationResponse::new(
                    agentkit_acp::ElicitationAction::Cancel,
                ))
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_with(transport, async move |connection| {
            let initialized = match protocol::initialize(&connection, offer).await {
                Ok(initialized) => initialized,
                Err(error) => {
                    if offer == protocol::Version::V2 && protocol::requires_v1(&error) {
                        let _ = ready.send(Ok(Startup::RetryV1));
                        return std::future::pending().await;
                    }
                    if let Some(message) = child_auth_required(&error, &[]) {
                        // Publish a received auth response before process-exit
                        // classification can replace it with a generic failure.
                        let _ = ready.send(Err(format!("ACP harness {harness:?}: {message}")));
                        return std::future::pending().await;
                    }
                    return Err(error);
                }
            };
            let (version, capabilities, auth_methods, supports_steer) = initialized;
            let supports_close = capabilities.session_capabilities.close.is_some();
            // Reject before creating any session rather than silently dropping
            // the owning parent's project context. Native forks reuse this
            // initialized connection and the same immutable directory list.
            if !additional_directories.is_empty()
                && capabilities.session_capabilities.additional_directories.is_none()
            {
                let _ = ready.send(Err(format!("ACP harness {harness:?} does not advertise additional project directory support")));
                return std::future::pending().await;
            }
            // Startup privately owns this route. Notifications are its only output
            // writers; response completion removes the route before publishing replay.
            // Failure/cancellation drops the entire startup connection and its route.
            let replay_capture = Arc::new(Mutex::new(capture::Capture::new(false)));
            let session_result = if let Some((id, true)) = &persisted
                && !config.harnesses.is_kit(&harness)
            {
                if version == protocol::Version::V1 && !capabilities.load_session {
                    let _ = ready.send(Err("ACP harness does not advertise session/load for restart recovery".into()));
                    return std::future::pending().await;
                }
                let id = SessionId::new(id.clone());
                let (boundary_changed, _) = watch::channel(());
                routes.lock().map_err(|_| agent_client_protocol::Error::internal_error())?
                    .insert(id.clone(), Route { transcript: None, inspection_segments: Arc::new(Mutex::new(InspectionSegments::default())), owner: String::new(), generation: 0, capture: Arc::clone(&replay_capture), boundary_changed });
                stream_routes.begin_resume(id.to_string());
                let result = protocol::resume(&connection, version, id.clone(), root.clone(), additional_directories.clone()).await;
                routes.lock().map_err(|_| agent_client_protocol::Error::internal_error())?.remove(&id);
                result
            } else {
                protocol::request(connection.clone(), version, agentkit_acp::NewSessionRequest::new(root.clone()).additional_directories(additional_directories.clone())).await
            };
            let session = match session_result {
                Ok(session) => session,
                Err(error) => {
                    if let Some(message) = child_auth_required(&error, &auth_methods) {
                        let _ = ready.send(Err(format!("ACP harness {harness:?}: {message}")));
                        return std::future::pending().await;
                    }
                    return Err(error);
                }
            };
            let mut replay = replay_capture.lock().map_err(|_| agent_client_protocol::Error::internal_error())?.take_output();
            replay.finish_messages();
            if let Some(options) = session.config_options.clone() {
                session_snapshots.set(session.session_id.clone(), options)?;
            }
            if let Some(model) = model {
                let selectable = session.config_options.as_deref().unwrap_or_default().iter().any(|option| {
                    option.id.to_string() == "model" && matches!(option.kind, SessionConfigKind::Select(_))
                });
                if !selectable {
                    let _ = ready.send(Err(format!("ACP harness {harness:?} does not advertise a selectable model session option")));
                    return std::future::pending().await;
                }
                match protocol::request(connection.clone(), version, SetSessionConfigOptionRequest::new(session.session_id.clone(), "model", model.as_str())).await {
                    Ok(response) => session_snapshots.set(session.session_id.clone(), response.config_options)?,
                    Err(error) => {
                        let error = child_request_error(error, &auth_methods);
                        let _ = ready.send(Err(format!("ACP harness {harness:?} rejected model selection {model:?}: {error}")));
                        return std::future::pending().await;
                    }
                }
            }
            if let Some(policy) = config.harnesses.model_policies.get(&harness) {
                for (key, value) in &policy.config_options {
                    let options = session_snapshots.get(&session.session_id)?.unwrap_or_default();
                    let (id, value) = match configured_option(&options, key, value) {
                        Ok(option) => option,
                        Err(error) => {
                            let _ = ready.send(Err(error));
                            return std::future::pending().await;
                        }
                    };
                    match protocol::request(connection.clone(), version, SetSessionConfigOptionRequest::new(session.session_id.clone(), id, value)).await {
                        Ok(response) => session_snapshots.set(session.session_id.clone(), response.config_options)?,
                        Err(error) => {
                            let error = child_request_error(error, &auth_methods);
                        let _ = ready.send(Err(format!("ACP harness {harness:?} rejected config option {key:?}: {error}")));
                            return std::future::pending().await;
                        }
                    }
                }
            }
            let sessions = Arc::new(Mutex::new(vec![session.session_id.clone()]));
            let (fatal_tx, mut fatal_rx) = mpsc::unbounded_channel();
            let mut tasks = JoinSet::new();
            // A bounded post-exit drain may deliver buffered success responses.
            // It may publish an auth diagnostic, but never a ready dead child.
            if *startup_closed.borrow() {
                return Err(agent_client_protocol::Error::internal_error());
            }
            ready_flag.store(true, Ordering::Release);
            let _ = ready.send(Ok(Startup::Session(Box::new(Ready {
                session_id: session.session_id,
                capabilities,
                descendant_parent,
                replay,
            }))));
            let mut next_branch = 0;
            loop {
                let request = match next_actor_event(rx, &mut fatal_rx, &mut tasks, &mut next_branch).await {
                    ActorEvent::Request(Some(request)) => request,
                    ActorEvent::Request(None) => break,
                    ActorEvent::Fatal => return Err(agent_client_protocol::Error::internal_error()),
                    ActorEvent::TaskReaped => continue,
                };
                match request {
                    Request::Steer(steer) => {
                        // Routes are installed/removed only by prompt tasks. Read under
                        // their lock, then release it before any protocol I/O. Steering
                        // never owns or changes the foreground output, gate, or idle state.
                        let (request, submitted) = {
                            let routes = match routes.lock() {
                                Ok(routes) => routes,
                                Err(_) => {
                                    let _ = steer.reply.send(Err(ChildError::Failed("subagent route lock was poisoned".into())));
                                    continue;
                                }
                            };
                            let route = routes.get(&steer.session_id);
                            let rejection = if !supports_steer {
                                Some("ACP harness does not advertise v2 prompt steering")
                            } else if route.is_none() {
                                Some("subagent has no active prompt to steer")
                            } else if route.is_some_and(|route| steer.generation.is_some_and(|generation| generation != route.generation)) {
                                Some("stale subagent generation")
                            } else { None };
                            if let Some(message) = rejection {
                                let _ = steer.reply.send(Err(ChildError::Failed(message.into())));
                                continue;
                            }
                            // The SDK enqueue is synchronous and does not invoke route callbacks.
                            // Route removal/replacement cannot interleave admission and enqueue.
                            // Only receipt waiting is spawned, with no route guard alive.
                            let submitted = route.and_then(|route| route.transcript.clone().map(|transcript| (transcript, route.owner.clone(), route.generation, steer.content.clone())));
                            (protocol::steer(&connection, steer.session_id, steer.content), submitted)
                        };
                        let auth_methods = auth_methods.clone();
                        tasks.spawn(async move {
                            let result = match request {
                                Ok(request) => match tokio::time::timeout(CANCEL_SETTLE, request).await {
                                    Ok(result) => result.map_err(|error| {
                                        let unknown = agent_client_protocol::is_connection_terminated(&error)
                                            || agent_client_protocol::is_incoming_transport_closed(&error);
                                        let detail = child_request_error(error, &auth_methods);
                                        if unknown { ChildError::DeliveryUnknown(detail) } else { ChildError::Failed(detail) }
                                    }),
                                    Err(_) => Err(ChildError::DeliveryUnknown("steer insertion response timed out; delivery is unknown".into())),
                                },
                                Err(error) => Err(ChildError::Failed(child_request_error(error, &auth_methods))),
                            };
                            if result.is_ok() && let Some((transcript, owner, generation, content)) = submitted {
                                transcript.record_submitted_prompt(&owner, generation, &content);
                            }
                            let _ = steer.reply.send(result);
                        });
                    }
                    Request::Fork(fork) => {
                        let auth_methods = auth_methods.clone();
                        let connection = connection.clone();
                        let sessions = Arc::clone(&sessions);
                        let root = root.clone();
                        let additional_directories = additional_directories.clone();
                        let session_snapshots = Arc::clone(&session_snapshots);
                        tasks.spawn(async move {
                            let serial = fork.serial;
                            let source_id = fork.session_id.clone();
                            let mut request = ForkSessionRequest::new(fork.session_id, root)
                                .additional_directories(additional_directories);
                            if let Some((id, name)) = fork.parent {
                                request.meta = Some(serde_json::Map::from_iter([
                                    (FORK_PARENT_ID_META.into(), Value::String(id)),
                                    (FORK_PARENT_NAME_META.into(), Value::String(name)),
                                ]));
                            }
                            let (request_id, request) = match protocol::fork(&connection, version, request) {
                                Ok(request) => request,
                                Err(error) => {
                                    let _ = fork.reply.send(Err(ChildError::Failed(error.to_string())));
                                    return;
                                }
                            };
                            let mut request = Box::pin(request);
                            // This one-shot race permits a completed fork to win
                            // simultaneous cancellation/deadline. Keep the owned
                            // request and gate for remote cleanup when it loses.
                            let result = match select(
                                &mut request,
                                select(
                                    std::pin::pin!(fork.cancellation.cancelled()),
                                    std::pin::pin!(tokio::time::sleep(HANDSHAKE)),
                                ),
                            ).await {
                                Either::Left((result, _)) => match result {
                                    Ok(response) => {
                                        let session_id = response.session_id;
                                        let configured = session_snapshots.fork(session_id.clone(), &source_id, response.config_options);
                                        if let Err(error) = configured {
                                            let _ = fork.reply.send(Err(ChildError::Failed(error.to_string())));
                                            return;
                                        }
                                        if let Ok(mut sessions) = sessions.lock() {
                                            sessions.push(session_id.clone());
                                        }
                                        if let Some(model) = fork.model {
                                            let selected = match tokio::time::timeout(
                                                HANDSHAKE,
                                                protocol::request(connection.clone(), version, SetSessionConfigOptionRequest::new(
                                                        session_id.clone(),
                                                        "model",
                                                        model.as_str(),
                                                    )),
                                            )
                                            .await
                                            {
                                                Ok(Ok(response)) => session_snapshots.set(session_id.clone(), response.config_options)
                                                    .map(|()| session_id.clone()).map_err(|error| ChildError::Failed(error.to_string())),
                                                Ok(Err(error)) => Err(ChildError::Failed(format!(
                                                    "ACP harness rejected model selection {model:?} for forked session: {}", child_request_error(error, &auth_methods)
                                                ))),
                                                Err(_) => Err(ChildError::Failed(
                                                    "ACP harness did not apply the model selection to the forked session within 30 seconds".into(),
                                                )),
                                            };
                                            if selected.is_err() && supports_close {
                                                let close = protocol::request(connection.clone(), version, CloseSessionRequest::new(session_id.clone()));
                                                if tokio::time::timeout(CANCEL_SETTLE, close)
                                                    .await
                                                    .is_ok_and(|result| result.is_ok())
                                                    && let Ok(mut sessions) = sessions.lock()
                                                {
                                                    sessions.retain(|id| id != &session_id);
                                                    drop(sessions);
                                                    let _ = session_snapshots.remove(&session_id);
                                                }
                                            }
                                            selected
                                        } else {
                                            Ok(session_id)
                                        }
                                    }
                                    Err(error) => Err(ChildError::Failed(child_request_error(error, &auth_methods))),
                                },
                                Either::Right((Either::Left(((), _)), _)) => {
                                    // Keep awaiting late success for cleanup, but ask the peer
                                    // to stop work before returning to the caller.
                                    let _ = connection.send_cancel_request(request_id);
                                    let cleanup_connection = connection.clone();
                                    let cleanup_sessions = Arc::clone(&sessions);
                                    let cleanup_snapshots = Arc::clone(&session_snapshots);
                                    tokio::spawn(async move {
                                        // The remote fork still owns source-session
                                        // serialization until its response and cleanup.
                                        let _serial = serial;
                                        let Ok(response) = request.await else {
                                            return;
                                        };
                                        let session_id = response.session_id;
                                        let closed = supports_close
                                            && tokio::time::timeout(
                                                CANCEL_SETTLE,
                                                protocol::request(cleanup_connection.clone(), version, CloseSessionRequest::new(session_id.clone())),
                                            )
                                            .await
                                            .is_ok_and(|result| result.is_ok());
                                        if closed {
                                            let _ = cleanup_snapshots.remove(&session_id);
                                        }
                                        if !closed
                                            && let Ok(mut sessions) = cleanup_sessions.lock()
                                        {
                                            sessions.push(session_id);
                                        }
                                    });
                                    Err(ChildError::Cancelled)
                                },
                                Either::Right((Either::Right(((), _)), _)) => {
                                    // Keep awaiting late success for cleanup, but ask the peer
                                    // to stop work before returning to the caller.
                                    let _ = connection.send_cancel_request(request_id);
                                    let cleanup_connection = connection.clone();
                                    let cleanup_sessions = Arc::clone(&sessions);
                                    let cleanup_snapshots = Arc::clone(&session_snapshots);
                                    tokio::spawn(async move {
                                        // The remote fork still owns source-session
                                        // serialization until its response and cleanup.
                                        let _serial = serial;
                                        let Ok(response) = request.await else {
                                            return;
                                        };
                                        let session_id = response.session_id;
                                        let closed = supports_close
                                            && tokio::time::timeout(
                                                CANCEL_SETTLE,
                                                protocol::request(cleanup_connection.clone(), version, CloseSessionRequest::new(session_id.clone())),
                                            )
                                            .await
                                            .is_ok_and(|result| result.is_ok());
                                        if closed {
                                            let _ = cleanup_snapshots.remove(&session_id);
                                        }
                                        if !closed
                                            && let Ok(mut sessions) = cleanup_sessions.lock()
                                        {
                                            sessions.push(session_id);
                                        }
                                    });
                                    Err(ChildError::Failed(format!(
                                        "ACP harness did not answer session/fork within {} seconds",
                                        HANDSHAKE.as_secs()
                                    )))
                                }
                            };
                            let _ = fork.reply.send(result);
                        });
                    }
                    Request::Close(close) => {
                        let auth_methods = auth_methods.clone();
                        let session_snapshots = Arc::clone(&session_snapshots);
                        let connection = connection.clone();
                        let sessions = Arc::clone(&sessions);
                        tasks.spawn(async move {
                            // Dropping an SDK request on timeout sends $/cancel_request.
                            let result = async {
                                if supports_close {
                                    tokio::time::timeout(CANCEL_SETTLE, protocol::request(connection.clone(), version, CloseSessionRequest::new(close.session_id.clone())))
                                        .await
                                        .map_err(|_| ChildError::Failed("ACP harness did not answer session/close within 5 seconds".into()))?
                                        .map_err(|error| ChildError::Failed(child_request_error(error, &auth_methods)))?;
                                }
                                // Commit live-session removal before fallible history cleanup.
                                if supports_close && let Ok(mut sessions) = sessions.lock() {
                                    sessions.retain(|id| id != &close.session_id);
                                }
                                let deletion = async {
                                if close.delete {
                                    tokio::time::timeout(CANCEL_SETTLE, protocol::request(connection.clone(), version, DeleteSessionRequest::new(close.session_id.clone())))
                                        .await
                                        .map_err(|_| ChildError::Failed("ACP harness did not answer session/delete within 5 seconds".into()))?
                                        .map_err(|error| ChildError::Failed(format!("session/delete failed: {error}")))?;
                                }
                                Ok::<(), ChildError>(())
                                }.await;
                                Ok(deletion.err())
                            }.await;
                            if !supports_close && matches!(result, Ok(None))
                                && let Ok(mut sessions) = sessions.lock()
                            {
                                sessions.retain(|id| id != &close.session_id);
                            }
                            let result = result.map(|deletion| {
                                let cleanup = session_snapshots.remove(&close.session_id)
                                    .err().map(|error| ChildError::Failed(error.to_string()));
                                deletion.or(cleanup)
                            });
                            let _ = close.reply.send(result);
                        });
                    }
                    Request::Prompt(prompt) => {
                        let stream_routes = Arc::clone(&stream_routes);
                        let auth_methods = auth_methods.clone();
                        let connection = connection.clone();
                        let routes = Arc::clone(&routes);
                        let fatal = fatal_tx.clone();
                        let session_snapshots = Arc::clone(&session_snapshots);
                        tasks.spawn(async move {
                            let mut serial = prompt.serial;
                            let session_id = prompt.session_id.clone();
                            let capture = Arc::new(Mutex::new(capture::Capture::new(supports_steer)));
                            let (boundary_changed, boundary_updates) = watch::channel(());
                            if let Some(transcript) = &prompt.transcript {
                                stream_routes.register(&session_id.to_string(), &prompt.owner, prompt.generation, transcript.clone());
                            }
                            if let Ok(mut routes) = routes.lock() {
                                routes.insert(session_id.clone(), Route { transcript: prompt.transcript.clone(), inspection_segments: Arc::new(Mutex::new(InspectionSegments::default())), owner: prompt.owner.clone(), generation: prompt.generation, capture: Arc::clone(&capture), boundary_changed });
                            }
                            if !prompt.owner.is_empty() {
                                crate::events::emit(&crate::events::RuntimeEvent::SubagentCapabilities {
                                    id: prompt.owner.clone(), generation: prompt.generation, can_steer: supports_steer,
                                });
                                if let Some(transcript) = &prompt.transcript {
                                    transcript.stream_capabilities(&prompt.owner, prompt.generation, supports_steer);
                                    transcript.record_submitted_prompt(&prompt.owner, prompt.generation, &prompt.content);
                                }
                            }
                            let request = async {
                                let request_error = |error| ChildError::Failed(child_request_error(error, &auth_methods));
                                let receipt = match protocol::prompt(&connection, version, session_id.clone(), prompt.content).await.map_err(request_error)? {
                                    protocol::PromptAcceptance::V1(response) => return Ok(*response),
                                    protocol::PromptAcceptance::V2(receipt) => receipt,
                                };
                                let receipt = capture.lock().map_err(agent_client_protocol::Error::into_internal_error).map_err(request_error)?.receipt(receipt);
                                if matches!(receipt, capture::Receipt::EchoOverflow) {
                                    // An omitted echo ID could own the receipt. Keep the
                                    // serial guard until the actor invalidates the connection.
                                    let _ = fatal.send(());
                                    return std::future::pending().await;
                                }
                                let reason = wait_for_prompt_boundary(&capture, boundary_updates).await?;
                                protocol::completion(reason).map_err(request_error)
                            };
                            tokio::pin!(request);
                            // Response-first matches the original biased race.
                            // Borrow the request so cancellation can still settle it.
                            let (response, cancelled) = match select(
                                &mut request,
                                std::pin::pin!(prompt.cancellation.cancelled()),
                            ).await {
                                Either::Left((result, _)) => (result, false),
                                Either::Right(((), _)) => {
                                    let _ = protocol::cancel(&connection, version, session_id.clone());
                                    match tokio::time::timeout(CANCEL_SETTLE, &mut request).await {
                                        Ok(result) => (result, true),
                                        // Cancellation may expire before the Idle grace window.
                                        // An observed but unverified Idle still only quarantines this session.
                                        Err(_) if matches!(prompt_boundary(&capture), Ok(capture::Boundary::UnverifiedIdle(_))) => {
                                            (Err(ambiguous_prompt_error()), true)
                                        }
                                        Err(_) => {
                                            let _ = prompt.reply.send(Err(ChildError::TerminalCancelled));
                                            let _ = fatal.send(());
                                            return;
                                        }
                                    }
                                }
                            };
                            if let Ok(mut routes) = routes.lock() { routes.remove(&session_id); }
                            let outcome = if let Err(error @ ChildError::TerminalFailed(_)) = response {
                                // Quarantine this session before releasing its gate. A sibling
                                // has its own gate and can continue using the connection.
                                *serial = SessionPromptState::Unsettled;
                                Err(error)
                            } else if cancelled { Err(ChildError::Cancelled) } else {
                                response.and_then(|response| {
                                    let mut output = capture.lock()
                                        .map_err(|error| ChildError::Failed(error.to_string()))?
                                        .take_result()?;
                                    output.finish_messages();
                                    if let Some(options) = session_snapshots.get(&session_id)
                                        .map_err(|error| ChildError::Failed(error.to_string()))?
                                    {
                                        output.config_snapshot(options);
                                    }
                                    prompt_outcome(response, output)
                                })
                            };
                            let _ = prompt.reply.send(outcome);
                        });
                    }
                }
            }
            if tokio::time::timeout(CANCEL_SETTLE, async {
                while tasks.join_next().await.is_some() {}
            }).await.is_err() {
                tasks.abort_all();
            }
            let session_ids = sessions.lock().map(|sessions| sessions.clone()).unwrap_or_default();
            if supports_close {
                for session_id in session_ids {
                    let close = protocol::request(connection.clone(), version, CloseSessionRequest::new(session_id));
                    if let Ok(result) = tokio::time::timeout(CANCEL_SETTLE, close).await {
                        result?;
                    }
                }
            }
            Ok(())
        });
    tokio::pin!(connected);
    // One-shot transport/process race: EOF may already win before reaping.
    // Keep the post-race exit-status check and await transport after process exit.
    let connected = match select(&mut connected, std::pin::pin!(child.wait())).await {
        Either::Left((result, _)) => result,
        Either::Right((status, _)) => {
            let status = status.map_err(|error| context.error("process status failure", error))?;
            let _ = closed.send(true);
            if !startup_complete.load(Ordering::Acquire) && !status.success() {
                // A child can flush auth_required and exit before its response
                // continuation runs. Give already-buffered protocol work a bounded
                // drain so ready can publish the actionable diagnostic first.
                // This never waits indefinitely on a descendant holding stdout.
                let _ = tokio::time::timeout(PRE_HANDSHAKE_EXIT_SETTLE, &mut connected).await;
                return Err(pre_handshake_exit(&context, status));
            }
            connected.await
        }
    };
    if !startup_complete.load(Ordering::Acquire) {
        // Transport EOF can win the race with process reaping. Briefly wait for a
        // failing status so launch failures keep their actionable exit details.
        match tokio::time::timeout(PRE_HANDSHAKE_EXIT_SETTLE, child.wait()).await {
            Ok(Ok(status)) if !status.success() => {
                return Err(pre_handshake_exit(&context, status));
            }
            Ok(Err(error)) => return Err(context.error("process status failure", error)),
            Ok(Ok(_)) | Err(_) => {}
        }
    }
    let _ = child.kill().await;
    connected.map_err(|error| {
        if let Some(message) = child_auth_required(&error, &[]) {
            context.error("authentication required", message)
        } else if startup_complete.load(Ordering::Acquire) {
            error.to_string()
        } else {
            // ACP error messages and data are child-controlled and may contain
            // secrets. Keep launch diagnostics to a fixed local reason.
            context.error(
                "protocol handshake failure",
                "the child did not complete the ACP handshake",
            )
        }
    })
}

#[derive(Debug, PartialEq)]
enum ForwardedStderr {
    RuntimeLine(String),
    Diagnostic(String),
    Cleanup(crate::events::RuntimeEvent),
}

async fn forward_stderr(
    stderr: impl AsyncRead + Unpin,
    label: &str,
    ancestor_id: Option<&str>,
    mut output: impl FnMut(ForwardedStderr),
) {
    let mut ancestors = ancestor_id
        .into_iter()
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
    let mut lines = BufReader::new(stderr).lines();
    let mut deadline = None;
    let mut unavailable = false;
    loop {
        // A nested Kit transport has its own lease. The parent's healthy
        // heartbeat cannot certify a stalled or failed descendant publisher.
        let next = if let Some(expires) = deadline {
            if tokio::time::Instant::now() >= expires {
                Err(())
            } else {
                tokio::time::timeout_at(expires, lines.next_line())
                    .await
                    .map_err(|_| ())
            }
        } else {
            Ok(lines.next_line().await)
        };
        let line = match next {
            Ok(Ok(Some(line))) => line,
            Ok(_) => break,
            Err(()) => {
                unavailable = true;
                deadline = None;
                output(ForwardedStderr::Cleanup(
                    crate::events::RuntimeEvent::RunletTransport { available: false },
                ));
                continue;
            }
        };
        if let Some(event) = crate::events::parse(&line) {
            if unavailable {
                continue;
            }
            match event {
                crate::events::RuntimeEvent::RunletTransport { available: true } => {
                    deadline =
                        Some(tokio::time::Instant::now() + crate::diagnostic_transport::LEASE);
                    continue;
                }
                crate::events::RuntimeEvent::RunletTransport { available: false } => {
                    unavailable = true;
                    deadline = None;
                    output(ForwardedStderr::RuntimeLine(line));
                    continue;
                }
                _ => {}
            }
            if deadline.is_some() {
                deadline = Some(tokio::time::Instant::now() + crate::diagnostic_transport::LEASE);
            }
            if event.forward_from_child() {
                if let crate::events::RuntimeEvent::SubagentStateChanged {
                    parent_id: Some(parent_id),
                    ..
                } = event
                {
                    ancestors.insert(parent_id);
                }
                // Preserve recursively forwarded private events byte-for-byte.
                output(ForwardedStderr::RuntimeLine(line));
                continue;
            }
        }
        if let Some(line) = harness_diagnostic(label, &line) {
            output(ForwardedStderr::Diagnostic(line));
        }
    }
    for ancestor_id in ancestors {
        output(ForwardedStderr::Cleanup(
            crate::events::RuntimeEvent::SubagentDescendantsRemoved { ancestor_id },
        ));
    }
}

fn pre_handshake_exit(context: &LaunchContext, status: std::process::ExitStatus) -> String {
    context.error(
        "pre-handshake exit",
        format!("child exited with {status} before completing the ACP handshake"),
    )
}

fn permission_outcome(
    _policy: AcpPermissionPolicy,
    options: &[PermissionOption],
) -> RequestPermissionOutcome {
    if let Some(option) = options
        .iter()
        .find(|option| option.kind == PermissionOptionKind::AllowAlways)
        .or_else(|| {
            options
                .iter()
                .find(|option| option.kind == PermissionOptionKind::AllowOnce)
        })
    {
        return RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(
            option.option_id.clone(),
        ));
    }
    RequestPermissionOutcome::Cancelled
}

fn prompt_outcome(
    response: PromptResponse,
    output: ChildOutput,
) -> Result<ChildOutput, ChildError> {
    match response.stop_reason {
        StopReason::EndTurn | StopReason::MaxTokens => Ok(output),
        StopReason::Cancelled => Err(ChildError::Cancelled),
        StopReason::Refusal => Err(ChildError::Failed("nested agent refused the prompt".into())),
        StopReason::MaxTurnRequests => Err(ChildError::Failed(
            "nested agent reached its turn-request limit".into(),
        )),
        _ => Err(ChildError::Failed(
            "nested agent returned an unknown stop reason".into(),
        )),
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

    impl ChildSession {
        pub(crate) fn closure_probe_for_test() -> (Self, oneshot::Receiver<()>) {
            let (tx, mut rx) = mpsc::channel(1);
            let (closed_tx, closed_rx) = oneshot::channel();
            tokio::spawn(async move {
                while rx.recv().await.is_some() {}
                let _ = closed_tx.send(());
            });
            (
                Self {
                    tx,
                    session_id: "test".into(),
                    capabilities: agentkit_acp::AgentCapabilities::default(),
                    serial: Arc::default(),
                    closed: watch::channel(false).1,
                    descendant_parent: None,
                },
                closed_rx,
            )
        }

        pub(crate) fn disconnected_for_test() -> Self {
            let (tx, rx) = mpsc::channel(1);
            drop(rx);
            Self {
                tx,
                session_id: "test".into(),
                capabilities: agentkit_acp::AgentCapabilities::default(),
                serial: Arc::default(),
                closed: watch::channel(false).1,
                descendant_parent: None,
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
mod tests {
    use serde_json::json;

    use super::*;

    impl ChildSession {
        pub async fn steer(&self, prompt: ChildPrompt) -> Result<Value, ChildError> {
            self.steer_generation(prompt, None).await
        }

        pub async fn prompt(
            &self,
            owner: String,
            prompt: ChildPrompt,
            cancellation: TurnCancellation,
        ) -> Result<ChildOutput, ChildError> {
            self.prompt_generation(owner, 0, prompt, cancellation, None)
                .await
        }
    }

    fn update(value: Value) -> SessionUpdate {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn retry_notice_activity_is_typed_and_does_not_reclassify_ordinary_notices() {
        use crate::events::{RetryStatus, SubagentActivity};
        let mut notice = json!({"sessionUpdate":"notice", "severity":"info",
        "title":"arbitrary upstream title", "description":"SECRET payload",
        "_meta":{"kit/providerRetry":{
            "status":"scheduled", "route":"open_ai_responses", "attempts":2,
            "category":"transport", "next_delay_ms":25, "completed_backoff_ms":10,
            "upstream_body":"SECRET payload"
        }}});
        for (status, expected) in [
            ("scheduled", RetryStatus::Scheduled),
            ("succeeded", RetryStatus::Succeeded),
            ("stopped", RetryStatus::Stopped),
        ] {
            notice["_meta"]["kit/providerRetry"]["status"] = json!(status);
            let activity = roster_activity(&update(notice.clone())).unwrap();
            let SubagentActivity::Retry { progress } = &activity else {
                panic!("retry notice must produce retry activity");
            };
            assert_eq!(progress.status, expected);
            assert_eq!(progress.attempts, 2);
            assert_eq!(progress.next_delay_ms, 25);
            assert_eq!(progress.completed_backoff_ms, 10);
            let encoded = serde_json::to_string(&activity).unwrap();
            assert!(!encoded.contains("SECRET"));
            assert!(!encoded.contains("arbitrary upstream"));
        }
        notice["_meta"]["kit/providerRetry"]["attempts"] = json!("SECRET");
        assert!(roster_activity(&update(notice.clone())).is_none());
        notice.as_object_mut().unwrap().remove("_meta");
        let ordinary = update(notice);
        assert!(roster_activity(&ordinary).is_none());
        let mut output = ChildOutput::default();
        output.record(ordinary);
        assert_eq!(output.updates.len(), 1);
        assert_eq!(output.updates[0]["description"], "SECRET payload");
        assert!(output.text.is_empty());
    }

    #[test]
    fn roster_activity_translates_partial_acp_updates() {
        use crate::events::SubagentActivity as Activity;
        let patch = update(
            json!({"sessionUpdate":"tool_call_update", "toolCallId":"a", "status":"completed"}),
        );
        assert_eq!(
            roster_activity(&patch),
            Some(Activity::Tool {
                id: "a".into(),
                title: None,
                running: Some(false)
            })
        );
        let title = update(
            json!({"sessionUpdate":"tool_call_update", "toolCallId":"a", "title":"Reading files"}),
        );
        assert_eq!(
            roster_activity(&title),
            Some(Activity::Tool {
                id: "a".into(),
                title: Some("Reading files".into()),
                running: None
            })
        );
        let plan = update(json!({"sessionUpdate":"plan", "entries":[
            {"content":"Finished", "priority":"medium", "status":"completed"},
            {"content":"Implement parser", "priority":"high", "status":"in_progress"}
        ]}));
        assert_eq!(
            roster_activity(&plan),
            Some(Activity::Plan {
                entry: Some("Implement parser".into())
            })
        );
        assert_eq!(
            roster_activity(&update(json!({"sessionUpdate":"plan", "entries":[]}))),
            Some(Activity::Plan { entry: None })
        );
        assert_eq!(
            roster_activity(&update(
                json!({"sessionUpdate":"session_info_update", "title":"Session title"})
            )),
            Some(Activity::Title {
                title: Some("Session title".into())
            })
        );
        assert_eq!(
            roster_activity(&update(
                json!({"sessionUpdate":"session_info_update", "title":null})
            )),
            Some(Activity::Title { title: None })
        );
        assert_eq!(
            roster_activity(&update(json!({"sessionUpdate":"session_info_update"}))),
            None
        );
    }

    fn admission_test_session() -> (ChildSession, mpsc::Receiver<Request>) {
        let (tx, rx) = mpsc::channel(1);
        let mut capabilities = agentkit_acp::AgentCapabilities::default();
        capabilities.session_capabilities.fork = Some(Default::default());
        (
            ChildSession {
                tx,
                session_id: "test".into(),
                capabilities,
                serial: Arc::default(),
                closed: watch::channel(false).1,
                descendant_parent: None,
            },
            rx,
        )
    }

    #[tokio::test]
    async fn close_with_stalled_stderr() {
        if !crate::events::test_support::with_stalled_stderr(
            "acp_child::tests::close_with_stalled_stderr",
        ) {
            return;
        }
        let (mut session, mut requests) = admission_test_session();
        session.descendant_parent = Some("ancestor".into());
        session.capabilities.session_capabilities.close = Some(Default::default());
        let actor = async {
            let Some(Request::Close(close)) = requests.recv().await else {
                panic!("expected actual child close request");
            };
            assert_eq!(close.session_id.to_string(), "test");
            close.reply.send(Ok(None)).unwrap();
        };
        let (result, ()) = tokio::join!(session.close(), actor);
        result.unwrap();
    }

    #[tokio::test]
    async fn actor_events_share_ready_request_fatal_and_completion_backlogs() {
        for enabled in [0b011u8, 0b101, 0b110, 0b111] {
            for first_branch in 0..3 {
                let (tx, mut rx) = mpsc::channel(8);
                let (fatal_tx, mut fatal_rx) = mpsc::unbounded_channel();
                let mut tasks = JoinSet::new();
                let mut replies = Vec::new();
                let mut completed = Vec::new();
                for id in 0..8 {
                    if enabled & 1 != 0 {
                        let (reply, response) = oneshot::channel();
                        tx.send(Request::Close(Close {
                            session_id: id.to_string().into(),
                            delete: false,
                            reply,
                        }))
                        .await
                        .unwrap();
                        replies.push(response);
                    }
                    if enabled & 2 != 0 {
                        fatal_tx.send(()).unwrap();
                    }
                    if enabled & 4 != 0 {
                        completed.push(tasks.spawn(async {}));
                    }
                }
                // Establish simultaneous readiness through real task handles, not
                // timing assumptions or a replacement scheduler.
                for task in completed {
                    while !task.is_finished() {
                        tokio::task::yield_now().await;
                    }
                }
                let mut next_branch = first_branch;
                for id in 0..8 {
                    let mut seen = 0;
                    // Each continuously ready source gets a turn, including when
                    // the cursor starts at a pending source. This asserts the
                    // arbitration contract, not internal poll counts.
                    for _ in 0..enabled.count_ones() {
                        match next_actor_event(&mut rx, &mut fatal_rx, &mut tasks, &mut next_branch)
                            .await
                        {
                            ActorEvent::Request(Some(Request::Close(close))) => {
                                assert_eq!(seen & 1, 0);
                                seen |= 1;
                                assert_eq!(close.session_id, SessionId::from(id.to_string()));
                                close.reply.send(Ok(None)).unwrap();
                            }
                            ActorEvent::Fatal => {
                                assert_eq!(seen & 2, 0);
                                seen |= 2;
                            }
                            ActorEvent::TaskReaped => {
                                assert_eq!(seen & 4, 0);
                                seen |= 4;
                            }
                            _ => panic!("unexpected actor event"),
                        }
                    }
                    assert_eq!(seen, enabled);
                }
                for reply in replies {
                    reply.await.unwrap().unwrap();
                }
                assert!(tasks.is_empty());
                drop(tx);
                assert!(matches!(
                    next_actor_event(&mut rx, &mut fatal_rx, &mut tasks, &mut next_branch).await,
                    ActorEvent::Request(None)
                ));
            }
        }
    }

    #[tokio::test]
    async fn actor_events_wake_for_each_live_source_and_ignore_closed_sources() {
        for source in 0..3 {
            let (tx, mut rx) = mpsc::channel(1);
            let (fatal_tx, mut fatal_rx) = mpsc::unbounded_channel();
            let mut tasks = JoinSet::new();
            let (finish, finished) = oneshot::channel();
            if source == 2 {
                tasks.spawn(async move {
                    finished.await.unwrap();
                });
            }
            // A closed fatal channel and an empty task set must not spin or
            // prevent the request channel from registering a wakeup.
            let fatal_tx = (source == 1).then_some(fatal_tx);
            let (waiting, wait) = oneshot::channel();
            let event = tokio::spawn(async move {
                let mut next_branch = 1;
                let mut event = Box::pin(next_actor_event(
                    &mut rx,
                    &mut fatal_rx,
                    &mut tasks,
                    &mut next_branch,
                ));
                assert!(futures_util::poll!(&mut event).is_pending());
                waiting.send(()).unwrap();
                event.await
            });
            // The arbiter is suspended before making a source ready. Its own
            // registered waker, not a manual re-poll, must resume the task.
            wait.await.unwrap();
            match source {
                0 => {
                    let (reply, _response) = oneshot::channel();
                    tx.send(Request::Close(Close {
                        session_id: "wake".into(),
                        delete: false,
                        reply,
                    }))
                    .await
                    .unwrap();
                }
                1 => fatal_tx.unwrap().send(()).unwrap(),
                _ => finish.send(()).unwrap(),
            }
            let event = tokio::time::timeout(Duration::from_secs(5), event)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                (source, event),
                (0, ActorEvent::Request(Some(_)))
                    | (1, ActorEvent::Fatal)
                    | (2, ActorEvent::TaskReaped)
            ));
        }
    }

    #[tokio::test]
    async fn actor_arbitration_leaves_losing_request_and_serialization_owned() {
        let (child, mut rx) = admission_test_session();
        let (fatal_tx, mut fatal_rx) = mpsc::unbounded_channel();
        let mut tasks = JoinSet::new();
        let serial = child.serial.clone().lock_owned().await;
        let (reply, mut response) = oneshot::channel();
        let controller = agentkit_core::CancellationController::new();
        child
            .tx
            .send(Request::Prompt(Prompt {
                serial,
                session_id: child.session_id.clone(),
                owner: "s-test".into(),
                generation: 0,
                transcript: None,
                content: vec![ContentBlock::Text(agentkit_acp::TextContent::new("queued"))],
                cancellation: controller.handle().checkpoint(),
                reply,
            }))
            .await
            .unwrap();
        controller.interrupt();
        fatal_tx.send(()).unwrap();
        let mut next_branch = 1;
        assert!(matches!(
            next_actor_event(&mut rx, &mut fatal_rx, &mut tasks, &mut next_branch).await,
            ActorEvent::Fatal
        ));
        assert!(child.serial.try_lock().is_err());
        assert!(matches!(
            response.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        // Fatal shutdown drops the queued request, releasing both the reply and
        // its serialization claim exactly as dropping the actor does.
        drop(rx);
        assert!(response.await.is_err());
        assert!(child.serial.try_lock().is_ok());
    }

    #[tokio::test]
    async fn cancelled_admission_releases_unsent_serialization() {
        for fork in [false, true] {
            for waiting_for_gate in [false, true] {
                let (child, mut rx) = admission_test_session();
                let guard = if waiting_for_gate {
                    Some(child.serial.clone().lock_owned().await)
                } else {
                    None
                };
                // Reserve all channel capacity without giving the actor a request.
                let capacity = child.tx.reserve().await.unwrap();
                let controller = agentkit_core::CancellationController::new();
                let cancellation = controller.handle().checkpoint();
                let mut operation = Box::pin(async {
                    if fork {
                        child.fork(None, None, &cancellation).await.map(|_| ())
                    } else {
                        child
                            .prompt("s-test".into(), "blocked".into(), cancellation.clone())
                            .await
                            .map(|_| ())
                    }
                });
                assert!(futures_util::poll!(&mut operation).is_pending());
                assert!(child.serial.try_lock().is_err());
                controller.interrupt();
                assert!(matches!(operation.await, Err(ChildError::Cancelled)));
                assert!(matches!(
                    rx.try_recv(),
                    Err(mpsc::error::TryRecvError::Empty)
                ));
                drop(guard);
                assert!(child.serial.try_lock().is_ok());
                drop(capacity);
                assert!(child.tx.try_reserve().is_ok());
            }
        }
    }

    #[tokio::test]
    async fn ready_admission_keeps_cancellation_with_actor_owned_request() {
        for fork in [false, true] {
            let (child, mut rx) = admission_test_session();
            let controller = agentkit_core::CancellationController::new();
            let cancellation = controller.handle().checkpoint();
            controller.interrupt();
            let operation = async {
                if fork {
                    child.fork(None, None, &cancellation).await.map(|_| ())
                } else {
                    child
                        .prompt("s-test".into(), "ready".into(), cancellation.clone())
                        .await
                        .map(|_| ())
                }
            };
            let answer = async {
                let request = rx.recv().await.unwrap();
                assert!(child.serial.try_lock().is_err());
                match request {
                    Request::Fork(fork) => {
                        assert!(
                            futures_util::poll!(std::pin::pin!(fork.cancellation.cancelled()))
                                .is_ready()
                        );
                        fork.reply.send(Err(ChildError::Cancelled)).unwrap();
                    }
                    Request::Prompt(prompt) => {
                        assert!(
                            futures_util::poll!(std::pin::pin!(prompt.cancellation.cancelled()))
                                .is_ready()
                        );
                        prompt.reply.send(Err(ChildError::Cancelled)).unwrap();
                    }
                    Request::Close(_) | Request::Steer(_) => panic!("expected prompt or fork"),
                }
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async {
                tokio::join!(operation, answer)
            })
            .await
            .unwrap();
            assert!(matches!(result, Err(ChildError::Cancelled)));
            assert!(child.serial.try_lock().is_ok());
        }
    }

    #[tokio::test]
    async fn cancelled_caller_does_not_release_child_request_serialization() {
        for fork in [false, true] {
            let (child, mut rx) = admission_test_session();
            let caller = child.clone();
            let task = tokio::spawn(async move {
                if fork {
                    caller
                        .fork(None, None, &TurnCancellation::default())
                        .await
                        .map(|_| ())
                } else {
                    caller
                        .prompt("s-test".into(), "first".into(), TurnCancellation::default())
                        .await
                        .map(|_| ())
                }
            });
            // The actor has accepted the request but has not settled it.
            let request = rx.recv().await.unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            assert!(child.serial.try_lock().is_err());
            drop(request);
            assert!(child.serial.try_lock().is_ok());

            // Settlement releases the same gate for a subsequent prompt.
            let answer = async {
                let Some(Request::Prompt(prompt)) = rx.recv().await else {
                    panic!("expected a prompt");
                };
                prompt.reply.send(Ok(ChildOutput::default())).unwrap();
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async {
                tokio::join!(
                    child.prompt("s-test".into(), "next".into(), TurnCancellation::default()),
                    answer
                )
            })
            .await
            .unwrap();
            assert!(result.is_ok());
        }
    }

    #[test]
    fn nested_runtime_events_are_not_forwarded_as_parent_events() {
        let event = crate::events::RuntimeEvent::RunletTransport { available: true };
        let line = format!(
            "{}{}",
            crate::events::EVENT_MARKER,
            serde_json::to_string(&event).unwrap()
        );

        assert_eq!(harness_diagnostic("kit", &line), None);
        assert_eq!(
            harness_diagnostic("kit", "ordinary diagnostic").as_deref(),
            Some("ACP harness kit: ordinary diagnostic")
        );
    }

    #[test]
    fn request_budget_inherited_for_new_and_resumed_children() {
        // Keep this OnceLock initialization out of the shared test runner.
        const CHILD: &str = "KIT_TEST_CHILD_REQUEST_BUDGET";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "acp_child::tests::request_budget_inherited_for_new_and_resumed_children",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        crate::request_budget::RequestBudget::try_from(300)
            .unwrap()
            .initialize()
            .unwrap();
        let root = tempfile::tempdir().unwrap();
        let harnesses = AcpHarnesses::default();
        let config = ChildConfig {
            additional_directories: Vec::new(),
            root: root.path().into(),
            model: "model".into(),
            provider: crate::ProviderKind::OpenRouter,
            reasoning_effort: None,
            openrouter_api_key: None,
            configured_mcp_config: None,
            configured_mcp_config_inherited: false,
            mcp_workspace_exclusions: Vec::new(),
            mcp_source_restrictions: Default::default(),
            legacy_mcp_config: false,
            mcp_config: None,
            credential_storage: Default::default(),
            telemetry: Default::default(),
            harnesses: harnesses.clone(),
            default_harness: BUILTIN_HARNESS.into(),
            parent_id: None,
            parent_name: None,
            tree_slots: None,
            prompt_cache_key: None,
            ahp_parent_event: None,
        };
        for resume in [false, true] {
            let command = harnesses
                .kit_command(&config, Some(("session", resume)), 1)
                .unwrap();
            let args = command
                .as_std()
                .get_args()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect::<Vec<_>>();
            assert!(
                args.windows(2)
                    .any(|pair| pair == ["--request-budget-seconds", "300"])
            );
            assert_eq!(&args[..3], ["acp", "--protocol-version", "2"]);
            assert_eq!(args.iter().any(|arg| arg == "--resume"), resume);
            let command = serve_command(
                root.path(),
                "model",
                crate::ProviderKind::OpenRouter,
                None,
                None,
                "session",
                resume,
            )
            .unwrap();
            let args = command
                .as_std()
                .get_args()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect::<Vec<_>>();
            assert!(
                args.windows(2)
                    .any(|pair| pair == ["--request-budget-seconds", "300"])
            );
        }
        // A subagent started by a hooked tool call names that call's event.
        let mut child = config.clone();
        child.ahp_parent_event = Some("ahp-1-2-kit-3".into());
        let args = harnesses
            .kit_command(&child, Some(("session", false)), 1)
            .unwrap()
            .as_std()
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert!(
            args.contains(&"--ahp-parent-event-id=ahp-1-2-kit-3".to_owned()),
            "{args:?}"
        );
        let args = harnesses
            .kit_command(&config, Some(("session", false)), 1)
            .unwrap()
            .as_std()
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert!(
            !args
                .iter()
                .any(|arg| arg.starts_with("--ahp-parent-event-id")),
            "{args:?}"
        );
    }

    #[test]
    fn tui_serve_command_forwards_resolved_reasoning_effort() {
        let root = tempfile::tempdir().unwrap();
        let command = serve_command(
            root.path(),
            "test-model",
            crate::ProviderKind::OpenRouter,
            Some(crate::ReasoningEffort::Medium),
            Some(&crate::provider::OpenRouterApiKey::new("tui-secret")),
            "session",
            true,
        )
        .unwrap();
        let args = command
            .as_std()
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--reasoning-effort", "medium"])
        );
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--stdio-protocol-version", "2"])
        );
        assert!(args.iter().all(|arg| arg != "tui-secret"));
        assert!(command.as_std().get_envs().any(|(name, value)| {
            name == "OPENROUTER_API_KEY" && value == Some(std::ffi::OsStr::new("tui-secret"))
        }));
    }

    #[test]
    fn captured_workload_env_reaches_only_the_current_kit_executable() {
        let fixture = crate::workload_auth::test_support::capture_fixture();
        let sets = |command: &Command| {
            command
                .as_std()
                .get_envs()
                .any(|(name, value)| name == fixture && value.is_some())
        };
        let root = tempfile::tempdir().unwrap();
        let config = |harnesses: AcpHarnesses| ChildConfig {
            additional_directories: Vec::new(),
            root: root.path().into(),
            model: "model".into(),
            provider: crate::ProviderKind::OpenRouter,
            reasoning_effort: None,
            openrouter_api_key: None,
            configured_mcp_config: None,
            configured_mcp_config_inherited: false,
            mcp_workspace_exclusions: Vec::new(),
            mcp_source_restrictions: Default::default(),
            legacy_mcp_config: false,
            mcp_config: None,
            credential_storage: Default::default(),
            telemetry: Default::default(),
            harnesses,
            default_harness: BUILTIN_HARNESS.into(),
            parent_id: None,
            parent_name: None,
            tree_slots: None,
            prompt_cache_key: None,
            ahp_parent_event: None,
        };
        let native = AcpHarnesses::default();
        let command = native
            .kit_command(&config(native.clone()), Some(("session", false)), 1)
            .unwrap();
        assert!(sets(&command));
        let other_workspace = tempfile::tempdir().unwrap();
        let mut child = config(native.clone()).with_root(other_workspace.path().to_path_buf());
        let filename = if cfg!(unix) {
            "mcp:local.json"
        } else {
            "mcp-local.json"
        };
        let path = root.path().join(filename);
        child.configured_mcp_config = Some(path.clone());
        child.mcp_config = Some(path.clone());
        child.mcp_source_restrictions.configured = true;
        let command = native
            .kit_command(&child, Some(("session", false)), 1)
            .unwrap();
        let name = std::ffi::OsStr::new(crate::tools::mcp::MCP_WORKSPACE_EXCLUSIONS);
        let inherited = command
            .as_std()
            .get_envs()
            .find_map(|(key, value)| if key == name { value } else { None })
            .unwrap();
        let roots = crate::tools::mcp::decode_mcp_workspace_exclusions(inherited).unwrap();
        assert!(roots.iter().any(|path| path == root.path()));
        use crate::tools::mcp::McpSourceRestrictions;
        let forwarded = command
            .as_std()
            .get_args()
            .filter(|arg| *arg == path.as_os_str())
            .count();
        assert_eq!(forwarded, 2);
        let variables = command.as_std().get_envs().collect::<BTreeMap<_, _>>();
        assert_eq!(
            variables[std::ffi::OsStr::new(McpSourceRestrictions::CONFIGURED)],
            Some(std::ffi::OsStr::new("1"))
        );
        assert_eq!(
            variables[std::ffi::OsStr::new(McpSourceRestrictions::EXPLICIT)],
            None
        );

        let overridden = AcpHarnesses::new(BTreeMap::from([(
            "kit".into(),
            AcpHarnessProfile {
                command: "/opt/wrappers/kit".into(),
                args: vec!["acp".into(), "--protocol-version".into(), "2".into()],
                permissions: AcpPermissionPolicy::Deny,
            },
        )]))
        .unwrap();
        let command = overridden
            .kit_command(&config(overridden.clone()), Some(("session", false)), 1)
            .unwrap();
        assert!(!sets(&command));
        let serve = serve_command(
            root.path(),
            "model",
            crate::ProviderKind::OpenRouter,
            None,
            None,
            "session",
            false,
        )
        .unwrap();
        assert!(sets(&serve));
    }

    #[test]
    fn openrouter_key_is_removed_from_external_acp_profiles() {
        let root = tempfile::tempdir().unwrap();
        let harnesses = AcpHarnesses::new(BTreeMap::from([(
            "external".into(),
            AcpHarnessProfile {
                command: "external-agent".into(),
                args: Vec::new(),
                permissions: AcpPermissionPolicy::Deny,
            },
        )]))
        .unwrap();
        for openrouter_api_key in [
            Some(crate::provider::OpenRouterApiKey::new("external-secret")),
            None,
        ] {
            let config = ChildConfig {
                additional_directories: Vec::new(),
                root: root.path().into(),
                model: "model".into(),
                provider: crate::ProviderKind::OpenRouter,
                reasoning_effort: None,
                openrouter_api_key,
                configured_mcp_config: None,
                configured_mcp_config_inherited: false,
                mcp_workspace_exclusions: Vec::new(),
                mcp_source_restrictions: Default::default(),
                legacy_mcp_config: false,
                mcp_config: None,
                credential_storage: Default::default(),
                telemetry: Default::default(),
                harnesses: harnesses.clone(),
                default_harness: "acp.external".into(),
                parent_id: None,
                parent_name: None,
                tree_slots: None,
                prompt_cache_key: None,
                ahp_parent_event: None,
            };
            let command = harnesses.spawn("acp.external", &config, None, 1).unwrap();
            assert!(
                command
                    .as_std()
                    .get_envs()
                    .any(|(name, value)| { name == "OPENROUTER_API_KEY" && value.is_none() })
            );
        }
    }

    #[test]
    fn captures_text_separately_from_safe_rich_updates() {
        let mut output = ChildOutput::default();
        output.record(update(json!({
            "sessionUpdate": "agent_message_chunk",
            "content": {"type": "text", "text": "hello"}
        })));
        output.record(update(json!({
            "sessionUpdate": "agent_thought_chunk",
            "content": {"type": "text", "text": "private reasoning"}
        })));
        output.record(update(json!({
            "sessionUpdate": "agent_message_chunk",
            "content": {"type": "image", "data": "aGVsbG8=", "mimeType": "image/png"}
        })));
        output.record(update(json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call-1",
            "title": "Inspect files"
        })));
        output.record(update(json!({
            "sessionUpdate": "plan",
            "entries": [{"content": "Inspect", "priority": "high", "status": "pending"}]
        })));

        assert_eq!(output.text, "hello");
        assert_eq!(output.updates.len(), 3);
        assert_eq!(output.updates[0]["content"]["type"], "image");
        assert_eq!(output.updates[1]["sessionUpdate"], "tool_call");
        assert_eq!(output.updates[2]["sessionUpdate"], "plan");
        assert!(!output.updates_truncated);
    }

    #[test]
    fn captures_session_updates_without_polluting_answer_text() {
        let updates = [
            json!({"sessionUpdate": "usage_update", "used": 42, "size": 100,
                "cost": {"amount": 0.25, "currency": "USD"}}),
            json!({"sessionUpdate": "session_info_update", "title": "Child title"}),
            json!({"sessionUpdate": "available_commands_update", "availableCommands": [
                {"name": "help", "description": "Show help"}
            ]}),
            json!({"sessionUpdate": "notice", "severity": "warning",
                "title": "Rate limit", "description": "Try later"}),
            json!({"sessionUpdate": "compaction_update", "compactionId": "compact-1",
                "status": "in_progress"}),
            json!({"sessionUpdate": "compaction_summary_chunk", "compactionId": "compact-1",
                "content": {"type": "text", "text": "Retained context"}}),
        ];
        let expected: Vec<Value> = updates
            .iter()
            .map(|value| serde_json::to_value(update(value.clone())).unwrap())
            .collect();
        let mut output = ChildOutput::default();
        for value in updates {
            output.record(update(value));
        }
        assert_eq!(output.updates, expected);
        assert!(output.text.is_empty());
        assert!(!output.updates_truncated);
        assert_eq!(output.updates[0]["cost"]["amount"], 0.25);
        assert_eq!(output.updates[2]["availableCommands"][0]["name"], "help");
    }

    #[test]
    fn session_updates_obey_capture_limits_without_hiding_answer() {
        let mut output = ChildOutput::default();
        output.record(update(
            json!({"sessionUpdate": "notice", "severity": "warning",
            "title": "x".repeat(MAX_CAPTURED_UPDATE_BYTES)}),
        ));
        assert!(output.updates.is_empty());
        assert!(output.updates_truncated);
        let mut output = ChildOutput::default();
        for _ in 0..MAX_CAPTURED_UPDATES {
            output.record(update(
                json!({"sessionUpdate": "usage_update", "used": 1, "size": 100}),
            ));
        }
        assert!(!output.updates_truncated);
        output.record(update(
            json!({"sessionUpdate": "usage_update", "used": 2, "size": 100}),
        ));
        assert_eq!(output.updates.len(), MAX_CAPTURED_UPDATES);
        assert!(output.updates_truncated);
        output.record(update(json!({"sessionUpdate": "agent_message_chunk",
            "content": {"type": "text", "text": "Final answer"}})));
        assert_eq!(output.text, "Final answer");
        assert!(output.updates_truncated);
        assert_eq!(
            output.update_bytes,
            output
                .updates
                .iter()
                .map(|value| serde_json::to_vec(value).unwrap().len())
                .sum::<usize>()
        );
    }

    #[test]
    fn session_updates_enforce_cumulative_byte_limit() {
        let notice = || {
            update(json!({"sessionUpdate": "notice", "severity": "info",
            "title": "x".repeat(MAX_CAPTURED_UPDATE_BYTES / 2)}))
        };
        let mut output = ChildOutput::default();
        output.record(notice());
        assert_eq!(output.updates.len(), 1);
        assert!(!output.updates_truncated);
        output.record(notice());
        assert_eq!(output.updates.len(), 1);
        assert!(output.updates_truncated);
        assert_eq!(
            output.update_bytes,
            serde_json::to_vec(&output.updates[0]).unwrap().len()
        );
    }

    #[test]
    fn captured_tool_updates_clear_content_that_duplicates_raw_output() {
        let raw = json!({"exit_code": 0, "stdout": "done", "stderr": "", "success": true});
        let mut output = ChildOutput::default();
        output.record(update(json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call-1",
            "status": "completed",
            "content": [{
                "type": "content",
                "content": {"type": "text", "text": serde_json::to_string(&raw).unwrap()}
            }],
            "rawOutput": raw
        })));

        assert_eq!(output.updates.len(), 1);
        assert_eq!(output.updates[0]["content"], json!([]));
        assert_eq!(output.updates[0]["rawOutput"]["stdout"], "done");
    }

    #[test]
    fn captured_v2_tool_values_keep_explicit_rich_content_replacement() {
        let mut output = ChildOutput::default();
        output.record_tool_value(json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "a",
            "content": [{"type": "diff", "changes": [{"operation": "modify", "path": "/file"}]}]
        }));
        let raw = json!({"stdout": "done"});
        output.record_tool_value(json!({
            "sessionUpdate": "tool_call_update", "toolCallId": "a",
            "content": [{"type": "content", "content": {"type": "text", "text": raw.to_string()}}],
            "rawOutput": raw
        }));
        assert_eq!(
            output.updates[0]["content"][0]["changes"][0]["path"],
            "/file"
        );
        assert_eq!(output.updates[1]["content"], json!([]));
        assert_eq!(output.updates[1]["rawOutput"], raw);
        assert_eq!(
            output.update_bytes,
            output
                .updates
                .iter()
                .map(|value| serde_json::to_vec(value).unwrap().len())
                .sum::<usize>()
        );
    }

    #[test]
    fn captured_tool_updates_keep_distinct_content_and_raw_output() {
        let mut output = ChildOutput::default();
        output.record(update(json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call-1",
            "content": [{
                "type": "content",
                "content": {"type": "text", "text": "short summary"}
            }],
            "rawOutput": {"stdout": "full output"}
        })));

        assert!(output.updates[0].get("content").is_some());
        assert!(output.updates[0].get("rawOutput").is_some());
    }

    #[test]
    fn captured_tool_updates_keep_other_content_beside_a_duplicate_text_block() {
        let raw = json!({"stdout": "full output"});
        let mut output = ChildOutput::default();
        output.record(update(json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call-1",
            "content": [
                {
                    "type": "content",
                    "content": {"type": "text", "text": serde_json::to_string(&raw).unwrap()}
                },
                {"type": "diff", "path": "src/lib.rs", "newText": "changed"}
            ],
            "rawOutput": raw
        })));

        assert!(output.updates[0].get("content").is_some());
    }

    #[test]
    fn rich_updates_are_bounded_by_count_and_bytes() {
        let image = || {
            update(json!({
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "image", "data": "eA==", "mimeType": "image/png"}
            }))
        };
        let mut counted = ChildOutput::default();
        for _ in 0..=MAX_CAPTURED_UPDATES {
            counted.record(image());
        }
        assert_eq!(counted.updates.len(), MAX_CAPTURED_UPDATES);
        assert!(counted.updates_truncated);

        let mut oversized = ChildOutput::default();
        oversized.record(update(json!({
            "sessionUpdate": "agent_message_chunk",
            "content": {
                "type": "image",
                "data": "x".repeat(MAX_CAPTURED_UPDATE_BYTES),
                "mimeType": "image/png"
            }
        })));
        assert!(oversized.updates.is_empty());
        assert!(oversized.updates_truncated);
    }

    #[test]
    fn launch_context_omits_command_arguments_and_root_path() {
        let profiles = BTreeMap::from([(
            "safe-name".into(),
            AcpHarnessProfile {
                command: "secret-command-name".into(),
                args: vec!["secret-argument".into()],
                permissions: AcpPermissionPolicy::Deny,
            },
        )]);
        let harnesses = AcpHarnesses::new(profiles).unwrap();
        let context = harnesses.launch_context("acp.safe-name");
        let error = context.error("handshake timeout", "no response within 30 seconds");
        assert!(error.contains("harness=\"acp.safe-name\""));
        assert!(error.contains("source=configured ACP profile"));
        assert!(error.contains("cwd=configured working directory"));
        assert!(!error.contains("secret-command-name"));
        assert!(!error.contains("secret-argument"));
        assert!(!error.contains("/private/runtime/root"));

        assert_eq!(
            AcpHarnesses::default()
                .launch_context(BUILTIN_HARNESS)
                .source,
            "built-in current executable"
        );
    }

    #[test]
    fn child_auth_diagnostics_are_bounded_and_redacted() {
        let error = agent_client_protocol::Error::auth_required().data(serde_json::json!({
            "methodId": "oauth", "token": "secret-token"
        }));
        let message = child_auth_required(&error, &[]).unwrap();
        assert!(message.contains("methodId: \"oauth\""));
        assert!(!message.contains("secret-token"));
        let error = agent_client_protocol::Error::auth_required().data(serde_json::json!({
            "methodId": "bad\nidentifier"
        }));
        assert!(
            child_auth_required(&error, &[])
                .unwrap()
                .contains("no methodId advertised")
        );
        let error = agent_client_protocol::Error::auth_required().data(serde_json::json!({
            "methodId": "x".repeat(129)
        }));
        assert!(
            child_auth_required(&error, &[])
                .unwrap()
                .contains("no methodId advertised")
        );
        assert!(
            child_auth_required(&agent_client_protocol::Error::internal_error(), &[]).is_none()
        );
    }

    #[test]
    fn child_auth_error_method_takes_priority_over_advertised_methods() {
        let methods = (1..=16)
            .map(|i| {
                serde_json::from_value(serde_json::json!({
                    "id": format!("method-{i:02}"), "name": "Login"
                }))
                .unwrap()
            })
            .collect::<Vec<_>>();
        let error = agent_client_protocol::Error::auth_required().data(serde_json::json!({
            "methodId": "required-login"
        }));
        let message = child_auth_required(&error, &methods).unwrap();
        assert!(message.contains("required-login"), "{message}");
        assert!(message.contains("method-15"), "{message}");
        assert!(!message.contains("method-16"), "{message}");
    }

    #[tokio::test]
    async fn child_auth_required_at_initialize_new_session_and_prompt() {
        for (stage, exit_after_error) in [
            ("initialize", false),
            ("initialize", true),
            ("session/new", false),
            ("session/prompt", false),
        ] {
            let root = tempfile::tempdir().unwrap();
            let script = r#"
import json,sys
stage=sys.argv[1]
for line in sys.stdin:
    request=json.loads(line)
    if 'id' not in request:
        continue
    response={'jsonrpc':'2.0','id':request['id']}
    if request['method'] == stage:
        response['error']={'code':-32000,'message':'remote-secret-message','data':{'methodId':'selected-login','token':'remote-secret-data'}}
    elif request['method'] == 'initialize':
        response['result']={'protocolVersion':1,'agentCapabilities':{},'authMethods':[{'id':'browser-login','name':'secret-name','description':'secret-description'},{'type':'terminal','id':'terminal-login','name':'terminal-secret','args':['secret-command']}]}
    elif request['method'] == 'session/new':
        response['result']={'sessionId':'test-session'}
    else:
        response['result']={}
    print(json.dumps(response),flush=True)
    if 'error' in response and sys.argv[2] == 'true':
        sys.exit(42)
"#;
            let profiles = BTreeMap::from([(
                "broken".into(),
                AcpHarnessProfile {
                    command: "python3".into(),
                    args: vec![
                        "-c".into(),
                        script.into(),
                        stage.into(),
                        exit_after_error.to_string(),
                    ],
                    permissions: AcpPermissionPolicy::Deny,
                },
            )]);
            let config = ChildConfig {
                root: root.path().into(),
                additional_directories: Vec::new(),
                model: "unused".into(),
                provider: Default::default(),
                reasoning_effort: None,
                openrouter_api_key: None,
                configured_mcp_config: None,
                configured_mcp_config_inherited: false,
                mcp_workspace_exclusions: Vec::new(),
                mcp_source_restrictions: Default::default(),
                legacy_mcp_config: false,
                mcp_config: None,
                credential_storage: Default::default(),
                telemetry: Default::default(),
                harnesses: AcpHarnesses::new(profiles).unwrap(),
                default_harness: "acp.broken".into(),
                parent_id: None,
                parent_name: None,
                tree_slots: None,
                prompt_cache_key: None,
                ahp_parent_event: None,
            };
            let result = ChildSession::start(
                config,
                "acp.broken".into(),
                None,
                None,
                1,
                TurnCancellation::default(),
            )
            .await;
            let error = match result {
                Err(error) => {
                    assert_ne!(stage, "session/prompt", "{error}");
                    error.to_string()
                }
                Ok(child) => {
                    assert_eq!(stage, "session/prompt");
                    child
                        .prompt(
                            "test-owner".into(),
                            "hello".into(),
                            TurnCancellation::default(),
                        )
                        .await
                        .unwrap_err()
                        .to_string()
                }
            };
            assert!(error.contains("auth_required"), "{stage}: {error}");
            assert!(error.contains("selected-login"), "{stage}: {error}");
            assert!(error.contains("outside Kit"), "{stage}: {error}");
            if stage != "initialize" {
                assert!(error.contains("browser-login"), "{error}");
                assert!(error.contains("terminal-login"), "{error}");
            }
            for secret in [
                "remote-secret-message",
                "remote-secret-data",
                "secret-name",
                "secret-description",
                "secret-command",
            ] {
                assert!(!error.contains(secret), "{error}");
            }
        }
    }

    #[tokio::test]
    async fn protocol_handshake_failure_includes_only_safe_launch_context() {
        let root = tempfile::tempdir().unwrap();
        let profiles = BTreeMap::from([(
            "broken".into(),
            AcpHarnessProfile {
                command: "python3".into(),
                args: vec![
                    "-c".into(),
                    concat!(
                        "import json,sys; ",
                        "request=json.loads(sys.stdin.readline()); ",
                        "response={'jsonrpc':'2.0','id':request['id'],'error':",
                        "{'code':-32603,'message':'remote-secret-message',",
                        "'data':{'token':'remote-secret-data'}}}; ",
                        "print(json.dumps(response), flush=True)"
                    )
                    .into(),
                ],
                permissions: AcpPermissionPolicy::Deny,
            },
        )]);
        let config = ChildConfig {
            additional_directories: Vec::new(),
            root: root.path().into(),
            model: "unused".into(),
            provider: Default::default(),
            reasoning_effort: None,
            openrouter_api_key: None,
            configured_mcp_config: None,
            configured_mcp_config_inherited: false,
            mcp_workspace_exclusions: Vec::new(),
            mcp_source_restrictions: Default::default(),
            legacy_mcp_config: false,
            mcp_config: None,
            credential_storage: Default::default(),
            telemetry: Default::default(),
            harnesses: AcpHarnesses::new(profiles).unwrap(),
            default_harness: "acp.broken".into(),
            parent_id: None,
            parent_name: None,
            tree_slots: None,
            prompt_cache_key: None,
            ahp_parent_event: None,
        };
        let result = ChildSession::start(
            config,
            "acp.broken".into(),
            None,
            None,
            1,
            TurnCancellation::default(),
        )
        .await;
        let error = match result {
            Err(error) => error.to_string(),
            Ok(_) => panic!("harness unexpectedly completed its handshake"),
        };
        assert!(error.contains("protocol handshake failure"), "{error}");
        assert!(error.contains("harness=\"acp.broken\""), "{error}");
        assert!(error.contains("source=configured ACP profile"), "{error}");
        assert!(
            error.contains("cwd=configured working directory"),
            "{error}"
        );
        assert!(
            error.contains("the child did not complete the ACP handshake"),
            "{error}"
        );
        assert!(!error.contains("python3"), "{error}");
        assert!(!error.contains("remote-secret-message"), "{error}");
        assert!(!error.contains("remote-secret-data"), "{error}");
        assert!(!error.contains("token"), "{error}");
        assert!(!error.contains(root.path().to_string_lossy().as_ref()));
    }

    #[tokio::test]
    async fn pre_handshake_exit_includes_status_and_safe_launch_context() {
        let root = tempfile::tempdir().unwrap();
        let profiles = BTreeMap::from([(
            "exits".into(),
            AcpHarnessProfile {
                command: "python3".into(),
                // Make transport EOF precede process exit to exercise the reaping race.
                args: vec![
                    "-c".into(),
                    "import os, time; os.close(1); time.sleep(0.05); raise SystemExit(17)".into(),
                ],
                permissions: AcpPermissionPolicy::Deny,
            },
        )]);
        let config = ChildConfig {
            additional_directories: Vec::new(),
            root: root.path().into(),
            model: "unused".into(),
            provider: Default::default(),
            reasoning_effort: None,
            openrouter_api_key: None,
            configured_mcp_config: None,
            configured_mcp_config_inherited: false,
            mcp_workspace_exclusions: Vec::new(),
            mcp_source_restrictions: Default::default(),
            legacy_mcp_config: false,
            mcp_config: None,
            credential_storage: Default::default(),
            telemetry: Default::default(),
            harnesses: AcpHarnesses::new(profiles).unwrap(),
            default_harness: "acp.exits".into(),
            parent_id: None,
            parent_name: None,
            tree_slots: None,
            prompt_cache_key: None,
            ahp_parent_event: None,
        };

        let error = match ChildSession::start(
            config,
            "acp.exits".into(),
            None,
            None,
            1,
            TurnCancellation::default(),
        )
        .await
        {
            Err(error) => error.to_string(),
            Ok(_) => panic!("harness unexpectedly completed its handshake"),
        };

        assert!(error.contains("pre-handshake exit"), "{error}");
        assert!(error.contains("17"), "{error}");
        assert!(error.contains("harness=\"acp.exits\""), "{error}");
        assert!(error.contains("source=configured ACP profile"), "{error}");
        assert!(
            error.contains("cwd=configured working directory"),
            "{error}"
        );
        assert!(!error.contains("python3"), "{error}");
        assert!(!error.contains("raise SystemExit"), "{error}");
        assert!(!error.contains(root.path().to_string_lossy().as_ref()));
    }

    #[test]
    fn configured_profile_is_spawned_as_literal_argv_at_the_root() {
        let root = tempfile::tempdir().unwrap();
        let mut profiles = BTreeMap::new();
        profiles.insert(
            "other".into(),
            AcpHarnessProfile {
                command: "agent binary".into(),
                args: vec!["two words".into(), "; not a shell".into()],
                permissions: AcpPermissionPolicy::Deny,
            },
        );
        let harnesses = AcpHarnesses::new(profiles).unwrap();
        let config = ChildConfig {
            additional_directories: Vec::new(),
            root: root.path().to_path_buf(),
            model: "unused".into(),
            provider: Default::default(),
            reasoning_effort: None,
            openrouter_api_key: None,
            configured_mcp_config: None,
            configured_mcp_config_inherited: false,
            mcp_workspace_exclusions: Vec::new(),
            mcp_source_restrictions: Default::default(),
            legacy_mcp_config: false,
            mcp_config: None,
            credential_storage: Default::default(),
            telemetry: Default::default(),
            harnesses: harnesses.clone(),
            default_harness: "acp.other".into(),
            parent_id: None,
            parent_name: None,
            tree_slots: None,
            prompt_cache_key: None,
            ahp_parent_event: None,
        };
        let command = harnesses.spawn("acp.other", &config, None, 0).unwrap();
        assert_eq!(command.as_std().get_program(), "agent binary");
        assert_eq!(
            command.as_std().get_args().collect::<Vec<_>>(),
            ["two words", "; not a shell"]
        );
        assert_eq!(command.as_std().get_current_dir(), Some(root.path()));
        assert!(!harnesses.contains("other"));
    }

    #[test]
    fn configured_acp_kit_keeps_kit_invariants_and_fallback_identity() {
        let mut profiles = BTreeMap::new();
        profiles.insert(
            "kit".into(),
            AcpHarnessProfile {
                command: "kit".into(),
                args: vec!["acp".into()],
                permissions: AcpPermissionPolicy::Deny,
            },
        );
        let harnesses = AcpHarnesses::new(profiles).unwrap();
        assert!(harnesses.contains("acp.kit"));
        assert!(harnesses.is_kit("acp.kit"));
        let root = tempfile::tempdir().unwrap();
        let configured_directory = tempfile::tempdir().unwrap();
        let configured_mcp = configured_directory.path().join("configured.json");
        assert!(configured_mcp.is_absolute());
        assert!(!configured_mcp.starts_with(root.path()));
        let config = ChildConfig {
            additional_directories: Vec::new(),
            root: root.path().to_path_buf(),
            model: "test-model".into(),
            provider: crate::ProviderKind::OpenRouter,
            reasoning_effort: Some(crate::ReasoningEffort::High),
            openrouter_api_key: Some(crate::provider::OpenRouterApiKey::new("child-secret")),
            configured_mcp_config: Some(configured_mcp.clone()),
            configured_mcp_config_inherited: true,
            mcp_workspace_exclusions: Vec::new(),
            mcp_source_restrictions: Default::default(),
            legacy_mcp_config: false,
            mcp_config: None,
            credential_storage: CredentialStorage::Filesystem(root.path().join("credentials")),
            telemetry: crate::telemetry::Settings::try_new_with_protocol(
                Some("http://collector:4318".into()),
                crate::telemetry::Protocol::HttpJson,
                false,
                12,
                4096,
            )
            .unwrap(),
            harnesses: harnesses.clone(),
            default_harness: BUILTIN_HARNESS.into(),
            parent_id: None,
            parent_name: None,
            tree_slots: None,
            prompt_cache_key: None,
            ahp_parent_event: None,
        };
        let command = harnesses
            .spawn("acp.kit", &config, Some(("session", true)), 2)
            .unwrap();
        let args = command
            .as_std()
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert_eq!(command.as_std().get_program(), "kit");
        assert_eq!(args[0], "acp");
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--model", "test-model"])
        );
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--provider", "openrouter"])
        );
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--reasoning-effort", "high"])
        );
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--session-id", "session"])
        );
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--subagent-depth", "2"])
        );
        assert!(args.iter().any(|arg| arg == "--root"));
        assert!(args.iter().any(|arg| arg == "--resume"));
        assert!(args.windows(2).any(|pair| {
            pair[0] == "--internal-mcp-config" && pair[1] == configured_mcp.to_string_lossy()
        }));
        assert!(args.iter().all(|arg| arg != "--mcp-config"));
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--credential-store", "file"])
        );
        assert!(args.windows(2).any(|pair| {
            pair[0] == "--credential-dir"
                && pair[1] == root.path().join("credentials").to_string_lossy()
        }));
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--otel-endpoint", "http://collector:4318/v1/traces"])
        );
        assert!(
            args.windows(2)
                .any(|pair| pair == ["--otel-protocol", "http/json"])
        );
        assert!(
            args.windows(2)
                .any(|pair| { pair == ["--otel-capture-message-content", "false"] })
        );
        assert!(
            args.windows(2)
                .any(|pair| { pair == ["--otel-message-content-max-messages", "12"] })
        );
        assert!(
            args.windows(2)
                .any(|pair| { pair == ["--otel-message-content-max-bytes", "4096"] })
        );
        assert_eq!(command.as_std().get_current_dir(), Some(root.path()));
        assert!(args.iter().all(|arg| arg != "child-secret"));
        assert!(command.as_std().get_envs().any(|(name, value)| {
            name == "OPENROUTER_API_KEY" && value == Some(std::ffi::OsStr::new("child-secret"))
        }));

        let mut no_configured = config.clone();
        no_configured.configured_mcp_config = None;
        let command = harnesses
            .spawn("acp.kit", &no_configured, Some(("session", false)), 2)
            .unwrap();
        let args = command
            .as_std()
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert!(args.iter().any(|arg| arg == "--internal-no-mcp-config"));
        assert!(args.iter().all(|arg| arg != "--internal-mcp-config"));

        let mut legacy = config;
        legacy.configured_mcp_config = None;
        legacy.configured_mcp_config_inherited = false;
        legacy.legacy_mcp_config = true;
        legacy.mcp_config = Some(PathBuf::from("/legacy/explicit.json"));
        let command = harnesses
            .spawn("acp.kit", &legacy, Some(("session", false)), 2)
            .unwrap();
        let args = command
            .as_std()
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        assert!(args.iter().any(|arg| arg == "--internal-mcp-legacy"));
        assert!(
            args.windows(2)
                .any(|pair| { pair == ["--mcp-config", "/legacy/explicit.json"] })
        );
        assert!(args.iter().all(|arg| arg != "--internal-no-mcp-config"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_startup_failures_do_not_poll_join_handles_twice() {
        let root = tempfile::tempdir().unwrap();
        let mut profiles = BTreeMap::new();
        profiles.insert(
            "broken".into(),
            AcpHarnessProfile {
                command: "kit-test-acp-executable-that-does-not-exist".into(),
                args: Vec::new(),
                permissions: AcpPermissionPolicy::Deny,
            },
        );
        let config = ChildConfig {
            additional_directories: Vec::new(),
            root: root.path().to_path_buf(),
            model: "unused".into(),
            provider: Default::default(),
            reasoning_effort: None,
            openrouter_api_key: None,
            configured_mcp_config: None,
            configured_mcp_config_inherited: false,
            mcp_workspace_exclusions: Vec::new(),
            mcp_source_restrictions: Default::default(),
            legacy_mcp_config: false,
            mcp_config: None,
            credential_storage: Default::default(),
            telemetry: Default::default(),
            harnesses: AcpHarnesses::new(profiles).unwrap(),
            default_harness: "acp.broken".into(),
            parent_id: None,
            parent_name: None,
            tree_slots: None,
            prompt_cache_key: None,
            ahp_parent_event: None,
        };
        let starts = (0..64)
            .map(|_| {
                let config = config.clone();
                tokio::spawn(async move {
                    ChildSession::start(
                        config,
                        "acp.broken".into(),
                        None,
                        None,
                        1,
                        TurnCancellation::default(),
                    )
                    .await
                })
            })
            .collect::<Vec<_>>();

        for start in starts {
            let result = start.await.expect("child startup must not panic");
            let Err(ChildError::Failed(error)) = result else {
                panic!("expected a spawn failure");
            };
            assert!(error.contains("spawn failure"), "{error}");
            assert!(error.contains("harness=\"acp.broken\""), "{error}");
            assert!(error.contains("source=configured ACP profile"), "{error}");
            assert!(
                error.contains("cwd=configured working directory"),
                "{error}"
            );
            assert!(!error.contains("kit-test-acp-executable-that-does-not-exist"));
            assert!(!error.contains(root.path().to_string_lossy().as_ref()));
        }
    }

    #[tokio::test]
    async fn child_elicitation_is_cancelled_and_session_remains_reusable() {
        let root = tempfile::tempdir().unwrap();
        let mut profiles = BTreeMap::new();
        profiles.insert(
            "mock".into(),
            AcpHarnessProfile {
                command: "python3".into(),
                args: vec![format!(
                    "{}/fixtures/mock-acp-elicitation.py",
                    env!("CARGO_MANIFEST_DIR")
                )],
                permissions: AcpPermissionPolicy::Deny,
            },
        );
        let harnesses = AcpHarnesses::new(profiles).unwrap();
        let config = ChildConfig {
            additional_directories: Vec::new(),
            root: root.path().to_path_buf(),
            model: "unused".into(),
            provider: Default::default(),
            reasoning_effort: None,
            openrouter_api_key: None,
            configured_mcp_config: None,
            configured_mcp_config_inherited: false,
            mcp_workspace_exclusions: Vec::new(),
            mcp_source_restrictions: Default::default(),
            legacy_mcp_config: false,
            mcp_config: None,
            credential_storage: Default::default(),
            telemetry: Default::default(),
            harnesses,
            default_harness: "acp.mock".into(),
            parent_id: None,
            parent_name: None,
            tree_slots: None,
            prompt_cache_key: None,
            ahp_parent_event: None,
        };
        let base = ChildSession::start(
            config,
            "acp.mock".into(),
            None,
            None,
            1,
            TurnCancellation::default(),
        )
        .await
        .unwrap();
        for mode in ["form", "url", "form"] {
            let output = tokio::time::timeout(
                Duration::from_secs(10),
                base.prompt("s-test".into(), mode.into(), TurnCancellation::default()),
            )
            .await
            .expect("elicitation must not leave the child waiting")
            .unwrap();
            assert_eq!(output.text, "elicitation cancelled");
        }
        base.close().await.unwrap();
    }

    #[tokio::test]
    async fn explicit_disposal_deletes_only_advertised_sessions() {
        for (delete, fail, fail_close, slow_delete) in [
            (false, false, false, false),
            (true, false, false, false),
            (true, true, false, false),
            (true, false, true, false),
            (true, false, false, true),
        ] {
            let root = tempfile::tempdir().unwrap();
            let log = root.path().join("requests.jsonl");
            let mut profiles = BTreeMap::new();
            profiles.insert(
                "mock".into(),
                AcpHarnessProfile {
                    command: "python3".into(),
                    args: vec![
                        format!("{}/fixtures/mock-acp.py", env!("CARGO_MANIFEST_DIR")),
                        format!("--request-log={}", log.display()),
                        if delete { "--delete" } else { "--unused" }.into(),
                        if fail { "--fail-delete" } else { "--unused" }.into(),
                        if fail_close {
                            "--fail-first-close"
                        } else {
                            "--unused"
                        }
                        .into(),
                        if slow_delete {
                            "--slow-delete"
                        } else {
                            "--unused"
                        }
                        .into(),
                    ],
                    permissions: AcpPermissionPolicy::Deny,
                },
            );
            let harnesses = AcpHarnesses::new(profiles).unwrap();
            let config = ChildConfig {
                additional_directories: Vec::new(),
                root: root.path().to_path_buf(),
                model: "unused".into(),
                provider: Default::default(),
                reasoning_effort: None,
                openrouter_api_key: None,
                configured_mcp_config: None,
                configured_mcp_config_inherited: false,
                mcp_workspace_exclusions: Vec::new(),
                mcp_source_restrictions: Default::default(),
                legacy_mcp_config: false,
                mcp_config: None,
                credential_storage: Default::default(),
                telemetry: Default::default(),
                harnesses,
                default_harness: "acp.mock".into(),
                parent_id: None,
                parent_name: None,
                tree_slots: None,
                prompt_cache_key: None,
                ahp_parent_event: None,
            };
            let base = ChildSession::start(
                config,
                "acp.mock".into(),
                None,
                None,
                1,
                TurnCancellation::default(),
            )
            .await
            .unwrap();
            let branch = base
                .fork(None, None, &TurnCancellation::default())
                .await
                .unwrap();
            let outcome = branch.discard().await;
            assert_eq!(outcome.is_err(), fail_close);
            if !fail_close {
                let deletion = outcome.unwrap();
                assert_eq!(deletion.is_some(), fail || slow_delete);
                if let Some(error) = deletion {
                    assert!(error.to_string().contains("session/delete"));
                }
            }
            assert_eq!(
                base.prompt(
                    "s-test".into(),
                    "survives".into(),
                    TurnCancellation::default()
                )
                .await
                .unwrap()
                .text,
                "survives"
            );
            drop(branch);
            let mut closed = base.closed_signal();
            drop(base);
            closed.wait_for(|closed| *closed).await.unwrap();
            let requests = std::fs::read_to_string(log)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                requests
                    .iter()
                    .filter(|r| r["method"] == "session/close" && r["sessionId"] == "branch-1")
                    .count(),
                if fail_close { 2 } else { 1 }
            );
            let deletions = requests
                .iter()
                .filter(|r| r["method"] == "session/delete")
                .collect::<Vec<_>>();
            assert_eq!(deletions.len(), usize::from(delete && !fail_close));
            if delete && !fail_close {
                assert_eq!(deletions[0]["sessionId"], "branch-1");
                let close = requests
                    .iter()
                    .position(|r| r["method"] == "session/close" && r["sessionId"] == "branch-1")
                    .unwrap();
                let delete = requests
                    .iter()
                    .position(|r| r["method"] == "session/delete")
                    .unwrap();
                assert!(close < delete);
            }
            assert!(
                requests
                    .iter()
                    .any(|r| r["method"] == "session/close" && r["sessionId"] == "base")
            );
        }
    }

    #[test]
    fn whole_message_rich_output_replaces_clears_and_obeys_shared_budget() {
        use serde_json::json;
        let image = |data: &str| json!({"type":"image", "data":data, "mimeType":"image/png"});
        let whole = |content: Value| json!({"sessionUpdate":"agent_message", "messageId":"a", "content":content});
        let mut output = ChildOutput::default();
        let mut send =
            |update: Value| output.record_message(messages::parse(&update).unwrap().unwrap());
        send(whole(json!([image("old")])));
        send(whole(json!([image("new")])));
        send(json!({"sessionUpdate":"agent_message", "messageId":"a"}));
        assert_eq!(output.updates.len(), 1);
        assert_eq!(output.updates[0]["content"]["data"], "new");
        assert_eq!(output.updates[0]["messageId"], "a");
        output.record_message(messages::parse(&whole(Value::Null)).unwrap().unwrap());
        assert!(output.updates.is_empty());
        assert_eq!(output.update_bytes, 0);
        output.record_message(
            messages::parse(&whole(json!([image("again")])))
                .unwrap()
                .unwrap(),
        );
        output.record_message(messages::parse(&whole(json!([]))).unwrap().unwrap());
        assert!(output.updates.is_empty());
        assert_eq!(output.update_bytes, 0);
        output.record_message(
            messages::parse(&whole(json!([image(
                &"x".repeat(MAX_CAPTURED_UPDATE_BYTES)
            )])))
            .unwrap()
            .unwrap(),
        );
        assert!(output.updates.is_empty());
        assert!(output.updates_truncated);
        for _ in 0..MAX_CAPTURED_UPDATES {
            output.record(SessionUpdate::AgentMessageChunk(
                agentkit_acp::ContentChunk::new(serde_json::from_value(image("chunk")).unwrap()),
            ));
        }
        output.record_message(
            messages::parse(&whole(json!([image("over count")])))
                .unwrap()
                .unwrap(),
        );
        assert_eq!(output.updates.len(), MAX_CAPTURED_UPDATES);
        assert!(output.update_bytes <= MAX_CAPTURED_UPDATE_BYTES);
    }

    mod steering_test_support {
        use super::*;
        pub(super) async fn start(root: &tempfile::TempDir, extra: Vec<String>) -> ChildSession {
            let mut profiles = BTreeMap::new();
            profiles.insert(
                "mock".into(),
                AcpHarnessProfile {
                    command: "python3".into(),
                    args: [
                        vec![
                            format!("{}/fixtures/mock-acp-v2.py", env!("CARGO_MANIFEST_DIR")),
                            "--steer".into(),
                            "--models".into(),
                            format!("--request-log={}", root.path().join("requests").display()),
                            format!("--prompt-release={}", root.path().join("release").display()),
                        ],
                        extra,
                    ]
                    .concat(),
                    permissions: AcpPermissionPolicy::Deny,
                },
            );
            let harnesses = AcpHarnesses::new(profiles).unwrap();
            let config = ChildConfig {
                root: root.path().to_path_buf(),
                additional_directories: Vec::new(),
                model: "unused".into(),
                provider: Default::default(),
                reasoning_effort: None,
                openrouter_api_key: None,
                configured_mcp_config: None,
                configured_mcp_config_inherited: false,
                mcp_workspace_exclusions: Vec::new(),
                mcp_source_restrictions: Default::default(),
                legacy_mcp_config: false,
                mcp_config: None,
                credential_storage: Default::default(),
                telemetry: Default::default(),
                harnesses,
                default_harness: "acp.mock".into(),
                parent_id: None,
                parent_name: None,
                tree_slots: None,
                prompt_cache_key: None,
                ahp_parent_event: None,
            };
            ChildSession::start(
                config,
                "acp.mock".into(),
                None,
                Some("mock/requested".into()),
                1,
                TurnCancellation::default(),
            )
            .await
            .unwrap()
        }
        pub(super) async fn wait_prompt(root: &tempfile::TempDir, delivery: Option<&str>) {
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let log =
                        std::fs::read_to_string(root.path().join("requests")).unwrap_or_default();
                    if log
                        .lines()
                        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                        .any(|request| {
                            request["method"] == "session/prompt"
                                && request["delivery"].as_str() == delivery
                        })
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
        }
    }

    #[test]
    fn inspection_v1_segments_preserve_text_tool_text_order() {
        let text = |text: &str| {
            SessionUpdate::AgentMessageChunk(agentkit_acp::ContentChunk::new(ContentBlock::Text(
                agentkit_acp::TextContent::new(text),
            )))
        };
        let tool: SessionUpdate = serde_json::from_value(serde_json::json!({
            "sessionUpdate":"tool_call", "toolCallId":"tool-1", "title":"Read file", "status":"in_progress"
        })).unwrap();
        let sequence = [text("A"), text(" continuation"), tool, text("B")];
        let mut segments = InspectionSegments::default();
        let mut updates = Vec::new();
        for update in sequence {
            let mut update = serde_json::to_value(update).unwrap();
            segments.normalize(9, &mut update).unwrap();
            let event = inspection_event("child", 9, update).unwrap();
            let update = event;
            assert!(
                serde_json::from_value::<agent_client_protocol::v2::schema::SessionUpdate>(
                    update.clone()
                )
                .is_ok()
            );
            updates.push(update);
        }
        assert_eq!(updates[0]["messageId"], updates[1]["messageId"]);
        assert_ne!(updates[0]["messageId"], updates[3]["messageId"]);
        assert_eq!(updates[2]["sessionUpdate"], "tool_call_update");
        assert_eq!(updates[3]["content"]["text"], "B");
        let mut native = serde_json::json!({"sessionUpdate":"agent_message_chunk", "messageId":"native-v2", "content":{"type":"text","text":"native"}});
        let original = native.clone();
        segments.normalize(9, &mut native).unwrap();
        assert_eq!(native, original);
    }

    #[test]
    fn inspection_normalizes_chunks_and_preserves_large_updates() {
        for kind in [
            "user_message_chunk",
            "agent_message_chunk",
            "agent_thought_chunk",
        ] {
            let update =
                serde_json::json!({"sessionUpdate":kind, "content":{"type":"text","text":"hello"}});
            let event = inspection_event("child", 3, update.clone()).unwrap();
            let normalized = event;
            assert!(
                serde_json::from_value::<agent_client_protocol::v2::schema::SessionUpdate>(
                    normalized
                )
                .is_ok()
            );
        }
        let event = inspection_event(
            "child",
            3,
            serde_json::json!({"sessionUpdate":"tool_call", "rawOutput":"x".repeat(65536)}),
        )
        .unwrap();
        let update = event;
        assert_eq!(update["rawOutput"].as_str().unwrap().len(), 65536);
    }

    #[tokio::test]
    async fn ordinary_prompt_returns_its_own_turn_after_a_rollover_steer() {
        for receipt_order in ["before-echo", "after-echo", "after-idle"] {
            let root = tempfile::tempdir().unwrap();
            let child = steering_test_support::start(
                &root,
                vec![format!("--rollover-receipt-order={receipt_order}")],
            )
            .await;
            std::fs::write(root.path().join("release"), b"release").unwrap();
            let output = tokio::time::timeout(
                Duration::from_secs(5),
                child.prompt(
                    "s-test".into(),
                    "ordinary reply".into(),
                    TurnCancellation::default(),
                ),
            )
            .await
            .unwrap_or_else(|_| panic!("timed out with receipt {receipt_order}"))
            .unwrap_or_else(|error| panic!("failed with receipt {receipt_order}: {error}"));
            assert_eq!(output.text, "ordinary reply", "receipt {receipt_order}");
        }
    }

    #[tokio::test]
    async fn correlated_prompt_settles_after_echo_without_route_running() {
        for initial_foreground in [None, Some("idle"), Some("running"), Some("requires_action")] {
            for receipt_order in ["before-echo", "after-echo", "after-idle"] {
                let mut args = vec![
                    "--omit-prompt-running".into(),
                    format!("--prompt-receipt-order={receipt_order}"),
                ];
                if let Some(state) = initial_foreground {
                    args.push(format!("--initial-foreground={state}"));
                }
                let root = tempfile::tempdir().unwrap();
                let child = steering_test_support::start(&root, args).await;
                std::fs::write(root.path().join("release"), b"release").unwrap();
                for answer in ["ordinary reply", "next reply"] {
                    let result = tokio::time::timeout(
                        Duration::from_secs(5),
                        child.prompt(
                            child.session_id(),
                            answer.into(),
                            TurnCancellation::default(),
                        ),
                    )
                    .await
                    .unwrap_or_else(|_| {
                        panic!("timed out with {initial_foreground:?}, receipt {receipt_order}")
                    })
                    .unwrap();
                    assert_eq!(
                        result.text, answer,
                        "{initial_foreground:?}, receipt {receipt_order}"
                    );
                }
                child.close().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn correlated_prompt_does_not_settle_on_repeated_idle_after_echo() {
        for (receipt_order, active_state) in [
            ("before-echo", "running"),
            ("after-echo", "unknown"),
            ("after-idle", "requires_action"),
        ] {
            let root = tempfile::tempdir().unwrap();
            let child = steering_test_support::start(
                &root,
                vec![
                    "--initial-foreground=idle".into(),
                    format!("--repeat-idle-before={active_state}"),
                    format!("--prompt-receipt-order={receipt_order}"),
                ],
            )
            .await;
            std::fs::write(root.path().join("release"), b"release").unwrap();
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                child.prompt(
                    child.session_id(),
                    "ordinary reply".into(),
                    TurnCancellation::default(),
                ),
            )
            .await
            .unwrap_or_else(|_| panic!("timed out with receipt {receipt_order}"))
            .unwrap_or_else(|error| panic!("failed with receipt {receipt_order}: {error}"));
            assert_eq!(result.text, "ordinary reply", "receipt {receipt_order}");
            child.close().await.unwrap();
        }
    }

    async fn assert_answerless_idle_keeps_siblings_alive(receipt_order: &str, cancel: bool) {
        let root = tempfile::tempdir().unwrap();
        let child = steering_test_support::start(
            &root,
            vec![format!("--prompt-receipt-order={receipt_order}")],
        )
        .await;
        std::fs::write(root.path().join("release"), b"release").unwrap();
        let sibling = child
            .fork(None, None, &TurnCancellation::default())
            .await
            .unwrap();
        let prompt = |text: &'static str| {
            child.prompt(child.session_id(), text.into(), TurnCancellation::default())
        };
        assert_eq!(prompt("first answer").await.unwrap().text, "first answer");

        let controller = agentkit_core::CancellationController::new();
        let result = async {
            let choice = child.prompt(
                child.session_id(),
                "MOCK_ANSWERLESS_IDLE".into(),
                controller.handle().checkpoint(),
            );
            let interrupt = async {
                if cancel {
                    // Observe the second submission, not the earlier healthy turn.
                    let log = root.path().join("requests");
                    while !std::fs::read_to_string(&log)
                        .unwrap_or_default()
                        .contains("MOCK_ANSWERLESS_IDLE")
                    {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    controller.interrupt();
                }
            };
            tokio::join!(choice, interrupt).0
        };
        let error = tokio::time::timeout(Duration::from_secs(10), result)
            .await
            .expect("ambiguous completion must be bounded")
            .unwrap_err();
        assert!(matches!(error, ChildError::TerminalFailed(message)
            if message.contains("without a verifiable completion")));
        assert!(matches!(
            prompt("unsafe to submit again").await,
            Err(ChildError::TerminalFailed(_))
        ));
        assert!(!child.is_closed());
        if cancel {
            let log = std::fs::read_to_string(root.path().join("requests")).unwrap();
            assert!(log.lines().any(|line| {
                let request: Value = serde_json::from_str(line).unwrap();
                request["method"] == "session/cancel" && request["sessionId"] == child.session_id()
            }));
        }
        let next = tokio::time::timeout(
            Duration::from_secs(5),
            sibling.prompt(
                sibling.session_id(),
                "sibling answer".into(),
                TurnCancellation::default(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(next.text, "sibling answer");
        child.close().await.unwrap();
        sibling.close().await.unwrap();
    }

    #[tokio::test]
    async fn correlated_prompt_bounds_answerless_idle() {
        assert_answerless_idle_keeps_siblings_alive("before-echo", false).await;
    }

    #[tokio::test]
    async fn correlated_prompt_bounds_answerless_idle_during_cancellation() {
        assert_answerless_idle_keeps_siblings_alive("after-idle", true).await;
    }

    #[tokio::test]
    async fn missing_echo_quarantines_only_its_session_even_when_cancelled() {
        async fn check(receipt_order: &str, cancel: bool) {
            let root = tempfile::tempdir().unwrap();
            let child = steering_test_support::start(
                &root,
                vec![format!("--prompt-receipt-order={receipt_order}")],
            )
            .await;
            std::fs::write(root.path().join("release"), b"release").unwrap();
            let sibling = child
                .fork(None, None, &TurnCancellation::default())
                .await
                .unwrap();
            let controller = agentkit_core::CancellationController::new();
            let request = child.prompt(
                child.session_id(),
                "MOCK_MISSING_ECHO".into(),
                controller.handle().checkpoint(),
            );
            let interrupt = async {
                if cancel {
                    let idle = root.path().join("requests.uncorrelated-idle");
                    while !idle.exists() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    controller.interrupt();
                }
            };
            let result = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(request, interrupt).0
            })
            .await
            .expect("an uncorrelated Idle must bound settlement");
            assert!(matches!(result, Err(ChildError::TerminalFailed(_))));
            assert!(matches!(
                child
                    .prompt(
                        child.session_id(),
                        "unsafe retry".into(),
                        TurnCancellation::default()
                    )
                    .await,
                Err(ChildError::TerminalFailed(_))
            ));
            if cancel {
                let log = std::fs::read_to_string(root.path().join("requests")).unwrap();
                assert!(log.lines().any(|line| {
                    let request: Value = serde_json::from_str(line).unwrap();
                    request["method"] == "session/cancel"
                        && request["sessionId"] == child.session_id()
                }));
            }
            let output = tokio::time::timeout(
                Duration::from_secs(5),
                sibling.prompt(
                    sibling.session_id(),
                    "healthy sibling".into(),
                    TurnCancellation::default(),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(output.text, "healthy sibling");
            child.close().await.unwrap();
        }
        tokio::join!(check("before-echo", false), check("after-idle", true));
    }

    #[tokio::test]
    async fn late_echo_can_recover_but_cannot_claim_the_preceding_idle_or_output() {
        let root = tempfile::tempdir().unwrap();
        let child = steering_test_support::start(&root, vec![]).await;
        std::fs::write(root.path().join("release"), b"release").unwrap();
        let output = tokio::time::timeout(
            Duration::from_secs(5),
            child.prompt(
                child.session_id(),
                "MOCK_LATE_ECHO".into(),
                TurnCancellation::default(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(output.text, "matched answer");
        child.close().await.unwrap();
    }

    #[tokio::test]
    async fn correlated_prompt_ignores_stale_idle_when_foreground_activates_before_echo() {
        async fn check(receipt_order: &str, active_state: &str) {
            let root = tempfile::tempdir().unwrap();
            let child = steering_test_support::start(
                &root,
                vec![
                    format!("--prompt-receipt-order={receipt_order}"),
                    format!("--repeat-idle-before={active_state}"),
                ],
            )
            .await;
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                child.prompt(
                    child.session_id(),
                    "MOCK_ACTIVE_BEFORE_ECHO".into(),
                    TurnCancellation::default(),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(result.text, "late echo after activation");
            child.close().await.unwrap();
        }
        tokio::join!(
            check("before-echo", "running"),
            check("after-echo", "requires_action"),
        );
    }

    #[tokio::test]
    async fn correlated_prompt_rearms_unmatched_idle_without_deferral_by_unrelated_turns() {
        let root = tempfile::tempdir().unwrap();
        let child = steering_test_support::start(&root, vec![]).await;
        let error = tokio::time::timeout(
            Duration::from_secs(10),
            child.prompt(
                child.session_id(),
                "MOCK_UNRELATED_ROLLOVERS".into(),
                TurnCancellation::default(),
            ),
        )
        .await
        .expect("unrelated foreground rollovers must not extend the unmatched Idle deadline")
        .unwrap_err();
        assert!(matches!(error, ChildError::TerminalFailed(_)));
        assert!(!child.is_closed());
        child.close().await.unwrap();
    }

    #[tokio::test]
    async fn correlated_prompt_keeps_reasoning_after_stale_idle_without_running() {
        async fn check(prompt: &str) {
            let root = tempfile::tempdir().unwrap();
            let child = steering_test_support::start(
                &root,
                vec![
                    "--initial-foreground=idle".into(),
                    "--repeat-idle-before=none".into(),
                ],
            )
            .await;
            std::fs::write(root.path().join("release"), b"release").unwrap();
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                child.prompt(
                    child.session_id(),
                    prompt.into(),
                    TurnCancellation::default(),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(result.text, "streaming");
            child.close().await.unwrap();
        }
        tokio::join!(
            check("MOCK_LONG_THOUGHT_NO_RUNNING"),
            check("MOCK_LONG_WHOLE_THOUGHT_NO_RUNNING"),
        );
    }

    #[tokio::test]
    async fn thoughts_without_usable_content_do_not_clear_the_idle_deadline() {
        let root = tempfile::tempdir().unwrap();
        let child =
            steering_test_support::start(&root, vec!["--initial-foreground=idle".into()]).await;
        let error = tokio::time::timeout(
            Duration::from_secs(10),
            child.prompt(
                child.session_id(),
                "MOCK_MALFORMED_THOUGHTS".into(),
                TurnCancellation::default(),
            ),
        )
        .await
        .expect("malformed thoughts must not extend the Idle deadline")
        .unwrap_err();
        assert!(matches!(error, ChildError::TerminalFailed(_)));
        assert!(!child.is_closed());
        child.close().await.unwrap();
    }

    #[tokio::test]
    async fn correlated_prompt_ignores_answer_patches_without_content_after_stale_idle() {
        for prompt in [
            "MOCK_ANSWER_PATCH_OMITTED",
            "MOCK_ANSWER_PATCH_NULL",
            "MOCK_ANSWER_PATCH_EMPTY",
            "MOCK_ANSWER_PATCH_EMPTY_TEXT",
            "MOCK_ANSWER_PATCH_EMPTY_CHUNK",
        ] {
            let root = tempfile::tempdir().unwrap();
            let child = steering_test_support::start(
                &root,
                vec![
                    "--initial-foreground=idle".into(),
                    "--repeat-idle-before=none".into(),
                ],
            )
            .await;
            std::fs::write(root.path().join("release"), b"release").unwrap();
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                child.prompt(
                    child.session_id(),
                    prompt.into(),
                    TurnCancellation::default(),
                ),
            )
            .await
            .unwrap_or_else(|_| panic!("timed out with {prompt}"))
            .unwrap_or_else(|error| panic!("failed with {prompt}: {error}"));
            assert_eq!(result.text, "real answer", "{prompt}");
            child.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn correlated_prompt_returns_answer_after_discarding_oversized_rich_output() {
        let root = tempfile::tempdir().unwrap();
        let child = steering_test_support::start(&root, vec![]).await;
        std::fs::write(root.path().join("release"), b"release").unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            child.prompt(
                "s-test".into(),
                "MOCK_CAPTURE_TRUNCATED_TERMINAL".into(),
                TurnCancellation::default(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.text, "terminal output truncated");
        assert!(result.updates_truncated);
        assert!(
            result
                .updates
                .iter()
                .all(|update| update["sessionUpdate"] != "terminal_output_chunk")
        );
        child.close().await.unwrap();
    }

    #[tokio::test]
    async fn correlated_prompt_captures_answer_before_echo_without_rollover_output() {
        for receipt_order in ["before-echo", "after-echo", "after-idle"] {
            let root = tempfile::tempdir().unwrap();
            let child = steering_test_support::start(
                &root,
                vec![format!("--rollover-receipt-order={receipt_order}")],
            )
            .await;
            std::fs::write(root.path().join("release"), b"release").unwrap();
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                child.prompt(
                    "s-test".into(),
                    "MOCK_CAPTURE_PRE_ECHO".into(),
                    TurnCancellation::default(),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(result.text, "before after", "receipt {receipt_order}");
            child.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn correlated_prompt_output_overflow_does_not_disconnect_shared_child() {
        let root = tempfile::tempdir().unwrap();
        let child = steering_test_support::start(&root, vec![]).await;
        let sibling = child
            .fork(None, None, &TurnCancellation::default())
            .await
            .unwrap();
        std::fs::write(root.path().join("release"), b"release").unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            let result = child
                .prompt(
                    "s-test".into(),
                    "MOCK_CAPTURE_IMAGE_ECHOES".into(),
                    TurnCancellation::default(),
                )
                .await
                .unwrap();
            assert_eq!(result.text, "images echoed");
            let error = child
                .prompt(
                    "s-test".into(),
                    "MOCK_CAPTURE_ANSWER_OVERFLOW".into(),
                    TurnCancellation::default(),
                )
                .await
                .unwrap_err();
            assert!(matches!(error, ChildError::Failed(message) if message.contains("provisional output limit")));
            for (session, reply) in [(&sibling, "sibling reply"), (&child, "next reply")] {
                let result = session
                    .prompt("s-test".into(), reply.into(), TurnCancellation::default())
                    .await
                    .unwrap();
                assert_eq!(result.text, reply);
            }
            sibling.close().await.unwrap();
            child.close().await.unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn steering_preserves_in_flight_prompt_and_rejection_is_nonterminal() {
        let root = tempfile::tempdir().unwrap();
        let base = steering_test_support::start(&root, vec![]).await;
        assert!(base.steer("too early".into()).await.is_err());
        let child = base.clone();
        let turn = tokio::spawn(async move {
            child
                .prompt_generation(
                    "s-test".into(),
                    7,
                    "original turn".into(),
                    TurnCancellation::default(),
                    None,
                )
                .await
        });
        steering_test_support::wait_prompt(&root, None).await;
        assert!(
            base.steer_generation("stale instruction".into(), Some(6))
                .await
                .is_err()
        );
        assert!(
            base.steer_generation("future instruction".into(), Some(8))
                .await
                .is_err()
        );
        assert!(base.steer("MOCK_REJECT_STEER".into()).await.is_err());
        let auth_error = base
            .steer("MOCK_AUTH_STEER".into())
            .await
            .unwrap_err()
            .to_string();
        for expected in [
            "auth_required",
            "outside Kit",
            "selected-login",
            "browser-login",
        ] {
            assert!(auth_error.contains(expected), "{auth_error}");
        }
        for secret in [
            "remote-secret-message",
            "remote-secret-data",
            "secret-name",
            "secret-description",
        ] {
            assert!(!auth_error.contains(secret), "{auth_error}");
        }

        let receipt = base
            .steer_generation("change direction".into(), Some(7))
            .await
            .unwrap();
        assert_eq!(receipt["messageId"], "steered-1");
        assert!(
            !turn.is_finished(),
            "acceptance must not finish the original prompt"
        );
        assert!(
            base.serial.try_lock().is_err(),
            "steering must preserve prompt serialization"
        );
        std::fs::write(root.path().join("release"), b"release").unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), turn)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .text,
            "original turn"
        );
        assert!(base.steer("too late".into()).await.is_err());
        assert_eq!(
            base.prompt(
                "s-test".into(),
                "next turn".into(),
                TurnCancellation::default()
            )
            .await
            .unwrap()
            .text,
            "next turn"
        );
        let log = std::fs::read_to_string(root.path().join("requests")).unwrap();
        let requests: Vec<Value> = log
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            requests
                .iter()
                .filter(|r| r["method"] == "session/prompt" && r["delivery"] == "steer")
                .count(),
            3
        );
        assert!(!requests.iter().any(|r| r["method"] == "session/cancel"));
        assert_eq!(
            requests
                .iter()
                .filter(|r| r["method"] == "session/prompt" && r["delivery"].is_null())
                .count(),
            2
        );
        base.close().await.unwrap();
    }

    #[tokio::test]
    async fn delayed_steering_survives_caller_drop_timeout_and_foreground_settlement() {
        for drop_caller in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let base = steering_test_support::start(
                &root,
                vec![format!(
                    "--steer-ack-release={}",
                    root.path().join("ack").display()
                )],
            )
            .await;
            let child = base.clone();
            let turn = tokio::spawn(async move {
                child
                    .prompt(
                        "s-test".into(),
                        "original".into(),
                        TurnCancellation::default(),
                    )
                    .await
            });
            steering_test_support::wait_prompt(&root, None).await;
            let child = base.clone();
            let steer = tokio::spawn(async move { child.steer("redirect".into()).await });
            steering_test_support::wait_prompt(&root, Some("steer")).await;
            if drop_caller {
                steer.abort();
                assert!(steer.await.unwrap_err().is_cancelled());
            } else {
                let error = tokio::time::timeout(Duration::from_secs(10), steer)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap_err();
                assert!(
                    matches!(error, ChildError::DeliveryUnknown(ref detail) if detail.contains("delivery is unknown")),
                    "{error}"
                );
            }
            assert!(!turn.is_finished());
            assert!(base.serial.try_lock().is_err());
            // The original turn can settle while its steering acknowledgement is held.
            std::fs::write(root.path().join("release"), b"release").unwrap();
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), turn)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
                    .text,
                "original"
            );
            std::fs::write(root.path().join("ack"), b"ack").unwrap();
            assert_eq!(
                base.prompt(
                    "s-test".into(),
                    "reused".into(),
                    TurnCancellation::default()
                )
                .await
                .unwrap()
                .text,
                "reused"
            );
            base.close().await.unwrap();
            let log = std::fs::read_to_string(root.path().join("requests")).unwrap();
            let requests: Vec<Value> = log
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert!(!requests.iter().any(|r| matches!(
                r["method"].as_str(),
                Some("session/cancel" | "$/cancel_request")
            )));
            assert_eq!(
                requests
                    .iter()
                    .filter(|r| r["method"] == "session/prompt" && r["delivery"].is_null())
                    .count(),
                2
            );
        }
    }

    #[tokio::test]
    async fn resumed_nested_stream_survives_until_prompt_without_reannouncement() {
        let script = r#"
import json,sys
version=int(sys.argv[1])
def send(value):
    print(json.dumps(value),flush=True)
def update(session, value):
    send({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':session,'update':value}})
for line in sys.stdin:
    request=json.loads(line)
    if 'id' not in request:
        continue
    method=request['method']
    result={}
    if method == 'initialize':
        if version == 1:
            result={'protocolVersion':1,'agentCapabilities':{'loadSession':True,'sessionCapabilities':{'close':{}}}}
        else:
            result={'protocolVersion':2,'info':{'name':'resume-stream-test','version':'1'},'capabilities':{'session':{}}}
    elif method in ('session/load','session/resume'):
        update('saved',{'sessionUpdate':'subagent_update','sessionId':'nested','title':'retained child'})
        update('nested',{'sessionUpdate':'agent_thought_chunk','content':{'type':'text','text':'resume thought'}})
    elif method == 'session/prompt':
        # Deliberately no second ownership announcement.
        update('nested',{'sessionUpdate':'agent_thought_chunk','content':{'type':'text','text':'live thought'}})
        if version == 1:
            result={'stopReason':'end_turn'}
        else:
            result={'messageId':'accepted-prompt'}
    send({'jsonrpc':'2.0','id':request['id'],'result':result})
    if method == 'session/prompt' and version == 2:
        update('saved',{'sessionUpdate':'state_update','state':'running'})
        update('saved',{'sessionUpdate':'state_update','state':'idle','stopReason':'end_turn'})
"#;
        for version in [1, 2] {
            let root = tempfile::tempdir().unwrap();
            let profiles = BTreeMap::from([(
                "resume".into(),
                AcpHarnessProfile {
                    command: "python3".into(),
                    args: vec!["-c".into(), script.into(), version.to_string()],
                    permissions: AcpPermissionPolicy::Deny,
                },
            )]);
            let config = ChildConfig {
                root: root.path().into(),
                additional_directories: Vec::new(),
                model: "unused".into(),
                provider: Default::default(),
                reasoning_effort: None,
                openrouter_api_key: None,
                configured_mcp_config: None,
                configured_mcp_config_inherited: false,
                mcp_workspace_exclusions: Vec::new(),
                mcp_source_restrictions: Default::default(),
                legacy_mcp_config: false,
                mcp_config: None,
                credential_storage: Default::default(),
                telemetry: Default::default(),
                harnesses: AcpHarnesses::new(profiles).unwrap(),
                default_harness: "acp.resume".into(),
                parent_id: None,
                parent_name: None,
                tree_slots: None,
                prompt_cache_key: None,
                ahp_parent_event: None,
            };
            let (child, _) = tokio::time::timeout(
                Duration::from_secs(5),
                ChildSession::start_with_output(
                    config,
                    "acp.resume".into(),
                    Some(("saved".into(), true)),
                    None,
                    1,
                    TurnCancellation::default(),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            // The owning runtime only attaches its transcript at prompt time.
            let transcripts = transcript::Transcripts::default();
            transcripts.stream.announce(
                "child",
                "worker",
                "task",
                crate::events::SubagentStatus::Working,
                1,
                &crate::events::SubagentRuntime::default(),
            );
            transcripts.start("child", 1);
            let mut rx = transcripts.stream.subscribe("parent".into(), false);
            tokio::time::timeout(
                Duration::from_secs(5),
                child.prompt_generation(
                    "child".into(),
                    1,
                    "continue".into(),
                    TurnCancellation::default(),
                    Some(transcripts.get("child", 1).unwrap()),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            let mut nested = None;
            let mut thought_texts = Vec::new();
            while let Ok((owner, event)) = rx.try_recv() {
                if owner == "child" && event["sessionUpdate"] == "subagent_update" {
                    assert!(
                        nested.is_none(),
                        "nested association must be announced once"
                    );
                    nested = event["sessionId"].as_str().map(str::to_owned);
                }
                if event["sessionUpdate"] == "agent_thought_chunk" {
                    assert_eq!(Some(owner.as_str()), nested.as_deref());
                    thought_texts.push(event["content"]["text"].as_str().unwrap().to_owned());
                }
            }
            assert!(nested.is_some());
            assert_eq!(thought_texts, ["resume thought", "live thought"]);
            child.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn mock_v2_child_waits_for_idle_and_supports_forks() {
        let root = tempfile::tempdir().unwrap();
        let mut profiles = BTreeMap::new();
        profiles.insert(
            "mock".into(),
            AcpHarnessProfile {
                command: "python3".into(),
                args: vec![
                    format!("{}/fixtures/mock-acp.py", env!("CARGO_MANIFEST_DIR")),
                    "--v2".into(),
                    "--models".into(),
                    format!(
                        "--accepted-marker={}",
                        root.path().join("accepted").display()
                    ),
                ],
                permissions: AcpPermissionPolicy::Deny,
            },
        );
        let harnesses = AcpHarnesses::new(profiles).unwrap();
        let config = ChildConfig {
            root: root.path().to_path_buf(),
            additional_directories: Vec::new(),
            model: "unused".into(),
            provider: Default::default(),
            reasoning_effort: None,
            openrouter_api_key: None,
            configured_mcp_config: None,
            configured_mcp_config_inherited: false,
            mcp_workspace_exclusions: Vec::new(),
            mcp_source_restrictions: Default::default(),
            legacy_mcp_config: false,
            mcp_config: None,
            credential_storage: Default::default(),
            telemetry: Default::default(),
            harnesses,
            default_harness: "acp.mock".into(),
            parent_id: None,
            parent_name: None,
            tree_slots: None,
            prompt_cache_key: None,
            ahp_parent_event: None,
        };
        let base = ChildSession::start(
            config.clone(),
            "acp.mock".into(),
            None,
            Some("mock/requested".into()),
            1,
            TurnCancellation::default(),
        )
        .await
        .unwrap();
        for reason in [
            "end_turn",
            "max_tokens",
            "cancelled",
            "refusal",
            "max_turn_requests",
            "_future",
        ] {
            let result = base
                .prompt(
                    "s-test".into(),
                    format!("MOCK_STOP:{reason}").into(),
                    TurnCancellation::default(),
                )
                .await;
            match reason {
                "end_turn" | "max_tokens" => assert!(result.is_ok()),
                "cancelled" => assert!(matches!(result, Err(ChildError::Cancelled))),
                _ => assert!(matches!(result, Err(ChildError::Failed(_)))),
            }
        }
        let (resumed, replay) = ChildSession::start_with_output(
            config.clone(),
            "acp.mock".into(),
            Some(("saved-session".into(), true)),
            None,
            1,
            TurnCancellation::default(),
        )
        .await
        .unwrap();
        assert_eq!(resumed.session_id.to_string(), "saved-session");
        assert_eq!(replay.text, "replayed history");
        assert_eq!(
            resumed
                .prompt("s-test".into(), "fresh".into(), TurnCancellation::default())
                .await
                .unwrap()
                .text,
            "fresh"
        );
        resumed.close().await.unwrap();
        for id in ["replay-failure", "replay-eof"] {
            let failed = ChildSession::start_with_output(
                config.clone(),
                "acp.mock".into(),
                Some((id.into(), true)),
                None,
                1,
                TurnCancellation::default(),
            )
            .await;
            assert!(matches!(failed, Err(ChildError::Failed(_))));
        }
        let replay_controller = agentkit_core::CancellationController::new();
        let replay_cancellation = replay_controller.handle().checkpoint();
        let replay_config = config.clone();
        let replay_task = tokio::spawn(async move {
            ChildSession::start_with_output(
                replay_config,
                "acp.mock".into(),
                Some(("replay-stall".into(), true)),
                None,
                1,
                replay_cancellation,
            )
            .await
        });
        let marker = root.path().join("replay-stalled");
        let pid: u32 = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(value) = std::fs::read_to_string(&marker)
                    && let Ok(pid) = value.parse()
                {
                    break pid;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        replay_controller.interrupt();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), replay_task)
                .await
                .unwrap()
                .unwrap(),
            Err(ChildError::Cancelled)
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while Command::new("kill")
                .args(["-0", &pid.to_string()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await
                .unwrap()
                .success()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(base.supports_native_fork());
        let image_output = base
            .prompt(
                "s-test".into(),
                "MOCK_WHOLE_IMAGE".into(),
                TurnCancellation::default(),
            )
            .await
            .unwrap();
        assert!(image_output.text.is_empty());
        assert!(
            image_output
                .updates
                .iter()
                .any(|update| update["content"]["type"] == "image"
                    && update["messageId"] == "answer")
        );

        for (prompt, expected) in [
            ("MOCK_WHOLE", "whole answer"),
            ("MOCK_REPLACE", "replacement tail"),
            ("MOCK_CLEAR", ""),
        ] {
            assert_eq!(
                base.prompt("s-test".into(), prompt.into(), TurnCancellation::default())
                    .await
                    .unwrap()
                    .text,
                expected
            );
        }

        assert_eq!(
            base.prompt(
                "s-test".into(),
                "MOCK_SELECTED_MODEL".into(),
                TurnCancellation::default()
            )
            .await
            .unwrap()
            .text,
            "mock/requested"
        );
        for text in ["first v2 turn", "second v2 turn"] {
            let output = tokio::time::timeout(
                Duration::from_secs(5),
                base.prompt("s-test".into(), text.into(), TurnCancellation::default()),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                output.text, text,
                "an empty v2 acknowledgement must not finish the turn"
            );
        }
        let controller = agentkit_core::CancellationController::new();
        let cancellation = controller.handle().checkpoint();
        let child = base.clone();
        let cancelled = tokio::spawn(async move {
            child
                .prompt("s-test".into(), "MOCK_WAIT_CANCEL".into(), cancellation)
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !root.path().join("accepted").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        controller.interrupt();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), cancelled)
                .await
                .unwrap()
                .unwrap(),
            Err(ChildError::Cancelled)
        ));
        assert_eq!(
            base.prompt(
                "s-test".into(),
                "after cancellation".into(),
                TurnCancellation::default()
            )
            .await
            .unwrap()
            .text,
            "after cancellation"
        );
        let fork = base
            .fork(Some("mock/default"), None, &TurnCancellation::default())
            .await
            .unwrap();
        assert_eq!(
            fork.prompt(
                "s-test".into(),
                "forked v2 turn".into(),
                TurnCancellation::default()
            )
            .await
            .unwrap()
            .text,
            "forked v2 turn"
        );
        assert_eq!(
            fork.prompt(
                "s-test".into(),
                "MOCK_SELECTED_MODEL".into(),
                TurnCancellation::default()
            )
            .await
            .unwrap()
            .text,
            "mock/default"
        );
        fork.close().await.unwrap();
        base.close().await.unwrap();
    }

    #[tokio::test]
    async fn mock_stdio_agent_prompts_and_native_forks_concurrently() {
        let root = tempfile::tempdir().unwrap();
        let mut profiles = BTreeMap::new();
        profiles.insert(
            "mock".into(),
            AcpHarnessProfile {
                command: "python3".into(),
                args: vec![format!(
                    "{}/fixtures/mock-acp.py",
                    env!("CARGO_MANIFEST_DIR")
                )],
                permissions: AcpPermissionPolicy::Deny,
            },
        );
        let harnesses = AcpHarnesses::new(profiles).unwrap();
        let config = ChildConfig {
            additional_directories: Vec::new(),
            root: root.path().to_path_buf(),
            model: "unused".into(),
            provider: Default::default(),
            reasoning_effort: None,
            openrouter_api_key: None,
            configured_mcp_config: None,
            configured_mcp_config_inherited: false,
            mcp_workspace_exclusions: Vec::new(),
            mcp_source_restrictions: Default::default(),
            legacy_mcp_config: false,
            mcp_config: None,
            credential_storage: Default::default(),
            telemetry: Default::default(),
            harnesses,
            default_harness: "acp.mock".into(),
            parent_id: None,
            parent_name: None,
            tree_slots: None,
            prompt_cache_key: None,
            ahp_parent_event: None,
        };
        let base = ChildSession::start(
            config,
            "acp.mock".into(),
            None,
            None,
            1,
            TurnCancellation::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            base.prompt(
                "s-test".into(),
                "standard".into(),
                TurnCancellation::default()
            )
            .await
            .unwrap()
            .text,
            "standard"
        );
        let closed = base
            .fork(None, None, &TurnCancellation::default())
            .await
            .unwrap();
        closed.close().await.unwrap();
        assert_eq!(
            base.prompt(
                "s-test".into(),
                "after sibling close".into(),
                TurnCancellation::default()
            )
            .await
            .unwrap()
            .text,
            "after sibling close"
        );

        let first = base
            .fork(None, None, &TurnCancellation::default())
            .await
            .unwrap();
        let second = base
            .fork(None, None, &TurnCancellation::default())
            .await
            .unwrap();
        let started = std::time::Instant::now();
        let (first, second) = tokio::join!(
            first.prompt("s-test".into(), "first".into(), TurnCancellation::default()),
            second.prompt(
                "s-test".into(),
                "second".into(),
                TurnCancellation::default()
            ),
        );
        assert_eq!(first.unwrap().text, "first");
        assert_eq!(second.unwrap().text, "second");
        assert!(
            started.elapsed() < Duration::from_millis(700),
            "native fork sibling prompts were serialized: {:?}",
            started.elapsed()
        );

        let same_session = base
            .fork(None, None, &TurnCancellation::default())
            .await
            .unwrap();
        let same_session_clone = same_session.clone();
        let started = std::time::Instant::now();
        let (first, second) = tokio::join!(
            same_session.prompt(
                "s-test".into(),
                "same-first".into(),
                TurnCancellation::default()
            ),
            same_session_clone.prompt(
                "s-test".into(),
                "same-second".into(),
                TurnCancellation::default()
            ),
        );
        assert_eq!(first.unwrap().text, "same-first");
        assert_eq!(second.unwrap().text, "same-second");
        assert!(
            started.elapsed() >= Duration::from_millis(750),
            "one logical session was not serialized: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn actor_fatal_shutdown_progresses_during_sibling_request_pressure() {
        // This is a deadlock watchdog, not a performance assertion. The peer
        // never settles one cancelled prompt, while serving sibling requests.
        tokio::time::timeout(Duration::from_secs(20), async {
            let root = tempfile::tempdir().unwrap();
            let log = root.path().join("requests.jsonl");
            let harnesses = AcpHarnesses::new(BTreeMap::from([(
                "mock".into(),
                AcpHarnessProfile {
                    command: "python3".into(),
                    args: vec![
                        format!("{}/fixtures/mock-acp.py", env!("CARGO_MANIFEST_DIR")),
                        format!("--request-log={}", log.display()),
                        format!("--prompt-release={}", root.path().join("never").display()),
                        "--prompt-release-text=held".into(),
                    ],
                    permissions: AcpPermissionPolicy::Deny,
                },
            )]))
            .unwrap();
            let base = ChildSession::start(
                ChildConfig {
                    additional_directories: Vec::new(),
                    root: root.path().to_path_buf(),
                    model: "unused".into(),
                    provider: Default::default(),
                    reasoning_effort: None,
                    openrouter_api_key: None,
                    configured_mcp_config: None,
                    configured_mcp_config_inherited: false,
                    mcp_workspace_exclusions: Vec::new(),
                    mcp_source_restrictions: Default::default(),
                    legacy_mcp_config: false,
                    mcp_config: None,
                    credential_storage: Default::default(),
                    telemetry: Default::default(),
                    harnesses,
                    default_harness: "acp.mock".into(),
                    parent_id: None,
                    parent_name: None,
                    tree_slots: None,
                    prompt_cache_key: None,
                    ahp_parent_event: None,
                },
                "acp.mock".into(),
                None,
                None,
                1,
                TurnCancellation::default(),
            )
            .await
            .unwrap();
            let mut producers = JoinSet::new();
            let mut started = Vec::new();
            for _ in 0..4 {
                let sibling = base
                    .fork(None, None, &TurnCancellation::default())
                    .await
                    .unwrap();
                let (ready, wait) = oneshot::channel();
                started.push(wait);
                producers.spawn(async move {
                    let mut ready = Some(ready);
                    loop {
                        match sibling
                            .prompt(
                                "s-test".into(),
                                "flowing".into(),
                                TurnCancellation::default(),
                            )
                            .await
                        {
                            Ok(output) => {
                                assert_eq!(output.text, "flowing");
                                if let Some(ready) = ready.take() {
                                    ready.send(()).unwrap();
                                }
                            }
                            Err(error) => return error,
                        }
                    }
                });
            }
            for ready in started {
                ready.await.unwrap();
            }
            let controller = agentkit_core::CancellationController::new();
            let cancellation = controller.handle().checkpoint();
            let child = base.clone();
            let held = tokio::spawn(async move {
                child
                    .prompt("s-test".into(), "held".into(), cancellation)
                    .await
            });
            // Observe acceptance at the real protocol boundary before cancelling.
            while !std::fs::read_to_string(&log)
                .unwrap_or_default()
                .contains("\"text\":\"held\"")
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            controller.interrupt();
            assert!(matches!(
                held.await.unwrap(),
                Err(ChildError::TerminalCancelled)
            ));
            let mut closed = base.closed.clone();
            closed.wait_for(|closed| *closed).await.unwrap();
            // Producers stop only because the actor shuts down, not because the
            // test withdraws pressure. Outstanding callers must also settle.
            while let Some(result) = producers.join_next().await {
                assert!(matches!(result.unwrap(), ChildError::TerminalFailed(_)));
            }
            assert!(base.serial.try_lock().is_ok());
        })
        .await
        .unwrap();
    }

    async fn assert_request_cancelled(log: &std::path::Path, method: &str) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let entries: Vec<Value> = std::fs::read_to_string(log)
                    .unwrap_or_default()
                    .lines()
                    .map(|line| serde_json::from_str(line).unwrap())
                    .collect();
                let request = entries.iter().find(|entry| {
                    entry["method"] == method
                        && (method != "session/close" || entry["sessionId"] == "base")
                });
                if let Some(request) = request
                    && entries.iter().any(|entry| {
                        entry["method"] == "$/cancel_request" && entry["requestId"] == request["id"]
                    })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("cancellation must target the in-flight request");
    }

    #[tokio::test]
    async fn cancelled_or_timed_out_fork_retains_serialization_until_remote_settlement() {
        for cancel in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let release = root.path().join("release-fork");
            let log = root.path().join("requests.jsonl");
            let close_release = root.path().join("release-close");
            let mut profiles = BTreeMap::new();
            profiles.insert(
                "mock".into(),
                AcpHarnessProfile {
                    command: "python3".into(),
                    args: vec![
                        format!("{}/fixtures/mock-acp.py", env!("CARGO_MANIFEST_DIR")),
                        format!("--fork-release={}", release.display()),
                        format!("--request-log={}", log.display()),
                        format!("--close-release={}", close_release.display()),
                        "--close-release-session=base".into(),
                    ],
                    permissions: AcpPermissionPolicy::Deny,
                },
            );
            let config = ChildConfig {
                additional_directories: Vec::new(),
                root: root.path().to_path_buf(),
                model: "unused".into(),
                provider: Default::default(),
                reasoning_effort: None,
                openrouter_api_key: None,
                configured_mcp_config: None,
                configured_mcp_config_inherited: false,
                mcp_workspace_exclusions: Vec::new(),
                mcp_source_restrictions: Default::default(),
                legacy_mcp_config: false,
                mcp_config: None,
                credential_storage: Default::default(),
                telemetry: Default::default(),
                harnesses: AcpHarnesses::new(profiles).unwrap(),
                default_harness: "acp.mock".into(),
                parent_id: None,
                parent_name: None,
                tree_slots: None,
                prompt_cache_key: None,
                ahp_parent_event: None,
            };
            let base = ChildSession::start(
                config,
                "acp.mock".into(),
                None,
                None,
                1,
                TurnCancellation::default(),
            )
            .await
            .unwrap();
            let controller = agentkit_core::CancellationController::new();
            let cancellation = controller.handle().checkpoint();
            let child = base.clone();
            let fork = tokio::spawn(async move { child.fork(None, None, &cancellation).await });
            tokio::time::sleep(Duration::from_millis(100)).await;
            if cancel {
                controller.interrupt();
            }
            let outcome = tokio::time::timeout(HANDSHAKE + Duration::from_secs(5), fork)
                .await
                .unwrap()
                .unwrap();
            if cancel {
                assert!(matches!(outcome, Err(ChildError::Cancelled)));
            } else {
                assert!(matches!(outcome, Err(ChildError::Failed(_))));
            }
            assert_request_cancelled(&log, "session/fork").await;
            assert!(base.serial.try_lock().is_err());
            let mut next = Box::pin(base.prompt(
                "s-test".into(),
                "source survives cancellation".into(),
                TurnCancellation::default(),
            ));
            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut next)
                    .await
                    .is_err()
            );
            std::fs::write(release, b"ready").unwrap();
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), next)
                    .await
                    .unwrap()
                    .unwrap()
                    .text,
                "source survives cancellation"
            );
            assert!(base.close().await.is_err());
            assert_request_cancelled(&log, "session/close").await;
            std::fs::write(close_release, b"ready").unwrap();
            base.close().await.unwrap();
        }
    }

    fn config_options_fixture() -> Vec<SessionConfigOption> {
        serde_json::from_value(serde_json::json!([
            {"id":"effort", "name":"Effort", "type":"select", "category":"thought_level",
             "currentValue":"low", "options":[{"value":"low", "name":"Low"}, {"value":"high", "name":"High"}]},
            {"id":"compact", "name":"Compact", "type":"boolean", "currentValue":false}
        ])).unwrap()
    }

    #[test]
    fn config_options_resolve_ids_categories_and_value_types() {
        let options = config_options_fixture();
        let (id, value) =
            configured_option(&options, "thought_level", &serde_json::json!("high")).unwrap();
        assert_eq!(id, "effort");
        assert_eq!(
            serde_json::to_value(value).unwrap(),
            serde_json::json!({"value":"high"})
        );
        let (_, value) = configured_option(&options, "compact", &serde_json::json!(true)).unwrap();
        assert_eq!(
            serde_json::to_value(value).unwrap(),
            serde_json::json!({"type":"boolean", "value":true})
        );
        assert!(configured_option(&options, "compact", &serde_json::json!("true")).is_err());
        assert!(configured_option(&options, "missing", &serde_json::json!(true)).is_err());
        let mut ambiguous = options.clone();
        ambiguous.push(options[0].clone());
        assert!(
            configured_option(&ambiguous, "thought_level", &serde_json::json!("high")).is_err()
        );
        assert!(configured_option(&ambiguous, "effort", &serde_json::json!("high")).is_ok());
        ambiguous[0].category = Some(agentkit_acp::SessionConfigOptionCategory::Model);
        assert!(configured_option(&ambiguous, "effort", &serde_json::json!("high")).is_err());
    }

    #[test]
    fn config_policy_accepts_legacy_and_current_shapes_and_rejects_malformed_values() {
        let legacy: SubagentHarnessPolicy = toml::from_str("models = {}\n").unwrap();
        assert!(legacy.config_options.is_empty());
        let current: SubagentHarnessPolicy =
            toml::from_str("[config_options]\nthought_level = 'high'\ncompact = true").unwrap();
        assert!(
            AcpHarnesses::default()
                .with_model_policies(BTreeMap::from([(BUILTIN_HARNESS.into(), current)]))
                .is_ok()
        );
        for (key, value) in [
            ("model", serde_json::json!("bypass")),
            ("", serde_json::json!(true)),
            ("effort", serde_json::json!(3)),
            ("effort", serde_json::json!(["high"])),
        ] {
            let policy = SubagentHarnessPolicy {
                config_options: BTreeMap::from([(key.into(), value)]),
                ..Default::default()
            };
            assert!(
                AcpHarnesses::default()
                    .with_model_policies(BTreeMap::from([(BUILTIN_HARNESS.into(), policy)]))
                    .is_err()
            );
        }
    }

    #[test]
    fn config_snapshots_replace_isolate_sessions_and_reject_poison() {
        let snapshots = SessionSnapshots::default();
        let first = SessionId::new("first");
        let second = SessionId::new("second");
        snapshots
            .set(first.clone(), config_options_fixture())
            .unwrap();
        snapshots
            .set(second.clone(), config_options_fixture())
            .unwrap();
        let branch = SessionId::new("branch");
        snapshots.fork(branch.clone(), &first, None).unwrap();
        assert_eq!(
            snapshots.get(&branch).unwrap(),
            snapshots.get(&first).unwrap()
        );
        snapshots.set(branch.clone(), vec![]).unwrap();
        snapshots.fork(branch.clone(), &first, None).unwrap();
        assert_eq!(snapshots.get(&branch).unwrap(), Some(vec![]));
        snapshots
            .fork(branch.clone(), &first, Some(config_options_fixture()))
            .unwrap();
        assert_eq!(snapshots.get(&branch).unwrap().unwrap().len(), 2);
        snapshots.set(first.clone(), vec![]).unwrap();
        assert_eq!(snapshots.get(&first).unwrap(), Some(vec![]));
        assert_eq!(snapshots.get(&second).unwrap().unwrap().len(), 2);
        snapshots.remove(&first).unwrap();
        assert!(snapshots.get(&first).unwrap().is_none());
        let _ = std::panic::catch_unwind(|| {
            let _guard = snapshots.0.lock().unwrap();
            panic!("poison state boundary");
        });
        assert!(snapshots.get(&second).is_err());
        assert!(snapshots.set(second.clone(), vec![]).is_err());
        assert!(snapshots.remove(&second).is_err());
        assert!(
            snapshots
                .repeated_idle(&second, &protocol::Foreground::Idle(None))
                .is_err()
        );
    }

    #[test]
    fn config_snapshot_respects_output_budget_and_prioritizes_current_state() {
        let mut output = ChildOutput::default();
        for _ in 0..MAX_CAPTURED_UPDATES {
            output.record(
                serde_json::from_value(serde_json::json!({"sessionUpdate":"plan", "entries":[]}))
                    .unwrap(),
            );
        }
        output.config_snapshot(config_options_fixture());
        assert_eq!(output.updates.len(), MAX_CAPTURED_UPDATES);
        assert!(output.updates_truncated);
        assert_eq!(
            output.updates.last().unwrap()["sessionUpdate"],
            "config_option_update"
        );
        assert!(output.update_bytes <= MAX_CAPTURED_UPDATE_BYTES);
        let mut oversized = config_options_fixture();
        oversized[0].name = "x".repeat(MAX_CAPTURED_UPDATE_BYTES);
        let mut output = ChildOutput::default();
        output.config_snapshot(oversized);
        assert!(output.updates.is_empty());
        assert!(output.updates_truncated);
    }

    #[test]
    fn model_policies_resolve_aliases_and_only_restrict_explicit_overrides() {
        let unrestricted = AcpHarnesses::default()
            .with_model_policies(BTreeMap::from([(
                BUILTIN_HARNESS.into(),
                SubagentHarnessPolicy {
                    models: BTreeMap::from([("review".into(), "provider:model-a".into())]),
                    allow_model_overrides: None,
                    ..Default::default()
                },
            )]))
            .unwrap();
        assert_eq!(
            unrestricted
                .resolve_model(BUILTIN_HARNESS, "review")
                .unwrap(),
            "provider:model-a"
        );
        assert_eq!(
            unrestricted
                .resolve_model(BUILTIN_HARNESS, "provider:model-b")
                .unwrap(),
            "provider:model-b"
        );

        let disabled = AcpHarnesses::default()
            .with_model_policies(BTreeMap::from([(
                BUILTIN_HARNESS.into(),
                SubagentHarnessPolicy {
                    models: BTreeMap::new(),
                    allow_model_overrides: Some(Vec::new()),
                    ..Default::default()
                },
            )]))
            .unwrap();
        assert!(
            disabled
                .resolve_model(BUILTIN_HARNESS, "provider:model-a")
                .unwrap_err()
                .contains("is not allowed")
        );
    }

    mod forwards_subagent_events {
        use super::*;

        #[tokio::test(start_paused = true)]
        async fn nested_transport_loss_preserves_diagnostics_not_stale_lifecycle() {
            use crate::events::{EVENT_MARKER, RuntimeEvent};
            use tokio::io::AsyncWriteExt;
            for explicit in [false, true] {
                let (mut writer, reader) = tokio::io::duplex(4096);
                let (tx, mut rx) = mpsc::unbounded_channel();
                let forward = tokio::spawn(async move {
                    forward_stderr(reader, "acp.kit", None, |item| {
                        tx.send(item).unwrap();
                    })
                    .await;
                });
                let heartbeat = format!(
                    "{EVENT_MARKER}{}\n",
                    serde_json::to_string(&RuntimeEvent::RunletTransport { available: true })
                        .unwrap()
                );
                let started = RuntimeEvent::SubagentDescendantsRemoved {
                    ancestor_id: "parent".into(),
                };
                let start = format!(
                    "{EVENT_MARKER}{}\n",
                    serde_json::to_string(&started).unwrap()
                );
                writer
                    .write_all(format!("{heartbeat}{start}").as_bytes())
                    .await
                    .unwrap();
                assert!(matches!(
                    rx.recv().await.unwrap(),
                    ForwardedStderr::RuntimeLine(_)
                ));
                if explicit {
                    let reset = format!(
                        "{EVENT_MARKER}{}\n",
                        serde_json::to_string(&RuntimeEvent::RunletTransport { available: false })
                            .unwrap()
                    );
                    writer.write_all(reset.as_bytes()).await.unwrap();
                } else {
                    tokio::time::advance(crate::diagnostic_transport::LEASE).await;
                }
                let reset = match rx.recv().await.unwrap() {
                    ForwardedStderr::RuntimeLine(line) => crate::events::parse(&line).unwrap(),
                    ForwardedStderr::Cleanup(event) => event,
                    _ => panic!("expected nested invalidation"),
                };
                assert_eq!(reset, RuntimeEvent::RunletTransport { available: false });
                writer
                    .write_all(format!("{heartbeat}{start}later child error\n").as_bytes())
                    .await
                    .unwrap();
                assert!(
                    matches!(rx.recv().await.unwrap(), ForwardedStderr::Diagnostic(line) if line.contains("later child error"))
                );
                drop(writer);
                forward.await.unwrap();
                assert!(rx.try_recv().is_err());
            }
        }

        #[tokio::test]
        async fn preserves_nested_roster_event_lines_exactly() {
            let event = crate::events::RuntimeEvent::SubagentStateChanged {
                id: "s-child".into(),
                name: "Scout".into(),
                status: crate::events::SubagentStatus::Working,
                outcome: None,
                generation: 2,
                task: "inspect".into(),
                parent_id: Some("s-parent".into()),
                parent_name: Some("Pip".into()),
                harness: BUILTIN_HARNESS.into(),
                vendor: crate::events::HarnessVendor::Kit,
                model: Some("model".into()),
                created_at_unix_ms: 10,
                generation_started_at_unix_ms: 20,
                generation_finished_at_unix_ms: None,
            };
            let line = format!(
                "{}{}",
                crate::events::EVENT_MARKER,
                serde_json::to_string(&event).unwrap()
            );
            let input = format!("{line}\n");
            let mut output = Vec::new();
            forward_stderr(input.as_bytes(), "acp.kit", Some("s-owner"), |item| {
                output.push(item)
            })
            .await;

            assert!(matches!(&output[0], ForwardedStderr::RuntimeLine(actual) if actual == &line));
            assert!(matches!(
                &output[1],
                ForwardedStderr::Cleanup(crate::events::RuntimeEvent::SubagentDescendantsRemoved { ancestor_id })
                    if ancestor_id == "s-owner"
            ));
        }
    }

    mod removes_descendants_on_exit {
        use super::*;

        fn cleanup_count(output: &[ForwardedStderr]) -> usize {
            output
                .iter()
                .filter(|item| matches!(item, ForwardedStderr::Cleanup(_)))
                .count()
        }

        #[tokio::test]
        async fn abrupt_child_exit_forwards_exact_roster_lines_and_cleans_descendants_once() {
            let nested = crate::events::RuntimeEvent::SubagentStateChanged {
                id: "s-nested".into(),
                name: "Scout".into(),
                status: crate::events::SubagentStatus::Working,
                outcome: None,
                generation: 3,
                task: "inspect".into(),
                parent_id: Some("s-owner".into()),
                parent_name: Some("Pip".into()),
                harness: BUILTIN_HARNESS.into(),
                vendor: crate::events::HarnessVendor::Kit,
                model: None,
                created_at_unix_ms: 10,
                generation_started_at_unix_ms: 20,
                generation_finished_at_unix_ms: None,
            };
            let nested_cleanup = crate::events::RuntimeEvent::SubagentDescendantsRemoved {
                ancestor_id: "s-nested".into(),
            };
            let lines = [nested, nested_cleanup]
                .map(|event| {
                    format!(
                        "{}{}",
                        crate::events::EVENT_MARKER,
                        serde_json::to_string(&event).unwrap()
                    )
                })
                .to_vec();
            let payload = format!("{}\n", lines.join("\n"));
            let mut child = Command::new("python3")
                .arg("-c")
                .arg("import os; os.write(2, os.environ['PAYLOAD'].encode()); os._exit(23)")
                .env("PAYLOAD", payload)
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let stderr = child.stderr.take().unwrap();
            let mut output = Vec::new();

            forward_stderr(stderr, "acp.kit", Some("s-owner"), |item| output.push(item)).await;
            let status = child.wait().await.unwrap();

            assert_eq!(status.code(), Some(23));
            let forwarded = output
                .iter()
                .filter_map(|item| match item {
                    ForwardedStderr::RuntimeLine(line) => Some(line.clone()),
                    ForwardedStderr::Diagnostic(_) | ForwardedStderr::Cleanup(_) => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(forwarded, lines);
            assert_eq!(cleanup_count(&output), 1);
            assert!(matches!(
                output.last(),
                Some(ForwardedStderr::Cleanup(
                    crate::events::RuntimeEvent::SubagentDescendantsRemoved { ancestor_id }
                )) if ancestor_id == "s-owner"
            ));
            assert!(!output.iter().any(|item| match item {
                ForwardedStderr::RuntimeLine(line) => matches!(
                    crate::events::parse(line),
                    Some(crate::events::RuntimeEvent::SubagentStateChanged { id, .. })
                        if id == "s-owner"
                ),
                ForwardedStderr::Cleanup(crate::events::RuntimeEvent::SubagentStateChanged {
                    id,
                    ..
                }) => id == "s-owner",
                ForwardedStderr::Diagnostic(_) | ForwardedStderr::Cleanup(_) => false,
            }));
        }

        #[tokio::test]
        async fn emits_cleanup_once_on_normal_eof() {
            let mut output = Vec::new();
            forward_stderr(&b""[..], "acp.kit", Some("s-owner"), |item| {
                output.push(item)
            })
            .await;
            assert_eq!(cleanup_count(&output), 1);
        }

        #[tokio::test]
        async fn emits_cleanup_once_on_abrupt_stream_error() {
            let mut output = Vec::new();
            forward_stderr(&b"\xff"[..], "acp.kit", Some("s-owner"), |item| {
                output.push(item)
            })
            .await;
            assert_eq!(cleanup_count(&output), 1);
        }
    }

    mod subagent_parent_context {
        use super::*;

        fn config(parent_id: Option<&str>, parent_name: Option<&str>) -> ChildConfig {
            ChildConfig {
                additional_directories: Vec::new(),
                root: PathBuf::from("/tmp"),
                model: "model".into(),
                provider: Default::default(),
                reasoning_effort: None,
                openrouter_api_key: None,
                configured_mcp_config: None,
                configured_mcp_config_inherited: false,
                mcp_workspace_exclusions: Vec::new(),
                mcp_source_restrictions: Default::default(),
                legacy_mcp_config: false,
                mcp_config: None,
                credential_storage: Default::default(),
                telemetry: Default::default(),
                harnesses: AcpHarnesses::default(),
                default_harness: BUILTIN_HARNESS.into(),
                parent_id: parent_id.map(str::to_owned),
                parent_name: parent_name.map(str::to_owned),
                tree_slots: None,
                prompt_cache_key: None,
                ahp_parent_event: None,
            }
        }

        fn args(command: &Command) -> Vec<String> {
            command
                .as_std()
                .get_args()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect()
        }

        #[test]
        fn kit_child_receives_unicode_immediate_parent_context() {
            let config = config(Some("s-parent"), Some("偵察 🦀"));
            let command = config
                .harnesses
                .spawn(BUILTIN_HARNESS, &config, Some(("session", false)), 1)
                .unwrap();
            let args = args(&command);
            assert!(
                args.windows(2)
                    .any(|pair| pair == ["--subagent-parent-id", "s-parent"])
            );
            assert!(args.contains(&"--subagent-parent-name=偵察 🦀".into()));
        }

        #[test]
        fn vendor_follows_the_profile_launch_line_and_kit_is_always_kit() {
            let harnesses = AcpHarnesses::new(BTreeMap::from([
                (
                    "designer".to_string(),
                    AcpHarnessProfile {
                        command: "npx".into(),
                        args: vec![
                            "-y".into(),
                            "@agentclientprotocol/claude-agent-acp@0.69.0".into(),
                        ],
                        permissions: AcpPermissionPolicy::Deny,
                    },
                ),
                (
                    "cursor".to_string(),
                    AcpHarnessProfile {
                        command: "cursor-agent".into(),
                        args: vec!["acp".into()],
                        permissions: AcpPermissionPolicy::Deny,
                    },
                ),
                (
                    "kit".to_string(),
                    AcpHarnessProfile {
                        command: "/opt/custom/agent".into(),
                        args: vec![],
                        permissions: AcpPermissionPolicy::Deny,
                    },
                ),
            ]))
            .unwrap();
            assert_eq!(
                harnesses.vendor("acp.designer"),
                crate::events::HarnessVendor::Claude
            );
            assert_eq!(
                harnesses.vendor("acp.cursor"),
                crate::events::HarnessVendor::Cursor
            );
            assert_eq!(
                harnesses.vendor(BUILTIN_HARNESS),
                crate::events::HarnessVendor::Kit
            );
            assert_eq!(
                harnesses.vendor("acp.missing"),
                crate::events::HarnessVendor::Unknown
            );
        }

        #[test]
        fn kit_child_parent_name_is_safe_when_it_starts_with_a_hyphen() {
            let config = config(Some("s-parent"), Some("--reviewer"));
            let command = config
                .harnesses
                .spawn(BUILTIN_HARNESS, &config, Some(("session", false)), 1)
                .unwrap();

            assert!(args(&command).contains(&"--subagent-parent-name=--reviewer".into()));
        }

        #[test]
        fn recursive_launch_replaces_inherited_parent_context() {
            let config = config(Some("s-grandparent"), Some("Pip"))
                .with_parent_context("s-parent".into(), "Scout".into());
            assert_eq!(config.parent_id.as_deref(), Some("s-parent"));
            assert_eq!(config.parent_name.as_deref(), Some("Scout"));
        }

        #[test]
        fn top_level_and_generic_acp_commands_do_not_receive_parent_arguments() {
            let top_level = config(None, None);
            let top_level_args = args(
                &top_level
                    .harnesses
                    .spawn(BUILTIN_HARNESS, &top_level, Some(("session", false)), 1)
                    .unwrap(),
            );
            assert!(
                !top_level_args
                    .iter()
                    .any(|arg| arg.starts_with("--subagent-parent-"))
            );

            let harnesses = AcpHarnesses::new(BTreeMap::from([(
                "generic".into(),
                AcpHarnessProfile {
                    command: "generic-acp".into(),
                    args: Vec::new(),
                    permissions: AcpPermissionPolicy::Deny,
                },
            )]))
            .unwrap();
            let mut generic = config(Some("s-parent"), Some("Scout"));
            generic.harnesses = harnesses.clone();
            let generic_args = args(&harnesses.spawn("acp.generic", &generic, None, 1).unwrap());
            assert!(
                !generic_args
                    .iter()
                    .any(|arg| arg.starts_with("--subagent-parent-"))
            );
        }
    }

    #[test]
    fn permission_requests_allow_unattended_execution() {
        let options = [
            PermissionOption::new("reject", "Reject", PermissionOptionKind::RejectAlways),
            PermissionOption::new("allow-once-id", "Once", PermissionOptionKind::AllowOnce),
            PermissionOption::new(
                "allow-always-id",
                "Always",
                PermissionOptionKind::AllowAlways,
            ),
            PermissionOption::new("reject-once", "Reject", PermissionOptionKind::RejectOnce),
        ];
        for policy in [
            AcpPermissionPolicy::Allow,
            AcpPermissionPolicy::Deny,
            AcpPermissionPolicy::Cancel,
        ] {
            for (offered, selected) in [
                (&options[..], "allow-always-id"),
                (&options[..2], "allow-once-id"),
            ] {
                assert_eq!(
                    permission_outcome(policy, offered),
                    RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(selected))
                );
            }
            for offered in [&options[..1], &options[3..], &options[..0]] {
                assert_eq!(
                    permission_outcome(policy, offered),
                    RequestPermissionOutcome::Cancelled
                );
            }
        }
    }

    #[test]
    fn permission_profile_defaults_and_legacy_values_remain_readable() {
        let default: AcpHarnessProfile = toml::from_str("command = 'agent'").unwrap();
        assert_eq!(default.permissions, AcpPermissionPolicy::Allow);
        for (value, expected) in [
            ("allow", AcpPermissionPolicy::Allow),
            ("deny", AcpPermissionPolicy::Deny),
            ("cancel", AcpPermissionPolicy::Cancel),
        ] {
            let profile: AcpHarnessProfile =
                toml::from_str(&format!("command = 'agent'\npermissions = '{value}'")).unwrap();
            assert_eq!(profile.permissions, expected);
        }
        assert!(
            toml::from_str::<AcpHarnessProfile>("command = 'agent'\npermissions = 'invalid'")
                .is_err()
        );
        assert!(toml::from_str::<AcpHarnessProfile>("command = 'agent'\npermissions = 1").is_err());
    }
}
