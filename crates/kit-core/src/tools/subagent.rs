mod recovery;
use crate::acp_child::stream;

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
};

use agentkit_core::{ToolOutput, ToolResultPart, TurnCancellation};
use agentkit_tools_core::{
    Tool, ToolAnnotations, ToolContext, ToolError, ToolName, ToolRequest, ToolResult, ToolSpec,
};
use async_trait::async_trait;
use futures_util::future::{Either, select};
use serde::{Deserialize, Serialize};
#[cfg(test)]
use serde_json::json;
use serde_json::{Map, Value};
use tokio::sync::{
    Mutex as AsyncMutex, Notify, OwnedSemaphorePermit, Semaphore, TryAcquireError, oneshot,
};
use tracing::Instrument as _;

const MAX_LIVE_SUBAGENTS: usize = 120;
const MAX_TREE_SUBAGENTS: usize = MAX_LIVE_SUBAGENTS;
const DELEGATION_USAGE: &str = "Delegate work that can proceed in parallel with other work, or a self-contained piece of work whose intermediate reads, attempts and output your conversation does not need, when only its outcome matters for what comes next, such as one step of a longer sequence. A subagent parallelizes model work, not tool calls: one `compose` call already reads, edits and runs across many files at once, and each subagent adds its own sequence of requests, so delegation pays off when a piece needs substantial reasoning or writing of its own. Keep work yourself when later steps depend on its details rather than its outcome.\n\nIn the prompt, state which files or directories it owns, any interface it must honor or provide, the command that verifies its work, and what to return. Only its final message enters your conversation, so ask for the outcome you need.";
const FRESH_USAGE: &str = "A fresh subagent starts from your prompt alone: its requests carry only that prompt and what it reads itself, and it forms its own view without your conclusions. A fork carries your entire conversation in every request it makes. When what the work needs from your conversation fits in the prompt (paths, findings, constraints), or when its judgement should be independent of yours, a fresh subagent is cheaper and unbiased. The delegation criteria and brief contents are the same as for `fork`. A fresh subagent knows nothing you have learned, so also include the relevant paths, findings and constraints.";
const FRESH_ONLY_USAGE: &str = "A fresh subagent starts from your prompt alone and knows nothing you have learned, so include the relevant paths, findings and constraints.";
pub(crate) const TREE_SLOTS_ENV: &str = "KIT_SUBAGENT_TREE_SLOTS";
pub(crate) const PROMPT_CACHE_KEY_ENV: &str = "KIT_PROMPT_CACHE_KEY";

/// The delegation tree's shared prompt cache key: inherited, or this session's.
pub(crate) fn prompt_cache_key(session_id: &str) -> String {
    std::env::var(PROMPT_CACHE_KEY_ENV)
        .ok()
        .filter(|key| !key.is_empty())
        .unwrap_or_else(|| session_id.to_owned())
}

#[derive(Debug)]
pub(crate) struct Permit {
    reservation: Arc<Reservation>,
}

/// A snapshot may retain this owner to keep a matched capacity slot live.
#[derive(Debug)]
struct Reservation {
    _local: OwnedSemaphorePermit,
    _slot: std::fs::File,
    // Drop last: a discovery retry needs both the local permit and the tree
    // slot back, even when a failed close hands ownership to the exit watcher.
    _release: Option<oneshot::Sender<()>>,
}

#[derive(Debug, Default)]
struct TreeSlotDirectory {
    path: std::sync::OnceLock<PathBuf>,
    initialized: std::sync::OnceLock<()>,
    discovery_scan: Arc<AsyncMutex<()>>,
}

type TreeSlots = Arc<TreeSlotDirectory>;

/// Slot directory shared by every Kit process in one delegation tree.
fn tree_slot_directory(slots: &TreeSlots) -> Result<&PathBuf, ChildError> {
    let directory = slots
        .path
        .get_or_init(|| match std::env::var_os(TREE_SLOTS_ENV) {
            Some(directory) => PathBuf::from(directory),
            None => std::env::temp_dir().join(format!("kit-subagents-{}", session::new_id())),
        });
    // Cache only success: failed attempts retry the same path. Once initialized,
    // callers can reuse the path without new filesystem errors after reserving a slot.
    if slots.initialized.get().is_none() {
        std::fs::create_dir_all(directory).map_err(|error| {
            ChildError::Failed(format!("could not create {}: {error}", directory.display()))
        })?;
        // Concurrent successful creators publish the same fact; neither owns cleanup.
        let _ = slots.initialized.set(());
    }
    Ok(directory)
}

/// Holds one of the tree-wide slots until dropped or the process exits.
fn tree_slot(directory: &Path) -> Result<Option<std::fs::File>, ChildError> {
    for slot in 0..MAX_TREE_SUBAGENTS {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(directory.join(format!("slot-{slot}")))
            .map_err(|error| {
                ChildError::Failed(format!("could not open subagent slot: {error}"))
            })?;
        match file.try_lock() {
            Ok(()) => return Ok(Some(file)),
            Err(std::fs::TryLockError::WouldBlock) => continue,
            Err(std::fs::TryLockError::Error(error)) => {
                return Err(ChildError::Failed(format!(
                    "could not lock subagent slot: {error}"
                )));
            }
        }
    }
    Ok(None)
}

enum SlotError {
    LocalFull,
    TreeFull,
    Failed(ChildError),
}

impl From<SlotError> for ChildError {
    fn from(error: SlotError) -> Self {
        match error {
            SlotError::LocalFull => Self::Failed(format!(
                "live subagent session limit ({MAX_LIVE_SUBAGENTS}) reached"
            )),
            SlotError::TreeFull => Self::Failed(format!(
                "subagent limit for this delegation tree ({MAX_TREE_SUBAGENTS}) reached"
            )),
            SlotError::Failed(error) => error,
        }
    }
}

const DELEGATION_FRAME: &str = "You are a subagent working concurrently with the agent that started you. Do only the assignment below and stay within the files it gives you, because others may be editing the rest. Your final message is returned to the parent.";
const INHERITED_FRAME: &str = "You are a subagent working concurrently with the agent that started you. The conversation above was copied from another session; background calls started in it will not reach you. Do only the assignment below and stay within the files it gives you, because others may be editing the rest. Your final message is returned to the parent.";

fn framed(prompt: ChildPrompt, frame: &str) -> ChildPrompt {
    match prompt {
        ChildPrompt::Text(text) => ChildPrompt::Text(format!("{frame}\n\n{text}")),
        ChildPrompt::Blocks(mut blocks) => {
            blocks.insert(
                0,
                agentkit_acp::ContentBlock::Text(agentkit_acp::TextContent::new(frame)),
            );
            ChildPrompt::Blocks(blocks)
        }
    }
}
const MAX_DISPLAY_NAME_LEN: usize = 32;

fn normalize_display_name(candidate: &str) -> Option<String> {
    let name = candidate.trim();
    if (1..=MAX_DISPLAY_NAME_LEN).contains(&name.len())
        && name.is_ascii()
        && name.bytes().all(|byte| !byte.is_ascii_control())
    {
        Some(name.to_string())
    } else {
        None
    }
}

fn allocate_display_name(
    used: &mut HashSet<String>,
    preferred: Option<&str>,
) -> Result<String, ChildError> {
    if let Some(name) = preferred.and_then(normalize_display_name) {
        if reserve_name(used, &name) {
            return Ok(name);
        }
        for number in 2..=MAX_LIVE_SUBAGENTS + 1 {
            let suffix = format!(" {number}");
            let Some(max_base_len) = MAX_DISPLAY_NAME_LEN.checked_sub(suffix.len()) else {
                break;
            };
            let base = name[..name.len().min(max_base_len)].trim_end();
            let candidate = format!("{base}{suffix}");
            if reserve_name(used, &candidate) {
                return Ok(candidate);
            }
        }
    }

    // At most MAX_LIVE_SUBAGENTS names can be reserved, so one of these
    // MAX_LIVE_SUBAGENTS + 1 generated names must be available. Keep the
    // search bounded and report invariant violations instead of looping.
    for number in 1..=MAX_LIVE_SUBAGENTS + 1 {
        let name = format!("Agent {number}");
        if reserve_name(used, &name) {
            return Ok(name);
        }
    }
    Err(ChildError::Failed(
        "could not allocate a unique subagent display name".into(),
    ))
}

fn reserve_name(used: &mut HashSet<String>, name: &str) -> bool {
    used.insert(name.to_ascii_lowercase())
}

fn child_error_is_terminal(error: &ChildError, child: &ChildSession) -> bool {
    match error {
        ChildError::TerminalCancelled | ChildError::TerminalFailed(_) => true,
        ChildError::Cancelled | ChildError::Failed(_) | ChildError::DeliveryUnknown(_) => {
            child.is_closed()
        }
    }
}

async fn wait_or_cancel(
    changed: std::pin::Pin<&mut tokio::sync::futures::Notified<'_>>,
    cancellation: &TurnCancellation,
) -> Result<(), ChildError> {
    match select(changed, Box::pin(cancellation.cancelled())).await {
        Either::Left(_) => Ok(()),
        Either::Right(_) => Err(ChildError::Cancelled),
    }
}

/// `window` is when the failing turn ran; fatal records outside it belong to
/// other turns.
fn failed_turn(id: &str, name: &str, window: (u64, u64), error: ChildError) -> ChildError {
    let ChildError::Failed(message) = error else {
        return error;
    };
    let cause = crate::fatal::latest_cause(id, window)
        .map(|cause| format!(" Cause: {cause}."))
        .unwrap_or_default();
    ChildError::Failed(format!(
        "subagent {id:?} ({name}) failed during its turn: {message}.{cause} It is idle and keeps its conversation and edits; continue it with prompt({{subagent: {{id: {id:?}}}, prompt}})."
    ))
}

fn task_summary(prompt: &str) -> String {
    let normalized = prompt.split_whitespace().collect::<Vec<_>>().join(" ");
    if normalized.is_empty() {
        return "Untitled task".into();
    }
    if normalized.chars().count() <= 96 {
        normalized
    } else {
        format!("{}…", normalized.chars().take(95).collect::<String>())
    }
}

use crate::{
    acp_child::{ChildConfig, ChildError, ChildOutput, ChildSession, prompt::ChildPrompt},
    events::{self, GenerationOutcome, SubagentStatus},
    session,
};

/// Discovery shares the owning tree's budget, never its lifecycle registry.
#[derive(Clone)]
pub(crate) struct DiscoveryConfig {
    pub(crate) child: ChildConfig,
    tree_slots: TreeSlots,
    capacity: Arc<Semaphore>,
}

#[derive(Clone)]
pub struct Subagents {
    config: ChildConfig,
    tree_slots: TreeSlots,
    sessions: Arc<Mutex<HashMap<String, SessionEntry>>>,
    capacity: Arc<Semaphore>,
    stream: Arc<stream::Stream>,
    observer: Option<session::SessionObserver>,
    /// Signalled on every lifecycle event so deliveries can wait for a turn to end.
    changed: Arc<Notify>,
    /// The parent's conversation when it has no durable session to fork from.
    transient_parent: Option<session::TransientTranscript>,
}

struct SessionEntry {
    name: String,
    state: Arc<AsyncMutex<State>>,
}

struct State {
    name: String,
    status: SubagentStatus,
    task: String,
    generation: u64,
    handle_generation: u64,
    outcome: Option<GenerationOutcome>,
    created_at_unix_ms: u64,
    generation_started_at_unix_ms: u64,
    generation_finished_at_unix_ms: Option<u64>,
    output: Value,
    updates: Option<SubagentUpdates>,
    harness: String,
    vendor: events::HarnessVendor,
    model: Option<String>,
    kit: bool,
    root: PathBuf,
    child: Option<ChildSession>,
    recovery: Option<session::DurableChild>,
    forking: Option<String>,
    permit: Option<Permit>,
    /// Non-owning identity of startup capacity held outside this state.
    startup_reservation: Weak<Reservation>,
    /// Prompt cache key the child process runs under; `None` uses its own id.
    cache_key: Option<String>,
}

/// Whether another caller is using, starting or forking the session, or has
/// advanced it past `prior`.
fn busy(state: &State, prior: &SubagentValue) -> bool {
    matches!(
        state.status,
        SubagentStatus::Working | SubagentStatus::Starting
    ) || state.forking.is_some()
        || prior.generation != state.handle_generation
}

/// A session claimed for a new turn that has not been submitted yet.
struct Admitted {
    state: Arc<AsyncMutex<State>>,
    child: ChildSession,
    name: String,
    generation: u64,
}

/// One committed lifecycle transition, announced to ACP subscribers.
struct Transition {
    id: String,
    name: String,
    task: String,
    status: SubagentStatus,
    generation: u64,
    runtime: events::SubagentRuntime,
}

impl Transition {
    fn announce(&self, stream: &stream::Stream) {
        stream.announce(
            &self.id,
            &self.name,
            &self.task,
            self.status,
            self.generation,
            &self.runtime,
        );
    }
}

impl State {
    fn transition(&self, id: String) -> Transition {
        Transition {
            id,
            name: self.name.clone(),
            task: self.task.clone(),
            status: self.status,
            generation: self.generation,
            runtime: events::SubagentRuntime {
                harness: self.harness.clone(),
                vendor: self.vendor,
                model: self.model.clone(),
                created_at_unix_ms: self.created_at_unix_ms,
                generation_started_at_unix_ms: self.generation_started_at_unix_ms,
                generation_finished_at_unix_ms: self.generation_finished_at_unix_ms,
                lifecycle: Some(events::SubagentLifecycle {
                    status: self.status,
                    outcome: self.outcome,
                    generation: self.generation,
                }),
            },
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SubagentValue {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub output: Value,
    pub generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updates: Option<SubagentUpdates>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SubagentUpdates {
    pub items: Vec<Value>,
    pub truncated: bool,
}

#[derive(Clone, Debug, Serialize)]
struct SubagentListing {
    id: String,
    name: String,
    status: SubagentStatus,
    generation: u64,
    task: String,
}

struct OutputContract {
    schema: String,
    validator: jsonschema::Validator,
}

impl OutputContract {
    fn new(schema: Value) -> Result<Self, ToolError> {
        let validator = jsonschema::validator_for(&schema)
            .map_err(|error| ToolError::InvalidInput(format!("invalid output_schema: {error}")))?;
        let schema = serde_json::to_string(&schema).map_err(|error| {
            ToolError::ExecutionFailed(format!("failed to serialize output_schema: {error}"))
        })?;
        Ok(Self { schema, validator })
    }

    fn prompt(&self, prompt: String) -> String {
        format!(
            "{prompt}\n\nReturn only a JSON value matching this JSON Schema. Do not wrap it in Markdown or add commentary:\n{}",
            self.schema
        )
    }

    fn parse(&self, output: &str) -> Option<Value> {
        let value: Value = serde_json::from_str(output.trim()).ok()?;
        self.validator.validate(&value).ok()?;
        Some(value)
    }
}

fn structured_prompt(prompt: ChildPrompt, contract: Option<&OutputContract>) -> ChildPrompt {
    match (prompt, contract) {
        (ChildPrompt::Text(text), Some(contract)) => contract.prompt(text).into(),
        (ChildPrompt::Blocks(mut blocks), Some(contract)) => {
            blocks.push(agentkit_acp::ContentBlock::Text(
                agentkit_acp::TextContent::new(contract.prompt(String::new())),
            ));
            ChildPrompt::Blocks(blocks)
        }
        (prompt, None) => prompt,
    }
}

fn structured_output(output: String, contract: Option<&OutputContract>) -> Value {
    contract
        .and_then(|contract| contract.parse(&output))
        .unwrap_or_else(|| Value::String(output))
}

fn turn_output(
    output: ChildOutput,
    contract: Option<&OutputContract>,
) -> (Value, Option<SubagentUpdates>) {
    let value = structured_output(output.text, contract);
    let updates =
        (!output.updates.is_empty() || output.updates_truncated).then_some(SubagentUpdates {
            items: output.updates,
            truncated: output.updates_truncated,
        });
    (value, updates)
}

/// A returned pass reached the prompt boundary. Startup errors never produce a
/// pass, even if a child process had already been spawned.
#[derive(Debug)]
pub(crate) struct DiscoveryPass {
    pub(crate) output: Result<String, ChildError>,
    keep: oneshot::Sender<()>,
    retired: tokio::task::JoinHandle<Result<(), String>>,
}

impl DiscoveryPass {
    pub(crate) fn accept(self) {
        let _ = self.keep.send(());
    }

    pub(crate) async fn discard(self) -> Result<(), String> {
        drop(self.keep);
        self.retired
            .await
            .map_err(|error| format!("discovery cleanup task failed: {error}"))?
    }
}

struct StartedDiscovery {
    transcript: Option<String>,
}

#[derive(Default)]
struct CreateOptions<'a> {
    /// Runtime discovery owns its brief and cache lineage, without inheriting a transcript.
    discovery: Option<(Permit, &'a mut Option<StartedDiscovery>)>,
    name: Option<String>,
    harness: Option<String>,
    model: Option<String>,
    cwd: Option<PathBuf>,
    inherit: Option<String>,
    /// The parent's `tool.before` event for this call, which the child's
    /// `session.start` names as its `parentEventId`.
    parent_event: Option<String>,
}

struct ForkSuccess {
    value: SubagentValue,
    acknowledge: oneshot::Sender<()>,
}

struct ForkOperation {
    source_id: String,
    source_state: Arc<AsyncMutex<State>>,
    source_child: ChildSession,
    id: String,
    prompt: ChildPrompt,
    name: Option<String>,
    harness: String,
    vendor: events::HarnessVendor,
    model: Option<String>,
    kit: bool,
    root: PathBuf,
    generation: u64,
    depth: usize,
    cancellation: TurnCancellation,
    contract: Option<Arc<OutputContract>>,
    permit: Permit,
    native_fork: bool,
}

impl Subagents {
    pub(crate) fn new(config: ChildConfig) -> Self {
        Self {
            config,
            tree_slots: TreeSlots::default(),
            sessions: Arc::default(),
            capacity: Arc::new(Semaphore::new(MAX_LIVE_SUBAGENTS)),
            observer: None,
            stream: Arc::default(),
            changed: Arc::default(),
            transient_parent: None,
        }
    }

    pub(crate) fn with_transient_parent(
        mut self,
        transcript: session::TransientTranscript,
    ) -> Self {
        self.transient_parent = Some(transcript);
        self
    }

    pub(crate) fn with_prompt_cache_key(mut self, key: String) -> Self {
        self.config.prompt_cache_key = Some(key);
        self
    }

    pub(crate) fn child_config(&self) -> ChildConfig {
        self.config.clone()
    }

    pub(crate) fn fresh(&self) -> Self {
        Self::new(self.config.clone())
    }

    pub(crate) fn fresh_for_workspace(
        &self,
        additional_directories: Vec<PathBuf>,
        parent: Option<(String, String)>,
    ) -> Self {
        let mut config = self.config.clone();
        config.additional_directories = additional_directories;
        if let Some((id, name)) = parent {
            config = config.with_parent_context(id, name);
        }
        Self::new(config)
    }

    /// Subscribe before starting work. Always announces retained ownership without
    /// granting mutations from cached capabilities. `replay_history` additionally
    /// emits a bounded event tail; false is suitable for no-replay resumes.
    pub fn subscribe_updates(
        &self,
        parent_id: String,
        replay_history: bool,
    ) -> tokio::sync::broadcast::Receiver<(String, Value)> {
        self.stream.subscribe(parent_id, replay_history)
    }

    fn emit_event(&self, transition: Transition) {
        self.changed.notify_waiters();
        transition.announce(&self.stream);
    }

    fn harness_references(&self) -> Vec<String> {
        self.config.harnesses.references()
    }

    fn resolve_root(&self, cwd: Option<PathBuf>) -> Result<PathBuf, ChildError> {
        let Some(cwd) = cwd else {
            return Ok(self.config.root.clone());
        };
        let path = if cwd.is_absolute() {
            cwd
        } else {
            self.config.root.join(cwd)
        };
        let root = path.canonicalize().map_err(|error| {
            ChildError::Failed(format!(
                "could not open subagent working directory {}: {error}",
                path.display()
            ))
        })?;
        if !root.is_dir() {
            return Err(ChildError::Failed(format!(
                "subagent working directory is not a directory: {}",
                root.display()
            )));
        }
        Ok(root)
    }

    pub(crate) fn discovery_config(&self, owner_session: &str) -> DiscoveryConfig {
        DiscoveryConfig {
            child: ChildConfig {
                inspection_only: true,
                prompt_cache_key: Some(format!("discovery-{owner_session}")),
                ..self.child_config()
            },
            tree_slots: self.tree_slots.clone(),
            capacity: self.capacity.clone(),
        }
    }

    pub(crate) async fn run_discovery(
        config: DiscoveryConfig,
        prompt: String,
        depth: usize,
        cancellation: TurnCancellation,
    ) -> Result<DiscoveryPass, ChildError> {
        if cancellation.is_cancelled() {
            return Err(ChildError::Cancelled);
        }
        // A private manager lets us retire even a failed first turn without
        // closing any of the parent's other children.
        let manager = Self {
            tree_slots: config.tree_slots,
            capacity: config.capacity,
            ..Self::new(config.child)
        };
        let (release, released) = oneshot::channel();
        let permit = manager.discovery_permit(release, &cancellation).await?;
        let mut started = None;
        let result = manager
            .create(
                ChildPrompt::Text(prompt),
                CreateOptions {
                    discovery: Some((permit, &mut started)),
                    name: Some("Discovery".into()),
                    harness: Some(crate::acp_child::BUILTIN_HARNESS.into()),
                    ..Default::default()
                },
                depth,
                cancellation.clone(),
                None,
            )
            .await;
        // Shutdown and disposal outlive a dropped parent future. Only an
        // accepted decision keeps its private history. A retry must observe
        // both permit release (including the exit watcher) and disposal.
        let (keep, accepted) = oneshot::channel();
        let admitted = started.is_some();
        let retired = tokio::spawn(async move {
            if let Err(error) = manager.shutdown().await {
                tracing::warn!(%error, "discovery subagent cleanup failed");
            }
            let _ = released.await;
            if let Some(id) = started.and_then(|pass| pass.transcript)
                && accepted.await.is_err()
            {
                let root = manager.config.root;
                tokio::task::spawn_blocking(move || session::delete_workspace(&root, &id))
                    .await
                    .map_err(|error| format!("discovery transcript cleanup failed: {error}"))??;
            }
            Ok(())
        });
        if cancellation.is_cancelled() {
            return Err(ChildError::Cancelled);
        }
        let output = match result {
            Err(error @ (ChildError::Cancelled | ChildError::TerminalCancelled)) => {
                return Err(error);
            }
            Err(error) if !admitted => return Err(error),
            Err(error) => Err(error),
            Ok(value) => match value.output {
                Value::String(text) => Ok(text),
                _ => Err(ChildError::Failed("expected discovery text".into())),
            },
        };
        Ok(DiscoveryPass {
            output,
            keep,
            retired,
        })
    }

    async fn create(
        &self,
        prompt: ChildPrompt,
        options: CreateOptions<'_>,
        depth: usize,
        cancellation: TurnCancellation,
        contract: Option<&OutputContract>,
    ) -> Result<SubagentValue, ChildError> {
        let id = session::new_id();
        let CreateOptions {
            discovery,
            name,
            harness,
            model,
            cwd,
            inherit,
            parent_event,
        } = options;
        let (permit, admission) = match discovery {
            Some((permit, admission)) => (permit, Some(admission)),
            None => (self.reserve()?, None),
        };
        let discovery = admission.is_some();
        let root = self.resolve_root(cwd)?;
        let cache_key = (discovery || inherit.is_some())
            .then(|| self.config.prompt_cache_key.clone())
            .flatten();
        let harness = if inherit.is_some() {
            crate::acp_child::BUILTIN_HARNESS.to_string()
        } else {
            harness.unwrap_or_else(|| self.config.default_harness.clone())
        };
        if !self.config.harnesses.contains(&harness) {
            return Err(ChildError::Failed(format!(
                "unknown ACP harness {harness:?}"
            )));
        }
        let model = model
            .as_deref()
            .map(|model| self.config.harnesses.resolve_model(&harness, model))
            .transpose()
            .map_err(ChildError::Failed)?;
        let kit = self.config.harnesses.is_kit(&harness);
        let vendor = self.config.harnesses.vendor(&harness);
        let now = events::now_millis();
        let state = self.insert_starting(
            id.clone(),
            State {
                name: name.unwrap_or_default(),
                status: SubagentStatus::Starting,
                task: task_summary(&prompt.summary()),
                generation: 1,
                handle_generation: 1,
                outcome: None,
                created_at_unix_ms: now,
                generation_started_at_unix_ms: now,
                generation_finished_at_unix_ms: None,
                output: Value::Null,
                updates: None,
                harness: harness.clone(),
                vendor,
                model: model.clone(),
                kit,
                root: root.clone(),
                child: None,
                recovery: None,
                forking: None,
                startup_reservation: Weak::new(),
                permit: Some(permit),
                cache_key: cache_key.clone(),
            },
        )?;
        let prompt = match (kit && !discovery, inherit.is_some()) {
            (false, _) => prompt,
            (true, false) => framed(prompt, DELEGATION_FRAME),
            (true, true) => framed(prompt, INHERITED_FRAME),
        };
        let seeded = inherit.is_some();
        if let Some(source) = inherit {
            let transcript_root = self.config.root.clone();
            let branch_id = id.clone();
            let transient = self
                .transient_parent
                .as_ref()
                .map(session::TransientTranscript::snapshot);
            let cloned = tokio::task::spawn_blocking(move || match transient {
                Some(transcript) => {
                    session::clone_inherited_items(&transcript_root, transcript, &branch_id)
                }
                None => session::clone_inherited(&transcript_root, &source, &branch_id),
            })
            .await
            .map_err(|error| ChildError::Failed(format!("transcript clone task failed: {error}")))
            .and_then(|result| result.map_err(ChildError::Failed));
            if let Err(error) = cloned {
                self.fail_removed_and_remove(&id, &state).await;
                return Err(error);
            }
        }
        let persisted = kit.then(|| (id.clone(), seeded));
        let child_config = self
            .config
            .clone()
            .with_root(root)
            .with_tree_slots(tree_slot_directory(&self.tree_slots)?.clone())
            .with_cache_lineage(cache_key)
            .with_ahp_parent_event(parent_event)
            .with_parent_context(id.clone(), state.lock().await.name.clone());
        {
            let locked = state.lock().await;
            self.check_active(&locked)?;
        }
        let child = match ChildSession::start(
            child_config,
            harness,
            persisted,
            model,
            depth + 1,
            cancellation.clone(),
        )
        .await
        {
            Ok(child) => child,
            Err(error) => {
                self.fail_removed_and_remove(&id, &state).await;
                return Err(error);
            }
        };
        {
            let mut locked = state.lock().await;
            if let Err(error) = self.check_active(&locked) {
                drop(locked);
                let error = self
                    .reject_uninstalled_child_owned(
                        id.clone(),
                        Arc::clone(&state),
                        child.clone(),
                        error,
                    )
                    .await;
                return Err(error);
            }
            locked.status = SubagentStatus::Working;
            locked.child = Some(child.clone());
            self.remember_child(&id, &mut locked, &child, depth + 1);
            if let Err(error) = self.persist_state(&locked, session::ChildLifecycle::Interrupted) {
                drop(locked);
                return Err(self
                    .cleanup_installed_child(&id, &state, &child, error)
                    .await);
            }
            self.emit_event(locked.transition(id.clone()));
        }
        self.monitor_child_exit(id.clone(), &state, &child);
        if let Some(admission) = admission {
            // Never use a peer-supplied ID as authority to delete history.
            // Only a fresh Kit session acknowledging our ID is ours to retire.
            *admission = Some(StartedDiscovery {
                transcript: (child.session_id() == id).then(|| id.clone()),
            });
        }
        let output = match child
            .prompt_generation(
                id.clone(),
                1,
                structured_prompt(prompt, contract),
                cancellation,
                Some(Arc::clone(&self.stream)),
            )
            .await
        {
            Ok(output) => output,
            Err(error) => return Err(self.retain_failed_turn(&id, &state, &child, error).await),
        };
        let output = if discovery {
            output.terminal_message()
        } else {
            output
        };
        let (output, updates) = turn_output(output, contract);
        let mut locked = state.lock().await;
        self.check_active(&locked)?;
        locked.status = SubagentStatus::Idle;
        locked.outcome = Some(GenerationOutcome::Success);
        locked.generation_finished_at_unix_ms = Some(events::now_millis());
        locked.output.clone_from(&output);
        locked.updates.clone_from(&updates);
        if let Err(error) = self.persist_state(&locked, session::ChildLifecycle::Idle) {
            drop(locked);
            return Err(self
                .cleanup_installed_child(&id, &state, &child, error)
                .await);
        }
        let name = locked.name.clone();
        let event = locked.transition(id.clone());
        drop(locked);
        self.emit_event(event);
        Ok(SubagentValue {
            id,
            name: Some(name),
            output,
            generation: 1,
            updates,
        })
    }

    pub(crate) async fn steer_generation(
        &self,
        id: &str,
        generation: Option<u64>,
        prompt: ChildPrompt,
    ) -> Result<Value, ChildError> {
        let state = self
            .sessions
            .lock()
            .map_err(|_| ChildError::Failed("subagent registry lock was poisoned".into()))?
            .get(id)
            .map(|entry| Arc::clone(&entry.state))
            .ok_or_else(|| ChildError::Failed(format!("unknown subagent session {id:?}")))?;
        let (child, generation) = {
            let locked = state.lock().await;
            self.check_active(&locked)?;
            if generation.is_some_and(|generation| generation != locked.generation) {
                return Err(ChildError::Failed("stale subagent generation".into()));
            }
            if locked.forking.is_some() {
                return Err(ChildError::Failed(
                    "subagent session is being forked".into(),
                ));
            }
            match locked.status {
                SubagentStatus::Working => {}
                SubagentStatus::Starting => {
                    return Err(ChildError::Failed(
                        "subagent session is still starting".into(),
                    ));
                }
                _ => {
                    return Err(ChildError::Failed(
                        "steer requires a working subagent session".into(),
                    ));
                }
            }
            (
                locked.child.clone().ok_or_else(|| {
                    ChildError::Failed("subagent session is still starting".into())
                })?,
                locked.generation,
            )
        };
        // Steering owns no lifecycle transition or generation. Do not hold state
        // across the child request: completion and close must remain independent.
        child.steer_generation(prompt, Some(generation)).await
    }

    /// Delivers `prompt` in a new turn and returns that turn's value.
    async fn deliver(
        &self,
        id: &str,
        prompt: ChildPrompt,
        cancellation: TurnCancellation,
        contract: Option<&OutputContract>,
    ) -> Result<SubagentValue, ChildError> {
        loop {
            let state = self.lookup_id(id)?;
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let (status, forking, handle_generation) = {
                let locked = state.lock().await;
                self.check_active(&locked)?;
                (
                    locked.status,
                    locked.forking.is_some(),
                    locked.handle_generation,
                )
            };
            if status == SubagentStatus::Idle && !forking {
                let prior = SubagentValue {
                    id: id.to_owned(),
                    name: None,
                    output: Value::Null,
                    generation: handle_generation,
                    updates: None,
                };
                // Another caller can claim the session between reading its state
                // and admitting this prompt; nothing was submitted, so re-check.
                if let Some(admitted) = self.admit(&prior, &prompt, &cancellation, true).await? {
                    return self
                        .run_admitted(prior.id, admitted, prompt, cancellation, contract)
                        .await;
                }
                continue;
            }
            // A steer can roll into a new child turn and only acknowledges
            // insertion. Wait to own an ordinary turn with its own output route.
            wait_or_cancel(changed, &cancellation).await?;
        }
    }

    #[cfg(test)]
    async fn prompt(
        &self,
        prior: SubagentValue,
        prompt: ChildPrompt,
        cancellation: TurnCancellation,
        contract: Option<&OutputContract>,
    ) -> Result<SubagentValue, ChildError> {
        let Some(admitted) = self.admit(&prior, &prompt, &cancellation, false).await? else {
            return Err(ChildError::Failed("subagent session is busy".into()));
        };
        self.run_admitted(prior.id, admitted, prompt, cancellation, contract)
            .await
    }

    /// Claims an idle session for a new turn. With `yield_when_busy`, a session
    /// that another caller is using or forking is reported as `None` instead of
    /// an error, before anything is submitted.
    async fn admit(
        &self,
        prior: &SubagentValue,
        prompt: &ChildPrompt,
        cancellation: &TurnCancellation,
        yield_when_busy: bool,
    ) -> Result<Option<Admitted>, ChildError> {
        let state = self.lookup(prior)?;
        if let Err(error) = self.reconnect(prior, &state, cancellation).await {
            if yield_when_busy && busy(&*state.lock().await, prior) {
                return Ok(None);
            }
            return Err(error);
        }
        // Lock-first ties were already allowed by the unbiased select.
        // The losing lock future is dropped before returning cancellation.
        let mut locked =
            match select(Box::pin(state.lock()), Box::pin(cancellation.cancelled())).await {
                Either::Left((locked, _)) => locked,
                Either::Right(((), pending_lock)) => {
                    drop(pending_lock);
                    return Err(ChildError::Cancelled);
                }
            };
        if yield_when_busy && busy(&locked, prior) {
            return Ok(None);
        }
        self.check_ready(&locked)?;
        if locked.forking.is_some() {
            return Err(ChildError::Failed(
                "subagent session is being forked".into(),
            ));
        }
        self.check_generation(prior, locked.handle_generation)?;
        let generation = locked
            .generation
            .checked_add(1)
            .ok_or_else(|| ChildError::Failed("subagent generation overflow".into()))?;
        self.persist_state(&locked, session::ChildLifecycle::Interrupted)?;
        locked.status = SubagentStatus::Working;
        locked.task = task_summary(&prompt.summary());
        locked.generation = generation;
        locked.outcome = None;
        locked.generation_started_at_unix_ms = events::now_millis();
        locked.generation_finished_at_unix_ms = None;
        let child = locked
            .child
            .clone()
            .ok_or_else(|| ChildError::Failed("subagent session is still starting".into()))?;
        let name = locked.name.clone();
        let event = locked.transition(prior.id.clone());
        drop(locked);
        self.emit_event(event);
        Ok(Some(Admitted {
            state,
            child,
            name,
            generation,
        }))
    }

    async fn run_admitted(
        &self,
        id: String,
        admitted: Admitted,
        prompt: ChildPrompt,
        cancellation: TurnCancellation,
        contract: Option<&OutputContract>,
    ) -> Result<SubagentValue, ChildError> {
        let Admitted {
            state,
            child,
            name,
            generation,
        } = admitted;
        let prior = SubagentValue {
            id,
            name: None,
            output: Value::Null,
            generation,
            updates: None,
        };
        match child
            .prompt_generation(
                prior.id.clone(),
                generation,
                structured_prompt(prompt, contract),
                cancellation,
                Some(Arc::clone(&self.stream)),
            )
            .await
        {
            Ok(output) => {
                let (output, updates) = turn_output(output, contract);
                let mut locked = state.lock().await;
                self.check_active(&locked)?;
                locked.status = SubagentStatus::Idle;
                locked.handle_generation = generation;
                locked.outcome = Some(GenerationOutcome::Success);
                locked.generation_finished_at_unix_ms = Some(events::now_millis());
                locked.output.clone_from(&output);
                locked.updates.clone_from(&updates);
                if let Err(error) = self.persist_state(&locked, session::ChildLifecycle::Idle) {
                    drop(locked);
                    return Err(self
                        .cleanup_installed_child(&prior.id, &state, &child, error)
                        .await);
                }
                let event = locked.transition(prior.id.clone());
                drop(locked);
                self.emit_event(event);
                Ok(SubagentValue {
                    id: prior.id,
                    name: Some(name),
                    output,
                    generation,
                    updates,
                })
            }
            Err(error) => {
                if child_error_is_terminal(&error, &child) {
                    self.fail_removed_and_remove(&prior.id, &state).await;
                    return Err(error);
                }
                let mut locked = state.lock().await;
                let window = (locked.generation_started_at_unix_ms, events::now_millis());
                if locked.status != SubagentStatus::Removed {
                    locked.status = SubagentStatus::Idle;
                    locked.outcome = Some(GenerationOutcome::Failed);
                    locked.generation_finished_at_unix_ms = Some(window.1);
                    // A failed call returns no replacement handle, so preserve the
                    // accepted handle generation for a retry while keeping lifecycle
                    // generations monotonic.
                    let event = locked.transition(prior.id.clone());
                    drop(locked);
                    self.emit_event(event);
                }
                Err(failed_turn(&prior.id, &name, window, error))
            }
        }
    }

    async fn fork(
        &self,
        prior: SubagentValue,
        prompt: ChildPrompt,
        name: Option<String>,
        depth: usize,
        cancellation: TurnCancellation,
        contract: Option<Arc<OutputContract>>,
    ) -> Result<SubagentValue, ChildError> {
        let permit = self.reserve()?;
        let source_state = self.lookup(&prior)?;
        self.reconnect(&prior, &source_state, &cancellation).await?;
        // Lock-first ties were already allowed by the unbiased select.
        // The losing lock future is dropped before returning cancellation.
        let mut source = match select(
            Box::pin(source_state.lock()),
            Box::pin(cancellation.cancelled()),
        )
        .await
        {
            Either::Left((source, _)) => source,
            Either::Right(((), pending_lock)) => {
                drop(pending_lock);
                return Err(ChildError::Cancelled);
            }
        };
        self.check_ready(&source)?;
        if source.forking.is_some() {
            return Err(ChildError::Failed(
                "subagent session is being forked".into(),
            ));
        }
        self.check_generation(&prior, source.handle_generation)?;

        let id = session::new_id();
        let source_child = source
            .child
            .clone()
            .ok_or_else(|| ChildError::Failed("subagent session is still starting".into()))?;
        let native_fork = source_child.supports_native_fork();
        if !native_fork && !source.kit {
            return Err(ChildError::Failed(format!(
                "ACP harness {:?} does not advertise session/fork; transcript fallback is only available for Kit",
                source.harness
            )));
        }
        let generation = source
            .generation
            .checked_add(1)
            .ok_or_else(|| ChildError::Failed("subagent generation overflow".into()))?;
        source.forking = Some(id.clone());
        let operation = ForkOperation {
            source_id: prior.id,
            source_state: Arc::clone(&source_state),
            source_child,
            id: id.clone(),
            prompt,
            name,
            harness: source.harness.clone(),
            vendor: source.vendor,
            model: source.model.clone(),
            kit: source.kit,
            root: source.root.clone(),
            generation,
            depth,
            cancellation,
            contract,
            permit,
            native_fork,
        };
        drop(source);

        let (reply, response) = oneshot::channel();
        let manager = self.clone();
        tokio::spawn(
            async move {
                let source_state = Arc::clone(&operation.source_state);
                let reservation = operation.id.clone();
                let result = manager.run_fork(operation, &reply).await;
                manager.finish_forking(&source_state, &reservation).await;
                match result {
                    Ok(value) => manager.handoff_fork_success(reply, value).await,
                    Err(error) => {
                        let _ = reply.send(Err(error));
                    }
                }
            }
            .instrument(tracing::Span::current()),
        );
        match response.await.map_err(|_| {
            ChildError::Failed("subagent fork task stopped before returning a result".into())
        })? {
            Ok(success) => {
                let state = self.lookup(&success.value)?;
                let mut locked = state.lock().await;
                self.check_active(&locked)?;
                // No suspension separates durable completion from handing the
                // branch to the caller. A dropped receiver before this point
                // leaves only the nonrestorable Interrupted checkpoint.
                self.check_generation(&success.value, locked.handle_generation)?;
                self.persist_state(&locked, session::ChildLifecycle::Idle)?;
                locked.status = SubagentStatus::Idle;
                locked.outcome = Some(GenerationOutcome::Success);
                locked.generation_finished_at_unix_ms = Some(events::now_millis());
                let event = locked.transition(success.value.id.clone());
                drop(locked);
                if success.acknowledge.send(()).is_err() {
                    self.cleanup_abandoned_fork(&success.value).await;
                    return Err(ChildError::Failed(
                        "subagent fork task stopped before transferring ownership".into(),
                    ));
                }
                self.emit_event(event);
                Ok(success.value)
            }
            Err(error) => Err(error),
        }
    }

    async fn run_fork(
        &self,
        operation: ForkOperation,
        reply: &oneshot::Sender<Result<ForkSuccess, ChildError>>,
    ) -> Result<SubagentValue, ChildError> {
        let ForkOperation {
            source_id,
            source_state,
            source_child,
            id,
            prompt,
            name,
            harness,
            vendor,
            model,
            kit,
            root,
            generation,
            depth,
            cancellation,
            contract,
            permit,
            native_fork,
        } = operation;

        if reply.is_closed() {
            return Err(ChildError::Cancelled);
        }

        let cache_key = Some(
            source_state
                .lock()
                .await
                .cache_key
                .clone()
                .unwrap_or_else(|| source_id.clone()),
        );
        let now = events::now_millis();
        let state = self.insert_starting(
            id.clone(),
            State {
                name: name.unwrap_or_default(),
                status: SubagentStatus::Starting,
                task: task_summary(&prompt.summary()),
                generation,
                handle_generation: generation,
                outcome: None,
                created_at_unix_ms: now,
                generation_started_at_unix_ms: now,
                generation_finished_at_unix_ms: None,
                output: Value::Null,
                updates: None,
                harness: harness.clone(),
                vendor,
                model: model.clone(),
                kit,
                root: root.clone(),
                child: None,
                recovery: None,
                forking: None,
                startup_reservation: Arc::downgrade(&permit.reservation),
                permit: None,
                cache_key: cache_key.clone(),
            },
        )?;
        let branch_name = state.lock().await.name.clone();
        if reply.is_closed() {
            self.fail_removed_and_remove(&id, &state).await;
            return Err(ChildError::Cancelled);
        }

        if !native_fork {
            let transcript_root = root.clone();
            let source_id = source_id.clone();
            let branch_id = id.clone();
            let cloned = tokio::task::spawn_blocking(move || {
                session::clone_completed(&transcript_root, &source_id, &branch_id)
            })
            .await
            .map_err(|error| ChildError::Failed(format!("transcript clone task failed: {error}")))
            .and_then(|result| result.map_err(ChildError::Failed));
            if let Err(error) = cloned {
                self.fail_removed_and_remove(&id, &state).await;
                return Err(error);
            }
        }
        if reply.is_closed() {
            self.fail_removed_and_remove(&id, &state).await;
            return Err(ChildError::Cancelled);
        }

        let child_config = self
            .config
            .clone()
            .with_root(root)
            .with_tree_slots(tree_slot_directory(&self.tree_slots)?.clone())
            .with_cache_lineage(cache_key)
            .with_parent_context(id.clone(), branch_name.clone());
        let child_result = if native_fork {
            let parent = kit.then(|| (id.clone(), branch_name));
            source_child
                .fork(model.as_deref(), parent, &cancellation)
                .await
                .map(|child| (child, None))
        } else {
            ChildSession::start_with_output(
                child_config,
                harness.clone(),
                Some((id.clone(), true)),
                model.clone(),
                depth + 1,
                cancellation.clone(),
            )
            .await
            .map(|(child, replay)| (child, Some(replay)))
        };
        let (child, replay) = match child_result {
            Ok(child) => child,
            Err(error) => {
                self.fail_removed_and_remove(&id, &state).await;
                return Err(error);
            }
        };

        if let Err(error) = self
            .revalidate_fork_source(&source_id, &source_state, &id)
            .await
        {
            self.fail_removed_and_remove(&id, &state).await;
            return Err(self
                .cleanup_uninstalled_child(child, Some(permit), error)
                .await);
        }
        self.finish_forking(&source_state, &id).await;
        if reply.is_closed() {
            self.fail_removed_and_remove(&id, &state).await;
            return Err(self
                .cleanup_uninstalled_child(child, Some(permit), ChildError::Cancelled)
                .await);
        }
        {
            let mut locked = state.lock().await;
            if let Err(error) = self.check_active(&locked) {
                drop(locked);
                return Err(self
                    .cleanup_uninstalled_child(child, Some(permit), error)
                    .await);
            }
            locked.child = Some(child.clone());
            locked.permit = Some(permit);
            locked.status = SubagentStatus::Working;
            self.remember_child(&id, &mut locked, &child, depth + 1);
            if let Err(error) = self.persist_state(&locked, session::ChildLifecycle::Interrupted) {
                drop(locked);
                return Err(self
                    .cleanup_installed_child(&id, &state, &child, error)
                    .await);
            }
            self.emit_event(locked.transition(id.clone()));
        }
        self.monitor_child_exit(id.clone(), &state, &child);

        if reply.is_closed() {
            return Err(self
                .cleanup_installed_child(&id, &state, &child, ChildError::Cancelled)
                .await);
        }
        let _ = replay;
        let output = match child
            .prompt_generation(
                id.clone(),
                generation,
                structured_prompt(
                    if kit {
                        framed(prompt, INHERITED_FRAME)
                    } else {
                        prompt
                    },
                    contract.as_deref(),
                ),
                cancellation,
                Some(Arc::clone(&self.stream)),
            )
            .await
        {
            Ok(output) => output,
            Err(error) => return Err(self.retain_failed_turn(&id, &state, &child, error).await),
        };
        let (output, updates) = turn_output(output, contract.as_deref());
        let mut locked = state.lock().await;
        if reply.is_closed() {
            drop(locked);
            return Err(self
                .cleanup_installed_child(&id, &state, &child, ChildError::Cancelled)
                .await);
        }
        if let Err(error) = self.check_active(&locked) {
            drop(locked);
            return Err(self
                .cleanup_installed_child(&id, &state, &child, error)
                .await);
        }
        // Remain Working until the response consumer commits ownership.
        locked.output.clone_from(&output);
        locked.updates.clone_from(&updates);
        let name = locked.name.clone();
        drop(locked);
        Ok(SubagentValue {
            id,
            name: Some(name),
            output,
            generation,
            updates,
        })
    }

    async fn list(
        &self,
        cancellation: &TurnCancellation,
    ) -> Result<Vec<SubagentListing>, ChildError> {
        let states = self
            .sessions
            .lock()
            .map_err(|_| ChildError::Failed("subagent registry lock was poisoned".into()))?
            .iter()
            .map(|(id, entry)| (id.clone(), Arc::clone(&entry.state)))
            .collect::<Vec<_>>();
        let mut values = Vec::with_capacity(states.len());
        for (id, state) in states {
            // Lock-first ties were already allowed by the unbiased select.
            // The losing lock future is dropped before returning cancellation.
            let state =
                match select(Box::pin(state.lock()), Box::pin(cancellation.cancelled())).await {
                    Either::Left((state, _)) => state,
                    Either::Right(((), pending_lock)) => {
                        drop(pending_lock);
                        return Err(ChildError::Cancelled);
                    }
                };
            let child_closed = state.child.as_ref().is_some_and(ChildSession::is_closed);
            if state.status != SubagentStatus::Removed && !child_closed {
                values.push((
                    state.created_at_unix_ms,
                    SubagentListing {
                        id,
                        name: state.name.clone(),
                        status: state.status,
                        generation: state.generation,
                        task: state.task.clone(),
                    },
                ));
            }
        }
        values.sort_by(|(left_created, left), (right_created, right)| {
            left_created
                .cmp(right_created)
                .then_with(|| left.id.cmp(&right.id))
        });
        Ok(values.into_iter().map(|(_, value)| value).collect())
    }

    /// A simultaneous read of retained child states. Never wait while holding
    /// multiple child guards; contention or a changed registry rejects the read.
    pub(crate) fn active_count(&self) -> Result<usize, ChildError> {
        let states: Vec<_> = self
            .sessions
            .lock()
            .map_err(|_| ChildError::Failed("subagent registry lock was poisoned".into()))?
            .iter()
            .map(|(id, entry)| (id.clone(), Arc::clone(&entry.state)))
            .collect();
        let guards = states
            .iter()
            .map(|(_, state)| {
                state.try_lock().map_err(|_| {
                    ChildError::Failed("subagent state changed during status read; retry".into())
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let registry = self
            .sessions
            .lock()
            .map_err(|_| ChildError::Failed("subagent registry lock was poisoned".into()))?;
        if registry.len() != states.len()
            || states.iter().any(|(id, state)| {
                !registry
                    .get(id)
                    .is_some_and(|entry| Arc::ptr_eq(&entry.state, state))
            })
        {
            return Err(ChildError::Failed(
                "subagent registry changed during status read; retry".into(),
            ));
        }
        let count = guards
            .iter()
            .filter(|state| {
                matches!(
                    state.status,
                    SubagentStatus::Starting | SubagentStatus::Working
                ) || state.forking.is_some()
                    || (state.status == SubagentStatus::Removed && state.permit.is_some())
            })
            .count();
        // Reservations not installed in this registry include startup and
        // failed-close owners retained until process exit. They are outstanding
        // work even after their visible child entry has been retired.
        let installed = guards.iter().filter(|state| state.permit.is_some()).count();
        // Match only live startup owners, never an arbitrary number of slots.
        // A callback panic can leave Starting behind after its permit unwinds.
        // Upgrading keeps each matched slot alive through the capacity read;
        // weak identity alone (or strong_count) would race owner destruction.
        // Each fresh permit is bound to only its fork/reconnect destination.
        // Installed permits are disjoint from these permit-less states; removed
        // entries are not matched, so detached cleanup remains outstanding.
        let matched: Vec<_> = guards
            .iter()
            .filter(|state| state.status == SubagentStatus::Starting && state.permit.is_none())
            .filter_map(|state| state.startup_reservation.upgrade())
            .collect();
        let uninstalled = MAX_LIVE_SUBAGENTS
            .saturating_sub(self.capacity.available_permits())
            .saturating_sub(installed)
            .saturating_sub(matched.len());
        drop(registry);
        drop(guards);
        // Releasing a snapshot must not release capacity under registry/state locks.
        drop(matched);
        Ok(count + uninstalled)
    }

    /// Retire live children without deleting their durable histories.
    /// The caller must first stop parent work that can create new children.
    pub(crate) async fn shutdown(&self) -> Result<(), ChildError> {
        let states: Vec<_> = self
            .sessions
            .lock()
            .map_err(|_| ChildError::Failed("subagent registry lock was poisoned".into()))?
            .iter()
            .map(|(id, entry)| (id.clone(), Arc::clone(&entry.state)))
            .collect();
        // No registry guard crosses an await or a lifecycle callback. Existing
        // retirement transitions reject late startup installation and preserve
        // permits until a child that failed to close actually exits.
        let mut failure = None;
        let mut cleanups = Vec::new();
        for (id, state) in states {
            // Select the child and retire its state in one transition. Otherwise
            // startup could install between the empty-child check and retirement.
            let mut locked = state.lock().await;
            if locked.status == SubagentStatus::Starting && locked.child.is_none() {
                failure.get_or_insert_with(|| {
                    ChildError::Failed(
                        "subagent startup has not settled during session close".into(),
                    )
                });
            }
            let event = if locked.status == SubagentStatus::Removed {
                None
            } else {
                // Removal is not a new generation result. Only an unfinished
                // turn is failed; idle success/failure and its time stay intact.
                if locked.outcome.is_none() {
                    locked.outcome = Some(GenerationOutcome::Failed);
                    locked.generation_finished_at_unix_ms = Some(events::now_millis());
                }
                locked.status = SubagentStatus::Removed;
                locked.forking = None;
                Some(locked.transition(id.clone()))
            };
            // Move, rather than clone: a harness without session/close can
            // release its process only when this is the sole command sender.
            let child = locked.child.take();
            let permit = if child.is_some() {
                locked.permit.take()
            } else {
                None
            };
            drop(locked);
            self.remove_if_same(&id, &state);
            // The cleanup task owns child and capacity before callbacks or the
            // next await. Cancelling shutdown cannot abandon either mid-close.
            let cleanup = child.map(|child| {
                tokio::spawn(async move {
                    let result =
                        tokio::time::timeout(std::time::Duration::from_secs(5), child.close())
                            .await
                            .unwrap_or_else(|_| {
                                Err(ChildError::Failed("subagent close timed out".into()))
                            });
                    if let Err(error) = &result
                        && !child_error_is_terminal(error, &child)
                    {
                        Self::watch_permit_until_process_exit(permit, &child);
                    }
                    result
                })
            });
            if let Some(event) = event {
                self.emit_event(event);
            }
            if let Some(cleanup) = cleanup {
                cleanups.push(cleanup);
            }
        }
        // All owned cleanup tasks run concurrently before waiting for results.
        // Dropping these handles detaches, rather than cancels, child cleanup.
        for cleanup in cleanups {
            let result = cleanup.await.unwrap_or_else(|error| {
                Err(ChildError::Failed(format!(
                    "subagent shutdown cleanup task failed: {error}"
                )))
            });
            if let Err(error) = result {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn close(&self, id: &str, cancellation: &TurnCancellation) -> Result<(), ChildError> {
        let state = self
            .sessions
            .lock()
            .map_err(|_| ChildError::Failed("subagent registry lock was poisoned".into()))?
            .get(id)
            .map(|entry| Arc::clone(&entry.state))
            .ok_or_else(|| ChildError::Failed(format!("unknown subagent session {id:?}")))?;
        // Lock-first ties were already allowed by the unbiased select.
        // The losing lock future is dropped before returning cancellation.
        let mut locked =
            match select(Box::pin(state.lock()), Box::pin(cancellation.cancelled())).await {
                Either::Left((locked, _)) => locked,
                Either::Right(((), pending_lock)) => {
                    drop(pending_lock);
                    return Err(ChildError::Cancelled);
                }
            };
        self.check_active(&locked)?;
        if locked.status == SubagentStatus::Starting
            && locked.recovery.is_some()
            && locked.child.is_none()
        {
            return Err(ChildError::Failed(
                "subagent reconnect is still starting; retry close after startup finishes".into(),
            ));
        }
        self.persist_state(&locked, session::ChildLifecycle::Closed)?;
        locked.status = SubagentStatus::Removed;
        locked.forking = None;
        // A pending startup still owns its permit until it settles.
        let installed = locked
            .child
            .take()
            .map(|child| (child, locked.permit.take()));
        let event = locked.transition(id.to_string());
        drop(locked);
        self.remove_if_same(id, &state);
        // Once removed, cleanup must outlive a cancelled close caller.
        let cleanup = installed.map(|(child, permit)| {
            tokio::spawn(async move {
                match child.close_with_cleanup().await {
                    Ok(None) => {
                        if !child.supports_session_close() {
                            // Drop the last sender to start shutdown. Keep the slot
                            // until exit so callers can immediately reuse it.
                            let mut closed = child.closed_signal();
                            drop(child);
                            closed.wait_for(|done| *done).await.map_err(|_| {
                                ChildError::Failed("lost subagent exit signal".into())
                            })?;
                        }
                        drop(permit);
                        Ok(())
                    }
                    Ok(Some(error)) => Err(error),
                    Err(error) => {
                        if !child_error_is_terminal(&error, &child) {
                            Self::watch_permit_until_process_exit(permit, &child);
                        }
                        Err(error)
                    }
                }
            })
        });
        self.emit_event(event);
        let Some(cleanup) = cleanup else {
            return Ok(());
        };
        cleanup
            .await
            .map_err(|error| ChildError::Failed(format!("subagent close task failed: {error}")))?
    }

    fn lookup(&self, prior: &SubagentValue) -> Result<Arc<AsyncMutex<State>>, ChildError> {
        self.lookup_id(&prior.id)
    }

    fn lookup_id(&self, id: &str) -> Result<Arc<AsyncMutex<State>>, ChildError> {
        self.sessions
            .lock()
            .map_err(|_| ChildError::Failed("subagent registry lock was poisoned".into()))?
            .get(id)
            .map(|entry| Arc::clone(&entry.state))
            .ok_or_else(|| ChildError::Failed(format!("unknown subagent session {id:?}")))
    }

    fn insert_starting(
        &self,
        id: String,
        mut state: State,
    ) -> Result<Arc<AsyncMutex<State>>, ChildError> {
        let mut sessions = self
            .sessions
            .lock()
            .map_err(|_| ChildError::Failed("subagent registry lock was poisoned".into()))?;
        let mut used = sessions
            .values()
            .map(|entry| entry.name.to_lowercase())
            .collect::<HashSet<_>>();
        let preferred = std::mem::take(&mut state.name);
        let name = allocate_display_name(&mut used, Some(&preferred))?;
        state.name.clone_from(&name);
        let event = state.transition(id.clone());
        let state = Arc::new(AsyncMutex::new(state));
        sessions.insert(
            id,
            SessionEntry {
                name,
                state: Arc::clone(&state),
            },
        );
        drop(sessions);
        self.emit_event(event);
        Ok(state)
    }

    fn reserve(&self) -> Result<Permit, ChildError> {
        let mut removed_events = Vec::new();
        let mut sessions = self
            .sessions
            .lock()
            .map_err(|_| ChildError::Failed("subagent registry lock was poisoned".into()))?;
        sessions.retain(|id, entry| {
            entry.state.try_lock().map_or(true, |mut state| {
                if !state.child.as_ref().is_some_and(ChildSession::is_closed) {
                    return true;
                }
                if state.status != SubagentStatus::Removed {
                    if state.status != SubagentStatus::Idle {
                        state.outcome = Some(GenerationOutcome::Failed);
                    }
                    state.status = SubagentStatus::Removed;
                    state.forking = None;
                    state
                        .generation_finished_at_unix_ms
                        .get_or_insert_with(events::now_millis);
                    removed_events.push(state.transition(id.clone()));
                }
                false
            })
        });
        drop(sessions);
        for event in removed_events {
            self.emit_event(event);
        }
        self.acquire_permit()
    }

    fn try_local(&self) -> Result<OwnedSemaphorePermit, SlotError> {
        Arc::clone(&self.capacity)
            .try_acquire_owned()
            .map_err(|error| match error {
                TryAcquireError::NoPermits => SlotError::LocalFull,
                TryAcquireError::Closed => SlotError::Failed(ChildError::Cancelled),
            })
    }

    fn acquire_permit(&self) -> Result<Permit, ChildError> {
        let local = self.try_local()?;
        let slot = tree_slot(tree_slot_directory(&self.tree_slots)?)?.ok_or(SlotError::TreeFull)?;
        Ok(Permit {
            reservation: Arc::new(Reservation {
                _local: local,
                _slot: slot,
                _release: None,
            }),
        })
    }

    async fn discovery_reservation(&self) -> Result<Reservation, SlotError> {
        if self.capacity.is_closed() {
            return Err(SlotError::Failed(ChildError::Cancelled));
        }
        if self.capacity.available_permits() == 0 {
            return Err(SlotError::LocalFull);
        }
        // Serialize scans per tree, including detached scans after cancellation.
        // Only claim local capacity once the blocking work has finished.
        let slots = Arc::clone(&self.tree_slots);
        let scan = Arc::clone(&slots.discovery_scan).lock_owned().await;
        let slot = tokio::task::spawn_blocking(move || {
            let _scan = scan;
            tree_slot(tree_slot_directory(&slots)?)
        })
        .await
        .map_err(|error| {
            SlotError::Failed(ChildError::Failed(format!(
                "subagent slot scan failed: {error}"
            )))
        })?
        .map_err(SlotError::Failed)?
        .ok_or(SlotError::TreeFull)?;
        Ok(Reservation {
            _local: self.try_local()?,
            _slot: slot,
            _release: None,
        })
    }

    async fn discovery_permit(
        &self,
        release: oneshot::Sender<()>,
        cancellation: &TurnCancellation,
    ) -> Result<Permit, ChildError> {
        use tokio::time::{Duration, Instant, timeout_at};

        // Allow a previous child's five-second close and process exit. Tree
        // locks have no cross-process notification; bound the whole wait even
        // if the bottleneck shifts between local capacity and tree slots.
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let scan = timeout_at(deadline, self.discovery_reservation());
            let attempt = match select(
                std::pin::pin!(cancellation.cancelled()),
                std::pin::pin!(scan),
            )
            .await
            {
                Either::Left(_) => return Err(ChildError::Cancelled),
                Either::Right((result, _)) => result,
            };
            if cancellation.is_cancelled() {
                return Err(ChildError::Cancelled);
            }
            let full = match attempt.map_err(|_| SlotError::TreeFull)? {
                Ok(reservation) => {
                    if Instant::now() >= deadline {
                        return Err(SlotError::TreeFull.into());
                    }
                    return Ok(Permit {
                        reservation: Arc::new(Reservation {
                            _release: Some(release),
                            ..reservation
                        }),
                    });
                }
                Err(SlotError::Failed(error)) => return Err(error),
                Err(full) => full,
            };
            let retry_at = deadline.min(Instant::now() + Duration::from_millis(100));
            if timeout_at(retry_at, cancellation.cancelled()).await.is_ok() {
                return Err(ChildError::Cancelled);
            }
            if Instant::now() >= deadline {
                return Err(full.into());
            }
        }
    }

    async fn handoff_fork_success(
        &self,
        reply: oneshot::Sender<Result<ForkSuccess, ChildError>>,
        value: SubagentValue,
    ) {
        let cleanup = value.clone();
        let (acknowledge, acknowledged) = oneshot::channel();
        let sent = reply.send(Ok(ForkSuccess { value, acknowledge })).is_ok();
        if !sent || acknowledged.await.is_err() {
            self.cleanup_abandoned_fork(&cleanup).await;
        }
    }

    async fn cleanup_abandoned_fork(&self, value: &SubagentValue) {
        let Ok(state) = self.lookup(value) else {
            return;
        };
        let locked = state.lock().await;
        // Lost handoff is not a completed parent-owned branch. The tombstone
        // prevents its previously completed output from resurrecting on reload.
        let _ = self.persist_state(&locked, session::ChildLifecycle::Closed);
        let child = locked.child.clone();
        drop(locked);
        if let Some(child) = child {
            let _ = self
                .cleanup_installed_child(&value.id, &state, &child, ChildError::Cancelled)
                .await;
        } else {
            self.fail_removed_and_remove(&value.id, &state).await;
        }
    }

    async fn revalidate_fork_source(
        &self,
        id: &str,
        state: &Arc<AsyncMutex<State>>,
        reservation: &str,
    ) -> Result<(), ChildError> {
        let registered = self
            .sessions
            .lock()
            .map_err(|_| ChildError::Failed("subagent registry lock was poisoned".into()))?
            .get(id)
            .is_some_and(|entry| Arc::ptr_eq(&entry.state, state));
        if !registered {
            return Err(ChildError::Failed("subagent session is retired".into()));
        }
        let locked = state.lock().await;
        self.check_active(&locked)?;
        if locked.forking.as_deref() != Some(reservation) {
            return Err(ChildError::Failed(
                "subagent fork reservation is no longer active".into(),
            ));
        }
        if locked.child.as_ref().is_none_or(ChildSession::is_closed) {
            return Err(ChildError::TerminalFailed(
                "nested agent process is no longer running".into(),
            ));
        }
        Ok(())
    }

    async fn cleanup_uninstalled_child(
        &self,
        child: ChildSession,
        permit: Option<Permit>,
        error: ChildError,
    ) -> ChildError {
        match child.close().await {
            Ok(()) => error,
            Err(cleanup) if child_error_is_terminal(&cleanup, &child) => error,
            Err(cleanup) => {
                Self::watch_permit_until_process_exit(permit, &child);
                ChildError::Failed(format!(
                    "{error}; failed to clean up retired subagent session: {cleanup}"
                ))
            }
        }
    }

    /// A live child keeps its conversation after a failed turn, so it stays
    /// promptable; only a dead child is retired.
    async fn retain_failed_turn(
        &self,
        id: &str,
        state: &Arc<AsyncMutex<State>>,
        child: &ChildSession,
        error: ChildError,
    ) -> ChildError {
        if child_error_is_terminal(&error, child) {
            return self.cleanup_installed_child(id, state, child, error).await;
        }
        let mut locked = state.lock().await;
        if locked.status == SubagentStatus::Removed {
            return error;
        }
        locked.status = SubagentStatus::Idle;
        locked.forking = None;
        locked.outcome = Some(GenerationOutcome::Failed);
        let window = (locked.generation_started_at_unix_ms, events::now_millis());
        locked.generation_finished_at_unix_ms = Some(window.1);
        let _ = self.persist_state(&locked, session::ChildLifecycle::Idle);
        let name = locked.name.clone();
        let event = locked.transition(id.to_string());
        drop(locked);
        self.emit_event(event);
        failed_turn(id, &name, window, error)
    }

    async fn cleanup_installed_child(
        &self,
        id: &str,
        state: &Arc<AsyncMutex<State>>,
        child: &ChildSession,
        error: ChildError,
    ) -> ChildError {
        let mut locked = state.lock().await;
        let event = if locked.status == SubagentStatus::Removed {
            None
        } else {
            locked.status = SubagentStatus::Removed;
            locked.forking = None;
            locked.outcome = Some(GenerationOutcome::Failed);
            locked.generation_finished_at_unix_ms = Some(events::now_millis());
            Some(locked.transition(id.to_string()))
        };
        drop(locked);
        self.remove_if_same(id, state);
        if let Some(event) = event {
            self.emit_event(event);
        }

        match child.close().await {
            Ok(()) => error,
            Err(cleanup) if child_error_is_terminal(&cleanup, child) => error,
            Err(cleanup) => {
                self.retain_permit_until_process_exit(state, child).await;
                ChildError::Failed(format!(
                    "{error}; failed to clean up retired subagent session: {cleanup}"
                ))
            }
        }
    }

    async fn reject_uninstalled_child_owned(
        &self,
        id: String,
        state: Arc<AsyncMutex<State>>,
        child: ChildSession,
        error: ChildError,
    ) -> ChildError {
        let manager = self.clone();
        match tokio::spawn(
            async move {
                manager
                    .cleanup_installed_child(&id, &state, &child, error)
                    .await
            }
            .instrument(tracing::Span::current()),
        )
        .await
        {
            Ok(error) => error,
            Err(error) => {
                ChildError::Failed(format!("retired subagent cleanup task failed: {error}"))
            }
        }
    }

    async fn retain_permit_until_process_exit(
        &self,
        state: &Arc<AsyncMutex<State>>,
        child: &ChildSession,
    ) {
        let permit = state.lock().await.permit.take();
        Self::watch_permit_until_process_exit(permit, child);
    }

    fn watch_permit_until_process_exit(permit: Option<Permit>, child: &ChildSession) {
        let Some(permit) = permit else {
            return;
        };
        let mut closed = child.closed_signal();
        tokio::spawn(async move {
            if !*closed.borrow() {
                let _ = closed.changed().await;
            }
            drop(permit);
        });
    }

    fn monitor_child_exit(&self, id: String, state: &Arc<AsyncMutex<State>>, child: &ChildSession) {
        // Do not keep the manager alive while waiting for the child. Dropping a
        // session-scoped manager must drop its child handles so their ACP
        // processes (including native-fork siblings) can terminate.
        let sessions = Arc::downgrade(&self.sessions);
        let state = Arc::downgrade(state);
        let changed = Arc::clone(&self.changed);
        let stream = Arc::downgrade(&self.stream);
        let mut closed = child.closed_signal();
        tokio::spawn(async move {
            if !*closed.borrow() {
                let _ = closed.changed().await;
            }
            let Some(state) = state.upgrade() else {
                return;
            };
            let mut locked = state.lock().await;
            if locked.status == SubagentStatus::Removed {
                return;
            }
            if locked.status != SubagentStatus::Idle {
                locked.outcome = Some(GenerationOutcome::Failed);
            }
            locked.status = SubagentStatus::Removed;
            locked.forking = None;
            locked
                .generation_finished_at_unix_ms
                .get_or_insert_with(events::now_millis);
            let transition = locked.transition(id.clone());
            drop(locked);
            changed.notify_waiters();
            if let Some(stream) = stream.upgrade() {
                transition.announce(&stream);
            }
            if let Some(sessions) = sessions.upgrade()
                && let Ok(mut sessions) = sessions.lock()
                && sessions
                    .get(&id)
                    .is_some_and(|entry| Arc::ptr_eq(&entry.state, &state))
            {
                sessions.remove(&id);
            }
        });
    }

    async fn fail_removed_and_remove(&self, id: &str, state: &Arc<AsyncMutex<State>>) {
        let mut locked = state.lock().await;
        let event = if locked.status == SubagentStatus::Removed {
            None
        } else {
            locked.status = SubagentStatus::Removed;
            locked.forking = None;
            locked.outcome = Some(GenerationOutcome::Failed);
            locked.generation_finished_at_unix_ms = Some(events::now_millis());
            Some(locked.transition(id.to_string()))
        };
        drop(locked);
        self.remove_if_same(id, state);
        if let Some(event) = event {
            self.emit_event(event);
        }
    }

    async fn finish_forking(&self, state: &Arc<AsyncMutex<State>>, reservation: &str) {
        let mut locked = state.lock().await;
        if locked.forking.as_deref() == Some(reservation) {
            locked.forking = None;
            drop(locked);
            self.changed.notify_waiters();
        }
    }

    fn remove_if_same(&self, id: &str, expected: &Arc<AsyncMutex<State>>) {
        if let Ok(mut sessions) = self.sessions.lock()
            && sessions
                .get(id)
                .is_some_and(|entry| Arc::ptr_eq(&entry.state, expected))
        {
            sessions.remove(id);
        }
    }
    fn check_active(&self, state: &State) -> Result<(), ChildError> {
        if state.status == SubagentStatus::Removed {
            Err(ChildError::Failed("subagent session is retired".into()))
        } else {
            Ok(())
        }
    }
    fn check_ready(&self, state: &State) -> Result<(), ChildError> {
        match state.status {
            SubagentStatus::Idle => Ok(()),
            SubagentStatus::Starting => Err(ChildError::Failed(
                "subagent session is still starting".into(),
            )),
            SubagentStatus::Working => Err(ChildError::Failed(
                "subagent session is already working".into(),
            )),
            SubagentStatus::Removed => {
                Err(ChildError::Failed("subagent session is retired".into()))
            }
        }
    }
    fn check_generation(&self, prior: &SubagentValue, actual: u64) -> Result<(), ChildError> {
        if prior.generation == actual {
            Ok(())
        } else {
            Err(ChildError::Failed(format!(
                "stale subagent generation {}; current generation is {actual}",
                prior.generation
            )))
        }
    }
}

#[derive(Clone)]
pub struct SubagentTool {
    manager: Subagents,
    depth: usize,
    spec: ToolSpec,
}
#[derive(Clone)]
pub struct PromptTool {
    manager: Subagents,
    spec: ToolSpec,
}
#[derive(Clone)]
pub struct ForkTool {
    manager: Subagents,
    depth: usize,
    spec: ToolSpec,
}
#[derive(Clone)]
pub struct SubagentsTool {
    manager: Subagents,
    spec: ToolSpec,
}
type CancelBackground = Arc<dyn Fn(&str, bool) -> bool + Send + Sync>;

#[derive(Clone)]
pub struct CloseTool {
    manager: Subagents,
    cancel_background: CancelBackground,
    spec: ToolSpec,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubagentId {
    id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BackgroundCallId {
    call_id: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum CloseInput {
    Handle(SubagentValue),
    Id(SubagentId),
    BackgroundCall(BackgroundCallId),
}

impl CloseInput {
    fn target(self) -> (String, bool) {
        match self {
            Self::Handle(value) => (value.id, false),
            Self::Id(value) => (value.id, false),
            Self::BackgroundCall(value) => (value.call_id, true),
        }
    }
}

fn value_schema() -> serde_json::Value {
    Value::Object(Map::from_iter([
        ("type".into(), Value::from("object")),
        (
            "properties".into(),
            Value::Object(Map::from_iter([
                (
                    "id".into(),
                    Value::Object(Map::from_iter([("type".into(), Value::from("string"))])),
                ),
                (
                    "name".into(),
                    Value::Object(Map::from_iter([("type".into(), Value::from("string"))])),
                ),
                ("output".into(), Value::Object(Map::new())),
                (
                    "generation".into(),
                    Value::Object(Map::from_iter([
                        ("type".into(), Value::from("integer")),
                        ("minimum".into(), Value::from(1)),
                    ])),
                ),
                (
                    "updates".into(),
                    Value::Object(Map::from_iter([
                        ("type".into(), Value::from("object")),
                        (
                            "properties".into(),
                            Value::Object(Map::from_iter([
                                (
                                    "items".into(),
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
                                (
                                    "truncated".into(),
                                    Value::Object(Map::from_iter([(
                                        "type".into(),
                                        Value::from("boolean"),
                                    )])),
                                ),
                            ])),
                        ),
                        (
                            "required".into(),
                            Value::Array(vec![Value::from("items"), Value::from("truncated")]),
                        ),
                        ("additionalProperties".into(), Value::from(false)),
                    ])),
                ),
            ])),
        ),
        (
            "required".into(),
            Value::Array(vec![
                Value::from("id"),
                Value::from("output"),
                Value::from("generation"),
            ]),
        ),
        ("additionalProperties".into(), Value::from(false)),
    ]))
}
fn listing_schema() -> serde_json::Value {
    Value::Object(Map::from_iter([
        ("type".into(), Value::from("object")),
        (
            "properties".into(),
            Value::Object(Map::from_iter([
                (
                    "id".into(),
                    Value::Object(Map::from_iter([("type".into(), Value::from("string"))])),
                ),
                (
                    "name".into(),
                    Value::Object(Map::from_iter([("type".into(), Value::from("string"))])),
                ),
                (
                    "status".into(),
                    Value::Object(Map::from_iter([
                        ("type".into(), Value::from("string")),
                        (
                            "enum".into(),
                            Value::Array(vec![
                                Value::from("starting"),
                                Value::from("working"),
                                Value::from("idle"),
                            ]),
                        ),
                    ])),
                ),
                (
                    "generation".into(),
                    Value::Object(Map::from_iter([
                        ("type".into(), Value::from("integer")),
                        ("minimum".into(), Value::from(1)),
                    ])),
                ),
                (
                    "task".into(),
                    Value::Object(Map::from_iter([("type".into(), Value::from("string"))])),
                ),
            ])),
        ),
        (
            "required".into(),
            Value::Array(vec![
                Value::from("id"),
                Value::from("name"),
                Value::from("status"),
                Value::from("generation"),
                Value::from("task"),
            ]),
        ),
        ("additionalProperties".into(), Value::from(false)),
    ]))
}
fn continuation_schema() -> serde_json::Value {
    Value::Object(Map::from_iter([
        ("type".into(), Value::from("object")),
        (
            "properties".into(),
            Value::Object(Map::from_iter([
                (
                    "subagent".into(),
                    Value::Object(Map::from_iter([
                        (
                            "description".into(),
                            Value::from(
                                "The subagent as `{ id }`, its id string, or a subagent value returned for it.",
                            ),
                        ),
                        (
                            "anyOf".into(),
                            Value::Array(vec![
                                Value::Object(Map::from_iter([
                                    ("type".into(), Value::from("object")),
                                    (
                                        "properties".into(),
                                        Value::Object(Map::from_iter([(
                                            "id".into(),
                                            Value::Object(Map::from_iter([(
                                                "type".into(),
                                                Value::from("string"),
                                            )])),
                                        )])),
                                    ),
                                    ("required".into(), Value::from(vec!["id"])),
                                    ("additionalProperties".into(), Value::Bool(false)),
                                ])),
                                Value::Object(Map::from_iter([(
                                    "type".into(),
                                    Value::from("string"),
                                )])),
                                value_schema(),
                            ]),
                        ),
                    ])),
                ),
                ("prompt".into(), crate::acp_child::prompt::schema()),
                (
                    "output_schema".into(),
                    Value::Object(Map::from_iter([(
                        "oneOf".into(),
                        Value::Array(vec![
                            Value::Object(Map::from_iter([("type".into(), Value::from("object"))])),
                            Value::Object(Map::from_iter([(
                                "type".into(),
                                Value::from("boolean"),
                            )])),
                        ]),
                    )])),
                ),
            ])),
        ),
        (
            "required".into(),
            Value::Array(vec![Value::from("subagent"), Value::from("prompt")]),
        ),
        ("additionalProperties".into(), Value::from(false)),
    ]))
}
fn display_name_schema() -> serde_json::Value {
    Value::Object(Map::from_iter([
        ("type".into(), Value::from("string")),
        (
            "description".into(),
            Value::from(
                "Provide a concise role-oriented display name that is unique among live sibling subagents. Valid names are 1-32 bytes of printable ASCII. Kit allocates a unique fallback when the name is omitted or invalid.",
            ),
        ),
    ]))
}
fn id_schema() -> serde_json::Value {
    Value::Object(Map::from_iter([
        ("type".into(), Value::from("object")),
        (
            "properties".into(),
            Value::Object(Map::from_iter([(
                "id".into(),
                Value::Object(Map::from_iter([("type".into(), Value::from("string"))])),
            )])),
        ),
        ("required".into(), Value::Array(vec![Value::from("id")])),
        ("additionalProperties".into(), Value::from(false)),
    ]))
}
fn call_id_schema() -> serde_json::Value {
    Value::Object(Map::from_iter([
        ("type".into(), Value::from("object")),
        (
            "properties".into(),
            Value::Object(Map::from_iter([(
                "call_id".into(),
                Value::Object(Map::from_iter([("type".into(), Value::from("string"))])),
            )])),
        ),
        (
            "required".into(),
            Value::Array(vec![Value::from("call_id")]),
        ),
        ("additionalProperties".into(), Value::from(false)),
    ]))
}

impl SubagentTool {
    /// `forks` says whether the catalog also offers `fork`, which this text compares against.
    pub fn new(manager: Subagents, depth: usize, forks: bool) -> Self {
        let harnesses = manager.harness_references();
        let usage = if forks {
            FRESH_USAGE.to_owned()
        } else {
            format!("{FRESH_ONLY_USAGE} {DELEGATION_USAGE}")
        };
        let description = format!(
            "Start a subagent in a fresh conversation, optionally on a configured ACP harness or model, and return its reusable session value. Prefer a short role-oriented display name. {usage} Omit `harness` and `model` unless the user or active workflow explicitly supplies the exact override or a configured alias. Never choose an override based on your own model, provider, publisher, familiarity, cost, or perceived quality; advertised choices indicate availability, not preference."
        );
        let input_schema = Value::Object(Map::from_iter([
            ("type".into(), Value::from("object")),
            (
                "properties".into(),
                Value::Object(Map::from_iter([
                    ("prompt".into(), crate::acp_child::prompt::schema()),
                    ("name".into(), display_name_schema()),
                    (
                        "harness".into(),
                        Value::Object(Map::from_iter([
                            ("type".into(), Value::from("string")),
                            (
                                "enum".into(),
                                Value::Array(harnesses.into_iter().map(Value::from).collect()),
                            ),
                            (
                                "description".into(),
                                Value::from(
                                    "Override the user's configured harness preference with this value. Default to omitting it.",
                                ),
                            ),
                        ])),
                    ),
                    (
                        "model".into(),
                        Value::Object(Map::from_iter([
                            ("type".into(), Value::from("string")),
                            ("minLength".into(), Value::from(1)),
                            (
                                "description".into(),
                                Value::from(
                                    "Exact ACP model selection ID or configured alias explicitly requested by the user or active workflow. Applies only to this new session; default to omitting it.",
                                ),
                            ),
                        ])),
                    ),
                    (
                        "cwd".into(),
                        Value::Object(Map::from_iter([
                            ("type".into(), Value::from("string")),
                            ("minLength".into(), Value::from(1)),
                            (
                                "description".into(),
                                Value::from(
                                    "Working directory for the new subagent. Relative paths resolve from Kit's working directory.",
                                ),
                            ),
                        ])),
                    ),
                    (
                        "output_schema".into(),
                        Value::Object(Map::from_iter([(
                            "oneOf".into(),
                            Value::Array(vec![
                                Value::Object(Map::from_iter([(
                                    "type".into(),
                                    Value::from("object"),
                                )])),
                                Value::Object(Map::from_iter([(
                                    "type".into(),
                                    Value::from("boolean"),
                                )])),
                            ]),
                        )])),
                    ),
                ])),
            ),
            ("required".into(), Value::Array(vec![Value::from("prompt")])),
            ("additionalProperties".into(), Value::from(false)),
        ]));
        Self {
            manager,
            depth,
            spec: ToolSpec::new(ToolName::new("subagent"), description, input_schema)
                .with_output_schema(value_schema())
                .with_annotations(ToolAnnotations::new()),
        }
    }
}
impl PromptTool {
    pub fn new(manager: Subagents) -> Self {
        Self {
            manager,
            spec: ToolSpec::new(
                ToolName::new("prompt"),
                "Send a message to an existing subagent in a new turn and return its value. If the subagent is already working, wait for its current turn to end before starting the new one.",
                continuation_schema(),
            )
            .with_output_schema(value_schema())
            .with_annotations(ToolAnnotations::new()),
        }
    }
}
impl ForkTool {
    pub fn new(manager: Subagents, depth: usize) -> Self {
        let description = format!(
            "Start a subagent that works concurrently with you from a copy of an existing conversation, and return its reusable session value. The copied conversation depends on `subagent`: when omitted, it is your current conversation, including every message, tool call and tool result before this call; when given a prior subagent value, it is that subagent's completed session, which holds only what that subagent saw, not your conversation. Your prompt follows the copied conversation. Prefer a short role-oriented display name.\n\n{DELEGATION_USAGE}"
        );
        Self {
            manager,
            depth,
            spec: ToolSpec::new(
                ToolName::new("fork"),
                description,
                Value::Object(Map::from_iter([
                    ("type".into(), Value::from("object")),
                    (
                        "properties".into(),
                        Value::Object(Map::from_iter([
                            ("subagent".into(), {
                                let mut schema = value_schema();
                                if let Value::Object(schema) = &mut schema {
                                    schema.insert(
                                        "description".into(),
                                        Value::from(
                                            "Completed subagent session to copy. Omit to copy your current conversation.",
                                        ),
                                    );
                                }
                                schema
                            }),
                            ("prompt".into(), crate::acp_child::prompt::schema()),
                            ("name".into(), display_name_schema()),
                            (
                                "output_schema".into(),
                                Value::Object(Map::from_iter([(
                                    "oneOf".into(),
                                    Value::Array(vec![
                                        Value::Object(Map::from_iter([(
                                            "type".into(),
                                            Value::from("object"),
                                        )])),
                                        Value::Object(Map::from_iter([(
                                            "type".into(),
                                            Value::from("boolean"),
                                        )])),
                                    ]),
                                )])),
                            ),
                        ])),
                    ),
                    ("required".into(), Value::Array(vec![Value::from("prompt")])),
                    ("additionalProperties".into(), Value::from(false)),
                ])),
            )
            .with_output_schema(value_schema())
            .with_annotations(ToolAnnotations::new()),
        }
    }
}
impl SubagentsTool {
    pub fn new(manager: Subagents) -> Self {
        Self {
            manager,
            spec: ToolSpec::new(
                ToolName::new("subagents"),
                "List active subagent sessions owned by this parent, including sessions whose first prompt is still starting.",
                Value::Object(Map::from_iter([("type".into(), Value::from("object")), ("properties".into(), Value::Object(Map::new())), ("additionalProperties".into(), Value::from(false))])),
            )
            .with_output_schema(Value::Object(Map::from_iter([("type".into(), Value::from("array")), ("items".into(), listing_schema())])))
            .with_annotations(ToolAnnotations::new()),
        }
    }
}
impl CloseTool {
    pub fn new(
        manager: Subagents,
        cancel_background: impl Fn(&str, bool) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            manager,
            cancel_background: Arc::new(cancel_background),
            spec: ToolSpec::new(
                ToolName::new("close"),
                "Close an active subagent by its complete handle or `{ id }`, or cancel a background tool call with `{ call_id }`. Closed subagent handles become unusable and their capacity is released. Kit does not request transcript deletion. Transcript availability depends on the harness and its persistence settings. Closed handles are not restored on restart.",
                Value::Object(Map::from_iter([("oneOf".into(), Value::Array(vec![value_schema(), id_schema(), call_id_schema()]))])),
            )
            .with_output_schema(id_schema())
            .with_annotations(ToolAnnotations::new()),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    prompt: ChildPrompt,
    name: Option<String>,
    harness: Option<String>,
    model: Option<String>,
    cwd: Option<PathBuf>,
    #[serde(default, deserialize_with = "deserialize_output_schema")]
    output_schema: Option<Value>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Continuation {
    subagent: SubagentRef,
    prompt: ChildPrompt,
    #[serde(default, deserialize_with = "deserialize_output_schema")]
    output_schema: Option<Value>,
}
#[derive(Deserialize)]
#[serde(untagged)]
enum SubagentRef {
    Id(String),
    Value(SubagentValue),
    Handle { id: String },
}

impl SubagentRef {
    fn id(&self) -> &str {
        match self {
            Self::Id(id) | Self::Handle { id } => id,
            Self::Value(value) => &value.id,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ForkInput {
    subagent: Option<SubagentValue>,
    prompt: ChildPrompt,
    name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_output_schema")]
    output_schema: Option<Value>,
}

fn deserialize_output_schema<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    if value.is_null() {
        return Err(serde::de::Error::custom(
            "output_schema must be a JSON Schema object or boolean",
        ));
    }
    Ok(Some(value))
}
fn cancellation(context: &ToolContext<'_>) -> TurnCancellation {
    context
        .cancellation
        .as_ref()
        .map(|value| value.handle().checkpoint())
        .unwrap_or_default()
}
fn result(
    request: ToolRequest,
    value: Result<SubagentValue, ChildError>,
) -> Result<ToolResult, ToolError> {
    let value = value.map_err(|error| match error {
        ChildError::Cancelled | ChildError::TerminalCancelled => ToolError::Cancelled,
        ChildError::Failed(error)
        | ChildError::DeliveryUnknown(error)
        | ChildError::TerminalFailed(error) => ToolError::ExecutionFailed(error),
    })?;
    let serialized = serde_json::to_value(&value).map_err(|error| {
        ToolError::ExecutionFailed(format!("failed to serialize subagent value: {error}"))
    })?;
    if let Some(updates) = &value.updates {
        crate::protocols::acp::tool_projection::child::publish(
            &request,
            &updates.items,
            updates.truncated,
        );
    }
    Ok(ToolResult::new(ToolResultPart::success(
        request.call_id,
        ToolOutput::structured(serialized),
    )))
}

#[async_trait]
impl Tool for SubagentsTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        if request.input != Value::Object(Map::new()) {
            return Err(ToolError::InvalidInput(
                "subagents input must be an empty object".into(),
            ));
        }
        let values = self
            .manager
            .list(&cancellation(context))
            .await
            .map_err(|error| ToolError::ExecutionFailed(error.to_string()))?;
        let values = serde_json::to_value(values).map_err(|error| {
            ToolError::ExecutionFailed(format!("failed to serialize subagent listing: {error}"))
        })?;
        Ok(ToolResult::new(ToolResultPart::success(
            request.call_id,
            ToolOutput::structured(values),
        )))
    }
}

#[async_trait]
impl Tool for CloseTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let (id, background_call) = <CloseInput as serde::Deserialize>::deserialize(&request.input)
            .map_err(|error| ToolError::InvalidInput(error.to_string()))?
            .target();
        if !(self.cancel_background)(&id, background_call) {
            self.manager
                .close(&id, &cancellation(context))
                .await
                .map_err(|error| ToolError::ExecutionFailed(error.to_string()))?;
        }
        Ok(ToolResult::new(ToolResultPart::success(
            request.call_id,
            ToolOutput::structured(Value::Object(Map::from_iter([(
                "id".into(),
                Value::from(id),
            )]))),
        )))
    }
}

#[async_trait]
impl Tool for SubagentTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let input = <Input as serde::Deserialize>::deserialize(&request.input)
            .map_err(|e| ToolError::InvalidInput(e.to_string()))?;
        let contract = input.output_schema.map(OutputContract::new).transpose()?;
        let parent_event = crate::ahp::tool_event(&request);
        result(
            request,
            self.manager
                .create(
                    input.prompt,
                    CreateOptions {
                        discovery: None,
                        name: input.name,
                        harness: input.harness,
                        model: input.model,
                        cwd: input.cwd,
                        inherit: None,
                        parent_event,
                    },
                    self.depth,
                    cancellation(context),
                    contract.as_ref(),
                )
                .await,
        )
    }
}

#[async_trait]
impl Tool for PromptTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    async fn invoke(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let input = <Continuation as serde::Deserialize>::deserialize(&request.input)
            .map_err(|e| ToolError::InvalidInput(e.to_string()))?;
        let contract = input.output_schema.map(OutputContract::new).transpose()?;
        result(
            request,
            self.manager
                .deliver(
                    input.subagent.id(),
                    input.prompt,
                    cancellation(context),
                    contract.as_ref(),
                )
                .await,
        )
    }
}

#[async_trait]
impl Tool for ForkTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    async fn invoke(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let input = <ForkInput as serde::Deserialize>::deserialize(&request.input)
            .map_err(|e| ToolError::InvalidInput(e.to_string()))?;
        let contract = input.output_schema.map(OutputContract::new).transpose()?;
        let outcome = match input.subagent {
            Some(subagent) => {
                self.manager
                    .fork(
                        subagent,
                        input.prompt,
                        input.name,
                        self.depth,
                        cancellation(context),
                        contract.map(Arc::new),
                    )
                    .await
            }
            None => {
                let source = request.session_id.to_string();
                self.manager
                    .create(
                        input.prompt,
                        CreateOptions {
                            discovery: None,
                            name: input.name,
                            harness: None,
                            model: None,
                            cwd: None,
                            inherit: Some(source),
                            parent_event: None,
                        },
                        self.depth,
                        cancellation(context),
                        contract.as_ref(),
                    )
                    .await
            }
        };
        result(request, outcome)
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
#[path = "subagent/tests.rs"]
mod tests;

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod steer_tests {
    use super::*;
    use std::path::Path;

    fn manager_with_disconnected_session(
        root: &Path,
    ) -> (Subagents, Arc<AsyncMutex<State>>, SubagentValue) {
        let manager = Subagents::new(ChildConfig {
            root: root.to_path_buf(),
            additional_directories: Vec::new(),
            model: "test".into(),
            provider: Default::default(),
            reasoning_effort: None,
            openrouter_api_key: None,
            configured_mcp_config: None,
            configured_mcp_config_inherited: false,
            legacy_mcp_config: false,
            mcp_config: None,
            credential_storage: Default::default(),
            telemetry: Default::default(),
            harnesses: Default::default(),
            default_harness: crate::acp_child::BUILTIN_HARNESS.into(),
            parent_id: None,
            parent_name: None,
            tree_slots: None,
            inspection_only: false,
            prompt_cache_key: None,
            ahp_parent_event: None,
        });
        let state = Arc::new(AsyncMutex::new(State {
            name: "Scout".into(),
            status: SubagentStatus::Idle,
            task: "done".into(),
            generation: 1,
            handle_generation: 1,
            outcome: Some(GenerationOutcome::Success),
            created_at_unix_ms: 1,
            generation_started_at_unix_ms: 1,
            generation_finished_at_unix_ms: Some(2),
            output: Value::String("done".into()),
            updates: None,
            harness: crate::acp_child::BUILTIN_HARNESS.into(),
            vendor: events::HarnessVendor::Kit,
            model: None,
            kit: true,
            root: root.to_path_buf(),
            child: Some(ChildSession::disconnected_for_test()),
            recovery: None,
            forking: None,
            startup_reservation: Weak::new(),
            permit: Some(manager.acquire_permit().unwrap()),
            cache_key: None,
        }));
        manager.sessions.lock().unwrap().insert(
            "source".into(),
            SessionEntry {
                name: "Scout".into(),
                state: Arc::clone(&state),
            },
        );
        let prior = SubagentValue {
            id: "source".into(),
            name: Some("Scout".into()),
            output: Value::String("done".into()),
            generation: 1,
            updates: None,
        };
        (manager, state, prior)
    }

    #[test]
    fn prompt_accepts_an_id_or_a_subagent_value() {
        let (manager, _, _) = manager_with_disconnected_session(Path::new("."));
        let tool = PromptTool::new(manager);
        let validator = jsonschema::validator_for(&tool.spec.input_schema).unwrap();
        for input in [
            json!({"subagent": {"id": "source"}, "prompt": "focus on tests"}),
            json!({"subagent": "source", "prompt": "focus on tests"}),
            json!({"subagent": {"id": "source", "output": null, "generation": 1}, "prompt": "go"}),
            json!({"subagent": "source", "prompt": [{"type": "text", "text": "focus on tests"}]}),
        ] {
            assert!(validator.is_valid(&input), "{input}");
            let parsed = serde_json::from_value::<Continuation>(input).unwrap();
            assert_eq!(parsed.subagent.id(), "source");
        }
        for input in [
            json!({"prompt": "missing subagent"}),
            json!({"subagent": "source"}),
            json!({"subagent": 1, "prompt": "work"}),
            json!({"subagent": "source", "prompt": null}),
        ] {
            assert!(!validator.is_valid(&input), "{input}");
        }
    }

    #[tokio::test]
    async fn successful_steer_preserves_working_turn_and_reusable_session() {
        use std::time::Duration;

        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::tempdir().unwrap();
            let release = root.path().join("release");
            let request_log = root.path().join("requests");
            let mut config = manager_with_disconnected_session(root.path())
                .0
                .child_config();
            config.default_harness = "acp.mock".into();
            config.harnesses =
                crate::acp_child::AcpHarnesses::new(std::collections::BTreeMap::from([(
                    "mock".into(),
                    crate::acp_child::AcpHarnessProfile {
                        command: "python3".into(),
                        args: vec![
                            format!("{}/fixtures/mock-acp-v2.py", crate::REPO_ROOT),
                            "--steer".into(),
                            format!("--prompt-release={}", release.display()),
                            format!("--request-log={}", request_log.display()),
                        ],
                        permissions: Default::default(),
                    },
                )]))
                .unwrap();
            let manager = Subagents::new(config);
            let turn_manager = manager.clone();
            let turn = tokio::spawn(async move {
                turn_manager
                    .create(
                        "original turn".into(),
                        CreateOptions::default(),
                        0,
                        TurnCancellation::default(),
                        None,
                    )
                    .await
            });
            // Synchronize with the real protocol boundary, not a sleep that
            // assumes startup or the foreground prompt has finished dispatching.
            loop {
                let log = std::fs::read_to_string(&request_log).unwrap_or_default();
                if log
                    .lines()
                    .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                    .any(|request| request["method"] == "session/prompt")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let listing = manager.list(&TurnCancellation::default()).await.unwrap();
            assert_eq!(listing.len(), 1);
            let id = &listing[0].id;
            assert_eq!(listing[0].status, SubagentStatus::Working);
            let state = Arc::clone(&manager.sessions.lock().unwrap().get(id).unwrap().state);
            let before = {
                let locked = state.lock().await;
                (
                    locked.generation,
                    locked.handle_generation,
                    locked.output.clone(),
                    locked
                        .permit
                        .as_ref()
                        .unwrap()
                        .reservation
                        ._local
                        .num_permits(),
                )
            };
            let capacity = manager.capacity.available_permits();
            let receipt = manager
                .steer_generation(id, Some(before.0), "original turn".into())
                .await
                .unwrap();
            assert_eq!(receipt["messageId"], "steered-1");
            assert!(
                !turn.is_finished(),
                "a steer receipt is not turn completion"
            );
            {
                let locked = state.lock().await;
                assert_eq!(locked.status, SubagentStatus::Working);
                assert_eq!(locked.generation, before.0);
                assert_eq!(locked.handle_generation, before.1);
                assert_eq!(locked.output, before.2);
                assert_eq!(
                    locked
                        .permit
                        .as_ref()
                        .unwrap()
                        .reservation
                        ._local
                        .num_permits(),
                    before.3
                );
                assert_eq!(manager.capacity.available_permits(), capacity);
                assert!(locked.outcome.is_none());
                assert!(locked.generation_finished_at_unix_ms.is_none());
            }
            std::fs::write(&release, b"release").unwrap();
            let completed = turn.await.unwrap().unwrap();
            assert_eq!(completed.id, *id);
            assert_eq!(completed.output, json!("original turn"));
            assert_eq!(completed.generation, before.0);
            {
                let locked = state.lock().await;
                assert_eq!(locked.status, SubagentStatus::Idle);
                assert_eq!(locked.handle_generation, completed.generation);
                assert_eq!(locked.output, completed.output);
                assert_eq!(locked.outcome, Some(GenerationOutcome::Success));
                assert!(locked.permit.is_some());
            }
            let continued = manager
                .deliver(id, "next turn".into(), TurnCancellation::default(), None)
                .await
                .unwrap();
            assert_eq!(continued.id, *id);
            assert_eq!(continued.generation, before.0 + 1);
            assert_eq!(continued.output, json!("next turn"));
            assert_eq!(state.lock().await.status, SubagentStatus::Idle);
            let mut stream_rx = manager.subscribe_updates("parent".into(), true);
            let mut history = Vec::new();
            while let Ok((_, update)) = stream_rx.try_recv() {
                history.push(update);
            }
            let directed_texts: Vec<_> = history
                .iter()
                .filter(|update| {
                    update["sessionUpdate"] == "session_message"
                        && update["recipientSessionId"] == id.as_str()
                })
                .filter_map(|update| update["content"].as_array())
                .flatten()
                .filter_map(|content| content["text"].as_str())
                .collect();
            assert!(directed_texts.contains(&"original turn"));
            assert!(directed_texts.contains(&"next turn"));
            crate::protocols::acp::test_support::assert_stream_route(manager.clone(), id.clone())
                .await;
            manager
                .close(id, &TurnCancellation::default())
                .await
                .unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn failed_first_turn_keeps_a_live_subagent_promptable() {
        use std::time::Duration;

        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::tempdir().unwrap();
            let mut config = manager_with_disconnected_session(root.path())
                .0
                .child_config();
            config.default_harness = "acp.mock".into();
            config.harnesses =
                crate::acp_child::AcpHarnesses::new(std::collections::BTreeMap::from([(
                    "mock".into(),
                    crate::acp_child::AcpHarnessProfile {
                        command: "python3".into(),
                        args: vec![format!("{}/fixtures/mock-acp-v2.py", crate::REPO_ROOT)],
                        permissions: Default::default(),
                    },
                )]))
                .unwrap();
            let manager = Subagents::new(config);
            let error = manager
                .create(
                    "MOCK_TURN_ERROR".into(),
                    CreateOptions {
                        name: Some("worker".into()),
                        ..Default::default()
                    },
                    0,
                    TurnCancellation::default(),
                    None,
                )
                .await
                .unwrap_err()
                .to_string();
            let listing = manager.list(&TurnCancellation::default()).await.unwrap();
            assert_eq!(listing.len(), 1);
            let id = listing[0].id.clone();
            assert_eq!(listing[0].status, SubagentStatus::Idle);
            assert!(error.contains(&format!("{id:?} (worker)")), "{error}");
            assert!(error.contains("nested agent turn failed"), "{error}");
            assert!(
                error.contains(&format!("prompt({{subagent: {{id: {id:?}}}")),
                "{error}"
            );

            let continued = manager
                .deliver(&id, "continue".into(), TurnCancellation::default(), None)
                .await
                .unwrap();
            assert_eq!(continued.id, id);
            assert_eq!(continued.output, json!("continue"));
            assert_eq!(continued.generation, 2);
            manager
                .close(&id, &TurnCancellation::default())
                .await
                .unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn result_bearing_prompt_waits_for_its_own_turn_even_with_steering() {
        use std::time::Duration;

        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::tempdir().unwrap();
            let release = root.path().join("release");
            let steer_ack = root.path().join("steer-ack");
            let request_log = root.path().join("requests");
            let mut config = manager_with_disconnected_session(root.path())
                .0
                .child_config();
            config.default_harness = "acp.mock".into();
            config.harnesses =
                crate::acp_child::AcpHarnesses::new(std::collections::BTreeMap::from([(
                    "mock".into(),
                    crate::acp_child::AcpHarnessProfile {
                        command: "python3".into(),
                        args: vec![
                            format!("{}/fixtures/mock-acp-v2.py", crate::REPO_ROOT),
                            "--steer".into(),
                            format!("--prompt-release={}", release.display()),
                            format!("--steer-ack-release={}", steer_ack.display()),
                            format!("--request-log={}", request_log.display()),
                        ],
                        permissions: Default::default(),
                    },
                )]))
                .unwrap();
            let manager = Subagents::new(config);
            let turn = {
                let manager = manager.clone();
                tokio::spawn(async move {
                    manager
                        .create(
                            "first".into(),
                            CreateOptions::default(),
                            0,
                            TurnCancellation::default(),
                            None,
                        )
                        .await
                })
            };
            while !std::fs::read_to_string(&request_log)
                .unwrap_or_default()
                .contains("session/prompt")
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let id = manager.list(&TurnCancellation::default()).await.unwrap()[0]
                .id
                .clone();
            let cancellation = TurnCancellation::default();
            let delivery = manager.deliver(&id, "second".into(), cancellation, None);
            tokio::pin!(delivery);
            assert!(futures_util::poll!(&mut delivery).is_pending());
            // A rejected explicit steer is a round-trip barrier: any steer sent
            // by the preceding poll reached the mock while the first turn was active.
            assert!(
                manager
                    .steer_generation(&id, None, "MOCK_REJECT_STEER".into())
                    .await
                    .is_err()
            );
            assert!(
                std::fs::read_to_string(&request_log)
                    .unwrap()
                    .lines()
                    .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                    .any(|request| request["method"] == "session/prompt"
                        && request["text"] == "MOCK_REJECT_STEER"
                        && request["delivery"] == "steer")
            );
            std::fs::write(&release, b"release").unwrap();
            assert_eq!(turn.await.unwrap().unwrap().output, json!("first"));
            // An incorrectly submitted steer would now acknowledge insertion only
            // after the first generation has finished.
            std::fs::write(&steer_ack, b"release").unwrap();
            let delivered = delivery.await.unwrap();
            assert_eq!(delivered.output, json!("second"));
            assert_eq!(delivered.generation, 2);
            let second_requests: Vec<Value> = std::fs::read_to_string(&request_log)
                .unwrap()
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .filter(|request| {
                    request["method"] == "session/prompt" && request["text"] == "second"
                })
                .collect();
            assert_eq!(second_requests.len(), 1);
            assert!(second_requests[0].get("delivery").is_none());
            manager
                .close(&id, &TurnCancellation::default())
                .await
                .unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn releasing_a_fork_reservation_wakes_delivery_waiters() {
        let (manager, state, _) = manager_with_disconnected_session(Path::new("."));
        state.lock().await.forking = Some("branch".into());
        let changed = manager.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        manager.finish_forking(&state, "branch").await;
        tokio::time::timeout(std::time::Duration::from_secs(1), changed)
            .await
            .expect("waiters were not woken");
    }

    #[tokio::test]
    async fn busy_admission_yields_the_prompt_instead_of_failing() {
        let (manager, state, prior) = manager_with_disconnected_session(Path::new("."));
        let cancellation = TurnCancellation::default();
        let prompt: ChildPrompt = "queued".into();
        for (status, forking, generation) in [
            (SubagentStatus::Working, None, prior.generation),
            (SubagentStatus::Starting, None, prior.generation),
            (SubagentStatus::Idle, Some("fork"), prior.generation),
            (SubagentStatus::Idle, None, prior.generation + 1),
        ] {
            {
                let mut locked = state.lock().await;
                locked.status = status;
                locked.forking = forking.map(str::to_owned);
                locked.handle_generation = generation;
            }
            assert!(
                manager
                    .admit(&prior, &prompt, &cancellation, true)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                manager
                    .admit(&prior, &prompt, &cancellation, false)
                    .await
                    .is_err()
            );
            let locked = state.lock().await;
            assert_eq!(locked.status, status);
            assert_eq!(locked.generation, prior.generation);
        }
    }

    #[tokio::test]
    async fn concurrent_prompts_to_an_idle_subagent_run_one_after_another() {
        use std::time::Duration;

        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::tempdir().unwrap();
            let mut config = manager_with_disconnected_session(root.path())
                .0
                .child_config();
            config.default_harness = "acp.mock".into();
            config.harnesses =
                crate::acp_child::AcpHarnesses::new(std::collections::BTreeMap::from([(
                    "mock".into(),
                    crate::acp_child::AcpHarnessProfile {
                        command: "python3".into(),
                        args: vec![format!("{}/fixtures/mock-acp-v2.py", crate::REPO_ROOT)],
                        permissions: Default::default(),
                    },
                )]))
                .unwrap();
            let manager = Subagents::new(config);
            let first = manager
                .create(
                    "first".into(),
                    CreateOptions::default(),
                    0,
                    TurnCancellation::default(),
                    None,
                )
                .await
                .unwrap();
            let deliveries = ["a", "b"].map(|text| {
                let manager = manager.clone();
                let id = first.id.clone();
                tokio::spawn(async move {
                    manager
                        .deliver(&id, text.into(), TurnCancellation::default(), None)
                        .await
                })
            });
            let mut results = Vec::new();
            for delivery in deliveries {
                let value = delivery.await.unwrap().unwrap();
                results.push((value.generation, value.output));
            }
            results.sort_by_key(|(generation, _)| *generation);
            let generations = results
                .iter()
                .map(|(generation, _)| *generation)
                .collect::<Vec<_>>();
            assert_eq!(generations, vec![2, 3]);
            let mut outputs = results
                .into_iter()
                .map(|(_, output)| output)
                .collect::<Vec<_>>();
            outputs.sort_by_key(|output| output.to_string());
            assert_eq!(outputs, vec![json!("a"), json!("b")]);
            manager
                .close(&first.id, &TurnCancellation::default())
                .await
                .unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn steer_rejects_ineligible_sessions_without_changing_lifecycle() {
        let (manager, state, prior) = manager_with_disconnected_session(Path::new("."));
        for (status, forking, expected) in [
            (SubagentStatus::Starting, None, "still starting"),
            (SubagentStatus::Idle, None, "requires a working"),
            (SubagentStatus::Removed, None, "retired"),
            (SubagentStatus::Idle, Some("fork"), "being forked"),
            (SubagentStatus::Working, Some("fork"), "being forked"),
        ] {
            {
                let mut locked = state.lock().await;
                locked.status = status;
                locked.forking = forking.map(str::to_owned);
            }
            let error = manager
                .steer_generation(&prior.id, None, "guidance".into())
                .await
                .unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
            let locked = state.lock().await;
            assert_eq!(locked.status, status);
            assert_eq!(locked.forking.as_deref(), forking);
            assert_eq!(locked.generation, prior.generation);
            assert_eq!(locked.handle_generation, prior.generation);
            assert_eq!(locked.output, prior.output);
            assert!(locked.child.is_some());
            assert!(locked.permit.is_some());
        }
        assert!(
            manager
                .steer_generation("unknown", None, "guidance".into())
                .await
                .unwrap_err()
                .to_string()
                .contains("unknown subagent session")
        );
        assert!(manager.sessions.lock().unwrap().contains_key(&prior.id));
    }
}
