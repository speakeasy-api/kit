//! Agent Hooks Protocol integration at Kit's native lifecycle seams.
pub mod auth;
mod failures;
mod injection;
pub(crate) mod messages;
mod model;
mod prompt;
mod tool;
mod turn;
mod usage;

use self::failures::{DispatchError, Disposition};
use std::path::Path;
use std::sync::Arc;

use agenthooksprotocol::capability::{self, HostCapabilities, Modify};
use agenthooksprotocol::client::{HookError, ProtocolOutcome, SettledCandidate};
use agenthooksprotocol::generated::{Effect, Event, Presence};
use agenthooksprotocol::hooks::{EventOutcome, HooksOptions};
use agenthooksprotocol::inputs::{
    ContextCompactAfterInput, ContextCompactBeforeInput, MessageInput, PartInput, SessionEndInput,
    SessionStartInput,
};
use agenthooksprotocol::{
    Attachment, CanonicalMessageRole, ContextCompactAfterInputRemovedItem,
    ContextCompactBeforeInputTrigger, EventType, ExecutionEventExecution,
    ExecutionEventExecutionExecuted, Harness, Registration, Session, SessionEndInputOutcome,
    SessionStartInputResumedFrom, SessionStartInputTrigger, TextBodyPart, TextPart, TextParts,
};
use agentkit_core::{FinishReason, Item, ItemKind, Part, ToolOutput, TurnCancellation};
use agentkit_loop::LoopError;

pub(crate) use model::{HookedAdapter, HookedSession, take_admitted_prompt};
pub(crate) use prompt::{PromptHook, PromptHookBuilder, PromptRecord};
pub(crate) use tool::hooked_tools;
pub(crate) use turn::TurnHook;

const SOURCE: &str = "urn:dev:kit:harness";
const CONFIG_FILE: &str = "hooks.json";
/// Tool request metadata naming the call's `tool.before` event, for a tool
/// that starts another session under it (a subagent).
const TOOL_EVENT_METADATA: &str = "kit/ahp/toolBeforeEventId";

/// A source-unique event id Kit chooses itself, so it is known before the
/// event is dispatched.
fn event_id() -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    let next = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("ahp-{}-{nanos}-kit-{next}", std::process::id())
}

/// The `tool.before` event of a hooked tool call, if hooks saw it.
pub(crate) fn tool_event(request: &agentkit_tools_core::ToolRequest) -> Option<String> {
    request
        .metadata
        .get(TOOL_EVENT_METADATA)
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

struct SessionStartEntry {
    generation: u64,
    result: tokio::sync::watch::Receiver<Option<Result<(), String>>>,
    abort: tokio::task::AbortHandle,
}

pub(crate) struct SessionStartGuard {
    session: String,
    generation: u64,
    entries: Arc<std::sync::Mutex<std::collections::HashMap<String, SessionStartEntry>>>,
}

impl Drop for SessionStartGuard {
    fn drop(&mut self) {
        let removed = self.entries.lock().ok().and_then(|mut map| {
            if map
                .get(&self.session)
                .is_some_and(|entry| entry.generation == self.generation)
            {
                map.remove(&self.session)
            } else {
                None
            }
        });
        if let Some(entry) = removed {
            entry.abort.abort();
        }
    }
}

/// Registered hook backends with the event grants Kit implements.
pub struct Hooks {
    sdk: Arc<agenthooksprotocol::Hooks>,
    preparations: Arc<auth::Preparations>,
    injections: injection::Injections,
    messages: messages::Routes,
    turn_events: turn::TurnQueues,
    session_starts: Arc<std::sync::Mutex<std::collections::HashMap<String, SessionStartEntry>>>,
    root: Option<std::path::PathBuf>,
}

impl Hooks {
    /// Compaction hooks have observable effects and cannot run speculatively.
    pub(crate) async fn intercepts_compaction(&self) -> Result<bool, String> {
        self.sdk
            .initialize()
            .await
            .map_err(|error| error.to_string())?;
        Ok(self.sdk.subscribes(EventType::ContextCompactBefore)
            || self.sdk.subscribes(EventType::ContextCompactAfter))
    }

    fn intercepts_model_response(&self) -> bool {
        self.sdk.intercepts(EventType::ModelResponseAfter)
    }

    /// Loads `~/.agents/hooks.json`, then `<root>/.agents/hooks.json`. Project
    /// hooks replace global hooks with the same id. Invalid files are skipped.
    pub(crate) fn load(
        root: &Path,
        credential_storage: &crate::credentials::CredentialStorage,
    ) -> Option<Arc<Self>> {
        let (registration, owners) = load_registration(root)?;
        auth::warn_unsupported_interactive_upload_bindings(&registration);
        let interactive_ids = auth::interactive_login_backend_ids(&registration);
        let preparations = Arc::new(auth::Preparations::new(
            credential_storage,
            &owners,
            &interactive_ids,
        ));
        match options_with_interactive_ids(
            credential_storage,
            interactive_ids,
            owners,
            preparations.clone(),
        )
        .and_then(|options| Self::new(registration, options))
        {
            Ok(mut hooks) => {
                hooks.root = Some(root.to_path_buf());
                hooks.preparations = preparations;
                Some(Arc::new(hooks))
            }
            Err(error) => {
                eprintln!("kit: agent hooks disabled: {error}");
                None
            }
        }
    }

    fn new(registration: Registration, options: HooksOptions) -> Result<Self, String> {
        let sdk = agenthooksprotocol::Hooks::new(registration, options)
            .map_err(|error| error.to_string())?;
        Ok(Self {
            sdk: Arc::new(sdk),
            preparations: Arc::default(),
            injections: injection::Injections::default(),
            messages: messages::Routes::default(),
            turn_events: turn::TurnQueues::default(),
            session_starts: Arc::default(),
            root: None,
        })
    }

    /// Snapshot immutable workspace context; session identity always comes from the caller.
    fn session(&self, id: &str) -> Box<Session> {
        self.preparations.observe();
        let mut session = Session::new(id);
        if self.injections.is_child(id) {
            session.agent = Presence::Present(agenthooksprotocol::SessionAgent::new(id));
        }
        if let Some(root) = &self.root {
            let root = root.to_string_lossy().into_owned();
            session.cwd = Presence::Present(root.clone());
            session.workspace_roots = Presence::Present(vec![root]);
        }
        Box::new(session)
    }

    fn settle(
        &self,
        event: EventType,
        result: Result<EventOutcome, DispatchError>,
        session: &str,
        disposition: Disposition,
    ) -> Result<EventOutcome, LoopError> {
        let (outcome, _) = self
            .messages
            .settle_event(session, event, result, disposition)?;
        self.deliver_messages(session, &outcome.outcome.messages);
        Ok(outcome)
    }

    fn open_session_start(
        &self,
        session: &str,
        child: bool,
    ) -> Result<injection::SessionLease, String> {
        self.injections.open(session, child)
    }

    fn spawn_session_start(
        self: &Arc<Self>,
        session: String,
        trigger: SessionStartInputTrigger,
        model: Option<String>,
        child: bool,
        resumed_from: Option<String>,
        parent_event: Option<String>,
    ) -> Result<(injection::SessionLease, SessionStartGuard), String> {
        static NEXT_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let lease = self.open_session_start(&session, child)?;
        let producer = self.injections.producer(&session);
        let generation = NEXT_GENERATION.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (tx, rx) = tokio::sync::watch::channel(None);
        let (registered_tx, registered_rx) = tokio::sync::oneshot::channel::<()>();
        let hooks = Arc::clone(self);
        let task_session = session.clone();
        let handle = tokio::spawn(async move {
            if registered_rx.await.is_err() {
                return;
            }
            let result = hooks
                .dispatch_session_start_with_producer(
                    &task_session,
                    generation,
                    producer,
                    trigger,
                    model.as_deref(),
                    resumed_from.as_deref(),
                    parent_event.as_deref(),
                )
                .await;
            let _ = tx.send(Some(result));
        });
        let entry = SessionStartEntry {
            generation,
            result: rx,
            abort: handle.abort_handle(),
        };
        let retired = self
            .session_starts
            .lock()
            .map_err(|_| "hook session start registry is poisoned".to_string())?
            .insert(session.clone(), entry);
        let _ = registered_tx.send(());
        if let Some(old) = retired {
            old.abort.abort();
        }
        let guard = SessionStartGuard {
            session,
            generation,
            entries: Arc::clone(&self.session_starts),
        };
        Ok((lease, guard))
    }

    pub(crate) async fn wait_session_start(&self, session: &str) -> Result<(), String> {
        let rx = self
            .session_starts
            .lock()
            .map_err(|_| "hook session start registry is poisoned".to_string())?
            .get(session)
            .map(|entry| entry.result.clone());
        let Some(mut rx) = rx else {
            return Ok(());
        };
        let settled = rx
            .wait_for(|value| value.is_some())
            .await
            .map_err(|_| "session.start hook task terminated unexpectedly".to_string())?;
        settled
            .as_ref()
            .cloned()
            .unwrap_or_else(|| Err("session.start hook result missing".to_string()))
    }

    fn is_current_session_start(&self, session: &str, generation: u64) -> bool {
        self.session_starts.lock().ok().is_some_and(|map| {
            map.get(session)
                .is_some_and(|entry| entry.generation == generation)
        })
    }

    async fn start_event(
        &self,
        session: &str,
        trigger: SessionStartInputTrigger,
        model: Option<&str>,
        resumed_from: Option<&str>,
        parent_event: Option<&str>,
    ) -> Result<EventOutcome, DispatchError> {
        // The SDK otherwise reports this local validation error as a transport failure.
        if trigger == SessionStartInputTrigger::Fork && resumed_from.is_none() {
            return Err(DispatchError::MissingForkSource);
        }
        let mut input = SessionStartInput::new(
            Vec::new(),
            "allow-all".into(),
            self.session(session),
            trigger,
        );
        if let Some(model) = model {
            input.session.model = Presence::Present(model.to_owned());
        }
        if let Some(source) = resumed_from {
            input.resumed_from = Some(SessionStartInputResumedFrom::new(source));
        }
        // A subagent's session names the parent's tool call that started it.
        input.parent_event_id = parent_event.map(str::to_owned);
        dispatch(self.sdk.session_start(input), None).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_session_start_with_producer(
        &self,
        session: &str,
        generation: u64,
        producer: Option<injection::Producer>,
        trigger: SessionStartInputTrigger,
        model: Option<&str>,
        resumed_from: Option<&str>,
        parent_event: Option<&str>,
    ) -> Result<(), String> {
        let result = self
            .start_event(session, trigger, model, resumed_from, parent_event)
            .await;
        if !self.is_current_session_start(session, generation) {
            return Ok(());
        }
        let outcome = self
            .settle(
                EventType::SessionStart,
                result,
                session,
                Disposition::Blocking,
            )
            .map_err(failure_message)?;
        enqueue_injections(producer.as_ref(), &outcome.outcome).inspect_err(|reason| {
            self.messages.invalid_effect(
                session,
                EventType::SessionStart,
                reason,
                Disposition::Blocking,
            );
        })
    }

    async fn dispatch_session_start(
        &self,
        session: &str,
        trigger: SessionStartInputTrigger,
        model: Option<&str>,
        resumed_from: Option<&str>,
        parent_event: Option<&str>,
    ) -> Result<(), String> {
        let producer = self.injections.producer(session);
        let result = self
            .start_event(session, trigger, model, resumed_from, parent_event)
            .await;
        let outcome = self
            .settle(
                EventType::SessionStart,
                result,
                session,
                Disposition::Blocking,
            )
            .map_err(failure_message)?;
        enqueue_injections(producer.as_ref(), &outcome.outcome).inspect_err(|reason| {
            self.messages.invalid_effect(
                session,
                EventType::SessionStart,
                reason,
                Disposition::Blocking,
            );
        })
    }

    async fn session_start(
        &self,
        session: &str,
        trigger: SessionStartInputTrigger,
        model: Option<&str>,
        child: bool,
        resumed_from: Option<&str>,
        parent_event: Option<&str>,
    ) -> Result<injection::SessionLease, String> {
        let lease = self.open_session_start(session, child)?;
        self.dispatch_session_start(session, trigger, model, resumed_from, parent_event)
            .await?;
        Ok(lease)
    }

    pub(crate) async fn session_end(&self, session: &str, outcome: SessionEndInputOutcome) {
        // Cancel any still-pending background session.start before teardown so
        // session.end never races an in-flight startup or leaks late effects.
        let pending = self
            .session_starts
            .lock()
            .ok()
            .and_then(|mut map| map.remove(session));
        if let Some(entry) = pending {
            entry.abort.abort();
        }
        if let Err(error) = self.injections.close(session) {
            tracing::warn!(%error, "could not close hook injection session");
        }
        self.drain_turn_events(session).await;
        self.forget_turn_events(session);
        let disposition = if outcome == SessionEndInputOutcome::Cancelled {
            Disposition::Cancelled
        } else {
            Disposition::NonBlocking
        };
        let reason = outcome.as_str().to_owned();
        let input = SessionEndInput::new(outcome, reason, self.session(session));
        let _ = self.settle(
            EventType::SessionEnd,
            dispatch(self.sdk.session_end(input), None).await,
            session,
            disposition,
        );
    }

    /// Runs `context.compact.before`; a hook may supply the summary or replace
    /// the summarizer instructions.
    pub(crate) async fn compact_before(
        &self,
        session: &str,
        items: &[Arc<Item>],
        manual: bool,
        instructions: &str,
        cancellation: Option<&TurnCancellation>,
    ) -> Option<Compaction> {
        if self.wait_session_start(session).await.is_err() {
            return None;
        }
        let producer = self.injections.producer(session);
        let trigger = if manual {
            ContextCompactBeforeInputTrigger::Manual
        } else {
            ContextCompactBeforeInputTrigger::Auto
        };
        let mut input = ContextCompactBeforeInput::new(Vec::new(), trigger);
        input.session = Some(self.session(session));
        input.instructions = Some(Box::new(text_parts("instructions", instructions)));
        let boundary = self
            .sdk
            .context_compact_before(input.with_sources().with_items(messages(items)));
        let result = dispatch(boundary, cancellation).await;
        let outcome = match self.settle(
            EventType::ContextCompactBefore,
            result,
            session,
            Disposition::Blocking,
        ) {
            Ok(outcome) => outcome,
            Err(error) => return Some(Compaction::Denied(failure_message(error))),
        };
        if outcome.outcome.is_denied() {
            return Some(Compaction::Denied(denial(&outcome.outcome)));
        }
        if let Err(error) = enqueue_injections(producer.as_ref(), &outcome.outcome) {
            self.messages.invalid_effect(
                session,
                EventType::ContextCompactBefore,
                &error,
                Disposition::Blocking,
            );
            return Some(Compaction::Denied(error));
        }
        if let Some(SettledCandidate::Summary(summary)) = outcome.outcome.candidate() {
            return Some(Compaction::Summary(parts_text(summary)));
        }
        match outcome.event {
            Event::ContextCompactBefore(event) => match &event.0.instructions {
                Presence::Present(edited) if parts_text(edited) != instructions => {
                    Some(Compaction::Instructions(parts_text(edited)))
                }
                _ => None,
            },
            _ => None,
        }
    }

    /// Runs `context.compact.after`; a hook may replace the summary before it
    /// is installed.
    pub(crate) async fn compact_after(
        &self,
        session: &str,
        items: &[Arc<Item>],
        summary: String,
        supplied: bool,
    ) -> String {
        let removed = items
            .iter()
            .enumerate()
            .map(|(index, item)| ContextCompactAfterInputRemovedItem::new(item_id(item, index)))
            .collect();
        let mut input = ContextCompactAfterInput::new(
            Box::new(ExecutionEventExecution::Executed(
                ExecutionEventExecutionExecuted::new(),
            )),
            removed,
            Box::new(text_parts("summary", &summary)),
        );
        input.session = Some(self.session(session));
        if supplied {
            input.execution = Box::new(ExecutionEventExecution::SkippedSuppliedResult(
                agenthooksprotocol::ExecutionEventExecutionSkippedSuppliedResult::new(),
            ));
        }
        match self
            .settle(
                EventType::ContextCompactAfter,
                dispatch(self.sdk.context_compact_after(input), None).await,
                session,
                Disposition::NonBlocking,
            )
            .map(|outcome| outcome.event)
        {
            Ok(Event::ContextCompactAfter(event)) => parts_text(&event.0.summary),
            _ => summary,
        }
    }
}

pub(crate) fn session_outcome<T>(result: &Result<T, LoopError>) -> SessionEndInputOutcome {
    match result {
        Ok(_) => SessionEndInputOutcome::Completed,
        Err(LoopError::Cancelled) => SessionEndInputOutcome::Cancelled,
        Err(_) => SessionEndInputOutcome::Error,
    }
}

pub(crate) enum Compaction {
    Denied(String),
    Summary(String),
    Instructions(String),
}

#[cfg(test)]
fn options(
    credential_storage: &crate::credentials::CredentialStorage,
) -> Result<HooksOptions, String> {
    options_with_interactive_ids(
        credential_storage,
        std::collections::HashSet::new(),
        Default::default(),
        Arc::default(),
    )
}

fn options_with_interactive_ids(
    credential_storage: &crate::credentials::CredentialStorage,
    interactive_login_ids: std::collections::HashSet<String>,
    owners: RegistrationOwners,
    preparations: Arc<auth::Preparations>,
) -> Result<HooksOptions, String> {
    let capabilities = HostCapabilities {
        session_start: Some(
            capability::session_start()
                .message()
                .observe()
                .inject_context(capability::InjectContext::Now),
        ),
        session_end: Some(capability::session_end().observe()),
        turn_start: Some(
            capability::turn_start()
                .message()
                .observe()
                .deny()
                .modify_prompt(Modify::Replace)
                .inject_context(capability::InjectContext::Now),
        ),
        turn_end: Some(capability::turn_end().observe()),
        user_message_inbound: Some(
            capability::user_message_inbound()
                .message()
                .observe()
                .deny()
                .modify_prompt(Modify::Replace),
        ),
        model_request_before: Some(
            capability::model_request_before()
                .message()
                .observe()
                .deny()
                .return_result()
                .modify_request(Modify::Replace)
                .inject_context(capability::InjectContext::Now),
        ),
        model_response_after: Some(
            capability::model_response_after()
                .message()
                .observe()
                .modify_response(Modify::Replace)
                .flow(capability::ModelResponseAfterFlow::Stop),
        ),
        model_error: Some(capability::model_error().observe()),
        tool_before: Some(
            capability::tool_before()
                .message()
                .observe()
                .allow()
                .deny()
                .return_result()
                .modify_input(Modify::ReplaceAndMerge)
                .inject_context(capability::InjectContext::Now),
        ),
        tool_after: Some(
            capability::tool_after()
                .message()
                .observe()
                .modify_output(Modify::Replace)
                .inject_context(capability::InjectContext::Now)
                .flow(capability::Flow::Stop),
        ),
        context_compact_before: Some(
            capability::context_compact_before()
                .message()
                .observe()
                .deny()
                .return_result()
                .modify_instructions(Modify::Replace)
                .inject_context(capability::InjectContext::Now),
        ),
        context_compact_after: Some(
            capability::context_compact_after()
                .message()
                .observe()
                .modify_summary(Modify::Replace),
        ),
        ..HostCapabilities::default()
    };
    let mut options = HooksOptions::new(
        SOURCE,
        Harness::new("kit", env!("CARGO_PKG_VERSION")),
        capabilities,
    );
    // AHP binds binary tool results before applying hook content selections.
    // Every managed image must fit when replayed on a later model request.
    options.max_body_bytes = crate::managed_files::MAX_FILE_BYTES as usize;
    options.backend.inherit_environment = true;
    options.backend.auth_provider = Some(Arc::new(auth::providers(
        credential_storage.clone(),
        owners,
        preparations,
        None,
    )));
    let seen_diagnostics = Arc::new(std::sync::Mutex::new(std::collections::HashSet::<(
        String,
        &'static str,
        Option<&'static str>,
    )>::new()));
    let options = options.on_configuration_skipped(move |diagnostic| {
        let key = (
            diagnostic.backend_id.clone(),
            diagnostic.code.as_str(),
            diagnostic.auth_error.map(|e| e.as_str()),
        );
        let first_time = seen_diagnostics
            .lock()
            .map(|mut seen| seen.insert(key))
            .unwrap_or(true);
        let interactive = interactive_login_ids.contains(&diagnostic.backend_id);
        let message = format_configuration_skipped_diagnostic(diagnostic, interactive);
        tracing::warn!(
            backend_id = %diagnostic.backend_id,
            code = diagnostic.code.as_str(),
            auth_error = diagnostic.auth_error.map(|e| e.as_str()),
            "{message}"
        );
        if first_time {
            eprintln!("kit: {message}");
        }
    });
    Ok(options)
}

pub(crate) fn format_configuration_skipped_diagnostic(
    diagnostic: &agenthooksprotocol::hooks::ConfigurationDiagnostic,
    interactive_login_supported: bool,
) -> String {
    format_configuration_skipped_fields(
        &diagnostic.backend_id,
        diagnostic.code,
        diagnostic.auth_error,
        diagnostic.recovery,
        interactive_login_supported,
    )
}

pub(crate) fn format_configuration_skipped_fields(
    backend_id: &str,
    code: agenthooksprotocol::hooks::ConfigurationSkipCode,
    auth_error: Option<agenthooksprotocol::auth::AuthErrorCode>,
    recovery: Option<agenthooksprotocol::auth::AuthRecovery>,
    interactive_login_supported: bool,
) -> String {
    if code == agenthooksprotocol::hooks::ConfigurationSkipCode::LocalSecret {
        return format!(
            "agent hook `{backend_id}` configuration skipped: discovered upload authentication references a local secret (such as `tokenEnv`), which is no longer trusted from remote discovery; move the upload credential binding and subscriptions into local `hooks.json` registration"
        );
    }
    if let Some(auth_error) = auth_error {
        let hint = match recovery {
            Some(agenthooksprotocol::auth::AuthRecovery::Login) if interactive_login_supported => {
                format!(
                    "; run `kit hooks login {backend_id}` (restart running sessions if using keychain storage)"
                )
            }
            Some(agenthooksprotocol::auth::AuthRecovery::Configure) => {
                "; check the hook authentication configuration in `hooks.json`".to_owned()
            }
            _ => String::new(),
        };
        format!(
            "agent hook `{backend_id}` configuration skipped due to authentication error ({}){hint}",
            auth_error.as_str()
        )
    } else {
        format!(
            "agent hook `{backend_id}` configuration skipped ({})",
            code.as_str()
        )
    }
}

// A registration keeps its history across binding edits. A project shadowing a
// global hook must never gain access to the global grant or logout authority.
#[derive(Default)]
struct RegistrationOwners(std::collections::HashMap<String, String>);

impl RegistrationOwners {
    fn key<'a>(&'a self, id: &'a str) -> &'a str {
        self.0.get(id).map(String::as_str).unwrap_or(id)
    }
}

fn owner_key(root: &Path, id: &str) -> String {
    let root = root.canonicalize().unwrap_or_else(|_| root.to_owned());
    let mut hash = blake3::Hasher::new();
    hash.update(root.as_os_str().as_encoded_bytes());
    hash.update(&[0]);
    hash.update(id.as_bytes());
    hash.finalize().to_hex().to_string()
}

fn load_registration(root: &Path) -> Option<(Registration, RegistrationOwners)> {
    let mut owners = RegistrationOwners::default();
    let mut merged: Option<Registration> = None;
    for directory in crate::runtime::agents_directories(root).iter().rev() {
        let path = directory.join(CONFIG_FILE);
        match read(&path) {
            Ok(Some(registration)) => {
                let source = directory.parent().unwrap_or(root);
                for hook in &registration.hooks {
                    owners
                        .0
                        .insert(hook.id.to_string(), owner_key(source, hook.id.as_str()));
                }
                merge(&mut merged, registration);
            }
            Ok(None) => {}
            Err(error) => eprintln!("kit: ignoring {}: {error}", path.display()),
        }
    }
    merged.map(|registration| (registration, owners))
}

fn read(path: &Path) -> Result<Option<Registration>, String> {
    crate::config_files::read_optional(path)
        .map_err(|error| error.to_string())?
        .map(|bytes| serde_json::from_slice(&bytes).map_err(|error| error.to_string()))
        .transpose()
}

fn merge(merged: &mut Option<Registration>, next: Registration) {
    let Some(registration) = merged else {
        *merged = Some(next);
        return;
    };
    for backend in next.hooks {
        match registration
            .hooks
            .iter_mut()
            .find(|existing| existing.id == backend.id)
        {
            Some(existing) => *existing = backend,
            None => registration.hooks.push(backend),
        }
    }
    registration.protocol_version = next.protocol_version;
}

fn failure_message(error: LoopError) -> String {
    match error {
        LoopError::InvalidState(message) => message,
        error => error.to_string(),
    }
}

fn enqueue_injections<C, P>(
    producer: Option<&injection::Producer>,
    outcome: &ProtocolOutcome<C, P>,
) -> Result<(), String> {
    if outcome.injections.is_empty() {
        return Ok(());
    }
    producer
        .ok_or("injection session is closed")?
        .enqueue(outcome)
}

/// Dispatch once and preserve caller cancellation instead of treating it as denial.
async fn dispatch<B, T>(
    boundary: B,
    cancellation: Option<&TurnCancellation>,
) -> Result<T, DispatchError>
where
    B: std::future::IntoFuture<Output = Result<T, HookError>> + Send,
    B::IntoFuture: Send,
{
    let operation = std::pin::pin!(boundary.into_future());
    let result = if let Some(cancellation) = cancellation {
        let cancelled = std::pin::pin!(cancellation.cancelled());
        match futures_util::future::select(cancelled, operation).await {
            futures_util::future::Either::Left(_) => return Err(DispatchError::Cancelled),
            futures_util::future::Either::Right((result, _)) => result,
        }
    } else {
        operation.await
    };
    if cancellation.is_some_and(TurnCancellation::is_cancelled) {
        return Err(DispatchError::Cancelled);
    }
    result.map_err(DispatchError::Hook)
}

/// SDK outcomes include responses only after their effects are accepted.
fn has_modification(outcome: &EventOutcome) -> bool {
    outcome
        .outcome
        .responses
        .iter()
        .any(|response| match &response.result.effects {
            Presence::Present(effects) => effects
                .iter()
                .any(|effect| matches!(effect.as_ref(), Effect::ModifyMessagesEffect(_))),
            Presence::Missing => false,
        })
}

fn denial<C, P>(outcome: &ProtocolOutcome<C, P>) -> String {
    outcome
        .responses
        .iter()
        .filter_map(|response| match &response.result.effects {
            Presence::Present(effects) => Some(effects),
            Presence::Missing => None,
        })
        .flatten()
        .find_map(|effect| match effect.as_ref() {
            Effect::Deny(deny) => Some(deny.reason.clone()),
            _ => None,
        })
        .unwrap_or_else(|| "denied by agent hook".into())
}

fn object(
    fields: impl IntoIterator<Item = (&'static str, serde_json::Value)>,
) -> serde_json::Value {
    serde_json::Value::Object(
        fields
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    )
}

fn messages(items: &[Arc<Item>]) -> Vec<MessageInput<Attachment>> {
    items
        .iter()
        .enumerate()
        .map(|(index, item)| message(item, index))
        .collect()
}

fn item_id(item: &Item, index: usize) -> String {
    item.id
        .as_ref()
        .map_or_else(|| format!("item-{index}"), ToString::to_string)
}

fn message(item: &Item, index: usize) -> MessageInput<Attachment> {
    let id = item_id(item, index);
    let parts: Vec<_> = item
        .parts
        .iter()
        .enumerate()
        .flat_map(|(index, part)| content_parts(&format!("{id}/{index}"), part))
        .collect();
    let mut message = MessageInput::new(id, role(item.kind), parts);
    if item.id.is_none() {
        message.metadata.synthesized = Presence::Present(true);
    }
    message
}

fn content_parts(id: &str, part: &Part) -> Vec<PartInput<Attachment>> {
    let text = |id: String, category: &str, value: String| {
        PartInput::text(
            TextBodyPart::new(id, value)
                .with_synthesized(true)
                .with_category(category),
        )
    };
    if let Part::ToolResult(result) = part {
        let mut parts = match &result.output {
            ToolOutput::Parts(parts) => parts
                .iter()
                .enumerate()
                .flat_map(|(index, part)| content_parts(&format!("{id}/{index}"), part))
                .collect(),
            ToolOutput::Files(files) => files
                .iter()
                .enumerate()
                .flat_map(|(index, file)| {
                    content_parts(&format!("{id}/{index}"), &Part::File(file.clone()))
                })
                .collect(),
            output => output_text(output)
                .map(|value| vec![text(id.into(), "tool-result", value)])
                .unwrap_or_default(),
        };
        // Correlation belongs in selectable content, not undeclared canonical
        // fields or extensions that bypass a hook's content selection policy.
        parts.push(text(
            format!("{id}/call"),
            "tool-result-context",
            object([
                ("callId", result.call_id.to_string().into()),
                ("isError", result.is_error.into()),
            ])
            .to_string(),
        ));
        return parts;
    }
    let category = match part {
        Part::Text(_) => "text",
        Part::Structured(_) => "structured",
        Part::ToolCall(_) => "tool-call",
        Part::ToolResult(_) => "tool-result",
        Part::Reasoning(_) => "reasoning",
        Part::Media(_) => "media",
        Part::File(_) => "file",
        Part::Custom(_) => "custom",
    };
    let mut parts = Vec::new();
    if let Some(value) = part_text(part) {
        parts.push(text(id.into(), category, value));
    }
    let data = match part {
        Part::Media(media) => Some((&media.data, Some(media.mime_type.as_str()))),
        Part::File(file) => Some((&file.data, file.mime_type.as_deref())),
        Part::Custom(custom) => custom.data.as_ref().map(|data| (data, None)),
        // Provider reasoning data can contain opaque continuation state; only
        // explicitly readable summaries are normalized hook content.
        _ => None,
    };
    if let Some((data, media_type)) = data {
        let media_type = media_type.unwrap_or("application/octet-stream");
        let base = media_type
            .split(';')
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase();
        if let agentkit_core::DataRef::InlineBytes(bytes) = data
            && !base.starts_with("text/")
            && !base.ends_with("/json")
            && !base.ends_with("+json")
        {
            let metadata = agenthooksprotocol::AttachmentBodyPart::new(
                agenthooksprotocol::ContentReference::new("ahp:host-pending"),
                format!("{id}/data"),
                media_type,
            )
            .with_synthesized(true)
            .with_category(category);
            parts.push(PartInput::attachment(
                metadata,
                Attachment::bytes(bytes.clone()),
            ));
        } else {
            // Keep the owning category: SDK selection uses exact category names.
            // The /data ID suffix identifies a noneditable descriptor separately.
            // InlineText can be encoded binary. Preserve the tagged reference;
            // never fetch remote URIs or resolve artifact handles on hook demand.
            if let Ok(data) = serde_json::to_value(data) {
                parts.push(text(
                    format!("{id}/data"),
                    category,
                    object([("data", data), ("mediaType", media_type.into())]).to_string(),
                ));
            }
        }
        if let Part::File(file) = part
            && let Some(name) = &file.name
        {
            parts.push(text(format!("{id}/name"), category, name.clone()));
        }
    }
    parts
}

fn role(kind: ItemKind) -> CanonicalMessageRole {
    match kind {
        ItemKind::System => CanonicalMessageRole::System,
        ItemKind::Developer | ItemKind::Context => CanonicalMessageRole::Developer,
        ItemKind::User | ItemKind::Notification => CanonicalMessageRole::User,
        ItemKind::Assistant => CanonicalMessageRole::Assistant,
        ItemKind::Tool => CanonicalMessageRole::Tool,
    }
}

fn message_kind(role: &CanonicalMessageRole) -> Result<ItemKind, String> {
    match role {
        CanonicalMessageRole::System => Ok(ItemKind::System),
        CanonicalMessageRole::Developer => Ok(ItemKind::Developer),
        CanonicalMessageRole::User => Ok(ItemKind::User),
        CanonicalMessageRole::Assistant => Ok(ItemKind::Assistant),
        _ => Err("unsupported hook message role".into()),
    }
}

fn part_text(part: &Part) -> Option<String> {
    match part {
        Part::Text(text) => Some(text.text.clone()),
        Part::Structured(structured) => Some(structured.value.to_string()),
        Part::ToolCall(call) => Some(
            serde_json::Value::Object(serde_json::Map::from_iter([
                ("callId".to_owned(), call.id.to_string().into()),
                ("tool".to_owned(), call.name.clone().into()),
                ("input".to_owned(), call.input.clone()),
            ]))
            .to_string(),
        ),
        Part::ToolResult(result) => output_text(&result.output),
        Part::Reasoning(reasoning) => reasoning.summary.clone(),
        Part::Custom(custom) => custom.value.as_ref().map(|value| {
            object([
                ("kind", custom.kind.clone().into()),
                ("value", value.clone()),
            ])
            .to_string()
        }),
        Part::Media(_) | Part::File(_) => None,
    }
}

fn output_text(output: &ToolOutput) -> Option<String> {
    match output {
        ToolOutput::Text(text) => Some(text.clone()),
        ToolOutput::Structured(value) => Some(value.to_string()),
        ToolOutput::Parts(parts) => {
            let text: Vec<_> = parts.iter().filter_map(part_text).collect();
            (!text.is_empty()).then(|| text.join("\n"))
        }
        ToolOutput::Files(_) => None,
    }
}

fn finish_reason(reason: &FinishReason) -> String {
    match reason {
        FinishReason::Completed => "stop",
        FinishReason::ToolCall => "tool_calls",
        FinishReason::MaxTokens => "length",
        FinishReason::Cancelled => "cancelled",
        FinishReason::Blocked => "content_filter",
        FinishReason::Error => "error",
        FinishReason::Other(other) => other,
    }
    .to_owned()
}

fn text_parts(id: &str, text: &str) -> TextParts {
    TextParts::new(vec![Box::new(TextPart::from(
        TextBodyPart::new(format!("{id}/0"), text).with_synthesized(true),
    ))])
}

fn parts_text(parts: &TextParts) -> String {
    parts
        .0
        .iter()
        .filter_map(|part| match part.as_ref() {
            TextPart::TextBodyPart(part) => Some(part.text.as_str()),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
pub(crate) mod test_support;
#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests;
