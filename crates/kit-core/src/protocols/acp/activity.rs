use std::sync::{Arc, Mutex};

use agentkit_acp::AcpRuntimeError;
use agentkit_core::{FinishReason, TokenUsage};
use agentkit_loop::{AgentEvent, LoopObserver, ObservedEvent};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ExecutionOrigin {
    #[default]
    Prompt,
    Autonomous,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum State {
    #[default]
    Idle,
    Running,
    Settling,
    Unavailable,
}

/// An ordered snapshot, not another reducer. Projections select only wire format.
#[derive(Clone, Debug)]
pub(crate) struct Transition {
    pub id: u64,
    pub origin: ExecutionOrigin,
    pub active: bool,
    pub reason: FinishReason,
    pub error: Option<String>,
    pub usage: Option<TokenUsage>,
    pub(super) session_usage: super::usage::SessionUsage,
}

#[derive(Default)]
struct Activity {
    state: State,
    next_id: u64,
    origin: ExecutionOrigin,
    current: Option<Transition>,
    projecting: bool,
    executing: bool,
    completed_usage: Option<TokenUsage>,
    request_usage: Option<TokenUsage>,
    session_usage: super::usage::SessionUsage,
    request_cost: Option<agentkit_core::CostUsage>,
}

/// Session-owned lifecycle instrument shared by the actor and its observer.
/// Ordinary admission is silent; TurnStarted allocates the activity identity.
/// Accepted v2 prompts explicitly start an interval before publication or execution.
/// All logical turns drained by an execution share that identity until settlement.
/// Projection runs synchronously outside the state lock. An in-flight claim
/// prevents another projection from overtaking it, including callback reentry.
/// The actor must flush final content/diagnostics before settling to Idle.
/// Abandoned executions/projections isolate this owner: external delivery cannot
/// be rolled back or safely retried after unwind or cancellation.
#[derive(Clone)]
pub(crate) struct SessionActivity {
    late_title_cost: Arc<tokio::sync::Notify>,
    pub(super) tool_projection: Arc<std::sync::OnceLock<super::tool_projection::Subscription>>,
    state: Arc<Mutex<Activity>>,
    project: Arc<dyn Fn(Transition) -> Result<(), AcpRuntimeError> + Send + Sync>,
}

impl SessionActivity {
    pub(crate) fn new(
        project: impl Fn(Transition) -> Result<(), AcpRuntimeError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            late_title_cost: Default::default(),
            tool_projection: Arc::new(std::sync::OnceLock::new()),
            state: Arc::new(Mutex::new(Activity::default())),
            project: Arc::new(project),
        }
    }

    // A dropped request remains provisional until the next request or settlement:
    // loop-level context recovery can supersede it after dropping the model turn.
    // These transitions do not call client code or await; poison stays isolated.
    pub(super) fn begin_request(&self) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state.state == State::Unavailable {
            return;
        }
        let cost = state.request_cost.take();
        state.session_usage.cost.add(cost);
        let tokens = state.request_usage.take();
        if let (Some(current), Some(tokens)) = (&mut state.current, tokens) {
            super::usage::accumulate(&mut current.usage, tokens);
        }
    }

    // Transcripts do not retain monetary usage. Never label post-resume spend
    // as the total for a session whose earlier spend cannot be reconstructed.
    pub(super) fn invalidate_session_cost(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.session_usage.cost = super::usage::SessionCost::Invalid;
        }
    }

    pub(super) fn record_cost(&self, usage: &agentkit_core::Usage) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state.state != State::Unavailable && state.current.is_some() {
            state.session_usage.update_context(usage);
            if let Some(cost) = &usage.cost {
                state.request_cost = Some(cost.clone());
            }
        }
    }

    pub(super) fn record_compaction_cost(&self, cost: Option<agentkit_core::CostUsage>) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state.state != State::Unavailable && state.current.is_some() {
            state.session_usage.cost.add(cost);
        }
    }

    // A title may settle after the owning turn goes idle. Add its final cost
    // once to the session, without touching provisional foreground usage.
    pub(super) fn record_title_cost(&self, cost: agentkit_core::CostUsage) {
        if let Ok(mut state) = self.state.lock()
            && state.state != State::Unavailable
        {
            state.session_usage.cost.add(Some(cost));
            // Active turns include this charge in their terminal projection.
            // Wake the actor after settlement, never call a sink from Drop.
            if state.current.is_none() {
                drop(state);
                self.late_title_cost.notify_one();
            }
        }
    }

    pub(super) async fn wait_for_late_title_cost(&self) {
        self.late_title_cost.notified().await;
    }

    pub(super) fn session_usage(&self) -> Option<super::usage::SessionUsage> {
        let state = self.state.lock().ok()?;
        if state.state == State::Unavailable {
            return None;
        }
        let mut usage = state.session_usage.clone();
        usage.cost.add(state.request_cost.clone());
        Some(usage)
    }

    pub(super) fn record_usage(&self, tokens: TokenUsage) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state.state != State::Unavailable && state.current.is_some() {
            state.request_usage = Some(tokens);
        }
    }

    pub(super) fn record_compaction_usage(&self, tokens: TokenUsage) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state.state == State::Unavailable {
            return;
        }
        if let Some(current) = &mut state.current {
            super::usage::accumulate(&mut current.usage, tokens);
        }
    }

    pub(super) fn completed_usage(&self) -> Result<Option<TokenUsage>, AcpRuntimeError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AcpRuntimeError::Loop("session activity is poisoned".into()))?;
        if state.state == State::Unavailable {
            return Err(AcpRuntimeError::Loop(
                "session activity is unavailable".into(),
            ));
        }
        Ok(state.completed_usage.clone())
    }

    /// Called after domain cleanup and before the protocol content flush/Idle.
    /// No activity guard is held while waiting for the projection owner.
    pub(super) async fn drain_tool_projection(&self) -> Result<(), AcpRuntimeError> {
        if let Some(projection) = self.tool_projection.get() {
            projection.drain().await?;
        }
        Ok(())
    }

    /// Observation only. The activity identity detects a completed turn between
    /// two reads; unavailable/poisoned ownership must never look settled.
    pub(super) fn snapshot(&self) -> Result<(u64, bool), AcpRuntimeError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AcpRuntimeError::Loop("session activity is poisoned".into()))?;
        if state.state == State::Unavailable {
            return Err(AcpRuntimeError::Loop(
                "session activity is unavailable".into(),
            ));
        }
        Ok((
            state.next_id,
            state.state != State::Idle || state.executing || state.projecting,
        ))
    }

    /// The serialized actor checks this before accepting another prompt.
    pub(super) fn check_prompt_admission(&self) -> Result<(), AcpRuntimeError> {
        let state = self
            .state
            .lock()
            .map_err(|_| AcpRuntimeError::Loop("session activity is poisoned".into()))?;
        if state.state != State::Idle || state.executing || state.projecting {
            return Err(AcpRuntimeError::Loop(
                "session activity is unavailable".into(),
            ));
        }
        Ok(())
    }

    /// An accepted asynchronous prompt owes a terminal even if no logical turn starts.
    /// Called inside `execute`, before any fallible prompt publication or model work.
    pub(super) fn start_prompt(&self) -> Result<(), AcpRuntimeError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| AcpRuntimeError::Loop("session activity is poisoned".into()))?;
        if state.state != State::Idle
            || !state.executing
            || state.projecting
            || state.origin != ExecutionOrigin::Prompt
        {
            return Err(AcpRuntimeError::Loop(
                "session activity is unavailable".into(),
            ));
        }
        let Some(id) = state.next_id.checked_add(1) else {
            state.state = State::Unavailable;
            return Err(AcpRuntimeError::Loop(
                "session activity identity exhausted".into(),
            ));
        };
        let transition = Transition {
            id,
            origin: ExecutionOrigin::Prompt,
            active: true,
            reason: FinishReason::Completed,
            error: None,
            usage: None,
            session_usage: super::usage::SessionUsage::default(),
        };
        state.completed_usage = None;
        state.current = Some(transition.clone());
        state.next_id = id;
        state.state = State::Running;
        state.projecting = true;
        drop(state);
        let result = self.project_transition(transition);
        if result.is_err() {
            // Running was not admitted. An uncorrelated Idle cannot complete the
            // parent's waiting route, and replaying Running is not transport-safe.
            // Isolate this interval; the actor rejects future prompts before acceptance.
            if let Ok(mut state) = self.state.lock() {
                state.state = State::Unavailable;
            }
        }
        result
    }

    pub(super) fn observe(&self, event: &AgentEvent) {
        if !matches!(
            event,
            AgentEvent::TurnStarted { .. }
                | AgentEvent::ResponseAttemptSuperseded
                | AgentEvent::TurnFinished(_)
        ) {
            return;
        }
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state.state == State::Unavailable || state.projecting {
            return;
        }
        let transition = match event {
            AgentEvent::TurnStarted { .. } => {
                let was_idle = state.state == State::Idle;
                if was_idle {
                    let Some(id) = state.next_id.checked_add(1) else {
                        state.state = State::Unavailable;
                        return;
                    };
                    let transition = Transition {
                        id,
                        origin: state.origin,
                        active: true,
                        reason: FinishReason::Completed,
                        error: None,
                        usage: None,
                        session_usage: super::usage::SessionUsage::default(),
                    };
                    state.completed_usage = None;
                    state.current = Some(transition.clone());
                    state.next_id = id;
                    state.state = State::Running;
                    state.projecting = true;
                    Some(transition)
                } else {
                    state.state = State::Running;
                    None
                }
            }
            AgentEvent::ResponseAttemptSuperseded => {
                state.request_usage = None;
                if state.request_cost.take().is_some()
                    && matches!(state.session_usage.cost, super::usage::SessionCost::Unknown)
                {
                    state.session_usage.cost = super::usage::SessionCost::Cleared;
                }
                None
            }
            AgentEvent::TurnFinished(result) if state.state != State::Idle => {
                state.state = State::Settling;
                if let Some(current) = &mut state.current {
                    current.reason = result.finish_reason.clone();
                }
                None
            }
            _ => None,
        };
        drop(state);
        if let Some(transition) = transition
            && let Err(error) = self.project_transition(transition)
        {
            tracing::debug!(%error, "failed to project session activity");
        }
    }

    fn project_transition(&self, transition: Transition) -> Result<(), AcpRuntimeError> {
        // The claim is already installed. Drop isolates the owner if the client
        // callback unwinds; it never calls client code during unwind.
        let mut claim = ActivityClaim {
            activity: self,
            projection: true,
            completed: false,
        };
        let result = (self.project)(transition);
        claim.completed = true;
        result
    }

    pub(super) fn settle(
        &self,
        reason: Option<FinishReason>,
        error: Option<String>,
    ) -> Result<(), AcpRuntimeError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| AcpRuntimeError::Loop("session activity is poisoned".into()))?;
        if state.state == State::Unavailable || state.projecting {
            return Err(AcpRuntimeError::Loop(
                "session activity is unavailable".into(),
            ));
        }
        state.origin = ExecutionOrigin::Prompt;
        state.state = State::Idle;
        let cost = state.request_cost.take();
        state.session_usage.cost.add(cost);
        let session_usage = state.session_usage.clone();
        let request_usage = state.request_usage.take();
        let terminal = state.current.take().map(|mut terminal| {
            if let Some(tokens) = request_usage {
                super::usage::accumulate(&mut terminal.usage, tokens);
            }
            terminal.session_usage = session_usage;
            terminal.active = false;
            if let Some(reason) = reason {
                terminal.reason = reason;
            }
            if error.is_some() {
                terminal.reason = FinishReason::Error;
            }
            terminal.error = error;
            terminal
        });
        state.completed_usage = terminal
            .as_ref()
            .and_then(|terminal| terminal.usage.clone());
        state.projecting = terminal.is_some();
        drop(state);
        if let Some(terminal) = terminal {
            // A returned transport error is an at-most-once projection attempt,
            // not a reason to replay an already consumed terminal transition.
            self.project_transition(terminal)?;
        }
        Ok(())
    }

    /// Both protocols use this boundary. The operation includes transport drain
    /// and diagnostics; only then may the single session interval terminalize.
    pub(super) async fn execute<T>(
        &self,
        origin: ExecutionOrigin,
        operation: impl std::future::Future<Output = Result<T, AcpRuntimeError>>,
        reason: impl FnOnce(&T) -> Option<FinishReason>,
    ) -> Result<T, AcpRuntimeError> {
        {
            let mut state = self
                .state
                .lock()
                .map_err(|_| AcpRuntimeError::Loop("session activity is poisoned".into()))?;
            if state.state == State::Unavailable || state.projecting || state.executing {
                return Err(AcpRuntimeError::Loop(
                    "session activity is unavailable".into(),
                ));
            }
            if state.state == State::Idle {
                state.origin = origin;
                state.completed_usage = None;
            }
            state.executing = true;
        }
        let mut claim = ActivityClaim {
            activity: self,
            projection: false,
            completed: false,
        };
        let result = operation.await;
        let terminal = result.as_ref().ok().and_then(reason);
        let settled = self.settle(terminal, result.as_ref().err().map(ToString::to_string));
        claim.completed = true;
        match result {
            Err(error) => Err(error),
            Ok(value) => settled.map(|()| value),
        }
    }
}

/// No callbacks, awaits, or external effects occur while releasing a claim.
/// Poison is left isolated rather than recovering potentially incomplete state.
struct ActivityClaim<'a> {
    activity: &'a SessionActivity,
    projection: bool,
    completed: bool,
}

impl Drop for ActivityClaim<'_> {
    fn drop(&mut self) {
        if let Ok(mut state) = self.activity.state.lock() {
            if self.projection {
                state.projecting = false;
            } else {
                state.executing = false;
            }
            if !self.completed || (!self.projection && state.state != State::Idle) {
                // A failed settlement must not hand an unterminated interval
                // to another execution, even if a concurrent projection won.
                state.state = State::Unavailable;
            }
        }
    }
}

impl LoopObserver for SessionActivity {
    fn handle_event(&self, event: &ObservedEvent) {
        self.observe(&event.event);
    }
}

/// Domain outcome selected before any protocol representation. Cancellation wins
/// over model/approval errors; cleanup or delivery failure cannot become success.
pub(super) struct ExecutionOutcome {
    result: Result<FinishReason, AcpRuntimeError>,
}

impl ExecutionOutcome {
    pub(super) fn new(result: Result<FinishReason, AcpRuntimeError>, cancelled: bool) -> Self {
        Self {
            result: if cancelled || matches!(result, Err(AcpRuntimeError::Cancelled)) {
                Ok(FinishReason::Cancelled)
            } else {
                result
            },
        }
    }
}

/// Shared finalization order: cancel/drain structured work, drain all content even
/// on failure, render a diagnostic, then return the outcome for single settlement.
/// Hooks are transport only; neither hook chooses lifecycle or cleanup policy.
pub(super) async fn finalize(
    outcome: ExecutionOutcome,
    structured: Option<(
        &agentkit_task_manager::TaskManagerHandle,
        &crate::runtime::BackgroundJobs,
        bool,
    )>,
    flush: impl std::future::Future<Output = Result<(), AcpRuntimeError>>,
    diagnostic: impl FnOnce(&AcpRuntimeError) -> Result<(), AcpRuntimeError>,
) -> Result<FinishReason, AcpRuntimeError> {
    let mut result = outcome.result;
    // Root sessions can recover from a model error when the detached result
    // wakes them. Child sessions end with the failed prompt.
    if let Some((tasks, jobs, root)) = structured
        && (matches!(result, Ok(FinishReason::Cancelled)) || (!root && result.is_err()))
    {
        super::cancel_background_jobs(tasks, jobs).await;
        if let Err(error) = super::settle_background_jobs(tasks, jobs).await {
            result = Err(error);
        }
    }
    if let Err(error) = flush.await {
        result = Err(error);
    }
    if let Err(error) = &result {
        diagnostic(error)?;
    }
    result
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
    use super::*;
    use agentkit_core::{MetadataMap, SessionId, TurnId};

    fn started(id: &str) -> AgentEvent {
        AgentEvent::TurnStarted {
            session_id: SessionId::new("activity"),
            turn_id: TurnId::new(id),
        }
    }

    fn finished(reason: FinishReason) -> AgentEvent {
        AgentEvent::TurnFinished(Box::new(agentkit_loop::TurnResult {
            turn_id: TurnId::new("logical-turn"),
            finish_reason: reason,
            items: Vec::new(),
            usage: None,
            metadata: MetadataMap::new(),
        }))
    }

    #[tokio::test]
    async fn execution_owns_identity_origin_and_ordered_settlement() {
        let transitions = Arc::new(Mutex::new(Vec::new()));
        let output = transitions.clone();
        let activity = SessionActivity::new(move |transition| {
            output.lock().unwrap().push(transition);
            Ok(())
        });
        activity
            .execute(ExecutionOrigin::Autonomous, async { Ok(()) }, |_| None)
            .await
            .unwrap();
        assert!(transitions.lock().unwrap().is_empty());
        for (index, reason) in [
            FinishReason::Completed,
            FinishReason::Cancelled,
            FinishReason::MaxTokens,
            FinishReason::Blocked,
            FinishReason::Error,
        ]
        .into_iter()
        .enumerate()
        {
            activity
                .execute(
                    ExecutionOrigin::Prompt,
                    async {
                        activity.observe(&started("first"));
                        assert!(transitions.lock().unwrap().last().unwrap().active);
                        activity.observe(&finished(FinishReason::ToolCall));
                        // Steering and background synthesis cannot redefine the interval.
                        assert!(
                            activity
                                .execute(
                                    ExecutionOrigin::Autonomous,
                                    async { panic!("overlapping operation must not run") },
                                    |_: &()| None,
                                )
                                .await
                                .is_err()
                        );
                        activity.observe(&started("continuation"));
                        activity.observe(&finished(reason.clone()));
                        assert_eq!(transitions.lock().unwrap().len(), index * 2 + 1);
                        Ok(())
                    },
                    |_| None,
                )
                .await
                .unwrap();
            activity.settle(None, None).unwrap();
            activity.observe(&finished(FinishReason::Error));
            let events = transitions.lock().unwrap();
            let running = &events[index * 2];
            let idle = &events[index * 2 + 1];
            assert_eq!(running.id, index as u64 + 1);
            assert_eq!(running.id, idle.id);
            assert_eq!(idle.origin, ExecutionOrigin::Prompt);
            assert!(!idle.active);
            assert_eq!(idle.reason, reason);
        }
        activity
            .execute(
                ExecutionOrigin::Autonomous,
                async {
                    activity.observe(&started("error"));
                    Err::<(), _>(AcpRuntimeError::Loop("terminal error".into()))
                },
                |_| None,
            )
            .await
            .unwrap_err();
        activity.settle(None, None).unwrap();
        let events = transitions.lock().unwrap();
        assert_eq!(events.len(), 12);
        let idle = events.last().unwrap();
        assert_eq!(idle.id, 6);
        assert_eq!(idle.origin, ExecutionOrigin::Autonomous);
        assert_eq!(idle.reason, FinishReason::Error);
        assert!(idle.error.as_ref().unwrap().contains("terminal error"));
    }

    #[tokio::test]
    async fn accepted_prompt_interval_survives_pre_start_error_and_rejects_duplicate_start() {
        let transitions = Arc::new(Mutex::new(Vec::new()));
        let output = transitions.clone();
        let activity = SessionActivity::new(move |transition| {
            output.lock().unwrap().push(transition);
            Ok(())
        });
        assert!(activity.start_prompt().is_err());
        for reason in [FinishReason::Error, FinishReason::Cancelled] {
            let result = activity
                .execute(
                    ExecutionOrigin::Prompt,
                    async {
                        activity.start_prompt()?;
                        assert!(activity.start_prompt().is_err());
                        if reason == FinishReason::Error {
                            Err(AcpRuntimeError::Loop("before TurnStarted".into()))
                        } else {
                            Ok(reason.clone())
                        }
                    },
                    |reason| Some(reason.clone()),
                )
                .await;
            assert_eq!(result.is_err(), reason == FinishReason::Error);
            activity.settle(None, None).unwrap();
        }
        let events = transitions.lock().unwrap();
        assert_eq!(events.len(), 4);
        for (index, pair) in events.as_chunks::<2>().0.iter().enumerate() {
            assert!(pair[0].active);
            assert!(!pair[1].active);
            assert_eq!(pair[0].id, pair[1].id);
            assert_eq!(pair[0].id, index as u64 + 1);
        }
        assert_eq!(events[1].reason, FinishReason::Error);
        assert_eq!(events[3].reason, FinishReason::Cancelled);
    }

    #[tokio::test]
    async fn abandoned_accepted_prompt_isolates_without_replaying_terminal() {
        let transitions = Arc::new(Mutex::new(Vec::new()));
        let output = transitions.clone();
        let activity = SessionActivity::new(move |transition| {
            output.lock().unwrap().push(transition);
            Ok(())
        });
        let mut execution = Box::pin(activity.execute(
            ExecutionOrigin::Prompt,
            async {
                activity.start_prompt()?;
                std::future::pending::<Result<(), AcpRuntimeError>>().await
            },
            |_| None,
        ));
        assert!(futures_util::poll!(execution.as_mut()).is_pending());
        drop(execution);
        assert!(activity.start_prompt().is_err());
        assert!(activity.settle(None, None).is_err());
        assert!(!activity.state.is_poisoned());
        assert_eq!(transitions.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn structured_root_error_preserves_background_work() {
        use agentkit_task_manager::TaskManager;
        let manager = agentkit_task_manager::AsyncTaskManager::new();
        let jobs = crate::runtime::BackgroundJobs::default();
        jobs.register_foreground_for_test("job");
        let tasks = manager.handle();
        let result = finalize(
            ExecutionOutcome::new(Err(AcpRuntimeError::Loop("provider failed".into())), false),
            Some((&tasks, &jobs, true)),
            async { Ok(()) },
            |_| Ok(()),
        )
        .await;
        assert!(
            matches!(result, Err(AcpRuntimeError::Loop(message)) if message == "provider failed")
        );
        assert!(!jobs.is_cancelled_for_test("job"));
        jobs.finish_for_test("job");
    }

    #[tokio::test]
    async fn finalization_normalizes_cancellation_and_never_skips_failed_drain() {
        let diagnostic = Arc::new(Mutex::new(Vec::new()));
        let reason = finalize(
            ExecutionOutcome::new(Err(AcpRuntimeError::Loop("provider failed".into())), true),
            None,
            async { Ok(()) },
            |_| panic!("cancelled model failure is not an error"),
        )
        .await
        .unwrap();
        assert_eq!(reason, FinishReason::Cancelled);

        let order = Arc::new(Mutex::new(Vec::new()));
        let output = order.clone();
        let activity = SessionActivity::new(move |transition| {
            output
                .lock()
                .unwrap()
                .push(if transition.active { "running" } else { "idle" });
            Ok(())
        });
        let result = activity
            .execute(
                ExecutionOrigin::Autonomous,
                async {
                    activity.observe(&started("flush-failure"));
                    finalize(
                        ExecutionOutcome::new(Ok(FinishReason::Completed), false),
                        None,
                        async {
                            order.lock().unwrap().push("flush");
                            Err(AcpRuntimeError::ClientClosed)
                        },
                        |error| {
                            order.lock().unwrap().push("diagnostic");
                            diagnostic.lock().unwrap().push(error.to_string());
                            Ok(())
                        },
                    )
                    .await
                },
                |reason| Some(reason.clone()),
            )
            .await;
        assert!(matches!(result, Err(AcpRuntimeError::ClientClosed)));
        activity.settle(None, None).unwrap();
        assert_eq!(
            *order.lock().unwrap(),
            ["running", "flush", "diagnostic", "idle"]
        );
        assert_eq!(diagnostic.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn failed_terminal_projection_is_not_retried() {
        let calls = Arc::new(Mutex::new(0));
        let output = calls.clone();
        let activity = SessionActivity::new(move |_| {
            *output.lock().unwrap() += 1;
            Err(AcpRuntimeError::ClientClosed)
        });
        activity
            .execute(
                ExecutionOrigin::Autonomous,
                async {
                    activity.observe(&started("first"));
                    Ok(())
                },
                |_| Some(FinishReason::Cancelled),
            )
            .await
            .unwrap_err();
        activity.settle(None, None).unwrap();
        assert_eq!(*calls.lock().unwrap(), 2);
    }

    #[tokio::test]
    async fn projection_unwind_isolates_without_poison_or_replay() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for fail_active in [true, false] {
            let calls = Arc::new(AtomicUsize::new(0));
            let output = calls.clone();
            let activity = SessionActivity::new(move |transition| {
                output.fetch_add(1, Ordering::Relaxed);
                assert_ne!(transition.active, fail_active, "projection failed");
                Ok(())
            });
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                activity.observe(&started("first"));
                activity.settle(None, None).unwrap();
            }));
            assert!(result.is_err());
            assert!(!activity.state.is_poisoned());
            assert!(
                activity
                    .execute(
                        ExecutionOrigin::Autonomous,
                        async { panic!("isolated operation must not run") },
                        |_: &()| None,
                    )
                    .await
                    .is_err()
            );
            activity.observe(&started("later"));
            assert!(matches!(
                activity.settle(None, None),
                Err(AcpRuntimeError::Loop(_))
            ));
            assert_eq!(
                calls.load(Ordering::Relaxed),
                if fail_active { 1 } else { 2 }
            );
        }
    }

    #[test]
    fn projection_reentry_is_rejected_without_deadlock_or_reordering() {
        let owner = Arc::new(std::sync::OnceLock::<SessionActivity>::new());
        let callback_owner = Arc::downgrade(&owner);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let output = calls.clone();
        let activity = SessionActivity::new(move |_| {
            let owner = callback_owner.upgrade().unwrap();
            let activity = owner.get().unwrap();
            assert!(activity.state.try_lock().is_ok());
            assert!(matches!(
                activity.settle(None, None),
                Err(AcpRuntimeError::Loop(_))
            ));
            activity.observe(&started("reentrant"));
            output.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        });
        assert!(owner.set(activity.clone()).is_ok());
        activity.observe(&started("first"));
        activity.settle(None, None).unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 2);
        assert_eq!(activity.state.lock().unwrap().next_id, 1);
    }

    #[tokio::test]
    async fn dropped_execution_isolates_before_another_operation_can_run() {
        let transitions = Arc::new(Mutex::new(Vec::new()));
        let output = transitions.clone();
        let activity = SessionActivity::new(move |transition| {
            output.lock().unwrap().push(transition);
            Ok(())
        });
        let mut execution = Box::pin(activity.execute(
            ExecutionOrigin::Autonomous,
            async {
                activity.observe(&started("first"));
                std::future::pending::<Result<(), AcpRuntimeError>>().await
            },
            |_| None,
        ));
        assert!(futures_util::poll!(execution.as_mut()).is_pending());
        // A concurrent execution must not steal the live interval either.
        assert!(
            activity
                .execute(
                    ExecutionOrigin::Prompt,
                    async { panic!("must not run") },
                    |_: &()| None
                )
                .await
                .is_err()
        );
        drop(execution);
        activity.observe(&started("stale"));
        assert!(matches!(
            activity
                .execute(
                    ExecutionOrigin::Prompt,
                    async { panic!("must not run") },
                    |_: &()| None
                )
                .await,
            Err(AcpRuntimeError::Loop(_))
        ));
        assert_eq!(transitions.lock().unwrap().len(), 1);
        assert!(!activity.state.is_poisoned());
    }

    #[tokio::test]
    async fn exhausted_identity_and_poison_never_resume_projection() {
        let activity = SessionActivity::new(|_| panic!("must not project"));
        activity.state.lock().unwrap().next_id = u64::MAX;
        activity.observe(&started("overflow"));
        assert!(activity.settle(None, None).is_err());
        let poisoned = activity.clone();
        assert!(
            std::thread::spawn(move || {
                let _state = poisoned.state.lock().unwrap();
                panic!("state mutation interrupted");
            })
            .join()
            .is_err()
        );
        assert!(
            activity
                .execute(
                    ExecutionOrigin::Prompt,
                    async { panic!("isolated operation must not run") },
                    |_: &()| None,
                )
                .await
                .is_err()
        );
        activity.observe(&started("after-poison"));
        assert!(matches!(
            activity.settle(None, None),
            Err(AcpRuntimeError::Loop(_))
        ));
    }

    #[tokio::test]
    async fn outcome_callback_unwind_isolates_the_execution_owner() {
        use futures_util::FutureExt;
        let activity = SessionActivity::new(|_| Ok(()));
        let result = std::panic::AssertUnwindSafe(activity.execute(
            ExecutionOrigin::Prompt,
            async {
                activity.observe(&started("first"));
                Ok(())
            },
            |_| panic!("outcome callback failed"),
        ))
        .catch_unwind()
        .await;
        assert!(result.is_err());
        assert!(!activity.state.is_poisoned());
        assert!(activity.settle(None, None).is_err());
        assert!(
            activity
                .execute(
                    ExecutionOrigin::Prompt,
                    async { panic!("must not run") },
                    |_: &()| None
                )
                .await
                .is_err()
        );
    }
}
