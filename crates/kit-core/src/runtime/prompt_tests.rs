//! Deterministic model/tool boundary test for completion during a final turn.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use super::*;
use agentkit_core::{Delta, PartId, PartKind, ToolCallPart, TurnCancellation};
use agentkit_loop::{
    Agent, ModelAdapter, ModelSession, ModelTurn, ModelTurnEvent, ModelTurnResult, TurnRequest,
};
use agentkit_tools_core::{ToolAnnotations, ToolRegistry};
use serde_json::json;
use tokio::sync::Notify;

#[derive(Clone)]
struct Model {
    tasks: TaskManagerHandle,
    release: Arc<Notify>,
    turn: usize,
    answers: [&'static str; 2],
    interruption: Interruption,
    follow_up: crate::modes::FollowUp,
}
#[derive(Clone, Copy)]
enum Interruption {
    None,
    Replayable,
    Irrevocable,
}
struct Turn(VecDeque<ModelTurnEvent>);

impl ModelAdapter for Model {
    type Session = Self;
    async fn start_session(&self, _: SessionConfig) -> Result<Self, LoopError> {
        Ok(self.clone())
    }
}
impl ModelSession for Model {
    type Turn = Turn;
    async fn begin_turn(
        &mut self,
        mut request: TurnRequest,
        _: Option<&TurnCancellation>,
    ) -> Result<Turn, LoopError> {
        self.turn += 1;
        let (items, reason, call) = match self.turn {
            1 => {
                let call = ToolCallPart {
                    id: "gate-call".into(),
                    name: "gate".into(),
                    input: json!({}),
                    metadata: MetadataMap::new(),
                };
                let mut item = Item::text(ItemKind::Assistant, "");
                item.parts = vec![Part::ToolCall(call.clone())];
                (vec![item], FinishReason::ToolCall, Some(call))
            }
            2 => {
                if !self.tasks.list_running().await.is_empty() {
                    // This model turn is now in progress. Finish the tool and wait
                    // for the manager to publish its queued loop update BEFORE
                    // returning the foreground response. No scheduling sleeps.
                    self.release.notify_one();
                    loop {
                        if matches!(
                            self.tasks.next_event().await,
                            Some(agentkit_task_manager::TaskEvent::Completed(_, _))
                        ) {
                            break;
                        }
                    }
                    assert!(self.tasks.list_running().await.is_empty());
                }
                match self.interruption {
                    Interruption::Replayable => {
                        self.interruption = Interruption::None;
                        self.turn -= 1;
                        return Ok(Turn(VecDeque::new())); // premature EOF
                    }
                    Interruption::Irrevocable => {
                        crate::ExecutionModes {
                            persistent: true,
                            ..Default::default()
                        }
                        .apply(&mut request);
                        let mut error =
                            agentkit_loop::inference::StopReason::OutputIrrevocable.error();
                        if let LoopError::ProviderFailure(failure) = &mut error {
                            failure.last_attempt_reason =
                                Some(agentkit_loop::ProviderFailureReason::Protocol);
                        }
                        return Err(error);
                    }
                    Interruption::None => {}
                }
                (
                    vec![Item::text(ItemKind::Assistant, self.answers[0])],
                    FinishReason::Completed,
                    None,
                )
            }
            3 => {
                assert!(
                    !request
                        .transcript
                        .iter()
                        .any(|item| crate::modes::is_marker(item))
                );
                assert!(
                    serde_json::to_string(&request.transcript)
                        .unwrap()
                        .contains("delivered completion")
                );
                (
                    vec![Item::text(ItemKind::Assistant, self.answers[1])],
                    FinishReason::Completed,
                    None,
                )
            }
            _ => panic!("unexpected extra model turn"),
        };
        let mut events = VecDeque::new();
        if let Some(call) = call {
            events.push_back(ModelTurnEvent::ToolCall(call));
        }
        if self.turn > 1 && !self.answers[self.turn - 2].is_empty() {
            events.push_back(ModelTurnEvent::Delta(Delta::BeginPart {
                part_id: PartId::new("answer"),
                kind: PartKind::Text,
            }));
            events.push_back(ModelTurnEvent::Delta(Delta::AppendText {
                part_id: PartId::new("answer"),
                chunk: self.answers[self.turn - 2].into(),
            }));
        }
        let mut finished = Some(ModelTurnEvent::Finished(Box::new(ModelTurnResult {
            model: None,
            response_id: None,
            finish_reason: reason,
            output_items: items.into_iter().map(Arc::new).collect(),
            usage: None,
            metadata: MetadataMap::new(),
        })));
        if self.turn == 2 {
            self.follow_up.stamp(&mut finished);
        }
        events.extend(finished);
        Ok(Turn(events))
    }
}
impl ModelTurn for Turn {
    async fn next_event(
        &mut self,
        _: Option<&TurnCancellation>,
    ) -> Result<Option<ModelTurnEvent>, LoopError> {
        Ok(self.0.pop_front())
    }
}
#[derive(Clone)]
struct ReplacingModel;

impl ModelAdapter for ReplacingModel {
    type Session = Self;
    async fn start_session(&self, config: SessionConfig) -> Result<Self, LoopError> {
        assert!(config.consumer_capabilities.response_attempt_supersession);
        Ok(Self)
    }
}

impl ModelSession for ReplacingModel {
    type Turn = Turn;
    async fn begin_turn(
        &mut self,
        _: TurnRequest,
        _: Option<&TurnCancellation>,
    ) -> Result<Turn, LoopError> {
        Ok(Turn(VecDeque::from([
            ModelTurnEvent::Delta(Delta::BeginPart {
                part_id: PartId::new("old"),
                kind: PartKind::Text,
            }),
            ModelTurnEvent::Delta(Delta::AppendText {
                part_id: PartId::new("old"),
                chunk: "discarded".into(),
            }),
            ModelTurnEvent::ToolCall(ToolCallPart::new("discarded", "gate", json!({}))),
            ModelTurnEvent::ResponseAttemptSuperseded,
            ModelTurnEvent::Finished(Box::new(ModelTurnResult {
                model: None,
                response_id: None,
                finish_reason: FinishReason::Completed,
                output_items: vec![Arc::new(Item::text(ItemKind::Assistant, "replacement"))],
                usage: None,
                metadata: MetadataMap::new(),
            })),
        ])))
    }
}

#[tokio::test]
async fn final_output_session_commits_only_the_replacement() {
    let mut driver = Agent::builder()
        .model(ReplacingModel)
        .input(vec![Item::text(ItemKind::User, "task")])
        .build()
        .unwrap()
        .start(final_output_session("replace"))
        .await
        .unwrap();
    assert_eq!(
        drive_with_tasks(&mut driver, None, None).await.unwrap(),
        "replacement"
    );
    assert!(
        !serde_json::to_string(&driver.snapshot().transcript)
            .unwrap()
            .contains("discarded")
    );
}

struct Gate {
    spec: ToolSpec,
    release: Arc<Notify>,
}
#[async_trait]
impl Tool for Gate {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }
    async fn invoke(
        &self,
        request: ToolRequest,
        _: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        self.release.notified().await;
        Ok(ToolResult {
            result: ToolResultPart {
                call_id: request.call_id,
                output: ToolOutput::Text("delivered completion".into()),
                is_error: false,
                metadata: MetadataMap::new(),
            },
            duration: None,
            metadata: MetadataMap::new(),
        })
    }
}
#[tokio::test]
async fn last_completion_queued_during_final_turn_is_not_lost() {
    assert_eq!(
        detached_reply(
            ["", "resumed final answer"],
            crate::modes::FollowUp::Off,
            Interruption::None
        )
        .await,
        "resumed final answer"
    );
    assert_eq!(
        detached_reply(
            ["foreground answer", ""],
            crate::modes::FollowUp::Off,
            Interruption::None
        )
        .await,
        "foreground answer"
    );
}

#[tokio::test]
async fn persistent_worker_receives_queued_result_before_discovery() {
    assert_eq!(
        detached_reply(
            ["waiting", "processed result"],
            crate::modes::FollowUp::Persistent,
            Interruption::None
        )
        .await,
        "processed result"
    );
}

#[tokio::test]
async fn persistent_headless_protocol_error_consumes_queued_result() {
    assert_eq!(
        detached_reply(
            ["waiting", "recovered"],
            crate::modes::FollowUp::Persistent,
            Interruption::Replayable
        )
        .await,
        "recovered"
    );
}

#[tokio::test]
async fn persistent_headless_irrevocable_output_requires_a_detached_result() {
    assert_eq!(
        detached_reply(
            ["waiting", "recovered"],
            crate::modes::FollowUp::Persistent,
            Interruption::Irrevocable
        )
        .await,
        "recovered"
    );

    let manager = AsyncTaskManager::new();
    let tasks = manager.handle();
    let mut driver = Agent::builder()
        .model(Model {
            tasks: tasks.clone(),
            release: Arc::new(Notify::new()),
            turn: 1, // Skip the tool call: no detached result can arrive.
            answers: ["", ""],
            interruption: Interruption::Irrevocable,
            follow_up: crate::modes::FollowUp::Persistent,
        })
        .task_manager(manager)
        .input(vec![Item::text(ItemKind::User, "start")])
        .build()
        .unwrap()
        .start(SessionConfig::new("empty-probe").without_cache())
        .await
        .unwrap();
    let error = drive_with_tasks(&mut driver, Some(&tasks), None)
        .await
        .unwrap_err();
    let failure = error.provider_failure().unwrap();
    assert_eq!(
        failure.reason,
        agentkit_loop::ProviderFailureReason::Stopped(
            agentkit_loop::inference::StopReason::OutputIrrevocable
        )
    );
    assert_eq!(
        failure.last_attempt_reason,
        Some(agentkit_loop::ProviderFailureReason::Protocol)
    );
}

async fn detached_reply(
    answers: [&'static str; 2],
    follow_up: crate::modes::FollowUp,
    interruption: Interruption,
) -> String {
    let manager = AsyncTaskManager::new()
        .routing(|_: &ToolRequest| RoutingDecision::ForegroundThenDetachAfter(Duration::ZERO));
    let tasks = manager.handle();
    let release = Arc::new(Notify::new());
    let tools = ToolRegistry::new().with(Gate {
        release: release.clone(),
        spec: ToolSpec {
            name: ToolName::new("gate"),
            description: "local gated tool".into(),
            input_schema: json!({"type":"object"}),
            output_schema: None,
            annotations: ToolAnnotations::default(),
            metadata: MetadataMap::new(),
        },
    });
    let mut driver = Agent::builder()
        .model(Model {
            tasks: tasks.clone(),
            release,
            turn: 0,
            answers,
            interruption,
            follow_up,
        })
        .add_tool_source(tools)
        .task_manager(manager)
        .input(vec![Item::text(ItemKind::User, "start")])
        .build()
        .unwrap()
        .start(SessionConfig::new("completion-race").without_cache())
        .await
        .unwrap();
    let output = tokio::time::timeout(
        Duration::from_secs(3),
        drive(
            &mut driver,
            &tasks,
            &CancellationController::new().handle().checkpoint(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(tasks.list_running().await.is_empty());
    output
}

/// Cancels at the real hook transport boundary while model admission is pending.
struct CancelModelAdmission {
    events: Arc<crate::ahp::test_support::Backend>,
    cancellation: CancellationController,
}

impl agenthooksprotocol::adapters::registered::ManagedBackend for CancelModelAdmission {
    fn call(
        &self,
        request: serde_json::Value,
        timeout: Duration,
    ) -> agenthooksprotocol::client::LocalFuture<
        '_,
        Result<serde_json::Value, agenthooksprotocol::client::HookError>,
    > {
        Box::pin(async move {
            let cancels = request["params"]["event"]["type"] == "model.request.before";
            let response = self.events.call(request, timeout).await?;
            if cancels {
                self.cancellation.interrupt();
                // Keep drive_with_tasks suspended until the outer select wins.
                std::future::pending().await
            } else {
                Ok(response)
            }
        })
    }

    fn shutdown(
        &self,
    ) -> agenthooksprotocol::client::LocalFuture<
        '_,
        Result<(), agenthooksprotocol::client::HookError>,
    > {
        self.events.shutdown()
    }
}

#[tokio::test]
async fn persistent_cancellation_emits_cancelled_turn_before_session_end() {
    const ISOLATED: &str = "KIT_AHP_PERSISTENT_CANCEL_TEST";
    if std::env::var(ISOLATED).ok().as_deref() != Some("1") {
        let output = tokio::task::spawn_blocking(|| {
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "runtime::prompt_tests::persistent_cancellation_emits_cancelled_turn_before_session_end", "--nocapture"])
                .env(ISOLATED, "1")
                .env("OPENROUTER_API_KEY", "test-only-key")
                // This endpoint has no models-catalog URL and must never be called.
                .env("OPENROUTER_BASE_URL", "http://127.0.0.1:1/completions")
                .output().unwrap()
        }).await.unwrap();
        assert!(output.status.success(), "{output:?}");
        return;
    }

    use crate::ahp::test_support::{Backend, hooks_with_backend, intercept, observe};
    let root = tempfile::tempdir().unwrap();
    let cancellation = CancellationController::new();
    let events = Arc::new(Backend::default());
    let hooks = hooks_with_backend(
        vec![
            observe(&["turn.start", "turn.end", "session.end"]),
            intercept(&["model.request.before"]),
        ],
        Arc::new(CancelModelAdmission {
            events: events.clone(),
            cancellation: cancellation.clone(),
        }),
    );
    let mut runtime = Runtime::with_session_provider_and_credentials(
        root.path(),
        "test/model",
        ProviderKind::OpenRouter,
        SessionRequest {
            id: "persistent-cancellation".into(),
            resume: false,
            force: false,
        },
        crate::credentials::CredentialStorage::Memory,
    )
    .unwrap();
    Arc::get_mut(&mut runtime).unwrap().hooks = Some(hooks);
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        runtime.run_persistent_interruptible("hello".into(), Some(cancellation.handle())),
    )
    .await
    .unwrap();
    let error = result.unwrap_err();
    assert!(error.contains("cancel"), "{error}");

    let delivered = events.all_events();
    let terminal: Vec<_> = delivered
        .iter()
        .filter(|event| {
            matches!(
                event["type"].as_str(),
                Some("turn.start" | "turn.end" | "session.end")
            )
        })
        .collect();
    assert_eq!(terminal.len(), 3, "{delivered:?}");
    assert_eq!(terminal[0]["type"], "turn.start");
    assert_eq!(terminal[1]["type"], "turn.end");
    assert_eq!(terminal[2]["type"], "session.end");
    assert_eq!(terminal[1]["outcome"], "cancelled");
    assert_eq!(terminal[2]["outcome"], "cancelled");
    assert_eq!(terminal[0]["turn"], terminal[1]["turn"]);
    assert_eq!(terminal[0]["session"], terminal[1]["session"]);
    assert_eq!(terminal[1]["session"], terminal[2]["session"]);
    assert_eq!(events.events("model.request.before").len(), 1);
}

#[derive(Clone)]
struct FailingFollowUp {
    answer: &'static str,
    responses: VecDeque<FinishReason>,
    cancel: bool,
}

impl ModelAdapter for FailingFollowUp {
    type Session = Self;
    async fn start_session(&self, _: SessionConfig) -> Result<Self, LoopError> {
        Ok(self.clone())
    }
}

impl ModelSession for FailingFollowUp {
    type Turn = Turn;
    async fn begin_turn(
        &mut self,
        _: TurnRequest,
        _: Option<&TurnCancellation>,
    ) -> Result<Turn, LoopError> {
        let Some(finish_reason) = self.responses.pop_front() else {
            return Err(if self.cancel {
                LoopError::Cancelled
            } else {
                agentkit_loop::inference::StopReason::QuotaUnavailable.error()
            });
        };
        let text = if finish_reason == FinishReason::Completed {
            self.answer
        } else {
            "partial"
        };
        let mut event = Some(ModelTurnEvent::Finished(Box::new(ModelTurnResult {
            model: None,
            response_id: None,
            finish_reason,
            output_items: vec![Arc::new(Item::text(ItemKind::Assistant, text))],
            usage: None,
            metadata: MetadataMap::new(),
        })));
        crate::modes::FollowUp::Persistent.stamp(&mut event);
        Ok(Turn(event.into_iter().collect()))
    }
}

async fn failing_follow_up(
    answer: &'static str,
    responses: Vec<FinishReason>,
    cancel: bool,
) -> Result<String, LoopError> {
    let manager = background_task_manager();
    let tasks = manager.handle();
    let mut driver = Agent::builder()
        .model(FailingFollowUp {
            answer,
            responses: responses.into(),
            cancel,
        })
        .task_manager(manager)
        .input(vec![Item::text(ItemKind::User, "task")])
        .build()?
        .start(SessionConfig::new("verification"))
        .await?;
    drive_with_tasks(&mut driver, Some(&tasks), None).await
}

#[tokio::test]
async fn persistent_failure_is_not_a_successful_completion() {
    use FinishReason::{Completed, MaxTokens};
    for responses in [
        vec![Completed],
        vec![MaxTokens],
        vec![Completed, MaxTokens],
        vec![Completed, FinishReason::Error],
    ] {
        assert!(matches!(
            failing_follow_up("Updated the file.", responses, false).await,
            Err(LoopError::Provider(_) | LoopError::ProviderFailure(_))
        ));
    }
    assert!(matches!(
        failing_follow_up("", vec![Completed], true).await,
        Err(LoopError::Cancelled)
    ));
}

// Simulate a provider that truncates the first response, then resumes it.
#[derive(Clone)]
struct TruncatingModel(crate::ExecutionModes);

impl ModelAdapter for TruncatingModel {
    type Session = Self;
    async fn start_session(&self, _: SessionConfig) -> Result<Self, LoopError> {
        Ok(self.clone())
    }
}

impl ModelSession for TruncatingModel {
    type Turn = Turn;
    async fn begin_turn(
        &mut self,
        mut request: TurnRequest,
        _: Option<&TurnCancellation>,
    ) -> Result<Turn, LoopError> {
        let (reason, text) = match request.transcript.last().unwrap().kind {
            ItemKind::User => (FinishReason::MaxTokens, "part"),
            ItemKind::Notification => (FinishReason::Completed, " two"),
            _ => panic!("unexpected prompt"),
        };
        let mut event = Some(ModelTurnEvent::Finished(Box::new(ModelTurnResult {
            model: None,
            response_id: None,
            finish_reason: reason,
            output_items: vec![Arc::new(Item::text(ItemKind::Assistant, text))],
            usage: None,
            metadata: MetadataMap::new(),
        })));
        // Only the first inference runs with persistence on. The user
        // disables it before the truncated response finishes.
        if request.transcript.last().unwrap().kind == ItemKind::User {
            self.0.apply(&mut request).stamp(&mut event);
        }
        Ok(Turn(event.into_iter().collect()))
    }
}

#[tokio::test]
async fn persistent_continues_truncation_without_fabricating_user_input() {
    for persistent in [false, true] {
        let mut driver = Agent::builder()
            .model(TruncatingModel(crate::ExecutionModes {
                ultra: true,
                persistent,
            }))
            .input(vec![Item::text(ItemKind::User, "task")])
            .build()
            .unwrap()
            .start(SessionConfig::new("truncated"))
            .await
            .unwrap();
        assert_eq!(
            drive_with_tasks(&mut driver, None, None).await.unwrap(),
            if persistent { "part two" } else { "part" }
        );
        let transcript = driver.snapshot().transcript;
        assert_eq!(
            transcript
                .iter()
                .filter(|item| item.kind == ItemKind::User)
                .count(),
            1
        );
        assert!(!transcript.iter().any(|item| item.kind == ItemKind::System));
    }
}
