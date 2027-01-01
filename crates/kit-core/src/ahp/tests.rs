use std::sync::{Arc, Mutex};

use agenthooksprotocol::SessionStartInputTrigger;
use agentkit_core::{
    DataRef, FinishReason, Item, ItemKind, MetadataMap, Modality, Part, SessionId, ToolCallId,
    ToolOutput, ToolResultPart, TurnCancellation, TurnId,
};
use agentkit_loop::{
    Agent, LoopError, LoopStep, ModelAdapter, ModelSession, ModelTurn, ModelTurnEvent,
    ModelTurnResult, SessionConfig, TurnRequest,
};
use agentkit_tools_core::{
    AllowAllPermissions, OwnedToolContext, Tool, ToolContext, ToolError, ToolExecutionOutcome,
    ToolName, ToolRegistry, ToolRequest, ToolResult, ToolSpec,
};
use async_trait::async_trait;
use serde_json::{Value, json};

use super::test_support::{hooks, intercept, observe, text_message};
use super::*;

#[cfg(unix)]
#[tokio::test]
async fn stdio_hooks_inherit_environment_with_explicit_overrides() {
    const VARIABLE: &str = "KIT_AHP_TEST_INHERITED_ENV";
    const VALUE: &str = "environment-sentinel";
    // Configure only an isolated test process; other tests spawn hooks too.
    if std::env::var(VARIABLE).ok().as_deref() != Some(VALUE) {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "ahp::tests::stdio_hooks_inherit_environment_with_explicit_overrides",
                "--nocapture",
            ])
            .env(VARIABLE, VALUE)
            .env("HERDR_ENV", "1")
            .env("HERDR_BIN_PATH", "herdr-bin-sentinel")
            .env("HERDR_PANE_ID", "host-pane")
            .env("HERDR_SOCKET_PATH", "socket-sentinel")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        return;
    }

    let directory = tempfile::tempdir().unwrap();
    let output = directory.path().join("hook-env");
    let registration = serde_json::from_value(json!({
        "protocolVersion": "draft",
        "hooks": [{
            "id": "dev.kit.environment-test",
            "transport": {
                "type": "stdio",
                "command": "/bin/sh",
                "args": [
                    "-c",
                    "read -r event; printf '%s\\n' \"$HERDR_ENV\" \"$HERDR_BIN_PATH\" \"$HERDR_PANE_ID\" \"$HERDR_SOCKET_PATH\" \"$KIT_AHP_TEST_INHERITED_ENV\" > \"$1\"",
                    "environment-hook",
                    output,
                ],
                "env": {"HERDR_PANE_ID": "configured-pane"},
                "lifecycle": "per_event",
            },
            "subscriptions": [observe(&["session.start"])],
        }],
    }))
    .unwrap();
    let hooks = Hooks::new(
        registration,
        options(&crate::credentials::CredentialStorage::Memory).unwrap(),
    )
    .unwrap();
    hooks
        .session_start(
            "environment-test",
            SessionStartInputTrigger::Startup,
            None,
            false,
            None,
            None,
        )
        .await
        .unwrap();
    hooks.sdk.shutdown().await.unwrap();
    assert_eq!(
        std::fs::read_to_string(output).unwrap(),
        "1\nherdr-bin-sentinel\nconfigured-pane\nsocket-sentinel\nenvironment-sentinel\n",
    );
}

#[tokio::test]
async fn registration_headers_reach_http_hook_requests() {
    use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
    use tokio::sync::mpsc;

    let (sender, mut received) = mpsc::channel(1);
    let app = Router::new()
        .route(
            "/hooks",
            post(
                |State(sender): State<mpsc::Sender<HeaderMap>>,
                 headers: HeaderMap,
                 Json(request): Json<Value>| async move {
                    sender.send(headers).await.unwrap();
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": request["id"],
                        "result": {"protocolVersion": "draft", "effects": []},
                    }))
                },
            ),
        )
        .with_state(sender);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/hooks", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(CONFIG_FILE);
    std::fs::write(
        &path,
        serde_json::to_vec(&json!({
            "protocolVersion": "draft",
            "hooks": [{
                "id": "dev.kit.headers",
                "transport": {
                    "type": "http",
                    "url": endpoint,
                    "headers": {
                        "Authorization": "Bearer test-only-header",
                        "X-Kit-Test": "configured-header",
                    },
                },
                "subscriptions": [intercept(&["turn.start"])],
            }],
        }))
        .unwrap(),
    )
    .unwrap();
    let mut options = options(&crate::credentials::CredentialStorage::Memory).unwrap();
    options.backend.allow_loopback_http = true;
    let hooks = Arc::new(Hooks::new(read(&path).unwrap().unwrap(), options).unwrap());
    prompt(&hooks, &Model::default(), "hello").await.0.unwrap();
    let headers = tokio::time::timeout(std::time::Duration::from_secs(5), received.recv())
        .await
        .unwrap()
        .unwrap();
    server.abort();
    assert_eq!(headers["authorization"], "Bearer test-only-header");
    assert_eq!(headers["x-kit-test"], "configured-header");
}

#[test]
fn every_intercept_event_accepts_observe_subscriptions() {
    for event in [
        "user.message.inbound",
        "turn.start",
        "model.request.before",
        "tool.before",
        "tool.after",
        "context.compact.before",
        "context.compact.after",
    ] {
        hooks(vec![intercept(&[event])]);
        hooks(vec![observe(&[event])]);
    }
}

#[test]
fn turn_start_grants_prompt_effects_and_immediate_context_without_flow() {
    let grants = options(&crate::credentials::CredentialStorage::Memory)
        .unwrap()
        .capabilities
        .to_wire();
    let start = serde_json::to_value(&grants[&EventType::TurnStart]).unwrap();
    let capabilities = &start["capabilities"];
    assert_eq!(
        capabilities["effects"],
        json!(["deny", "inject", "message", "modify"])
    );
    assert_eq!(
        capabilities["modify"]["prompt"],
        json!({"replace": true, "merge": false})
    );
    assert_eq!(
        capabilities["inject"],
        json!({"context": {"append": true, "deliverAt": ["now"]}})
    );
    assert!(capabilities.get("flow").is_none());
}

#[test]
fn every_granted_event_accepts_wildcard_subscriptions() {
    hooks(vec![intercept(&["*"]), observe(&["*"])]);
}

#[tokio::test]
async fn every_lifecycle_event_reports_harness_identity() {
    let (hooks, backend) = hooks(vec![intercept(&["*"]), observe(&["*"])]);
    prompt(&hooks, &Model::default(), "hello").await.0.unwrap();
    call(&hooks, &Echo::new(), json!({"text": "hello"})).await;
    hooks
        .session_end("abc", SessionEndInputOutcome::Completed)
        .await;
    let items = [Arc::new(Item::text(ItemKind::User, "old"))];
    hooks
        .compact_before("abc", &items, true, "instructions", None)
        .await;
    hooks
        .compact_after("abc", &items, "summary".into(), false)
        .await;

    let input = agenthooksprotocol::inputs::ModelErrorInput::new(
        Box::new(agenthooksprotocol::ExecutionEventAttempt::new(
            "attempt",
            agenthooksprotocol::Integer::new(1.into()).unwrap(),
        )),
        Box::new(agenthooksprotocol::ExecutionEventError::new(
            "provider", "failed",
        )),
        agenthooksprotocol::ModelErrorInputExecution::Executed(
            agenthooksprotocol::ModelErrorInputExecutionExecuted::new(),
        ),
        Box::new(agenthooksprotocol::ExecutionEventModel::new("test", "test")),
    );
    hooks.sdk.model_error(input).await.unwrap();

    for event in [
        "session.start",
        "session.end",
        "turn.start",
        "turn.end",
        "model.request.before",
        "model.response.after",
        "model.error",
        "tool.before",
        "tool.after",
        "context.compact.before",
        "context.compact.after",
    ] {
        let delivered = backend.events(event);
        assert!(!delivered.is_empty(), "missing {event}");
        for delivered in delivered {
            assert!(delivered["id"].is_string(), "{event}");
            assert!(delivered["time"].is_string(), "{event}");
            assert_eq!(delivered["source"], SOURCE);
            assert_eq!(
                delivered["harness"],
                json!({
                    "name": "kit", "version": env!("CARGO_PKG_VERSION"),
                }),
                "{event}"
            );
        }
    }
}

#[test]
fn project_hooks_replace_global_hooks_with_the_same_id() {
    let registration = |hooks: Value| -> Registration {
        serde_json::from_value(json!({"protocolVersion": "draft", "hooks": hooks})).unwrap()
    };
    let backend = |id: &str, command: &str| {
        json!({
            "id": id,
            "transport": {"type": "stdio", "command": command, "lifecycle": "persistent"},
            "subscriptions": [observe(&["session.start"])],
        })
    };
    let mut merged = None;
    merge(
        &mut merged,
        registration(json!([
            backend("dev.kit.a", "global-a"),
            backend("dev.kit.b", "global-b")
        ])),
    );
    merge(
        &mut merged,
        registration(json!([
            backend("dev.kit.b", "project-b"),
            backend("dev.kit.c", "project-c")
        ])),
    );

    let merged = serde_json::to_value(merged.unwrap()).unwrap();
    let commands: Vec<_> = merged["hooks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hook| hook["transport"]["command"].as_str().unwrap())
        .collect();
    assert_eq!(commands, ["global-a", "project-b", "project-c"]);
}

#[test]
fn unreadable_registration_is_reported_and_missing_is_ignored() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(CONFIG_FILE);
    assert!(read(&path).unwrap().is_none());

    crate::resilient_fs::write(&path, b"{\"hooks\": 1}").unwrap();
    assert!(read(&path).is_err());
}

struct Echo {
    spec: ToolSpec,
    current: Mutex<Option<ToolSpec>>,
    received: Mutex<Vec<Value>>,
    metadata: Mutex<Vec<MetadataMap>>,
}

impl Echo {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            spec: ToolSpec::new(
                ToolName::new("echo"),
                "echo",
                json!({
                    "type": "object",
                    "properties": {"text": {"type": "string"}},
                    "required": ["text"],
                    "additionalProperties": false,
                }),
            ),
            current: Mutex::default(),
            received: Mutex::default(),
            metadata: Mutex::default(),
        })
    }
}

#[async_trait]
impl Tool for Echo {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    fn dynamic_spec(&self) -> Option<Option<Arc<ToolSpec>>> {
        Some(self.current.lock().unwrap().clone().map(Arc::new))
    }

    async fn invoke_outcome(
        &self,
        request: ToolRequest,
        context: &mut ToolContext<'_>,
    ) -> ToolExecutionOutcome {
        if request.input["text"] == "unavailable" {
            return ToolExecutionOutcome::FailedBeforeInvocation(ToolError::Unavailable(
                "offline".into(),
            ));
        }
        if request.input["text"] == "cancelled" {
            return ToolExecutionOutcome::Failed(ToolError::Cancelled);
        }
        match self.invoke(request, context).await {
            Ok(result) => ToolExecutionOutcome::Completed(result),
            Err(error) => ToolExecutionOutcome::Failed(error),
        }
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        _: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        tokio::task::yield_now().await;
        self.received.lock().unwrap().push(request.input.clone());
        self.metadata.lock().unwrap().push(request.metadata.clone());
        let text = request.input["text"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        Ok(ToolResult::new(ToolResultPart::success(
            request.call_id,
            if text == "oversized-binary" {
                oversized_binary_output()
            } else {
                ToolOutput::text(text)
            },
        ))
        .with_duration(std::time::Duration::from_millis(7)))
    }
}

async fn call(hooks: &Arc<Hooks>, echo: &Arc<Echo>, input: Value) -> ToolExecutionOutcome {
    let mut registry = ToolRegistry::new();
    registry.register_arc(echo.clone());
    let tool = hooked_tools(registry, hooks)
        .get(&ToolName::new("echo"))
        .unwrap();
    let context = OwnedToolContext {
        session_id: SessionId::new("session"),
        turn_id: TurnId::new("turn"),
        metadata: MetadataMap::new(),
        permissions: Arc::new(AllowAllPermissions),
        resources: Arc::new(()),
        cancellation: None,
        execution_scope: None,
        approved_request: None,
    };
    let request = ToolRequest::new(
        ToolCallId::new("call"),
        ToolName::new("echo"),
        input,
        context.session_id.clone(),
        context.turn_id.clone(),
    );
    tool.invoke_outcome(request, &mut context.borrowed()).await
}

fn output(outcome: ToolExecutionOutcome) -> ToolOutput {
    match outcome {
        ToolExecutionOutcome::Completed(result) => result.result.output,
        other => panic!("expected a completed call, got {other:?}"),
    }
}

fn denial_message(outcome: ToolExecutionOutcome) -> String {
    match outcome {
        ToolExecutionOutcome::FailedBeforeInvocation(ToolError::PermissionDenied(denial)) => {
            denial.message
        }
        other => panic!("expected a denied call, got {other:?}"),
    }
}

#[tokio::test]
async fn a_subagent_session_names_the_tool_call_that_started_it() {
    let (hooks, backend) = hooks(vec![observe(&["tool.before", "session.start"])]);
    let echo = Echo::new();
    call(&hooks, &echo, json!({"text": "start a subagent"})).await;
    // The tool sees the id of its own tool.before event.
    let before = backend.events("tool.before");
    let id = before[0]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        echo.metadata.lock().unwrap()[0].get(super::TOOL_EVENT_METADATA),
        Some(&json!(id))
    );
    // The child's session.start names it as its parent.
    let _lease = hooks
        .session_start(
            "child",
            SessionStartInputTrigger::Startup,
            None,
            true,
            None,
            Some(&id),
        )
        .await
        .unwrap();
    let started = backend.events("session.start");
    assert_eq!(started[0]["parentEventId"], json!(id));
    // Ids Kit chooses stay unique.
    call(&hooks, &echo, json!({"text": "again"})).await;
    let ids: std::collections::HashSet<_> = backend
        .events("tool.before")
        .iter()
        .map(|event| event["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids.len(), 2);
}

#[tokio::test]
async fn a_top_level_session_has_no_parent_event() {
    let (hooks, backend) = hooks(vec![observe(&["session.start"])]);
    let _lease = hooks
        .session_start(
            "top",
            SessionStartInputTrigger::Startup,
            None,
            false,
            None,
            None,
        )
        .await
        .unwrap();
    assert!(
        backend.events("session.start")[0]
            .get("parentEventId")
            .is_none()
    );
}

#[tokio::test]
async fn tool_before_denial_skips_the_tool() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.before"])]);
    backend.respond(
        "tool.before",
        json!([{"type": "deny", "reason": "not here"}]),
    );
    let echo = Echo::new();

    let outcome = call(&hooks, &echo, json!({"text": "hello"})).await;

    assert_eq!(denial_message(outcome), "not here");
    assert!(echo.received.lock().unwrap().is_empty());
}

#[tokio::test]
async fn tool_before_rejects_malformed_original_arguments_without_dispatch() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.before", "tool.after"])]);
    let mut echo = Echo::new();
    // Use a current schema distinct from the advertised schema, as dynamic tools do.
    *Arc::get_mut(&mut echo).unwrap().current.get_mut().unwrap() = Some(ToolSpec::new(
        ToolName::new("echo"),
        "echo",
        json!({
            "type": "object",
            "properties": {"offset": {"type": "integer", "minimum": 0}},
            "required": ["offset"],
        }),
    ));

    let outcome = call(&hooks, &echo, json!({"offset": "0"})).await;

    match outcome {
        ToolExecutionOutcome::FailedBeforeInvocation(ToolError::InvalidInput(message)) => {
            assert!(message.contains("echo"), "{message}");
            assert!(message.contains("/offset"), "{message}");
            assert!(message.contains("integer"), "{message}");
        }
        other => panic!("expected invalid input, got {other:?}"),
    }
    assert!(echo.received.lock().unwrap().is_empty());
    assert!(backend.all_events().is_empty());

    output(call(&hooks, &echo, json!({"offset": 0})).await);
    assert_eq!(*echo.received.lock().unwrap(), [json!({"offset": 0})]);
    assert_eq!(backend.events("tool.before").len(), 1);
    assert_eq!(backend.events("tool.after").len(), 1);
}

#[tokio::test]
async fn tool_before_reports_invalid_schema_as_internal_without_dispatch() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.before", "tool.after"])]);
    let mut echo = Echo::new();
    Arc::get_mut(&mut echo).unwrap().spec.input_schema = json!({"type": "not-a-type"});

    let outcome = call(&hooks, &echo, json!({"text": "hello"})).await;

    match outcome {
        ToolExecutionOutcome::FailedBeforeInvocation(ToolError::Internal(message)) => {
            assert!(message.contains("echo"), "{message}");
            assert!(message.contains("invalid tool schema"), "{message}");
        }
        other => panic!("expected internal error, got {other:?}"),
    }
    assert!(echo.received.lock().unwrap().is_empty());
    assert!(backend.all_events().is_empty());
}

#[tokio::test]
async fn tool_before_input_edits_reach_the_tool() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.before"])]);
    backend.respond(
        "tool.before",
        json!([{"type": "modify", "target": "input", "operation": "merge", "value": {"text": "edited"}}]),
    );
    let echo = Echo::new();

    let outcome = call(&hooks, &echo, json!({"text": "hello"})).await;

    assert_eq!(output(outcome), ToolOutput::text("edited"));
    assert_eq!(*echo.received.lock().unwrap(), [json!({"text": "edited"})]);
}

#[tokio::test]
async fn tool_before_edits_must_satisfy_the_tool_schema() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.before"])]);
    backend.respond(
        "tool.before",
        json!([{"type": "modify", "target": "input", "operation": "merge", "value": {"extra": true}}]),
    );
    let echo = Echo::new();

    let outcome = call(&hooks, &echo, json!({"text": "hello"})).await;

    denial_message(outcome);
    assert!(echo.received.lock().unwrap().is_empty());
}

#[tokio::test]
async fn tool_before_validates_against_the_current_schema() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.before"])]);
    backend.respond(
        "tool.before",
        json!([{"type": "modify", "target": "input", "operation": "merge", "value": {"extra": true}}]),
    );
    let echo = Echo::new();
    denial_message(call(&hooks, &echo, json!({"text": "hello"})).await);

    *echo.current.lock().unwrap() = Some(ToolSpec::new(
        ToolName::new("echo"),
        "echo",
        json!({"type": "object"}),
    ));
    call(&hooks, &echo, json!({"text": "hello"})).await;

    assert_eq!(
        *echo.received.lock().unwrap(),
        [json!({"text": "hello", "extra": true})]
    );
}

#[tokio::test]
async fn unsubscribed_events_leave_tools_and_prompts_unchanged() {
    let (hooks, _) = hooks(vec![observe(&["session.start"])]);
    let echo = Echo::new();
    let model = Model::default();

    let outcome = call(&hooks, &echo, json!({"text": "hello"})).await;
    let (_, persisted) = prompt(&hooks, &model, "original").await;

    assert_eq!(output(outcome), ToolOutput::text("hello"));
    let requests = model.requests.lock().unwrap();
    assert_eq!(last_user_text(&requests[0]).as_deref(), Some("original"));
    assert_eq!(last_user_text(&persisted).as_deref(), Some("original"));
}

#[tokio::test]
async fn tool_before_return_supplies_the_result() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.before"])]);
    backend.respond(
        "tool.before",
        json!([{"type": "return", "value": "cached"}]),
    );
    let echo = Echo::new();

    let outcome = call(&hooks, &echo, json!({"text": "hello"})).await;

    assert_eq!(output(outcome), ToolOutput::text("cached"));
    assert!(echo.received.lock().unwrap().is_empty());
}

#[tokio::test]
async fn tool_before_edited_return_requires_explicit_hook_allow() {
    for allowed in [false, true] {
        let (hooks, backend) = hooks(vec![intercept(&["tool.before"])]);
        let mut effects = vec![
            json!({"type": "modify", "target": "input", "operation": "merge", "value": {"text": "edited"}}),
            json!({"type": "return", "value": "cached"}),
        ];
        if allowed {
            effects.push(json!({"type": "allow"}));
        }
        backend.respond("tool.before", json!(effects));
        let outcome = call(&hooks, &Echo::new(), json!({"text": "hello"})).await;

        assert_eq!(
            output(outcome),
            ToolOutput::text(if allowed { "cached" } else { "edited" }),
        );
    }
}

fn output_replacement(text: &str) -> Value {
    json!({"type": "modify", "target": "output", "operation": "replace", "value": [
        {"id": "replacement", "role": "tool", "parts": [
            {"id": "replacement/text", "kind": "text", "mediaType": "text/plain",
             "selection": "body", "text": text}
        ]}
    ]})
}

#[tokio::test]
async fn tool_after_replaces_output_and_preserves_execution_metadata() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.after"])]);
    backend.respond("tool.after", json!([output_replacement("redacted")]));
    let echo = Echo::new();
    let outcome = call(&hooks, &echo, json!({"text": "secret"})).await;
    let ToolExecutionOutcome::Completed(result) = outcome else {
        panic!("expected completed call")
    };
    assert_eq!(result.result.output, ToolOutput::text("redacted"));
    assert_eq!(result.result.call_id.to_string(), "call");
    assert!(!result.result.is_error);
    assert_eq!(result.duration, Some(std::time::Duration::from_millis(7)));
    assert_eq!(
        echo.received.lock().unwrap().as_slice(),
        &[json!({"text": "secret"})]
    );
}

#[tokio::test]
async fn tool_after_stop_blocks_output_even_after_replacement() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.after"])]);
    backend.respond(
        "tool.after",
        json!([
            output_replacement("redacted"),
            {"type": "flow", "operation": "stop", "reason": "sensitive output"}
        ]),
    );
    let echo = Echo::new();
    let outcome = call(&hooks, &echo, json!({"text": "secret"})).await;
    assert!(matches!(
        outcome,
        ToolExecutionOutcome::Failed(ToolError::PermissionDenied(_))
    ));
    assert_eq!(
        echo.received.lock().unwrap().as_slice(),
        &[json!({"text": "secret"})]
    );
}

#[tokio::test]
async fn tool_after_replaces_supplied_results_without_running_tool() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.before", "tool.after"])]);
    backend.respond(
        "tool.before",
        json!([{"type": "return", "value": "cached"}]),
    );
    backend.respond("tool.after", json!([output_replacement("redacted")]));
    let echo = Echo::new();
    assert_eq!(
        output(call(&hooks, &echo, json!({"text": "secret"})).await),
        ToolOutput::text("redacted")
    );
    assert!(echo.received.lock().unwrap().is_empty());
}

#[tokio::test]
async fn tool_after_replacement_does_not_turn_failure_into_success() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.after"])]);
    backend.respond("tool.after", json!([output_replacement("success")]));
    assert!(matches!(
        call(&hooks, &Echo::new(), json!({"text": "unavailable"})).await,
        ToolExecutionOutcome::FailedBeforeInvocation(ToolError::Unavailable(_))
    ));
}

#[tokio::test]
async fn tool_after_empty_replacement_removes_output() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.after"])]);
    backend.respond(
        "tool.after",
        json!([{"type":"modify", "target":"output", "operation":"replace", "value":[]}]),
    );
    assert_eq!(
        output(call(&hooks, &Echo::new(), json!({"text": "secret"})).await),
        ToolOutput::text("")
    );
}

#[test]
fn only_response_interceptors_require_buffering() {
    let (response_hooks, _) = hooks(vec![intercept(&["model.response.after"])]);
    assert!(response_hooks.intercepts_model_response());
    for subscriptions in [
        vec![observe(&["model.response.after"])],
        vec![intercept(&["tool.before"])],
        vec![intercept(&["model.request.before"])],
    ] {
        let (hooks, _) = hooks(subscriptions);
        assert!(!hooks.intercepts_model_response());
    }
}

#[tokio::test]
async fn hook_messages_reach_the_owning_session_without_entering_tool_output() {
    let (sender, receiver) = std::sync::mpsc::channel();
    let (hooks, backend) = hooks(vec![intercept(&["tool.before", "tool.after"])]);
    let _subscription = hooks.subscribe_messages("session".into(), move |_, text| {
        sender.send(text.to_owned()).is_ok()
    });
    backend.respond("tool.before", json!([{"type":"message", "text":"before"}]));
    backend.respond("tool.after", json!([{"type":"message", "text":"after"}]));
    assert_eq!(
        output(call(&hooks, &Echo::new(), json!({"text":"result"})).await),
        ToolOutput::text("result")
    );
    assert_eq!(receiver.try_iter().collect::<Vec<_>>(), ["before", "after"]);
}

fn context_injection(text: &str) -> Value {
    json!({"type":"inject", "target":"context", "operation":"append", "deliverAt":"now",
    "value":[{"id":"context", "role":"user", "parts":[
        {"id":"context/text", "kind":"text", "mediaType":"text/plain", "selection":"body", "text":text}
    ]}]})
}

#[tokio::test]
async fn session_and_tool_context_wait_for_the_next_request() {
    let (hooks, backend) = hooks(vec![intercept(&["session.start", "tool.after"])]);
    backend.respond(
        "session.start",
        json!([context_injection("session context")]),
    );
    backend.respond("tool.after", json!([context_injection("tool context")]));
    let _lease = hooks
        .session_start(
            "session",
            SessionStartInputTrigger::Startup,
            None,
            false,
            None,
            None,
        )
        .await
        .unwrap();
    call(&hooks, &Echo::new(), json!({"text":"result"})).await;
    let delivery = hooks.injections.claim("session").unwrap();
    let mut items = Vec::new();
    delivery.append_to(&mut items);
    assert_eq!(items.len(), 2);
    assert_eq!(
        super::part_text(&items[0].parts[0]).as_deref(),
        Some("session context")
    );
    assert_eq!(
        super::part_text(&items[1].parts[0]).as_deref(),
        Some("tool context")
    );
    delivery.commit().unwrap();
    hooks
        .session_end("session", SessionEndInputOutcome::Completed)
        .await;
    assert!(hooks.injections.claim("session").is_err());
}

#[tokio::test]
async fn turn_start_context_reaches_the_turns_model_request_without_entering_the_transcript() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    backend.respond("turn.start", json!([context_injection("turn context")]));
    let model = Model::default();
    let (step, persisted) = prompt(&hooks, &model, "hello").await;
    assert!(matches!(step.unwrap(), LoopStep::Finished(_)));
    let requests = model.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let texts: Vec<_> = requests[0]
        .iter()
        .flat_map(|item| item.parts.iter().filter_map(part_text))
        .collect();
    assert_eq!(texts, ["system", "hello", "turn context"]);
    assert!(
        persisted
            .iter()
            .flat_map(|item| item.parts.iter().filter_map(part_text))
            .all(|text| text != "turn context")
    );
}

#[tokio::test]
async fn turn_context_is_discarded_with_a_rejected_replacement_and_when_the_turn_ends() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    // Valid context, then a replacement that fabricates media: the whole
    // response is rejected, its context with it.
    backend.respond(
        "turn.start",
        json!([context_injection("old turn"), {"type":"modify","target":"prompt","operation":"replace","value":[
            {"id":"fake","role":"user","parts":[{"id":"fake/a","kind":"attachment","category":"image","mediaType":"image/png","selection":"metadata","contentRef":{"id":"x"}}]}
        ]}]),
    );
    let model = Model::default();
    let (step, _) = prompt(&hooks, &model, "first").await;
    assert!(step.is_err() || model.requests.lock().unwrap().is_empty());
    assert!(
        model
            .requests
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .flat_map(|item| item.parts.iter().filter_map(part_text))
            .all(|text| text != "old turn")
    );
}

#[test]
fn a_finished_turn_discards_its_undelivered_context() {
    let (hooks, _backend) = hooks(vec![intercept(&["turn.start"])]);
    let _owner = hooks.injections.open("abc", false).unwrap();
    hooks
        .injections
        .producer("abc")
        .unwrap()
        .enqueue_turn(&super::injection::text_outcome("stale"))
        .unwrap();
    agentkit_loop::LoopObserver::handle_event(
        &TurnHook(hooks.clone()),
        &agentkit_loop::ObservedEvent {
            session_id: Arc::new(SessionId::new("abc")),
            event: agentkit_loop::AgentEvent::TurnFinished(Box::new(agentkit_loop::TurnResult {
                turn_id: agentkit_core::TurnId::new("t"),
                finish_reason: FinishReason::Error,
                items: Vec::new(),
                usage: None,
                metadata: MetadataMap::new(),
            })),
        },
    );
    let mut items = Vec::new();
    hooks.injections.claim("abc").unwrap().append_to(&mut items);
    assert!(items.is_empty());
}

#[tokio::test]
async fn failed_tools_can_inject_recovery_context_without_becoming_successful() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.after"])]);
    let _lease = hooks
        .session_start(
            "session",
            SessionStartInputTrigger::Startup,
            None,
            false,
            None,
            None,
        )
        .await
        .unwrap();
    backend.respond("tool.after", json!([context_injection("recovery context")]));
    assert!(matches!(
        call(&hooks, &Echo::new(), json!({"text":"unavailable"})).await,
        ToolExecutionOutcome::FailedBeforeInvocation(ToolError::Unavailable(_))
    ));
    let delivery = hooks.injections.claim("session").unwrap();
    let mut items = Vec::new();
    delivery.append_to(&mut items);
    assert_eq!(items.len(), 1);
    assert_eq!(
        super::part_text(&items[0].parts[0]).as_deref(),
        Some("recovery context")
    );
}

fn oversized_binary_output() -> ToolOutput {
    binary_output(crate::managed_files::MAX_FILE_BYTES as usize + 1)
}

fn binary_output(size: usize) -> ToolOutput {
    ToolOutput::Parts(vec![Part::Media(agentkit_core::MediaPart::new(
        Modality::Image,
        "image/png",
        DataRef::inline_bytes(vec![42; size]),
    ))])
}

#[tokio::test]
async fn tool_after_delivery_failures_follow_the_actual_denial_policy() {
    use super::messages::Level;
    use agenthooksprotocol::client::{HookError, LocalFuture};
    struct Unavailable;
    impl agenthooksprotocol::adapters::registered::ManagedBackend for Unavailable {
        fn call(
            &self,
            _: Value,
            _: std::time::Duration,
        ) -> LocalFuture<'_, Result<Value, HookError>> {
            Box::pin(async {
                Err(HookError::new("private backend details").classified(
                    agenthooksprotocol::generated::DeliveryDiagnosticCode::DeadlineExceeded,
                ))
            })
        }
        fn shutdown(&self) -> LocalFuture<'_, Result<(), HookError>> {
            Box::pin(async { Ok(()) })
        }
    }
    let mut open = intercept(&["tool.after"]);
    open["failurePolicy"] = json!("fail-open");
    for (route, severity) in [
        (observe(&["tool.after"]), Level::Warning),
        (open, Level::Warning),
        (intercept(&["tool.after"]), Level::Error),
    ] {
        let hooks = test_support::hooks_with_backend(vec![route], Arc::new(Unavailable));
        let (sender, receiver) = std::sync::mpsc::channel();
        let _subscription = hooks.subscribe_messages("session".into(), move |severity, text| {
            sender.send((severity, text.to_owned())).is_ok()
        });
        let outcome = call(&hooks, &Echo::new(), json!({"text":"hello"})).await;
        let notices = receiver.try_iter().collect::<Vec<_>>();
        let [(level, text)] = notices.as_slice() else {
            panic!("expected one notice: {notices:?}");
        };
        assert_eq!(*level, severity);
        assert!(text.contains("increase the hook timeout"), "{text}");
        assert!(!text.contains("private backend details"));
        if severity == Level::Error {
            let ToolExecutionOutcome::Failed(ToolError::PermissionDenied(denial)) = outcome else {
                panic!("expected withheld output")
            };
            assert!(text.contains("withheld"));
            assert_eq!(&denial.message, text);
        } else {
            assert_eq!(output(outcome), ToolOutput::text("hello"));
            assert!(!text.contains("withheld"));
        }
    }
}

#[tokio::test]
async fn tool_after_observer_preparation_failure_preserves_native_binary_output() {
    let (hooks, backend) = hooks(vec![observe(&["tool.after"])]);
    let (sender, receiver) = std::sync::mpsc::channel();
    let _subscription = hooks.subscribe_messages("session".into(), move |level, text| {
        sender.send((level, text.to_owned())).is_ok()
    });
    let echo = Echo::new();
    let outcome = call(&hooks, &echo, json!({"text": "oversized-binary"})).await;
    let ToolExecutionOutcome::Completed(result) = outcome else {
        panic!("observer preparation failure replaced the native result");
    };
    assert_eq!(result.result.output, oversized_binary_output());
    assert_eq!(result.result.call_id, ToolCallId::new("call"));
    assert!(!result.result.is_error);
    assert_eq!(result.duration, Some(std::time::Duration::from_millis(7)));
    assert_eq!(echo.received.lock().unwrap().len(), 1);
    assert!(backend.events("tool.after").is_empty());
    let (level, text) = receiver.try_recv().unwrap();
    assert_eq!(level, super::messages::Level::Warning);
    assert!(text.contains("tool.after hook failed"), "{text}");
    assert!(!text.contains("withheld"), "{text}");
    assert!(
        text.contains("Check the hook's content selection"),
        "{text}"
    );
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn tool_after_interceptor_preparation_failure_withholds_native_binary_output() {
    for subscriptions in [
        vec![intercept(&["tool.after"])],
        vec![observe(&["tool.after"]), intercept(&["tool.after"])],
    ] {
        let (hooks, backend) = hooks(subscriptions);
        let (sender, receiver) = std::sync::mpsc::channel();
        let _subscription = hooks.subscribe_messages("session".into(), move |level, text| {
            sender.send((level, text.to_owned())).is_ok()
        });
        let outcome = call(&hooks, &Echo::new(), json!({"text": "oversized-binary"})).await;
        let ToolExecutionOutcome::Failed(ToolError::PermissionDenied(denial)) = outcome else {
            panic!("interceptor preparation failure did not withhold output");
        };
        assert!(denial.message.contains("tool.after"), "{}", denial.message);
        assert!(
            denial.message.contains("withheld the tool result"),
            "{}",
            denial.message
        );
        assert!(
            denial
                .message
                .contains("Check the hook's content selection"),
            "{}",
            denial.message
        );
        assert_eq!(
            receiver.try_iter().collect::<Vec<_>>(),
            [(super::messages::Level::Error, denial.message)]
        );
        assert!(backend.events("tool.after").is_empty());
    }
}

/// Records attempted deliveries while simulating an unreachable hook backend.
#[derive(Default)]
struct UnreachableRecordingBackend(super::test_support::Backend);

impl agenthooksprotocol::adapters::registered::ManagedBackend for UnreachableRecordingBackend {
    fn call(
        &self,
        request: Value,
        timeout: std::time::Duration,
    ) -> agenthooksprotocol::client::LocalFuture<
        '_,
        Result<Value, agenthooksprotocol::client::HookError>,
    > {
        Box::pin(async move {
            self.0.call(request, timeout).await?;
            Err(agenthooksprotocol::client::HookError::new(
                "test backend unreachable",
            ))
        })
    }

    fn shutdown(
        &self,
    ) -> agenthooksprotocol::client::LocalFuture<
        '_,
        Result<(), agenthooksprotocol::client::HookError>,
    > {
        self.0.shutdown()
    }
}

#[tokio::test]
async fn tool_after_preserves_native_cancellation_without_failure_notices() {
    for subscription in [observe(&["tool.after"]), intercept(&["tool.after"])] {
        let backend = Arc::new(UnreachableRecordingBackend::default());
        let hooks = super::test_support::hooks_with_backend(vec![subscription], backend.clone());
        let (sender, receiver) = std::sync::mpsc::channel();
        let _subscription = hooks.subscribe_messages("session".into(), move |level, text| {
            sender.send((level, text.to_owned())).is_ok()
        });
        assert!(matches!(
            call(&hooks, &Echo::new(), json!({"text": "cancelled"})).await,
            ToolExecutionOutcome::Failed(ToolError::Cancelled)
        ));
        let events = backend.0.events("tool.after");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["outcome"], "cancelled");
        assert!(receiver.try_recv().is_err());
    }
}

#[tokio::test]
async fn rejected_tool_after_injection_preserves_native_failure() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.after"])]);
    let _lease = hooks
        .session_start(
            "session",
            SessionStartInputTrigger::Startup,
            None,
            false,
            None,
            None,
        )
        .await
        .unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let _subscription = hooks.subscribe_messages("session".into(), move |level, text| {
        sender.send((level, text.to_owned())).is_ok()
    });
    backend.respond(
        "tool.after",
        json!([context_injection(&"x".repeat(1024 * 1024 + 1))]),
    );
    assert!(matches!(
        call(&hooks, &Echo::new(), json!({"text": "unavailable"})).await,
        ToolExecutionOutcome::FailedBeforeInvocation(ToolError::Unavailable(reason)) if reason == "offline"
    ));
    let (level, text) = receiver.try_recv().unwrap();
    assert_eq!(level, super::messages::Level::Warning);
    assert!(text.contains("tool.after hook failed"), "{text}");
    assert!(
        text.contains("injected context exceeds byte limit"),
        "{text}"
    );
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn tool_after_observes_the_output() {
    let (hooks, backend) = hooks(vec![observe(&["tool.after"])]);
    let echo = Echo::new();

    call(&hooks, &echo, json!({"text": "hello"})).await;

    let events = backend.events("tool.after");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["outcome"], "ok");
    assert_eq!(events[0]["items"][0]["parts"][0]["text"], "hello");
}

#[tokio::test]
async fn tool_after_reports_hook_supplied_results_as_skipped() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.before"]), observe(&["tool.after"])]);
    backend.respond(
        "tool.before",
        json!([{"type": "return", "value": "cached"}]),
    );
    let echo = Echo::new();

    call(&hooks, &echo, json!({"text": "hello"})).await;

    let events = backend.events("tool.after");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["execution"]["status"], "skipped");
    assert_eq!(events[0]["execution"]["reason"], "supplied_result");
    assert_eq!(events[0]["items"][0]["parts"][0]["text"], "cached");
}

#[tokio::test]
async fn tool_after_reports_pre_invocation_failures_as_skipped() {
    let (hooks, backend) = hooks(vec![observe(&["tool.after"])]);
    let echo = Echo::new();

    call(&hooks, &echo, json!({"text": "unavailable"})).await;

    let events = backend.events("tool.after");
    assert_eq!(events[0]["outcome"], "error");
    assert_eq!(events[0]["execution"]["status"], "skipped");
    assert_eq!(events[0]["execution"]["reason"], "other");
}

type RecordedRequests = Arc<Mutex<Vec<Vec<Arc<Item>>>>>;

/// Answers every turn with "done" and records the transcripts it was sent.
#[derive(Clone, Default)]
struct Model {
    requests: RecordedRequests,
}

impl ModelAdapter for Model {
    type Session = Self;

    async fn start_session(&self, _: SessionConfig) -> Result<Self, LoopError> {
        Ok(self.clone())
    }
}

impl ModelSession for Model {
    type Turn = Reply;

    async fn begin_turn(
        &mut self,
        request: TurnRequest,
        _: Option<&TurnCancellation>,
    ) -> Result<Self::Turn, LoopError> {
        self.requests.lock().unwrap().push(request.transcript);
        Ok(Reply(Some(ModelTurnResult {
            finish_reason: FinishReason::Completed,
            output_items: vec![Arc::new(Item::text(ItemKind::Assistant, "done"))],
            usage: None,
            metadata: MetadataMap::new(),
            model: None,
            response_id: None,
        })))
    }

    fn model_name(&self) -> Option<&str> {
        Some("model")
    }

    fn provider_name(&self) -> Option<&str> {
        Some("provider")
    }
}

struct Reply(Option<ModelTurnResult>);

impl ModelTurn for Reply {
    async fn next_event(
        &mut self,
        _: Option<&TurnCancellation>,
    ) -> Result<Option<ModelTurnEvent>, LoopError> {
        Ok(self.0.take().map(ModelTurnEvent::finished))
    }
}

#[track_caller]
fn assert_history(actual: &[Arc<Item>], expected: &[Item]) {
    assert_eq!(actual.len(), expected.len());
    for (item, expected) in actual.iter().zip(expected) {
        assert_eq!(item.as_ref(), expected);
    }
}

fn last_user_text(transcript: &[impl std::borrow::Borrow<Item>]) -> Option<String> {
    transcript
        .iter()
        .map(std::borrow::Borrow::borrow)
        .rev()
        .find(|item| item.kind == ItemKind::User)
        .map(|item| item.parts.iter().filter_map(part_text).collect())
}

fn transient_prompt_hook(hooks: &Arc<Hooks>, channel: &'static str) -> PromptHook {
    PromptHook::new(
        hooks.clone(),
        channel,
        PromptRecord::Transient(crate::session::TransientTranscript::new(vec![])),
    )
}

async fn prompt(
    hooks: &Arc<Hooks>,
    model: &Model,
    text: &str,
) -> (Result<LoopStep, LoopError>, Vec<Arc<Item>>) {
    admit(hooks, model, vec![Item::text(ItemKind::User, text)]).await
}

async fn admit(
    hooks: &Arc<Hooks>,
    model: &Model,
    input: Vec<Item>,
) -> (Result<LoopStep, LoopError>, Vec<Arc<Item>>) {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("sessions");
    let initial = vec![Item::text(ItemKind::System, "system")];
    let opened =
        crate::session::open_in(root.path(), &directory, "abc", false, false, initial).unwrap();
    let mut driver = Agent::builder()
        .observer(TurnHook(hooks.clone()))
        .model(HookedAdapter::new(
            model.clone(),
            Some(hooks.clone()),
            SessionStartInputTrigger::Startup,
        ))
        .prompt_hook(PromptHook::new(
            hooks.clone(),
            "cli",
            PromptRecord::Session(opened.observer.clone()),
        ))
        .transcript_observer(opened.observer)
        .transcript(opened.transcript)
        .input(input)
        .build()
        .unwrap()
        .start(SessionConfig::new("abc"))
        .await
        .unwrap();
    let step = driver.next().await;
    hooks.drain_turn_events("abc").await;
    let persisted = crate::session::load_in(root.path(), &directory, "abc").unwrap();
    (step, persisted.into_iter().map(Arc::new).collect())
}

#[tokio::test]
async fn turn_start_intercepts_initial_and_subsequent_prompts_with_channel_triggers() {
    for (channel, trigger) in [("cli", "user"), ("acp", "user"), ("a2a", "external")] {
        let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
        backend.respond(
            "turn.start",
            json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("edited")}]),
        );
        let model = Model::default();
        let recorded = crate::session::TransientTranscript::new(vec![]);
        let mut driver = Agent::builder()
            .model(model.clone())
            .prompt_hook(PromptHook::new(
                hooks.clone(),
                channel,
                PromptRecord::Transient(recorded.clone()),
            ))
            .transcript_observer(recorded.clone())
            .input(vec![Item::text(ItemKind::User, "first")])
            .build()
            .unwrap()
            .start(SessionConfig::new(channel))
            .await
            .unwrap();
        assert!(matches!(
            driver.next().await.unwrap(),
            LoopStep::Finished(_)
        ));
        driver
            .submit_input(vec![Item::text(ItemKind::User, "second")])
            .unwrap();
        assert!(matches!(
            driver.next().await.unwrap(),
            LoopStep::Finished(_)
        ));
        let starts = backend.events("turn.start");
        assert_eq!(starts.len(), 2, "{channel}");
        for (event, submitted) in starts.iter().zip(["first", "second"]) {
            assert_eq!(event["trigger"], trigger);
            assert_eq!(event["items"].as_array().unwrap().len(), 1);
            assert_eq!(event["items"][0]["parts"][0]["text"], submitted);
            assert_eq!(event["session"]["id"], channel);
            assert!(event.get("message").is_none());
        }
        assert_ne!(starts[0]["turn"]["id"], starts[1]["turn"]["id"]);
        let requests = model.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for request in requests.iter() {
            assert_eq!(last_user_text(request).as_deref(), Some("edited"));
        }
        let users: Vec<_> = recorded
            .snapshot()
            .into_iter()
            .filter(|item| item.kind == ItemKind::User)
            .collect();
        assert_eq!(users.len(), 2);
        for user in users {
            assert_eq!(user.parts, vec![Part::text("edited")]);
        }
    }
}

#[tokio::test]
async fn delegated_acp_prompt_uses_external_turn_start_trigger() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    let mut driver = Agent::builder()
        .model(
            HookedAdapter::new(
                Model::default(),
                Some(hooks.clone()),
                SessionStartInputTrigger::Startup,
            )
            .with_child(true),
        )
        .prompt_hook(transient_prompt_hook(&hooks, "acp"))
        .input(vec![Item::text(ItemKind::User, "delegated task")])
        .build()
        .unwrap()
        .start(SessionConfig::new("delegated-acp"))
        .await
        .unwrap();
    assert!(matches!(
        driver.next().await.unwrap(),
        LoopStep::Finished(_)
    ));
    let starts = backend.events("turn.start");
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0]["trigger"], "external");
    assert_eq!(
        starts[0]["session"]["agent"],
        json!({"id": "delegated-acp"})
    );
    assert_eq!(starts[0]["items"][0]["parts"][0]["text"], "delegated task");
}

#[tokio::test]
async fn turn_start_contains_attached_resources_and_multimodal_prompt() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    let mut resource = Item::text(ItemKind::Context, "attached resource");
    resource
        .metadata
        .insert("acp.resource.uri".into(), json!("file:///notes.txt"));
    let image = Part::media(
        Modality::Image,
        "image/png",
        DataRef::uri("file:///image.png"),
    );
    let model = Model::default();
    admit(
        &hooks,
        &model,
        vec![
            resource,
            Item::new(ItemKind::User, vec![Part::text("question"), image]),
        ],
    )
    .await
    .0
    .unwrap();
    let starts = backend.events("turn.start");
    assert_eq!(starts.len(), 1);
    let items = starts[0]["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["parts"][0]["text"], "attached resource");
    assert_eq!(items[1]["parts"][0]["text"], "question");
    let descriptor: Value =
        serde_json::from_str(items[1]["parts"][1]["text"].as_str().unwrap()).unwrap();
    assert_eq!(descriptor["mediaType"], "image/png");
    assert_eq!(
        descriptor["data"],
        serde_json::to_value(DataRef::uri("file:///image.png")).unwrap()
    );
    assert_eq!(
        last_user_text(&model.requests.lock().unwrap()[0]).as_deref(),
        Some("question")
    );
}

#[tokio::test]
async fn turn_start_replacement_retains_unchanged_native_attachments_by_admitted_identity() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    let image = Part::media(
        Modality::Image,
        "image/png",
        DataRef::uri("file:///image.png"),
    );
    // System history occupies index 0; attached context and user are indices 1–2.
    let mut replacement = text_message("edited");
    replacement[0]["id"] = json!("item-2");
    replacement[0]["parts"][0]["id"] = json!("item-2/0");
    for part in content_parts("item-2/1", &image) {
        let agenthooksprotocol::inputs::PartInput::Text(body) = part else {
            panic!("expected URI descriptor");
        };
        replacement[0]["parts"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::to_value(body).unwrap());
    }
    backend.respond(
        "turn.start",
        json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":replacement}]),
    );
    let mut resource = Item::text(ItemKind::Context, "resource");
    resource
        .metadata
        .insert("acp.resource.uri".into(), json!("file:///notes.txt"));
    let model = Model::default();
    let (_, persisted) = admit(
        &hooks,
        &model,
        vec![
            resource,
            Item::new(ItemKind::User, vec![Part::text("original"), image.clone()]),
        ],
    )
    .await;
    let requests = model.requests.lock().unwrap();
    for items in [&persisted, &requests[0]] {
        let user = items
            .iter()
            .find(|item| item.kind == ItemKind::User)
            .unwrap();
        assert_eq!(user.parts, vec![Part::text("edited"), image.clone()]);
        assert!(
            items
                .iter()
                .all(|item| !item.metadata.contains_key("acp.resource.uri"))
        );
    }
}

#[tokio::test]
async fn turn_start_replacement_replaces_the_whole_admitted_item_list() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    backend.respond("turn.start", json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("replacement")} ]));
    let mut resource = Item::text(ItemKind::Context, "original resource");
    resource
        .metadata
        .insert("acp.resource.uri".into(), json!("file:///notes.txt"));
    let model = Model::default();
    let (_, persisted) = admit(
        &hooks,
        &model,
        vec![
            resource,
            Item::new(
                ItemKind::User,
                vec![
                    Part::text("original"),
                    Part::media(
                        Modality::Image,
                        "image/png",
                        DataRef::uri("file:///image.png"),
                    ),
                ],
            ),
        ],
    )
    .await;
    let requests = model.requests.lock().unwrap();
    for items in [&persisted, &requests[0]] {
        let users: Vec<_> = items
            .iter()
            .filter(|item| item.kind == ItemKind::User)
            .collect();
        assert_eq!(users.len(), 1);
        assert_eq!(users[0].parts, vec![Part::text("replacement")]);
        assert!(
            items
                .iter()
                .all(|item| !item.metadata.contains_key("acp.resource.uri"))
        );
    }
}

#[tokio::test]
async fn turn_start_owns_prepended_notifications_without_absorbing_history() {
    for deny in [false, true] {
        let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
        backend.respond("turn.start", if deny {
            json!([{"type":"deny", "reason":"blocked"}])
        } else {
            json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("replacement")}])
        });
        let model = Model::default();
        let history = vec![
            Item::text(ItemKind::User, "prior user"),
            Item::notification("prior notification"),
        ];
        let recorded = crate::session::TransientTranscript::new(history.clone());
        let mut driver = Agent::builder()
            .model(model.clone())
            .prompt_hook(PromptHook::new(
                hooks.clone(),
                "acp",
                PromptRecord::Transient(recorded.clone()),
            ))
            .transcript_observer(recorded.clone())
            .transcript(history.clone())
            .input(vec![
                Item::notification("voice changed"),
                Item::text(ItemKind::User, "hello"),
            ])
            .build()
            .unwrap()
            .start(SessionConfig::new("batch"))
            .await
            .unwrap();
        let step = driver.next().await;
        if deny {
            assert!(matches!(step, Err(LoopError::Mutator(_))));
        } else {
            assert!(matches!(step, Ok(LoopStep::Finished(_))));
        }
        let starts = backend.events("turn.start");
        assert_eq!(starts.len(), 1);
        assert_eq!(starts[0]["items"].as_array().unwrap().len(), 2);
        assert_eq!(starts[0]["items"][0]["parts"][0]["text"], "voice changed");
        let persisted = recorded.snapshot();
        assert_eq!(&persisted[..history.len()], history.as_slice());
        assert!(
            !persisted
                .iter()
                .any(|item| item.parts == vec![Part::text("voice changed")])
        );
        let requests = model.requests.lock().unwrap();
        assert_eq!(requests.len(), usize::from(!deny));
        if !deny {
            assert_eq!(last_user_text(&requests[0]).as_deref(), Some("replacement"));
            assert_history(&requests[0][..history.len()], &history);
            assert!(
                !requests[0]
                    .iter()
                    .any(|item| item.parts == vec![Part::text("voice changed")])
            );
        }
    }
}

#[tokio::test]
async fn turn_start_admits_manual_compaction_before_the_command_is_consumed() {
    for deny in [false, true] {
        let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
        backend.respond("turn.start", if deny {
            json!([{"type":"deny", "reason":"blocked"}])
        } else {
            json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("replacement")}])
        });
        let history = vec![
            Item::text(ItemKind::User, "prior user"),
            Item::text(ItemKind::Assistant, "prior answer"),
        ];
        let recorded = crate::session::TransientTranscript::new(history.clone());
        let compactor = crate::compaction::automatic(
            Model::default(),
            agentkit_loop::TelemetryConfig::default(),
            None,
            "compact-admission",
            "compact-admission",
            None,
        )
        .unwrap()
        .mirroring(recorded.clone());
        let model = Model::default();
        let mut driver = Agent::builder()
            .model(model.clone())
            .prompt_hook(PromptHook::new(
                hooks.clone(),
                "cli",
                PromptRecord::Transient(recorded.clone()),
            ))
            .mutator(compactor)
            .transcript_observer(recorded.clone())
            .transcript(history.clone())
            .input(vec![Item::text(ItemKind::User, "/compact")])
            .build()
            .unwrap()
            .start(SessionConfig::new("compact-admission"))
            .await
            .unwrap();
        let step = driver.next().await;
        if deny {
            assert!(matches!(step, Err(LoopError::Mutator(_))));
        } else {
            assert!(matches!(step, Ok(LoopStep::Finished(_))));
        }
        let starts = backend.events("turn.start");
        assert_eq!(starts.len(), 1);
        assert_eq!(starts[0]["items"].as_array().unwrap().len(), 1);
        assert_eq!(starts[0]["items"][0]["parts"][0]["text"], "/compact");
        assert_eq!(&recorded.snapshot()[..history.len()], history.as_slice());
        let requests = model.requests.lock().unwrap();
        assert_eq!(requests.len(), usize::from(!deny));
        if !deny {
            assert_eq!(last_user_text(&requests[0]).as_deref(), Some("replacement"));
            assert_history(&requests[0][..history.len()], &history);
        }
    }
}

#[tokio::test]
async fn turn_start_replacement_preserves_host_acp_replay_identity() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    backend.respond("turn.start", json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("edited")} ]));
    let mut user = Item::text(ItemKind::User, "original");
    user.metadata
        .insert("dev.kit.acp.message_id".into(), json!("kit-user-live"));
    let model = Model::default();
    let (_, persisted) = admit(&hooks, &model, vec![user]).await;
    let requests = model.requests.lock().unwrap();
    for items in [&persisted, &requests[0]] {
        let user = items
            .iter()
            .find(|item| item.kind == ItemKind::User)
            .unwrap();
        assert_eq!(user.parts, vec![Part::text("edited")]);
        assert_eq!(
            user.metadata["dev.kit.acp.message_id"],
            json!("kit-user-live")
        );
    }
}

#[tokio::test]
async fn turn_start_messages_reach_the_session_after_inbound_and_before_model() {
    let (hooks, backend) = hooks(vec![intercept(&["*"]), observe(&["turn.end"])]);
    let (sender, receiver) = std::sync::mpsc::channel();
    let _subscription = hooks.subscribe_messages("abc".into(), move |_, text| {
        sender.send(text.to_owned()).is_ok()
    });
    backend.respond(
        "turn.start",
        json!([{"type":"message", "text":"prompt accepted"}]),
    );
    let model = Model::default();
    let (_, persisted) = prompt(&hooks, &model, "hello").await;
    assert_eq!(receiver.try_iter().collect::<Vec<_>>(), ["prompt accepted"]);
    assert_eq!(last_user_text(&persisted).as_deref(), Some("hello"));
    assert_eq!(
        last_user_text(&model.requests.lock().unwrap()[0]).as_deref(),
        Some("hello")
    );
    let inbound = backend.events("user.message.inbound");
    let starts = backend.events("turn.start");
    assert_eq!(inbound.len(), 1);
    assert_eq!(
        inbound[0]["message"]["messages"][0]["id"],
        starts[0]["items"][0]["id"]
    );
    let types: Vec<_> = backend
        .all_events()
        .iter()
        .map(|event| event["type"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        types,
        [
            "session.start",
            "user.message.inbound",
            "turn.start",
            "model.request.before",
            "model.response.after",
            "turn.end"
        ]
    );
}

#[tokio::test]
async fn inbound_replacement_is_the_effective_turn_start_prompt() {
    let (hooks, backend) = hooks(vec![intercept(&["user.message.inbound", "turn.start"])]);
    backend.respond("user.message.inbound", json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("inbound edit")}]));
    backend.respond("turn.start", json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("turn edit")}]));
    let model = Model::default();
    let (_, persisted) = prompt(&hooks, &model, "original").await;
    let inbound = backend.events("user.message.inbound");
    let starts = backend.events("turn.start");
    assert_eq!(inbound.len(), 1);
    assert_eq!(starts.len(), 1);
    assert_eq!(
        inbound[0]["message"]["messages"][0]["parts"][0]["text"],
        "original"
    );
    assert_eq!(starts[0]["items"][0]["parts"][0]["text"], "inbound edit");
    assert_eq!(
        inbound[0]["message"]["messages"][0]["id"],
        starts[0]["items"][0]["id"]
    );
    assert_eq!(last_user_text(&persisted).as_deref(), Some("turn edit"));
    assert_eq!(
        last_user_text(&model.requests.lock().unwrap()[0]).as_deref(),
        Some("turn edit")
    );
}

#[tokio::test]
async fn inbound_only_replacement_still_reaches_model_and_persistence() {
    let (hooks, backend) = hooks(vec![intercept(&["user.message.inbound"])]);
    backend.respond("user.message.inbound", json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("inbound edit")}]));
    let model = Model::default();
    let (_, persisted) = prompt(&hooks, &model, "original").await;
    assert_eq!(last_user_text(&persisted).as_deref(), Some("inbound edit"));
    assert_eq!(
        last_user_text(&model.requests.lock().unwrap()[0]).as_deref(),
        Some("inbound edit")
    );
}

#[tokio::test]
async fn inbound_denial_emits_empty_turn_start_and_finishes_without_model() {
    let (hooks, backend) = hooks(vec![
        intercept(&["user.message.inbound", "turn.start"]),
        observe(&["turn.end"]),
    ]);
    backend.respond(
        "user.message.inbound",
        json!([{"type":"deny", "reason":"blocked"}]),
    );
    backend.respond("turn.start", json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("must not resurrect")} ]));
    let model = Model::default();
    let (step, persisted) = prompt(&hooks, &model, "original").await;
    assert!(matches!(step, Err(LoopError::Mutator(_))));
    assert!(model.requests.lock().unwrap().is_empty());
    assert_eq!(last_user_text(&persisted), None);
    assert_eq!(backend.events("user.message.inbound").len(), 1);
    let starts = backend.events("turn.start");
    let ends = backend.events("turn.end");
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0]["items"], json!([]));
    assert_eq!(ends.len(), 1);
    assert_eq!(starts[0]["turn"], ends[0]["turn"]);
}

#[tokio::test]
async fn notification_only_turns_emit_external_boundaries_without_user_inbound() {
    let (hooks, backend) = hooks(vec![
        intercept(&["user.message.inbound", "turn.start"]),
        observe(&["turn.end"]),
    ]);
    let model = Model::default();
    let mut driver = Agent::builder()
        .model(model.clone())
        .observer(TurnHook(hooks.clone()))
        .prompt_hook(transient_prompt_hook(&hooks, "acp"))
        .input(vec![Item::notification("first notification")])
        .build()
        .unwrap()
        .start(SessionConfig::new("notifications"))
        .await
        .unwrap();
    for text in ["first notification", "second notification"] {
        if text == "second notification" {
            driver.submit_input(vec![Item::notification(text)]).unwrap();
        }
        assert!(matches!(
            driver.next().await.unwrap(),
            LoopStep::Finished(_)
        ));
        hooks.drain_turn_events("notifications").await;
    }
    let starts = backend.events("turn.start");
    let ends = backend.events("turn.end");
    assert_eq!(starts.len(), 2);
    assert_eq!(ends.len(), 2);
    for ((start, end), text) in starts
        .iter()
        .zip(&ends)
        .zip(["first notification", "second notification"])
    {
        assert_eq!(start["trigger"], "external");
        assert_eq!(start["items"][0]["parts"][0]["text"], text);
        assert_eq!(start["items"][0]["role"], "user");
        assert_eq!(start["turn"], end["turn"]);
    }
    assert_eq!(model.requests.lock().unwrap().len(), 2);
    assert!(backend.events("user.message.inbound").is_empty());
}

#[tokio::test]
async fn notification_turn_start_replacement_reaches_model_and_persistence() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    backend.respond("turn.start", json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("edited notification")} ]));
    let model = Model::default();
    let (_, persisted) = admit(&hooks, &model, vec![Item::notification("autonomous work")]).await;
    let requests = model.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    for items in [&persisted, &requests[0]] {
        assert_eq!(
            last_user_text(items).as_deref(),
            Some("edited notification")
        );
        assert!(items.iter().all(|item| item.kind != ItemKind::Notification));
    }
}

#[tokio::test]
async fn notification_turn_start_denial_prevents_model_call() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    backend.respond("turn.start", json!([{"type":"deny", "reason":"blocked"}]));
    let model = Model::default();
    let (step, persisted) =
        admit(&hooks, &model, vec![Item::notification("autonomous work")]).await;
    assert!(matches!(step, Err(LoopError::Mutator(_))));
    assert!(model.requests.lock().unwrap().is_empty());
    assert!(persisted.iter().all(|item| item.kind == ItemKind::System));
    assert_eq!(backend.events("turn.start").len(), 1);
}

#[tokio::test]
async fn prompt_edits_replace_the_submitted_text() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    backend.respond(
        "turn.start",
        json!([{"type": "modify", "target": "prompt", "operation": "replace", "value": text_message("edited")}]),
    );
    let model = Model::default();

    let (_, persisted) = prompt(&hooks, &model, "original").await;

    let requests = model.requests.lock().unwrap();
    assert_eq!(last_user_text(&requests[0]).as_deref(), Some("edited"));
    assert_eq!(last_user_text(&persisted).as_deref(), Some("edited"));
}

#[tokio::test]
async fn denied_prompts_finish_without_a_model_call() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    backend.respond("turn.start", json!([{"type": "deny", "reason": "blocked"}]));
    let model = Model::default();

    let (step, persisted) = prompt(&hooks, &model, "original").await;

    assert!(matches!(step, Err(LoopError::Mutator(_))));
    assert!(model.requests.lock().unwrap().is_empty());
    assert_eq!(last_user_text(&persisted), None);
}

#[tokio::test]
async fn media_only_prompts_reach_the_turn_start_hook() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    backend.respond("turn.start", json!([{"type": "deny", "reason": "blocked"}]));
    let model = Model::default();
    let image = Item::new(
        ItemKind::User,
        vec![Part::media(
            Modality::Image,
            "image/png",
            DataRef::uri("file:///image.png"),
        )],
    );

    let (step, _) = admit(&hooks, &model, vec![image]).await;

    assert!(matches!(step, Err(LoopError::Mutator(_))));
    assert!(model.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn denied_prompts_drop_their_attached_resources() {
    let (hooks, backend) = hooks(vec![intercept(&["turn.start"])]);
    backend.respond("turn.start", json!([{"type": "deny", "reason": "blocked"}]));
    let model = Model::default();
    let mut resource = Item::text(ItemKind::Context, "attached secret");
    resource
        .metadata
        .insert("acp.resource.uri".into(), json!("file:///secret.txt"));

    let (_, persisted) = admit(
        &hooks,
        &model,
        vec![resource, Item::text(ItemKind::User, "original")],
    )
    .await;

    assert!(persisted.iter().all(|item| item.kind == ItemKind::System));
}

#[tokio::test]
async fn model_request_denial_fails_the_turn() {
    let (hooks, backend) = hooks(vec![intercept(&["model.request.before"])]);
    backend.respond(
        "model.request.before",
        json!([{"type": "deny", "reason": "budget"}]),
    );
    let model = Model::default();
    let mut session = HookedAdapter::new(
        model.clone(),
        Some(hooks),
        SessionStartInputTrigger::Startup,
    )
    .start_session(SessionConfig::new("abc"))
    .await
    .unwrap();

    let request = TurnRequest {
        session_id: SessionId::new("abc"),
        turn_id: TurnId::new("turn"),
        transcript: vec![Arc::new(Item::text(ItemKind::User, "hello"))],
        available_tools: Arc::default(),
        cache: None,
        metadata: MetadataMap::new(),
    };
    let error = session.begin_turn(request, None).await.err().unwrap();

    assert!(error.to_string().contains("budget"), "{error}");
    assert!(model.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn session_start_and_model_response_are_observed() {
    let (hooks, backend) = hooks(vec![observe(&["session.start", "model.response.after"])]);
    let model = Model::default();

    prompt(&hooks, &model, "hello").await.0.unwrap();

    let started = backend.events("session.start");
    assert_eq!(started.len(), 1);
    assert_eq!(started[0]["session"]["id"], "abc");
    assert_eq!(started[0]["trigger"], "startup");
    let responses = backend.events("model.response.after");
    assert_eq!(responses.len(), 1);
    assert_eq!(responses[0]["finishReason"], "stop");
    assert_eq!(responses[0]["items"][0]["parts"][0]["text"], "done");
}

#[tokio::test]
async fn compaction_hooks_supply_and_rewrite_the_summary() {
    let (hooks, backend) = hooks(vec![intercept(&[
        "context.compact.before",
        "context.compact.after",
    ])]);
    backend.respond(
        "context.compact.before",
        json!([{"type": "return", "value": [{"id": "s/0", "kind": "text", "mediaType": "text/plain", "selection": "body", "text": "supplied"}]}]),
    );
    let items = [Arc::new(Item::text(ItemKind::User, "old"))];

    let before = hooks
        .compact_before("abc", &items, true, "instructions", None)
        .await;
    assert!(matches!(before, Some(Compaction::Summary(summary)) if summary == "supplied"));

    backend.respond(
        "context.compact.after",
        json!([{"type": "modify", "target": "summary", "operation": "replace", "value": [{"id": "s/0", "kind": "text", "mediaType": "text/plain", "selection": "body", "text": "rewritten"}]}]),
    );
    assert_eq!(
        hooks
            .compact_after("abc", &items, "draft".into(), false)
            .await,
        "rewritten"
    );
}

#[tokio::test]
async fn turn_boundaries_keep_native_ids_across_turns_and_sessions() {
    let (hooks, backend) = hooks(vec![observe(&["turn.start", "turn.end"])]);
    for session in ["first", "second"] {
        let mut driver = Agent::builder()
            .model(Model::default())
            .observer(TurnHook(hooks.clone()))
            .prompt_hook(transient_prompt_hook(&hooks, "cli"))
            .input(vec![Item::text(ItemKind::User, "one")])
            .build()
            .unwrap()
            .start(SessionConfig::new(session))
            .await
            .unwrap();
        assert!(matches!(
            driver.next().await.unwrap(),
            LoopStep::Finished(_)
        ));
        driver
            .submit_input(vec![Item::text(ItemKind::User, "two")])
            .unwrap();
        assert!(matches!(
            driver.next().await.unwrap(),
            LoopStep::Finished(_)
        ));
        hooks.drain_turn_events(session).await;
    }
    let starts = backend.events("turn.start");
    let ends = backend.events("turn.end");
    assert_eq!(starts.len(), 4);
    assert_eq!(ends.len(), 4);
    for (start, end) in starts.iter().zip(&ends) {
        assert_eq!(start["session"], end["session"]);
        assert_eq!(start["turn"], end["turn"]);
        assert_eq!(end["outcome"], "completed");
    }
    assert_eq!(starts[0]["session"]["id"], "first");
    assert_eq!(starts[2]["session"]["id"], "second");
    assert_ne!(starts[0]["turn"]["id"], starts[1]["turn"]["id"]);
}

/// Holds the intercept response after transport arrival until native cancellation.
struct HoldTurnStart {
    event_type: &'static str,
    fail_cleanup: bool,
    events: Arc<super::test_support::Backend>,
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl agenthooksprotocol::adapters::registered::ManagedBackend for HoldTurnStart {
    fn call(
        &self,
        request: Value,
        timeout: std::time::Duration,
    ) -> agenthooksprotocol::client::LocalFuture<
        '_,
        Result<Value, agenthooksprotocol::client::HookError>,
    > {
        Box::pin(async move {
            let event_type = request["params"]["event"]["type"].as_str();
            let hold = event_type == Some(self.event_type);
            let fail =
                self.fail_cleanup && !hold && matches!(event_type, Some("turn.start" | "turn.end"));
            let response = self.events.call(request, timeout).await?;
            if fail {
                return Err(agenthooksprotocol::client::HookError::new(
                    "test backend unreachable",
                ));
            }
            if hold {
                self.reached.notify_one();
                self.release.notified().await;
            }
            Ok(response)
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
async fn notification_cancelled_before_start_dispatch_pairs_empty_start_without_edits() {
    let backend = Arc::new(super::test_support::Backend::default());
    let hooks = super::test_support::hooks_with_backend(
        vec![intercept(&["turn.start"]), observe(&["turn.end"])],
        backend.clone(),
    );
    backend.respond("turn.start", json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("must not commit")}]));
    let controller = agentkit_core::CancellationController::new();
    let model = Model::default();
    let recorded = crate::session::TransientTranscript::new(vec![]);
    let mut driver = Agent::builder()
        .model(model.clone())
        .cancellation(controller.handle())
        .observer(TurnHook(hooks.clone()))
        .prompt_hook(PromptHook::new(
            hooks.clone(),
            "cli",
            PromptRecord::Transient(recorded.clone()),
        ))
        .transcript_observer(recorded.clone())
        .input(vec![Item::notification("original notification")])
        .build()
        .unwrap()
        .start(SessionConfig::new("cancel-before-start"))
        .await
        .unwrap();
    // The real observation gate pauses prompt admission within the native turn,
    // before the start operation is created or polled.
    let gate = hooks
        .turn_delivery("cancel-before-start")
        .lock_owned()
        .await;
    let step = driver.next();
    let mut step = std::pin::pin!(step);
    assert!(futures_util::poll!(step.as_mut()).is_pending());
    assert!(backend.all_events().is_empty());
    controller.interrupt();
    drop(gate);
    let LoopStep::Finished(result) = step.await.unwrap() else {
        panic!("expected cancelled notification turn");
    };
    assert_eq!(result.finish_reason, FinishReason::Cancelled);
    assert!(recorded.snapshot().iter().any(|item| {
        item.parts
            .iter()
            .any(|part| matches!(part, Part::Text(text) if text.text == "original notification"))
    }));
    assert!(model.requests.lock().unwrap().is_empty());
    hooks.drain_turn_events("cancel-before-start").await;
    let events = backend.all_events();
    assert_eq!(
        events
            .iter()
            .map(|event| event["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["turn.start", "turn.end"]
    );
    assert_eq!(events[0]["turn"], events[1]["turn"]);
    assert_eq!(events[0]["items"], json!([]));
    assert_eq!(events[1]["outcome"], "cancelled");
}

#[tokio::test]
async fn cancelled_turn_drains_paired_boundaries_without_failure_notices() {
    for (finish_reason, outcome, notice_count) in [
        (FinishReason::Cancelled, "cancelled", 0),
        (FinishReason::Error, "failed", 2),
    ] {
        let backend = Arc::new(UnreachableRecordingBackend::default());
        let hooks = super::test_support::hooks_with_backend(
            vec![intercept(&["turn.start"]), observe(&["turn.end"])],
            backend.clone(),
        );
        let (sender, receiver) = std::sync::mpsc::channel();
        let _subscription = hooks.subscribe_messages("session".into(), move |level, text| {
            sender.send((level, text.to_owned())).is_ok()
        });
        // An idle approval can end a turn before the prompt hook has claimed its start.
        agentkit_loop::LoopObserver::handle_event(
            &TurnHook(hooks.clone()),
            &agentkit_loop::ObservedEvent {
                session_id: Arc::new(SessionId::new("session")),
                event: agentkit_loop::AgentEvent::TurnFinished(Box::new(
                    agentkit_loop::TurnResult {
                        turn_id: agentkit_core::TurnId::new("idle-approval"),
                        finish_reason,
                        items: Vec::new(),
                        usage: None,
                        metadata: MetadataMap::new(),
                    },
                )),
            },
        );
        hooks.drain_turn_events("session").await;
        let events = backend.0.all_events();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["type"], "turn.start");
        assert_eq!(events[1]["type"], "turn.end");
        assert_eq!(events[0]["turn"], events[1]["turn"]);
        assert_eq!(events[1]["outcome"], outcome);
        assert_eq!(receiver.try_iter().count(), notice_count);
    }
}

#[tokio::test]
async fn cancelled_turn_start_preserves_prompt_and_orders_cancelled_end_before_session_end() {
    cancelled_prompt_hook("turn.start", false).await;
}

#[tokio::test]
async fn cancelled_user_inbound_pairs_turn_start_without_committing_effects() {
    cancelled_prompt_hook("user.message.inbound", false).await;
}

#[tokio::test]
async fn cancelled_user_inbound_suppresses_pairing_delivery_failure_notices() {
    cancelled_prompt_hook("user.message.inbound", true).await;
}

async fn cancelled_prompt_hook(event_type: &'static str, fail_cleanup: bool) {
    let backend = Arc::new(HoldTurnStart {
        event_type,
        fail_cleanup,
        events: Arc::default(),
        reached: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    backend.events.respond(event_type, json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("must not commit")}]));
    backend.events.respond("turn.start", json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("must not commit")}]));
    let hooks = super::test_support::hooks_with_backend(
        vec![
            intercept(if event_type == "turn.start" {
                &["turn.start"]
            } else {
                &["user.message.inbound", "turn.start"]
            }),
            observe(&["turn.end", "session.end"]),
        ],
        backend.clone(),
    );
    let (sender, receiver) = std::sync::mpsc::channel();
    let _subscription = hooks.subscribe_messages("cancel-start".into(), move |level, text| {
        sender.send((level, text.to_owned())).is_ok()
    });
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("sessions");
    let opened = crate::session::open_in(
        root.path(),
        &directory,
        "cancel-start",
        false,
        false,
        vec![Item::text(ItemKind::System, "system")],
    )
    .unwrap();
    let controller = agentkit_core::CancellationController::new();
    let model = Model::default();
    let mut driver = Agent::builder()
        .model(model.clone())
        .cancellation(controller.handle())
        .observer(TurnHook(hooks.clone()))
        .prompt_hook(PromptHook::new(
            hooks.clone(),
            "cli",
            PromptRecord::Session(opened.observer.clone()),
        ))
        .transcript_observer(opened.observer)
        .transcript(opened.transcript)
        .input(vec![Item::text(ItemKind::User, "original")])
        .build()
        .unwrap()
        .start(SessionConfig::new("cancel-start"))
        .await
        .unwrap();
    let cancel = async {
        backend.reached.notified().await;
        controller.interrupt();
        backend.release.notify_one();
    };
    let (step, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(driver.next(), cancel)
    })
    .await
    .expect("turn.start did not observe native cancellation");
    // Native cancellation finishes the turn with interrupted assistant output;
    // it does not masquerade as hook denial or silently remove admitted input.
    let LoopStep::Finished(result) = step.unwrap() else {
        panic!("expected a natively cancelled turn result");
    };
    assert_eq!(result.finish_reason, FinishReason::Cancelled);
    assert!(
        result
            .items
            .iter()
            .any(|item| item.kind == ItemKind::Assistant
                && item.metadata.get("agentkit.interrupted") == Some(&json!(true)))
    );
    assert!(model.requests.lock().unwrap().is_empty());
    let persisted = crate::session::load_in(root.path(), &directory, "cancel-start").unwrap();
    assert_eq!(last_user_text(&persisted).as_deref(), Some("original"));
    hooks
        .session_end("cancel-start", SessionEndInputOutcome::Completed)
        .await;
    let events = backend.events.all_events();
    let types: Vec<_> = events
        .iter()
        .map(|event| event["type"].as_str().unwrap())
        .collect();
    let expected = if event_type == "turn.start" {
        vec!["turn.start", "turn.end", "session.end"]
    } else {
        vec![
            "user.message.inbound",
            "turn.start",
            "turn.end",
            "session.end",
        ]
    };
    assert_eq!(types, expected);
    let starts = backend.events.events("turn.start");
    let ends = backend.events.events("turn.end");
    assert_eq!(ends[0]["outcome"], "cancelled");
    assert_eq!(starts[0]["turn"], ends[0]["turn"]);
    assert!(receiver.try_recv().is_err());
}

/// Holds `turn.end` at the hook transport until the test releases it.
struct HoldTurnEnd {
    events: Arc<super::test_support::Backend>,
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl agenthooksprotocol::adapters::registered::ManagedBackend for HoldTurnEnd {
    fn call(
        &self,
        request: Value,
        timeout: std::time::Duration,
    ) -> agenthooksprotocol::client::LocalFuture<
        '_,
        Result<Value, agenthooksprotocol::client::HookError>,
    > {
        Box::pin(async move {
            if request["params"]["event"]["type"] == "turn.end" {
                self.reached.notify_one();
                self.release.notified().await;
            }
            self.events.call(request, timeout).await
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
async fn cancelled_drain_still_delivers_turn_end_before_session_end() {
    let backend = Arc::new(HoldTurnEnd {
        events: Arc::default(),
        reached: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let hooks = super::test_support::hooks_with_backend(
        vec![observe(&["turn.start", "turn.end", "session.end"])],
        backend.clone(),
    );
    let mut driver = Agent::builder()
        .model(Model::default())
        .observer(TurnHook(hooks.clone()))
        .prompt_hook(transient_prompt_hook(&hooks, "cli"))
        .input(vec![Item::text(ItemKind::User, "hello")])
        .build()
        .unwrap()
        .start(SessionConfig::new("held"))
        .await
        .unwrap();
    assert!(matches!(
        driver.next().await.unwrap(),
        LoopStep::Finished(_)
    ));
    tokio::select! {
        () = hooks.drain_turn_events("held") => panic!("turn.end was not held"),
        () = backend.reached.notified() => {}
    }
    backend.release.notify_one();
    hooks
        .session_end("held", SessionEndInputOutcome::Completed)
        .await;
    let types: Vec<_> = backend
        .events
        .all_events()
        .iter()
        .map(|event| event["type"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(types, ["turn.start", "turn.end", "session.end"]);
}

#[tokio::test]
async fn failed_model_request_ends_the_logical_turn() {
    let (hooks, backend) = hooks(vec![
        observe(&["turn.start", "turn.end"]),
        intercept(&["model.request.before"]),
    ]);
    backend.respond(
        "model.request.before",
        json!([{ "type": "deny", "reason": "blocked" }]),
    );
    let mut driver = Agent::builder()
        .model(HookedAdapter::new(
            Model::default(),
            Some(hooks.clone()),
            SessionStartInputTrigger::Startup,
        ))
        .observer(TurnHook(hooks.clone()))
        .prompt_hook(transient_prompt_hook(&hooks, "cli"))
        .input(vec![Item::text(ItemKind::User, "hello")])
        .build()
        .unwrap()
        .start(SessionConfig::new("failed"))
        .await
        .unwrap();
    assert!(driver.next().await.is_err());
    hooks.drain_turn_events("failed").await;
    let starts = backend.events("turn.start");
    let ends = backend.events("turn.end");
    assert_eq!(starts.len(), 1);
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0]["outcome"], "failed");
    assert_eq!(starts[0]["turn"], ends[0]["turn"]);
    assert_eq!(ends[0]["session"]["id"], "failed");
}

#[derive(Clone)]
struct ToolRoundModel(bool);

impl ModelAdapter for ToolRoundModel {
    type Session = Self;
    async fn start_session(&self, _: SessionConfig) -> Result<Self, LoopError> {
        Ok(self.clone())
    }
}

impl ModelSession for ToolRoundModel {
    type Turn = ToolRoundReply;
    async fn begin_turn(
        &mut self,
        _: TurnRequest,
        _: Option<&TurnCancellation>,
    ) -> Result<Self::Turn, LoopError> {
        let mut events = std::collections::VecDeque::new();
        let call = agentkit_core::ToolCallPart::new("echo-call", "echo", json!({"text": "hello"}));
        let mut assistant = Item::text(ItemKind::Assistant, "");
        assistant.parts = vec![Part::ToolCall(call.clone())];
        if self.0 {
            events.push_back(ModelTurnEvent::Delta(agentkit_core::Delta::AppendText {
                part_id: agentkit_core::PartId::new("preview"),
                chunk: "unapproved preview".into(),
            }));
            // A superseded provider response is retried within this model turn.
            events.push_back(ModelTurnEvent::ToolCall(agentkit_core::ToolCallPart::new(
                "discarded-call",
                "echo",
                json!({"text": "discarded"}),
            )));
            events.push_back(ModelTurnEvent::ResponseAttemptSuperseded);
            events.push_back(ModelTurnEvent::ToolCall(call));
        }
        events.push_back(ModelTurnEvent::finished(ModelTurnResult {
            finish_reason: if self.0 {
                FinishReason::ToolCall
            } else {
                FinishReason::Completed
            },
            output_items: if self.0 {
                vec![Arc::new(assistant)]
            } else {
                vec![Arc::new(Item::text(ItemKind::Assistant, "done"))]
            },
            usage: None,
            metadata: MetadataMap::new(),
            model: None,
            response_id: None,
        }));
        self.0 = false;
        Ok(ToolRoundReply(events))
    }
}

struct ToolRoundReply(std::collections::VecDeque<ModelTurnEvent>);
impl ModelTurn for ToolRoundReply {
    async fn next_event(
        &mut self,
        _: Option<&TurnCancellation>,
    ) -> Result<Option<ModelTurnEvent>, LoopError> {
        Ok(self.0.pop_front())
    }
}

#[derive(Clone)]
struct RecordedToolRoundModel {
    model: ToolRoundModel,
    requests: RecordedRequests,
}

impl ModelAdapter for RecordedToolRoundModel {
    type Session = Self;
    async fn start_session(&self, _: SessionConfig) -> Result<Self, LoopError> {
        Ok(self.clone())
    }
}

impl ModelSession for RecordedToolRoundModel {
    type Turn = ToolRoundReply;
    async fn begin_turn(
        &mut self,
        request: TurnRequest,
        cancellation: Option<&TurnCancellation>,
    ) -> Result<Self::Turn, LoopError> {
        self.requests
            .lock()
            .unwrap()
            .push(request.transcript.clone());
        self.model.begin_turn(request, cancellation).await
    }
}

#[tokio::test]
async fn midturn_user_interjection_runs_inbound_without_another_turn_start() {
    let (hooks, backend) = hooks(vec![
        intercept(&["user.message.inbound", "turn.start"]),
        observe(&["turn.end"]),
    ]);
    let requests = Arc::new(Mutex::new(vec![]));
    let mut registry = ToolRegistry::new();
    registry.register_arc(Echo::new());
    let mut driver = Agent::builder()
        .model(RecordedToolRoundModel {
            model: ToolRoundModel(true),
            requests: requests.clone(),
        })
        .observer(TurnHook(hooks.clone()))
        .prompt_hook(transient_prompt_hook(&hooks, "cli"))
        .add_tool_source(registry)
        .input(vec![Item::text(ItemKind::User, "initial")])
        .build()
        .unwrap()
        .start(SessionConfig::new("interjection"))
        .await
        .unwrap();
    let LoopStep::Interrupt(agentkit_loop::LoopInterrupt::AfterToolResult(round)) =
        driver.next().await.unwrap()
    else {
        panic!("expected tool-round interjection point");
    };
    backend.respond("user.message.inbound", json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":text_message("edited interjection")}]));
    round
        .submit(&mut driver, vec![Item::text(ItemKind::User, "midturn")])
        .unwrap();
    assert!(matches!(
        driver.next().await.unwrap(),
        LoopStep::Finished(_)
    ));
    hooks.drain_turn_events("interjection").await;
    let inbound = backend.events("user.message.inbound");
    let starts = backend.events("turn.start");
    let ends = backend.events("turn.end");
    assert_eq!(inbound.len(), 2);
    assert_eq!(starts.len(), 1);
    assert_eq!(ends.len(), 1);
    assert_eq!(
        inbound[0]["message"]["messages"][0]["parts"][0]["text"],
        "initial"
    );
    assert_eq!(
        inbound[1]["message"]["messages"][0]["parts"][0]["text"],
        "midturn"
    );
    assert_eq!(inbound[0]["turn"], inbound[1]["turn"]);
    assert_eq!(starts[0]["turn"], ends[0]["turn"]);
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        last_user_text(&requests[1]).as_deref(),
        Some("edited interjection")
    );
    assert_eq!(
        last_user_text(&driver.snapshot().transcript).as_deref(),
        Some("edited interjection")
    );
}

#[tokio::test]
async fn retry_and_tool_continuation_are_one_turn_and_retirement_cancels_once() {
    for retire in [false, true] {
        let (hooks, backend) = hooks(vec![
            observe(&["turn.start", "turn.end"]),
            intercept(&["model.request.before"]),
        ]);
        let echo = Echo::new();
        let mut registry = ToolRegistry::new();
        registry.register_arc(echo.clone());
        let mut driver = Agent::builder()
            .model(HookedAdapter::new(
                ToolRoundModel(true),
                Some(hooks.clone()),
                SessionStartInputTrigger::Startup,
            ))
            .observer(TurnHook(hooks.clone()))
            .prompt_hook(transient_prompt_hook(&hooks, "cli"))
            .add_tool_source(registry)
            .input(vec![Item::text(ItemKind::User, "hello")])
            .build()
            .unwrap()
            .start(SessionConfig::new("tools"))
            .await
            .unwrap();
        assert!(matches!(
            driver.next().await.unwrap(),
            LoopStep::Interrupt(agentkit_loop::LoopInterrupt::AfterToolResult(_))
        ));
        hooks.drain_turn_events("tools").await;
        assert_eq!(backend.events("turn.start").len(), 1);
        assert!(backend.events("turn.end").is_empty());
        assert_eq!(echo.received.lock().unwrap().len(), 1);
        if retire {
            assert!(driver.retire_interrupted_turn().await.unwrap().is_some());
            assert!(driver.retire_interrupted_turn().await.unwrap().is_none());
        } else {
            assert!(matches!(
                driver.next().await.unwrap(),
                LoopStep::Finished(_)
            ));
        }
        hooks.drain_turn_events("tools").await;
        let starts = backend.events("turn.start");
        let ends = backend.events("turn.end");
        assert_eq!(starts.len(), 1);
        assert_eq!(ends.len(), 1);
        assert_eq!(starts[0]["turn"], ends[0]["turn"]);
        assert_eq!(ends[0]["session"]["id"], "tools");
        assert_eq!(
            ends[0]["outcome"],
            if retire { "cancelled" } else { "completed" }
        );
        assert_eq!(
            backend.events("model.request.before").len(),
            if retire { 1 } else { 2 }
        );
    }
}

#[derive(Clone)]
struct MetadataModel;

impl ModelAdapter for MetadataModel {
    type Session = Self;
    async fn start_session(&self, _: SessionConfig) -> Result<Self, LoopError> {
        Ok(self.clone())
    }
}

impl ModelSession for MetadataModel {
    type Turn = Reply;
    async fn begin_turn(
        &mut self,
        request: TurnRequest,
        _: Option<&TurnCancellation>,
    ) -> Result<Reply, LoopError> {
        tokio::task::yield_now().await;
        if request.session_id.to_string() == "failure" {
            return Err(LoopError::ProviderFailure(Box::new(
                agentkit_loop::ProviderFailure {
                    recovery_complete: true,
                    route: agentkit_loop::ProviderRoute::OpenAiResponses,
                    reason: agentkit_loop::ProviderFailureReason::RetryExhausted,
                    last_attempt_reason: Some(agentkit_loop::ProviderFailureReason::HttpStatus),
                    upstream: agentkit_loop::ProviderClassification {
                        code: agentkit_loop::UpstreamErrorKind::RateLimitExceeded,
                        http_status: Some(429),
                        ..Default::default()
                    },
                    accounting: agentkit_loop::RetryAccounting {
                        attempts: 2,
                        ..Default::default()
                    },
                },
            )));
        }
        Ok(Reply(Some(ModelTurnResult {
            finish_reason: FinishReason::Completed,
            output_items: vec![Arc::new(Item::text(ItemKind::Assistant, "done"))],
            usage: Some(
                agentkit_core::Usage::new(
                    agentkit_core::TokenUsage::new(12, 3)
                        .with_cached_input_tokens(4)
                        .with_cache_write_input_tokens(2)
                        .with_reasoning_tokens(1),
                )
                .with_cost(agentkit_core::CostUsage::new(0.01, "USD")),
            ),
            metadata: MetadataMap::from([("secret".into(), json!("must-not-leak"))]),
            model: Some("resolved-model".into()),
            response_id: Some(format!("response-{}", request.session_id)),
        })))
    }
    fn model_name(&self) -> Option<&str> {
        Some("requested-model")
    }
    fn provider_name(&self) -> Option<&str> {
        Some("provider")
    }
}

#[tokio::test]
async fn concurrent_model_payloads_keep_owned_context_usage_and_safe_parameters() {
    let (mut hooks, backend) = hooks(vec![intercept(&["model.request.before"]), observe(&["*"])]);
    Arc::get_mut(&mut hooks).unwrap().root = Some("/workspace".into());
    let adapter = HookedAdapter::new(
        MetadataModel,
        Some(hooks.clone()),
        SessionStartInputTrigger::Startup,
    );
    let run = |id: &'static str| {
        let adapter = adapter.clone().with_child(id != "one");
        async move {
            let mut session = adapter.start_session(SessionConfig::new(id)).await.unwrap();
            let request = TurnRequest {
                session_id: SessionId::new(id),
                turn_id: TurnId::new(format!("turn-{id}")),
                transcript: vec![Arc::new(Item::text(ItemKind::User, "hello"))],
                available_tools: Arc::from([Arc::new(Echo::new().spec().clone())]),
                cache: Some(
                    agentkit_loop::PromptCacheRequest::automatic().with_key("private-routing-key"),
                ),
                metadata: MetadataMap::from([("secret".into(), json!("must-not-leak"))]),
            };
            match session.begin_turn(request, None).await {
                Ok(mut turn) => {
                    turn.next_event(None).await.unwrap();
                }
                Err(error) => assert!(matches!(error, LoopError::ProviderFailure(_))),
            }
        }
    };
    tokio::join!(run("one"), run("two"), run("failure"));
    for name in [
        "model.request.before",
        "model.response.after",
        "model.error",
    ] {
        let events = backend.events(name);
        assert!(!events.is_empty(), "missing {name}");
        for event in events {
            let session = event["session"]["id"].as_str().unwrap();
            if session == "one" {
                assert!(event["session"].get("agent").is_none());
            } else {
                assert_eq!(event["session"]["agent"], json!({"id": session}));
            }
            assert_eq!(event["turn"]["id"], format!("turn-{session}"));
            assert_eq!(event["session"]["cwd"], "/workspace");
            assert_eq!(event["session"]["workspaceRoots"], json!(["/workspace"]));
            assert_eq!(event["attempt"]["synthesized"], true);
            assert!(event["id"].is_string());
            assert!(event["time"].is_string());
            assert_eq!(event["source"], SOURCE);
            assert!(event.get("parentEventId").is_none());
            assert!(!event.to_string().contains("must-not-leak"));
            assert!(!event.to_string().contains("private-routing-key"));
            if name == "model.request.before" {
                assert_eq!(event["params"]["dev.kit.tools"][0]["name"], "echo");
                assert!(event["params"]["dev.kit.cache"].is_object());
            } else {
                assert!(event["latencyMs"].as_f64().unwrap() >= 0.0);
            }
            if name == "model.error" {
                assert_eq!(event["error"]["code"], "rate_limit_exceeded");
                assert_eq!(event["error"]["status"], 429);
            }
            if name == "model.response.after" {
                assert_eq!(event["model"]["id"], "resolved-model");
                assert_eq!(
                    event["extensions"]["dev.kit.response"]["id"],
                    format!("response-{session}")
                );
                assert_eq!(event["usage"]["inputTokens"], 12);
                assert_eq!(event["usage"]["outputTokens"], 3);
                assert_eq!(event["usage"]["cacheReadTokens"], 4);
                assert_eq!(event["usage"]["cacheWriteTokens"], 2);
                assert_eq!(event["usage"]["cost"]["basis"], "reported");
                assert_eq!(event["usage"]["scope"], "attempt");
            }
        }
    }
    for event in backend.events("session.start") {
        assert_eq!(event["session"]["model"], "requested-model");
        assert!(event["manifest"].is_object());
    }
}

#[tokio::test]
async fn concurrent_tools_keep_request_session_and_turn() {
    let (hooks, backend) = hooks(vec![intercept(&["tool.before"]), observe(&["tool.after"])]);
    let mut registry = ToolRegistry::new();
    registry.register_arc(Echo::new());
    let tool = hooked_tools(registry, &hooks)
        .get(&ToolName::new("echo"))
        .unwrap();
    let run = |id: &'static str| {
        let tool = tool.clone();
        async move {
            let context = OwnedToolContext {
                session_id: SessionId::new(id),
                turn_id: TurnId::new(format!("turn-{id}")),
                metadata: MetadataMap::new(),
                permissions: Arc::new(AllowAllPermissions),
                resources: Arc::new(()),
                cancellation: None,
                execution_scope: None,
                approved_request: None,
            };
            let request = ToolRequest::new(
                format!("call-{id}"),
                "echo",
                json!({"text": id}),
                context.session_id.clone(),
                context.turn_id.clone(),
            );
            assert!(matches!(
                tool.invoke_outcome(request, &mut context.borrowed()).await,
                ToolExecutionOutcome::Completed(_)
            ));
        }
    };
    tokio::join!(run("one"), run("two"));
    for name in ["tool.before", "tool.after"] {
        let events = backend.events(name);
        assert_eq!(events.len(), 2);
        for event in events {
            let id = event["session"]["id"].as_str().unwrap();
            assert_eq!(event["turn"]["id"], format!("turn-{id}"));
            assert_eq!(event["call"]["id"], format!("call-{id}"));
            assert_eq!(event["tool"]["input"]["text"], id);
            assert!(event["tool"].get("mcp").is_none());
            if name == "tool.after" {
                assert_eq!(event["durationMs"], 7.0);
            }
        }
    }
}

#[tokio::test]
async fn text_follow_up_replays_maximum_managed_image_through_hooks() {
    let mut subscription = intercept(&["model.request.before"]);
    subscription["content"]["media"] = json!("metadata");
    let (hooks, backend) = hooks(vec![subscription]);
    let model = Model::default();
    let adapter = HookedAdapter::new(
        model.clone(),
        Some(hooks),
        SessionStartInputTrigger::Startup,
    );
    let mut session = adapter
        .start_session(SessionConfig::new("replay"))
        .await
        .unwrap();
    let result = ToolResultPart::success(
        "image",
        binary_output(crate::managed_files::MAX_FILE_BYTES as usize),
    );
    let history = Arc::new(Item::new(ItemKind::Tool, vec![Part::ToolResult(result)]));
    session
        .begin_turn(
            TurnRequest {
                session_id: SessionId::new("replay"),
                turn_id: TurnId::new("follow-up"),
                transcript: vec![
                    history.clone(),
                    Arc::new(Item::text(ItemKind::User, "continue")),
                ],
                available_tools: Arc::default(),
                cache: None,
                metadata: MetadataMap::new(),
            },
            None,
        )
        .await
        .unwrap();
    let events = backend.events("model.request.before");
    let parts = events[0]["items"][0]["parts"].as_array().unwrap();
    assert!(parts.iter().any(|part| part["kind"] == "attachment"));
    assert_eq!(model.requests.lock().unwrap()[0][0].parts, history.parts);
}

#[tokio::test]
async fn model_request_preserves_content_types_and_tool_correlations() {
    let mut subscription = intercept(&["model.request.before"]);
    // An in-process test backend has no receiver upload endpoint. Real binary
    // bodies follow the SDK's registered upload plan; metadata needs no upload.
    subscription["content"]["media"] = json!("metadata");
    let (hooks, backend) = hooks(vec![subscription]);
    let adapter = HookedAdapter::new(
        Model::default(),
        Some(hooks),
        SessionStartInputTrigger::Startup,
    );
    let mut session = adapter
        .start_session(SessionConfig::new("content"))
        .await
        .unwrap();
    let mut item = Item::text(ItemKind::User, "hello");
    item.parts.extend([
        Part::Structured(agentkit_core::StructuredPart::new(json!({"answer": 42}))),
        Part::ToolCall(agentkit_core::ToolCallPart::new(
            "call-id",
            "echo",
            json!({"text": "hi"}),
        )),
        Part::ToolResult(ToolResultPart::success("call-id", ToolOutput::text("hi"))),
        Part::Reasoning(agentkit_core::ReasoningPart::summary("readable summary")),
        Part::Media(agentkit_core::MediaPart::new(
            Modality::Image,
            "image/png",
            DataRef::inline_bytes(vec![1, 2, 3]),
        )),
        Part::File(agentkit_core::FilePart::named(
            "example.txt",
            DataRef::uri("https://example.com/file"),
        )),
        Part::Custom(agentkit_core::CustomPart::new("widget").with_value(json!({"widget": true}))),
    ]);
    session
        .begin_turn(
            TurnRequest {
                session_id: SessionId::new("content"),
                turn_id: TurnId::new("turn"),
                transcript: vec![Arc::new(item)],
                available_tools: Arc::default(),
                cache: None,
                metadata: MetadataMap::new(),
            },
            None,
        )
        .await
        .unwrap();
    let events = backend.events("model.request.before");
    assert_eq!(events.len(), 1);
    let parts = events[0]["items"][0]["parts"].as_array().unwrap();
    assert_eq!(parts.len(), 10);
    assert_eq!(parts[1]["category"], "structured");
    assert_eq!(
        serde_json::from_str::<Value>(parts[1]["text"].as_str().unwrap()).unwrap(),
        json!({"answer":42})
    );
    assert_eq!(
        serde_json::from_str::<Value>(parts[2]["text"].as_str().unwrap()).unwrap()["callId"],
        "call-id"
    );
    assert_eq!(
        serde_json::from_str::<Value>(parts[4]["text"].as_str().unwrap()).unwrap()["callId"],
        "call-id"
    );
    assert_eq!(parts[5]["category"], "reasoning");
    assert_eq!(parts[6]["kind"], "attachment");
    assert_eq!(parts[6]["mediaType"], "image/png");
    assert_eq!(parts[8]["text"], "example.txt");
    assert_eq!(parts[9]["category"], "custom");
    assert!(parts.iter().all(|part| part["synthesized"] == true));
}

#[tokio::test]
async fn turn_end_reports_usage_and_last_assistant_without_invented_continuations() {
    let (hooks, backend) = hooks(vec![observe(&["turn.end"])]);
    let mut driver = Agent::builder()
        .model(HookedAdapter::new(
            MetadataModel,
            Some(hooks.clone()),
            SessionStartInputTrigger::Startup,
        ))
        .observer(TurnHook(hooks.clone()))
        .prompt_hook(transient_prompt_hook(&hooks, "cli"))
        .input(vec![Item::text(ItemKind::User, "hello")])
        .build()
        .unwrap()
        .start(SessionConfig::new("usage"))
        .await
        .unwrap();
    assert!(matches!(
        driver.next().await.unwrap(),
        LoopStep::Finished(_)
    ));
    hooks.drain_turn_events("usage").await;
    let events = backend.events("turn.end");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["usage"]["kind"], "total");
    assert_eq!(events[0]["usage"]["scope"], "turn");
    assert_eq!(events[0]["usage"]["inputTokens"], 12);
    assert_eq!(events[0]["usage"]["cost"]["currency"], "USD");
    assert_eq!(
        events[0]["extensions"]["dev.kit.usage"]["reasoningTokens"],
        1
    );
    assert_eq!(
        events[0]["lastAssistantItem"]["id"],
        events[0]["items"][0]["id"]
    );
    assert_eq!(events[0]["continuationCount"], 0);
}

#[tokio::test]
async fn metadata_selection_does_not_leak_normalized_structured_content() {
    let mut subscription = intercept(&["model.request.before"]);
    subscription["content"]["default"] = json!("metadata");
    let (hooks, backend) = hooks(vec![subscription]);
    let adapter = HookedAdapter::new(
        Model::default(),
        Some(hooks),
        SessionStartInputTrigger::Startup,
    );
    let mut session = adapter
        .start_session(SessionConfig::new("metadata"))
        .await
        .unwrap();
    let mut item = Item::text(ItemKind::User, "private text");
    item.parts
        .push(Part::Structured(agentkit_core::StructuredPart::new(
            json!({"secret": "private value"}),
        )));
    item.parts
        .push(Part::ToolCall(agentkit_core::ToolCallPart::new(
            "call",
            "echo",
            json!({"text": "private argument"}),
        )));
    session
        .begin_turn(
            TurnRequest {
                session_id: SessionId::new("metadata"),
                turn_id: TurnId::new("turn"),
                transcript: vec![Arc::new(item)],
                available_tools: Arc::default(),
                cache: None,
                metadata: MetadataMap::new(),
            },
            None,
        )
        .await
        .unwrap();
    let events = backend.events("model.request.before");
    assert_eq!(events.len(), 1);
    assert!(!events[0].to_string().contains("private"));
    assert!(
        events[0]["items"][0]["parts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|part| part["selection"] == "metadata" && part.get("text").is_none())
    );
}

#[derive(Clone)]
struct StreamUsageModel(bool);
impl ModelAdapter for StreamUsageModel {
    type Session = Self;
    async fn start_session(&self, _: SessionConfig) -> Result<Self, LoopError> {
        Ok(self.clone())
    }
}
impl ModelSession for StreamUsageModel {
    type Turn = ToolRoundReply;
    async fn begin_turn(
        &mut self,
        _: TurnRequest,
        _: Option<&TurnCancellation>,
    ) -> Result<Self::Turn, LoopError> {
        let mut events = std::collections::VecDeque::from([ModelTurnEvent::Usage(
            agentkit_core::Usage::new(agentkit_core::TokenUsage::new(99, 99)),
        )]);
        if self.0 {
            events.push_back(ModelTurnEvent::ResponseAttemptSuperseded);
        } else {
            events.push_back(ModelTurnEvent::Usage(agentkit_core::Usage::new(
                agentkit_core::TokenUsage::new(12, 3),
            )));
        }
        events.push_back(ModelTurnEvent::finished(ModelTurnResult {
            finish_reason: FinishReason::Completed,
            output_items: vec![],
            usage: (!self.0).then(|| {
                agentkit_core::Usage::default().with_cost(agentkit_core::CostUsage::new(0.5, "USD"))
            }),
            metadata: MetadataMap::new(),
            model: None,
            response_id: None,
        }));
        Ok(ToolRoundReply(events))
    }
}

#[tokio::test]
async fn model_response_merges_latest_streamed_usage_and_discards_superseded_usage() {
    for superseded in [false, true] {
        let (hooks, backend) = hooks(vec![observe(&["model.response.after"])]);
        let adapter = HookedAdapter::new(
            StreamUsageModel(superseded),
            Some(hooks),
            SessionStartInputTrigger::Startup,
        );
        let mut session = adapter
            .start_session(SessionConfig::new("stream"))
            .await
            .unwrap();
        let mut turn = session
            .begin_turn(
                TurnRequest {
                    session_id: SessionId::new("stream"),
                    turn_id: TurnId::new("turn"),
                    transcript: vec![],
                    available_tools: Arc::default(),
                    cache: None,
                    metadata: MetadataMap::new(),
                },
                None,
            )
            .await
            .unwrap();
        while turn.next_event(None).await.unwrap().is_some() {}
        let events = backend.events("model.response.after");
        assert_eq!(events.len(), 1);
        if superseded {
            assert!(events[0].get("usage").is_none());
        } else {
            assert_eq!(events[0]["usage"]["inputTokens"], 12);
            assert_eq!(events[0]["usage"]["outputTokens"], 3);
            assert_eq!(events[0]["usage"]["cost"]["amount"], 0.5);
        }
    }
}

#[tokio::test]
async fn prompt_text_edits_do_not_copy_descriptors_into_model_text() {
    for edited in ["original", "edited"] {
        let (hooks, backend) = hooks(vec![intercept(&["user.message.inbound"])]);
        let image = Part::media(
            Modality::Image,
            "image/png",
            DataRef::inline_text("data:image/png;base64,aW1hZ2U="),
        );
        let file = Part::File(agentkit_core::FilePart::named(
            "private-filename.txt",
            DataRef::uri("https://example.com/private-file"),
        ));
        let mut replacement = text_message(edited);
        for (index, part) in [&image, &file].into_iter().enumerate() {
            for descriptor in content_parts(&format!("input/{index}"), part) {
                let agenthooksprotocol::inputs::PartInput::Text(body) = descriptor else {
                    panic!("expected reference descriptor");
                };
                replacement[0]["parts"]
                    .as_array_mut()
                    .unwrap()
                    .push(serde_json::to_value(body).unwrap());
            }
        }
        backend.respond(
            "user.message.inbound",
            json!([{"type":"modify", "target":"prompt", "operation":"replace", "value":replacement}]),
        );
        let model = Model::default();
        let input = Item::new(
            ItemKind::User,
            vec![Part::text("original"), image.clone(), file.clone()],
        );
        let (_, persisted) = admit(&hooks, &model, vec![input]).await;
        let prompt = persisted
            .iter()
            .find(|item| item.kind == ItemKind::User)
            .unwrap();
        assert_eq!(prompt.parts, vec![Part::text(edited), image, file]);
        assert_eq!(
            last_user_text(&model.requests.lock().unwrap()[0]).as_deref(),
            Some(edited)
        );
    }
}

#[tokio::test]
async fn media_and_file_descriptors_obey_owning_category_selection() {
    for category in ["media", "file"] {
        for selection in ["omit", "metadata", "body"] {
            let mut subscription = intercept(&["model.request.before"]);
            subscription["content"]["default"] = json!("body");
            subscription["content"][category] = json!(selection);
            let (hooks, backend) = hooks(vec![subscription]);
            let adapter = HookedAdapter::new(
                Model::default(),
                Some(hooks),
                SessionStartInputTrigger::Startup,
            );
            let mut session = adapter
                .start_session(SessionConfig::new("descriptors"))
                .await
                .unwrap();
            let mut item = Item::text(ItemKind::User, "public text");
            for owner in ["media", "file"] {
                for (mime_type, data) in [
                    (
                        "image/png",
                        DataRef::uri(format!("https://example.com/{owner}-private")),
                    ),
                    (
                        "image/png",
                        DataRef::inline_text(format!("{owner}-private-base64")),
                    ),
                    (
                        "image/png",
                        DataRef::inline_text(format!("data:image/png;base64,{owner}-private")),
                    ),
                    (
                        "text/plain",
                        DataRef::inline_bytes(format!("{owner}-private-text").into_bytes()),
                    ),
                ] {
                    item.parts.push(if owner == "media" {
                        Part::media(Modality::Image, mime_type, data)
                    } else {
                        Part::File(
                            agentkit_core::FilePart::named("file-private-name.txt", data)
                                .with_mime_type(mime_type),
                        )
                    });
                }
            }
            session
                .begin_turn(
                    TurnRequest {
                        session_id: SessionId::new("descriptors"),
                        turn_id: TurnId::new("turn"),
                        transcript: vec![Arc::new(item)],
                        available_tools: Arc::default(),
                        cache: None,
                        metadata: MetadataMap::new(),
                    },
                    None,
                )
                .await
                .unwrap();
            let events = backend.events("model.request.before");
            assert_eq!(events.len(), 1);
            let parts = events[0]["items"][0]["parts"].as_array().unwrap();
            let selected: Vec<_> = parts
                .iter()
                .filter(|part| part["category"] == category)
                .collect();
            assert_eq!(selected.len(), if category == "media" { 4 } else { 8 });
            assert!(selected.iter().all(|part| part["selection"] == selection));
            if selection != "body" {
                assert!(selected.iter().all(|part| part.get("text").is_none()));
                assert!(
                    !events[0]
                        .to_string()
                        .contains(&format!("{category}-private"))
                );
            } else {
                assert!(
                    events[0]
                        .to_string()
                        .contains(&format!("{category}-private"))
                );
            }
            let other = if category == "media" { "file" } else { "media" };
            assert!(events[0].to_string().contains(&format!("{other}-private")));
            assert!(
                parts.iter().all(|part| matches!(
                    part["category"].as_str(),
                    Some("text" | "media" | "file")
                ))
            );
        }
    }
}

#[tokio::test]
async fn child_identity_is_session_local_through_the_hook_lifecycle() {
    let event_types = [
        "user.message.inbound",
        "session.start",
        "session.end",
        "turn.start",
        "turn.end",
        "model.request.before",
        "model.response.after",
        "tool.before",
        "tool.after",
        "context.compact.before",
        "context.compact.after",
    ];
    let (hooks, backend) = hooks(vec![observe(&event_types)]);
    let run = |id: &'static str, child| {
        let hooks = hooks.clone();
        async move {
            let mut registry = ToolRegistry::new();
            registry.register_arc(Echo::new());
            let mut driver = Agent::builder()
                .model(
                    HookedAdapter::new(
                        ToolRoundModel(true),
                        Some(hooks.clone()),
                        SessionStartInputTrigger::Startup,
                    )
                    .with_child(child),
                )
                .observer(TurnHook(hooks.clone()))
                .prompt_hook(PromptHook::new(
                    hooks.clone(),
                    "a2a",
                    PromptRecord::Transient(crate::session::TransientTranscript::new(vec![])),
                ))
                .add_tool_source(hooked_tools(registry, &hooks))
                .input(vec![Item::text(ItemKind::User, "hello")])
                .build()
                .unwrap()
                .start(SessionConfig::new(id))
                .await
                .unwrap();
            // Both sessions remain active while model and tool events interleave.
            tokio::task::yield_now().await;
            assert!(matches!(
                driver.next().await.unwrap(),
                LoopStep::Interrupt(_)
            ));
            tokio::task::yield_now().await;
            assert!(matches!(
                driver.next().await.unwrap(),
                LoopStep::Finished(_)
            ));
            hooks.compact_before(id, &[], true, "summarize", None).await;
            hooks.compact_after(id, &[], "summary".into(), false).await;
            hooks
                .session_end(id, SessionEndInputOutcome::Completed)
                .await;
        }
    };
    tokio::join!(run("root", false), run("child", true));
    hooks.sdk.shutdown().await.unwrap();
    for event_type in event_types {
        let events = backend.events(event_type);
        for (id, child) in [("root", false), ("child", true)] {
            let events: Vec<_> = events
                .iter()
                .filter(|event| event["session"]["id"] == id)
                .collect();
            assert!(!events.is_empty(), "missing {event_type} for {id}");
            for event in events {
                if event_type == "turn.start" {
                    assert_eq!(event["trigger"], "external", "{id}");
                }
                if child {
                    assert_eq!(event["session"]["agent"], json!({"id": id}), "{event_type}");
                } else {
                    assert!(event["session"].get("agent").is_none(), "{event_type}");
                }
            }
        }
    }
}

/// A real HTTP backend whose subscriptions are absent from client registration.
async fn discovered_http_hooks(
    subscriptions: Vec<Value>,
) -> (Arc<Hooks>, tokio::task::JoinHandle<()>) {
    use axum::{Json, Router, extract::State, routing::post};
    let app = Router::new().route("/hooks", post(
        |State(subscriptions): State<Vec<Value>>, Json(request): Json<Value>| async move {
            let result = if request["method"] == "hooks/configuration" {
                json!({"protocolVersion":"draft", "configuration":{"subscriptions":subscriptions}})
            } else {
                json!({"protocolVersion":"draft", "effects":[
                    {"type":"modify", "target":"response", "operation":"replace", "value":[]}
                ]})
            };
            Json(json!({"jsonrpc":"2.0", "id":request["id"], "result":result}))
        }
    )).with_state(subscriptions);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/hooks", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let registration = serde_json::from_value(json!({
        "protocolVersion":"draft", "hooks":[{
            "id":"dev.kit.discovery", "transport":{"type":"http", "url":endpoint}
        }]
    }))
    .unwrap();
    let mut options = options(&crate::credentials::CredentialStorage::Memory).unwrap();
    options.backend.allow_loopback_http = true;
    (Arc::new(Hooks::new(registration, options).unwrap()), server)
}

#[tokio::test]
async fn discovered_compaction_subscriptions_disable_speculative_preparation() {
    for event in ["context.compact.before", "context.compact.after"] {
        let (hooks, server) = discovered_http_hooks(vec![observe(&[event])]).await;
        assert!(hooks.intercepts_compaction().await.unwrap());
        hooks.sdk.shutdown().await.unwrap();
        server.abort();
    }
    let (hooks, server) = discovered_http_hooks(vec![observe(&["model.response.after"])]).await;
    assert!(!hooks.intercepts_compaction().await.unwrap());
    hooks.sdk.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn discovered_response_interceptor_with_upload_config_withholds_previews_and_tool_calls() {
    let mut subscription = intercept(&["model.response.after"]);
    // No upload is needed for this small response, but admitting the declaration
    // still requires explicit host authorization of the server's upload policy.
    subscription["upload"] = json!({
        "endpoint":"https://uploads.example.test/content", "timeoutMs":1000, "maxBytes":1024
    });
    let (hooks, server) = discovered_http_hooks(vec![subscription]).await;
    let adapter = HookedAdapter::new(
        ToolRoundModel(true),
        Some(hooks.clone()),
        SessionStartInputTrigger::Startup,
    );
    let mut session = adapter
        .start_session(SessionConfig::new("discovered"))
        .await
        .unwrap();
    let mut turn = session
        .begin_turn(
            TurnRequest {
                session_id: SessionId::new("discovered"),
                turn_id: TurnId::new("turn"),
                transcript: vec![],
                available_tools: Arc::default(),
                cache: None,
                metadata: MetadataMap::new(),
            },
            None,
        )
        .await
        .unwrap();
    let mut finished = false;
    while let Some(event) = turn.next_event(None).await.unwrap() {
        match event {
            ModelTurnEvent::Delta(_) | ModelTurnEvent::ToolCall(_) => {
                panic!("unapproved preview escaped")
            }
            ModelTurnEvent::Finished(result) => {
                assert!(result.output_items.is_empty());
                assert_eq!(result.finish_reason, FinishReason::Completed);
                finished = true;
            }
            _ => {}
        }
    }
    assert!(finished);
    hooks.sdk.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn fork_session_start_reports_source_session() {
    let (hooks, backend) = hooks(vec![observe(&["session.start"])]);
    let adapter = HookedAdapter::new(
        Model::default(),
        Some(hooks.clone()),
        SessionStartInputTrigger::Fork,
    )
    .with_resumed_from(Some("source-session".into()));
    let _session = adapter
        .start_session(SessionConfig::new("fork-session"))
        .await
        .unwrap();
    hooks.sdk.shutdown().await.unwrap();
    let started = backend.events("session.start");
    assert_eq!(started.len(), 1);
    assert_eq!(started[0]["trigger"], "fork");
    assert_eq!(started[0]["session"]["id"], "fork-session");
    assert_eq!(started[0]["resumedFrom"]["id"], "source-session");
}

#[tokio::test]
async fn invalid_fork_session_start_preserves_dispatch_cause() {
    let (hooks, _) = hooks(vec![observe(&["session.start"])]);
    let error = hooks
        .session_start(
            "fork-session",
            SessionStartInputTrigger::Fork,
            None,
            false,
            None,
            None,
        )
        .await
        .err()
        .expect("fork without lineage must fail validation");
    assert!(
        error.contains("session.start hook blocked the operation"),
        "{error}"
    );
    assert!(
        error.contains("Select an existing session to fork from"),
        "{error}"
    );
}

#[tokio::test]
async fn denied_batch_never_retries_failed_history_and_allows_the_next_prompt() {
    for boundary in ["user.message.inbound", "turn.start"] {
        for tail in [ItemKind::User, ItemKind::Notification, ItemKind::Tool] {
            let (hooks, backend) = hooks(vec![
                intercept(&["user.message.inbound", "turn.start"]),
                observe(&["turn.end"]),
            ]);
            backend.respond(boundary, json!([{"type":"deny", "reason":"blocked"}]));
            let mut history = vec![Item::text(ItemKind::User, "previous failed prompt")];
            match tail {
                ItemKind::Notification => history.push(Item::notification("previous notification")),
                ItemKind::Tool => {
                    let call =
                        agentkit_core::ToolCallPart::new("old-call", "echo", json!({"text":"old"}));
                    history.push(Item::new(ItemKind::Assistant, vec![Part::ToolCall(call)]));
                    history.push(Item::new(
                        ItemKind::Tool,
                        vec![Part::ToolResult(ToolResultPart {
                            call_id: ToolCallId::new("old-call"),
                            output: ToolOutput::Text("previous result".into()),
                            is_error: false,
                            metadata: MetadataMap::new(),
                        })],
                    ));
                }
                _ => {}
            }
            let recorded = crate::session::TransientTranscript::new(history.clone());
            let model = Model::default();
            let mut driver = Agent::builder()
                .model(model.clone())
                .observer(TurnHook(hooks.clone()))
                .prompt_hook(PromptHook::new(
                    hooks.clone(),
                    "acp",
                    PromptRecord::Transient(recorded.clone()),
                ))
                .transcript_observer(recorded.clone())
                .transcript(history.clone())
                .input(vec![
                    Item::notification("new notification"),
                    Item::text(ItemKind::User, "blocked new prompt"),
                ])
                .build()
                .unwrap()
                .start(SessionConfig::new("denied-after-error"))
                .await
                .unwrap();
            assert!(matches!(driver.next().await, Err(LoopError::Mutator(_))));
            assert!(model.requests.lock().unwrap().is_empty());
            assert_history(&driver.snapshot().transcript, &history);
            assert_eq!(recorded.snapshot(), history);
            hooks.drain_turn_events("denied-after-error").await;
            let starts = backend.events("turn.start");
            let ends = backend.events("turn.end");
            assert_eq!(starts.len(), 1);
            assert_eq!(ends.len(), 1);
            assert_eq!(starts[0]["turn"], ends[0]["turn"]);
            assert_eq!(ends[0]["outcome"], "failed");
            assert_eq!(
                starts[0]["items"].as_array().unwrap().len(),
                if boundary == "turn.start" { 2 } else { 0 }
            );

            backend.respond(boundary, json!([]));
            driver
                .submit_input(vec![Item::text(ItemKind::User, "allowed next prompt")])
                .unwrap();
            assert!(matches!(
                driver.next().await.unwrap(),
                LoopStep::Finished(_)
            ));
            let requests = model.requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_history(&requests[0][..history.len()], &history);
            assert_eq!(
                last_user_text(&requests[0]).as_deref(),
                Some("allowed next prompt")
            );
        }
    }
}

struct DelayedBackgroundApproval {
    spec: ToolSpec,
    release: Arc<tokio::sync::Semaphore>,
}

#[async_trait]
impl Tool for DelayedBackgroundApproval {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    async fn invoke(
        &self,
        _: ToolRequest,
        _: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        Err(ToolError::Internal(
            "approval requires invoke_outcome".into(),
        ))
    }

    async fn invoke_outcome(
        &self,
        request: ToolRequest,
        _: &mut ToolContext<'_>,
    ) -> ToolExecutionOutcome {
        self.release.acquire().await.unwrap().forget();
        ToolExecutionOutcome::Interrupted(agentkit_tools_core::ToolInterruption::ApprovalRequired(
            agentkit_tools_core::ApprovalRequest {
                task_id: None,
                call_id: None,
                id: "delayed-approval".into(),
                request_kind: "test.approval".into(),
                reason: agentkit_tools_core::ApprovalReason::PolicyRequiresConfirmation,
                summary: "background approval".into(),
                metadata: request.metadata,
            },
        ))
    }
}

#[tokio::test]
async fn idle_background_approval_pairs_its_own_turn_on_resume_or_cancellation() {
    use agentkit_task_manager::{AsyncTaskManager, RoutingDecision, TaskManager};
    for cancel in [false, true] {
        let (hooks, backend) = hooks(vec![observe(&["turn.start", "turn.end"])]);
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let tasks = AsyncTaskManager::new().routing(|_: &ToolRequest| RoutingDecision::Background);
        let handle = tasks.handle();
        let mut driver = Agent::builder()
            .model(ToolRoundModel(true))
            .observer(TurnHook(hooks.clone()))
            .prompt_hook(transient_prompt_hook(&hooks, "cli"))
            .add_tool_source(ToolRegistry::new().with(DelayedBackgroundApproval {
                spec: Echo::new().spec.clone(),
                release: release.clone(),
            }))
            .task_manager(tasks)
            .input(vec![Item::text(ItemKind::User, "start background work")])
            .build()
            .unwrap()
            .start(SessionConfig::new("background-approval"))
            .await
            .unwrap();
        assert!(matches!(
            driver.next().await.unwrap(),
            LoopStep::Interrupt(agentkit_loop::LoopInterrupt::AwaitingInput(_))
        ));
        hooks.drain_turn_events("background-approval").await;
        assert_eq!(backend.events("turn.start").len(), 1);
        assert_eq!(backend.events("turn.end").len(), 1);

        release.add_permits(1);
        tokio::time::timeout(std::time::Duration::from_secs(5), handle.wait_for_idle())
            .await
            .unwrap();
        assert!(matches!(
            driver.next().await.unwrap(),
            LoopStep::Interrupt(agentkit_loop::LoopInterrupt::ApprovalRequest(_))
        ));
        if cancel {
            assert!(matches!(
                driver.cancel_pending_approvals().await.unwrap(),
                Some(LoopStep::Finished(_))
            ));
        } else {
            driver
                .resolve_approval(agentkit_tools_core::ApprovalDecision::Deny {
                    reason: Some("not allowed".into()),
                })
                .unwrap();
            while matches!(
                driver.next().await.unwrap(),
                LoopStep::Interrupt(agentkit_loop::LoopInterrupt::AfterToolResult(_))
            ) {}
        }
        hooks.drain_turn_events("background-approval").await;
        let starts = backend.events("turn.start");
        let ends = backend.events("turn.end");
        assert_eq!(starts.len(), 2);
        assert_eq!(ends.len(), 2);
        assert_ne!(starts[0]["turn"], starts[1]["turn"]);
        assert_eq!(starts[1]["turn"], ends[1]["turn"]);
        assert_eq!(starts[1]["trigger"], "external");
        if cancel {
            assert_eq!(starts[1]["items"], json!([]));
        } else {
            // Resolving the approval contributes a new background-result
            // notification, not the originating turn's user prompt.
            let items = starts[1]["items"].as_array().unwrap();
            assert_eq!(items.len(), 1);
            assert!(
                items[0]["parts"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("not allowed")
            );
        }
        let types: Vec<_> = backend
            .all_events()
            .iter()
            .map(|event| event["type"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(types, ["turn.start", "turn.end", "turn.start", "turn.end"]);
    }
}
