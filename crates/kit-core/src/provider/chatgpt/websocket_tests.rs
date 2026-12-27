//! Real loopback API-boundary tests: no credential storage or live inference.
//! Uses `tokio-tungstenite` as a dev-dependency so both default and
//! `--no-default-features` test runs exercise the WebSocket client boundary.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use super::*;
use crate::provider::adapter::{KitTurn, ReasoningEffort};
use agentkit_core::{Delta, Item, SessionId, TurnId};
use agentkit_loop::{ProviderFailureReason as Failure, ProviderRetryEvent as Retry};
use serde_json::json;
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::Instant,
};
use tokio_tungstenite::tungstenite::{self, Message, WebSocket};

const WAIT: Duration = Duration::from_secs(5);
type Socket = WebSocket<TcpStream>;

fn server(run: impl FnOnce(TcpListener) + Send + 'static) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/backend-api/codex/responses",
        listener.local_addr().unwrap()
    );
    listener.set_nonblocking(true).unwrap();
    (endpoint, thread::spawn(move || run(listener)))
}

fn accept(listener: &TcpListener) -> TcpStream {
    let start = Instant::now();
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                stream.set_read_timeout(Some(WAIT)).unwrap();
                stream.set_write_timeout(Some(WAIT)).unwrap();
                return stream;
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(start.elapsed() < WAIT, "missing expected connection");
                thread::sleep(Duration::from_millis(2));
            }
            Err(error) => panic!("accept: {error}"),
        }
    }
}

async fn session(endpoint: &str) -> OpenAiSubscriptionSession {
    session_with_retries(endpoint, 0).await
}

async fn session_with_retries(endpoint: &str, max_retries: usize) -> OpenAiSubscriptionSession {
    configured_session(endpoint, max_retries, SessionConfig::new("session")).await
}

async fn configured_session(
    endpoint: &str,
    max_retries: usize,
    session: SessionConfig,
) -> OpenAiSubscriptionSession {
    // Exercise Kit's real transport selection and request policy; override only
    // the destination, dummy authentication, and bounded test timeouts.
    let authentication = Authentication::bearer("loopback-only");
    let authentication_binding = authentication
        .authenticate(None)
        .await
        .unwrap()
        .binding()
        .unwrap()
        .to_owned();
    let config = subscription_responses_config(
        endpoint,
        "gpt-5.4".into(),
        authentication,
        ResilienceConfig {
            max_retries,
            retry_budget: WAIT,
            attempt_timeout: Some(WAIT),
            stream_idle_timeout: Some(WAIT),
            initial_backoff: Duration::ZERO,
            max_backoff: Duration::ZERO,
        },
        Some(ReasoningEffort::High),
    );
    let adapter = OpenAIResponsesAdapter::new(config).unwrap();
    OpenAiSubscriptionSession {
        inner: ResponsesSession::start(adapter, session).await.unwrap(),
        pending_hint: None,
        context_window: super::tests::context_window(Some(200_000)),
        authentication_binding,
        image_cache: ImageNormalizationCache::default(),
        system_prompt_cache: super::super::adapter::SystemPromptProjectionCache::default(),
    }
}

fn request(second: bool) -> TurnRequest {
    let mut transcript = vec![Arc::new(Item::text(ItemKind::User, "first question"))];
    if second {
        transcript.push(Arc::new(Item::text(ItemKind::Assistant, "first answer")));
        transcript.push(Arc::new(Item::text(ItemKind::User, "second question")));
    }
    TurnRequest {
        session_id: SessionId::new("session"),
        turn_id: TurnId::new(if second { "second" } else { "first" }),
        transcript,
        available_tools: Arc::default(),
        cache: None,
        metadata: MetadataMap::new(),
    }
}

async fn begin(session: &mut OpenAiSubscriptionSession, second: bool) -> KitTurn {
    begin_request(session, request(second)).await
}

async fn begin_request(session: &mut OpenAiSubscriptionSession, request: TurnRequest) -> KitTurn {
    let turn = tokio::time::timeout(WAIT, session.begin_turn(request, None))
        .await
        .expect("begin turn hung")
        .unwrap();
    KitTurn::OpenAiSubscription(Box::new(turn))
}

fn receive(socket: &mut Socket, second: bool) {
    let wire = receive_wire(socket);
    assert!(wire.get("previous_response_id").is_none());
    assert_transcript(&wire, second);
}

fn receive_wire(socket: &mut Socket) -> Value {
    let message = socket.read().unwrap();
    let wire: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
    assert_eq!(wire["type"], "response.create");
    assert_eq!(wire["model"], "gpt-5.4");
    assert_eq!(wire["store"], false);
    assert_eq!(wire["reasoning"]["effort"], "high");
    for field in ["stream", "background"] {
        assert!(wire.get(field).is_none(), "unexpected WS field: {field}");
    }
    wire
}

fn assert_transcript(wire: &Value, second: bool) {
    let input = wire["input"].as_array().unwrap();
    assert_eq!(input.len(), if second { 3 } else { 1 });
    assert_eq!(input[0]["role"], "user");
    assert_eq!(input[0]["content"][0]["text"], "first question");
    if second {
        assert_eq!(input[1]["role"], "assistant");
        assert_eq!(input[1]["content"][0]["text"], "first answer");
        assert_eq!(input[2]["role"], "user");
        assert_eq!(input[2]["content"][0]["text"], "second question");
    }
}

fn response(id: &str, text: &str) -> Vec<Value> {
    vec![
        json!({"type":"response.created","response":{"id":id,"model":"gpt-5.4"}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"id":"msg","type":"message"}}),
        json!({"type":"response.content_part.added","item_id":"msg","output_index":0,"content_index":0,"part":{"type":"output_text"}}),
        json!({"type":"response.output_text.delta","item_id":"msg","output_index":0,"content_index":0,"delta":text}),
        json!({"type":"response.output_text.done","item_id":"msg","output_index":0,"content_index":0,"text":text}),
        json!({"type":"response.content_part.done","item_id":"msg","output_index":0,"content_index":0,"part":{"type":"output_text","text":text}}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"id":"msg","type":"message","role":"assistant","content":[{"type":"output_text","text":text}]}}),
        json!({"type":"response.completed","response":{"id":id,"model":"gpt-5.4","output":[],"usage":{"input_tokens":3,"output_tokens":5}}}),
    ]
}

// Streamed done items are authoritative even when the completion envelope has
// an empty output array, as in the released provider's real WebSocket fixtures.
fn tool_events(id: &str) -> Vec<Value> {
    let mut events = response(id, "first answer");
    let terminal = events.pop().unwrap();
    events.extend([
        json!({"type":"response.output_item.added","output_index":1,"item":{"id":"reason-1","type":"reasoning"}}),
        json!({"type":"response.reasoning_summary_part.added","item_id":"reason-1","output_index":1,"summary_index":0,"part":{"type":"summary_text"}}),
        json!({"type":"response.reasoning_summary_text.delta","item_id":"reason-1","output_index":1,"summary_index":0,"delta":"brief"}),
        json!({"type":"response.reasoning_summary_text.done","item_id":"reason-1","output_index":1,"summary_index":0,"text":"brief"}),
        json!({"type":"response.reasoning_summary_part.done","item_id":"reason-1","output_index":1,"summary_index":0,"part":{"type":"summary_text","text":"brief"}}),
        json!({"type":"response.output_item.done","output_index":1,"item":{"id":"reason-1","type":"reasoning","status":"completed","summary":[{"type":"summary_text","text":"brief"}],"encrypted_content":"opaque"}}),
        json!({"type":"response.output_item.added","output_index":2,"item":{"id":"call-item","type":"function_call"}}),
        json!({"type":"response.function_call_arguments.delta","item_id":"call-item","output_index":2,"delta":"{ \"q\" : 1 }"}),
        json!({"type":"response.function_call_arguments.done","item_id":"call-item","output_index":2,"arguments":"{ \"q\" : 1 }"}),
        json!({"type":"response.output_item.done","output_index":2,"item":{"id":"call-item","type":"function_call","status":"completed","call_id":"call-1","name":"lookup","arguments":"{ \"q\" : 1 }"}}),
        terminal,
    ]);
    events
}

fn tool_success(socket: &mut Socket, id: &str) {
    for event in tool_events(id) {
        socket
            .send(Message::Text(event.to_string().into()))
            .unwrap();
    }
}

fn append_tool_result(request: &mut TurnRequest) {
    request.transcript.push(Arc::new(Item::new(
        ItemKind::Tool,
        vec![Part::ToolResult(agentkit_core::ToolResultPart::success(
            "call-1",
            ToolOutput::text("found"),
        ))],
    )));
}

fn assert_continuations(items: &[Arc<Item>], binding: &str) {
    let parts = items
        .iter()
        .flat_map(|item| &item.parts)
        .collect::<Vec<_>>();
    let reasoning = parts
        .iter()
        .find_map(|part| match part {
            Part::Reasoning(reasoning) => Some(reasoning),
            _ => None,
        })
        .expect("Finished must retain reasoning");
    assert_eq!(reasoning.summary.as_deref(), Some("brief"));
    assert_eq!(
        reasoning.metadata[CONTINUATION_METADATA],
        json!({
            "schema_version": 3,
            "authentication_binding": binding,
            "model": "gpt-5.4",
            "session_id": "session",
            "item_id": "reason-1",
            "kind": "reasoning",
            "encrypted_content": "opaque",
        })
    );
    let call = parts
        .iter()
        .find_map(|part| match part {
            Part::ToolCall(call) => Some(call),
            _ => None,
        })
        .expect("Finished must retain tool call");
    assert_eq!(call.id.as_str(), "call-1");
    assert_eq!(call.name, "lookup");
    assert_eq!(call.input, json!({"q": 1}));
    assert_eq!(
        call.metadata[CONTINUATION_METADATA],
        json!({
            "schema_version": 3,
            "authentication_binding": binding,
            "model": "gpt-5.4",
            "session_id": "session",
            "item_id": "call-item",
            "kind": "function_call",
        })
    );
}

fn success(socket: &mut Socket, id: &str, text: &str) {
    for event in response(id, text) {
        socket
            .send(Message::Text(event.to_string().into()))
            .unwrap();
    }
}

async fn finished(turn: &mut KitTurn, id: &str, text: &str) -> Vec<Arc<Item>> {
    tokio::time::timeout(WAIT, async {
        let mut finishes = 0;
        let mut items = Vec::new();
        let mut output = String::new();
        let mut text_parts = HashSet::new();
        while let Some(event) = turn.next_event(None).await.unwrap() {
            match event {
                ModelTurnEvent::Delta(Delta::BeginPart {
                    part_id,
                    kind: agentkit_core::PartKind::Text,
                }) => {
                    text_parts.insert(part_id);
                }
                ModelTurnEvent::Delta(Delta::AppendText { part_id, chunk })
                    if text_parts.contains(&part_id) =>
                {
                    output.push_str(&chunk)
                }
                ModelTurnEvent::Finished(result) => {
                    finishes += 1;
                    items = result.output_items;
                    assert_eq!(result.response_id.as_deref(), Some(id));
                }
                _ => {}
            }
        }
        assert_eq!(finishes, 1);
        assert_eq!(output, text);
        items
    })
    .await
    .expect("turn hung")
}

#[test]
fn subscription_auto_websocket_ignores_environment_proxies() {
    // Run the real three-turn WebSocket test in a fresh process so proxy
    // discovery cannot use cached settings or mutate other tests' environment.
    const TEST: &str = concat!(
        "provider::chatgpt::websocket_tests::",
        "subscription_auto_reuses_websocket_with_authoritative_finished_output_and_suffix"
    );
    // Reserve a blocking proxy endpoint for the child's lifetime. Nothing
    // services it: honoring any proxy must fail, not silently reach the peer.
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    proxy.set_nonblocking(true).unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child.args(["--exact", TEST, "--nocapture"]);
    for name in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ] {
        child.env(name, &proxy_url);
    }
    // Do not let an inherited loopback exclusion make the test pass.
    child.env("NO_PROXY", "").env("no_proxy", "");
    child.env_remove("REQUEST_METHOD");
    let output = child.output().unwrap();
    assert!(
        output.status.success(),
        "proxy-isolated WebSocket child failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("running 1 test"),
        "child must run the exact incremental WebSocket test"
    );
    assert!(
        matches!(proxy.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
        "subscription WebSocket must not connect to the environment proxy"
    );
}

#[tokio::test]
async fn automatic_hint_recovers_on_next_turn_from_the_sessions_own_catalog() {
    use super::catalog_tests::{discovered, request as catalog_request, respond};

    let (endpoint, peer) = server(|listener| {
        let mut first = tungstenite::accept(accept(&listener)).unwrap();
        let message = first.read().unwrap();
        let wire: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
        assert!(wire["reasoning"].get("effort").is_none());
        success(&mut first, "first", "first answer");
        let mut second = tungstenite::accept(accept(&listener)).unwrap();
        receive(&mut second, true);
        success(&mut second, "second", "second answer");
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut adapter =
        OpenAiSubscriptionAdapter::new(SubscriptionConfig::new("gpt-5.4".into()).unwrap())
            .unwrap()
            .with_proxy(&endpoint, Authentication::bearer("proxy-token"))
            .unwrap()
            .with_execution_modes(crate::ExecutionModes {
                ultra: true,
                persistent: false,
            });
    adapter.catalog_client.endpoint = format!("http://{}/models", listener.local_addr().unwrap());
    let (session, ()) = tokio::join!(
        adapter.start_session(SessionConfig::new("session")),
        async {
            respond(
                catalog_request(&listener).await,
                "503 Service Unavailable",
                "",
            )
            .await;
        }
    );
    let mut session = session.unwrap();
    let discovery = catalog_request(&listener).await;
    // Replace the shared cache while this session's authenticated lookup is in flight.
    let other = auth::CredentialBinding {
        account_id: "other".into(),
        generation: "new".into(),
    };
    let catalog = |effort: &str| {
        json!({"models": [{
            "slug": "gpt-5.4",
            "context_window": 272000,
            "supported_reasoning_levels": [{"effort": effort}],
        }]})
    };
    adapter
        .model_catalog
        .get_or_try_init(&other, || async { parse_model_catalog(&catalog("max")) })
        .await
        .unwrap();
    finished(
        &mut begin(&mut session, false).await,
        "first",
        "first answer",
    )
    .await;
    respond(discovery, "200 OK", &catalog("high").to_string()).await;
    discovered(&session).await;
    finished(
        &mut begin(&mut session, true).await,
        "second",
        "second answer",
    )
    .await;
    peer.join().unwrap();
}

#[tokio::test]
#[allow(clippy::result_large_err)] // tungstenite's handshake callback error type.
async fn subscription_auto_reuses_websocket_with_authoritative_finished_output_and_suffix() {
    let (endpoint, peer) = server(|listener| {
        let mut socket = tungstenite::accept_hdr(
            accept(&listener),
            |request: &tungstenite::handshake::server::Request, response| {
                assert_eq!(request.uri().path(), "/backend-api/codex/responses");
                assert_eq!(request.headers()["authorization"], "Bearer loopback-only");
                assert_eq!(request.headers()["originator"], "kit");
                assert_eq!(
                    request.headers()["user-agent"],
                    concat!("kit/", env!("CARGO_PKG_VERSION"))
                );
                Ok(response)
            },
        )
        .unwrap();
        receive(&mut socket, false);
        tool_success(&mut socket, "first");
        let wire = receive_wire(&mut socket);
        assert_eq!(wire["previous_response_id"], "first");
        assert_eq!(
            wire["input"],
            json!([
                {"type":"function_call_output","call_id":"call-1","output":"found"}
            ])
        );
        tool_success(&mut socket, "second");
        let wire = receive_wire(&mut socket);
        assert_eq!(wire["previous_response_id"], "second");
        assert_eq!(
            wire["input"],
            json!([
                {"type":"function_call_output","call_id":"call-1","output":"found"},
                {"type":"message","role":"user","content":[{"type":"input_text","text":"second question"}]}
            ])
        );
        success(&mut socket, "third", "second answer");
    });
    let mut session = session(&endpoint).await;
    let mut request = request(false);
    let mut first = begin_request(&mut session, request.clone()).await;
    let output = finished(&mut first, "first", "first answer").await;
    assert_continuations(&output, &session.authentication_binding);
    // Retain the real Finished items, not synthetic assistant text or deltas.
    request.transcript.extend(output);
    append_tool_result(&mut request);
    // Keep the completed wrapper alive while the next turn claims the socket.
    let mut second = begin_request(&mut session, request.clone()).await;
    let output = finished(&mut second, "second", "first answer").await;
    assert_continuations(&output, &session.authentication_binding);
    request.transcript.extend(output);
    append_tool_result(&mut request);
    request.turn_id = TurnId::new("next-user-turn");
    request
        .transcript
        .push(Arc::new(Item::text(ItemKind::User, "second question")));
    let mut third = begin_request(&mut session, request).await;
    finished(&mut third, "third", "second answer").await;
    peer.join().unwrap();
}

#[tokio::test]
async fn proxy_title_stops_on_the_first_malformed_stream() {
    let (endpoint, peer) = server(|listener| {
        let mut socket = tungstenite::accept(accept(&listener)).unwrap();
        let wire: Value = serde_json::from_str(socket.read().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(wire["model"], "custom-model");
        assert_transcript(&wire, false);
        socket.send(Message::Text("invalid-json".into())).unwrap();
    });
    let adapter =
        OpenAiSubscriptionAdapter::new(SubscriptionConfig::new("custom-model".into()).unwrap())
            .unwrap()
            .with_proxy(&endpoint, Authentication::bearer("proxy-token"))
            .unwrap();
    let mut session = adapter
        .start_subscription(SessionConfig::new("session"), SessionPurpose::Title)
        .await
        .unwrap();
    let mut turn = begin(&mut session, false).await;
    let result = tokio::time::timeout(WAIT, turn.next_event(None))
        .await
        .unwrap();
    peer.join().unwrap();
    let Err(LoopError::ProviderFailure(failure)) = result else {
        panic!("expected a protocol failure")
    };
    assert_eq!(failure.reason, Failure::Protocol);
    assert_eq!(failure.accounting.attempts, 1);
}

#[tokio::test]
async fn subscription_retries_one_malformed_stream_and_replaces_partial_output_only_with_consent() {
    futures_util::future::join_all(
        [
            (false, false, true),
            (true, true, true),
            (true, false, false),
            (false, false, false),
        ]
        .into_iter()
        .map(|(partial, replace, succeeds)| async move {
            let (endpoint, peer) = server(move |listener| {
                let mut first = tungstenite::accept(accept(&listener)).unwrap();
                receive(&mut first, false);
                if partial {
                    let mut events = tool_events("broken");
                    events.pop();
                    for event in events {
                        first.send(Message::Text(event.to_string().into())).unwrap();
                    }
                }
                first.send(Message::Text("invalid-json".into())).unwrap();
                if !partial || replace {
                    let mut fresh = tungstenite::accept(accept(&listener)).unwrap();
                    receive(&mut fresh, false);
                    if succeeds {
                        success(&mut fresh, "fresh", "fresh answer");
                    } else {
                        fresh.send(Message::Text("invalid-json".into())).unwrap();
                    }
                }
            });
            let mut config = SessionConfig::new("session");
            if replace {
                config = config.with_response_attempt_supersession();
            }
            let mut session = configured_session(&endpoint, 0, config).await;
            let (tx, events) = std::sync::mpsc::channel();
            session.set_retry_observer(Some(Arc::new(move |event| tx.send(event).unwrap())));
            let mut turn = begin(&mut session, false).await;
            if partial || !succeeds {
                tokio::time::timeout(WAIT, async {
                    loop {
                        match turn.next_event(None).await {
                            Ok(Some(ModelTurnEvent::Delta(_) | ModelTurnEvent::ToolCall(_)))
                                if partial =>
                            {
                                continue;
                            }
                            Ok(Some(ModelTurnEvent::ResponseAttemptSuperseded)) if replace => break,
                            Err(LoopError::ProviderFailure(failure)) if !succeeds => {
                                assert_eq!(
                                    failure.reason,
                                    agentkit_loop::ProviderFailureReason::Protocol
                                );
                                assert_eq!(
                                    failure.accounting.attempts,
                                    if partial { 1 } else { 2 }
                                );
                                break;
                            }
                            other => panic!("unexpected stream outcome: {other:?}"),
                        }
                    }
                })
                .await
                .unwrap();
            }
            if succeeds {
                finished(&mut turn, "fresh", "fresh answer").await;
            }
            let delay = if !partial || replace {
                let Retry::Scheduled(progress) = events.try_recv().unwrap() else {
                    panic!("expected schedule")
                };
                assert_eq!(progress.accounting.attempts, 1);
                progress.next_delay
            } else {
                Duration::ZERO
            };
            let accounting = match events.try_recv().unwrap() {
                Retry::Succeeded { accounting, .. } if succeeds => accounting,
                Retry::Stopped(failure) if !succeeds => failure.accounting,
                other => panic!("unexpected observation: {other:?}"),
            };
            assert_eq!(accounting.attempts, if partial && !replace { 1 } else { 2 });
            assert_eq!(accounting.completed_backoff, delay);
            assert!(events.try_recv().is_err());
            tokio::task::spawn_blocking(move || peer.join().unwrap())
                .await
                .unwrap();
        }),
    )
    .await;
}

#[tokio::test]
async fn subscription_protocol_replay_preserves_unclassified_retry_limit() {
    let (endpoint, peer) = server(|listener| {
        // Five opaque failures consume the allowance. A protocol replay must
        // not grant another five retries for the same logical request.
        for attempt in 1..=7 {
            let mut socket = tungstenite::accept(accept(&listener)).unwrap();
            receive(&mut socket, false);
            let frame = if attempt == 6 {
                "invalid-json"
            } else {
                r#"{"type":"error","error":{"code":"unknown_error"}}"#
            };
            socket.send(Message::Text(frame.into())).unwrap();
        }
    });
    let mut session = session_with_retries(&endpoint, usize::MAX).await;
    let mut turn = begin(&mut session, false).await;
    let error = tokio::time::timeout(WAIT, turn.next_event(None))
        .await
        .unwrap()
        .unwrap_err();
    let failure = error.provider_failure().unwrap();
    assert_eq!(failure.reason, Failure::RetryExhausted);
    assert_eq!(failure.accounting.attempts, 7);
    peer.join().unwrap();
}

#[tokio::test]
async fn subscription_cancellation_during_protocol_backoff_stops_replay() {
    let (endpoint, peer) = server(|listener| {
        let mut socket = tungstenite::accept(accept(&listener)).unwrap();
        receive(&mut socket, false);
        socket.send(Message::Text("invalid-json".into())).unwrap();
    });
    let mut session = session(&endpoint).await;
    let controller = agentkit_core::CancellationController::new();
    let cancellation = controller.handle().checkpoint();
    let (tx, events) = std::sync::mpsc::channel();
    session.set_retry_observer(Some(Arc::new(move |event| {
        tx.send(event).unwrap();
        if matches!(event, agentkit_loop::ProviderRetryEvent::Scheduled(_)) {
            controller.interrupt();
        }
    })));
    let mut turn = begin(&mut session, false).await;
    assert!(matches!(
        turn.next_event(Some(&cancellation)).await,
        Err(LoopError::Cancelled)
    ));
    assert!(matches!(events.try_recv(), Ok(Retry::Scheduled(_))));
    let Retry::Stopped(failure) = events.try_recv().unwrap() else {
        panic!("expected cancellation")
    };
    assert_eq!(failure.reason, Failure::Cancelled);
    assert_eq!(failure.accounting.attempts, 1);
    assert_eq!(failure.accounting.completed_backoff, Duration::ZERO);
    assert!(events.try_recv().is_err());
    peer.join().unwrap();
}

#[tokio::test]
#[allow(clippy::result_large_err)] // tungstenite's handshake callback error type.
async fn subscription_protocol_replay_preserves_routing_and_tool_continuation() {
    let (endpoint, peer) = server(|listener| {
        let mut first = tungstenite::accept_hdr(
            accept(&listener),
            |_: &tungstenite::handshake::server::Request,
             mut response: tungstenite::handshake::server::Response| {
                response
                    .headers_mut()
                    .insert("x-codex-turn-state", "route-1".parse().unwrap());
                Ok(response)
            },
        )
        .unwrap();
        receive(&mut first, false);
        first.send(Message::Text("invalid-json".into())).unwrap();
        let mut recovered = tungstenite::accept(accept(&listener)).unwrap();
        let wire = receive_wire(&mut recovered);
        assert_eq!(wire["client_metadata"]["x-codex-turn-state"], "route-1");
        tool_success(&mut recovered, "fresh");
        let wire = receive_wire(&mut recovered);
        assert_eq!(wire["previous_response_id"], "fresh");
        assert_eq!(wire["input"][0]["output"], "found");
        success(&mut recovered, "continued", "second answer");
    });
    let mut session = session(&endpoint).await;
    let mut request = request(false);
    let mut turn = begin_request(&mut session, request.clone()).await;
    request
        .transcript
        .extend(finished(&mut turn, "fresh", "first answer").await);
    append_tool_result(&mut request);
    let mut next = begin_request(&mut session, request).await;
    finished(&mut next, "continued", "second answer").await;
    peer.join().unwrap();
}

#[tokio::test]
async fn subscription_protocol_supersession_precedes_reopen_and_releases_on_cancel() {
    let (endpoint, peer) = server(|listener| {
        let mut first = tungstenite::accept(accept(&listener)).unwrap();
        receive(&mut first, false);
        let mut events = tool_events("broken");
        events.pop();
        for event in events {
            first.send(Message::Text(event.to_string().into())).unwrap();
        }
        first.send(Message::Text("invalid-json".into())).unwrap();
        let mut next = tungstenite::accept(accept(&listener)).unwrap();
        receive(&mut next, true);
        success(&mut next, "next", "second answer");
    });
    let mut session = configured_session(
        &endpoint,
        0,
        SessionConfig::new("session").with_response_attempt_supersession(),
    )
    .await;
    let mut turn = begin(&mut session, false).await;
    while !matches!(
        turn.next_event(None).await.unwrap().unwrap(),
        ModelTurnEvent::ResponseAttemptSuperseded
    ) {}
    assert!(session.begin_turn(request(true), None).await.is_err());
    turn.on_cancelled();
    let mut next = begin(&mut session, true).await;
    finished(&mut next, "next", "second answer").await;
    peer.join().unwrap();
}

#[tokio::test]
async fn subscription_protocol_observer_unwind_releases_session() {
    use futures_util::FutureExt as _;
    let (endpoint, peer) = server(|listener| {
        let mut first = tungstenite::accept(accept(&listener)).unwrap();
        receive(&mut first, false);
        first.send(Message::Text("invalid-json".into())).unwrap();
        let mut next = tungstenite::accept(accept(&listener)).unwrap();
        receive(&mut next, true);
        success(&mut next, "next", "second answer");
    });
    let mut session = session(&endpoint).await;
    session.set_retry_observer(Some(Arc::new(|event| {
        if matches!(event, Retry::Scheduled(_)) {
            panic!("observer stopped")
        }
    })));
    let mut turn = begin(&mut session, false).await;
    let result = std::panic::AssertUnwindSafe(async move { turn.next_event(None).await })
        .catch_unwind()
        .await;
    assert!(result.is_err());
    session.set_retry_observer(None);
    let mut next = begin(&mut session, true).await;
    finished(&mut next, "next", "second answer").await;
    peer.join().unwrap();
}

#[tokio::test]
async fn subscription_protocol_replay_respects_original_budget() {
    let (endpoint, peer) = server(|listener| {
        let mut socket = tungstenite::accept(accept(&listener)).unwrap();
        receive(&mut socket, false);
        socket.send(Message::Text("invalid-json".into())).unwrap();
    });
    let mut session = session(&endpoint).await;
    session.inner.budget = Duration::ZERO;
    let mut turn = begin(&mut session, false).await;
    assert!(
        matches!(turn.next_event(None).await, Err(LoopError::ProviderFailure(failure)) if failure.reason == Failure::RetryBudget && failure.accounting.attempts == 1)
    );
    peer.join().unwrap();
}

#[tokio::test]
async fn subscription_dropped_protocol_reopen_keeps_the_send_and_backoff() {
    for cancel in [false, true] {
        let (started, pending) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let (endpoint, peer) = server(move |listener| {
            let mut first = tungstenite::accept(accept(&listener)).unwrap();
            receive(&mut first, false);
            first.send(Message::Text("invalid-json".into())).unwrap();
            let socket = accept(&listener);
            // The replacement upgrade request is already on the wire, but
            // begin_turn cannot finish until we permit the handshake.
            assert_eq!(socket.peek(&mut [0]).unwrap(), 1);
            started.send(()).unwrap();
            released.recv_timeout(WAIT).unwrap();
            if !cancel {
                let mut replacement = tungstenite::accept(socket).unwrap();
                receive(&mut replacement, false);
                success(&mut replacement, "recovered", "fresh answer");
            }
        });
        let mut session = session(&endpoint).await;
        let (tx, events) = std::sync::mpsc::channel();
        session.set_retry_observer(Some(Arc::new(move |event| tx.send(event).unwrap())));
        let mut turn = begin(&mut session, false).await;
        tokio::select! {
            result = turn.next_event(None) => panic!("unexpected completion: {result:?}"),
            result = pending => result.unwrap(),
        }
        let Retry::Scheduled(progress) = events.try_recv().unwrap() else {
            panic!("expected schedule")
        };
        if cancel {
            turn.on_cancelled();
            release.send(()).unwrap();
        } else {
            release.send(()).unwrap();
            finished(&mut turn, "recovered", "fresh answer").await;
        }
        let accounting = match events.try_recv().unwrap() {
            Retry::Stopped(failure) if cancel && failure.reason == Failure::Cancelled => {
                failure.accounting
            }
            Retry::Succeeded { accounting, .. } if !cancel => accounting,
            event => panic!("unexpected terminal observation: {event:?}"),
        };
        assert_eq!(accounting.attempts, 2);
        assert_eq!(accounting.completed_backoff, progress.next_delay);
        assert!(events.try_recv().is_err());
        peer.join().unwrap();
    }
}

async fn assert_subscription_protocol_deadline_wins(streaming: bool) {
    let (started, pending) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let (ready, readable) = tokio::sync::oneshot::channel();
    let (endpoint, peer) = server(move |listener| {
        let mut first = tungstenite::accept(accept(&listener)).unwrap();
        receive(&mut first, false);
        first.send(Message::Text("invalid-json".into())).unwrap();
        let socket = accept(&listener);
        if streaming {
            let mut replacement = tungstenite::accept(socket).unwrap();
            receive(&mut replacement, false);
            started.send(()).unwrap();
            released.recv_timeout(WAIT).unwrap();
            success(&mut replacement, "late", "too late");
            ready.send(()).unwrap();
        } else {
            assert_eq!(socket.peek(&mut [0]).unwrap(), 1);
            started.send(()).unwrap();
            released.recv_timeout(WAIT).unwrap();
            let mut replacement = tungstenite::accept(socket).unwrap();
            ready.send(()).unwrap();
            assert!(
                matches!(replacement.read(), Err(_) | Ok(Message::Close(_))),
                "sent response.create after expiry"
            );
        }
    });
    let mut session = session(&endpoint).await;
    let budget = Duration::from_secs(60);
    session.inner.budget = budget;
    let (tx, events) = std::sync::mpsc::channel();
    session.set_retry_observer(Some(Arc::new(move |event| tx.send(event).unwrap())));
    let mut turn = begin(&mut session, false).await;
    // Suspend the same next_event future and make the peer's response
    // readable before resuming it with an expired logical deadline.
    let mut next = std::pin::pin!(turn.next_event(None));
    tokio::select! {
        result = &mut next => panic!("unexpected completion: {result:?}"),
        result = pending => result.unwrap(),
    }
    release.send(()).unwrap();
    readable.await.unwrap();
    tokio::time::pause();
    tokio::time::advance(budget).await;
    let result = next.await;
    tokio::time::resume();
    let Err(LoopError::ProviderFailure(failure)) = result else {
        panic!("expected budget failure")
    };
    assert_eq!(failure.reason, Failure::RetryBudget);
    assert_eq!(failure.accounting.attempts, 2);
    let Retry::Scheduled(progress) = events.try_recv().unwrap() else {
        panic!("expected schedule")
    };
    assert_eq!(failure.accounting.completed_backoff, progress.next_delay);
    assert!(matches!(events.try_recv(), Ok(Retry::Stopped(stopped)) if stopped == *failure));
    assert!(events.try_recv().is_err());
    tokio::task::spawn_blocking(move || peer.join().unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn subscription_protocol_deadline_wins_ready_handshake() {
    assert_subscription_protocol_deadline_wins(false).await;
}

#[tokio::test]
async fn subscription_protocol_deadline_wins_ready_stream() {
    assert_subscription_protocol_deadline_wins(true).await;
}

#[tokio::test]
async fn subscription_cancel_and_drop_release_socket_without_late_contamination() {
    for mode in ["callback", "checkpoint", "drop"] {
        let (release, released) = std::sync::mpsc::channel();
        let (endpoint, peer) = server(move |listener| {
            let mut old = tungstenite::accept(accept(&listener)).unwrap();
            receive(&mut old, false);
            released.recv_timeout(WAIT).unwrap();
            // The kernel may accept writes after client closure. Neither late
            // text nor a terminal response may leak into the fresh turn.
            for event in response("late", "late contamination") {
                if old.send(Message::Text(event.to_string().into())).is_err() {
                    break;
                }
            }
            let mut fresh = tungstenite::accept(accept(&listener)).unwrap();
            receive(&mut fresh, false);
            success(&mut fresh, "fresh", "fresh answer");
        });
        let mut session = session(&endpoint).await;
        let mut old = Some(begin(&mut session, false).await);
        match mode {
            "callback" => old.as_mut().unwrap().on_cancelled(),
            "checkpoint" => {
                let controller = agentkit_core::CancellationController::new();
                let cancellation = controller.handle().checkpoint();
                controller.interrupt();
                let result = tokio::time::timeout(
                    WAIT,
                    old.as_mut().unwrap().next_event(Some(&cancellation)),
                )
                .await
                .expect("cancel hung");
                assert!(matches!(result, Err(LoopError::Cancelled)));
            }
            "drop" => drop(old.take()),
            _ => unreachable!(),
        }
        release.send(()).unwrap();
        let mut fresh = begin(&mut session, false).await;
        finished(&mut fresh, "fresh", "fresh answer").await;
        // In callback mode, release must not depend on dropping the wrapper.
        drop(old);
        peer.join().unwrap();
    }
}

// A minimal HTTP peer also handles the rejected upgrade without over-reading.
fn http(listener: &TcpListener, status: &str, body: &str) -> (String, Value) {
    let mut stream = accept(listener);
    let mut raw = Vec::new();
    while !raw.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte).unwrap();
        raw.push(byte[0]);
        assert!(raw.len() < 64 * 1024);
    }
    let headers = String::from_utf8(raw).unwrap();
    let length = headers
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap_or(0);
    assert!(length < 64 * 1024);
    let mut request = vec![0; length];
    stream.read_exact(&mut request).unwrap();
    write!(stream, "HTTP/1.1 {status}\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
    (
        headers,
        if request.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&request).unwrap()
        },
    )
}

#[tokio::test]
async fn subscription_retries_project_real_success_and_exhaustion_without_payloads() {
    use crate::protocols::acp::retry_projection::Projection;
    use agentkit_loop::{AgentEvent, ProviderRetryEvent};
    for succeeds in [true, false] {
        let (endpoint, peer) = server(move |listener| {
            for attempt in 1..=4 {
                let mut socket = tungstenite::accept(accept(&listener)).unwrap();
                receive(&mut socket, false);
                if succeeds && attempt == 4 {
                    success(&mut socket, "retried", "first answer");
                } else {
                    socket
                        .send(Message::Text(
                            response("customer-secret-id", "")[0].to_string().into(),
                        ))
                        .unwrap();
                    socket.send(Message::Text(json!({
                        "type": "response.failed",
                        "response": {
                            "id": "customer-secret-id",
                            "error": {"type": "server_error", "code": "server_error", "status": 503,
                                "message": "secret-provider-body customer-secret-id bearer-secret first question"}
                        }
                    }).to_string().into())).unwrap();
                }
            }
        });
        let mut session = session_with_retries(&endpoint, 3).await;
        let projection = Projection::default();
        let (send, receive) = std::sync::mpsc::channel();
        session.set_retry_observer(Some(Arc::new(move |event| {
            let update = projection.observe(&AgentEvent::ProviderRetry(event));
            send.send((event, update)).unwrap();
        })));
        let mut turn = begin(&mut session, false).await;
        if succeeds {
            finished(&mut turn, "retried", "first answer").await;
        } else {
            tokio::time::timeout(WAIT, async {
                loop {
                    match turn.next_event(None).await {
                        Err(_) => break,
                        Ok(Some(ModelTurnEvent::Finished(_))) => panic!("exhaustion succeeded"),
                        Ok(Some(_)) => {}
                        Ok(None) => panic!("exhaustion did not return its failure"),
                    }
                }
            })
            .await
            .expect("exhaustion hung");
        }
        peer.join().unwrap();
        let observed: Vec<_> = receive.try_iter().collect();
        let scheduled: Vec<_> = observed
            .iter()
            .filter_map(|(event, _)| match event {
                ProviderRetryEvent::Scheduled(progress) => Some(progress.accounting.attempts),
                _ => None,
            })
            .collect();
        // The provider itself coalesces rapid schedules. Do not infer sends
        // from notice count: terminal accounting must retain all four sends.
        assert_eq!(scheduled.first(), Some(&1));
        assert!(scheduled.iter().all(|attempt| (1..=3).contains(attempt)));
        assert!(scheduled.windows(2).all(|pair| pair[0] < pair[1]));
        let terminals: Vec<_> = observed
            .iter()
            .filter(|(event, _)| !matches!(event, ProviderRetryEvent::Scheduled(_)))
            .collect();
        assert_eq!(terminals.len(), 1);
        let accounting = match terminals[0].0 {
            ProviderRetryEvent::Succeeded { accounting, .. } if succeeds => accounting,
            ProviderRetryEvent::Stopped(failure) if !succeeds => failure.accounting,
            _ => panic!("wrong retry terminal observation"),
        };
        assert_eq!(accounting.attempts, 4);
        assert_eq!(accounting.completed_backoff, Duration::ZERO);
        let updates: Vec<_> = observed
            .into_iter()
            .filter_map(|(_, update)| update)
            .collect();
        assert!((2..=4).contains(&updates.len()));
        let values: Vec<_> = updates
            .into_iter()
            .map(|update| serde_json::to_value(update).unwrap())
            .collect();
        assert!(
            values
                .iter()
                .all(|notice| notice["sessionUpdate"] == "notice")
        );
        assert!(
            values[0]["description"]
                .as_str()
                .unwrap()
                .starts_with("Attempt 1:")
        );
        let last = values.last().unwrap();
        assert!(
            last["title"]
                .as_str()
                .unwrap()
                .ends_with("after 4 attempts")
        );
        assert_eq!(last["severity"], if succeeds { "info" } else { "warning" });
        let encoded = serde_json::to_string(&values).unwrap();
        for secret in [
            "secret-provider-body",
            "customer-secret-id",
            "bearer-secret",
            "first question",
            "loopback-only",
            &endpoint,
        ] {
            assert!(!encoded.contains(secret), "retry notice leaked {secret}");
        }
    }
}

#[tokio::test]
async fn subscription_retries_correlated_transient_response_failure() {
    let (endpoint, peer) = server(|listener| {
        let mut failed = tungstenite::accept(accept(&listener)).unwrap();
        receive(&mut failed, false);
        failed
            .send(Message::Text(response("failed", "")[0].to_string().into()))
            .unwrap();
        failed
            .send(Message::Text(
                json!({
                    "type": "response.failed",
                    "response": {
                        "id": "failed",
                        "error": {"type": "server_error", "code": "server_error", "status": 503}
                    }
                })
                .to_string()
                .into(),
            ))
            .unwrap();
        // Keep the failed socket open: recovery must follow the terminal event,
        // not a transport disconnect. The replacement sends the full request.
        let mut fresh = tungstenite::accept(accept(&listener)).unwrap();
        receive(&mut fresh, false);
        success(&mut fresh, "retried", "first answer");
    });
    let mut session = session_with_retries(&endpoint, 1).await;
    let mut turn = begin(&mut session, false).await;
    finished(&mut turn, "retried", "first answer").await;
    peer.join().unwrap();
}

#[tokio::test]
async fn subscription_retries_uncorrelated_overload_on_fresh_socket() {
    for wrapped in [false, true] {
        let (endpoint, peer) = server(move |listener| {
            let mut failed = tungstenite::accept(accept(&listener)).unwrap();
            receive(&mut failed, false);
            success(&mut failed, "first-response", "first answer");
            // Fail a reused connection after acceptance, without a response ID.
            let incremental = receive_wire(&mut failed);
            assert_eq!(incremental["previous_response_id"], "first-response");
            failed
                .send(Message::Text(response("failed", "")[0].to_string().into()))
                .unwrap();
            let error = json!({
                "type": "service_unavailable_error",
                "code": "server_is_overloaded",
                "message": "The server is overloaded. Please try again later.",
                "status": 503
            });
            let failure = if wrapped {
                json!({"type": "error", "status": 503, "error": error})
            } else {
                json!({
                    "type": "response.failed",
                    "sequence_number": 2,
                    "response": {"status_code": 503, "error": error}
                })
            };
            failed
                .send(Message::Text(failure.to_string().into()))
                .unwrap();
            // Leave the failed socket open. Recovery must replace it and send
            // the complete transcript, not reuse its continuation checkpoint.
            let mut fresh = tungstenite::accept(accept(&listener)).unwrap();
            receive(&mut fresh, true);
            success(&mut fresh, "retried", "second answer");
        });
        let mut session = session_with_retries(&endpoint, 1).await;
        let mut first = begin(&mut session, false).await;
        finished(&mut first, "first-response", "first answer").await;
        drop(first);
        let mut turn = begin(&mut session, true).await;
        finished(&mut turn, "retried", "second answer").await;
        peer.join().unwrap();
    }
}

fn http_answer(id: &str) -> String {
    response(id, "HTTP answer")
        .into_iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect()
}

async fn http_session(endpoint: &str) -> ResponsesSession {
    retry_session(
        endpoint,
        Authentication::bearer("loopback-only"),
        OpenAIResponsesTransport::Http,
    )
    .await
}

async fn retry_session(
    endpoint: &str,
    authentication: Authentication,
    transport: OpenAIResponsesTransport,
) -> ResponsesSession {
    let config = subscription_responses_config(
        endpoint,
        "gpt-5.4".into(),
        authentication,
        subscription_resilience(),
        Some(ReasoningEffort::High),
    )
    .with_transport(transport);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let adapter = OpenAIResponsesAdapter::with_client(
        config,
        crate::request_budget::RequestBudget::default().inference_client(client),
    );
    ResponsesSession::start(adapter, SessionConfig::new("session"))
        .await
        .unwrap()
}

#[tokio::test]
async fn subscription_failed_refresh_does_not_replay_a_historical_401() {
    struct RefusedRefresh;
    #[async_trait]
    impl AuthenticationProvider for RefusedRefresh {
        async fn authenticate(
            &self,
            previous: Option<&AuthenticationAttempt>,
        ) -> Result<AuthenticationAttempt, HttpError> {
            if previous.is_some() {
                return Err(HttpError::Other("refresh refused".into()));
            }
            Authentication::bearer("loopback-only")
                .authenticate(None)
                .await
        }
    }
    let (endpoint, peer) = server(|listener| {
        http(&listener, "401 Unauthorized", "");
    });
    let session = retry_session(
        &endpoint,
        Authentication::new(RefusedRefresh),
        OpenAIResponsesTransport::Http,
    )
    .await;
    let error = tokio::time::timeout(WAIT, session.begin(request(false), None))
        .await
        .unwrap()
        .err()
        .unwrap();
    let failure = error.provider_failure().unwrap();
    assert_eq!(failure.reason, Failure::Authentication);
    assert_eq!(failure.upstream.http_status, Some(401));
    assert_eq!(failure.accounting.attempts, 1);
    peer.join().unwrap();
}

#[tokio::test]
async fn subscription_retries_statuses_until_success() {
    let (endpoint, peer) = server(|listener| {
        let (_, first) = http(&listener, "530 Origin Error", "");
        let (_, second) = http(&listener, "404 Not Found", "");
        let (_, third) = http(&listener, "200 OK", &http_answer("retried"));
        assert_eq!(first, second);
        assert_eq!(first, third);
    });
    let mut session = http_session(&endpoint).await;
    let (tx, events) = std::sync::mpsc::channel();
    session.set_retry_observer(Some(Arc::new(move |event| tx.send(event).unwrap())));
    tokio::time::timeout(WAIT, async {
        let mut turn = session.begin(request(false), None).await.unwrap();
        loop {
            match turn.next_event(None).await.unwrap() {
                Some(ModelTurnEvent::Finished(_)) => break,
                Some(_) => {}
                None => panic!("missing completion after status retries"),
            }
        }
    })
    .await
    .unwrap();
    peer.join().unwrap();
    // Intermediate progress is rate limited; the terminal accounting is exact.
    assert!(matches!(events.try_recv(), Ok(Retry::Scheduled(progress))
        if progress.upstream.http_status == Some(530)));
    let mut remaining: Vec<_> = events.try_iter().collect();
    assert!(
        matches!(remaining.pop(), Some(Retry::Succeeded { accounting, .. })
        if accounting.attempts == 3)
    );
    assert!(
        remaining
            .iter()
            .all(|event| matches!(event, Retry::Scheduled(progress)
        if progress.upstream.http_status == Some(404)))
    );
}

#[tokio::test]
async fn subscription_does_not_replay_an_uncorrelated_reused_socket_failure() {
    let (endpoint, peer) = server(|listener| {
        let mut socket = tungstenite::accept(accept(&listener)).unwrap();
        receive(&mut socket, false);
        success(&mut socket, "first-response", "first answer");
        let current = receive_wire(&mut socket);
        assert_eq!(current["previous_response_id"], "first-response");
        socket
            .send(Message::Text(
                json!({
                    "type":"error", "status":530, "error":{"type":"server_error", "status":530}
                })
                .to_string()
                .into(),
            ))
            .unwrap();
    });
    let mut session = session(&endpoint).await;
    let mut first = begin(&mut session, false).await;
    finished(&mut first, "first-response", "first answer").await;
    drop(first);
    let mut turn = begin(&mut session, true).await;
    let error = tokio::time::timeout(WAIT, turn.next_event(None))
        .await
        .unwrap()
        .unwrap_err();
    let failure = error.provider_failure().unwrap();
    assert_eq!(failure.reason, Failure::ResponseFailed);
    assert_eq!(failure.accounting.attempts, 1);
    peer.join().unwrap();
}

#[tokio::test]
async fn subscription_rejected_upgrade_honors_retry_after_and_remains_cancellable() {
    let (endpoint, peer) = server(|listener| {
        let (headers, _) = http(&listener, "530 Origin Error\r\nRetry-After: 120", "");
        assert!(headers.starts_with("GET "));
    });
    let mut session = retry_session(
        &endpoint,
        Authentication::bearer("loopback-only"),
        OpenAIResponsesTransport::Auto,
    )
    .await;
    let controller = agentkit_core::CancellationController::new();
    let cancellation = controller.handle().checkpoint();
    let (tx, events) = std::sync::mpsc::channel();
    session.set_retry_observer(Some(Arc::new(move |event| {
        if let Retry::Scheduled(progress) = event {
            tx.send(progress).unwrap();
            controller.interrupt();
        }
    })));
    assert!(matches!(
        tokio::time::timeout(WAIT, session.begin(request(false), Some(&cancellation)))
            .await
            .unwrap(),
        Err(LoopError::Cancelled)
    ));
    let progress = events.try_recv().unwrap();
    assert_eq!(progress.upstream.http_status, Some(530));
    assert_eq!(progress.next_delay, Duration::from_secs(120));
    peer.join().unwrap();
}

#[tokio::test]
async fn subscription_honors_rejection_hint_and_releases_session_on_cancel() {
    let (endpoint, peer) = server(|listener| {
        http(&listener, "404 Not Found\r\nRetry-After: 30", "");
        http(&listener, "200 OK", &http_answer("next"));
    });
    let mut session = http_session(&endpoint).await;
    let controller = agentkit_core::CancellationController::new();
    let cancellation = controller.handle().checkpoint();
    let (tx, events) = std::sync::mpsc::channel();
    session.set_retry_observer(Some(Arc::new(move |event| {
        tx.send(event).unwrap();
        if let Retry::Scheduled(progress) = event {
            assert_eq!(progress.next_delay, Duration::from_secs(30));
            controller.interrupt();
        }
    })));
    assert!(matches!(
        tokio::time::timeout(WAIT, session.begin(request(false), Some(&cancellation)))
            .await
            .unwrap(),
        Err(LoopError::Cancelled)
    ));
    assert!(matches!(events.try_recv(), Ok(Retry::Scheduled(_))));
    assert!(
        matches!(events.try_recv(), Ok(Retry::Stopped(failure)) if failure.reason == Failure::Cancelled)
    );
    let _next = session.begin(request(false), None).await.unwrap();
    peer.join().unwrap();
}

#[tokio::test]
async fn subscription_auto_426_fallback_stays_http_for_future_turns() {
    let (endpoint, peer) = server(|listener| {
        let (headers, _) = http(&listener, "426 Upgrade Required", "");
        assert!(headers.starts_with("GET /backend-api/codex/responses "));
        for second in [false, true] {
            let body = http_answer("fallback");
            let (headers, wire) = http(&listener, "200 OK", &body);
            assert!(
                headers.starts_with("POST /backend-api/codex/responses "),
                "fallback must remain sticky"
            );
            assert_eq!(wire["stream"], true);
            assert!(wire.get("previous_response_id").is_none());
            assert_transcript(&wire, second);
        }
    });
    let mut session = session(&endpoint).await;
    for second in [false, true] {
        let mut turn = begin(&mut session, second).await;
        finished(&mut turn, "fallback", "HTTP answer").await;
    }
    peer.join().unwrap();
}

#[tokio::test]
async fn subscription_websocket_reports_capacity_discovered_after_first_turn() {
    use super::catalog_tests;
    let (endpoint, peer) = server(|listener| {
        let mut socket = tungstenite::accept(accept(&listener)).unwrap();
        receive(&mut socket, false);
        success(&mut socket, "first-response", "first answer");
        let wire = receive_wire(&mut socket);
        assert_eq!(wire["previous_response_id"], "first-response");
        let input = wire["input"].as_array().unwrap();
        assert_eq!(input.len(), 1);
        assert_eq!(input[0]["content"][0]["text"], "second question");
        success(&mut socket, "second-response", "second answer");
    });
    let (adapter, catalog_listener, _directory) = catalog_tests::adapter().await;
    let mut deferred = adapter
        .start_session(SessionConfig::new("session"))
        .await
        .unwrap();
    // Use the existing loopback Responses configuration; retain the real
    // session-started discovery and its credential-bound cache.
    deferred.inner = session(&endpoint).await.inner;
    let catalog_request = catalog_tests::request(&catalog_listener).await;
    let mut first = deferred.begin_turn(request(false), None).await.unwrap();
    let mut first_usage = false;
    while let Some(event) = first.next_event(None).await.unwrap() {
        if let ModelTurnEvent::Usage(usage) = event {
            first_usage = true;
            assert!(!usage.metadata.contains_key("context_window"));
        }
    }
    assert!(first_usage);
    // A completed/dropped turn must not cancel in-flight session discovery.
    drop(first);
    catalog_tests::respond(catalog_request, "503 Service Unavailable", "").await;
    let retry = catalog_tests::request(&catalog_listener).await;
    catalog_tests::respond(
        retry,
        "200 OK",
        r#"{"models":[{"slug":"gpt-5.4","context_window":272000}]}"#,
    )
    .await;
    catalog_tests::discovered(&deferred).await;
    let mut second = deferred.begin_turn(request(true), None).await.unwrap();
    let mut second_usage = false;
    while let Some(event) = second.next_event(None).await.unwrap() {
        if let ModelTurnEvent::Usage(usage) = event {
            second_usage = true;
            assert_eq!(usage.metadata["context_window"], 272_000);
            assert_eq!(
                usage.metadata["openai.subscription.context_window"],
                272_000
            );
            assert_eq!(usage.tokens.unwrap().input_tokens, 3);
        }
    }
    assert!(second_usage);
    peer.join().unwrap();
}

#[tokio::test]
#[allow(clippy::result_large_err)] // tungstenite's handshake callback error type.
async fn subscription_proxy_socket_carries_only_the_proxy_token() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!(
        "http://{}/llm/openai/v1/responses",
        listener.local_addr().unwrap()
    );
    listener.set_nonblocking(true).unwrap();
    let peer = thread::spawn(move || {
        let mut socket = tungstenite::accept_hdr(
            accept(&listener),
            |request: &tungstenite::handshake::server::Request, response| {
                assert_eq!(request.uri().path(), "/llm/openai/v1/responses");
                assert_eq!(request.headers()["authorization"], "Bearer proxy-token");
                assert!(request.headers().get("chatgpt-account-id").is_none());
                assert_eq!(request.headers()["originator"], "kit");
                Ok(response)
            },
        )
        .unwrap();
        receive(&mut socket, false);
        tool_success(&mut socket, "first");
    });
    // No OpenAI login exists: the proxy holds the accounts.
    let mut adapter = OpenAiSubscriptionAdapter::new_with_reasoning_effort(
        SubscriptionConfig::new("gpt-5.4".into()).unwrap(),
        Some(ReasoningEffort::High),
    )
    .unwrap()
    .with_proxy(&endpoint, Authentication::bearer("proxy-token"))
    .unwrap();
    let catalog = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    adapter.catalog_client.endpoint = format!("http://{}/models", catalog.local_addr().unwrap());
    let (session, ()) = tokio::join!(
        adapter.start_session(SessionConfig::new("session")),
        async {
            let stream = super::catalog_tests::request(&catalog).await;
            super::catalog_tests::respond(stream, "200 OK", r#"{"models":[{"slug":"gpt-5.4","supported_reasoning_levels":[{"effort":"high"}]}]}"#).await;
        }
    );
    let mut session = session.unwrap();
    let mut turn = begin(&mut session, false).await;
    let output = finished(&mut turn, "first", "first answer").await;
    assert_continuations(&output, &session.authentication_binding);
    peer.join().unwrap();
}
