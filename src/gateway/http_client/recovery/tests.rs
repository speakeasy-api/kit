use super::*;
use axum::{
    Json, Router,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Sse},
    routing::post,
};
use serde_json::json;
use std::{
    convert::Infallible,
    io::{BufRead, Write},
};
use tokio::sync::{broadcast, mpsc};

#[test]
fn opaque_http_status_parser_is_anchored_and_never_matches_body_text() {
    for prefix in [
        "bounded HTTP: initialize HTTP ",
        "bounded HTTP: POST HTTP ",
        "bounded HTTP: SSE HTTP ",
    ] {
        let error = agent_client_protocol::Error::internal_error()
            .data(format!("{prefix}401 Unauthorized"));
        assert_eq!(diagnostic_status(&error), Some(401));
    }
    for text in [
        "HTTP 401 Unauthorized",
        "initialize: HTTP 401 Unauthorized: secret",
        "bounded HTTP: initialize HTTP 503 Service Unavailable: HTTP 401 Unauthorized",
        "bounded HTTP: POST HTTP 401 Unauthorizedevil",
        "bounded HTTP: POST HTTP 401 Unauthorized: secret",
        "bounded HTTP: POST HTTP 0401 Unauthorized",
        "body: bounded HTTP: initialize HTTP 401 Unauthorized",
    ] {
        let error = agent_client_protocol::Error::internal_error().data(text);
        assert_eq!(diagnostic_status(&error), None);
    }
}

#[test]
fn metadata_validation_requires_both_snapshot_bits_and_explicit_history_policy() {
    let full = json!({"_meta":{"kit/gateway":{"stateSnapshot":true,"configSnapshot":true,"historyAvailable":true}}});
    assert!(snapshot(&full, false).is_some());
    assert!(snapshot(&full, true).is_none());
    let mut no_replay = full.clone();
    no_replay["_meta"]["kit/gateway"]["historyAvailable"] = false.into();
    assert!(snapshot(&no_replay, true).is_some());
    for key in ["stateSnapshot", "configSnapshot", "historyAvailable"] {
        let mut missing = full.clone();
        missing["_meta"]["kit/gateway"]
            .as_object_mut()
            .unwrap()
            .remove(key);
        assert!(snapshot(&missing, false).is_none());
    }
}

#[test]
fn terminal_classification_uses_structured_metadata_only() {
    assert_eq!(
        terminal_reason(
            &json!({"error":{"message":"controller_replaced","data":{"terminal":false,"reason":"unavailable"}}})
        ),
        None
    );
    assert_eq!(
        terminal_reason(
            &json!({"error":{"data":{"terminal":false,"reason":"request_id_too_large"}}})
        ),
        None
    );
    assert_eq!(
        terminal_reason(&json!({"error":{"data":{"terminal":true,"reason":"root_denied"}}})),
        Some("root_denied")
    );
    assert_eq!(
        terminal_reason(
            &json!({"method":"session/update","params":{"update":{"sessionUpdate":"_gateway_controller","_meta":{"kit/gateway":{"terminal":false,"reason":"frame_too_large"}}}}})
        ),
        None
    );
    assert_eq!(
        terminal_reason(
            &json!({"method":"session/update","params":{"update":{"sessionUpdate":"_gateway_controller","_meta":{"kit/gateway":{"terminal":true,"reason":"controller_replaced"}}}}})
        ),
        Some("controller_replaced")
    );
}

#[test]
fn batch_rejection_is_once_per_request_and_reserves_internal_ids() {
    let mut output = Vec::new();
    reject(&mut output,&json!([{"id":1,"method":"session/prompt"},{"id":"two","method":"session/set_config_option"},{"method":"session/cancel"}]),"outcome_unknown",&Some("durable".into())).unwrap();
    let output: Vec<Value> = std::str::from_utf8(&output)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(output.len(), 2);
    assert_eq!(output[0]["error"]["data"]["reason"], "outcome_unknown");
    assert_eq!(output[1]["error"]["data"]["sessionId"], "durable");
    assert!(reserved(&json!("kit.gateway.internal/2/initialize")));
    assert!(!reserved(&json!(9223372036854775807i64)));
}

struct Server {
    remote: super::super::super::Remote,
    _credential: tempfile::NamedTempFile,
    task: tokio::task::JoinHandle<()>,
    requests: mpsc::UnboundedReceiver<Value>,
    events: broadcast::Sender<(String, Option<Value>)>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Server {
    async fn new(initial_status: Option<StatusCode>) -> Self {
        let (incoming, requests) = mpsc::unbounded_channel();
        let (events, _) = broadcast::channel::<(String, Option<Value>)>(128);
        let get_events = events.clone();
        let app = Router::new().route("/acp/v2",post(move |Json(message):Json<Value>| {
            let incoming = incoming.clone();
            async move {
                incoming.send(message.clone()).unwrap();
                if message["method"] == "initialize" {
                    if let Some(status) = initial_status.filter(|_| message["id"].is_number()) { return (status,"secret-response-body").into_response(); }
                    return ([("acp-connection-id","connection")],Json(json!({"jsonrpc":"2.0","id":message["id"],"result":{"protocolVersion":2,"info":{"name":"fault-server","version":"1"},"capabilities":{}}}))).into_response();
                }
                StatusCode::ACCEPTED.into_response()
            }
        }).get(move |headers:HeaderMap| {
            let receiver = get_events.subscribe();
            let scope = headers.get("acp-session-id").and_then(|v| v.to_str().ok()).unwrap_or("").to_owned();
            async move {
                Sse::new(futures_util::stream::unfold((receiver,scope), |(mut receiver,scope)| async move {
                    loop {
                        let (target,value) = receiver.recv().await.ok()?;
                        if target != scope && target != "*" { continue; }
                        let value = value?;
                        return Some((Ok::<_,Infallible>(axum::response::sse::Event::default().data(value.to_string())),(receiver,scope)));
                    }
                }))
            }
        }).delete(|| async { StatusCode::ACCEPTED }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let mut credential = tempfile::NamedTempFile::new().unwrap();
        writeln!(credential, "test-token").unwrap();
        Self {
            remote: super::super::super::Remote {
                url: format!("http://{address}"),
                credential_file: credential.path().to_owned(),
                session: None,
                no_replay: false,
            },
            _credential: credential,
            task,
            requests,
            events,
        }
    }
    fn update(&self, update: Value) {
        self.events.send(("durable".into(),Some(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"durable","update":update}})))).unwrap();
    }
    fn result(&self, request: &Value, result: Value, scope: &str) {
        self.events
            .send((
                scope.into(),
                Some(json!({"jsonrpc":"2.0","id":request["id"],"result":result})),
            ))
            .unwrap();
    }
}

// Real OS output stream, not a callback into the state machine. Assertions read
// the same serialized FIFO consumed by the local ACP client in production.
fn output_pipe() -> (
    std::os::unix::net::UnixStream,
    mpsc::UnboundedReceiver<Value>,
) {
    let (writer, reader) = std::os::unix::net::UnixStream::pair().unwrap();
    let (send, receive) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in io::BufReader::new(reader).lines() {
            let Ok(line) = line else {
                break;
            };
            if send.send(serde_json::from_str(&line).unwrap()).is_err() {
                break;
            }
        }
    });
    (writer, receive)
}
// Output is visible to an independent ACP peer before flush returns. This
// acknowledged OS pipe deterministically lets that peer enqueue its follow-up
// in that window, without callbacks or instrumentation in production code.
struct AcknowledgedOutput {
    writer: std::os::unix::net::UnixStream,
    consumed: std::sync::mpsc::Receiver<()>,
}
impl Write for AcknowledgedOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.writer.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()?;
        self.consumed
            .recv_timeout(Duration::from_secs(5))
            .map_err(io::Error::other)
    }
}
fn follow_up_during_publication(
    input: mpsc::Sender<(Instant, io::Result<String>)>,
    on_commit: bool,
    next: Value,
) -> (AcknowledgedOutput, mpsc::UnboundedReceiver<Value>) {
    let (writer, reader) = std::os::unix::net::UnixStream::pair().unwrap();
    let (consumed, acknowledgement) = std::sync::mpsc::channel();
    let (observed, receive) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        let mut follow_up = Some((input, next));
        for line in io::BufReader::new(reader).lines() {
            let value: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let ready = if on_commit {
                value["params"]["_meta"][META]["kind"] == "commit"
            } else {
                value["id"] == 1 && value.get("result").is_some()
            };
            if ready && let Some((input, next)) = follow_up.take() {
                input
                    .blocking_send((Instant::now(), Ok(next.to_string())))
                    .unwrap();
            }
            if observed.send(value).is_err() || consumed.send(()).is_err() {
                break;
            }
        }
    });
    (
        AcknowledgedOutput {
            writer,
            consumed: acknowledgement,
        },
        receive,
    )
}

fn frame(id: u64, method: &str, params: Value) -> (Instant, io::Result<String>) {
    (
        Instant::now(),
        Ok(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}).to_string()),
    )
}
async fn until_id(output: &mut mpsc::UnboundedReceiver<Value>, id: Value) -> Value {
    loop {
        let value = output.recv().await.unwrap();
        if value.get("id") == Some(&id) {
            return value;
        }
    }
}
async fn until_kind(output: &mut mpsc::UnboundedReceiver<Value>, kind: &str) -> Value {
    loop {
        let value = output.recv().await.unwrap();
        if value["params"]["_meta"][META]["kind"] == kind {
            return value;
        }
    }
}

#[tokio::test]
async fn real_http_401_is_terminal_and_does_not_leak_body() {
    let mut server = Server::new(Some(StatusCode::UNAUTHORIZED)).await;
    let (send, lines) = mpsc::channel(16);
    send.send(frame(1, "initialize", initialize_params().unwrap()))
        .await
        .unwrap();
    let mut output = Vec::new();
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        run(server.remote.clone(), "/remote".into(), lines, &mut output),
    )
    .await
    .unwrap();
    assert!(result.unwrap_err().to_string().contains("HTTP 401"));
    assert!(
        !String::from_utf8(output)
            .unwrap()
            .contains("secret-response-body")
    );
    assert_eq!(
        server.requests.recv().await.unwrap()["method"],
        "initialize"
    );
    assert!(server.requests.try_recv().is_err());
}

#[tokio::test]
async fn lost_create_response_fails_closed_without_creating_twice() {
    let mut server = Server::new(None).await;
    let remote = server.remote.clone();
    let (send, lines) = mpsc::channel(16);
    let (writer, mut output) = output_pipe();
    let scenario = async {
        send.send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        until_id(&mut output, json!(1)).await;
        assert_eq!(
            server.requests.recv().await.unwrap()["method"],
            "initialize"
        );
        send.send(frame(
            2,
            "session/new",
            json!({"cwd":"/local","mcpServers":[]}),
        ))
        .await
        .unwrap();
        let new = server.requests.recv().await.unwrap();
        assert_eq!(new["method"], "session/new");
        server.events.send(("*".into(), None)).unwrap();
        let error = until_id(&mut output, json!(2)).await;
        assert_eq!(error["error"]["data"]["reason"], "outcome_unknown");
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(run(remote, "/remote".into(), lines, writer), scenario)
    })
    .await
    .unwrap();
    assert!(result.unwrap_err().to_string().contains("kit gateway list"));
    assert!(server.requests.try_recv().is_err());
}

#[tokio::test]
async fn lost_prompt_reinitializes_and_replays_same_session_before_commit() {
    let mut server = Server::new(None).await;
    let remote = server.remote.clone();
    let (send, lines) = mpsc::channel(16);
    let (writer, mut output) = follow_up_during_publication(
        send.clone(),
        true,
        json!({"jsonrpc":"2.0","id":5,"method":"session/prompt","params":{"sessionId":"durable","prompt":[]}}),
    );
    let scenario = async {
        send.send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        until_id(&mut output, json!(1)).await;
        server.requests.recv().await.unwrap();
        send.send(frame(
            2,
            "session/new",
            json!({"cwd":"/local","mcpServers":[]}),
        ))
        .await
        .unwrap();
        let new = server.requests.recv().await.unwrap();
        server.result(&new,json!({"sessionId":"durable","configOptions":[],"_meta":{"kit/gateway":{"attachment":"owner-1"}}}),"");
        until_id(&mut output, json!(2)).await;
        send.send(frame(
            3,
            "session/prompt",
            json!({"sessionId":"durable","prompt":[]}),
        ))
        .await
        .unwrap();
        assert_eq!(
            server.requests.recv().await.unwrap()["method"],
            "session/prompt"
        );
        server.events.send(("*".into(), None)).unwrap();
        assert_eq!(
            until_id(&mut output, json!(3)).await["error"]["data"]["reason"],
            "outcome_unknown"
        );
        let begin = until_kind(&mut output, "begin").await;
        send.send(frame(
            4,
            "session/prompt",
            json!({"sessionId":"durable","prompt":[]}),
        ))
        .await
        .unwrap();
        assert_eq!(
            until_id(&mut output, json!(4)).await["error"]["data"]["reason"],
            "not_sent"
        );
        let init = server.requests.recv().await.unwrap();
        assert_eq!(init["method"], "initialize");
        let resume = server.requests.recv().await.unwrap();
        assert_eq!(resume["method"], "session/resume");
        assert_eq!(resume["params"]["sessionId"], "durable");
        assert_eq!(resume["params"]["cwd"], "/remote");
        assert_eq!(resume["params"]["replayFrom"], json!({"type":"start"}));
        let fence = &resume["params"]["_meta"]["kit/gateway"];
        assert_eq!(fence["previousAttachment"], "owner-1");
        assert_eq!(fence["recoveryAttempt"], 1);
        assert_eq!(fence["recoveryId"].as_str().unwrap().len(), 64);
        let recovery_id = fence["recoveryId"].clone();
        // The first resume committed remotely, but its response is lost. The
        // next attempt must retain sequence authority and fence old work.
        server.update(json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"candidate one"}}));
        until_kind(&mut output, "replay").await;
        server.events.send(("*".into(), None)).unwrap();
        let second_begin = until_kind(&mut output, "begin").await;
        assert!(
            second_begin["params"]["_meta"][META]["epoch"]
                .as_u64()
                .unwrap()
                > begin["params"]["_meta"][META]["epoch"].as_u64().unwrap()
        );
        let begin = second_begin;
        assert_eq!(
            server.requests.recv().await.unwrap()["method"],
            "initialize"
        );
        let resume = server.requests.recv().await.unwrap();
        assert_eq!(resume["method"], "session/resume");
        assert_eq!(
            resume["params"]["_meta"]["kit/gateway"]["previousAttachment"],
            "owner-1"
        );
        assert_eq!(
            resume["params"]["_meta"]["kit/gateway"]["recoveryId"],
            recovery_id
        );
        assert_eq!(
            resume["params"]["_meta"]["kit/gateway"]["recoveryAttempt"],
            2
        );
        server.update(json!({"sessionUpdate":"config_option_update","configOptions":[]}));
        server.update(json!({"sessionUpdate":"state_update","state":"idle"}));
        server.result(&resume,json!({"_meta":{"kit/gateway":{"attachment":"owner-2","historyAvailable":true,"stateSnapshot":true,"configSnapshot":true}}}),"durable");
        let config = until_kind(&mut output, "replay").await;
        assert_eq!(
            config["params"]["update"]["sessionUpdate"],
            "config_option_update"
        );
        let state = until_kind(&mut output, "replay").await;
        assert_eq!(state["params"]["update"]["sessionUpdate"], "state_update");
        let commit = until_kind(&mut output, "commit").await;
        assert_eq!(
            commit["params"]["_meta"][META]["epoch"],
            begin["params"]["_meta"][META]["epoch"]
        );
        assert_eq!(commit["params"]["_meta"][META]["historyAvailable"], true);
        let follow_up = tokio::select! {
            request = server.requests.recv() => request.unwrap(),
            response = until_id(&mut output,json!(5)) => panic!("post-commit request rejected: {response}"),
        };
        assert_eq!(follow_up["method"], "session/prompt");
        server.result(&follow_up, json!({"stopReason":"end_turn"}), "durable");
        assert!(
            until_id(&mut output, json!(5))
                .await
                .get("result")
                .is_some()
        );
        drop(send);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(run(remote, "/remote".into(), lines, writer), scenario)
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(server.requests.try_recv().is_err());
}

#[tokio::test]
async fn initial_initialize_loss_retries_safely_and_preserves_local_id() {
    let mut server = Server::new(Some(StatusCode::SERVICE_UNAVAILABLE)).await;
    let mut remote = server.remote.clone();
    remote.session = Some("durable".into());
    let (send, lines) = mpsc::channel(16);
    let (writer, mut output) = output_pipe();
    let scenario = async {
        send.send(frame(7, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        let result = until_id(&mut output, json!(7)).await;
        assert_eq!(result["result"]["protocolVersion"], 2);
        assert_eq!(server.requests.recv().await.unwrap()["id"], 7);
        let retry = server.requests.recv().await.unwrap();
        assert_eq!(retry["method"], "initialize");
        assert!(reserved(&retry["id"]));
        assert_eq!(retry["params"], initialize_params().unwrap());
        drop(send);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(run(remote, "/remote".into(), lines, writer), scenario)
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(server.requests.try_recv().is_err());
}

#[tokio::test]
async fn eof_during_backoff_cancels_recovery_without_another_http_attempt() {
    let mut server = Server::new(None).await;
    let remote = server.remote.clone();
    let (send, lines) = mpsc::channel(16);
    let (writer, mut output) = output_pipe();
    let scenario = async {
        send.send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        until_id(&mut output, json!(1)).await;
        server.requests.recv().await.unwrap();
        send.send(frame(
            2,
            "session/new",
            json!({"cwd":"/local","mcpServers":[]}),
        ))
        .await
        .unwrap();
        let new = server.requests.recv().await.unwrap();
        server.result(&new,json!({"sessionId":"durable","configOptions":[],"_meta":{"kit/gateway":{"attachment":"owner-1"}}}),"");
        until_id(&mut output, json!(2)).await;
        send.send(frame(
            3,
            "session/prompt",
            json!({"sessionId":"durable","prompt":[]}),
        ))
        .await
        .unwrap();
        server.requests.recv().await.unwrap();
        server.events.send(("*".into(), None)).unwrap();
        until_kind(&mut output, "begin").await;
        drop(send);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(run(remote, "/remote".into(), lines, writer), scenario)
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(server.requests.try_recv().is_err());
}

#[tokio::test]
async fn recovered_initialize_accepts_follow_up_before_output_flush_returns() {
    let mut server = Server::new(Some(StatusCode::SERVICE_UNAVAILABLE)).await;
    let remote = server.remote.clone();
    let (send, lines) = mpsc::channel(16);
    let (writer, mut output) = follow_up_during_publication(
        send.clone(),
        false,
        json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/local","mcpServers":[]}}),
    );
    let scenario = async {
        send.send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        assert_eq!(server.requests.recv().await.unwrap()["id"], 1);
        assert!(reserved(&server.requests.recv().await.unwrap()["id"]));
        assert_eq!(
            until_id(&mut output, json!(1)).await["result"]["protocolVersion"],
            2
        );
        let new = tokio::select! {
            request = server.requests.recv() => request.unwrap(),
            response = until_id(&mut output,json!(2)) => panic!("post-initialize request rejected: {response}"),
        };
        assert_eq!(new["method"], "session/new");
        server.result(&new,json!({"sessionId":"durable","configOptions":[],"_meta":{"kit/gateway":{"attachment":"owner-1"}}}),"");
        assert_eq!(
            until_id(&mut output, json!(2)).await["result"]["sessionId"],
            "durable"
        );
        drop(send);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(run(remote, "/remote".into(), lines, writer), scenario)
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(server.requests.try_recv().is_err());
}

#[tokio::test]
async fn non_terminal_frame_too_large_controller_notice_triggers_recovery() {
    let mut server = Server::new(None).await;
    let remote = server.remote.clone();
    let (send, lines) = mpsc::channel(16);
    let (writer, mut output) = output_pipe();
    let scenario = async {
        send.send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        let init = server.requests.recv().await.unwrap();
        assert_eq!(init["method"], "initialize");
        until_id(&mut output, json!(1)).await;
        send.send(frame(
            2,
            "session/new",
            json!({"cwd":"/local","mcpServers":[]}),
        ))
        .await
        .unwrap();
        let new = server.requests.recv().await.unwrap();
        server.result(
            &new,
            json!({"sessionId":"durable","configOptions":[],"_meta":{"kit/gateway":{"attachment":"owner-1"}}}),
            "",
        );
        until_id(&mut output, json!(2)).await;

        // Emit a non-terminal frame_too_large controller notice -> bundled client MUST enter
        // automatic recovery rather than exiting as terminal controller_replaced!
        server
            .events
            .send((
                "*".into(),
                Some(json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": "durable",
                        "update": {
                            "sessionUpdate": "_gateway_controller",
                            "_meta": {
                                "kit/gateway": {
                                    "reason": "frame_too_large",
                                    "terminal": false
                                }
                            }
                        }
                    }
                })),
            ))
            .unwrap();
        until_kind(&mut output, "begin").await;

        let reinit = server.requests.recv().await.unwrap();
        assert_eq!(reinit["method"], "initialize");
        let resume = server.requests.recv().await.unwrap();
        assert_eq!(resume["method"], "session/resume");
        assert_eq!(resume["params"]["sessionId"], "durable");
        assert_eq!(
            resume["params"]["_meta"]["kit/gateway"]["previousAttachment"],
            "owner-1"
        );
        server.update(json!({"sessionUpdate":"config_option_update","configOptions":[]}));
        server.update(json!({"sessionUpdate":"state_update","state":"idle"}));
        server.result(
            &resume,
            json!({"_meta":{"kit/gateway":{"attachment":"owner-2","historyAvailable":true,"stateSnapshot":true,"configSnapshot":true}}}),
            "durable",
        );
        until_kind(&mut output, "commit").await;
        drop(send);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(run(remote, "/remote".into(), lines, writer), scenario)
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(server.requests.try_recv().is_err());
}

#[tokio::test]
async fn real_gateway_full_replay_preserves_frame_too_large_cause_and_keeps_explicit_no_replay_opt_in()
 {
    use super::super::super::{
        Actor, BearerToken, DEFAULT_CLIENT_REQUEST_TIMEOUT, Entry, Gateway, MAX_HTTP_FRAME, router,
    };
    use std::{
        collections::HashMap,
        process::Stdio,
        sync::{Arc, atomic::AtomicBool},
    };
    use tokio::sync::{Mutex, watch};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let mut credential = tempfile::NamedTempFile::new().unwrap();
    writeln!(credential, "test-token").unwrap();
    let token_path = credential.path().to_owned();
    let gateway = Arc::new(Gateway {
        stopping: AtomicBool::new(false),
        token: BearerToken::load(&token_path).unwrap(),
        roots: vec![root.clone()],
        pinned_session: None,
        client_request_timeout: DEFAULT_CLIENT_REQUEST_TIMEOUT,
        sessions: Mutex::new(HashMap::new()),
    });

    let source = format!(
        r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
oversized = 'x' * ({} + 2048)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({{'jsonrpc':'2.0','id':req['id'],'result':{{'protocolVersion':2,'info':{{'name':'fake','version':'1'}},'capabilities':{{}}}}}})
    elif m in ('session/new', 'session/resume'):
        emit({{'jsonrpc':'2.0','id':req['id'],'result':{{'sessionId':'oversized-replay','configOptions':[]}}}})
    elif m == 'kit/session/status':
        if req['params'].get('emit_oversized'):
            emit({{'jsonrpc':'2.0','method':'session/update','params':{{'sessionId':'oversized-replay','update':{{'sessionUpdate':'agent_message_chunk','content':{{'type':'text','text':oversized}}}}}}}})
        emit({{'jsonrpc':'2.0','id':req['id'],'result':{{'settled':True}}}})
    elif 'id' in req:
        emit({{'jsonrpc':'2.0','id':req['id'],'result':{{}}}})
"#,
        MAX_HTTP_FRAME
    );
    let child = tokio::process::Command::new("python3")
        .args(["-u", "-c", &source])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let actor = Actor::new(
        "oversized-replay".into(),
        root.clone(),
        false,
        false,
        DEFAULT_CLIENT_REQUEST_TIMEOUT,
    );
    let (actor_tx, actor_rx) = mpsc::channel(32);
    let (completion, stopped) = watch::channel(());
    tokio::spawn(async move {
        actor.run(child, actor_rx).await;
        drop(completion);
    });
    gateway.sessions.lock().await.insert(
        "oversized-replay".into(),
        Entry {
            root: root.clone(),
            sender: actor_tx,
            stopped,
        },
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = router(gateway).unwrap();
    let server_task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // 1) Default client (no_replay: false) attaches, triggers an oversized live update, enters
    // automatic recovery, and hits terminal `replay_unavailable` on real full replay -> both the
    // emitted failure notice and returned error must preserve `frame_too_large` alongside
    // `replay_unavailable` and the explicit `--remote-no-replay` opt-in.
    let remote = super::super::super::Remote {
        url: format!("http://{address}"),
        credential_file: token_path.clone(),
        session: Some("oversized-replay".into()),
        no_replay: false,
    };
    let (send, lines) = mpsc::channel(16);
    let (writer, mut output) = output_pipe();
    let scenario = async {
        send.send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        until_id(&mut output, json!(1)).await;
        send.send(frame(2, "session/new", json!({"cwd":root,"mcpServers":[]})))
            .await
            .unwrap();
        let initial_commit = until_kind(&mut output, "commit").await;
        assert_eq!(
            initial_commit["params"]["_meta"][META]["historyAvailable"],
            true
        );
        until_id(&mut output, json!(2)).await;

        send.send(frame(
            3,
            "kit/session/status",
            json!({"sessionId":"oversized-replay","emit_oversized":true}),
        ))
        .await
        .unwrap();
        let begin = until_kind(&mut output, "begin").await;
        assert!(begin["params"]["_meta"][META]["epoch"].as_u64().unwrap() >= 2);
        let failed = until_kind(&mut output, "failed").await;
        let failed_msg = failed["params"]["update"]["description"].as_str().unwrap();
        assert_eq!(failed["params"]["_meta"][META]["message"], failed_msg);
        assert!(
            failed_msg.contains("replay_unavailable")
                && failed_msg.contains("frame_too_large")
                && failed_msg.contains("--remote-no-replay"),
            "failed notice must preserve both replay_unavailable and frame_too_large: {failed_msg}"
        );
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(run(remote, root.clone(), lines, writer), scenario)
    })
    .await
    .unwrap();
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("replay_unavailable")
            && err.contains("frame_too_large")
            && err.contains("--remote-no-replay"),
        "returned error must preserve both replay_unavailable and frame_too_large: {err}"
    );

    // 2) Explicit --remote-no-replay opt-in attaches cleanly to the same resident session.
    let remote_no_replay = super::super::super::Remote {
        url: format!("http://{address}"),
        credential_file: token_path,
        session: Some("oversized-replay".into()),
        no_replay: true,
    };
    let (send2, lines2) = mpsc::channel(16);
    let (writer2, mut output2) = output_pipe();
    let scenario2 = async {
        send2
            .send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        until_id(&mut output2, json!(1)).await;
        send2
            .send(frame(2, "session/new", json!({"cwd":root,"mcpServers":[]})))
            .await
            .unwrap();
        let commit = until_kind(&mut output2, "commit").await;
        assert_eq!(commit["params"]["_meta"][META]["historyAvailable"], false);
        until_id(&mut output2, json!(2)).await;
        send2
            .send(frame(
                3,
                "kit/session/status",
                json!({"sessionId":"oversized-replay"}),
            ))
            .await
            .unwrap();
        let reply = until_id(&mut output2, json!(3)).await;
        assert_eq!(reply["result"]["settled"], true);
        drop(send2);
    };
    let (result2, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(
            run(remote_no_replay, root.clone(), lines2, writer2),
            scenario2
        )
    })
    .await
    .unwrap();
    result2.unwrap();
    server_task.abort();
}

#[tokio::test]
async fn bundled_bridge_stays_alive_and_completes_other_pending_after_request_id_too_large() {
    use super::super::super::{
        Actor, BearerToken, DEFAULT_CLIENT_REQUEST_TIMEOUT, Entry, Gateway, MAX_REQUEST_ID_BYTES,
        router,
    };
    use std::{
        collections::HashMap,
        process::Stdio,
        sync::{Arc, atomic::AtomicBool},
    };
    use tokio::sync::{Mutex, watch};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let mut credential = tempfile::NamedTempFile::new().unwrap();
    writeln!(credential, "test-token").unwrap();
    let token_path = credential.path().to_owned();
    let gateway = Arc::new(Gateway {
        stopping: AtomicBool::new(false),
        token: BearerToken::load(&token_path).unwrap(),
        roots: vec![root.clone()],
        pinned_session: None,
        client_request_timeout: DEFAULT_CLIENT_REQUEST_TIMEOUT,
        sessions: Mutex::new(HashMap::new()),
    });

    let source = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
held = []
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'bridge-id-limit','configOptions':[]}})
    elif m == 'kit/session/status':
        if req['params'].get('hold'):
            held.append(req['id'])
            continue
        if req['params'].get('release'):
            for rid in held:
                emit({'jsonrpc':'2.0','id':rid,'result':{'heldReleased':True}})
            held.clear()
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'settled':True}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    let child = tokio::process::Command::new("python3")
        .args(["-u", "-c", source])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let actor = Actor::new(
        "bridge-id-limit".into(),
        root.clone(),
        false,
        false,
        DEFAULT_CLIENT_REQUEST_TIMEOUT,
    );
    let (actor_tx, actor_rx) = mpsc::channel(32);
    let (completion, stopped) = watch::channel(());
    tokio::spawn(async move {
        actor.run(child, actor_rx).await;
        drop(completion);
    });
    gateway.sessions.lock().await.insert(
        "bridge-id-limit".into(),
        Entry {
            root: root.clone(),
            sender: actor_tx,
            stopped,
        },
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = router(gateway).unwrap();
    let server_task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let remote = super::super::super::Remote {
        url: format!("http://{address}"),
        credential_file: token_path,
        session: Some("bridge-id-limit".into()),
        no_replay: false,
    };
    let (send, lines) = mpsc::channel(16);
    let (writer, mut output) = output_pipe();
    let over_budget_id = "o".repeat(MAX_REQUEST_ID_BYTES + 256);
    let scenario = async {
        send.send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        until_id(&mut output, json!(1)).await;
        send.send(frame(2, "session/new", json!({"cwd":root,"mcpServers":[]})))
            .await
            .unwrap();
        until_kind(&mut output, "commit").await;
        until_id(&mut output, json!(2)).await;

        // Keep an unrelated request in flight across the over-budget ID rejection.
        send.send(frame(
            3,
            "kit/session/status",
            json!({"sessionId":"bridge-id-limit","hold":true}),
        ))
        .await
        .unwrap();
        send.send((
            Instant::now(),
            Ok(json!({
                "jsonrpc": "2.0",
                "id": over_budget_id,
                "method": "kit/session/status",
                "params": {"sessionId": "bridge-id-limit"}
            })
            .to_string()),
        ))
        .await
        .unwrap();
        let rejected = until_id(&mut output, json!(over_budget_id)).await;
        assert_eq!(rejected["error"]["code"], -32000);
        assert_eq!(rejected["error"]["data"]["reason"], "request_id_too_large");
        assert_eq!(rejected["error"]["data"]["terminal"], false);

        // Bridge stays alive: releasing the unrelated in-flight request completes it normally
        // instead of failing it with `outcome_unknown`.
        send.send(frame(
            4,
            "kit/session/status",
            json!({"sessionId":"bridge-id-limit","release":true}),
        ))
        .await
        .unwrap();
        let mut saw_held = false;
        let mut saw_release = false;
        while !saw_held || !saw_release {
            let msg = output.recv().await.unwrap();
            if msg["id"] == 3 {
                assert_eq!(msg["result"]["heldReleased"], true);
                saw_held = true;
            }
            if msg["id"] == 4 {
                assert_eq!(msg["result"]["settled"], true);
                saw_release = true;
            }
        }
        drop(send);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(run(remote, root.clone(), lines, writer), scenario)
    })
    .await
    .unwrap();
    result.unwrap();
    server_task.abort();
}

#[tokio::test]
async fn bundled_bridge_keeps_initialize_and_explicit_attach_retryable_after_request_id_too_large()
{
    use super::super::super::{
        Actor, BearerToken, DEFAULT_CLIENT_REQUEST_TIMEOUT, Entry, Gateway, MAX_HTTP_FRAME,
        MAX_REQUEST_ID_BYTES, router,
    };
    use std::{
        collections::HashMap,
        process::Stdio,
        sync::{Arc, atomic::AtomicBool},
    };
    use tokio::sync::{Mutex, watch};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let mut credential = tempfile::NamedTempFile::new().unwrap();
    writeln!(credential, "test-token").unwrap();
    let token_path = credential.path().to_owned();
    let gateway = Arc::new(Gateway {
        stopping: AtomicBool::new(false),
        token: BearerToken::load(&token_path).unwrap(),
        roots: vec![root.clone()],
        pinned_session: None,
        client_request_timeout: DEFAULT_CLIENT_REQUEST_TIMEOUT,
        sessions: Mutex::new(HashMap::new()),
    });

    let source = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'bridge-retry','configOptions':[]}})
    elif m == 'kit/session/status':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'settled':True}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    let child = tokio::process::Command::new("python3")
        .args(["-u", "-c", source])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let actor = Actor::new(
        "bridge-retry".into(),
        root.clone(),
        false,
        false,
        DEFAULT_CLIENT_REQUEST_TIMEOUT,
    );
    let (actor_tx, actor_rx) = mpsc::channel(32);
    let (completion, stopped) = watch::channel(());
    tokio::spawn(async move {
        actor.run(child, actor_rx).await;
        drop(completion);
    });
    gateway.sessions.lock().await.insert(
        "bridge-retry".into(),
        Entry {
            root: root.clone(),
            sender: actor_tx,
            stopped,
        },
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = router(gateway).unwrap();
    let server_task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let remote = super::super::super::Remote {
        url: format!("http://{address}"),
        credential_file: token_path,
        session: Some("bridge-retry".into()),
        no_replay: false,
    };
    let (send, lines) = mpsc::channel(16);
    let (writer, mut output) = output_pipe();
    let over_budget_id = "o".repeat(MAX_REQUEST_ID_BYTES + 256);
    let unfitting_id = "u".repeat(MAX_HTTP_FRAME - 80);
    let scenario = async {
        // 1) Over-budget ID on initialize returns non-terminal rejection and leaves initialize retryable.
        send.send((
            Instant::now(),
            Ok(json!({
                "jsonrpc": "2.0",
                "id": over_budget_id,
                "method": "initialize",
                "params": initialize_params().unwrap()
            })
            .to_string()),
        ))
        .await
        .unwrap();
        let init_err = until_id(&mut output, json!(over_budget_id)).await;
        assert_eq!(init_err["error"]["data"]["reason"], "request_id_too_large");
        assert_eq!(init_err["error"]["data"]["terminal"], false);

        send.send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        let init_ok = until_id(&mut output, json!(1)).await;
        assert!(init_ok.get("result").is_some());

        // 2) Over-budget ID on the first explicit --remote-session attach returns non-terminal
        //    rejection without rewriting or terminating the bridge, so a valid retry attaches cleanly.
        send.send((
            Instant::now(),
            Ok(json!({
                "jsonrpc": "2.0",
                "id": over_budget_id,
                "method": "session/new",
                "params": {"cwd": root, "mcpServers": []}
            })
            .to_string()),
        ))
        .await
        .unwrap();
        let attach_err = until_id(&mut output, json!(over_budget_id)).await;
        assert_eq!(
            attach_err["error"]["data"]["reason"],
            "request_id_too_large"
        );
        assert_eq!(attach_err["error"]["data"]["terminal"], false);

        send.send(frame(2, "session/new", json!({"cwd":root,"mcpServers":[]})))
            .await
            .unwrap();
        until_kind(&mut output, "commit").await;
        let attach_ok = until_id(&mut output, json!(2)).await;
        assert!(attach_ok.get("result").is_some());

        send.send(frame(
            3,
            "kit/session/status",
            json!({"sessionId":"bridge-retry"}),
        ))
        .await
        .unwrap();
        let status = until_id(&mut output, json!(3)).await;
        assert_eq!(status["result"]["settled"], true);

        // 3) An over-budget ID whose correlated rejection exceeds MAX_HTTP_FRAME fails the bridge
        //    cleanly without emitting an oversized error frame echoing that ID.
        send.send((
            Instant::now(),
            Ok(json!({
                "jsonrpc": "2.0",
                "id": unfitting_id,
                "method": "session/list",
                "params": {}
            })
            .to_string()),
        ))
        .await
        .unwrap();
        let mut failed = None;
        while failed.is_none() {
            let value = output.recv().await.unwrap();
            assert!(
                value.get("id") != Some(&json!(unfitting_id)),
                "must not emit an oversized error frame echoing the unfitting ID"
            );
            if value["params"]["_meta"][META]["kind"] == "failed" {
                failed = Some(value);
            }
        }
        let failed = failed.unwrap();
        assert!(
            failed["params"]["update"]["description"]
                .as_str()
                .unwrap()
                .contains("request id exceeds")
        );
        assert!(
            output.try_recv().is_err(),
            "must not emit any frame after terminal failure"
        );
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(run(remote, root.clone(), lines, writer), scenario)
    })
    .await
    .unwrap();
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("request id exceeds"),
        "expected transport failure for unfitting ID, got: {err}"
    );
    server_task.abort();
}

#[tokio::test]
async fn reconnect_backoff_applies_request_id_bounds_and_preserves_not_sent_for_valid_ids() {
    use super::super::super::{MAX_HTTP_FRAME, MAX_REQUEST_ID_BYTES};

    // 1) During reconnect backoff: valid-ID requests still get `not_sent`, while fitting
    //    over-budget IDs get `request_id_too_large` (`terminal: false`), and recovery still commits.
    let mut server = Server::new(None).await;
    let remote = server.remote.clone();
    let (send, lines) = mpsc::channel(16);
    let (writer, mut output) = output_pipe();
    let over_budget_id = "o".repeat(MAX_REQUEST_ID_BYTES + 256);
    let scenario = async {
        send.send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        assert_eq!(
            server.requests.recv().await.unwrap()["method"],
            "initialize"
        );
        until_id(&mut output, json!(1)).await;
        send.send(frame(
            2,
            "session/new",
            json!({"cwd":"/local","mcpServers":[]}),
        ))
        .await
        .unwrap();
        let new = server.requests.recv().await.unwrap();
        server.result(
            &new,
            json!({"sessionId":"durable","configOptions":[],"_meta":{"kit/gateway":{"attachment":"owner-1"}}}),
            "",
        );
        until_id(&mut output, json!(2)).await;

        // Drop transport so bridge enters reconnect backoff (250 ms delay after `begin`).
        server.events.send(("*".into(), None)).unwrap();
        until_kind(&mut output, "begin").await;

        // Immediately send both a valid-ID request and a fitting over-budget-ID request during backoff.
        send.send(frame(
            3,
            "kit/session/status",
            json!({"sessionId":"durable"}),
        ))
        .await
        .unwrap();
        send.send((
            Instant::now(),
            Ok(json!({
                "jsonrpc": "2.0",
                "id": over_budget_id,
                "method": "kit/session/status",
                "params": {"sessionId": "durable"}
            })
            .to_string()),
        ))
        .await
        .unwrap();
        let valid_rejected = until_id(&mut output, json!(3)).await;
        assert_eq!(valid_rejected["error"]["data"]["reason"], "not_sent");
        let over_rejected = until_id(&mut output, json!(over_budget_id)).await;
        assert_eq!(
            over_rejected["error"]["data"]["reason"],
            "request_id_too_large"
        );
        assert_eq!(over_rejected["error"]["data"]["terminal"], false);

        // Recovery still completes normally after backoff.
        assert_eq!(
            server.requests.recv().await.unwrap()["method"],
            "initialize"
        );
        let resume = server.requests.recv().await.unwrap();
        assert_eq!(resume["method"], "session/resume");
        server.update(json!({"sessionUpdate":"config_option_update","configOptions":[]}));
        server.update(json!({"sessionUpdate":"state_update","state":"idle"}));
        server.result(
            &resume,
            json!({"_meta":{"kit/gateway":{"attachment":"owner-2","historyAvailable":true,"stateSnapshot":true,"configSnapshot":true}}}),
            "durable",
        );
        until_kind(&mut output, "commit").await;
        drop(send);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(run(remote, "/remote".into(), lines, writer), scenario)
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(server.requests.try_recv().is_err());

    // 2) An unfitting over-budget ID received during reconnect backoff fails the bridge cleanly
    //    without emitting an oversized error frame echoing that ID.
    let mut server2 = Server::new(None).await;
    let remote2 = server2.remote.clone();
    let (send2, lines2) = mpsc::channel(16);
    let (writer2, mut output2) = output_pipe();
    let unfitting_id = "u".repeat(MAX_HTTP_FRAME - 80);
    let scenario2 = async {
        send2
            .send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        assert_eq!(
            server2.requests.recv().await.unwrap()["method"],
            "initialize"
        );
        until_id(&mut output2, json!(1)).await;
        send2
            .send(frame(
                2,
                "session/new",
                json!({"cwd":"/local","mcpServers":[]}),
            ))
            .await
            .unwrap();
        let new = server2.requests.recv().await.unwrap();
        server2.result(
            &new,
            json!({"sessionId":"durable","configOptions":[],"_meta":{"kit/gateway":{"attachment":"owner-1"}}}),
            "",
        );
        until_id(&mut output2, json!(2)).await;

        server2.events.send(("*".into(), None)).unwrap();
        until_kind(&mut output2, "begin").await;

        send2
            .send((
                Instant::now(),
                Ok(json!({
                    "jsonrpc": "2.0",
                    "id": unfitting_id,
                    "method": "session/list",
                    "params": {}
                })
                .to_string()),
            ))
            .await
            .unwrap();
        let mut failed = None;
        while failed.is_none() {
            let value = output2.recv().await.unwrap();
            assert!(
                value.get("id") != Some(&json!(unfitting_id)),
                "backoff must not emit an oversized error frame echoing the unfitting ID"
            );
            if value["params"]["_meta"][META]["kind"] == "failed" {
                failed = Some(value);
            }
        }
        let failed = failed.unwrap();
        assert!(
            failed["params"]["update"]["description"]
                .as_str()
                .unwrap()
                .contains("request id exceeds")
        );
        assert!(output2.try_recv().is_err());
    };
    let (result2, ()) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(run(remote2, "/remote".into(), lines2, writer2), scenario2)
    })
    .await
    .unwrap();
    let err2 = result2.unwrap_err().to_string();
    assert!(
        err2.contains("request id exceeds"),
        "expected backoff transport failure for unfitting ID, got: {err2}"
    );
    assert!(server2.requests.try_recv().is_err());
}

#[tokio::test]
async fn batch_request_id_bounds_apply_in_active_and_backoff_loops() {
    use super::super::super::{MAX_HTTP_FRAME, MAX_REQUEST_ID_BYTES};

    let over_budget_id = "o".repeat(MAX_REQUEST_ID_BYTES + 256);
    let unfitting_id = "u".repeat(MAX_HTTP_FRAME - 80);

    // 1) Active loop: batch with a valid ID + fitting over-budget ID rejects each entry cleanly
    //    without failing the bridge; batch with an unfitting ID fails cleanly without echoing it.
    let mut server = Server::new(None).await;
    let remote = server.remote.clone();
    let (send, lines) = mpsc::channel(16);
    let (writer, mut output) = output_pipe();
    let scenario = async {
        send.send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        assert_eq!(
            server.requests.recv().await.unwrap()["method"],
            "initialize"
        );
        until_id(&mut output, json!(1)).await;

        send.send((
            Instant::now(),
            Ok(json!([
                {"jsonrpc": "2.0", "id": 10, "method": "session/list", "params": {}},
                {"jsonrpc": "2.0", "id": over_budget_id, "method": "session/list", "params": {}}
            ])
            .to_string()),
        ))
        .await
        .unwrap();
        let valid_err = until_id(&mut output, json!(10)).await;
        assert_eq!(valid_err["error"]["data"]["reason"], "not_sent");
        let over_err = until_id(&mut output, json!(over_budget_id)).await;
        assert_eq!(over_err["error"]["data"]["reason"], "request_id_too_large");
        assert_eq!(over_err["error"]["data"]["terminal"], false);

        send.send((
            Instant::now(),
            Ok(json!([
                {"jsonrpc": "2.0", "id": 11, "method": "session/list", "params": {}},
                {"jsonrpc": "2.0", "id": unfitting_id, "method": "session/list", "params": {}}
            ])
            .to_string()),
        ))
        .await
        .unwrap();
        while let Some(value) = output.recv().await {
            assert!(
                value.get("id") != Some(&json!(unfitting_id))
                    && value.get("id") != Some(&json!(11)),
                "unfitting batch must fail cleanly without emitting any entry: {value}"
            );
        }
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(run(remote, "/remote".into(), lines, writer), scenario)
    })
    .await
    .unwrap();
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("request id exceeds"),
        "expected unfitting batch failure in active loop, got: {err}"
    );
    assert!(server.requests.try_recv().is_err());

    // 2) Reconnect backoff loop: batch with an unfitting ID fails cleanly without echoing it.
    let mut server2 = Server::new(None).await;
    let remote2 = server2.remote.clone();
    let (send2, lines2) = mpsc::channel(16);
    let (writer2, mut output2) = output_pipe();
    let scenario2 = async {
        send2
            .send(frame(1, "initialize", initialize_params().unwrap()))
            .await
            .unwrap();
        assert_eq!(
            server2.requests.recv().await.unwrap()["method"],
            "initialize"
        );
        until_id(&mut output2, json!(1)).await;
        send2
            .send(frame(
                2,
                "session/new",
                json!({"cwd":"/local","mcpServers":[]}),
            ))
            .await
            .unwrap();
        let new = server2.requests.recv().await.unwrap();
        server2.result(
            &new,
            json!({"sessionId":"durable","configOptions":[],"_meta":{"kit/gateway":{"attachment":"owner-1"}}}),
            "",
        );
        until_id(&mut output2, json!(2)).await;

        server2.events.send(("*".into(), None)).unwrap();
        until_kind(&mut output2, "begin").await;

        send2
            .send((
                Instant::now(),
                Ok(json!([
                    {"jsonrpc": "2.0", "id": 12, "method": "session/list", "params": {}},
                    {"jsonrpc": "2.0", "id": unfitting_id, "method": "session/list", "params": {}}
                ])
                .to_string()),
            ))
            .await
            .unwrap();
        let mut failed = None;
        while failed.is_none() {
            let value = output2.recv().await.unwrap();
            assert!(
                value.get("id") != Some(&json!(unfitting_id))
                    && value.get("id") != Some(&json!(12)),
                "backoff batch with unfitting ID must not emit any entry: {value}"
            );
            if value["params"]["_meta"][META]["kind"] == "failed" {
                failed = Some(value);
            }
        }
        let failed = failed.unwrap();
        assert!(
            failed["params"]["update"]["description"]
                .as_str()
                .unwrap()
                .contains("request id exceeds")
        );
        assert!(output2.try_recv().is_err());
    };
    let (result2, ()) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(run(remote2, "/remote".into(), lines2, writer2), scenario2)
    })
    .await
    .unwrap();
    let err2 = result2.unwrap_err().to_string();
    assert!(
        err2.contains("request id exceeds"),
        "expected unfitting batch failure in backoff loop, got: {err2}"
    );
    assert!(server2.requests.try_recv().is_err());
}
