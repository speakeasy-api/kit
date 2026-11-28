#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use super::*;
use serde_json::json;
use tempfile::TempDir;

struct PinnedHarness {
    _directory: TempDir,
    client: reqwest::Client,
    url: String,
    gateway: Arc<Gateway>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for PinnedHarness {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl PinnedHarness {
    async fn new(session_id: &str, client_request_timeout: Duration) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let token = directory.path().join("token");
        std::fs::write(&token, "pinned-secret").unwrap();
        let gateway = Arc::new(Gateway {
            stopping: AtomicBool::new(false),
            token: BearerToken::load(&token).unwrap(),
            roots: vec![directory.path().canonicalize().unwrap()],
            pinned: Some(PinnedConfig {
                session_id: session_id.to_owned(),
                client_request_timeout,
            }),
            sessions: Mutex::new(HashMap::new()),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/acp/v2", listener.local_addr().unwrap());
        let app = router(gateway.clone()).unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            _directory: directory,
            client: reqwest::Client::new(),
            url,
            gateway,
            server,
        }
    }

    async fn child_source(&self, id: &str, source: &str, args: &[String]) {
        let child = tokio::process::Command::new("python3")
            .args(["-u", "-c", source])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let timeout = self
            .gateway
            .pinned
            .as_ref()
            .map(|p| p.client_request_timeout)
            .unwrap_or(DEFAULT_CLIENT_REQUEST_TIMEOUT);
        let actor = Actor::new(
            id.to_owned(),
            self.gateway.roots[0].clone(),
            false,
            Some(timeout),
        );
        let (sender, receiver) = mpsc::channel(32);
        let (completion, stopped) = watch::channel(());
        tokio::spawn(async move {
            actor.run(child, receiver).await;
            drop(completion);
        });
        self.gateway.sessions.lock().await.insert(
            id.to_owned(),
            Entry {
                root: self.gateway.roots[0].clone(),
                sender,
                stopped,
            },
        );
    }

    async fn connect(&self, name: &str) -> HttpConn {
        let response = self
            .client
            .post(&self.url)
            .bearer_auth("pinned-secret")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": 2,
                    "info": { "name": name, "version": "1" },
                    "capabilities": {}
                }
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let connection_id = response.headers()["acp-connection-id"]
            .to_str()
            .unwrap()
            .to_owned();
        let init_body: Value = response.json().await.unwrap();
        let conn_stream = self
            .client
            .get(&self.url)
            .bearer_auth("pinned-secret")
            .header("acp-connection-id", &connection_id)
            .header("accept", "text/event-stream")
            .send()
            .await
            .unwrap();
        assert_eq!(conn_stream.status(), StatusCode::OK);
        HttpConn {
            client: self.client.clone(),
            url: self.url.clone(),
            connection_id,
            init_body,
            conn_stream: SseReader::new(conn_stream),
        }
    }
}

struct SseReader {
    response: reqwest::Response,
    buffer: String,
}

impl SseReader {
    fn new(response: reqwest::Response) -> Self {
        Self {
            response,
            buffer: String::new(),
        }
    }

    async fn next_event(&mut self) -> Option<Value> {
        loop {
            if let Some(end) = self.buffer.find("\n\n") {
                let frame: String = self.buffer.drain(..end + 2).collect();
                if let Some(data) = frame.lines().find_map(|line| line.strip_prefix("data: ")) {
                    return Some(serde_json::from_str(data).unwrap());
                }
                // SSE comments (such as keep-alive `:\n\n`) are ignored by event readers.
                continue;
            }
            let chunk = self.response.chunk().await.unwrap()?;
            self.buffer.push_str(std::str::from_utf8(&chunk).unwrap());
        }
    }

    async fn next_matching(&mut self, mut predicate: impl FnMut(&Value) -> bool) -> Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let event = self
                    .next_event()
                    .await
                    .expect("SSE stream ended before expected event");
                if predicate(&event) {
                    return event;
                }
            }
        })
        .await
        .unwrap()
    }
}

struct HttpConn {
    client: reqwest::Client,
    url: String,
    connection_id: String,
    init_body: Value,
    conn_stream: SseReader,
}

impl HttpConn {
    async fn open_session_stream(&self, session_id: &str) -> SseReader {
        let response = self
            .client
            .get(&self.url)
            .bearer_auth("pinned-secret")
            .header("acp-connection-id", &self.connection_id)
            .header("acp-session-id", session_id)
            .header("accept", "text/event-stream")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        SseReader::new(response)
    }

    async fn post(&self, body: Value) -> StatusCode {
        self.client
            .post(&self.url)
            .bearer_auth("pinned-secret")
            .header("acp-connection-id", &self.connection_id)
            .json(&body)
            .send()
            .await
            .unwrap()
            .status()
    }

    async fn delete(self) -> StatusCode {
        self.client
            .delete(&self.url)
            .bearer_auth("pinned-secret")
            .header("acp-connection-id", &self.connection_id)
            .send()
            .await
            .unwrap()
            .status()
    }
}

fn pinned_actor(id: &str, timeout: Duration) -> Actor {
    Actor::new(id.into(), PathBuf::from("/approved"), false, Some(timeout))
}

#[test]
fn pinned_cli_flags_and_duration_parsing() {
    let matches = Args::command()
        .try_get_matches_from([
            "gateway",
            "--pinned-session",
            "thread-123",
            "--client-request-timeout",
            "90s",
        ])
        .unwrap();
    let args = Args::from_matches(&matches).unwrap();
    assert_eq!(args.pinned_session.as_deref(), Some("thread-123"));
    assert_eq!(args.client_request_timeout, Duration::from_secs(90));

    let default_matches = Args::command()
        .try_get_matches_from(["gateway", "--pinned-session", "thread-123"])
        .unwrap();
    let default_args = Args::from_matches(&default_matches).unwrap();
    assert_eq!(
        default_args.client_request_timeout,
        DEFAULT_CLIENT_REQUEST_TIMEOUT
    );

    // --client-request-timeout requires --pinned-session
    assert!(
        Args::command()
            .try_get_matches_from(["gateway", "--client-request-timeout", "30s"])
            .is_err()
    );
    // Reject zero or invalid durations
    assert!(parse_duration("0s").is_err());
    assert!(parse_duration("").is_err());
    assert!(parse_duration("abc").is_err());
    assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
    assert_eq!(parse_duration("5m").unwrap(), Duration::from_secs(300));
    assert_eq!(parse_duration("2h").unwrap(), Duration::from_secs(7200));
    assert_eq!(parse_duration("45").unwrap(), Duration::from_secs(45));
}

#[tokio::test]
async fn pinned_one_session_list_rejects_other_ids_and_local_close() {
    let harness = PinnedHarness::new("pinned-1", Duration::from_secs(60)).await;
    let c1 = harness.connect("client-1").await;
    assert_eq!(
        c1.init_body["result"]["_meta"]["kit/gateway"]["pinnedSession"],
        "pinned-1"
    );

    // session/list before first use returns just the pinned session with state "new".
    let mut c1 = c1;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":2,"method":"session/list","params":{}}))
            .await,
        StatusCode::ACCEPTED
    );
    let listed = c1.conn_stream.next_matching(|e| e["id"] == 2).await;
    assert_eq!(listed["result"]["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(listed["result"]["sessions"][0]["sessionId"], "pinned-1");
    assert_eq!(
        listed["result"]["sessions"][0]["_meta"]["kit.gateway.state"],
        "new"
    );

    // Another session id is rejected on session/resume.
    assert_eq!(
        c1.post(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/resume",
            "params": { "sessionId": "other-session" }
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let rejected = c1.conn_stream.next_matching(|e| e["id"] == 3).await;
    assert!(rejected.get("error").is_some(), "{rejected}");
    assert!(
        rejected["error"]["message"]
            .as_str()
            .unwrap()
            .contains("pinned-1")
    );

    // Start fake child for the pinned session.
    let source = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-1','configOptions':[]}})
    elif m == 'session/close':
        raise AssertionError('session/close must never reach child in pinned mode')
    elif m == 'session/prompt':
        emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'pinned-1','update':{'sessionUpdate':'agent_message','messageId':'m-1','content':[]}}})
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'messageId':'u-1'}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("pinned-1", source, &[]).await;

    // Client 1 attaches via session/new; Client 2 attaches via session/resume.
    let mut s1 = c1.open_session_stream("pinned-1").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":4,"method":"session/new","params":{}}))
            .await,
        StatusCode::ACCEPTED
    );
    let r1 = c1.conn_stream.next_matching(|e| e["id"] == 4).await;
    assert_eq!(r1["result"]["sessionId"], "pinned-1");

    let mut c2 = harness.connect("client-2").await;
    let mut s2 = c2.open_session_stream("pinned-1").await;
    assert_eq!(
        c2.post(json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "session/resume",
            "params": { "sessionId": "pinned-1" }
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let r2 = s2.next_matching(|e| e["id"] == 5).await;
    assert_eq!(r2["result"]["sessionId"], "pinned-1");

    // session/list now reports state "resident" and still only that one session.
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":6,"method":"session/list","params":{}}))
            .await,
        StatusCode::ACCEPTED
    );
    let listed2 = c2.conn_stream.next_matching(|e| e["id"] == 6).await;
    assert_eq!(listed2["result"]["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(listed2["result"]["sessions"][0]["sessionId"], "pinned-1");
    assert_eq!(
        listed2["result"]["sessions"][0]["_meta"]["kit.gateway.state"],
        "resident"
    );

    // Client 1 sends session/close -> detaches ONLY Client 1, does NOT end session.
    assert_eq!(
        c1.post(json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "session/close",
            "params": { "sessionId": "pinned-1" }
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let closed1 = s1.next_matching(|e| e["id"] == 7).await;
    assert_eq!(closed1["result"], json!({}));

    // Client 2 still works after Client 1 closed!
    assert_eq!(
        c2.post(json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "session/prompt",
            "params": { "sessionId": "pinned-1", "prompt": [{"type":"text","text":"still alive"}] }
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let p2 = s2.next_matching(|e| e["id"] == 8).await;
    assert_eq!(p2["result"]["messageId"], "u-1");
    let _ = c1.delete().await;
    let _ = c2.delete().await;
}

#[tokio::test]
async fn pinned_two_attachments_fan_out_updates_reply_only_to_sender_and_any_cancels() {
    let harness = PinnedHarness::new("pinned-fanout", Duration::from_secs(60)).await;
    let source = r#"
import sys, json
pending = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-fanout','configOptions':[]}})
    elif m == 'session/prompt':
        pending = req
        emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'pinned-fanout','update':{'sessionUpdate':'state_update','state':'running'}}})
        emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'pinned-fanout','update':{'sessionUpdate':'agent_message_chunk','content':{'type':'text','text':'working...'}}}})
    elif m == 'session/cancel':
        emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'pinned-fanout','update':{'sessionUpdate':'state_update','state':'idle'}}})
        if pending:
            emit({'jsonrpc':'2.0','id':pending['id'],'result':{'stopReason':'cancelled'}})
            pending = None
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("pinned-fanout", source, &[]).await;

    let c1 = harness.connect("c1").await;
    let mut s1 = c1.open_session_stream("pinned-fanout").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":10,"method":"session/resume","params":{"sessionId":"pinned-fanout"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 10).await;

    let c2 = harness.connect("c2").await;
    let mut s2 = c2.open_session_stream("pinned-fanout").await;
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":20,"method":"session/resume","params":{"sessionId":"pinned-fanout"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s2.next_matching(|e| e["id"] == 20).await;

    // Client 1 sends prompt.
    assert_eq!(
        c1.post(json!({
            "jsonrpc": "2.0",
            "id": "prompt-from-c1",
            "method": "session/prompt",
            "params": { "sessionId": "pinned-fanout", "prompt": [{"type":"text","text":"hello"}] }
        }))
        .await,
        StatusCode::ACCEPTED
    );

    // BOTH Client 1 and Client 2 receive the session/update chunk!
    let u1 = s1
        .next_matching(|e| e["params"]["update"]["sessionUpdate"] == "agent_message_chunk")
        .await;
    let u2 = s2
        .next_matching(|e| e["params"]["update"]["sessionUpdate"] == "agent_message_chunk")
        .await;
    assert_eq!(u1["params"]["update"]["content"]["text"], "working...");
    assert_eq!(u2["params"]["update"]["content"]["text"], "working...");

    // Client 2 (not the prompt sender) sends session/cancel!
    assert_eq!(
        c2.post(json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": { "sessionId": "pinned-fanout" }
        }))
        .await,
        StatusCode::ACCEPTED
    );

    // Client 1 receives the prompt reply; Client 2 receives the idle state update, NOT Client 1's reply.
    let reply1 = s1.next_matching(|e| e["id"] == "prompt-from-c1").await;
    assert_eq!(reply1["result"]["stopReason"], "cancelled");

    let mut c2_seen = Vec::new();
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), s2.next_event())
            .await
            .unwrap()
            .unwrap();
        let is_idle = ev["params"]["update"]["state"] == "idle";
        c2_seen.push(ev);
        if is_idle {
            break;
        }
    }
    // Give one brief tick to confirm no stray reply lands on c2.
    assert_eq!(
        c2.post(json!({
            "jsonrpc": "2.0",
            "id": "status-from-c2",
            "method": "kit/session/status",
            "params": { "sessionId": "pinned-fanout" }
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let mut got_status = false;
    while !got_status {
        let ev = tokio::time::timeout(Duration::from_secs(5), s2.next_event())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(
            ev["id"], "prompt-from-c1",
            "Client 2 must never receive Client 1's prompt reply"
        );
        if ev["id"] == "status-from-c2" {
            got_status = true;
        }
    }
    assert!(!c2_seen.iter().any(|e| e["id"] == "prompt-from-c1"));
    let _ = c1.delete().await;
    let _ = c2.delete().await;
}

#[tokio::test]
async fn pinned_second_attach_and_detach_keep_held_steer_and_dedup_retry_by_idempotency_key() {
    // Fake child models Kit's PendingPrompts idempotency-key grouping:
    // - holds steers by idempotencyKey without inserting until 'kit/session/status' flushes them
    // - deduplicates retries with the same idempotencyKey into one insertion with one messageId
    // - honors explicit $/cancel_request to withdraw held steers
    let harness = PinnedHarness::new("pinned-steer", Duration::from_secs(60)).await;
    let source = r#"
import sys, json
groups = {} # key -> {'ids': [req_ids], 'inserted': False, 'msg_id': None}
insert_count = 0
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-steer','configOptions':[]}})
    elif m == 'session/prompt':
        key = req['params'].get('idempotencyKey') or f"anon-{req['id']}"
        g = groups.setdefault(key, {'ids': [], 'inserted': False, 'msg_id': None})
        if g['inserted']:
            emit({'jsonrpc':'2.0','id':req['id'],'result':{'messageId':g['msg_id']}})
        else:
            g['ids'].append(req['id'])
            count = len(g['ids'])
            emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'pinned-steer','update':{'sessionUpdate':'notice','message':f'held:{key}:{count}'}}})
    elif m == '$/cancel_request':
        target = req['params']['requestId']
        for k, g in list(groups.items()):
            if not g['inserted'] and target in g['ids']:
                for rid in g['ids']:
                    emit({'jsonrpc':'2.0','id':rid,'error':{'code':-32800,'message':'Request cancelled'}})
                del groups[k]
    elif m == 'kit/session/status':
        for k, g in groups.items():
            if not g['inserted']:
                insert_count += 1
                g['inserted'] = True
                g['msg_id'] = f'msg-{insert_count}'
                for rid in g['ids']:
                    emit({'jsonrpc':'2.0','id':rid,'result':{'messageId':g['msg_id']}})
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'inserted':insert_count}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("pinned-steer", source, &[]).await;

    let c1 = harness.connect("deliverer-1").await;
    let mut s1 = c1.open_session_stream("pinned-steer").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-steer"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 1).await;

    // Submit held steer with idempotencyKey "k-survive" AND another with "k-cancel".
    assert_eq!(
        c1.post(json!({
            "jsonrpc": "2.0",
            "id": "steer-1",
            "method": "session/prompt",
            "params": {
                "sessionId": "pinned-steer",
                "delivery": "steer",
                "idempotencyKey": "k-survive",
                "prompt": [{"type":"text","text":"deliver once"}]
            }
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let _ = s1
        .next_matching(|e| e["params"]["update"]["message"] == "held:k-survive:1")
        .await;

    // Second client attaches while steer-1 is held -> must NOT withdraw steer-1!
    let c2 = harness.connect("deliverer-2").await;
    let mut s2 = c2.open_session_stream("pinned-steer").await;
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-steer"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s2.next_matching(|e| e["id"] == 2).await;

    // Also test explicit $/cancel_request on a separate held steer from c2.
    assert_eq!(
        c2.post(json!({
            "jsonrpc": "2.0",
            "id": "steer-cancel",
            "method": "session/prompt",
            "params": {
                "sessionId": "pinned-steer",
                "delivery": "steer",
                "idempotencyKey": "k-cancel",
                "prompt": [{"type":"text","text":"withdraw me"}]
            }
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let _ = s2
        .next_matching(|e| e["params"]["update"]["message"] == "held:k-cancel:1")
        .await;
    assert_eq!(
        c2.post(json!({
            "jsonrpc": "2.0",
            "method": "$/cancel_request",
            "params": { "requestId": "steer-cancel" }
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let cancelled = s2.next_matching(|e| e["id"] == "steer-cancel").await;
    assert_eq!(cancelled["error"]["code"], -32800);

    // Client 1 disconnects (DELETE) while "k-survive" is STILL held -> must NOT be withdrawn!
    drop(s1);
    assert_eq!(c1.delete().await, StatusCode::ACCEPTED);

    // Client 2 retries with the same idempotencyKey "k-survive" -> joins the held group (2 attempts, 1 insertion)!
    assert_eq!(
        c2.post(json!({
            "jsonrpc": "2.0",
            "id": "steer-retry",
            "method": "session/prompt",
            "params": {
                "sessionId": "pinned-steer",
                "delivery": "steer",
                "idempotencyKey": "k-survive",
                "prompt": [{"type":"text","text":"deliver once"}]
            }
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let _ = s2
        .next_matching(|e| e["params"]["update"]["message"] == "held:k-survive:2")
        .await;

    // Trigger insertion flush via kit/session/status.
    assert_eq!(
        c2.post(json!({
            "jsonrpc": "2.0",
            "id": 99,
            "method": "kit/session/status",
            "params": { "sessionId": "pinned-steer" }
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let retry_reply = s2.next_matching(|e| e["id"] == "steer-retry").await;
    assert_eq!(retry_reply["result"]["messageId"], "msg-1");
    let status_reply = s2.next_matching(|e| e["id"] == 99).await;
    assert_eq!(
        status_reply["result"]["inserted"], 1,
        "held steer + retry with same idempotencyKey must insert exactly once"
    );

    let _ = c2.delete().await;
}

#[tokio::test]
async fn pinned_overflow_drops_only_one_attachment_without_withdrawing_or_affecting_others() {
    let mut actor = pinned_actor("pinned-overflow", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-overflow", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(8);

    let a1 = actor
        .command(
            Request::Attach {
                session: "pinned-overflow".into(),
                replay: false,
                replay_mode: Some(ReplayMode::None),
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-overflow"}})),
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let a2 = actor
        .command(
            Request::Attach {
                session: "pinned-overflow".into(),
                replay: false,
                replay_mode: Some(ReplayMode::None),
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-overflow"}})),
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();

    // Attachment 1 submits a held steer prompt.
    actor
        .command(
            Request::Send {
                session: "pinned-overflow".into(),
                attachment: a1.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": "held-1",
                    "method": "session/prompt",
                    "params": {"sessionId": "pinned-overflow", "delivery": "steer", "prompt": []}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let _prompt_written = child_rx.try_recv().unwrap();

    // Drain a2 as updates arrive, while letting a1 never poll so a1 overflows MAX_QUEUE.
    let mut cursor2 = 0u64;
    for i in 0..=MAX_QUEUE {
        actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "pinned-overflow",
                "update": { "sessionUpdate": "agent_message_chunk", "content": {"type":"text","text": format!("c-{i}")} }
            }
        }));
        if i % 64 == 0 {
            let polled = actor
                .command(
                    Request::Poll {
                        session: "pinned-overflow".into(),
                        attachment: a2.clone(),
                        cursor: cursor2,
                    },
                    &writes,
                )
                .unwrap();
            if let Some(last) = polled["events"].as_array().unwrap().last() {
                cursor2 = last["cursor"].as_u64().unwrap();
            }
        }
    }

    // a1 is dropped with clear `queue_overflow` reason.
    let err = actor
        .command(
            Request::Poll {
                session: "pinned-overflow".into(),
                attachment: a1.clone(),
                cursor: 0,
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(err.2, "queue_overflow");

    // No $/cancel_request withdrawal was sent to child for a1's held steer!
    assert!(actor.next_withdrawal().is_none());
    assert!(child_rx.try_recv().is_err());

    // a2 is completely unaffected and receives subsequent updates.
    actor.output(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": "pinned-overflow",
            "update": { "sessionUpdate": "state_update", "state": "idle" }
        }
    }));
    let mut saw_idle = false;
    loop {
        let polled = actor
            .command(
                Request::Poll {
                    session: "pinned-overflow".into(),
                    attachment: a2.clone(),
                    cursor: cursor2,
                },
                &writes,
            )
            .unwrap();
        let events = polled["events"].as_array().unwrap();
        if events.is_empty() {
            break;
        }
        for ev in events {
            cursor2 = ev["cursor"].as_u64().unwrap();
            if ev["message"]["params"]["update"]["state"] == "idle" {
                saw_idle = true;
            }
        }
    }
    assert!(saw_idle);
}

#[tokio::test]
async fn pinned_http_overflow_ends_only_overflowed_connection_stream_with_reason() {
    let harness = PinnedHarness::new("pinned-http-ovf", Duration::from_secs(60)).await;
    let (sender, mut receiver) = mpsc::channel::<Envelope>(16);
    let (_tx, stopped) = watch::channel(());
    harness.gateway.sessions.lock().await.insert(
        "pinned-http-ovf".into(),
        Entry {
            root: harness.gateway.roots[0].clone(),
            sender,
            stopped,
        },
    );

    // Fake actor that accepts attach and immediately responds `queue_overflow` on the second poll.
    let actor_task = tokio::spawn(async move {
        let mut polls = 0usize;
        while let Some(envelope) = receiver.recv().await {
            match envelope.request {
                Request::Attach { .. } => {
                    let _ = envelope.reply.send(Ok(json!({
                        "started": true,
                        "attachment": "att-ovf",
                        "lease_seconds": 15
                    })));
                }
                Request::Poll { .. } => {
                    polls += 1;
                    if polls == 1 {
                        let _ = envelope.reply.send(Ok(json!({
                            "closed": false,
                            "events": [{
                                "cursor": 1,
                                "message": {
                                    "jsonrpc": "2.0",
                                    "id": 10,
                                    "result": { "sessionId": "pinned-http-ovf", "configOptions": [] }
                                }
                            }]
                        })));
                    } else {
                        let _ = envelope.reply.send(Err(Failure(
                            StatusCode::CONFLICT,
                            "attachment queue overflowed; reconnect".into(),
                            "queue_overflow",
                        )));
                    }
                }
                Request::Detach { .. } => {
                    let _ = envelope.reply.send(Ok(json!({})));
                }
                _ => {
                    let _ = envelope.reply.send(Ok(json!({})));
                }
            }
        }
    });

    let c1 = harness.connect("slow-client").await;
    let mut s1 = c1.open_session_stream("pinned-http-ovf").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":10,"method":"session/resume","params":{"sessionId":"pinned-http-ovf"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let resumed = s1.next_matching(|e| e["id"] == 10).await;
    assert_eq!(resumed["result"]["sessionId"], "pinned-http-ovf");

    // Next event is the `_gateway_controller` overflow notice, followed by clean EOF on the SSE stream.
    let notice = s1
        .next_matching(|e| e["params"]["update"]["sessionUpdate"] == "_gateway_controller")
        .await;
    assert_eq!(
        notice["params"]["update"]["_meta"]["kit/gateway"]["reason"],
        "queue_overflow"
    );
    let eof = tokio::time::timeout(Duration::from_secs(5), s1.next_event())
        .await
        .unwrap();
    assert!(
        eof.is_none(),
        "overflowed attachment stream must end cleanly"
    );
    actor_task.abort();
}

#[test]
fn pinned_replay_current_turn_and_kit_message_cursors_mid_turn_and_after_eviction() {
    let mut actor = pinned_actor("pinned-replay", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-replay", "configOptions": []}));
    let (writes, _rx) = mpsc::channel(4);

    // Turn 1 (completed).
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-replay","update":{"sessionUpdate":"state_update","state":"running"}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-replay","update":{"sessionUpdate":"user_message","messageId":"u-1","content":[{"type":"text","text":"turn 1"}]}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-replay","update":{"sessionUpdate":"agent_message","messageId":"a-1","content":[{"type":"text","text":"answer 1"}]}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-replay","update":{"sessionUpdate":"state_update","state":"idle"}}}));

    // Turn 2 (currently mid-turn, in-progress assistant message!).
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-replay","update":{"sessionUpdate":"state_update","state":"running"}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-replay","update":{"sessionUpdate":"user_message","messageId":"u-2","content":[{"type":"text","text":"turn 2"}]}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-replay","update":{"sessionUpdate":"agent_message_chunk","content":[{"type":"text","text":"in-progress chunk"}]}}}));

    // Join mid-turn with `_kit_current_turn`: gets Turn 2 only (including in-progress chunk) + snapshot + result.
    let a_turn = actor
        .command(
            Request::Attach {
                session: "pinned-replay".into(),
                replay: false,
                replay_mode: Some(ReplayMode::CurrentTurn),
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-replay","replayFrom":{"type":"_kit_current_turn"}}})),
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let events_turn: Vec<Value> = actor.pinned.as_ref().unwrap().attachments[&a_turn]
        .events
        .iter()
        .map(|(_, m)| m.clone())
        .collect();
    assert!(
        !events_turn
            .iter()
            .any(|e| e["params"]["update"]["messageId"] == "u-1")
    );
    assert!(
        events_turn
            .iter()
            .any(|e| e["params"]["update"]["messageId"] == "u-2")
    );
    assert!(
        events_turn
            .iter()
            .any(|e| e["params"]["update"]["sessionUpdate"] == "agent_message_chunk")
    );
    assert_eq!(events_turn.last().unwrap()["id"], 1);
    assert_eq!(
        events_turn.last().unwrap()["result"]["_meta"]["kit/gateway"]["historyAvailable"],
        true
    );

    // Join with `_kit_message` pointing to u-1: gets Turn 1 + Turn 2.
    let a_msg = actor
        .command(
            Request::Attach {
                session: "pinned-replay".into(),
                replay: false,
                replay_mode: Some(ReplayMode::Message {
                    message_id: "u-1".into(),
                }),
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-replay","replayFrom":{"type":"_kit_message","sessionId":"pinned-replay","messageId":"u-1"}}})),
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let events_msg: Vec<Value> = actor.pinned.as_ref().unwrap().attachments[&a_msg]
        .events
        .iter()
        .map(|(_, m)| m.clone())
        .collect();
    assert_eq!(events_msg[0]["params"]["update"]["messageId"], "u-1");
    assert!(
        events_msg
            .iter()
            .any(|e| e["params"]["update"]["messageId"] == "u-2")
    );

    // Invalid / unknown `_kit_message` cursor returns -32602 (invalid_params).
    let err = actor
        .command(
            Request::Attach {
                session: "pinned-replay".into(),
                replay: false,
                replay_mode: Some(ReplayMode::Message {
                    message_id: "missing-msg".into(),
                }),
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":3,"method":"session/resume","params":{"sessionId":"pinned-replay"}})),
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(err.jsonrpc_code(), -32602);

    // Mismatched sessionId in `_kit_message` parser also returns -32602.
    let err = parse_replay_mode(
        Some(&json!({"type":"_kit_message","sessionId":"wrong","messageId":"u-1"})),
        "pinned-replay",
        true,
        false,
    )
    .unwrap_err();
    assert_eq!(err.jsonrpc_code(), -32602);

    // Force eviction of Turn 1 so `replay_complete` becomes false, then start Turn 3.
    // Full `start` replay fails, while `_kit_current_turn` and `_kit_message(u-3)` still succeed!
    let big_pad = "x".repeat(MAX_HTTP_FRAME / 2);
    for _ in 0..20 {
        actor.remember(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-replay","update":{"sessionUpdate":"notice","message":big_pad}}}));
    }
    assert!(!actor.replay_complete);
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-replay","update":{"sessionUpdate":"state_update","state":"idle"}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-replay","update":{"sessionUpdate":"state_update","state":"running"}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-replay","update":{"sessionUpdate":"user_message","messageId":"u-3","content":[{"type":"text","text":"turn 3"}]}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-replay","update":{"sessionUpdate":"agent_message_chunk","content":[{"type":"text","text":"turn 3 partial"}]}}}));

    // Full start replay is unavailable after eviction.
    let start_err = actor
        .command(
            Request::Attach {
                session: "pinned-replay".into(),
                replay: true,
                replay_mode: Some(ReplayMode::Start),
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":4,"method":"session/resume","params":{"sessionId":"pinned-replay"}})),
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(start_err.2, "replay_unavailable");

    // `_kit_current_turn` STILL succeeds and delivers Turn 3's in-progress output!
    let a_turn3 = actor
        .command(
            Request::Attach {
                session: "pinned-replay".into(),
                replay: false,
                replay_mode: Some(ReplayMode::CurrentTurn),
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":5,"method":"session/resume","params":{"sessionId":"pinned-replay"}})),
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let events_turn3: Vec<Value> = actor.pinned.as_ref().unwrap().attachments[&a_turn3]
        .events
        .iter()
        .map(|(_, m)| m.clone())
        .collect();
    assert!(
        events_turn3
            .iter()
            .any(|e| e["params"]["update"]["messageId"] == "u-3")
    );
    assert!(
        events_turn3
            .iter()
            .any(|e| e["params"]["update"]["sessionUpdate"] == "agent_message_chunk")
    );
}

#[tokio::test]
async fn pinned_relayed_ask_user_answered_by_one_and_cancelled_for_other_over_http() {
    let harness = PinnedHarness::new("pinned-ask", Duration::from_secs(60)).await;
    let source = r#"
import sys, json
prompt_req = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        # Response from gateway to our elicitation/create request!
        if req['id'] == 'ask-42' and prompt_req:
            emit({'jsonrpc':'2.0','id':prompt_req['id'],'result':{'answered': req.get('result')}})
            prompt_req = None
        continue
    m = req['method']
    if m == 'initialize':
        # Pinned mode MUST advertise elicitation.form capability to child.
        assert req['params']['capabilities'].get('elicitation', {}).get('form') == {}, req
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-ask','configOptions':[]}})
    elif m == 'session/prompt':
        prompt_req = req
        emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'pinned-ask','update':{'sessionUpdate':'state_update','state':'requires_action'}}})
        emit({
            'jsonrpc':'2.0',
            'id':'ask-42',
            'method':'elicitation/create',
            'params':{
                'sessionId':'pinned-ask',
                'mode':'form',
                'message':'Pick one',
                'requestedSchema':{'type':'object','properties':{}}
            }
        })
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("pinned-ask", source, &[]).await;

    let mut c1 = harness.connect("ui-1").await;
    let mut s1 = c1.open_session_stream("pinned-ask").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-ask"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 1).await;

    let c2 = harness.connect("ui-2").await;
    let mut s2 = c2.open_session_stream("pinned-ask").await;
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-ask"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s2.next_matching(|e| e["id"] == 2).await;

    // Trigger prompt that causes child to emit elicitation/create.
    assert_eq!(
        c1.post(json!({
            "jsonrpc": "2.0",
            "id": "p-ask",
            "method": "session/prompt",
            "params": { "sessionId": "pinned-ask", "prompt": [{"type":"text","text":"ask me"}] }
        }))
        .await,
        StatusCode::ACCEPTED
    );

    // BOTH clients receive elicitation/create on their session streams.
    let q1 = s1
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let q2 = s2
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    assert_eq!(q1["id"], q2["id"]);
    let relay_id = q1["id"].as_str().unwrap().to_owned();

    // Client 2 answers first!
    assert_eq!(
        c2.post(json!({
            "jsonrpc": "2.0",
            "id": relay_id,
            "result": { "action": "accept", "content": { "question_0": "option_a" } }
        }))
        .await,
        StatusCode::ACCEPTED
    );

    // Client 1's prompt completes with Client 2's answer!
    let completed = s1.next_matching(|e| e["id"] == "p-ask").await;
    assert_eq!(
        completed["result"]["answered"],
        json!({"action": "accept", "content": {"question_0": "option_a"}})
    );

    // Client 1 receives $/cancel_request for that relayed request on its connection stream!
    let cancelled = c1
        .conn_stream
        .next_matching(|e| e["method"] == "$/cancel_request")
        .await;
    assert_eq!(cancelled["params"]["requestId"], relay_id);

    let _ = c1.delete().await;
    let _ = c2.delete().await;
}

#[tokio::test(start_paused = true)]
async fn pinned_relayed_request_no_clients_32601_late_joiner_reload_and_timeout() {
    let timeout = Duration::from_secs(10);
    let mut actor = pinned_actor("pinned-req", timeout);
    actor.session_result = Some(json!({"sessionId": "pinned-req", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(8);

    // 1. No attachment live -> immediately responds -32601.
    let immediate = actor
        .output(json!({
            "jsonrpc": "2.0",
            "id": "no-clients",
            "method": "elicitation/create",
            "params": { "sessionId": "pinned-req", "mode": "form", "message": "anyone?" }
        }))
        .expect("must immediately reply -32601 when no attachment is live");
    assert_eq!(immediate["id"], "no-clients");
    assert_eq!(immediate["error"]["code"], -32601);

    // Attach c1 and c2.
    let attach = |actor: &mut Actor, req_id: u64| -> String {
        actor
            .command(
                Request::Attach {
                    session: "pinned-req".into(),
                    replay: false,
                    replay_mode: Some(ReplayMode::None),
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":req_id,"method":"session/resume","params":{"sessionId":"pinned-req"}})),
                },
                &writes,
            )
            .unwrap()["attachment"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let c1 = attach(&mut actor, 1);
    let c2 = attach(&mut actor, 2);

    // 2. One client replies -32601 (unsupported) -> only that target removed; other client still answers!
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-mixed",
                "method": "elicitation/create",
                "params": { "sessionId": "pinned-req", "mode": "form", "message": "mixed" }
            }))
            .is_none()
    );
    let relay_id = actor
        .pinned
        .as_ref()
        .unwrap()
        .client_requests
        .keys()
        .next()
        .unwrap()
        .clone();
    actor
        .command(
            Request::Send {
                session: "pinned-req".into(),
                attachment: c1.clone(),
                message: json!({"jsonrpc":"2.0","id":relay_id,"error":{"code":-32601,"message":"Method not found"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    // Request is still pending for c2!
    assert!(child_rx.try_recv().is_err());
    assert!(
        actor
            .pinned
            .as_ref()
            .unwrap()
            .client_requests
            .contains_key(&relay_id)
    );
    actor
        .command(
            Request::Send {
                session: "pinned-req".into(),
                attachment: c2.clone(),
                message: json!({"jsonrpc":"2.0","id":relay_id,"result":{"action":"decline"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let forwarded = child_rx.try_recv().unwrap().message;
    assert_eq!(forwarded["id"], "ask-mixed");
    assert_eq!(forwarded["result"]["action"], "decline");

    // 3. All targets reply -32601 -> gateway replies -32601 to child!
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-all-32601",
                "method": "elicitation/create",
                "params": { "sessionId": "pinned-req", "mode": "form", "message": "none support" }
            }))
            .is_none()
    );
    let relay_id2 = actor
        .pinned
        .as_ref()
        .unwrap()
        .client_requests
        .keys()
        .next()
        .unwrap()
        .clone();
    for att in [&c1, &c2] {
        actor
            .command(
                Request::Send {
                    session: "pinned-req".into(),
                    attachment: att.clone(),
                    message: json!({"jsonrpc":"2.0","id":relay_id2,"error":{"code":-32601,"message":"Method not found"}}),
                    charge: None,
                },
                &writes,
            )
            .unwrap();
    }
    let declined = child_rx.try_recv().unwrap().message;
    assert_eq!(declined["id"], "ask-all-32601");
    assert_eq!(declined["error"]["code"], -32601);

    // 4. Browser reload: last target detaches -> request stays pending -> late joiner receives it and answers!
    actor
        .command(
            Request::Detach {
                session: "pinned-req".into(),
                attachment: c2.clone(),
            },
            &writes,
        )
        .unwrap();
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-reload",
                "method": "elicitation/create",
                "params": { "sessionId": "pinned-req", "mode": "form", "message": "survives reload" }
            }))
            .is_none()
    );
    let relay_reload = actor
        .pinned
        .as_ref()
        .unwrap()
        .client_requests
        .keys()
        .next()
        .unwrap()
        .clone();
    // Detach the only target c1 -> must NOT cancel ask-reload!
    actor
        .command(
            Request::Detach {
                session: "pinned-req".into(),
                attachment: c1.clone(),
            },
            &writes,
        )
        .unwrap();
    assert!(child_rx.try_recv().is_err());
    assert!(
        actor
            .pinned
            .as_ref()
            .unwrap()
            .client_requests
            .contains_key(&relay_reload)
    );
    // Reattach as c3 -> receives pending ask-reload right after startup and answers it!
    let c3 = attach(&mut actor, 3);
    let c3_events: Vec<Value> = actor.pinned.as_ref().unwrap().attachments[&c3]
        .events
        .iter()
        .map(|(_, m)| m.clone())
        .collect();
    assert_eq!(c3_events.last().unwrap()["method"], "elicitation/create");
    assert_eq!(c3_events.last().unwrap()["id"], relay_reload);
    actor
        .command(
            Request::Send {
                session: "pinned-req".into(),
                attachment: c3.clone(),
                message: json!({"jsonrpc":"2.0","id":relay_reload,"result":{"action":"accept","content":{"q":"reloaded"}}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let reload_reply = child_rx.try_recv().unwrap().message;
    assert_eq!(reload_reply["id"], "ask-reload");
    assert_eq!(reload_reply["result"]["content"]["q"], "reloaded");

    // 5. Timeout expiry -> responds -32603 ("Incoming transport closed") to child and cancels target!
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-timeout",
                "method": "elicitation/create",
                "params": { "sessionId": "pinned-req", "mode": "form", "message": "expires" }
            }))
            .is_none()
    );
    let relay_timeout = actor
        .pinned
        .as_ref()
        .unwrap()
        .client_requests
        .keys()
        .next()
        .unwrap()
        .clone();
    assert!(actor.next_expired_client_request().is_none());
    tokio::time::advance(timeout).await;
    let expired_id = actor.next_expired_client_request().unwrap();
    assert_eq!(expired_id, relay_timeout);
    let permit = writes.try_reserve().unwrap();
    actor.expire_client_request(&expired_id, permit);

    let timeout_reply = child_rx.try_recv().unwrap().message;
    assert_eq!(timeout_reply["id"], "ask-timeout");
    assert_eq!(timeout_reply["error"]["code"], -32603);
    assert_eq!(
        timeout_reply["error"]["message"],
        "Incoming transport closed"
    );
    assert_eq!(
        timeout_reply["error"]["data"]["reason"],
        "incoming_transport_closed"
    );
    assert_eq!(
        timeout_reply["error"]["data"]["method"],
        "elicitation/create"
    );
    let c3_last = actor.pinned.as_ref().unwrap().attachments[&c3]
        .events
        .back()
        .unwrap()
        .1
        .clone();
    assert_eq!(c3_last["method"], "$/cancel_request");
    assert_eq!(c3_last["params"]["requestId"], relay_timeout);

    // 6. Child-originated $/cancel_request cancels relayed request for current targets.
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-agent-cancel",
                "method": "elicitation/create",
                "params": { "sessionId": "pinned-req", "mode": "form", "message": "agent cancels" }
            }))
            .is_none()
    );
    let relay_cancel = actor
        .pinned
        .as_ref()
        .unwrap()
        .client_requests
        .keys()
        .next()
        .unwrap()
        .clone();
    actor.output(json!({
        "jsonrpc": "2.0",
        "method": "$/cancel_request",
        "params": { "requestId": "ask-agent-cancel" }
    }));
    assert!(actor.pinned.as_ref().unwrap().client_requests.is_empty());
    let c3_cancel = actor.pinned.as_ref().unwrap().attachments[&c3]
        .events
        .back()
        .unwrap()
        .1
        .clone();
    assert_eq!(c3_cancel["method"], "$/cancel_request");
    assert_eq!(c3_cancel["params"]["requestId"], relay_cancel);
}

#[tokio::test]
async fn pinned_concurrent_cold_startup_serves_both_clients() {
    use tokio::io::AsyncWriteExt as _;

    let harness = PinnedHarness::new("pinned-race", Duration::from_secs(60)).await;
    let gate = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = r#"
import sys, json, socket
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        with socket.create_connection(('127.0.0.1', int(sys.argv[1]))) as sock:
            assert sock.recv(1) == b'G'
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-race','configOptions':[]}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness
        .child_source(
            "pinned-race",
            source,
            &[gate.local_addr().unwrap().port().to_string()],
        )
        .await;

    let c1 = harness.connect("first").await;
    let mut s1 = c1.open_session_stream("pinned-race").await;
    let c2 = harness.connect("second").await;
    let mut s2 = c2.open_session_stream("pinned-race").await;

    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":11,"method":"session/resume","params":{"sessionId":"pinned-race"}}))
            .await,
        StatusCode::ACCEPTED
    );
    // Wait until child has received c1's startup request and blocked on gate.
    let (mut conn, _) = tokio::time::timeout(Duration::from_secs(5), gate.accept())
        .await
        .unwrap()
        .unwrap();

    // While c1's startup is still in flight, c2 also attaches!
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":22,"method":"session/resume","params":{"sessionId":"pinned-race"}}))
            .await,
        StatusCode::ACCEPTED
    );

    // Release child startup; BOTH c1 and c2 receive their startup responses!
    conn.write_all(b"G").await.unwrap();
    let r1 = s1.next_matching(|e| e["id"] == 11).await;
    let r2 = s2.next_matching(|e| e["id"] == 22).await;
    assert_eq!(r1["result"]["sessionId"], "pinned-race");
    assert_eq!(r2["result"]["sessionId"], "pinned-race");

    let _ = c1.delete().await;
    let _ = c2.delete().await;
}

#[test]
fn pinned_audit_edge_cases_send_before_poll_overflow_close_cleanup_and_null_error() {
    let mut actor = pinned_actor("pinned-edge", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-edge", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(8);

    // 1. Send before Poll on an overflowed attachment must NOT consume the queue_overflow reason.
    let a1 = actor
        .command(
            Request::Attach {
                session: "pinned-edge".into(),
                replay: false,
                replay_mode: Some(ReplayMode::None),
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-edge"}})),
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    for i in 0..=MAX_QUEUE {
        actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "pinned-edge", "update": {"sessionUpdate": "notice", "message": format!("m-{i}")}}
        }));
    }
    let send_err = actor
        .command(
            Request::Send {
                session: "pinned-edge".into(),
                attachment: a1.clone(),
                message: json!({"jsonrpc":"2.0","id":9,"method":"kit/session/status","params":{"sessionId":"pinned-edge"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(send_err.2, "queue_overflow");
    let poll_err = actor
        .command(
            Request::Poll {
                session: "pinned-edge".into(),
                attachment: a1,
                cursor: 0,
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(poll_err.2, "queue_overflow");

    // 2. session/close followed by Poll returns closed=true and removes the attachment immediately.
    let a2 = actor
        .command(
            Request::Attach {
                session: "pinned-edge".into(),
                replay: false,
                replay_mode: Some(ReplayMode::None),
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-edge"}})),
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    actor
        .command(
            Request::Send {
                session: "pinned-edge".into(),
                attachment: a2.clone(),
                message: json!({"jsonrpc":"2.0","id":3,"method":"session/close","params":{"sessionId":"pinned-edge"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let polled = actor
        .command(
            Request::Poll {
                session: "pinned-edge".into(),
                attachment: a2.clone(),
                cursor: 0,
            },
            &writes,
        )
        .unwrap();
    assert_eq!(polled["closed"], true);
    assert!(
        !actor.pinned.as_ref().unwrap().attachments.contains_key(&a2),
        "closing attachment must be reclaimed on final Poll"
    );

    // 3. Relayed client response with `"error": null` alongside valid `"result"` is accepted as result.
    let a3 = actor
        .command(
            Request::Attach {
                session: "pinned-edge".into(),
                replay: false,
                replay_mode: Some(ReplayMode::None),
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":4,"method":"session/resume","params":{"sessionId":"pinned-edge"}})),
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-null-err",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-edge", "mode": "form", "message": "test"}
            }))
            .is_none()
    );
    let relay_id = actor
        .pinned
        .as_ref()
        .unwrap()
        .client_requests
        .keys()
        .next()
        .unwrap()
        .clone();
    actor
        .command(
            Request::Send {
                session: "pinned-edge".into(),
                attachment: a3,
                message: json!({"jsonrpc":"2.0","id":relay_id,"result":{"action":"decline"},"error":null}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let reply = child_rx.try_recv().unwrap().message;
    assert_eq!(reply["id"], "ask-null-err");
    assert_eq!(reply["result"]["action"], "decline");
    assert!(reply.get("error").is_none());
}
