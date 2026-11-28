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
        let mut seen = Vec::new();
        match tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let event = self
                    .next_event()
                    .await
                    .expect("SSE stream ended before expected event");
                if predicate(&event) {
                    return event;
                }
                seen.push(event);
            }
        })
        .await
        {
            Ok(ev) => ev,
            Err(_) => panic!("timed out waiting for matching SSE event; saw: {seen:?}"),
        }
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
                replay: ReplayMode::None,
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
                replay: ReplayMode::None,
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
                replay: ReplayMode::CurrentTurn,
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
                replay: ReplayMode::Message {
                    message_id: "u-1".into(),
                },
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
                replay: ReplayMode::Message {
                    message_id: "missing-msg".into(),
                },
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
                replay: ReplayMode::Start,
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
                replay: ReplayMode::CurrentTurn,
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
                    replay: ReplayMode::None,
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
    assert!(actor.next_ready_client_reply().is_none());
    tokio::time::advance(timeout).await;
    let expired_id = actor.next_ready_client_reply().unwrap();
    assert_eq!(expired_id, relay_timeout);
    let permit = writes.try_reserve().unwrap();
    actor.flush_client_request_reply(&expired_id, permit);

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
                replay: ReplayMode::None,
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
                replay: ReplayMode::None,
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
                replay: ReplayMode::None,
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

#[tokio::test]
async fn pinned_session_new_without_replay_from_defaults_to_none_and_survives_eviction() {
    // Default mode still maps absent replayFrom on session/new to Start; pinned mode maps it to None.
    assert_eq!(
        parse_replay_mode(None, "s", false, true).unwrap(),
        ReplayMode::Start
    );
    assert_eq!(
        parse_replay_mode(None, "s", true, true).unwrap(),
        ReplayMode::None
    );
    assert_eq!(
        parse_replay_mode(None, "s", true, false).unwrap(),
        ReplayMode::None
    );
    assert_eq!(
        parse_replay_mode(Some(&Value::Null), "s", true, true).unwrap(),
        ReplayMode::None
    );
    assert_eq!(
        parse_replay_mode(Some(&json!({"type": "start"})), "s", true, true).unwrap(),
        ReplayMode::Start
    );

    // 1. Cold restore with no cursor succeeds even when child replays more than MAX_REPLAY bytes.
    let mut restore_actor = Actor::new(
        "pinned-restore".into(),
        PathBuf::from("/approved"),
        true,
        Some(Duration::from_secs(60)),
    );
    let (writes, mut child_rx) = mpsc::channel(8);
    let driver = restore_actor
        .command(
            Request::Attach {
                session: "pinned-restore".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: None,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    restore_actor
        .command(
            Request::Send {
                session: "pinned-restore".into(),
                attachment: driver.clone(),
                message: json!({"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let forwarded = child_rx.try_recv().unwrap().message;
    assert_eq!(forwarded["method"], "session/resume");
    let child_req_id = forwarded["id"].clone();
    // Child replays > MAX_REPLAY bytes of historical updates during cold restore.
    let big = "h".repeat(MAX_HTTP_FRAME / 2);
    for i in 0..20 {
        restore_actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "pinned-restore", "update": {"sessionUpdate": "notice", "message": format!("{i}:{big}")}}
        }));
    }
    assert!(!restore_actor.replay_complete);
    restore_actor.output(json!({
        "jsonrpc": "2.0",
        "id": child_req_id,
        "result": {"sessionId": "pinned-restore", "configOptions": []}
    }));
    let events = restore_actor
        .command(
            Request::Poll {
                session: "pinned-restore".into(),
                attachment: driver,
                cursor: 0,
            },
            &writes,
        )
        .unwrap();
    let last = events["events"].as_array().unwrap().last().unwrap()["message"].clone();
    assert_eq!(last["id"], 1);
    assert!(last.get("error").is_none(), "{last}");
    assert_eq!(
        last["result"]["_meta"]["kit/gateway"]["historyAvailable"],
        false
    );

    // 2. Over HTTP, after journal eviction, session/new without replayFrom succeeds with no history,
    // while explicit replayFrom: {"type":"start"} fails with replay_unavailable.
    let harness = PinnedHarness::new("pinned-evict", Duration::from_secs(60)).await;
    let source = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-evict','configOptions':[]}})
    elif m == 'session/prompt':
        pad = 'x' * (400 * 1024)
        for i in range(25):
            emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'pinned-evict','update':{'sessionUpdate':'notice','message':f'{i}:{pad}'}}})
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'stopReason':'end_turn'}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("pinned-evict", source, &[]).await;

    let mut c1 = harness.connect("c1").await;
    let mut s1 = c1.open_session_stream("pinned-evict").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}))
            .await,
        StatusCode::ACCEPTED
    );
    let r1 = c1.conn_stream.next_matching(|e| e["id"] == 1).await;
    assert_eq!(r1["result"]["sessionId"], "pinned-evict");

    // Emit > 8 MiB so the journal evicts early events.
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"pinned-evict","prompt":[{"type":"text","text":"fill"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 2).await;

    // A fresh client sending session/new with NO replayFrom succeeds with historyAvailable=false.
    let mut c2 = harness.connect("c2").await;
    let s2 = c2.open_session_stream("pinned-evict").await;
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":3,"method":"session/new","params":{}}))
            .await,
        StatusCode::ACCEPTED
    );
    let r2 = c2.conn_stream.next_matching(|e| e["id"] == 3).await;
    assert!(r2.get("error").is_none(), "{r2}");
    assert_eq!(
        r2["result"]["_meta"]["kit/gateway"]["historyAvailable"],
        false
    );

    // Explicit replayFrom: {"type":"start"} fails with replay_unavailable.
    let mut c3 = harness.connect("c3").await;
    assert_eq!(
        c3.post(json!({"jsonrpc":"2.0","id":4,"method":"session/new","params":{"replayFrom":{"type":"start"}}}))
            .await,
        StatusCode::ACCEPTED
    );
    let r3 = c3.conn_stream.next_matching(|e| e["id"] == 4).await;
    assert_eq!(r3["error"]["data"]["reason"], "replay_unavailable");
    drop(s1);
    drop(s2);
    let _ = c1.delete().await;
    let _ = c2.delete().await;
    let _ = c3.delete().await;
}

#[test]
fn pinned_orphaned_held_prompts_do_not_exhaust_shared_cap_and_per_attachment_cap_applies() {
    let mut actor = pinned_actor("pinned-caps", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-caps", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(512);

    let attach = |actor: &mut Actor, id: u64| -> String {
        actor
            .command(
                Request::Attach {
                    session: "pinned-caps".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":id,"method":"session/resume","params":{"sessionId":"pinned-caps"}})),
                },
                &writes,
            )
            .unwrap()["attachment"]
            .as_str()
            .unwrap()
            .to_owned()
    };

    // 1. Per-attachment pending cap (32) blocks one greedy client without blocking another attachment.
    let greedy = attach(&mut actor, 1);
    let other = attach(&mut actor, 2);
    for i in 0..MAX_PENDING_PER_ATTACHMENT {
        actor
            .command(
                Request::Send {
                    session: "pinned-caps".into(),
                    attachment: greedy.clone(),
                    message: json!({"jsonrpc":"2.0","id":format!("g-{i}"),"method":"session/prompt","params":{"sessionId":"pinned-caps","delivery":"steer","prompt":[]}}),
                    charge: None,
                },
                &writes,
            )
            .unwrap();
        let _ = child_rx.try_recv().unwrap();
    }
    let err = actor
        .command(
            Request::Send {
                session: "pinned-caps".into(),
                attachment: greedy.clone(),
                message: json!({"jsonrpc":"2.0","id":"g-over","method":"session/prompt","params":{"sessionId":"pinned-caps","delivery":"steer","prompt":[]}}),
                charge: None,
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(err.2, "unavailable");

    // Another attachment is NOT blocked by greedy's per-attachment cap.
    actor
        .command(
            Request::Send {
                session: "pinned-caps".into(),
                attachment: other.clone(),
                message: json!({"jsonrpc":"2.0","id":"o-1","method":"kit/session/status","params":{"sessionId":"pinned-caps"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let other_child_id = child_rx.try_recv().unwrap().message["id"].clone();
    actor.output(json!({"jsonrpc":"2.0","id":other_child_id,"result":{"settled":false}}));

    // Detach greedy -> its 32 held steers become orphaned (no withdrawal sent).
    actor
        .command(
            Request::Detach {
                session: "pinned-caps".into(),
                attachment: greedy,
            },
            &writes,
        )
        .unwrap();
    assert!(actor.next_withdrawal().is_none());

    // 2. Create > MAX_PENDING_SHARED (128) orphaned held prompts across detached deliverers.
    for batch in 0..6 {
        let deliverer = attach(&mut actor, 100 + batch);
        for i in 0..25 {
            actor
                .command(
                    Request::Send {
                        session: "pinned-caps".into(),
                        attachment: deliverer.clone(),
                        message: json!({
                            "jsonrpc": "2.0",
                            "id": format!("d-{batch}-{i}"),
                            "method": "session/prompt",
                            "params": {"sessionId": "pinned-caps", "delivery": "steer", "idempotencyKey": format!("k-{batch}-{i}"), "prompt": []}
                        }),
                        charge: None,
                    },
                    &writes,
                )
                .unwrap();
            let _ = child_rx.try_recv().unwrap();
        }
        actor
            .command(
                Request::Detach {
                    session: "pinned-caps".into(),
                    attachment: deliverer,
                },
                &writes,
            )
            .unwrap();
    }
    let orphaned_count = actor.pending.values().filter(|p| p.orphaned).count();
    assert_eq!(orphaned_count, 32 + 150);
    assert!(orphaned_count > MAX_PENDING_SHARED);

    // Live attachment `other` can STILL submit requests even with 182 orphans in pending!
    actor
        .command(
            Request::Send {
                session: "pinned-caps".into(),
                attachment: other.clone(),
                message: json!({"jsonrpc":"2.0","id":"still-works","method":"kit/session/status","params":{"sessionId":"pinned-caps"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let live_child_id = child_rx.try_recv().unwrap().message["id"].clone();
    actor.output(json!({"jsonrpc":"2.0","id":live_child_id,"result":{"settled":true}}));
    assert!(
        actor.pinned.as_ref().unwrap().attachments[&other]
            .events
            .iter()
            .any(|(_, m)| m["id"] == "still-works")
    );

    // 3. Separate total cap (MAX_PENDING_SHARED + MAX_ORPHANED_PENDING) still bounds memory.
    while actor.pending.len() < MAX_PENDING_SHARED + MAX_ORPHANED_PENDING {
        let pending_count = actor.pending.len();
        let d = attach(&mut actor, 500 + pending_count as u64);
        let remaining = (MAX_PENDING_SHARED + MAX_ORPHANED_PENDING - pending_count)
            .min(MAX_PENDING_PER_ATTACHMENT);
        for i in 0..remaining {
            actor
                .command(
                    Request::Send {
                        session: "pinned-caps".into(),
                        attachment: d.clone(),
                        message: json!({"jsonrpc":"2.0","id":format!("cap-{i}"),"method":"session/prompt","params":{"sessionId":"pinned-caps","delivery":"steer","prompt":[]}}),
                        charge: None,
                    },
                    &writes,
                )
                .unwrap();
            let _ = child_rx.try_recv().unwrap();
        }
        actor
            .command(
                Request::Detach {
                    session: "pinned-caps".into(),
                    attachment: d,
                },
                &writes,
            )
            .unwrap();
    }
    let total_cap_err = actor
        .command(
            Request::Send {
                session: "pinned-caps".into(),
                attachment: other,
                message: json!({"jsonrpc":"2.0","id":"past-total-cap","method":"kit/session/status","params":{"sessionId":"pinned-caps"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(total_cap_err.2, "unavailable");
}

#[test]
fn pinned_current_turn_replay_truncates_gracefully_when_turn_start_evicted() {
    let mut actor = pinned_actor("pinned-long-turn", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-long-turn", "configOptions": []}));
    let (writes, _rx) = mpsc::channel(4);

    // Completed Turn 1.
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-long-turn","update":{"sessionUpdate":"state_update","state":"running"}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-long-turn","update":{"sessionUpdate":"user_message","messageId":"u-1","content":[]}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-long-turn","update":{"sessionUpdate":"state_update","state":"idle"}}}));

    // Non-truncated current turn does NOT set replayTruncated.
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-long-turn","update":{"sessionUpdate":"state_update","state":"running"}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-long-turn","update":{"sessionUpdate":"user_message","messageId":"u-2","content":[]}}}));
    let a_ok = actor
        .command(
            Request::Attach {
                session: "pinned-long-turn".into(),
                replay: ReplayMode::CurrentTurn,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-long-turn"}})),
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let ok_res = actor.pinned.as_ref().unwrap().attachments[&a_ok]
        .events
        .back()
        .unwrap()
        .1
        .clone();
    assert!(
        ok_res["result"]["_meta"]["kit/gateway"]
            .get("replayTruncated")
            .is_none()
    );

    // Push Turn 2's own start out of the journal with large chunks during the SAME turn!
    let big = "t".repeat(MAX_HTTP_FRAME / 2);
    for i in 0..22 {
        actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "pinned-long-turn", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": format!("chunk-{i}:{big}")}}}
        }));
    }
    actor.output(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {"sessionId": "pinned-long-turn", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "tail-chunk"}}}
    }));
    assert!(actor.current_turn_start.unwrap() < actor.journal_base_seq);

    // `_kit_current_turn` MUST succeed, replay the retained suffix, and set replayTruncated = true!
    let a_trunc = actor
        .command(
            Request::Attach {
                session: "pinned-long-turn".into(),
                replay: ReplayMode::CurrentTurn,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-long-turn"}})),
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let events: Vec<Value> = actor.pinned.as_ref().unwrap().attachments[&a_trunc]
        .events
        .iter()
        .map(|(_, m)| m.clone())
        .collect();
    assert!(
        events
            .iter()
            .any(|e| e["params"]["update"]["content"]["text"] == "tail-chunk")
    );
    let result_msg = events.last().unwrap();
    assert_eq!(result_msg["id"], 2);
    assert_eq!(
        result_msg["result"]["_meta"]["kit/gateway"]["historyAvailable"],
        true
    );
    assert_eq!(
        result_msg["result"]["_meta"]["kit/gateway"]["replayTruncated"],
        true
    );
}

#[tokio::test(start_paused = true)]
async fn pinned_reaper_cleans_up_abandoned_attachments_and_leaked_startup_driver() {
    // 1. Unit check of MAX_WAITING_STARTUPS bound.
    let mut bounded_actor = pinned_actor("pinned-wait-bound", Duration::from_secs(60));
    let (writes, _rx) = mpsc::channel(4);
    let _driver = bounded_actor
        .command(
            Request::Attach {
                session: "pinned-wait-bound".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: None,
            },
            &writes,
        )
        .unwrap();
    for i in 0..MAX_WAITING_STARTUPS {
        bounded_actor
            .command(
                Request::Attach {
                    session: "pinned-wait-bound".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":i,"method":"session/resume","params":{"sessionId":"pinned-wait-bound"}})),
                },
                &writes,
            )
            .unwrap();
    }
    let overflow_waiter = bounded_actor
        .command(
            Request::Attach {
                session: "pinned-wait-bound".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":999,"method":"session/resume","params":{"sessionId":"pinned-wait-bound"}})),
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(overflow_waiter.2, "unavailable");

    // 2. Real Actor::run timer reaping of leaked startup_driver + abandoned attachment.
    let source = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-reap','configOptions':[]}})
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
    let actor = pinned_actor("pinned-reap", Duration::from_secs(60));
    let (sender, receiver) = mpsc::channel(32);
    let actor_task = tokio::spawn(async move {
        actor.run(child, receiver).await;
    });

    let send_req = |request: Request| {
        let sender = sender.clone();
        async move {
            let (tx, rx) = oneshot::channel();
            sender.send(Envelope { request, reply: tx }).await.unwrap();
            rx.await.unwrap()
        }
    };

    // Driver claims cold startup but abandons it without sending session/new!
    let leaked_driver = send_req(Request::Attach {
        session: "pinned-reap".into(),
        replay: ReplayMode::None,
        replace: false,
        startup: None,
    })
    .await
    .unwrap();
    assert_eq!(leaked_driver["started"], false);
    let driver_id = leaked_driver["attachment"].as_str().unwrap().to_owned();

    // Joiner parks in waiting_startups while leaked_driver holds startup_driver.
    let waiter = send_req(Request::Attach {
        session: "pinned-reap".into(),
        replay: ReplayMode::None,
        replace: false,
        startup: Some(json!({"jsonrpc":"2.0","id":77,"method":"session/resume","params":{"sessionId":"pinned-reap"}})),
    })
    .await
    .unwrap();
    assert_eq!(waiter["started"], true);
    let waiter_id = waiter["attachment"].as_str().unwrap().to_owned();

    // Keep waiter alive by polling halfway through LEASE while driver stays silent.
    tokio::time::advance(LEASE / 2).await;
    tokio::task::yield_now().await;
    let mid_poll = send_req(Request::Poll {
        session: "pinned-reap".into(),
        attachment: waiter_id.clone(),
        cursor: 0,
    })
    .await
    .unwrap();
    assert!(mid_poll["events"].as_array().unwrap().is_empty());

    // Advance past driver's LEASE -> Actor::run reaps leaked_driver and unblocks waiter with error!
    tokio::time::advance(LEASE / 2 + Duration::from_secs(1)).await;
    tokio::task::yield_now().await;

    let driver_err = send_req(Request::Poll {
        session: "pinned-reap".into(),
        attachment: driver_id,
        cursor: 0,
    })
    .await
    .unwrap_err();
    assert_eq!(driver_err.2, "attachment_closed");

    let waiter_poll = send_req(Request::Poll {
        session: "pinned-reap".into(),
        attachment: waiter_id.clone(),
        cursor: 0,
    })
    .await
    .unwrap();
    let waiter_events = waiter_poll["events"].as_array().unwrap();
    assert_eq!(waiter_events.len(), 1);
    assert_eq!(waiter_events[0]["message"]["id"], 77);
    assert!(waiter_events[0]["message"].get("error").is_some());

    // Session is NOT bricked: a fresh client can now become startup_driver and complete startup!
    let fresh = send_req(Request::Attach {
        session: "pinned-reap".into(),
        replay: ReplayMode::None,
        replace: false,
        startup: None,
    })
    .await
    .unwrap();
    assert_eq!(fresh["started"], false);
    let fresh_id = fresh["attachment"].as_str().unwrap().to_owned();
    // Leave waiter_id idle past LEASE -> it is also reaped!
    tokio::time::advance(LEASE + Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    let reaped_waiter = send_req(Request::Poll {
        session: "pinned-reap".into(),
        attachment: waiter_id,
        cursor: 0,
    })
    .await
    .unwrap_err();
    assert_eq!(reaped_waiter.2, "attachment_closed");
    let reaped_fresh = send_req(Request::Poll {
        session: "pinned-reap".into(),
        attachment: fresh_id,
        cursor: 0,
    })
    .await
    .unwrap_err();
    assert_eq!(reaped_fresh.2, "attachment_closed");

    let (tx, _rx) = oneshot::channel();
    let _ = sender
        .send(Envelope {
            request: Request::Shutdown,
            reply: tx,
        })
        .await;
    actor_task.abort();
}

#[tokio::test(start_paused = true)]
async fn pinned_non_32601_client_error_keeps_relayed_request_pending_for_late_joiner() {
    let timeout = Duration::from_secs(10);
    let mut actor = pinned_actor("pinned-err-relay", timeout);
    actor.session_result = Some(json!({"sessionId": "pinned-err-relay", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(8);

    let attach = |actor: &mut Actor, id: u64| -> String {
        actor
            .command(
                Request::Attach {
                    session: "pinned-err-relay".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":id,"method":"session/resume","params":{"sessionId":"pinned-err-relay"}})),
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

    // Case 1: c1 fails with -32603 (internal client error), c2 declines with -32601.
    // Because c1 did NOT decline with -32601, child must NOT get -32601; late joiner c3 answers!
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-err-1",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-err-relay", "mode": "form", "message": "pick"}
            }))
            .is_none()
    );
    let relay1 = actor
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
                session: "pinned-err-relay".into(),
                attachment: c1.clone(),
                message: json!({"jsonrpc":"2.0","id":relay1,"error":{"code":-32603,"message":"ui crashed"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    actor
        .command(
            Request::Send {
                session: "pinned-err-relay".into(),
                attachment: c2.clone(),
                message: json!({"jsonrpc":"2.0","id":relay1,"error":{"code":-32601,"message":"Method not found"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    assert!(
        child_rx.try_recv().is_err(),
        "must NOT send -32601 after non-32601 error"
    );
    assert!(
        actor
            .pinned
            .as_ref()
            .unwrap()
            .client_requests
            .contains_key(&relay1)
    );

    // Late joiner c3 receives the still-pending request and answers validly!
    let c3 = attach(&mut actor, 3);
    assert_eq!(
        actor.pinned.as_ref().unwrap().attachments[&c3]
            .events
            .back()
            .unwrap()
            .1["id"],
        relay1
    );
    actor
        .command(
            Request::Send {
                session: "pinned-err-relay".into(),
                attachment: c3.clone(),
                message: json!({"jsonrpc":"2.0","id":relay1,"result":{"action":"accept","content":{"a":"ok"}}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let reply = child_rx.try_recv().unwrap().message;
    assert_eq!(reply["id"], "ask-err-1");
    assert_eq!(reply["result"]["content"]["a"], "ok");

    // Case 2: Single client returns -32000 -> stays pending until timeout -> expires with -32603.
    for att in [&c1, &c2] {
        actor
            .command(
                Request::Detach {
                    session: "pinned-err-relay".into(),
                    attachment: att.clone(),
                },
                &writes,
            )
            .unwrap();
    }
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-err-timeout",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-err-relay", "mode": "form", "message": "wait"}
            }))
            .is_none()
    );
    let relay2 = actor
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
                session: "pinned-err-relay".into(),
                attachment: c3,
                message: json!({"jsonrpc":"2.0","id":relay2,"error":{"code":-32000,"message":"temporary error"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    assert!(child_rx.try_recv().is_err());
    assert!(actor.next_ready_client_reply().is_none());
    tokio::time::advance(timeout).await;
    let ready = actor.next_ready_client_reply().unwrap();
    assert_eq!(ready, relay2);
    actor.flush_client_request_reply(&ready, writes.try_reserve().unwrap());
    let expired = child_rx.try_recv().unwrap().message;
    assert_eq!(expired["id"], "ask-err-timeout");
    assert_eq!(expired["error"]["code"], -32603);
    assert_eq!(expired["error"]["message"], "Incoming transport closed");
}

#[test]
fn pinned_relayed_response_buffers_under_child_backpressure_and_flushes() {
    let mut actor = pinned_actor("pinned-bp", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-bp", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(1);

    let attach = |actor: &mut Actor, id: u64| -> String {
        actor
            .command(
                Request::Attach {
                    session: "pinned-bp".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":id,"method":"session/resume","params":{"sessionId":"pinned-bp"}})),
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

    // Fill the single child-write slot so try_reserve() fails!
    writes
        .try_send(ChildWrite {
            withdrawals: Vec::new(),
            message: json!({"dummy": true}),
            _charge: None,
        })
        .unwrap();

    // 1. Winning answer under backpressure: returns Ok, cancels c2 immediately, buffers reply.
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-bp-win",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-bp", "mode": "form", "message": "bp"}
            }))
            .is_none()
    );
    let relay1 = actor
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
                session: "pinned-bp".into(),
                attachment: c1.clone(),
                message: json!({"jsonrpc":"2.0","id":relay1,"result":{"action":"accept","content":{"k":"v"}}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    // Loser c2 received $/cancel_request right away.
    assert_eq!(
        actor.pinned.as_ref().unwrap().attachments[&c2]
            .events
            .back()
            .unwrap()
            .1["method"],
        "$/cancel_request"
    );
    // Reply is ready to flush once writer slot opens.
    let ready = actor.next_ready_client_reply().unwrap();
    assert_eq!(ready, relay1);
    let _dummy = child_rx.try_recv().unwrap();
    actor.flush_client_request_reply(&ready, writes.try_reserve().unwrap());
    let flushed = child_rx.try_recv().unwrap().message;
    assert_eq!(flushed["id"], "ask-bp-win");
    assert_eq!(flushed["result"]["content"]["k"], "v");
    assert!(actor.pinned.as_ref().unwrap().client_requests.is_empty());

    // 2. All-32601 decline also buffers under backpressure and flushes cleanly.
    writes
        .try_send(ChildWrite {
            withdrawals: Vec::new(),
            message: json!({"dummy": true}),
            _charge: None,
        })
        .unwrap();
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-bp-32601",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-bp", "mode": "form", "message": "bp2"}
            }))
            .is_none()
    );
    let relay2 = actor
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
                    session: "pinned-bp".into(),
                    attachment: att.clone(),
                    message: json!({"jsonrpc":"2.0","id":relay2,"error":{"code":-32601,"message":"Method not found"}}),
                    charge: None,
                },
                &writes,
            )
            .unwrap();
    }
    let ready2 = actor.next_ready_client_reply().unwrap();
    assert_eq!(ready2, relay2);
    let _dummy = child_rx.try_recv().unwrap();
    actor.flush_client_request_reply(&ready2, writes.try_reserve().unwrap());
    let flushed2 = child_rx.try_recv().unwrap().message;
    assert_eq!(flushed2["id"], "ask-bp-32601");
    assert_eq!(flushed2["error"]["code"], -32601);
}

#[tokio::test]
async fn pinned_child_crash_cancels_pending_relayed_requests_and_notifies_live_attachments() {
    let harness = PinnedHarness::new("pinned-crash", Duration::from_secs(60)).await;
    let source = r#"
import sys, json, os
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req.get('method')
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-crash','configOptions':[]}})
    elif m == 'session/prompt':
        emit({
            'jsonrpc':'2.0',
            'id':'ask-before-crash',
            'method':'elicitation/create',
            'params':{'sessionId':'pinned-crash','mode':'form','message':'crash incoming'}
        })
    elif m == 'kit/session/status':
        os._exit(1)
"#;
    harness.child_source("pinned-crash", source, &[]).await;

    let mut c1 = harness.connect("c1").await;
    let mut s1 = c1.open_session_stream("pinned-crash").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-crash"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 1).await;

    let mut c2 = harness.connect("c2").await;
    let mut s2 = c2.open_session_stream("pinned-crash").await;
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-crash"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s2.next_matching(|e| e["id"] == 2).await;

    // Trigger pending relayed elicitation/create.
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":"p1","method":"session/prompt","params":{"sessionId":"pinned-crash","prompt":[{"type":"text","text":"ask"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let q1 = s1
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let q2 = s2
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let relay_id = q1["id"].as_str().unwrap().to_owned();
    assert_eq!(q2["id"], relay_id);

    // Crash the child!
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":"crash-trigger","method":"kit/session/status","params":{"sessionId":"pinned-crash"}}))
            .await,
        StatusCode::ACCEPTED
    );

    // BOTH live attachments receive $/cancel_request for the pending relayed request!
    let cancel1 = c1
        .conn_stream
        .next_matching(|e| e["method"] == "$/cancel_request")
        .await;
    let cancel2 = c2
        .conn_stream
        .next_matching(|e| e["method"] == "$/cancel_request")
        .await;
    assert_eq!(cancel1["params"]["requestId"], relay_id);
    assert_eq!(cancel2["params"]["requestId"], relay_id);

    // Both live attachments also observe the child-exit controller notice on their session streams.
    let notice1 = s1
        .next_matching(|e| e["params"]["update"]["sessionUpdate"] == "_gateway_controller")
        .await;
    let notice2 = s2
        .next_matching(|e| e["params"]["update"]["sessionUpdate"] == "_gateway_controller")
        .await;
    assert_eq!(
        notice1["params"]["update"]["_meta"]["kit/gateway"]["reason"],
        "unavailable"
    );
    assert_eq!(
        notice2["params"]["update"]["_meta"]["kit/gateway"]["reason"],
        "unavailable"
    );

    let _ = c1.delete().await;
    let _ = c2.delete().await;
}

#[test]
fn pinned_reply_dropped_when_sender_detached_never_leaks_to_other_attachment() {
    let mut actor = pinned_actor("pinned-drop-reply", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-drop-reply", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(8);

    let attach = |actor: &mut Actor, id: u64| -> String {
        actor
            .command(
                Request::Attach {
                    session: "pinned-drop-reply".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":id,"method":"session/resume","params":{"sessionId":"pinned-drop-reply"}})),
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

    // c1 submits a request, then detaches before child replies.
    actor
        .command(
            Request::Send {
                session: "pinned-drop-reply".into(),
                attachment: c1.clone(),
                message: json!({"jsonrpc":"2.0","id":"from-c1","method":"kit/session/status","params":{"sessionId":"pinned-drop-reply"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let child_id = child_rx.try_recv().unwrap().message["id"].clone();
    actor
        .command(
            Request::Detach {
                session: "pinned-drop-reply".into(),
                attachment: c1,
            },
            &writes,
        )
        .unwrap();

    // Child replies to c1's request -> dropped silently, never delivered to c2!
    let c2_before = actor.pinned.as_ref().unwrap().attachments[&c2].events.len();
    actor.output(json!({"jsonrpc":"2.0","id":child_id,"result":{"settled":true}}));
    assert_eq!(
        actor.pinned.as_ref().unwrap().attachments[&c2].events.len(),
        c2_before
    );
    assert!(actor.pending.is_empty());
}

#[tokio::test]
async fn pinned_real_actor_http_overflow_isolates_slow_client_while_fast_client_continues() {
    let harness = PinnedHarness::new("pinned-real-ovf", Duration::from_secs(60)).await;
    let source = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-real-ovf','configOptions':[]}})
    elif m == 'session/prompt':
        pad = 'z' * (32 * 1024)
        for j in range(40):
            emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'pinned-real-ovf','update':{'sessionUpdate':'notice','message':f'{req["id"]}:{j}:{pad}'}}})
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'stopReason':'end_turn'}})
    elif m == 'kit/session/status':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'settled':True}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("pinned-real-ovf", source, &[]).await;

    // Client 1 (slow): attaches and then does NOT read its session stream during the flood!
    let c1 = harness.connect("slow").await;
    let mut s1 = c1.open_session_stream("pinned-real-ovf").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-real-ovf"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 1).await;

    // Client 2 (fast): attaches and actively drains each paced round (~1.28 MiB / 40 frames per
    // round, well within SDK egress bounds for c2, while accumulating > 15 MiB for unread c1 so
    // c1 saturates its 4 MiB SDK egress and then overflows its 8 MiB actor queue!).
    let c2 = harness.connect("fast").await;
    let mut s2 = c2.open_session_stream("pinned-real-ovf").await;
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-real-ovf"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s2.next_matching(|e| e["id"] == 2).await;

    const ROUNDS: usize = 12;
    for round in 0..ROUNDS {
        let req_id = format!("burst-{round}");
        assert_eq!(
            c2.post(json!({"jsonrpc":"2.0","id":req_id,"method":"session/prompt","params":{"sessionId":"pinned-real-ovf","prompt":[{"type":"text","text":"flood"}]}}))
                .await,
            StatusCode::ACCEPTED
        );
        let mut notices = 0usize;
        let mut saw_reply = false;
        while !saw_reply || notices < 40 {
            let ev = tokio::time::timeout(Duration::from_secs(15), s2.next_event())
                .await
                .unwrap()
                .expect("fast client stream must stay open");
            if ev["params"]["update"]["sessionUpdate"] == "notice" {
                notices += 1;
            }
            if ev["id"] == req_id {
                saw_reply = true;
            }
        }
    }

    // Client 2 continues working normally after slow Client 1 overflowed.
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":"after-burst","method":"kit/session/status","params":{"sessionId":"pinned-real-ovf"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let status = s2.next_matching(|e| e["id"] == "after-burst").await;
    assert_eq!(status["result"]["settled"], true);

    // Now drain slow Client 1's stream: it must receive `_gateway_controller` with `queue_overflow`
    // and close cleanly without having disrupted Client 2!
    let mut saw_overflow_notice = false;
    let mut ended_cleanly = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(5), s1.next_event()).await {
            Ok(Some(ev)) => {
                if ev["params"]["update"]["sessionUpdate"] == "_gateway_controller"
                    && ev["params"]["update"]["_meta"]["kit/gateway"]["reason"] == "queue_overflow"
                {
                    saw_overflow_notice = true;
                }
            }
            Ok(None) => {
                ended_cleanly = true;
                break;
            }
            Err(_) => break,
        }
    }
    assert!(
        ended_cleanly && saw_overflow_notice,
        "overflowed slow client stream must emit queue_overflow notice and close cleanly (ended={ended_cleanly}, notice={saw_overflow_notice})"
    );

    let _ = c1.delete().await;
    let _ = c2.delete().await;
}

#[tokio::test]
async fn pinned_foreign_session_id_rejected_across_methods_and_list_ignores_cwd() {
    let harness = PinnedHarness::new("pinned-only", Duration::from_secs(60)).await;
    let source = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-only','configOptions':[]}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("pinned-only", source, &[]).await;

    let mut c1 = harness.connect("c1").await;
    let mut s1 = c1.open_session_stream("pinned-only").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-only"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 1).await;

    // session/list with a non-matching cwd STILL returns the pinned session.
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":2,"method":"session/list","params":{"cwd":"/unrelated/path"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let listed = c1.conn_stream.next_matching(|e| e["id"] == 2).await;
    assert_eq!(listed["result"]["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(listed["result"]["sessions"][0]["sessionId"], "pinned-only");

    // Foreign sessionId is rejected on session/new, session/resume, session/list,
    // session/prompt, session/cancel, and session/set_config_option.
    let foreign_requests = [
        (10, "session/new", json!({"sessionId": "foreign"})),
        (11, "session/resume", json!({"sessionId": "foreign"})),
        (12, "session/list", json!({"sessionId": "foreign"})),
        (
            13,
            "session/prompt",
            json!({"sessionId": "foreign", "prompt": [{"type":"text","text":"hi"}]}),
        ),
        (14, "session/cancel", json!({"sessionId": "foreign"})),
        (
            15,
            "session/set_config_option",
            json!({"sessionId": "foreign", "configId": "model", "value": "x"}),
        ),
    ];
    for (id, method, params) in foreign_requests {
        assert_eq!(
            c1.post(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
                .await,
            StatusCode::ACCEPTED
        );
        let reply = c1.conn_stream.next_matching(|e| e["id"] == id).await;
        assert!(
            reply.get("error").is_some(),
            "{method} with foreign sessionId must fail, got {reply}"
        );
    }

    let _ = c1.delete().await;
}

#[tokio::test]
async fn pinned_client_request_timeout_fires_via_actor_run_timer() {
    let harness = PinnedHarness::new("pinned-timer", Duration::from_millis(200)).await;
    let source = r#"
import sys, json
prompt_req = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        if req['id'] == 'ask-timer' and prompt_req:
            emit({'jsonrpc':'2.0','id':prompt_req['id'],'result':{'timeout_error': req.get('error')}})
            prompt_req = None
        continue
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-timer','configOptions':[]}})
    elif m == 'session/prompt':
        prompt_req = req
        emit({
            'jsonrpc':'2.0',
            'id':'ask-timer',
            'method':'elicitation/create',
            'params':{'sessionId':'pinned-timer','mode':'form','message':'nobody answers'}
        })
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("pinned-timer", source, &[]).await;

    let mut c1 = harness.connect("timer-client").await;
    let mut s1 = c1.open_session_stream("pinned-timer").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-timer"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 1).await;

    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":"p-timer","method":"session/prompt","params":{"sessionId":"pinned-timer","prompt":[{"type":"text","text":"ask"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let q = s1
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let relay_id = q["id"].as_str().unwrap().to_owned();

    // Do NOT answer -> Actor::run's real deadline timer fires after 200ms!
    let done = s1.next_matching(|e| e["id"] == "p-timer").await;
    assert_eq!(done["result"]["timeout_error"]["code"], -32603);
    assert_eq!(
        done["result"]["timeout_error"]["message"],
        "Incoming transport closed"
    );
    let cancelled = c1
        .conn_stream
        .next_matching(|e| e["method"] == "$/cancel_request")
        .await;
    assert_eq!(cancelled["params"]["requestId"], relay_id);

    let _ = c1.delete().await;
}

#[tokio::test(start_paused = true)]
async fn pinned_relayed_request_race_late_answer_and_non_target_ignored() {
    let timeout = Duration::from_secs(10);
    let mut actor = pinned_actor("pinned-race-ans", timeout);
    actor.session_result = Some(json!({"sessionId": "pinned-race-ans", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(8);

    let attach = |actor: &mut Actor, id: u64| -> String {
        actor
            .command(
                Request::Attach {
                    session: "pinned-race-ans".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":id,"method":"session/resume","params":{"sessionId":"pinned-race-ans"}})),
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

    // 1. Two clients answer at once: first wins, second is ignored cleanly, loser gets $/cancel_request.
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-race",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-race-ans", "mode": "form", "message": "race"}
            }))
            .is_none()
    );
    let relay1 = actor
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
                session: "pinned-race-ans".into(),
                attachment: c1.clone(),
                message: json!({"jsonrpc":"2.0","id":relay1,"result":{"action":"accept","content":{"who":"c1"}}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    actor
        .command(
            Request::Send {
                session: "pinned-race-ans".into(),
                attachment: c2.clone(),
                message: json!({"jsonrpc":"2.0","id":relay1,"result":{"action":"accept","content":{"who":"c2"}}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let winner = child_rx.try_recv().unwrap().message;
    assert_eq!(winner["id"], "ask-race");
    assert_eq!(winner["result"]["content"]["who"], "c1");
    assert!(
        child_rx.try_recv().is_err(),
        "second answer must not reach child"
    );
    assert_eq!(
        actor.pinned.as_ref().unwrap().attachments[&c2]
            .events
            .back()
            .unwrap()
            .1["method"],
        "$/cancel_request"
    );

    // 2. Non-target attachment answer is ignored cleanly, request remains pending for real target.
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-nontarget",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-race-ans", "mode": "form", "message": "target"}
            }))
            .is_none()
    );
    let relay2 = actor
        .pinned
        .as_ref()
        .unwrap()
        .client_requests
        .keys()
        .next()
        .unwrap()
        .clone();
    // Remove c1 from targets by having c1 reply -32601.
    actor
        .command(
            Request::Send {
                session: "pinned-race-ans".into(),
                attachment: c1.clone(),
                message: json!({"jsonrpc":"2.0","id":relay2,"error":{"code":-32601,"message":"Method not found"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    // c1 (now a non-target!) tries to answer -> ignored!
    actor
        .command(
            Request::Send {
                session: "pinned-race-ans".into(),
                attachment: c1,
                message: json!({"jsonrpc":"2.0","id":relay2,"result":{"action":"accept","content":{"spoof":true}}}),
                charge: None,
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
            .contains_key(&relay2)
    );

    // 3. Timeout expires; late answer from c2 after timeout is ignored cleanly (no second child write).
    tokio::time::advance(timeout).await;
    let ready = actor.next_ready_client_reply().unwrap();
    actor.flush_client_request_reply(&ready, writes.try_reserve().unwrap());
    let expired = child_rx.try_recv().unwrap().message;
    assert_eq!(expired["error"]["code"], -32603);
    actor
        .command(
            Request::Send {
                session: "pinned-race-ans".into(),
                attachment: c2,
                message: json!({"jsonrpc":"2.0","id":relay2,"result":{"action":"accept","content":{"late":true}}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    assert!(
        child_rx.try_recv().is_err(),
        "late answer after timeout must be ignored"
    );
}

#[tokio::test]
async fn pinned_vs_default_forwarded_initialize_capabilities() {
    let source = r#"
import sys, json
caps = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        caps = req['params']['capabilities']
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':sys.argv[1],'configOptions':[],'_meta':{'seenCaps':caps}}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;

    // Pinned mode advertises {"elicitation": {"form": {}}}.
    let pinned_harness = PinnedHarness::new("cap-pinned", Duration::from_secs(60)).await;
    pinned_harness
        .child_source("cap-pinned", source, &["cap-pinned".into()])
        .await;
    let mut pc = pinned_harness.connect("pc").await;
    let _ps = pc.open_session_stream("cap-pinned").await;
    assert_eq!(
        pc.post(json!({"jsonrpc":"2.0","id":1,"method":"session/new","params":{}}))
            .await,
        StatusCode::ACCEPTED
    );
    let pr = pc.conn_stream.next_matching(|e| e["id"] == 1).await;
    assert_eq!(
        pr["result"]["_meta"]["seenCaps"],
        json!({"elicitation": {"form": {}}})
    );
    let _ = pc.delete().await;

    // Default mode advertises {} (no elicitation capability).
    let dir = tempfile::tempdir().unwrap();
    let token = dir.path().join("token");
    std::fs::write(&token, "default-secret").unwrap();
    let gateway = Arc::new(Gateway {
        stopping: AtomicBool::new(false),
        token: BearerToken::load(&token).unwrap(),
        roots: vec![dir.path().canonicalize().unwrap()],
        pinned: None,
        sessions: Mutex::new(HashMap::new()),
    });
    let child = tokio::process::Command::new("python3")
        .args(["-u", "-c", source, "cap-default"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let actor = Actor::new("cap-default".into(), gateway.roots[0].clone(), false, None);
    let (sender, receiver) = mpsc::channel(32);
    let (completion, stopped) = watch::channel(());
    tokio::spawn(async move {
        actor.run(child, receiver).await;
        drop(completion);
    });
    gateway.sessions.lock().await.insert(
        "cap-default".into(),
        Entry {
            root: gateway.roots[0].clone(),
            sender,
            stopped,
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/acp/v2", listener.local_addr().unwrap());
    let app = router(gateway).unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let client = reqwest::Client::new();
    let init = client
        .post(&url)
        .bearer_auth("default-secret")
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"dc","version":"1"},"capabilities":{"elicitation":{"form":{}}}}}))
        .send()
        .await
        .unwrap();
    let conn_id = init.headers()["acp-connection-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let stream_resp = client
        .get(&url)
        .bearer_auth("default-secret")
        .header("acp-connection-id", &conn_id)
        .header("acp-session-id", "cap-default")
        .header("accept", "text/event-stream")
        .send()
        .await
        .unwrap();
    let mut s_default = SseReader::new(stream_resp);
    assert_eq!(
        client
            .post(&url)
            .bearer_auth("default-secret")
            .header("acp-connection-id", &conn_id)
            .json(&json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"cap-default"}}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::ACCEPTED
    );
    let dr = s_default.next_matching(|e| e["id"] == 2).await;
    assert_eq!(dr["result"]["_meta"]["seenCaps"], json!({}));
    server.abort();
}
