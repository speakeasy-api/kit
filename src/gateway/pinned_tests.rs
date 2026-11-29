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
        Self::with_mode(Some(session_id.to_owned()), client_request_timeout).await
    }

    async fn default_mode(client_request_timeout: Duration) -> Self {
        Self::with_mode(None, client_request_timeout).await
    }

    async fn with_mode(pinned_session: Option<String>, client_request_timeout: Duration) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        Self::with_roots(
            directory,
            vec![root],
            pinned_session,
            client_request_timeout,
        )
        .await
    }

    async fn with_roots(
        directory: TempDir,
        roots: Vec<PathBuf>,
        pinned_session: Option<String>,
        client_request_timeout: Duration,
    ) -> Self {
        let token = directory.path().join("token");
        std::fs::write(&token, "pinned-secret").unwrap();
        let gateway = Arc::new(Gateway {
            stopping: AtomicBool::new(false),
            token: BearerToken::load(&token).unwrap(),
            roots,
            pinned_session,
            client_request_timeout,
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
        self.child_source_in(id, self.gateway.roots[0].clone(), source, args)
            .await;
    }

    async fn child_source_in(&self, id: &str, root: PathBuf, source: &str, args: &[String]) {
        let child = tokio::process::Command::new("python3")
            .args(["-u", "-c", source])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let actor = Actor::new(
            id.to_owned(),
            root.clone(),
            false,
            self.gateway.pinned_session.is_some(),
            self.gateway.client_request_timeout,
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
                root,
                sender,
                stopped,
            },
        );
    }

    async fn connect(&self, name: &str) -> HttpConn {
        self.connect_with_capabilities(name, json!({})).await
    }

    async fn connect_with_capabilities(&self, name: &str, capabilities: Value) -> HttpConn {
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
                    "capabilities": capabilities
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
    Actor::new(id.into(), PathBuf::from("/approved"), false, true, timeout)
}

fn default_actor(id: &str, timeout: Duration) -> Actor {
    Actor::new(id.into(), PathBuf::from("/approved"), false, false, timeout)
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

    // --client-request-timeout is valid in default single-controller mode too
    let non_pinned_matches = Args::command()
        .try_get_matches_from(["gateway", "--client-request-timeout", "30s"])
        .unwrap();
    let non_pinned_args = Args::from_matches(&non_pinned_matches).unwrap();
    assert!(non_pinned_args.pinned_session.is_none());
    assert_eq!(
        non_pinned_args.client_request_timeout,
        Duration::from_secs(30)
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

    // Client 2 retries with the same idempotencyKey "k-survive" -> re-parents the orphaned
    // entry without forwarding a duplicate attempt to the child (1 attempt, 1 insertion)!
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

    // Trigger insertion flush via kit/session/status (ordered after steer-retry on c2).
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
                elicitation_form: true,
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
                elicitation_form: true,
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
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let events_turn: Vec<Value> = actor.attachments[&a_turn]
        .events
        .iter()
        .map(|(_, m)| (**m).clone())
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
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let events_msg: Vec<Value> = actor.attachments[&a_msg]
        .events
        .iter()
        .map(|(_, m)| (**m).clone())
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
                elicitation_form: true,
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
                elicitation_form: true,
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
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let events_turn3: Vec<Value> = actor.attachments[&a_turn3]
        .events
        .iter()
        .map(|(_, m)| (**m).clone())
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

    let mut c1 = harness
        .connect_with_capabilities("ui-1", json!({"elicitation": {"form": {}}}))
        .await;
    let mut s1 = c1.open_session_stream("pinned-ask").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-ask"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 1).await;

    let c2 = harness
        .connect_with_capabilities("ui-2", json!({"elicitation": {"form": {}}}))
        .await;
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
                    elicitation_form: true,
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
    let relay_id = actor.client_requests.keys().next().unwrap().clone();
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
    assert!(actor.client_requests.contains_key(&relay_id));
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
    let relay_id2 = actor.client_requests.keys().next().unwrap().clone();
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
    let relay_reload = actor.client_requests.keys().next().unwrap().clone();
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
    assert!(actor.client_requests.contains_key(&relay_reload));
    // Reattach as c3 -> receives pending ask-reload right after startup and answers it!
    let c3 = attach(&mut actor, 3);
    let c3_events: Vec<Value> = actor.attachments[&c3]
        .events
        .iter()
        .map(|(_, m)| (**m).clone())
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
    let relay_timeout = actor.client_requests.keys().next().unwrap().clone();
    assert!(actor.pending_child_replies.is_empty());
    tokio::time::advance(timeout).await;
    actor.flush_child_replies(&writes);
    assert!(actor.client_requests.is_empty());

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
    let c3_last = actor.attachments[&c3].events.back().unwrap().1.clone();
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
    let relay_cancel = actor.client_requests.keys().next().unwrap().clone();
    actor.output(json!({
        "jsonrpc": "2.0",
        "method": "$/cancel_request",
        "params": { "requestId": "ask-agent-cancel" }
    }));
    assert!(actor.client_requests.is_empty());
    let c3_cancel = actor.attachments[&c3].events.back().unwrap().1.clone();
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
                elicitation_form: true,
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
                elicitation_form: true,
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
        !actor.attachments.contains_key(&a2),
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
                elicitation_form: true,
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
    let relay_id = actor.client_requests.keys().next().unwrap().clone();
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
        true,
        Duration::from_secs(60),
    );
    let (writes, mut child_rx) = mpsc::channel(8);
    let driver = restore_actor
        .command(
            Request::Attach {
                session: "pinned-restore".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: None,
                elicitation_form: true,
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
        for i in range(4):
            emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'pinned-evict','update':{'sessionUpdate':'notice','message':f'{req["id"]}:{i}:{pad}'}}})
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

    // Emit > 8 MiB across 6 paced rounds (1.6 MiB per round, well under c1's 4 MiB SDK egress
    // and 8 MiB attachment queue) so the journal deterministically evicts early events without
    // overflowing c1.
    for round in 0..6u64 {
        let req_id = 10 + round;
        assert_eq!(
            c1.post(json!({"jsonrpc":"2.0","id":req_id,"method":"session/prompt","params":{"sessionId":"pinned-evict","prompt":[{"type":"text","text":"fill"}]}}))
                .await,
            StatusCode::ACCEPTED
        );
        let mut notices = 0usize;
        let mut saw_reply = false;
        while !saw_reply || notices < 4 {
            let ev = tokio::time::timeout(Duration::from_secs(15), s1.next_event())
                .await
                .unwrap()
                .expect("paced c1 stream must stay open");
            if ev["params"]["update"]["sessionUpdate"] == "notice" {
                notices += 1;
            }
            if ev["id"] == req_id {
                saw_reply = true;
            }
        }
    }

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
                    elicitation_form: true,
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
        actor.attachments[&other]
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
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let ok_res = actor.attachments[&a_ok].events.back().unwrap().1.clone();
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
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let events: Vec<Value> = actor.attachments[&a_trunc]
        .events
        .iter()
        .map(|(_, m)| (**m).clone())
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
    // Real Actor::run timer reaping of leaked startup_driver + abandoned attachment.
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
        elicitation_form: true,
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
        elicitation_form: true,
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
        elicitation_form: true,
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
                    elicitation_form: true,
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

    // Case 1: c1 fails with -32603 (internal client error), c2 is still live -> stays pending for c2.
    // Once c2 also declines with -32601 (no detached target remains), it fails promptly with -32603
    // rather than falsely reporting -32601 or waiting for timeout!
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
    let relay1 = actor.client_requests.keys().next().unwrap().clone();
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
    assert!(
        child_rx.try_recv().is_err(),
        "must stay pending while c2 is still a live target"
    );
    assert!(actor.client_requests.contains_key(&relay1));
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
    let failed_reply = child_rx.try_recv().unwrap().message;
    assert_eq!(failed_reply["id"], "ask-err-1");
    assert_eq!(failed_reply["error"]["code"], -32603);
    assert_eq!(failed_reply["error"]["data"]["reason"], "client_error");
    assert!(!actor.client_requests.contains_key(&relay1));

    // Case 2: c1 fails with -32603 AND c2 detaches (mid-reload) -> stays pending for late joiner c3!
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-err-reload",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-err-relay", "mode": "form", "message": "reload"}
            }))
            .is_none()
    );
    let relay_reload = actor.client_requests.keys().next().unwrap().clone();
    actor
        .command(
            Request::Send {
                session: "pinned-err-relay".into(),
                attachment: c1.clone(),
                message: json!({"jsonrpc":"2.0","id":relay_reload,"error":{"code":-32603,"message":"ui crashed"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    actor
        .command(
            Request::Detach {
                session: "pinned-err-relay".into(),
                attachment: c2,
            },
            &writes,
        )
        .unwrap();
    assert!(child_rx.try_recv().is_err());
    let c3 = attach(&mut actor, 3);
    assert_eq!(
        actor.attachments[&c3].events.back().unwrap().1["id"],
        relay_reload
    );
    actor
        .command(
            Request::Send {
                session: "pinned-err-relay".into(),
                attachment: c3.clone(),
                message: json!({"jsonrpc":"2.0","id":relay_reload,"result":{"action":"accept","content":{"a":"ok"}}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let reply = child_rx.try_recv().unwrap().message;
    assert_eq!(reply["id"], "ask-err-reload");
    assert_eq!(reply["result"]["content"]["a"], "ok");

    // Case 3: Sole live client returns -32000 (no other live or detached target) -> fails promptly with -32603!
    actor
        .command(
            Request::Detach {
                session: "pinned-err-relay".into(),
                attachment: c1,
            },
            &writes,
        )
        .unwrap();
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-err-sole",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-err-relay", "mode": "form", "message": "wait"}
            }))
            .is_none()
    );
    let relay2 = actor.client_requests.keys().next().unwrap().clone();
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
    let sole_err = child_rx.try_recv().unwrap().message;
    assert_eq!(sole_err["id"], "ask-err-sole");
    assert_eq!(sole_err["error"]["code"], -32603);
    assert_eq!(sole_err["error"]["data"]["reason"], "client_error");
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
                    elicitation_form: true,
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
    let relay1 = actor.client_requests.keys().next().unwrap().clone();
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
        actor.attachments[&c2].events.back().unwrap().1["method"],
        "$/cancel_request"
    );
    // Reply is buffered in pending_child_replies and flushes once writer slot opens.
    assert_eq!(actor.pending_child_replies.len(), 1);
    let _dummy = child_rx.try_recv().unwrap();
    actor.flush_child_replies(&writes);
    let flushed = child_rx.try_recv().unwrap().message;
    assert_eq!(flushed["id"], "ask-bp-win");
    assert_eq!(flushed["result"]["content"]["k"], "v");
    assert!(actor.client_requests.is_empty());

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
    let relay2 = actor.client_requests.keys().next().unwrap().clone();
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
    assert_eq!(actor.pending_child_replies.len(), 1);
    let _dummy = child_rx.try_recv().unwrap();
    actor.flush_child_replies(&writes);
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

    let mut c1 = harness
        .connect_with_capabilities("c1", json!({"elicitation": {"form": {}}}))
        .await;
    let mut s1 = c1.open_session_stream("pinned-crash").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-crash"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 1).await;

    let mut c2 = harness
        .connect_with_capabilities("c2", json!({"elicitation": {"form": {}}}))
        .await;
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
                    elicitation_form: true,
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
    let c2_before = actor.attachments[&c2].events.len();
    actor.output(json!({"jsonrpc":"2.0","id":child_id,"result":{"settled":true}}));
    assert_eq!(actor.attachments[&c2].events.len(), c2_before);
    assert!(actor.pending.is_empty());
}

#[tokio::test]
async fn pinned_real_actor_http_overflow_isolates_slow_client_while_fast_client_continues() {
    use agent_client_protocol::{BoundedChannel, ChannelLimits, TransportFrame};
    use futures_util::StreamExt;

    let harness = PinnedHarness::new("pinned-real-ovf", Duration::from_secs(60)).await;
    // Client 1 drives the real `http_server::Connection` explicitly (stopping `flush` to model a
    // stalled/slow attachment with zero wall-clock drain-timeout race), while Client 2 runs over
    // real HTTP (`PinnedHarness`). Client 2 paces 82 x 50 = 4100 tiny `session/update` frames
    // (> MAX_QUEUE = 4096, ~550 KiB total), draining every batch cleanly while Client 1's unpolled
    // actor queue deterministically hits `QueueOverflow`, retires only Client 1, emits
    // `_gateway_controller` (`queue_overflow`) + pending error on Client 1's next `flush`, and
    // marks Client 1's connection for clean close while Client 2 continues unaffected.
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
    elif m == 'kit/session/status':
        p = req['params']
        if p.get('hold') == 'pending':
            continue
        if p.get('emit_tiny'):
            for i in range(int(p['emit_tiny'])):
                emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'pinned-real-ovf','update':{'sessionUpdate':'agent_message_chunk','content':{'type':'text','text':f'm{i}'}}}})
            emit({'jsonrpc':'2.0','id':req['id'],'result':{'settled':True}})
        else:
            emit({'jsonrpc':'2.0','id':req['id'],'result':{'settled':True}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("pinned-real-ovf", source, &[]).await;

    let (mut peer1, mut channel1) = BoundedChannel::duplex(ChannelLimits::default()).unwrap();
    let mut c1 = http_server::Connection::new(harness.gateway.clone());

    async fn send_request(
        c1: &mut http_server::Connection,
        peer_tx: &agent_client_protocol::BoundedSender,
        channel: &mut BoundedChannel,
        message: Value,
    ) -> Option<Value> {
        let raw = message.to_string();
        peer_tx
            .send(TransportFrame::parse_json(&raw))
            .await
            .unwrap();
        let charged = Arc::new(channel.rx.next().await.unwrap());
        let reply = c1.request(message, channel, &charged).await.unwrap();
        drop(charged);
        reply
    }
    fn decode_frame(charged: agent_client_protocol::ChargedFrame) -> Value {
        let value = match charged.decode() {
            TransportFrame::Single(message) => serde_json::to_value(message).unwrap(),
            other => panic!("unexpected frame on c1: {other:?}"),
        };
        drop(charged);
        value
    }
    async fn flush_until_id(
        c1: &mut http_server::Connection,
        channel: &BoundedChannel,
        peer_rx: &mut agent_client_protocol::BoundedReceiver,
        expected: Value,
    ) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while tokio::time::Instant::now() < deadline {
            c1.flush(channel).await.unwrap();
            while let Some(Some(charged)) = futures_util::FutureExt::now_or_never(peer_rx.next()) {
                if decode_frame(charged)["id"] == expected {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("timed out waiting for c1 reply {expected}");
    }

    assert!(
        send_request(
            &mut c1,
            &peer1.tx,
            &mut channel1,
            json!({
                "jsonrpc": "2.0",
                "id": 0,
                "method": "initialize",
                "params": {
                    "protocolVersion": 2,
                    "info": {"name": "slow", "version": "1"},
                    "capabilities": {}
                }
            }),
        )
        .await
        .is_some()
    );
    assert!(
        send_request(
            &mut c1,
            &peer1.tx,
            &mut channel1,
            json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-real-ovf"}}),
        )
        .await
        .is_none()
    );
    flush_until_id(&mut c1, &channel1, &mut peer1.rx, json!(1)).await;

    let c2 = harness.connect("healthy").await;
    let mut s2 = c2.open_session_stream("pinned-real-ovf").await;
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-real-ovf"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s2.next_matching(|e| e["id"] == 2).await;

    // Register a held pending request on c1 and sync so it is guaranteed in-flight in the child.
    assert!(
        send_request(
            &mut c1,
            &peer1.tx,
            &mut channel1,
            json!({"jsonrpc":"2.0","id":"still-pending","method":"kit/session/status","params":{"sessionId":"pinned-real-ovf","hold":"pending"}}),
        )
        .await
        .is_none()
    );
    assert!(
        send_request(
            &mut c1,
            &peer1.tx,
            &mut channel1,
            json!({"jsonrpc":"2.0","id":"sync-held","method":"kit/session/status","params":{"sessionId":"pinned-real-ovf"}}),
        )
        .await
        .is_none()
    );
    flush_until_id(&mut c1, &channel1, &mut peer1.rx, json!("sync-held")).await;

    // Client 1 now stops polling. Client 2 paces 82 x 50 = 4100 tiny updates (> MAX_QUEUE = 4096,
    // < 64 max_egress_frames per batch) over real HTTP and drains every batch cleanly. Once batch
    // 81's reply arrives on Client 2, all 4100 updates have been processed by the actor and
    // Client 1's unpolled queue has deterministically hit `QueueOverflow`.
    for batch in 0..82 {
        let req_id = format!("fill-{batch}");
        assert_eq!(
            c2.post(json!({"jsonrpc":"2.0","id":req_id,"method":"kit/session/status","params":{"sessionId":"pinned-real-ovf","emit_tiny":50}}))
                .await,
            StatusCode::ACCEPTED
        );
        let mut tiny_seen = 0usize;
        let mut saw_reply = false;
        while tiny_seen < 50 || !saw_reply {
            let ev = tokio::time::timeout(Duration::from_secs(10), s2.next_event())
                .await
                .unwrap()
                .expect("fast client stream must remain open");
            if ev["method"] == "session/update" {
                tiny_seen += 1;
            }
            if ev["id"] == req_id {
                saw_reply = true;
            }
        }
    }

    // Client 1's next flush polls the actor, observes `queue_overflow`, emits `_gateway_controller`
    // (`reason == "queue_overflow"`) and settles `still-pending` with `queue_overflow`, and marks
    // the connection for clean close.
    c1.flush(&channel1).await.unwrap();
    assert!(
        c1.closing_connection,
        "overflowed pinned connection must mark itself for clean close"
    );
    channel1.tx.close_channel();

    let mut saw_overflow_notice = false;
    let mut saw_pending_overflow_error = false;
    while let Some(charged) = peer1.rx.next().await {
        let ev = decode_frame(charged);
        if ev["params"]["update"]["sessionUpdate"] == "_gateway_controller"
            && ev["params"]["update"]["_meta"]["kit/gateway"]["reason"] == "queue_overflow"
        {
            saw_overflow_notice = true;
        }
        if ev["id"] == "still-pending" && ev["error"]["data"]["reason"] == "queue_overflow" {
            saw_pending_overflow_error = true;
        }
    }
    assert!(
        saw_overflow_notice && saw_pending_overflow_error,
        "overflowed client stream must emit queue_overflow notice + pending errors (notice={saw_overflow_notice}, err={saw_pending_overflow_error})"
    );

    // Client 2 continues working normally over real HTTP after Client 1 overflowed.
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":"after-burst","method":"kit/session/status","params":{"sessionId":"pinned-real-ovf"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let status = s2.next_matching(|e| e["id"] == "after-burst").await;
    assert_eq!(status["result"]["settled"], true);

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

    let mut c1 = harness
        .connect_with_capabilities("timer-client", json!({"elicitation": {"form": {}}}))
        .await;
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
                    elicitation_form: true,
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
    let relay1 = actor.client_requests.keys().next().unwrap().clone();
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
        actor.attachments[&c2].events.back().unwrap().1["method"],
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
    let relay2 = actor.client_requests.keys().next().unwrap().clone();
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
    assert!(actor.client_requests.contains_key(&relay2));

    // 3. Timeout expires; late answer from c2 after timeout is ignored cleanly (no second child write).
    tokio::time::advance(timeout).await;
    actor.flush_child_replies(&writes);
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

    // 1. Pinned mode ALWAYS advertises {"elicitation": {"form": {}}}, even when the first client sends {}.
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

    // 2. Default mode forwards ONLY relayable capabilities declared by the client (elicitation.form),
    //    stripping host-only auth, browser-callback elicitation.url, fs, and terminal.
    let default_harness = PinnedHarness::default_mode(Duration::from_secs(60)).await;
    default_harness
        .child_source("cap-form", source, &["cap-form".into()])
        .await;
    let c_form = default_harness
        .connect_with_capabilities(
            "dc-form",
            json!({
                "elicitation": { "form": {}, "url": {} },
                "auth": { "terminal": {} },
                "fs": { "readTextFile": true },
                "terminal": true
            }),
        )
        .await;
    let mut s_form = c_form.open_session_stream("cap-form").await;
    assert_eq!(
        c_form
            .post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"cap-form"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let dr_form = s_form.next_matching(|e| e["id"] == 2).await;
    assert_eq!(
        dr_form["result"]["_meta"]["seenCaps"],
        json!({"elicitation": {"form": {}}})
    );
    let _ = c_form.delete().await;

    // 3. Default mode forwards {} when the client sends {} (no unsolicited ask_user capability).
    default_harness
        .child_source("cap-empty", source, &["cap-empty".into()])
        .await;
    let c_empty = default_harness
        .connect_with_capabilities(
            "dc-empty",
            json!({
                "elicitation": { "url": {} },
                "auth": { "terminal": {} }
            }),
        )
        .await;
    let mut s_empty = c_empty.open_session_stream("cap-empty").await;
    assert_eq!(
        c_empty
            .post(json!({"jsonrpc":"2.0","id":3,"method":"session/resume","params":{"sessionId":"cap-empty"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let dr_empty = s_empty.next_matching(|e| e["id"] == 3).await;
    assert_eq!(dr_empty["result"]["_meta"]["seenCaps"], json!({}));
    let _ = c_empty.delete().await;
}

#[test]
fn pinned_current_turn_full_journal_with_pending_relay_succeeds_for_event_and_byte_bounds() {
    // 1. Event-count bound: full journal (MAX_QUEUE - 3 events in current turn) + pending relay.
    let mut actor = pinned_actor("pinned-trim-count", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-trim-count", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(8);

    let c1 = actor
        .command(
            Request::Attach {
                session: "pinned-trim-count".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-trim-count"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();

    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-trim-count","update":{"sessionUpdate":"state_update","state":"running"}}}));
    for i in 0..MAX_QUEUE {
        actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "pinned-trim-count", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": format!("e-{i}")}}}
        }));
        if i % 64 == 0 {
            let cur = actor.attachments[&c1].next;
            let _ = actor.command(
                Request::Poll {
                    session: "pinned-trim-count".into(),
                    attachment: c1.clone(),
                    cursor: cur,
                },
                &writes,
            );
        }
    }
    assert_eq!(actor.journal.len(), MAX_QUEUE - 3);
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-full-count",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-trim-count", "mode": "form", "message": "answer me"}
            }))
            .is_none()
    );
    let relay_id = actor.client_requests.keys().next().unwrap().clone();

    let c2 = actor
        .command(
            Request::Attach {
                session: "pinned-trim-count".into(),
                replay: ReplayMode::CurrentTurn,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-trim-count"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let c2_att = &actor.attachments[&c2];
    assert!(c2_att.events.len() <= MAX_QUEUE);
    let events: Vec<Value> = c2_att.events.iter().map(|(_, m)| (**m).clone()).collect();
    let result_msg = events.iter().find(|e| e["id"] == 2).unwrap();
    assert_eq!(
        result_msg["result"]["_meta"]["kit/gateway"]["replayTruncated"],
        true
    );
    assert_eq!(events.last().unwrap()["method"], "elicitation/create");
    assert_eq!(events.last().unwrap()["id"], relay_id);
    assert!(actor.client_requests[&relay_id].targets.contains(&c2));
    // Joiner can answer the pending relayed request!
    actor
        .command(
            Request::Send {
                session: "pinned-trim-count".into(),
                attachment: c2,
                message: json!({"jsonrpc":"2.0","id":relay_id,"result":{"action":"accept","content":{"ok":true}}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let reply = child_rx.try_recv().unwrap().message;
    assert_eq!(reply["id"], "ask-full-count");
    assert_eq!(reply["result"]["content"]["ok"], true);

    // 2. Byte-bound variant: journal near MAX_REPLAY bytes + large pending relay + existing bytes.
    let mut byte_actor = pinned_actor("pinned-trim-bytes", Duration::from_secs(60));
    byte_actor.session_result =
        Some(json!({"sessionId": "pinned-trim-bytes", "configOptions": []}));
    let b1 = byte_actor
        .command(
            Request::Attach {
                session: "pinned-trim-bytes".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-trim-bytes"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    byte_actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"pinned-trim-bytes","update":{"sessionUpdate":"state_update","state":"running"}}}));
    let chunk_pad = "b".repeat(512 * 1024);
    for i in 0..16 {
        byte_actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "pinned-trim-bytes", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": format!("{i}:{chunk_pad}")}}}
        }));
        let cur = byte_actor.attachments[&b1].next;
        let _ = byte_actor.command(
            Request::Poll {
                session: "pinned-trim-bytes".into(),
                attachment: b1.clone(),
                cursor: cur,
            },
            &writes,
        );
    }
    assert!(byte_actor.journal_bytes > MAX_REPLAY - 600 * 1024);
    let large_prompt = "q".repeat(200 * 1024);
    assert!(
        byte_actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-full-bytes",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-trim-bytes", "mode": "form", "message": large_prompt}
            }))
            .is_none()
    );
    let byte_relay_id = byte_actor.client_requests.keys().next().unwrap().clone();
    // Verify both fresh attach (existing=0) and prepare_pinned_startup with non-zero existing bytes.
    let prepared = byte_actor
        .prepare_startup(
            "existing-att",
            true,
            2,
            128 * 1024,
            byte_actor.session_result.clone().unwrap(),
            json!(99),
            &ReplayMode::CurrentTurn,
        )
        .unwrap();
    let prepared_bytes: usize = 128 * 1024
        + prepared
            .messages
            .iter()
            .map(|m| m.to_string().len())
            .sum::<usize>()
        + prepared
            .pending_requests
            .iter()
            .map(|(_, _, bytes)| *bytes)
            .sum::<usize>();
    assert!(prepared_bytes <= MAX_REPLAY);
    assert_eq!(prepared.pending_requests.len(), 1);
    assert_eq!(
        prepared.messages.last().unwrap()["result"]["_meta"]["kit/gateway"]["replayTruncated"],
        true
    );

    let b2 = byte_actor
        .command(
            Request::Attach {
                session: "pinned-trim-bytes".into(),
                replay: ReplayMode::CurrentTurn,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-trim-bytes"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let b2_att = &byte_actor.attachments[&b2];
    assert!(b2_att.bytes <= MAX_REPLAY);
    assert_eq!(b2_att.events.back().unwrap().1["id"], byte_relay_id);
    let b2_result = b2_att
        .events
        .iter()
        .find(|(_, m)| m["id"] == 2)
        .unwrap()
        .1
        .clone();
    assert_eq!(
        b2_result["result"]["_meta"]["kit/gateway"]["replayTruncated"],
        true
    );
}

#[test]
fn pinned_orphaned_idempotency_retry_reparents_without_forwarding_to_child() {
    let mut actor = pinned_actor("pinned-reparent", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-reparent", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(32);

    let attach = |actor: &mut Actor, id: u64| -> String {
        actor
            .command(
                Request::Attach {
                    session: "pinned-reparent".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":id,"method":"session/resume","params":{"sessionId":"pinned-reparent"}})),
                    elicitation_form: true,
                },
                &writes,
            )
            .unwrap()["attachment"]
            .as_str()
            .unwrap()
            .to_owned()
    };

    // Initial deliverer submits a keyed held steer and detaches.
    let d0 = attach(&mut actor, 1);
    actor
        .command(
            Request::Send {
                session: "pinned-reparent".into(),
                attachment: d0.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": "try-0",
                    "method": "session/prompt",
                    "params": {"sessionId": "pinned-reparent", "delivery": "steer", "idempotencyKey": "k-reparent", "prompt": [{"type":"text","text":"once"}]}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let child_serial = child_rx.try_recv().unwrap().message["id"].clone();
    actor
        .command(
            Request::Detach {
                session: "pinned-reparent".into(),
                attachment: d0,
            },
            &writes,
        )
        .unwrap();
    assert_eq!(actor.pending.len(), 1);

    // 50 retries from detached deliverers re-parent the SAME single pending entry and send ZERO new attempts to the child!
    for i in 1..=50u64 {
        let di = attach(&mut actor, 10 + i);
        actor
            .command(
                Request::Send {
                    session: "pinned-reparent".into(),
                    attachment: di.clone(),
                    message: json!({
                        "jsonrpc": "2.0",
                        "id": format!("try-{i}"),
                        "method": "session/prompt",
                        "params": {"sessionId": "pinned-reparent", "delivery": "steer", "idempotencyKey": "k-reparent", "prompt": [{"type":"text","text":"once"}]}
                    }),
                    charge: None,
                },
                &writes,
            )
            .unwrap();
        assert_eq!(actor.pending.len(), 1, "retry {i} must re-parent in place");
        assert!(
            child_rx.try_recv().is_err(),
            "retry {i} must not forward a duplicate attempt to child"
        );
        actor
            .command(
                Request::Detach {
                    session: "pinned-reparent".into(),
                    attachment: di,
                },
                &writes,
            )
            .unwrap();
    }

    // Final deliverer attaches, retries with "k-reparent", stays attached, and receives the child's reply!
    let final_att = attach(&mut actor, 999);
    actor
        .command(
            Request::Send {
                session: "pinned-reparent".into(),
                attachment: final_att.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": "final-try",
                    "method": "session/prompt",
                    "params": {"sessionId": "pinned-reparent", "delivery": "steer", "idempotencyKey": "k-reparent", "prompt": [{"type":"text","text":"once"}]}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    assert_eq!(actor.pending.len(), 1);
    assert!(child_rx.try_recv().is_err());

    // Meanwhile, two LIVE attachments submitting the same key still forward both to the child.
    let live2 = attach(&mut actor, 1000);
    actor
        .command(
            Request::Send {
                session: "pinned-reparent".into(),
                attachment: live2.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": "live-dup",
                    "method": "session/prompt",
                    "params": {"sessionId": "pinned-reparent", "delivery": "steer", "idempotencyKey": "k-reparent", "prompt": [{"type":"text","text":"once"}]}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    assert_eq!(actor.pending.len(), 2);
    let _forwarded_live_dup = child_rx
        .try_recv()
        .expect("non-orphaned duplicate key must still forward to child");

    // Child resolves the original serial -> reply arrives at final_att with id "final-try"!
    actor
        .output(json!({"jsonrpc":"2.0","id":child_serial,"result":{"messageId":"msg-reparented"}}));
    let final_events = &actor.attachments[&final_att].events;
    assert_eq!(final_events.back().unwrap().1["id"], "final-try");
    assert_eq!(
        final_events.back().unwrap().1["result"]["messageId"],
        "msg-reparented"
    );
}

#[tokio::test(start_paused = true)]
async fn pinned_reaper_drains_queued_poll_before_reaping_after_process_freeze() {
    let source = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'id' in req:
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
    let mut actor = pinned_actor("pinned-freeze", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-freeze", "configOptions": []}));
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

    let a1 = send_req(Request::Attach {
        session: "pinned-freeze".into(),
        replay: ReplayMode::None,
        replace: false,
        startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-freeze"}})),
        elicitation_form: true,
    })
    .await
    .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let a2 = send_req(Request::Attach {
        session: "pinned-freeze".into(),
        replay: ReplayMode::None,
        replace: false,
        startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-freeze"}})),
        elicitation_form: true,
    })
    .await
    .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();

    // Let Actor::run park on its deadline timer.
    tokio::task::yield_now().await;

    // Simulate a process freeze > LEASE, then queue a1's Poll BEFORE Actor::run wakes!
    tokio::time::advance(LEASE + Duration::from_secs(5)).await;
    let (tx1, rx1) = oneshot::channel();
    sender
        .try_send(Envelope {
            request: Request::Poll {
                session: "pinned-freeze".into(),
                attachment: a1.clone(),
                cursor: 0,
            },
            reply: tx1,
        })
        .unwrap();

    // a1's queued Poll MUST succeed (not be reaped before Actor::run sees it)!
    let a1_poll = rx1.await.unwrap();
    assert!(
        a1_poll.is_ok(),
        "queued Poll must refresh lease before reaping: {a1_poll:?}"
    );

    // Yield so Actor::run's timer arm runs and reaps a2 (which had no queued Poll).
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    let a2_err = send_req(Request::Poll {
        session: "pinned-freeze".into(),
        attachment: a2,
        cursor: 0,
    })
    .await
    .unwrap_err();
    assert_eq!(a2_err.2, "attachment_closed");

    // a1 is STILL alive!
    let a1_still_alive = send_req(Request::Poll {
        session: "pinned-freeze".into(),
        attachment: a1,
        cursor: 0,
    })
    .await;
    assert!(a1_still_alive.is_ok(), "{a1_still_alive:?}");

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
async fn pinned_detached_target_prevents_32601_decline_from_remaining_target() {
    let timeout = Duration::from_secs(10);
    let mut actor = pinned_actor("pinned-detach-32601", timeout);
    actor.session_result = Some(json!({"sessionId": "pinned-detach-32601", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(8);

    let attach = |actor: &mut Actor, id: u64| -> String {
        actor
            .command(
                Request::Attach {
                    session: "pinned-detach-32601".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":id,"method":"session/resume","params":{"sessionId":"pinned-detach-32601"}})),
                    elicitation_form: true,
                },
                &writes,
            )
            .unwrap()["attachment"]
            .as_str()
            .unwrap()
            .to_owned()
    };

    // Case 1: Dashboard c1 detaches mid-reload, then trigger c2 replies -32601 ->
    // request MUST stay pending so reloaded dashboard c3 can answer!
    let c1 = attach(&mut actor, 1);
    let c2 = attach(&mut actor, 2);
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-reload-32601",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-detach-32601", "mode": "form", "message": "confirm"}
            }))
            .is_none()
    );
    let relay1 = actor.client_requests.keys().next().unwrap().clone();

    // Dashboard detaches without answering.
    actor
        .command(
            Request::Detach {
                session: "pinned-detach-32601".into(),
                attachment: c1,
            },
            &writes,
        )
        .unwrap();
    // Remaining trigger client replies -32601 (does not implement elicitation).
    actor
        .command(
            Request::Send {
                session: "pinned-detach-32601".into(),
                attachment: c2.clone(),
                message: json!({"jsonrpc":"2.0","id":relay1,"error":{"code":-32601,"message":"Method not found"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    assert!(
        child_rx.try_recv().is_err(),
        "must NOT decline with -32601 when another target detached mid-request"
    );
    assert!(actor.client_requests.contains_key(&relay1));

    // Reloaded dashboard c3 attaches, receives the pending request, and answers!
    let c3 = attach(&mut actor, 3);
    assert_eq!(
        actor.attachments[&c3].events.back().unwrap().1["id"],
        relay1
    );
    actor
        .command(
            Request::Send {
                session: "pinned-detach-32601".into(),
                attachment: c3.clone(),
                message: json!({"jsonrpc":"2.0","id":relay1,"result":{"action":"accept","content":{"ok":"yes"}}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let answered = child_rx.try_recv().unwrap().message;
    assert_eq!(answered["id"], "ask-reload-32601");
    assert_eq!(answered["result"]["content"]["ok"], "yes");

    // Case 2: If no client reattaches before timeout, it expires with -32603 (not -32601).
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-reload-timeout",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-detach-32601", "mode": "form", "message": "confirm2"}
            }))
            .is_none()
    );
    let relay2 = actor.client_requests.keys().next().unwrap().clone();
    actor
        .command(
            Request::Detach {
                session: "pinned-detach-32601".into(),
                attachment: c3,
            },
            &writes,
        )
        .unwrap();
    actor
        .command(
            Request::Send {
                session: "pinned-detach-32601".into(),
                attachment: c2,
                message: json!({"jsonrpc":"2.0","id":relay2,"error":{"code":-32601,"message":"Method not found"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    assert!(child_rx.try_recv().is_err());
    tokio::time::advance(timeout).await;
    actor.flush_child_replies(&writes);
    let expired = child_rx.try_recv().unwrap().message;
    assert_eq!(expired["id"], "ask-reload-timeout");
    assert_eq!(expired["error"]["code"], -32603);
    assert_eq!(expired["error"]["message"], "Incoming transport closed");
}

#[test]
fn pinned_cancelled_orphan_is_not_reparented_and_forwards_fresh_retry() {
    let mut actor = pinned_actor("pinned-cancel-reparent", Duration::from_secs(60));
    actor.session_result =
        Some(json!({"sessionId": "pinned-cancel-reparent", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(1);

    let attach = |actor: &mut Actor, id: u64| -> String {
        actor
            .command(
                Request::Attach {
                    session: "pinned-cancel-reparent".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":id,"method":"session/resume","params":{"sessionId":"pinned-cancel-reparent"}})),
                    elicitation_form: true,
                },
                &writes,
            )
            .unwrap()["attachment"]
            .as_str()
            .unwrap()
            .to_owned()
    };

    // Case 1: Deliverer submits keyed steer, cancels while child stdin is full
    // (sets withdrawal_pending = true), then detaches. Retry MUST forward as a fresh attempt!
    let d1 = attach(&mut actor, 1);
    actor
        .command(
            Request::Send {
                session: "pinned-cancel-reparent".into(),
                attachment: d1.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": "p-1",
                    "method": "session/prompt",
                    "params": {"sessionId": "pinned-cancel-reparent", "delivery": "steer", "idempotencyKey": "k-cancelled-bp", "prompt": [{"type":"text","text":"v1"}]}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let orig_serial = child_rx.try_recv().unwrap().message["id"].as_u64().unwrap();
    // Saturate the single-slot writes channel so $/cancel_request sets withdrawal_pending = true.
    writes
        .try_send(ChildWrite {
            withdrawals: Vec::new(),
            message: json!({"blocker": true}),
            _charge: None,
        })
        .unwrap();
    actor
        .command(
            Request::Send {
                session: "pinned-cancel-reparent".into(),
                attachment: d1.clone(),
                message: json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"p-1"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    assert!(actor.pending[&orig_serial].withdrawal_pending);
    actor
        .command(
            Request::Detach {
                session: "pinned-cancel-reparent".into(),
                attachment: d1,
            },
            &writes,
        )
        .unwrap();
    // Free the writes slot; next retry must flush the withdrawal and forward a NEW attempt!
    let _blocker = child_rx.try_recv().unwrap();
    let d2 = attach(&mut actor, 2);
    // Keep 2 slots so enqueue_child_message can flush the withdrawal then send the fresh retry.
    let (writes2, mut child_rx2) = mpsc::channel(4);
    actor
        .command(
            Request::Send {
                session: "pinned-cancel-reparent".into(),
                attachment: d2.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": "p-2",
                    "method": "session/prompt",
                    "params": {"sessionId": "pinned-cancel-reparent", "delivery": "steer", "idempotencyKey": "k-cancelled-bp", "prompt": [{"type":"text","text":"v2"}]}
                }),
                charge: None,
            },
            &writes2,
        )
        .unwrap();
    let first_write = child_rx2.try_recv().unwrap().message;
    assert_eq!(first_write["method"], "$/cancel_request");
    assert_eq!(first_write["params"]["requestId"], orig_serial);
    let second_write = child_rx2.try_recv().unwrap().message;
    assert_eq!(second_write["method"], "session/prompt");
    let fresh_serial = second_write["id"].as_u64().unwrap();
    assert_ne!(fresh_serial, orig_serial);

    // Original cancelled reply (-32800) is dropped (orphaned) and does NOT fail d2!
    actor.output(json!({"jsonrpc":"2.0","id":orig_serial,"error":{"code":-32800,"message":"Request cancelled"}}));
    actor.output(json!({"jsonrpc":"2.0","id":fresh_serial,"result":{"messageId":"msg-fresh"}}));
    let d2_last = actor.attachments[&d2].events.back().unwrap().1.clone();
    assert_eq!(d2_last["id"], "p-2");
    assert_eq!(d2_last["result"]["messageId"], "msg-fresh");

    // Case 2: Cancel succeeds immediately into child stdin, deliverer detaches before -32800
    // arrives -> retry still MUST forward as a fresh attempt (not re-parent onto cancelled orphan)!
    let d3 = attach(&mut actor, 3);
    actor
        .command(
            Request::Send {
                session: "pinned-cancel-reparent".into(),
                attachment: d3.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": "p-3",
                    "method": "session/prompt",
                    "params": {"sessionId": "pinned-cancel-reparent", "delivery": "steer", "idempotencyKey": "k-cancelled-imm", "prompt": [{"type":"text","text":"v1"}]}
                }),
                charge: None,
            },
            &writes2,
        )
        .unwrap();
    let imm_serial = child_rx2.try_recv().unwrap().message["id"]
        .as_u64()
        .unwrap();
    actor
        .command(
            Request::Send {
                session: "pinned-cancel-reparent".into(),
                attachment: d3.clone(),
                message: json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":"p-3"}}),
                charge: None,
            },
            &writes2,
        )
        .unwrap();
    let cancel_msg = child_rx2.try_recv().unwrap().message;
    assert_eq!(cancel_msg["method"], "$/cancel_request");
    actor
        .command(
            Request::Detach {
                session: "pinned-cancel-reparent".into(),
                attachment: d3,
            },
            &writes2,
        )
        .unwrap();
    let d4 = attach(&mut actor, 4);
    actor
        .command(
            Request::Send {
                session: "pinned-cancel-reparent".into(),
                attachment: d4.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": "p-4",
                    "method": "session/prompt",
                    "params": {"sessionId": "pinned-cancel-reparent", "delivery": "steer", "idempotencyKey": "k-cancelled-imm", "prompt": [{"type":"text","text":"v2"}]}
                }),
                charge: None,
            },
            &writes2,
        )
        .unwrap();
    let fresh_imm = child_rx2.try_recv().unwrap().message;
    assert_eq!(fresh_imm["method"], "session/prompt");
    assert_ne!(fresh_imm["id"].as_u64().unwrap(), imm_serial);
}

#[test]
fn pinned_start_replay_succeeds_on_exact_full_complete_journal_with_pending_relay() {
    let (writes, mut child_rx) = mpsc::channel(8);

    // 1. Event-count full complete journal (exactly MAX_QUEUE - 3 events, replay_complete == true)
    //    + pending relayed request -> ReplayMode::Start MUST succeed and deliver both full history
    //    AND the relayed request!
    let mut actor = pinned_actor("pinned-start-count", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-start-count", "configOptions": []}));
    let c1 = actor
        .command(
            Request::Attach {
                session: "pinned-start-count".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-start-count"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    for i in 0..(MAX_QUEUE - 3) {
        actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "pinned-start-count", "update": {"sessionUpdate": "notice", "message": format!("m-{i}")}}
        }));
        if i % 64 == 0 {
            let cur = actor.attachments[&c1].next;
            let _ = actor.command(
                Request::Poll {
                    session: "pinned-start-count".into(),
                    attachment: c1.clone(),
                    cursor: cur,
                },
                &writes,
            );
        }
    }
    assert!(actor.replay_complete);
    assert_eq!(actor.journal.len(), MAX_QUEUE - 3);
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-start-count",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-start-count", "mode": "form", "message": "confirm"}
            }))
            .is_none()
    );
    let relay_id = actor.client_requests.keys().next().unwrap().clone();

    let c2 = actor
        .command(
            Request::Attach {
                session: "pinned-start-count".into(),
                replay: ReplayMode::Start,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-start-count","replayFrom":{"type":"start"}}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let c2_att = &actor.attachments[&c2];
    // Full journal (MAX_QUEUE - 3) + 2 snapshots + 1 startup result + 1 pending relay = MAX_QUEUE + 1.
    assert_eq!(c2_att.events.len(), MAX_QUEUE + 1);
    assert_eq!(c2_att.events[0].1["params"]["update"]["message"], "m-0");
    assert_eq!(c2_att.events.back().unwrap().1["id"], relay_id);
    assert!(actor.client_requests[&relay_id].targets.contains(&c2));
    // Joiner can answer the pending relayed request!
    actor
        .command(
            Request::Send {
                session: "pinned-start-count".into(),
                attachment: c2,
                message: json!({"jsonrpc":"2.0","id":relay_id,"result":{"action":"accept","content":{"ok":true}}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    assert_eq!(
        child_rx.try_recv().unwrap().message["id"],
        "ask-start-count"
    );

    // One more event evicts m-0 so history itself is incomplete -> ReplayMode::Start fails!
    actor.output(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {"sessionId": "pinned-start-count", "update": {"sessionUpdate": "notice", "message": "evict-first"}}
    }));
    assert!(!actor.replay_complete);
    let err = actor
        .command(
            Request::Attach {
                session: "pinned-start-count".into(),
                replay: ReplayMode::Start,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":3,"method":"session/resume","params":{"sessionId":"pinned-start-count","replayFrom":{"type":"start"}}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(err.2, "replay_unavailable");

    // 2. Byte-bound full complete journal (journal + snapshots + result fits MAX_REPLAY,
    //    but adding a large pending relay exceeds MAX_REPLAY) -> ReplayMode::Start MUST succeed!
    let mut byte_actor = pinned_actor("pinned-start-bytes", Duration::from_secs(60));
    byte_actor.session_result =
        Some(json!({"sessionId": "pinned-start-bytes", "configOptions": []}));
    let b1 = byte_actor
        .command(
            Request::Attach {
                session: "pinned-start-bytes".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-start-bytes"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    // Fill ~8 MiB - 8 KiB (complete, no eviction, history+snapshots+result fits MAX_REPLAY).
    let chunk_pad = "s".repeat(512 * 1024 - 1024);
    for i in 0..16 {
        byte_actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "pinned-start-bytes", "update": {"sessionUpdate": "notice", "message": format!("{i}:{chunk_pad}")}}
        }));
        let cur = byte_actor.attachments[&b1].next;
        let _ = byte_actor.command(
            Request::Poll {
                session: "pinned-start-bytes".into(),
                attachment: b1.clone(),
                cursor: cur,
            },
            &writes,
        );
    }
    assert!(byte_actor.replay_complete);
    assert!(byte_actor.journal_bytes > MAX_REPLAY - 32 * 1024);
    let large_prompt = "r".repeat(128 * 1024);
    assert!(
        byte_actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-start-bytes",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-start-bytes", "mode": "form", "message": large_prompt}
            }))
            .is_none()
    );
    let byte_relay_id = byte_actor.client_requests.keys().next().unwrap().clone();
    let b2 = byte_actor
        .command(
            Request::Attach {
                session: "pinned-start-bytes".into(),
                replay: ReplayMode::Start,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-start-bytes","replayFrom":{"type":"start"}}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let b2_att = &byte_actor.attachments[&b2];
    assert_eq!(b2_att.events.len(), 16 + 3 + 1);
    assert_eq!(b2_att.events.back().unwrap().1["id"], byte_relay_id);
}

#[tokio::test]
async fn default_mode_relays_ask_user_survives_controller_replace_timeout_and_child_crash() {
    let harness = PinnedHarness::default_mode(Duration::from_secs(60)).await;
    let source = r#"
import sys, json, os
prompt_req = None
expected_ask = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        if expected_ask and req['id'] == expected_ask and prompt_req:
            emit({'jsonrpc':'2.0','id':prompt_req['id'],'result':{'reply': req.get('result'), 'error': req.get('error')}})
            prompt_req = None
            expected_ask = None
        continue
    m = req['method']
    if m == 'initialize':
        assert req['params']['capabilities'] == {'elicitation': {'form': {}}}, req
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':sys.argv[1],'configOptions':[]}})
    elif m == 'session/prompt':
        text = req['params']['prompt'][0]['text']
        prompt_req = req
        expected_ask = f'ask-{text}'
        emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':sys.argv[1],'update':{'sessionUpdate':'state_update','state':'running'}}})
        emit({
            'jsonrpc':'2.0',
            'id':expected_ask,
            'method':'elicitation/create',
            'params':{'sessionId':sys.argv[1],'mode':'form','message':text}
        })
    elif m == 'kit/session/status':
        os._exit(1)
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness
        .child_source("def-relay", source, &["def-relay".into()])
        .await;

    // 1. Controller 1 declares elicitation.form, receives elicitation/create, answers it.
    let c1 = harness
        .connect_with_capabilities("ctrl-1", json!({"elicitation": {"form": {}}}))
        .await;
    let mut s1 = c1.open_session_stream("def-relay").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"def-relay"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 1).await;

    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":"p1","method":"session/prompt","params":{"sessionId":"def-relay","prompt":[{"type":"text","text":"direct"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let q1 = s1
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let relay1 = q1["id"].as_str().unwrap().to_owned();
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":relay1,"result":{"action":"accept","content":{"ans":"from-c1"}}}))
            .await,
        StatusCode::ACCEPTED
    );
    let done1 = s1.next_matching(|e| e["id"] == "p1").await;
    assert_eq!(done1["result"]["reply"]["content"]["ans"], "from-c1");

    // 2. Controller 1 triggers ask-replace, then Controller 2 replaces Controller 1 mid-request.
    //    Pending request survives replacement, is re-offered to Controller 2, and Controller 2 answers it!
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":"p2","method":"session/prompt","params":{"sessionId":"def-relay","prompt":[{"type":"text","text":"replace"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let q2 = s1
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let relay2 = q2["id"].as_str().unwrap().to_owned();

    let mut c2 = harness
        .connect_with_capabilities("ctrl-2", json!({"elicitation": {"form": {}}}))
        .await;
    let mut s2 = c2.open_session_stream("def-relay").await;
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"def-relay"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s2.next_matching(|e| e["id"] == 2).await;
    let reoffered = s2
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    assert_eq!(reoffered["id"], relay2);
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":relay2,"result":{"action":"accept","content":{"ans":"from-c2"}}}))
            .await,
        StatusCode::ACCEPTED
    );

    // 3. Child crash with pending relayed request cancels it via $/cancel_request in default mode!
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":"p4","method":"session/prompt","params":{"sessionId":"def-relay","prompt":[{"type":"text","text":"crash"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let q4 = s2
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let relay4 = q4["id"].as_str().unwrap().to_owned();
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":"crash","method":"kit/session/status","params":{"sessionId":"def-relay"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let cancel4 = c2
        .conn_stream
        .next_matching(|e| e["method"] == "$/cancel_request")
        .await;
    assert_eq!(cancel4["params"]["requestId"], relay4);

    let _ = c1.delete().await;
    let _ = c2.delete().await;

    // 4. Separate short-timeout default-mode gateway: unanswered ask expires via --client-request-timeout!
    let timeout_harness = PinnedHarness::default_mode(Duration::from_millis(250)).await;
    timeout_harness
        .child_source("def-timeout", source, &["def-timeout".into()])
        .await;
    let mut ct = timeout_harness
        .connect_with_capabilities("ctrl-t", json!({"elicitation": {"form": {}}}))
        .await;
    let mut st = ct.open_session_stream("def-timeout").await;
    assert_eq!(
        ct.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"def-timeout"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = st.next_matching(|e| e["id"] == 1).await;
    assert_eq!(
        ct.post(json!({"jsonrpc":"2.0","id":"p3","method":"session/prompt","params":{"sessionId":"def-timeout","prompt":[{"type":"text","text":"timeout"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let q3 = st
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let relay3 = q3["id"].as_str().unwrap().to_owned();
    let done3 = st.next_matching(|e| e["id"] == "p3").await;
    assert_eq!(done3["result"]["error"]["code"], -32603);
    assert_eq!(
        done3["result"]["error"]["message"],
        "Incoming transport closed"
    );
    let cancel3 = ct
        .conn_stream
        .next_matching(|e| e["method"] == "$/cancel_request")
        .await;
    assert_eq!(cancel3["params"]["requestId"], relay3);
    let _ = ct.delete().await;
}

#[test]
fn default_mode_replay_cursors_current_turn_truncation_kit_message_and_full_start_with_relay() {
    let mut actor = default_actor("def-replay", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "def-replay", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(8);

    // Attach initial controller so updates & relays have a live target.
    let _c1 = actor
        .command(
            Request::Attach {
                session: "def-replay".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"def-replay"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();

    // Turn 1 (completed).
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"def-replay","update":{"sessionUpdate":"state_update","state":"running"}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"def-replay","update":{"sessionUpdate":"user_message","messageId":"u-1","content":[{"type":"text","text":"turn 1"}]}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"def-replay","update":{"sessionUpdate":"agent_message","messageId":"a-1","content":[{"type":"text","text":"answer 1"}]}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"def-replay","update":{"sessionUpdate":"state_update","state":"idle"}}}));

    // Turn 2 (mid-turn).
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"def-replay","update":{"sessionUpdate":"state_update","state":"running"}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"def-replay","update":{"sessionUpdate":"user_message","messageId":"u-2","content":[{"type":"text","text":"turn 2"}]}}}));
    actor.output(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"def-replay","update":{"sessionUpdate":"agent_message_chunk","content":[{"type":"text","text":"turn 2 partial"}]}}}));

    // 1. `_kit_current_turn` in default mode replays Turn 2 only.
    let _c2 = actor
        .command(
            Request::Attach {
                session: "def-replay".into(),
                replay: ReplayMode::CurrentTurn,
                replace: true,
                startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"def-replay","replayFrom":{"type":"_kit_current_turn"}}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap();
    let events_turn: Vec<Value> = actor
        .attachments
        .values()
        .next()
        .unwrap()
        .events
        .iter()
        .map(|(_, m)| (**m).clone())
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
    assert!(
        events_turn.last().unwrap()["result"]["_meta"]["kit/gateway"]
            .get("replayTruncated")
            .is_none()
    );

    // 2. `_kit_message` in default mode replays inclusively from u-1 and rejects unknown with -32602.
    let c3 = actor
        .command(
            Request::Attach {
                session: "def-replay".into(),
                replay: ReplayMode::Message {
                    message_id: "u-1".into(),
                },
                replace: true,
                startup: Some(json!({"jsonrpc":"2.0","id":3,"method":"session/resume","params":{"sessionId":"def-replay","replayFrom":{"type":"_kit_message","sessionId":"def-replay","messageId":"u-1"}}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let events_msg: Vec<Value> = actor
        .sole_attachment()
        .events
        .iter()
        .map(|(_, m)| (**m).clone())
        .collect();
    assert_eq!(events_msg[0]["params"]["update"]["messageId"], "u-1");
    assert!(
        events_msg
            .iter()
            .any(|e| e["params"]["update"]["messageId"] == "u-2")
    );

    let bad_cursor = actor
        .command(
            Request::Attach {
                session: "def-replay".into(),
                replay: ReplayMode::Message {
                    message_id: "nope".into(),
                },
                replace: true,
                startup: Some(json!({"jsonrpc":"2.0","id":4,"method":"session/resume","params":{"sessionId":"def-replay"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(bad_cursor.jsonrpc_code(), -32602);
    // Failed cursor preserves current controller!
    assert_eq!(actor.sole_attachment().id, c3);

    // 3. Exact full complete journal + pending relayed request succeeds with ReplayMode::Start in default mode!
    let mut full_actor = default_actor("def-full-start", Duration::from_secs(60));
    full_actor.session_result = Some(json!({"sessionId": "def-full-start", "configOptions": []}));
    let fc1 = full_actor
        .command(
            Request::Attach {
                session: "def-full-start".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"def-full-start"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    for i in 0..(MAX_QUEUE - 3) {
        full_actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "def-full-start", "update": {"sessionUpdate": "notice", "message": format!("d-{i}")}}
        }));
        if i % 64 == 0 {
            let cur = full_actor.sole_attachment().next;
            let _ = full_actor.command(
                Request::Poll {
                    session: "def-full-start".into(),
                    attachment: fc1.clone(),
                    cursor: cur,
                },
                &writes,
            );
        }
    }
    assert!(full_actor.replay_complete);
    assert!(
        full_actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-def-full",
                "method": "elicitation/create",
                "params": {"sessionId": "def-full-start", "mode": "form", "message": "ok?"}
            }))
            .is_none()
    );
    let relay_id = full_actor.client_requests.keys().next().unwrap().clone();
    let fc2 = full_actor
        .command(
            Request::Attach {
                session: "def-full-start".into(),
                replay: ReplayMode::Start,
                replace: true,
                startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"def-full-start","replayFrom":{"type":"start"}}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(full_actor.sole_attachment().events.len(), MAX_QUEUE + 1);
    assert_eq!(
        full_actor
            .attachments
            .values()
            .next()
            .unwrap()
            .events
            .back()
            .unwrap()
            .1["id"],
        relay_id
    );
    full_actor
        .command(
            Request::Send {
                session: "def-full-start".into(),
                attachment: fc2,
                message: json!({"jsonrpc":"2.0","id":relay_id,"result":{"action":"accept","content":{"ok":true}}}),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    assert_eq!(child_rx.try_recv().unwrap().message["id"], "ask-def-full");

    // 4. `_kit_current_turn` truncation on evicted turn start in default mode sets replayTruncated = true!
    let big = "x".repeat(MAX_HTTP_FRAME / 2);
    for i in 0..22 {
        actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "def-replay", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": format!("c-{i}:{big}")}}}
        }));
    }
    actor.output(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {"sessionId": "def-replay", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "def-tail"}}}
    }));
    let _c4 = actor
        .command(
            Request::Attach {
                session: "def-replay".into(),
                replay: ReplayMode::CurrentTurn,
                replace: true,
                startup: Some(json!({"jsonrpc":"2.0","id":5,"method":"session/resume","params":{"sessionId":"def-replay"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap();
    let trunc_events: Vec<Value> = actor
        .attachments
        .values()
        .next()
        .unwrap()
        .events
        .iter()
        .map(|(_, m)| (**m).clone())
        .collect();
    assert!(
        trunc_events
            .iter()
            .any(|e| e["params"]["update"]["content"]["text"] == "def-tail")
    );
    assert_eq!(
        trunc_events.last().unwrap()["result"]["_meta"]["kit/gateway"]["replayTruncated"],
        true
    );
}

#[tokio::test]
async fn default_and_pinned_mode_kit_subagent_steer_passthrough() {
    let source = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':sys.argv[1],'configOptions':[]}})
    elif m == 'kit/subagent/steer':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'receipt':{'subagent':req['params']['id'],'gen':req['params']['generation'],'text':req['params']['prompt']}}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;

    for (is_pinned, sid) in [(false, "def-steer"), (true, "pin-steer")] {
        let harness = if is_pinned {
            PinnedHarness::new(sid, Duration::from_secs(60)).await
        } else {
            PinnedHarness::default_mode(Duration::from_secs(60)).await
        };
        harness.child_source(sid, source, &[sid.into()]).await;
        let mut c = harness.connect("steerer").await;
        assert!(
            c.init_body["result"]["capabilities"]["_meta"]
                .get("kit/subagent/steer")
                .is_some()
        );
        let mut s = c.open_session_stream(sid).await;
        assert_eq!(
            c.post(
                json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":sid}})
            )
            .await,
            StatusCode::ACCEPTED
        );
        let _ = s.next_matching(|e| e["id"] == 1).await;

        assert_eq!(
            c.post(json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "kit/subagent/steer",
                "params": {"session_id": sid, "id": "sub-1", "generation": 3, "prompt": "pivot"}
            }))
            .await,
            StatusCode::ACCEPTED
        );
        let steered = c.conn_stream.next_matching(|e| e["id"] == 2).await;
        assert_eq!(steered["result"]["receipt"]["subagent"], "sub-1");
        assert_eq!(steered["result"]["receipt"]["gen"], 3);
        assert_eq!(steered["result"]["receipt"]["text"], "pivot");

        // Foreign / unattached session_id is rejected.
        assert_eq!(
            c.post(json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "kit/subagent/steer",
                "params": {"session_id": "other-session", "id": "sub-1", "generation": 1, "prompt": "no"}
            }))
            .await,
            StatusCode::ACCEPTED
        );
        let rejected = c.conn_stream.next_matching(|e| e["id"] == 3).await;
        assert!(rejected.get("error").is_some(), "{rejected}");

        let _ = c.delete().await;
    }
}

#[test]
fn pinned_keyed_cancellation_invalidates_detached_sibling_from_reparenting() {
    let mut actor = pinned_actor("pinned-sib", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-sib", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(16);

    let attach = |actor: &mut Actor, id: u64| {
        actor
            .command(
                Request::Attach {
                    session: "pinned-sib".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":id,"method":"session/resume","params":{"sessionId":"pinned-sib"}})),
                    elicitation_form: true,
                },
                &writes,
            )
            .unwrap()["attachment"]
            .as_str()
            .unwrap()
            .to_owned()
    };

    let a = attach(&mut actor, 1);
    let b = attach(&mut actor, 2);
    let c = attach(&mut actor, 3);

    // Attachment a and b both submit held prompts with the same idempotencyKey.
    actor
        .command(
            Request::Send {
                session: "pinned-sib".into(),
                attachment: a.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": "a-p",
                    "method": "session/prompt",
                    "params": {"sessionId": "pinned-sib", "delivery": "steer", "idempotencyKey": "k-sib", "prompt": [{"type":"text","text":"hi"}]}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let orig_child_id = child_rx.try_recv().unwrap().message["id"].as_u64().unwrap();

    actor
        .command(
            Request::Send {
                session: "pinned-sib".into(),
                attachment: b.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": "b-p",
                    "method": "session/prompt",
                    "params": {"sessionId": "pinned-sib", "delivery": "steer", "idempotencyKey": "k-sib", "prompt": [{"type":"text","text":"hi"}]}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let sib_child_id = child_rx.try_recv().unwrap().message["id"].as_u64().unwrap();
    assert_ne!(orig_child_id, sib_child_id);

    // Attachment a detaches, leaving orig_child_id orphaned.
    actor
        .command(
            Request::Detach {
                session: "pinned-sib".into(),
                attachment: a,
            },
            &writes,
        )
        .unwrap();
    assert!(actor.pending[&orig_child_id].orphaned);

    // Attachment b explicitly cancels its sibling attempt -> child gets cancel ONLY for sib_child_id,
    // and BOTH attempts lose their idempotencyKey so neither can be re-parented.
    actor
        .command(
            Request::Send {
                session: "pinned-sib".into(),
                attachment: b,
                message: json!({
                    "jsonrpc": "2.0",
                    "method": "$/cancel_request",
                    "params": {"requestId": "b-p"}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let cancel_msg = child_rx.try_recv().unwrap().message;
    assert_eq!(cancel_msg["method"], "$/cancel_request");
    assert_eq!(cancel_msg["params"]["requestId"], sib_child_id);
    assert!(child_rx.try_recv().is_err());

    // Attachment c retries with the same key BEFORE child replies -> MUST forward a fresh prompt,
    // NOT re-parent onto a's doomed orphan!
    actor
        .command(
            Request::Send {
                session: "pinned-sib".into(),
                attachment: c,
                message: json!({
                    "jsonrpc": "2.0",
                    "id": "c-p",
                    "method": "session/prompt",
                    "params": {"sessionId": "pinned-sib", "delivery": "steer", "idempotencyKey": "k-sib", "prompt": [{"type":"text","text":"hi"}]}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let fresh_child_id = child_rx.try_recv().unwrap().message["id"].as_u64().unwrap();
    assert_ne!(fresh_child_id, orig_child_id);
    assert_ne!(fresh_child_id, sib_child_id);
}

#[tokio::test(start_paused = true)]
async fn relay_expiration_is_terminal_even_when_child_writer_is_full() {
    for is_pinned in [true, false] {
        let timeout = Duration::from_secs(5);
        let mut actor = if is_pinned {
            pinned_actor("exp-full", timeout)
        } else {
            default_actor("exp-full", timeout)
        };
        actor.session_result = Some(json!({"sessionId": "exp-full", "configOptions": []}));
        let (writes, mut child_rx) = mpsc::channel(1);

        let a1 = actor
            .command(
                Request::Attach {
                    session: "exp-full".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"exp-full"}})),
                    elicitation_form: true,
                },
                &writes,
            )
            .unwrap()["attachment"]
            .as_str()
            .unwrap()
            .to_owned();

        // Start a relayed elicitation/create request.
        assert!(
            actor
                .output(json!({
                    "jsonrpc": "2.0",
                    "id": "ask-exp",
                    "method": "elicitation/create",
                    "params": {"sessionId": "exp-full", "mode": "form", "message": "decide"}
                }))
                .is_none()
        );
        let relay_id = actor.client_requests.keys().next().unwrap().clone();

        // Saturate the 1-slot child writer channel so timeout reply cannot be written yet.
        writes
            .try_send(ChildWrite {
                withdrawals: Vec::new(),
                message: json!({"jsonrpc": "2.0", "method": "dummy"}),
                _charge: None,
            })
            .unwrap();
        assert!(writes.try_reserve().is_err());

        // Advance past the relay deadline while writer is still full.
        tokio::time::advance(timeout + Duration::from_millis(1)).await;

        // A late valid answer arriving after deadline MUST NOT override expiration!
        actor
            .command(
                Request::Send {
                    session: "exp-full".into(),
                    attachment: a1.clone(),
                    message: json!({
                        "jsonrpc": "2.0",
                        "id": relay_id,
                        "result": {"action": "accept", "content": {"ok": true}}
                    }),
                    charge: None,
                },
                &writes,
            )
            .unwrap();

        // Existing target received $/cancel_request when deadline settled.
        let a1_events: Vec<Value> = actor
            .active_attachment(&a1)
            .unwrap()
            .events
            .iter()
            .map(|(_, m)| (**m).clone())
            .collect();
        assert!(
            a1_events
                .iter()
                .any(|e| e["method"] == "$/cancel_request" && e["params"]["requestId"] == relay_id),
            "expected cancel on target for is_pinned={is_pinned}: {a1_events:?}"
        );

        // Late joiner attaching while writer is still full MUST NOT receive the expired relay.
        let a2 = actor
            .command(
                Request::Attach {
                    session: "exp-full".into(),
                    replay: ReplayMode::None,
                    replace: !is_pinned,
                    startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"exp-full"}})),
                    elicitation_form: true,
                },
                &writes,
            )
            .unwrap()["attachment"]
            .as_str()
            .unwrap()
            .to_owned();
        let a2_events: Vec<Value> = actor
            .active_attachment(&a2)
            .unwrap()
            .events
            .iter()
            .map(|(_, m)| (**m).clone())
            .collect();
        assert!(
            !a2_events
                .iter()
                .any(|e| e["method"] == "elicitation/create"),
            "late joiner must not see expired relay (is_pinned={is_pinned}): {a2_events:?}"
        );

        // Free the blocked writer and flush -> child receives -32603 timeout, NEVER the late accept!
        let _ = child_rx.try_recv().unwrap();
        assert_eq!(actor.pending_child_replies.len(), 1);
        actor.flush_child_replies(&writes);
        let reply = child_rx.try_recv().unwrap().message;
        assert_eq!(reply["id"], "ask-exp");
        assert_eq!(reply["error"]["code"], -32603);
        assert_eq!(reply["error"]["message"], "Incoming transport closed");
    }
}

#[tokio::test]
async fn relay_rejection_under_saturated_child_writer_does_not_stop_child_and_preserves_order() {
    use tokio::io::AsyncWriteExt;

    let gate = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gate_port = gate.local_addr().unwrap().port();
    let harness = PinnedHarness::new("pinned-sat", Duration::from_secs(60)).await;
    // Fake child initializes, opens session, then on trigger emits 66 elicitation/create
    // requests (64 fill client_requests, 2 trigger immediate -32603 rejections) while NOT
    // reading stdin until the test opens the gate (so the 16-slot writes channel is full!).
    let source = r#"
import sys, json, socket
def emit(v): print(json.dumps(v), flush=True)
gate_port = int(sys.argv[1])
triggered = False
for line in sys.stdin:
    req = json.loads(line)
    m = req.get('method')
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-sat','configOptions':[]}})
    elif m == 'kit/session/status' and not triggered:
        triggered = True
        # Stop reading stdin until gate releases so gateway's 16-slot writes queue fills up!
        # Wait for the test to fill the writes channel first, then emit 66 relays.
        with socket.create_connection(('127.0.0.1', gate_port)) as sock:
            assert sock.recv(1) == b'E'
            for i in range(66):
                emit({
                    'jsonrpc':'2.0',
                    'id':f'cap-{i}',
                    'method':'elicitation/create',
                    'params':{'sessionId':'pinned-sat','mode':'form','message':f'q-{i}'}
                })
            # Keep stdin unread until test releases us to drain and report rejections!
            assert sock.recv(1) == b'R'
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'settled':True}})
        # Now collect the two deferred cap-rejection replies and report them on next status call.
        rejections = []
        for line2 in sys.stdin:
            r2 = json.loads(line2)
            if 'method' not in r2 and isinstance(r2.get('id'), str) and r2['id'].startswith('cap-'):
                rejections.append((r2['id'], r2.get('error', {}).get('code')))
                if len(rejections) == 2:
                    emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'pinned-sat','update':{'sessionUpdate':'agent_message_chunk','content':{'type':'text','text':'rejections-ready'}}}})
            elif r2.get('method') == 'kit/session/status':
                emit({'jsonrpc':'2.0','id':r2['id'],'result':{'rejections':rejections}})
            elif 'id' in r2:
                emit({'jsonrpc':'2.0','id':r2['id'],'result':{}})
        break
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness
        .child_source("pinned-sat", source, &[gate_port.to_string()])
        .await;

    let c1 = harness
        .connect_with_capabilities("observer", json!({"elicitation": {"form": {}}}))
        .await;
    let mut s1 = c1.open_session_stream("pinned-sat").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-sat"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 1).await;

    // Trigger child to pause reading stdin at the gate.
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":100,"method":"kit/session/status","params":{"sessionId":"pinned-sat"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let (mut sock, _) = tokio::time::timeout(Duration::from_secs(5), gate.accept())
        .await
        .unwrap()
        .unwrap();

    // Saturate the 16-slot child writer channel directly through the actor mailbox
    // so HTTP connection frame limits never interfere:
    // 1) Prompt 0 (256 KiB > OS pipe buffer) is popped by the writer task and blocks inside write_all.
    // 2) Prompts 1..=16 fill all 16 slots of `writes` so `try_send` returns Full!
    let entry = harness
        .gateway
        .sessions
        .lock()
        .await
        .get("pinned-sat")
        .cloned()
        .unwrap();
    let actor_try_call = |request: Request| {
        let sender = entry.sender.clone();
        async move {
            let (reply, rx) = oneshot::channel();
            sender.send(Envelope { request, reply }).await.unwrap();
            rx.await.unwrap()
        }
    };
    let actor_call = |request: Request| {
        let fut = actor_try_call(request);
        async move { fut.await.unwrap() }
    };
    let filler = actor_call(Request::Attach {
        session: "pinned-sat".into(),
        replay: ReplayMode::None,
        replace: false,
        startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-sat"}})),
        elicitation_form: true,
    })
    .await["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    // Deterministically saturate the 16-slot `writes` channel without a fixed sleep:
    // 1) Prompt 0 (512 KiB, well above the OS pipe buffer while child is parked at `gate`)
    //    is enqueued first.
    // 2) Enqueueing prompts 1..=16 (17 accepted messages total for a 16-slot channel)
    //    cannot complete until the writer task has popped prompt 0 and blocked inside
    //    `write_all`. If prompt 16 momentarily sees `unavailable` before the writer pops
    //    prompt 0, yield and retry until all 16 slots are filled.
    // 3) Probe prompt 17 MUST fail with `unavailable`, proving `writes` is full.
    let big = "p".repeat(512 * 1024);
    let _ = actor_call(Request::Send {
        session: "pinned-sat".into(),
        attachment: filler.clone(),
        message: json!({
            "jsonrpc": "2.0",
            "id": 200,
            "method": "session/prompt",
            "params": {"sessionId": "pinned-sat", "delivery": "queue", "prompt": [{"type": "text", "text": big}]}
        }),
        charge: None,
    })
    .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        for i in 1..=16 {
            loop {
                match actor_try_call(Request::Send {
                    session: "pinned-sat".into(),
                    attachment: filler.clone(),
                    message: json!({
                        "jsonrpc": "2.0",
                        "id": 200 + i,
                        "method": "session/prompt",
                        "params": {"sessionId": "pinned-sat", "delivery": "queue", "prompt": [{"type": "text", "text": format!("fill-{i}")}]}
                    }),
                    charge: None,
                })
                .await
                {
                    Ok(_) => break,
                    Err(err) if err.0 == StatusCode::SERVICE_UNAVAILABLE => {
                        tokio::task::yield_now().await;
                    }
                    Err(err) => panic!("unexpected filler send error: {err:?}"),
                }
            }
        }
    })
    .await
    .expect("writer task should pop prompt 0 and allow all 16 channel slots to fill");
    let full = actor_try_call(Request::Send {
        session: "pinned-sat".into(),
        attachment: filler.clone(),
        message: json!({
            "jsonrpc": "2.0",
            "id": 217,
            "method": "session/prompt",
            "params": {"sessionId": "pinned-sat", "delivery": "queue", "prompt": [{"type": "text", "text": "probe-full"}]}
        }),
        charge: None,
    })
    .await
    .expect_err("17th queued prompt must fail when writes channel is saturated");
    assert_eq!(full.0, StatusCode::SERVICE_UNAVAILABLE);
    let _ = actor_call(Request::Detach {
        session: "pinned-sat".into(),
        attachment: filler,
    })
    .await;

    // Tell child to emit 66 elicitation/create requests while writes is FULL -> 64 accepted,
    // cap-64 & cap-65 produce immediate -32603 rejections that MUST defer instead of killing child!
    sock.write_all(b"E").await.unwrap();
    // Wait for the 64th relayed request to arrive on s1, ensuring cap-64 and cap-65 were processed too.
    let _ = s1
        .next_matching(|e| e["method"] == "elicitation/create" && e["params"]["message"] == "q-63")
        .await;

    // Release child stdin so writer drains; child MUST still be alive and receive cap-64, cap-65 in order!
    sock.write_all(b"R").await.unwrap();
    let trigger_done = s1.next_matching(|e| e["id"] == 100).await;
    assert_eq!(trigger_done["result"]["settled"], true);
    let _ = s1
        .next_matching(|e| {
            e["method"] == "session/update"
                && e["params"]["update"]["content"]["text"] == "rejections-ready"
        })
        .await;

    // Ask the still-living child for the rejections it received (after draining the queued prompts).
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":999,"method":"kit/session/status","params":{"sessionId":"pinned-sat"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let report = s1.next_matching(|e| e["id"] == 999).await;
    assert_eq!(
        report["result"]["rejections"],
        json!([["cap-64", -32603], ["cap-65", -32603]])
    );

    let _ = c1.delete().await;
}

#[test]
fn relay_validates_permission_and_elicitation_answers_before_cancelling_others() {
    let mut actor = pinned_actor("pinned-val", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "pinned-val", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(8);

    let attach = |actor: &mut Actor, id: u64| {
        actor
            .command(
                Request::Attach {
                    session: "pinned-val".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":id,"method":"session/resume","params":{"sessionId":"pinned-val"}})),
                    elicitation_form: true,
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

    // 1. Permission request with offered options: each invalid outcome drops that sender
    //    without resolving or cancelling c2; c2 can still answer validly.
    for (idx, bad_result) in [
        json!({"outcome": {}}),
        json!({"outcome": {"outcome": "selected"}}),
        json!({"outcome": {"outcome": "selected", "optionId": "not_offered"}}),
        json!({"outcome": {"outcome": "selected", "optionId": ""}}),
        json!({"outcome": {"outcome": ""}}),
    ]
    .into_iter()
    .enumerate()
    {
        let bad_att = attach(&mut actor, 100 + idx as u64);
        assert!(
            actor
                .output(json!({
                    "jsonrpc": "2.0",
                    "id": format!("perm-{idx}"),
                    "method": "session/request_permission",
                    "params": {
                        "sessionId": "pinned-val",
                        "toolCall": {"toolCallId": "tc-1"},
                        "options": [
                            {"optionId": "allow_once", "name": "Allow", "kind": "allow_once"},
                            {"optionId": "reject_once", "name": "Reject", "kind": "reject_once"}
                        ]
                    }
                }))
                .is_none()
        );
        let perm_relay = actor.client_requests.keys().next().unwrap().clone();
        let err = actor
            .command(
                Request::Send {
                    session: "pinned-val".into(),
                    attachment: bad_att.clone(),
                    message: json!({"jsonrpc": "2.0", "id": perm_relay, "result": bad_result}),
                    charge: None,
                },
                &writes,
            )
            .unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST, "{bad_result}");
        assert!(child_rx.try_recv().is_err(), "{bad_result}");
        assert!(actor.client_requests.contains_key(&perm_relay));
        assert!(
            !actor.client_requests[&perm_relay]
                .targets
                .contains(&bad_att)
        );
        assert!(actor.client_requests[&perm_relay].targets.contains(&c2));

        // Valid offered optionId from c2 wins and cancels c1 (not bad_att, already dropped).
        actor
            .command(
                Request::Send {
                    session: "pinned-val".into(),
                    attachment: c2.clone(),
                    message: json!({
                        "jsonrpc": "2.0",
                        "id": perm_relay,
                        "result": {"outcome": {"outcome": "selected", "optionId": "allow_once"}}
                    }),
                    charge: None,
                },
                &writes,
            )
            .unwrap();
        let perm_reply = child_rx.try_recv().unwrap().message;
        assert_eq!(perm_reply["id"], format!("perm-{idx}"));
        assert_eq!(perm_reply["result"]["outcome"]["optionId"], "allow_once");
        assert_eq!(
            actor
                .active_attachment(&c1)
                .unwrap()
                .events
                .back()
                .unwrap()
                .1["method"],
            "$/cancel_request"
        );
        actor
            .command(
                Request::Detach {
                    session: "pinned-val".into(),
                    attachment: bad_att,
                },
                &writes,
            )
            .unwrap();
    }

    // 2. Form elicitation shape checks: missing content, null content, non-object content,
    //    and empty action fail without cancelling c2; form-schema field checks (required/types)
    //    are NOT enforced by the gateway and forward straight to the child for tool-level validation.
    for (idx, bad_result) in [
        json!({"action": "accept"}),
        json!({"action": "accept", "content": null}),
        json!({"action": "accept", "content": "not-an-object"}),
        json!({"action": ""}),
    ]
    .into_iter()
    .enumerate()
    {
        let bad_att = attach(&mut actor, 200 + idx as u64);
        assert!(
            actor
                .output(json!({
                    "jsonrpc": "2.0",
                    "id": format!("form-{idx}"),
                    "method": "elicitation/create",
                    "params": {
                        "sessionId": "pinned-val",
                        "mode": "form",
                        "message": "Pick",
                        "requestedSchema": {
                            "type": "object",
                            "required": ["question_0"],
                            "properties": {"question_0": {"type": "string"}}
                        }
                    }
                }))
                .is_none()
        );
        let form_relay = actor.client_requests.keys().next().unwrap().clone();
        let err = actor
            .command(
                Request::Send {
                    session: "pinned-val".into(),
                    attachment: bad_att.clone(),
                    message: json!({"jsonrpc": "2.0", "id": form_relay, "result": bad_result}),
                    charge: None,
                },
                &writes,
            )
            .unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST, "{bad_result}");
        assert!(child_rx.try_recv().is_err(), "{bad_result}");
        assert!(actor.client_requests.contains_key(&form_relay));

        // Schema-incomplete object content IS accepted by the gateway and forwarded to the child
        // so the child validates form fields and returns a tool error the model can react to!
        actor
            .command(
                Request::Send {
                    session: "pinned-val".into(),
                    attachment: c2.clone(),
                    message: json!({
                        "jsonrpc": "2.0",
                        "id": form_relay,
                        "result": {"action": "accept", "content": {}}
                    }),
                    charge: None,
                },
                &writes,
            )
            .unwrap();
        let form_reply = child_rx.try_recv().unwrap().message;
        assert_eq!(form_reply["id"], format!("form-{idx}"));
        assert_eq!(form_reply["result"]["content"], json!({}));
        assert_eq!(
            actor
                .active_attachment(&c1)
                .unwrap()
                .events
                .back()
                .unwrap()
                .1["params"]["requestId"],
            form_relay
        );
        actor
            .command(
                Request::Detach {
                    session: "pinned-val".into(),
                    attachment: bad_att,
                },
                &writes,
            )
            .unwrap();
    }

    // 3. When the sender is the ONLY remaining target (and no target detached), a shape-invalid
    //    answer forwards nothing invalid and resolves promptly toward the child with -32603!
    actor
        .command(
            Request::Detach {
                session: "pinned-val".into(),
                attachment: c1,
            },
            &writes,
        )
        .unwrap();
    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "form-sole-invalid",
                "method": "elicitation/create",
                "params": {"sessionId": "pinned-val", "mode": "form", "message": "sole"}
            }))
            .is_none()
    );
    let sole_relay = actor.client_requests.keys().next().unwrap().clone();
    let err = actor
        .command(
            Request::Send {
                session: "pinned-val".into(),
                attachment: c2,
                message: json!({"jsonrpc": "2.0", "id": sole_relay, "result": {"action": "accept"}}),
                charge: None,
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(err.0, StatusCode::BAD_REQUEST);
    assert!(actor.client_requests.is_empty());
    let prompt_fail = child_rx.try_recv().unwrap().message;
    assert_eq!(prompt_fail["id"], "form-sole-invalid");
    assert_eq!(prompt_fail["error"]["code"], -32603);
    assert_eq!(
        prompt_fail["error"]["data"]["reason"],
        "invalid_client_response"
    );
}

#[tokio::test]
async fn relay_preserves_unknown_extension_actions_and_keeps_default_route_after_invalid_reply() {
    // 1. Unit check: custom/future elicitation and permission actions forward immediately!
    let mut actor = default_actor("ext-act", Duration::from_secs(300));
    actor.session_result = Some(json!({"sessionId": "ext-act", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(8);
    let a1 = actor
        .command(
            Request::Attach {
                session: "ext-act".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"ext-act"}})),
                elicitation_form: true,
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
                "id": "ask-ext",
                "method": "elicitation/create",
                "params": {"sessionId": "ext-act", "mode": "form", "message": "ext"}
            }))
            .is_none()
    );
    let ask_relay = actor.client_requests.keys().next().unwrap().clone();
    actor
        .command(
            Request::Send {
                session: "ext-act".into(),
                attachment: a1.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": ask_relay,
                    "result": {"action": "_extension", "vendorFlag": true}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let ask_reply = child_rx.try_recv().unwrap().message;
    assert_eq!(ask_reply["id"], "ask-ext");
    assert_eq!(ask_reply["result"]["action"], "_extension");
    assert_eq!(ask_reply["result"]["vendorFlag"], true);

    assert!(
        actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "perm-ext",
                "method": "session/request_permission",
                "params": {"sessionId": "ext-act", "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}]}
            }))
            .is_none()
    );
    let perm_relay = actor.client_requests.keys().next().unwrap().clone();
    actor
        .command(
            Request::Send {
                session: "ext-act".into(),
                attachment: a1,
                message: json!({
                    "jsonrpc": "2.0",
                    "id": perm_relay,
                    "result": {"outcome": {"outcome": "_policy_defer", "ttl": 30}}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let perm_reply = child_rx.try_recv().unwrap().message;
    assert_eq!(perm_reply["id"], "perm-ext");
    assert_eq!(perm_reply["result"]["outcome"]["outcome"], "_policy_defer");
    assert_eq!(perm_reply["result"]["outcome"]["ttl"], 30);

    // 2. HTTP default-mode check:
    //    (a) a sole target sending a shape-invalid reply fails promptly toward the child (-32603)
    //        without waiting for the 60s timeout or forwarding invalid content;
    //    (b) a valid extension action forwards immediately over HTTP!
    let harness = PinnedHarness::default_mode(Duration::from_secs(60)).await;
    let source = r#"
import sys, json
prompt_req = None
expected = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        if expected and req['id'] == expected and prompt_req:
            emit({'jsonrpc':'2.0','id':prompt_req['id'],'result':{'got': req.get('result'), 'err': req.get('error')}})
            prompt_req = None
            expected = None
        continue
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'def-ext','configOptions':[]}})
    elif m == 'session/prompt':
        prompt_req = req
        expected = f"ask-{req['params']['prompt'][0]['text']}"
        emit({'jsonrpc':'2.0','id':expected,'method':'elicitation/create','params':{'sessionId':'def-ext','mode':'form','message':'hi'}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("def-ext", source, &[]).await;
    let c = harness
        .connect_with_capabilities("ctrl", json!({"elicitation": {"form": {}}}))
        .await;
    let mut s = c.open_session_stream("def-ext").await;
    assert_eq!(
        c.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"def-ext"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s.next_matching(|e| e["id"] == 1).await;

    // (a) Invalid form accept from sole target -> fails promptly with -32603 (invalid_client_response).
    assert_eq!(
        c.post(json!({"jsonrpc":"2.0","id":"p-bad","method":"session/prompt","params":{"sessionId":"def-ext","prompt":[{"type":"text","text":"bad"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let q_bad = s
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let rid_bad = q_bad["id"].as_str().unwrap().to_owned();
    assert_eq!(
        c.post(json!({"jsonrpc":"2.0","id":rid_bad,"result":{"action":"accept"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let done_bad = s.next_matching(|e| e["id"] == "p-bad").await;
    assert_eq!(done_bad["result"]["err"]["code"], -32603);
    assert_eq!(
        done_bad["result"]["err"]["data"]["reason"],
        "invalid_client_response"
    );

    // (b) Valid extension action -> succeeds immediately without waiting for timeout!
    assert_eq!(
        c.post(json!({"jsonrpc":"2.0","id":"p-ext","method":"session/prompt","params":{"sessionId":"def-ext","prompt":[{"type":"text","text":"ext"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let q_ext = s
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let rid_ext = q_ext["id"].as_str().unwrap().to_owned();
    assert_eq!(
        c.post(json!({"jsonrpc":"2.0","id":rid_ext,"result":{"action":"_extension","k":"v"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let done_ext = s.next_matching(|e| e["id"] == "p-ext").await;
    assert_eq!(done_ext["result"]["got"]["action"], "_extension");
    assert_eq!(done_ext["result"]["got"]["k"], "v");
    let _ = c.delete().await;
}

#[test]
fn startup_reserved_relays_do_not_exhaust_live_queue_before_first_poll() {
    let (writes, _child_rx) = mpsc::channel(8);

    // 1. Event-count bound (both pinned and default modes):
    //    journal has MAX_QUEUE - 4 events (+ 2 snapshots + 1 startup result = MAX_QUEUE - 1,
    //    leaving 1 live slot). Appending 2 pending relays via push_reserved must NOT consume
    //    that 1 live slot when a live update arrives before the joiner's first poll!
    for is_pinned in [true, false] {
        let mut actor = if is_pinned {
            pinned_actor("res-count", Duration::from_secs(60))
        } else {
            default_actor("res-count", Duration::from_secs(60))
        };
        actor.session_result = Some(json!({"sessionId": "res-count", "configOptions": []}));
        let c1 = actor
            .command(
                Request::Attach {
                    session: "res-count".into(),
                    replay: ReplayMode::None,
                    replace: false,
                    startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"res-count"}})),
                    elicitation_form: true,
                },
                &writes,
            )
            .unwrap()["attachment"]
            .as_str()
            .unwrap()
            .to_owned();
        for i in 0..(MAX_QUEUE - 4) {
            actor.output(json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": "res-count", "update": {"sessionUpdate": "notice", "message": format!("e-{i}")}}
            }));
            if i % 64 == 0 {
                let cur = actor.active_attachment(&c1).unwrap().next;
                let _ = actor.command(
                    Request::Poll {
                        session: "res-count".into(),
                        attachment: c1.clone(),
                        cursor: cur,
                    },
                    &writes,
                );
            }
        }
        assert!(actor.replay_complete);
        for k in 0..2 {
            assert!(
                actor
                    .output(json!({
                        "jsonrpc": "2.0",
                        "id": format!("ask-{k}"),
                        "method": "elicitation/create",
                        "params": {"sessionId": "res-count", "mode": "form", "message": format!("q-{k}")}
                    }))
                    .is_none()
            );
        }

        let joiner = actor
            .command(
                Request::Attach {
                    session: "res-count".into(),
                    replay: ReplayMode::Start,
                    replace: !is_pinned,
                    startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"res-count","replayFrom":{"type":"start"}}})),
                    elicitation_form: true,
                },
                &writes,
            )
            .unwrap()["attachment"]
            .as_str()
            .unwrap()
            .to_owned();

        // Emit an ordinary live update BEFORE the joiner's first poll!
        actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "res-count", "update": {"sessionUpdate": "notice", "message": "live-after-startup"}}
        }));

        // Drain the joiner via Poll: MUST NOT overflow and MUST deliver startup result,
        // both reserved relays, and the live update in order!
        let mut cursor = 0;
        let mut drained = Vec::new();
        loop {
            let polled = actor
                .command(
                    Request::Poll {
                        session: "res-count".into(),
                        attachment: joiner.clone(),
                        cursor,
                    },
                    &writes,
                )
                .unwrap();
            let batch = polled["events"].as_array().unwrap();
            if batch.is_empty() {
                break;
            }
            for item in batch {
                cursor = item["cursor"].as_u64().unwrap();
                drained.push(item["message"].clone());
            }
        }
        assert_eq!(drained.len(), (MAX_QUEUE - 1) + 2 + 1);
        assert!(drained.iter().any(|m| m["id"] == 2));
        assert_eq!(
            drained
                .iter()
                .filter(|m| m["method"] == "elicitation/create")
                .count(),
            2
        );
        assert_eq!(
            drained.last().unwrap()["params"]["update"]["message"],
            "live-after-startup"
        );
        // After draining past the reserved events, reserved counters return to 0.
        let att = actor.active_attachment(&joiner).unwrap();
        assert!(att.reserved.is_empty());
        assert_eq!(att.reserved_bytes, 0);
    }

    // 2. Byte-bound variant: replay leaves ~16 KiB headroom, 128 KiB reserved relay is appended,
    //    and a 1 KiB live update arrives before first poll -> MUST NOT overflow!
    let mut byte_actor = pinned_actor("res-bytes", Duration::from_secs(60));
    byte_actor.session_result = Some(json!({"sessionId": "res-bytes", "configOptions": []}));
    let b1 = byte_actor
        .command(
            Request::Attach {
                session: "res-bytes".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"res-bytes"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let pad = "b".repeat(512 * 1024 - 2048);
    for i in 0..16 {
        byte_actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "res-bytes", "update": {"sessionUpdate": "notice", "message": format!("{i}:{pad}")}}
        }));
        let cur = byte_actor.active_attachment(&b1).unwrap().next;
        let _ = byte_actor.command(
            Request::Poll {
                session: "res-bytes".into(),
                attachment: b1.clone(),
                cursor: cur,
            },
            &writes,
        );
    }
    let big_relay = "r".repeat(128 * 1024);
    assert!(
        byte_actor
            .output(json!({
                "jsonrpc": "2.0",
                "id": "ask-big",
                "method": "elicitation/create",
                "params": {"sessionId": "res-bytes", "mode": "form", "message": big_relay}
            }))
            .is_none()
    );
    let b2 = byte_actor
        .command(
            Request::Attach {
                session: "res-bytes".into(),
                replay: ReplayMode::Start,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"res-bytes","replayFrom":{"type":"start"}}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    byte_actor.output(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {"sessionId": "res-bytes", "update": {"sessionUpdate": "notice", "message": "small-live-update"}}
    }));
    let polled = byte_actor
        .command(
            Request::Poll {
                session: "res-bytes".into(),
                attachment: b2,
                cursor: 0,
            },
            &writes,
        )
        .unwrap();
    let events = polled["events"].as_array().unwrap();
    assert_eq!(events.len(), 16 + 3 + 1 + 1);
    assert_eq!(
        events.last().unwrap()["message"]["params"]["update"]["message"],
        "small-live-update"
    );
}

#[tokio::test]
async fn multiplexed_sessions_on_one_connection_get_distinct_relay_ids_and_route_answers_independently()
 {
    let harness = PinnedHarness::default_mode(Duration::from_secs(60)).await;
    let source = r#"
import sys, json
sid = sys.argv[1]
prompt_req = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        if req['id'] == f'ask-{sid}' and prompt_req:
            emit({'jsonrpc':'2.0','id':prompt_req['id'],'result':{'session': sid, 'reply': req.get('result')}})
            prompt_req = None
        continue
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':sid,'configOptions':[]}})
    elif m == 'session/prompt':
        prompt_req = req
        emit({
            'jsonrpc':'2.0',
            'id':f'ask-{sid}',
            'method':'elicitation/create',
            'params':{'sessionId':sid,'mode':'form','message':f'question for {sid}'}
        })
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness
        .child_source("mux-a", source, &["mux-a".into()])
        .await;
    harness
        .child_source("mux-b", source, &["mux-b".into()])
        .await;

    // One HTTP connection controls BOTH mux-a and mux-b simultaneously.
    let conn = harness
        .connect_with_capabilities("mux-client", json!({"elicitation": {"form": {}}}))
        .await;
    let mut sa = conn.open_session_stream("mux-a").await;
    let mut sb = conn.open_session_stream("mux-b").await;
    assert_eq!(
        conn.post(
            json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"mux-a"}})
        )
        .await,
        StatusCode::ACCEPTED
    );
    let _ = sa.next_matching(|e| e["id"] == 1).await;
    assert_eq!(
        conn.post(
            json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"mux-b"}})
        )
        .await,
        StatusCode::ACCEPTED
    );
    let _ = sb.next_matching(|e| e["id"] == 2).await;

    // Trigger a pending relayed elicitation in EACH session concurrently.
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":"pa","method":"session/prompt","params":{"sessionId":"mux-a","prompt":[{"type":"text","text":"a"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":"pb","method":"session/prompt","params":{"sessionId":"mux-b","prompt":[{"type":"text","text":"b"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let qa = sa
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let qb = sb
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let id_a = qa["id"].as_str().unwrap().to_owned();
    let id_b = qb["id"].as_str().unwrap().to_owned();
    assert_ne!(
        id_a, id_b,
        "relay IDs must never collide across sessions on one connection"
    );

    // Answer mux-b first and mux-a second; each child MUST receive its own answer!
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":id_b,"result":{"action":"accept","content":{"val":"for-b"}}}))
            .await,
        StatusCode::ACCEPTED
    );
    let done_b = sb.next_matching(|e| e["id"] == "pb").await;
    assert_eq!(done_b["result"]["session"], "mux-b");
    assert_eq!(done_b["result"]["reply"]["content"]["val"], "for-b");

    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":id_a,"result":{"action":"accept","content":{"val":"for-a"}}}))
            .await,
        StatusCode::ACCEPTED
    );
    let done_a = sa.next_matching(|e| e["id"] == "pa").await;
    assert_eq!(done_a["result"]["session"], "mux-a");
    assert_eq!(done_a["result"]["reply"]["content"]["val"], "for-a");

    let _ = conn.delete().await;
}

#[tokio::test]
async fn default_mode_non_declaring_controller_gets_nothing_and_child_receives_32601() {
    let harness = PinnedHarness::default_mode(Duration::from_secs(60)).await;
    let source = r#"
import sys, json
prompt_req = None
expected = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        if expected and req['id'] == expected and prompt_req:
            emit({'jsonrpc':'2.0','id':prompt_req['id'],'result':{'res': req.get('result'), 'err': req.get('error')}})
            prompt_req = None
            expected = None
        continue
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'def-cap','configOptions':[]}})
    elif m == 'session/prompt':
        prompt_req = req
        kind = req['params']['prompt'][0]['text']
        if kind == 'ask':
            expected = 'ask-1'
            emit({'jsonrpc':'2.0','id':expected,'method':'elicitation/create','params':{'sessionId':'def-cap','mode':'form','message':'hi'}})
        elif kind == 'perm':
            expected = 'perm-1'
            emit({'jsonrpc':'2.0','id':expected,'method':'session/request_permission','params':{'sessionId':'def-cap','options':[{'optionId':'allow','name':'Allow','kind':'allow_once'}]}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("def-cap", source, &[]).await;

    // Client 1 declares elicitation.form and initializes the child with it.
    let c1 = harness
        .connect_with_capabilities("declarer", json!({"elicitation": {"form": {}}}))
        .await;
    let mut s1 = c1.open_session_stream("def-cap").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"def-cap"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 1).await;

    // Client 2 connects with capabilities: {} and replaces Client 1.
    let c2 = harness.connect("non-declarer").await;
    let mut s2 = c2.open_session_stream("def-cap").await;
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"def-cap"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s2.next_matching(|e| e["id"] == 2).await;

    // Trigger elicitation/create while only {} Client 2 is attached -> child immediately gets -32601
    // and Client 2 receives NO elicitation/create frame!
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":"p-ask","method":"session/prompt","params":{"sessionId":"def-cap","prompt":[{"type":"text","text":"ask"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let mut saw_elicitation = false;
    let ask_done = s2
        .next_matching(|e| {
            if e["method"] == "elicitation/create" {
                saw_elicitation = true;
            }
            e["id"] == "p-ask"
        })
        .await;
    assert!(
        !saw_elicitation,
        "non-declaring controller must never receive elicitation/create"
    );
    assert_eq!(ask_done["result"]["err"]["code"], -32601);

    // Permission requests require no client capability in ACP v2 -> {} Client 2 IS offered them!
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":"p-perm","method":"session/prompt","params":{"sessionId":"def-cap","prompt":[{"type":"text","text":"perm"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let perm = s2
        .next_matching(|e| e["method"] == "session/request_permission")
        .await;
    let perm_id = perm["id"].as_str().unwrap().to_owned();
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":perm_id,"result":{"outcome":{"outcome":"selected","optionId":"allow"}}}))
            .await,
        StatusCode::ACCEPTED
    );
    let perm_done = s2.next_matching(|e| e["id"] == "p-perm").await;
    assert_eq!(perm_done["result"]["res"]["outcome"]["optionId"], "allow");

    let _ = c1.delete().await;
    let _ = c2.delete().await;
}

#[tokio::test]
async fn pinned_mode_capability_targeted_elicitation_skips_headless_deliverers() {
    let harness = PinnedHarness::new("pinned-cap", Duration::from_secs(60)).await;
    let source = r#"
import sys, json
prompt_req = None
expected = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        if expected and req['id'] == expected and prompt_req:
            emit({'jsonrpc':'2.0','id':prompt_req['id'],'result':{'res': req.get('result'), 'err': req.get('error')}})
            prompt_req = None
            expected = None
        continue
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pinned-cap','configOptions':[]}})
    elif m == 'session/prompt':
        prompt_req = req
        expected = f"ask-{req['params']['prompt'][0]['text']}"
        emit({'jsonrpc':'2.0','id':expected,'method':'elicitation/create','params':{'sessionId':'pinned-cap','mode':'form','message':expected}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("pinned-cap", source, &[]).await;

    // 1. Only a headless deliverer (capabilities: {}) is attached -> elicitation/create gets -32601
    //    immediately and headless deliverer receives nothing!
    let deliverer = harness.connect("deliverer").await;
    let mut s_deliv = deliverer.open_session_stream("pinned-cap").await;
    assert_eq!(
        deliverer
            .post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pinned-cap"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s_deliv.next_matching(|e| e["id"] == 1).await;

    assert_eq!(
        deliverer
            .post(json!({"jsonrpc":"2.0","id":"p-only-headless","method":"session/prompt","params":{"sessionId":"pinned-cap","prompt":[{"type":"text","text":"headless"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let mut deliv_saw_ask = false;
    let only_headless = s_deliv
        .next_matching(|e| {
            if e["method"] == "elicitation/create" {
                deliv_saw_ask = true;
            }
            e["id"] == "p-only-headless"
        })
        .await;
    assert!(!deliv_saw_ask);
    assert_eq!(only_headless["result"]["err"]["code"], -32601);

    // 2. Attach a declaring UI alongside the headless deliverer -> ONLY the UI is offered!
    let ui = harness
        .connect_with_capabilities("ui", json!({"elicitation": {"form": {}}}))
        .await;
    let mut s_ui = ui.open_session_stream("pinned-cap").await;
    assert_eq!(
        ui.post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pinned-cap"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s_ui.next_matching(|e| e["id"] == 2).await;

    assert_eq!(
        deliverer
            .post(json!({"jsonrpc":"2.0","id":"p-both","method":"session/prompt","params":{"sessionId":"pinned-cap","prompt":[{"type":"text","text":"both"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let q_ui = s_ui
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let relay_id = q_ui["id"].as_str().unwrap().to_owned();

    // A second headless late joiner attaching while the elicitation is pending MUST NOT receive it!
    let late_headless = harness.connect("late-headless").await;
    let mut s_late_h = late_headless.open_session_stream("pinned-cap").await;
    assert_eq!(
        late_headless
            .post(json!({"jsonrpc":"2.0","id":3,"method":"session/resume","params":{"sessionId":"pinned-cap"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s_late_h.next_matching(|e| e["id"] == 3).await;
    assert_eq!(
        late_headless
            .post(json!({"jsonrpc":"2.0","id":4,"method":"kit/session/status","params":{"sessionId":"pinned-cap"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let mut late_h_saw_ask = false;
    let _ = s_late_h
        .next_matching(|e| {
            if e["method"] == "elicitation/create" {
                late_h_saw_ask = true;
            }
            e["id"] == 4
        })
        .await;
    assert!(
        !late_h_saw_ask,
        "headless late joiner must not be offered pending elicitation"
    );

    // Declaring UI answers -> deliverer gets prompt result and NEVER saw elicitation/create!
    assert_eq!(
        ui.post(json!({"jsonrpc":"2.0","id":relay_id,"result":{"action":"accept","content":{"picked":"ok"}}}))
            .await,
        StatusCode::ACCEPTED
    );
    let both_done = s_deliv
        .next_matching(|e| {
            if e["method"] == "elicitation/create" {
                deliv_saw_ask = true;
            }
            e["id"] == "p-both"
        })
        .await;
    assert!(
        !deliv_saw_ask,
        "headless deliverer must never receive elicitation/create"
    );
    assert_eq!(both_done["result"]["res"]["content"]["picked"], "ok");

    let _ = deliverer.delete().await;
    let _ = late_headless.delete().await;
    let _ = ui.delete().await;
}

#[tokio::test]
async fn default_mode_non_declaring_replacement_resolves_pending_elicitation_with_32601() {
    let harness = PinnedHarness::default_mode(Duration::from_secs(60)).await;
    let source = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        emit({
            'jsonrpc': '2.0',
            'method': 'session/update',
            'params': {
                'sessionId': 'def-replace-cap',
                'update': {
                    'sessionUpdate': 'agent_message_chunk',
                    'content': {'type': 'text', 'text': json.dumps(req)}
                }
            }
        })
        continue
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'def-replace-cap','configOptions':[]}})
    elif m == 'session/prompt':
        emit({'jsonrpc':'2.0','id':'ask-1','method':'elicitation/create','params':{'sessionId':'def-replace-cap','mode':'form','message':'need form'}})
        emit({'jsonrpc':'2.0','id':'perm-1','method':'session/request_permission','params':{'sessionId':'def-replace-cap','options':[{'optionId':'allow','name':'Allow','kind':'allow_once'}]}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("def-replace-cap", source, &[]).await;

    // 1. Declaring controller attaches and triggers both elicitation/create and request_permission.
    let c1 = harness
        .connect_with_capabilities("declarer", json!({"elicitation": {"form": {}}}))
        .await;
    let mut s1 = c1.open_session_stream("def-replace-cap").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"def-replace-cap"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1.next_matching(|e| e["id"] == 1).await;

    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":"p1","method":"session/prompt","params":{"sessionId":"def-replace-cap","prompt":[{"type":"text","text":"go"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = s1
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let _ = s1
        .next_matching(|e| e["method"] == "session/request_permission")
        .await;

    // 2. Non-declaring ({}) controller replaces Client 1 while both requests are pending.
    let c2 = harness.connect("non-declarer").await;
    let mut s2 = c2.open_session_stream("def-replace-cap").await;
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"def-replace-cap"}}))
            .await,
        StatusCode::ACCEPTED
    );

    // Client 2 must NOT receive elicitation/create, MUST receive the child's echo of -32601
    // promptly (well before the 60s timeout), and MUST still be offered request_permission.
    let mut saw_elicitation = false;
    let mut saw_resume = false;
    let mut ask_reply: Option<Value> = None;
    let mut perm_relay_id: Option<String> = None;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !saw_resume || ask_reply.is_none() || perm_relay_id.is_none() {
            let ev = s2.next_event().await.expect("SSE event");
            if ev["method"] == "elicitation/create" {
                saw_elicitation = true;
            } else if ev["id"] == 2 {
                saw_resume = true;
            } else if ev["method"] == "session/request_permission" {
                perm_relay_id = ev["id"].as_str().map(str::to_owned);
            } else if ev["method"] == "session/update"
                && ev["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
                && let Some(text) = ev["params"]["update"]["content"]["text"].as_str()
                && let Ok(parsed) = serde_json::from_str::<Value>(text)
                && parsed["id"] == "ask-1"
            {
                ask_reply = Some(parsed);
            }
        }
    })
    .await
    .expect(
        "child should receive -32601 for pending elicitation promptly upon {} controller attach",
    );

    assert!(
        !saw_elicitation,
        "non-declaring replacement controller must not receive elicitation/create"
    );
    assert_eq!(ask_reply.unwrap()["error"]["code"], -32601);

    // Permission request remained pending and was re-offered to Client 2; answering it reaches child.
    let perm_id = perm_relay_id.expect("permission request re-offered to {} controller");
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":perm_id,"result":{"outcome":{"outcome":"selected","optionId":"allow"}}}))
            .await,
        StatusCode::ACCEPTED
    );
    let perm_echo = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ev = s2.next_event().await.expect("SSE event");
            if ev["method"] == "elicitation/create" {
                panic!("non-declaring controller must never receive elicitation/create");
            }
            if ev["method"] == "session/update"
                && ev["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
                && let Some(text) = ev["params"]["update"]["content"]["text"].as_str()
                && let Ok(parsed) = serde_json::from_str::<Value>(text)
                && parsed["id"] == "perm-1"
            {
                break parsed;
            }
        }
    })
    .await
    .expect("permission answer should reach child");
    assert_eq!(perm_echo["result"]["outcome"]["optionId"], "allow");

    let _ = c1.delete().await;
    let _ = c2.delete().await;
}

#[test]
fn current_turn_replay_trims_past_oversized_interior_update() {
    let mut actor = pinned_actor("oversized-interior", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "oversized-interior", "configOptions": []}));
    let (writes, _rx) = mpsc::channel(8);

    // Build a turn that fits the 8 MiB aggregate budget and starts with a small update,
    // has a >1 MiB interior update, and ends with a small usable tail update.
    actor.output(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {"sessionId": "oversized-interior", "update": {"sessionUpdate": "state_update", "state": "running"}}
    }));
    actor.output(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {"sessionId": "oversized-interior", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "before-oversized"}}}
    }));
    let oversized = "x".repeat(MAX_HTTP_FRAME + 1024);
    actor.output(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {"sessionId": "oversized-interior", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": oversized}}}
    }));
    actor.output(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {"sessionId": "oversized-interior", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "after-oversized"}}}
    }));

    let c1 = actor
        .command(
            Request::Attach {
                session: "oversized-interior".into(),
                replay: ReplayMode::CurrentTurn,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"oversized-interior"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .expect("current-turn replay must trim past an oversized interior update")
        ["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let events: Vec<Value> = actor.attachments[&c1]
        .events
        .iter()
        .map(|(_, m)| (**m).clone())
        .collect();
    assert!(
        events.iter().all(|m| m.to_string().len() <= MAX_HTTP_FRAME),
        "every replayed frame must fit within MAX_HTTP_FRAME"
    );
    assert!(
        !events
            .iter()
            .any(|m| m["params"]["update"]["content"]["text"] == "before-oversized"),
        "updates before the oversized interior frame must be trimmed"
    );
    assert!(
        events
            .iter()
            .any(|m| m["params"]["update"]["content"]["text"] == "after-oversized"),
        "usable tail after the oversized interior frame must be preserved"
    );
    let startup_reply = events.iter().find(|m| m["id"] == 1).unwrap();
    assert_eq!(
        startup_reply["result"]["_meta"]["kit/gateway"]["replayTruncated"],
        true
    );
}

#[tokio::test]
async fn expired_relay_cancellation_drains_when_child_exits_before_next_poll() {
    let gate = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gate_port = gate.local_addr().unwrap().port();
    let source = r#"
import sys, json, socket
gate_port = int(sys.argv[1])
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        if req.get('id') == 'ask-exp':
            s = socket.create_connection(('127.0.0.1', gate_port))
            s.close()
            sys.exit(0)
        continue
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'exp-exit','configOptions':[]}})
    elif m == 'session/prompt':
        emit({'jsonrpc':'2.0','id':'ask-exp','method':'elicitation/create','params':{'sessionId':'exp-exit','mode':'form','message':'hurry'}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    let child = tokio::process::Command::new("python3")
        .args(["-u", "-c", source, &gate_port.to_string()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let actor = Actor::new(
        "exp-exit".into(),
        dir.path().canonicalize().unwrap(),
        false,
        true,
        Duration::from_millis(150),
    );
    let (sender, receiver) = mpsc::channel(32);
    let actor_task = tokio::spawn(async move {
        actor.run(child, receiver).await;
    });
    let call = |request: Request| {
        let sender = sender.clone();
        async move {
            let (reply, rx) = oneshot::channel();
            sender.send(Envelope { request, reply }).await.unwrap();
            rx.await.unwrap()
        }
    };

    let att = call(Request::Attach {
        session: "exp-exit".into(),
        replay: ReplayMode::None,
        replace: false,
        startup: None,
        elicitation_form: true,
    })
    .await
    .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    call(Request::Send {
        session: "exp-exit".into(),
        attachment: att.clone(),
        message: json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"capabilities":{"elicitation":{"form":{}}}}}),
        charge: None,
    })
    .await
    .unwrap();
    call(Request::Send {
        session: "exp-exit".into(),
        attachment: att.clone(),
        message: json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd": dir.path()}}),
        charge: None,
    })
    .await
    .unwrap();

    // Poll until startup completes, then send prompt and poll until elicitation/create arrives.
    let mut cursor = 0u64;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let res = call(Request::Poll {
                session: "exp-exit".into(),
                attachment: att.clone(),
                cursor,
            })
            .await
            .unwrap();
            let mut started = false;
            for ev in res["events"].as_array().unwrap() {
                cursor = ev["cursor"].as_u64().unwrap();
                if ev["message"]["id"] == 2 {
                    started = true;
                }
            }
            if started {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    call(Request::Send {
        session: "exp-exit".into(),
        attachment: att.clone(),
        message: json!({"jsonrpc":"2.0","id":"p1","method":"session/prompt","params":{"sessionId":"exp-exit","prompt":[{"type":"text","text":"ask"}]}}),
        charge: None,
    })
    .await
    .unwrap();
    let relay_id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let res = call(Request::Poll {
                session: "exp-exit".into(),
                attachment: att.clone(),
                cursor,
            })
            .await
            .unwrap();
            for ev in res["events"].as_array().unwrap() {
                cursor = ev["cursor"].as_u64().unwrap();
                if ev["message"]["method"] == "elicitation/create" {
                    return ev["message"]["id"].as_str().unwrap().to_owned();
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // Wait for the relay to expire AND the child to receive -32603 and exit BEFORE we poll again.
    let (mut sock, _) = tokio::time::timeout(Duration::from_secs(5), gate.accept())
        .await
        .unwrap()
        .unwrap();
    let mut eof = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut sock, &mut eof)
        .await
        .unwrap();

    // Deterministically wait until the actor has left its main loop (child exit observed)
    // before polling for the queued $/cancel_request.
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut probe_id = 500u64;
        loop {
            probe_id += 1;
            match call(Request::Send {
                session: "exp-exit".into(),
                attachment: att.clone(),
                message: json!({"jsonrpc":"2.0","id":probe_id,"method":"kit/session/status","params":{"sessionId":"exp-exit"}}),
                charge: None,
            })
            .await
            {
                Err(err) if err.0 == StatusCode::SERVICE_UNAVAILABLE => break,
                Ok(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                Err(err) => panic!("unexpected probe error: {err:?}"),
            }
        }
    })
    .await
    .expect("actor should observe child exit");

    // Poll MUST still receive the queued $/cancel_request from the post-exit drain even though
    // the relay expired before child exit.
    let saw_cancel = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let res = call(Request::Poll {
                session: "exp-exit".into(),
                attachment: att.clone(),
                cursor,
            })
            .await
            .expect("queued $/cancel_request must drain after child exit");
            for ev in res["events"].as_array().unwrap() {
                cursor = ev["cursor"].as_u64().unwrap();
                if ev["message"]["method"] == "$/cancel_request"
                    && ev["message"]["params"]["requestId"] == relay_id
                {
                    return true;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(saw_cancel);

    // Acknowledge the cancellation cursor -> next poll reports child exit and actor finishes cleanly.
    let err = call(Request::Poll {
        session: "exp-exit".into(),
        attachment: att,
        cursor,
    })
    .await
    .unwrap_err();
    assert_eq!(err.0, StatusCode::SERVICE_UNAVAILABLE);
    tokio::time::timeout(Duration::from_secs(5), actor_task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn default_mode_displaced_controller_and_pinned_close_cancel_unanswered_relays() {
    // 1. Default mode takeover on a multiplexed connection: displacing session A MUST cancel
    //    session A's unanswered relays on the old connection while leaving session B and the
    //    replacement controller's re-offered requests untouched.
    let harness = PinnedHarness::default_mode(Duration::from_secs(60)).await;
    let source_a = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        emit({
            'jsonrpc': '2.0',
            'method': 'session/update',
            'params': {
                'sessionId': 'disp-a',
                'update': {
                    'sessionUpdate': 'agent_message_chunk',
                    'content': {'type': 'text', 'text': json.dumps(req)}
                }
            }
        })
        continue
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'disp-a','configOptions':[]}})
    elif m == 'session/prompt':
        emit({'jsonrpc':'2.0','id':'ask-a','method':'elicitation/create','params':{'sessionId':'disp-a','mode':'form','message':'form-a'}})
        emit({'jsonrpc':'2.0','id':'perm-a','method':'session/request_permission','params':{'sessionId':'disp-a','options':[{'optionId':'allow','name':'Allow','kind':'allow_once'}]}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    let source_b = r#"
import sys, json
prompt_req = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        if req.get('id') == 'ask-b' and prompt_req:
            emit({'jsonrpc':'2.0','id':prompt_req['id'],'result':{'reply': req.get('result')}})
            prompt_req = None
        continue
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'disp-b','configOptions':[]}})
    elif m == 'session/prompt':
        prompt_req = req
        emit({'jsonrpc':'2.0','id':'ask-b','method':'elicitation/create','params':{'sessionId':'disp-b','mode':'form','message':'form-b'}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("disp-a", source_a, &[]).await;
    harness.child_source("disp-b", source_b, &[]).await;

    let mut conn1 = harness
        .connect_with_capabilities("old-mux", json!({"elicitation": {"form": {}}}))
        .await;
    let mut sa1 = conn1.open_session_stream("disp-a").await;
    let mut sb1 = conn1.open_session_stream("disp-b").await;
    assert_eq!(
        conn1
            .post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"disp-a"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = sa1.next_matching(|e| e["id"] == 1).await;
    assert_eq!(
        conn1
            .post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"disp-b"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = sb1.next_matching(|e| e["id"] == 2).await;

    // Trigger unanswered relays on both disp-a (elicitation + permission) and disp-b (elicitation).
    assert_eq!(
        conn1
            .post(json!({"jsonrpc":"2.0","id":"pa","method":"session/prompt","params":{"sessionId":"disp-a","prompt":[{"type":"text","text":"go"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    assert_eq!(
        conn1
            .post(json!({"jsonrpc":"2.0","id":"pb","method":"session/prompt","params":{"sessionId":"disp-b","prompt":[{"type":"text","text":"go"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let ask_a = sa1
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let perm_a = sa1
        .next_matching(|e| e["method"] == "session/request_permission")
        .await;
    let ask_b = sb1
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let ask_a_id = ask_a["id"].as_str().unwrap().to_owned();
    let perm_a_id = perm_a["id"].as_str().unwrap().to_owned();
    let ask_b_id = ask_b["id"].as_str().unwrap().to_owned();

    // conn2 takes over disp-a.
    let conn2 = harness
        .connect_with_capabilities("new-ctrl", json!({"elicitation": {"form": {}}}))
        .await;
    let mut sa2 = conn2.open_session_stream("disp-a").await;
    assert_eq!(
        conn2
            .post(json!({"jsonrpc":"2.0","id":3,"method":"session/resume","params":{"sessionId":"disp-a"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = sa2.next_matching(|e| e["id"] == 3).await;

    // Old connection MUST receive controller_replaced on disp-a AND $/cancel_request for both
    // disp-a relays on conn_stream, without cancelling disp-b's relay.
    let replaced = sa1
        .next_matching(|e| {
            e["params"]["update"]["sessionUpdate"] == "_gateway_controller"
                && e["params"]["update"]["_meta"]["kit/gateway"]["reason"] == "controller_replaced"
        })
        .await;
    assert_eq!(replaced["params"]["sessionId"], "disp-a");

    let mut cancelled_ids = HashSet::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while cancelled_ids.len() < 2 {
            let ev = conn1.conn_stream.next_event().await.expect("conn1 event");
            if ev["method"] == "$/cancel_request"
                && let Some(rid) = ev["params"]["requestId"].as_str()
            {
                assert_ne!(
                    rid, ask_b_id,
                    "unrelated session B relay must not be cancelled"
                );
                cancelled_ids.insert(rid.to_owned());
            }
        }
    })
    .await
    .expect("displaced controller must receive $/cancel_request for both unanswered relays");
    assert!(cancelled_ids.contains(&ask_a_id));
    assert!(cancelled_ids.contains(&perm_a_id));

    // Unrelated session B on conn1 remains healthy and can still answer ask_b!
    assert_eq!(
        conn1
            .post(json!({"jsonrpc":"2.0","id":ask_b_id,"result":{"action":"accept","content":{"ok":"b"}}}))
            .await,
        StatusCode::ACCEPTED
    );
    let done_b = sb1.next_matching(|e| e["id"] == "pb").await;
    assert_eq!(done_b["result"]["reply"]["content"]["ok"], "b");

    // Replacement controller conn2 receives re-offered ask-a and perm-a and can answer both!
    let re_ask_a = sa2
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let re_perm_a = sa2
        .next_matching(|e| e["method"] == "session/request_permission")
        .await;
    assert_eq!(re_ask_a["id"], ask_a_id);
    assert_eq!(re_perm_a["id"], perm_a_id);
    assert_eq!(
        conn2
            .post(json!({"jsonrpc":"2.0","id":ask_a_id,"result":{"action":"accept","content":{"ok":"a"}}}))
            .await,
        StatusCode::ACCEPTED
    );
    assert_eq!(
        conn2
            .post(json!({"jsonrpc":"2.0","id":perm_a_id,"result":{"outcome":{"outcome":"selected","optionId":"allow"}}}))
            .await,
        StatusCode::ACCEPTED
    );
    let mut answered_a = HashSet::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while answered_a.len() < 2 {
            let ev = sa2.next_event().await.expect("sa2 event");
            if ev["method"] == "session/update"
                && ev["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
                && let Some(text) = ev["params"]["update"]["content"]["text"].as_str()
                && let Ok(parsed) = serde_json::from_str::<Value>(text)
                && let Some(id) = parsed["id"].as_str()
            {
                answered_a.insert(id.to_owned());
            }
        }
    })
    .await
    .expect("replacement controller answers must reach child");
    assert!(answered_a.contains("ask-a"));
    assert!(answered_a.contains("perm-a"));

    let _ = conn1.delete().await;
    let _ = conn2.delete().await;

    // 2. Sibling path: pinned client-local session/close drops control without killing the session;
    //    closing client MUST receive $/cancel_request for its unanswered relay while other client
    //    remains able to answer.
    let pinned = PinnedHarness::new("pin-close-cancel", Duration::from_secs(60)).await;
    let source_pin = r#"
import sys, json
prompt_req = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        if req.get('id') == 'ask-pin' and prompt_req:
            emit({'jsonrpc':'2.0','id':prompt_req['id'],'result':{'reply': req.get('result')}})
            prompt_req = None
        continue
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'pin-close-cancel','configOptions':[]}})
    elif m == 'session/prompt':
        prompt_req = req
        emit({'jsonrpc':'2.0','id':'ask-pin','method':'elicitation/create','params':{'sessionId':'pin-close-cancel','mode':'form','message':'pin-q'}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    pinned
        .child_source("pin-close-cancel", source_pin, &[])
        .await;

    let mut p1 = pinned
        .connect_with_capabilities("p1", json!({"elicitation": {"form": {}}}))
        .await;
    let mut sp1 = p1.open_session_stream("pin-close-cancel").await;
    assert_eq!(
        p1.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"pin-close-cancel"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = sp1.next_matching(|e| e["id"] == 1).await;

    let p2 = pinned
        .connect_with_capabilities("p2", json!({"elicitation": {"form": {}}}))
        .await;
    let mut sp2 = p2.open_session_stream("pin-close-cancel").await;
    assert_eq!(
        p2.post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"pin-close-cancel"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = sp2.next_matching(|e| e["id"] == 2).await;

    assert_eq!(
        p2.post(json!({"jsonrpc":"2.0","id":"pp","method":"session/prompt","params":{"sessionId":"pin-close-cancel","prompt":[{"type":"text","text":"go"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let qp1 = sp1
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let qp2 = sp2
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let pin_relay_id = qp1["id"].as_str().unwrap().to_owned();
    assert_eq!(qp2["id"], pin_relay_id);

    // p1 detaches via session/close -> receives close {} AND $/cancel_request for pin_relay_id.
    assert_eq!(
        p1.post(json!({"jsonrpc":"2.0","id":"close-1","method":"session/close","params":{"sessionId":"pin-close-cancel"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = sp1.next_matching(|e| e["id"] == "close-1").await;
    let cancel_p1 = tokio::time::timeout(
        Duration::from_secs(5),
        p1.conn_stream
            .next_matching(|e| e["method"] == "$/cancel_request"),
    )
    .await
    .expect("detaching pinned client must receive $/cancel_request for unanswered relay");
    assert_eq!(cancel_p1["params"]["requestId"], pin_relay_id);

    // p2 can still answer pin_relay_id and complete the prompt!
    assert_eq!(
        p2.post(json!({"jsonrpc":"2.0","id":pin_relay_id,"result":{"action":"accept","content":{"from":"p2"}}}))
            .await,
        StatusCode::ACCEPTED
    );
    let done_pin = sp2.next_matching(|e| e["id"] == "pp").await;
    assert_eq!(done_pin["result"]["reply"]["content"]["from"], "p2");

    let _ = p1.delete().await;
    let _ = p2.delete().await;
}

#[tokio::test]
async fn pinned_multi_root_requires_explicit_cwd_before_first_creation() {
    let dir = tempfile::tempdir().unwrap();
    let root1 = dir.path().join("proj-a");
    let root2 = dir.path().join("proj-b");
    std::fs::create_dir_all(&root1).unwrap();
    std::fs::create_dir_all(&root2).unwrap();
    let root1 = root1.canonicalize().unwrap();
    let root2 = root2.canonicalize().unwrap();

    let harness = PinnedHarness::with_roots(
        dir,
        vec![root1.clone(), root2.clone()],
        Some("multi-pin".into()),
        Duration::from_secs(60),
    )
    .await;

    let mut c1 = harness.connect("client-1").await;
    // Before the pinned session exists in any project, omitting cwd MUST fail with "cwd required"
    // rather than silently creating in roots[0] from the synthetic state="new" discovery row.
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":10,"method":"session/new","params":{}}))
            .await,
        StatusCode::ACCEPTED
    );
    let new_err = c1.conn_stream.next_matching(|e| e["id"] == 10).await;
    assert_eq!(new_err["error"]["data"]["reason"], "protocol");
    assert!(
        new_err["error"]["message"]
            .as_str()
            .unwrap()
            .contains("cwd required"),
        "unexpected error: {new_err}"
    );

    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":11,"method":"session/resume","params":{"sessionId":"multi-pin"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let resume_err = c1.conn_stream.next_matching(|e| e["id"] == 11).await;
    assert_eq!(resume_err["error"]["data"]["reason"], "protocol");
    assert!(
        resume_err["error"]["message"]
            .as_str()
            .unwrap()
            .contains("cwd required"),
        "unexpected error: {resume_err}"
    );

    // Once resident in root2, omitting cwd attaches to root2, and passing root1 is rejected.
    let source = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req.get('method')
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'multi-pin','configOptions':[]}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness
        .child_source_in("multi-pin", root2.clone(), source, &[])
        .await;

    let _s1 = c1.open_session_stream("multi-pin").await;
    assert_eq!(
        c1.post(json!({"jsonrpc":"2.0","id":12,"method":"session/new","params":{}}))
            .await,
        StatusCode::ACCEPTED
    );
    let ok = c1.conn_stream.next_matching(|e| e["id"] == 12).await;
    assert_eq!(ok["result"]["sessionId"], "multi-pin");

    let mut c2 = harness.connect("client-2").await;
    assert_eq!(
        c2.post(json!({"jsonrpc":"2.0","id":13,"method":"session/resume","params":{"sessionId":"multi-pin","cwd": root1}}))
            .await,
        StatusCode::ACCEPTED
    );
    let wrong_cwd = c2.conn_stream.next_matching(|e| e["id"] == 13).await;
    assert_eq!(wrong_cwd["error"]["data"]["reason"], "root_denied");

    let _ = c1.delete().await;
    let _ = c2.delete().await;
}

#[tokio::test]
async fn oversized_relayed_request_is_rejected_before_enqueueing_and_keeps_connection_alive() {
    let harness = PinnedHarness::default_mode(Duration::from_secs(60)).await;
    let source_a = r#"
import sys, json
prompt_req = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        if req.get('id') == 'ask-huge' and prompt_req:
            emit({'jsonrpc':'2.0','id':prompt_req['id'],'result':{'err': req.get('error')}})
            prompt_req = None
        continue
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'ov-a','configOptions':[]}})
    elif m == 'session/prompt':
        prompt_req = req
        emit({'jsonrpc':'2.0','id':'ask-huge','method':'elicitation/create','params':{'sessionId':'ov-a','mode':'form','message':'x' * (1024 * 1024 + 1024)}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    let source_b = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req.get('method')
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'ov-b','configOptions':[]}})
    elif m == 'session/prompt':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'ok': True}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("ov-a", source_a, &[]).await;
    harness.child_source("ov-b", source_b, &[]).await;

    let conn = harness
        .connect_with_capabilities("mux", json!({"elicitation": {"form": {}}}))
        .await;
    let mut sa = conn.open_session_stream("ov-a").await;
    let mut sb = conn.open_session_stream("ov-b").await;
    assert_eq!(
        conn.post(
            json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"ov-a"}})
        )
        .await,
        StatusCode::ACCEPTED
    );
    let _ = sa.next_matching(|e| e["id"] == 1).await;
    assert_eq!(
        conn.post(
            json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"ov-b"}})
        )
        .await,
        StatusCode::ACCEPTED
    );
    let _ = sb.next_matching(|e| e["id"] == 2).await;

    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":"p-huge","method":"session/prompt","params":{"sessionId":"ov-a","prompt":[{"type":"text","text":"huge"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let mut saw_elicitation = false;
    let done_a = sa
        .next_matching(|e| {
            if e["method"] == "elicitation/create" {
                saw_elicitation = true;
            }
            e["id"] == "p-huge"
        })
        .await;
    assert!(
        !saw_elicitation,
        "oversized relay must never be enqueued to attachments"
    );
    assert_eq!(done_a["result"]["err"]["code"], -32603);
    assert_eq!(done_a["result"]["err"]["data"]["reason"], "frame_too_large");

    // Unrelated session on the same connection remains healthy.
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":"p-b","method":"session/prompt","params":{"sessionId":"ov-b","prompt":[{"type":"text","text":"hi"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let done_b = sb.next_matching(|e| e["id"] == "p-b").await;
    assert_eq!(done_b["result"]["ok"], true);

    let _ = conn.delete().await;
}

#[tokio::test]
async fn null_relay_result_routes_through_response_validation_without_echoing_rpc_error() {
    let harness = PinnedHarness::default_mode(Duration::from_secs(60)).await;
    let source = r#"
import sys, json
prompt_req = None
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    if 'method' not in req:
        if req.get('id') == 'ask-null' and prompt_req:
            emit({'jsonrpc':'2.0','id':prompt_req['id'],'result':{'res': req.get('result'), 'err': req.get('error')}})
            prompt_req = None
        continue
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'null-res','configOptions':[]}})
    elif m == 'session/prompt':
        prompt_req = req
        emit({'jsonrpc':'2.0','id':'ask-null','method':'elicitation/create','params':{'sessionId':'null-res','mode':'form','message':'answer'}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("null-res", source, &[]).await;

    let mut conn = harness
        .connect_with_capabilities("ui", json!({"elicitation": {"form": {}}}))
        .await;
    let mut stream = conn.open_session_stream("null-res").await;
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"null-res"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = stream.next_matching(|e| e["id"] == 1).await;

    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":"p1","method":"session/prompt","params":{"sessionId":"null-res","prompt":[{"type":"text","text":"go"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let ask = stream
        .next_matching(|e| e["method"] == "elicitation/create")
        .await;
    let relay_id = ask["id"].as_str().unwrap().to_owned();

    // Send explicit `result: null` response -> MUST route through response validation,
    // resolve promptly toward the child with -32603 invalid_client_response, and NEVER
    // echo a JSON-RPC error back to the client using relay_id.
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":relay_id,"result":null}))
            .await,
        StatusCode::ACCEPTED
    );
    let mut echoed_relay_error = false;
    let done = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ev = stream.next_event().await.expect("SSE event");
            if ev.get("id").and_then(Value::as_str) == Some(relay_id.as_str()) {
                echoed_relay_error = true;
            }
            if ev["id"] == "p1" {
                break ev;
            }
        }
    })
    .await
    .expect("sole-responder null result must resolve promptly rather than waiting for timeout");
    assert!(
        !echoed_relay_error,
        "must not echo a JSON-RPC error back to a response frame"
    );
    assert_eq!(done["result"]["err"]["code"], -32603);
    assert_eq!(
        done["result"]["err"]["data"]["reason"],
        "invalid_client_response"
    );

    // Also verify conn_stream received no JSON-RPC error for relay_id by running a quick session/list.
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":99,"method":"session/list","params":{}}))
            .await,
        StatusCode::ACCEPTED
    );
    let list_reply = conn
        .conn_stream
        .next_matching(|e| {
            if e.get("id").and_then(Value::as_str) == Some(relay_id.as_str()) {
                panic!("unexpected JSON-RPC reply to response frame on conn_stream: {e}");
            }
            e["id"] == 99
        })
        .await;
    assert!(list_reply["result"]["sessions"].is_array());

    let _ = conn.delete().await;
}

#[tokio::test]
async fn oversized_live_update_is_contained_to_session_without_killing_multiplexed_connection() {
    let harness = PinnedHarness::default_mode(Duration::from_secs(60)).await;
    let source_a = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req.get('method')
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'live-ov-a','configOptions':[]}})
    elif m == 'kit/session/status':
        if req['params'].get('huge_response'):
            emit({'jsonrpc':'2.0','id':req['id'],'result':{'pad':'y' * (1024 * 1024 + 4096)}})
        else:
            emit({'jsonrpc':'2.0','id':req['id'],'result':{'settled':True}})
    elif m == 'session/prompt':
        emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'live-ov-a','update':{'sessionUpdate':'state_update','state':'running'}}})
        emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'live-ov-a','update':{'sessionUpdate':'agent_message_chunk','content':{'type':'text','text':'x' * (1024 * 1024 + 4096)}}}})
        emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'live-ov-a','update':{'sessionUpdate':'agent_message_chunk','content':{'type':'text','text':'tail-after-oversized'}}}})
        emit({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'live-ov-a','update':{'sessionUpdate':'state_update','state':'idle'}}})
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'stopReason':'end_turn'}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    let source_b = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req.get('method')
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'live-ov-b','configOptions':[]}})
    elif m == 'session/prompt':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'ok':'b-alive'}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("live-ov-a", source_a, &[]).await;
    harness.child_source("live-ov-b", source_b, &[]).await;

    let conn = harness.connect("mux").await;
    let mut sa = conn.open_session_stream("live-ov-a").await;
    let mut sb = conn.open_session_stream("live-ov-b").await;
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"live-ov-a"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = sa.next_matching(|e| e["id"] == 1).await;
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"live-ov-b"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let _ = sb.next_matching(|e| e["id"] == 2).await;

    // 1. An oversized ordinary response (> 1 MiB) returns a bounded -32603 frame_too_large error
    //    on the originating request WITHOUT retiring session A's attachment!
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":"huge-res","method":"kit/session/status","params":{"sessionId":"live-ov-a","huge_response":true}}))
            .await,
        StatusCode::ACCEPTED
    );
    let huge_err = sa.next_matching(|e| e["id"] == "huge-res").await;
    assert_eq!(huge_err["error"]["code"], -32603);
    assert_eq!(huge_err["error"]["data"]["reason"], "frame_too_large");
    assert_eq!(huge_err["error"]["data"]["terminal"], false);

    // Session A's attachment is STILL alive after the oversized ordinary response!
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":"ok-after-huge","method":"kit/session/status","params":{"sessionId":"live-ov-a"}}))
            .await,
        StatusCode::ACCEPTED
    );
    let ok_res = sa.next_matching(|e| e["id"] == "ok-after-huge").await;
    assert_eq!(ok_res["result"]["settled"], true);

    // 2. Trigger >1 MiB live update on session A -> contained as a non-terminal frame_too_large
    //    session-scoped delivery failure (NOT terminal controller_replaced!) without killing the
    //    shared HTTP connection!
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":"pa","method":"session/prompt","params":{"sessionId":"live-ov-a","prompt":[{"type":"text","text":"big"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let notice = sa
        .next_matching(|e| e["params"]["update"]["sessionUpdate"] == "_gateway_controller")
        .await;
    assert_eq!(notice["params"]["sessionId"], "live-ov-a");
    assert_eq!(
        notice["params"]["update"]["_meta"]["kit/gateway"]["reason"],
        "frame_too_large"
    );
    assert_eq!(
        notice["params"]["update"]["_meta"]["kit/gateway"]["terminal"],
        false
    );

    // Unrelated session B on the SAME multiplexed HTTP connection remains completely healthy!
    assert_eq!(
        conn.post(json!({"jsonrpc":"2.0","id":"pb","method":"session/prompt","params":{"sessionId":"live-ov-b","prompt":[{"type":"text","text":"ping"}]}}))
            .await,
        StatusCode::ACCEPTED
    );
    let done_b = sb.next_matching(|e| e["id"] == "pb").await;
    assert_eq!(done_b["result"]["ok"], "b-alive");

    // Reconnecting to session A with `_kit_current_turn` trims past the oversized update and
    // recovers the usable tail from retained history!
    let conn2 = harness.connect("rejoin").await;
    let mut sa2 = conn2.open_session_stream("live-ov-a").await;
    assert_eq!(
        conn2
            .post(json!({"jsonrpc":"2.0","id":3,"method":"session/resume","params":{"sessionId":"live-ov-a","replayFrom":{"type":"_kit_current_turn"}}}))
            .await,
        StatusCode::ACCEPTED
    );
    let mut saw_tail = false;
    let resumed = sa2
        .next_matching(|e| {
            if e["params"]["update"]["content"]["text"] == "tail-after-oversized" {
                saw_tail = true;
            }
            e["id"] == 3
        })
        .await;
    assert!(saw_tail, "usable tail after oversized update must replay");
    assert_eq!(
        resumed["result"]["_meta"]["kit/gateway"]["replayTruncated"],
        true
    );

    let _ = conn.delete().await;
    let _ = conn2.delete().await;
}

#[test]
fn startup_relay_payloads_are_shared_and_aggregate_relay_bytes_are_bounded() {
    let mut actor = pinned_actor("shared-relays", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "shared-relays", "configOptions": []}));
    let (writes, _rx) = mpsc::channel(8);

    let c1 = actor
        .command(
            Request::Attach {
                session: "shared-relays".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"shared-relays"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();

    // 1. Emit 8 relays of ~950 KiB each (~7.6 MiB <= 8 MiB MAX_REPLAY), draining c1's queue so
    //    live admission stays within MAX_REPLAY.
    let big_msg = "r".repeat(950 * 1024);
    for i in 0..8 {
        let reply = actor.output(json!({
            "jsonrpc": "2.0",
            "id": format!("ask-{i}"),
            "method": "elicitation/create",
            "params": {"sessionId": "shared-relays", "mode": "form", "message": big_msg}
        }));
        assert!(
            reply.is_none(),
            "relay {i} within 8 MiB budget must succeed"
        );
        let cur = actor.attachments[&c1].next;
        let _ = actor.command(
            Request::Poll {
                session: "shared-relays".into(),
                attachment: c1.clone(),
                cursor: cur,
            },
            &writes,
        );
    }
    assert_eq!(actor.client_requests.len(), 8);

    // 2. A 9th 950 KiB relay would exceed MAX_REPLAY (8 MiB) aggregate pending relay bytes ->
    //    rejected immediately toward child with -32603 pending_relay_budget_exceeded!
    let rejected = actor
        .output(json!({
            "jsonrpc": "2.0",
            "id": "ask-overflow-budget",
            "method": "elicitation/create",
            "params": {"sessionId": "shared-relays", "mode": "form", "message": big_msg}
        }))
        .expect("9th 950 KiB relay must be rejected by aggregate relay byte budget");
    assert_eq!(rejected["id"], "ask-overflow-budget");
    assert_eq!(rejected["error"]["code"], -32603);
    assert_eq!(
        rejected["error"]["data"]["reason"],
        "pending_relay_budget_exceeded"
    );
    assert_eq!(actor.client_requests.len(), 8);

    // 3. Multiple joining attachments share the exact same Arc<Value> allocations with
    //    PendingClientRequest.wire (zero deep clones) without consuming live-update headroom!
    let c2 = actor
        .command(
            Request::Attach {
                session: "shared-relays".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":2,"method":"session/resume","params":{"sessionId":"shared-relays"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();
    let c3 = actor
        .command(
            Request::Attach {
                session: "shared-relays".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({"jsonrpc":"2.0","id":3,"method":"session/resume","params":{"sessionId":"shared-relays"}})),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();

    let att2 = &actor.attachments[&c2];
    let att3 = &actor.attachments[&c3];
    // Startup reservations remain excluded from live-update byte headroom!
    assert!(att2.live_bytes() < 4096);
    assert!(att3.live_bytes() < 4096);

    let mut matched = 0usize;
    for (relay_id, req) in &actor.client_requests {
        let ev2 = att2
            .events
            .iter()
            .find(|(_, m)| m.get("id").and_then(Value::as_str) == Some(relay_id.as_str()))
            .expect("c2 has pending relay");
        let ev3 = att3
            .events
            .iter()
            .find(|(_, m)| m.get("id").and_then(Value::as_str) == Some(relay_id.as_str()))
            .expect("c3 has pending relay");
        assert!(
            Arc::ptr_eq(&req.wire, &ev2.1),
            "c2 startup relay must share Arc<Value> with PendingClientRequest.wire"
        );
        assert!(
            Arc::ptr_eq(&req.wire, &ev3.1),
            "c3 startup relay must share Arc<Value> with PendingClientRequest.wire"
        );
        matched += 1;
    }
    assert_eq!(matched, 8);
}

#[test]
fn oversized_live_update_exceeding_remaining_queue_budget_reports_frame_too_large() {
    let mut actor = default_actor("overlap-frame-limit", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "overlap-frame-limit", "configOptions": []}));
    let (writes, _child_rx) = mpsc::channel(8);

    let att = actor
        .command(
            Request::Attach {
                session: "overlap-frame-limit".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "session/resume",
                    "params": {"sessionId": "overlap-frame-limit"}
                })),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();

    // Fill the attachment's valid queue near MAX_REPLAY (8 x 900 KiB = 7.2 MiB < 8 MiB) so an
    // incoming > 1 MiB frame ALSO exceeds the remaining aggregate byte budget.
    let valid_pad = "a".repeat(900 * 1024);
    for i in 0..8 {
        actor.output(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "overlap-frame-limit",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": format!("{i}:{valid_pad}")}
                }
            }
        }));
    }
    assert!(
        actor.attachments[&att].failed.is_none(),
        "valid <= 1 MiB frames within MAX_REPLAY must stay queued"
    );

    // Emit a single > 1 MiB live update that would also push live_bytes past MAX_REPLAY.
    // Must classify as non-terminal `frame_too_large` rather than `queue_overflow` / `controller_replaced`.
    let oversized_pad = "b".repeat(MAX_HTTP_FRAME + 1024);
    actor.output(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": "overlap-frame-limit",
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": oversized_pad}
            }
        }
    }));

    let err = actor
        .command(
            Request::Poll {
                session: "overlap-frame-limit".into(),
                attachment: att,
                cursor: 0,
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(err.2, "frame_too_large");
    assert_eq!(err.data()["reason"], "frame_too_large");
    assert_eq!(err.data()["terminal"], false);
}

#[tokio::test]
async fn over_budget_request_id_rejected_at_admission_without_oversized_error_or_retiring_attachment()
 {
    use agent_client_protocol::{BoundedChannel, ChannelLimits, ConnectTo, TransportFrame};
    use futures_util::StreamExt;

    // 1) Actor rejects over-budget IDs on Send and Attach before forwarding, keeping the
    //    attachment alive; a max-budget admitted ID still fits in the frame_too_large fallback
    //    error envelope without retiring the attachment.
    let mut actor = default_actor("id-budget", Duration::from_secs(60));
    actor.session_result = Some(json!({"sessionId": "id-budget", "configOptions": []}));
    let (writes, mut child_rx) = mpsc::channel(8);

    let huge_id = "k".repeat(MAX_HTTP_FRAME - 160);
    let attach_err = actor
        .command(
            Request::Attach {
                session: "id-budget".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({
                    "jsonrpc": "2.0",
                    "id": huge_id,
                    "method": "session/resume",
                    "params": {"sessionId": "id-budget"}
                })),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(attach_err.2, "request_id_too_large");
    assert_eq!(attach_err.data()["terminal"], false);

    let att = actor
        .command(
            Request::Attach {
                session: "id-budget".into(),
                replay: ReplayMode::None,
                replace: false,
                startup: Some(json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "session/resume",
                    "params": {"sessionId": "id-budget"}
                })),
                elicitation_form: true,
            },
            &writes,
        )
        .unwrap()["attachment"]
        .as_str()
        .unwrap()
        .to_owned();

    let send_err = actor
        .command(
            Request::Send {
                session: "id-budget".into(),
                attachment: att.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": huge_id,
                    "method": "kit/session/status",
                    "params": {"sessionId": "id-budget"}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap_err();
    assert_eq!(send_err.2, "request_id_too_large");
    assert_eq!(send_err.data()["terminal"], false);
    assert!(child_rx.try_recv().is_err());
    assert!(actor.attachments[&att].failed.is_none());

    // Exact max-budget serialized ID (`"..."` = MAX_REQUEST_ID_BYTES) is admitted and its
    // oversized-response fallback error stays well within MAX_HTTP_FRAME without retiring att.
    let max_id = "m".repeat(MAX_REQUEST_ID_BYTES - 2);
    assert_eq!(
        Value::String(max_id.clone()).to_string().len(),
        MAX_REQUEST_ID_BYTES
    );
    actor
        .command(
            Request::Send {
                session: "id-budget".into(),
                attachment: att.clone(),
                message: json!({
                    "jsonrpc": "2.0",
                    "id": max_id,
                    "method": "kit/session/status",
                    "params": {"sessionId": "id-budget"}
                }),
                charge: None,
            },
            &writes,
        )
        .unwrap();
    let child_id = child_rx.try_recv().unwrap().message["id"].clone();
    actor.output(json!({
        "jsonrpc": "2.0",
        "id": child_id,
        "result": {"pad": "z".repeat(MAX_HTTP_FRAME + 1024)}
    }));
    assert!(
        actor.attachments[&att].failed.is_none(),
        "frame_too_large fallback error for admitted max-budget ID must not retire the attachment"
    );
    let polled = actor
        .command(
            Request::Poll {
                session: "id-budget".into(),
                attachment: att,
                cursor: 0,
            },
            &writes,
        )
        .unwrap();
    let fallback = polled["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|ev| ev["message"]["id"] == max_id)
        .expect("fallback error must echo admitted max-budget ID");
    assert_eq!(fallback["message"]["error"]["code"], -32603);
    assert_eq!(
        fallback["message"]["error"]["data"]["reason"],
        "frame_too_large"
    );
    assert_eq!(fallback["message"]["error"]["data"]["terminal"], false);
    assert!(fallback["message"].to_string().len() <= MAX_HTTP_FRAME);

    // 2) HTTP Connection::run rejects a moderately over-budget ID (> 4 KiB) with a normal
    //    correlated JSON-RPC error when the encoded rejection fits within 1 MiB, without
    //    dropping unrelated session controls on the same connection; only when the encoded
    //    rejection itself would exceed 1 MiB does it fail the transport without emitting a frame.
    let harness = PinnedHarness::default_mode(Duration::from_secs(60)).await;
    let source = r#"
import sys, json
def emit(v): print(json.dumps(v), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    m = req['method']
    if m == 'initialize':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':2,'info':{'name':'fake','version':'1'},'capabilities':{}}})
    elif m in ('session/new', 'session/resume'):
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'sessionId':'id-keepalive','configOptions':[]}})
    elif m == 'kit/session/status':
        emit({'jsonrpc':'2.0','id':req['id'],'result':{'settled':True}})
    elif 'id' in req:
        emit({'jsonrpc':'2.0','id':req['id'],'result':{}})
"#;
    harness.child_source("id-keepalive", source, &[]).await;

    let conn = harness.connect("id-client").await;
    let mut stream = conn.open_session_stream("id-keepalive").await;
    assert_eq!(
        conn.post(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "session/resume",
            "params": {"sessionId": "id-keepalive"}
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let _ = stream.next_matching(|e| e["id"] == 1).await;

    let fitting_over_budget_id = "o".repeat(MAX_REQUEST_ID_BYTES + 256);
    assert_eq!(
        conn.post(json!({
            "jsonrpc": "2.0",
            "id": fitting_over_budget_id,
            "method": "kit/session/status",
            "params": {"sessionId": "id-keepalive"}
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let correlated_err = stream
        .next_matching(|e| e["id"] == fitting_over_budget_id)
        .await;
    assert_eq!(correlated_err["error"]["code"], -32000);
    assert_eq!(
        correlated_err["error"]["data"]["reason"],
        "request_id_too_large"
    );
    assert_eq!(correlated_err["error"]["data"]["terminal"], false);

    // Connection and session control remain intact after the correlated rejection!
    assert_eq!(
        conn.post(json!({
            "jsonrpc": "2.0",
            "id": "still-alive",
            "method": "kit/session/status",
            "params": {"sessionId": "id-keepalive"}
        }))
        .await,
        StatusCode::ACCEPTED
    );
    let alive = stream.next_matching(|e| e["id"] == "still-alive").await;
    assert_eq!(alive["result"]["settled"], true);
    let _ = conn.delete().await;

    // 3) When the over-budget ID is so large that the encoded JSON-RPC rejection itself would
    //    exceed MAX_HTTP_FRAME, Connection::run fails the transport without emitting an oversized
    //    error frame echoing that ID.
    let connection = http_server::Connection::new(harness.gateway.clone());
    let (mut peer, endpoint) = BoundedChannel::duplex(ChannelLimits::default()).unwrap();
    let max_inbound_id = "k".repeat(MAX_HTTP_FRAME - 80);
    let frame_str = json!({
        "jsonrpc": "2.0",
        "id": max_inbound_id,
        "method": "session/list",
        "params": {}
    })
    .to_string();
    assert!(
        frame_str.len() <= MAX_HTTP_FRAME,
        "inbound request itself fits within MAX_HTTP_FRAME (len={})",
        frame_str.len()
    );
    peer.tx
        .try_send(TransportFrame::parse_json(&frame_str))
        .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(5), connection.connect_to(endpoint))
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        error.to_string().contains("request id exceeds"),
        "expected over-budget ID rejection error, got: {error}"
    );
    assert!(
        futures_util::FutureExt::now_or_never(peer.rx.next())
            .flatten()
            .is_none(),
        "connection must not emit an oversized JSON-RPC error echoing the over-budget ID"
    );
}
