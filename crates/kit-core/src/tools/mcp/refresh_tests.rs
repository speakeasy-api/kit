//! Protocol-boundary coverage: the only fake is a TCP MCP peer.
use super::*;
use serde_json::json;
use std::collections::VecDeque;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, broadcast},
    task::JoinSet,
};

mod events;

// The mutex owns a complete response snapshot and the queue of response gates.
// Only test controls write tools/fail; handlers only pop a gate and clone a
// snapshot. No guard survives socket IO or a gate wait. Cancellation can discard
// a response but cannot leave a partially changed catalog or a claimed gate.
struct PeerState {
    tools: Vec<Value>,
    scope_required: bool,
    reject_first_token: bool,
    required_resource_token: Option<&'static str>,
    fail: bool,
    gates: VecDeque<(oneshot::Receiver<()>, oneshot::Sender<()>)>,
    modern: bool,
    listen_error: Option<i64>,
    listen_gate: Option<oneshot::Receiver<()>>,
    capabilities: Value,
    listen_requests: usize,
    skills: SkillsFixture,
    events: Option<mpsc::UnboundedSender<events::Poll>>,
    sessions: Vec<LegacySession>,
    delete_gate: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
}

#[derive(Default)]
struct LegacySession {
    connected: bool,
    resource_subscriptions: std::collections::BTreeSet<String>,
}

#[derive(Default)]
struct SkillsFixture {
    name: Option<&'static str>,
    catalog: Option<Arc<[Value]>>,
    second_page: Option<Arc<[Value]>>,
    cursor_requests: Vec<Option<String>>,
    fail: bool,
    gate: Option<oneshot::Receiver<()>>,
    file_requests: usize,
    delay: Duration,
}

pub(crate) struct Peer {
    pub(super) url: String,
    state: Arc<Mutex<PeerState>>,
    notifications: broadcast::Sender<String>,
    connected: Arc<Notify>,
    requests: mpsc::UnboundedReceiver<()>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Peer {
    async fn new(tools: Vec<Value>) -> Self {
        Self::with_protocol(tools, false).await
    }

    pub(crate) async fn with_protocol(tools: Vec<Value>, modern: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let state = Arc::new(Mutex::new(PeerState {
            tools,
            scope_required: false,
            reject_first_token: false,
            required_resource_token: None,
            fail: false,
            gates: VecDeque::new(),
            modern,
            listen_error: None,
            listen_gate: None,
            capabilities: json!({"tools":{"listChanged":true},"resources":{"listChanged":true,"subscribe":true}}),
            listen_requests: 0,
            skills: SkillsFixture::default(),
            events: None,
            sessions: Vec::new(),
            delete_gate: None,
        }));
        let (notifications, _) = broadcast::channel(32);
        let connected = Arc::new(Notify::new());
        let (requests_tx, requests) = mpsc::unbounded_channel();
        let task = {
            let state = state.clone();
            let notifications = notifications.clone();
            let connected = connected.clone();
            tokio::spawn(async move {
                let mut connections = JoinSet::new();
                loop {
                    tokio::select! {
                        accepted = listener.accept() => {
                            let (stream, _) = accepted.unwrap();
                            connections.spawn(serve(stream, state.clone(), notifications.subscribe(), connected.clone(), requests_tx.clone()));
                        }
                        _ = connections.join_next(), if !connections.is_empty() => {}
                    }
                }
            })
        };
        Self {
            url,
            state,
            notifications,
            connected,
            requests,
            task,
        }
    }

    pub(crate) async fn advertise_skills(&self, name: &'static str) {
        let mut state = self.state.lock().await;
        state.capabilities["extensions"] = json!({agentkit_mcp::MCP_SKILLS_EXTENSION_ID: {}});
        state.skills.name = Some(name);
    }

    async fn set(&self, tools: Vec<Value>, method: &str) {
        self.state.lock().await.tools = tools;
        self.notify(method);
    }

    async fn current_subscriptions(&self) -> std::collections::BTreeSet<String> {
        self.state
            .lock()
            .await
            .sessions
            .last()
            .unwrap()
            .resource_subscriptions
            .clone()
    }

    async fn connected_session(&self) -> usize {
        let session = self.state.lock().await.sessions.len() - 1;
        eventually(async || self.state.lock().await.sessions[session].connected).await;
        session
    }

    pub(crate) fn resource_updated(&self) {
        self.notifications.send(json!({"jsonrpc":"2.0","method":"notifications/resources/updated","params":{"uri":"test://messages"}}).to_string()).unwrap();
    }

    fn notify(&self, method: &str) {
        self.notifications
            .send(json!({"jsonrpc":"2.0","method":method}).to_string())
            .unwrap();
    }

    pub(super) async fn block_next(&self) -> (oneshot::Sender<()>, oneshot::Receiver<()>) {
        let (tx, rx) = oneshot::channel();
        let (closed_tx, closed_rx) = oneshot::channel();
        self.state.lock().await.gates.push_back((rx, closed_tx));
        (tx, closed_rx)
    }

    async fn requested(&mut self) {
        tokio::time::timeout(Duration::from_secs(15), self.requests.recv())
            .await
            .unwrap()
            .unwrap();
    }
}

async fn wait_for_response_gate(state: &Mutex<PeerState>) {
    let gate = state.lock().await.gates.pop_front();
    if let Some((release, started)) = gate {
        let _ = started.send(());
        let _ = release.await;
    }
}

async fn response(stream: &mut TcpStream, status: &str, body: Option<Value>) {
    session_response(stream, status, body, None).await;
}

async fn session_response(
    stream: &mut TcpStream,
    status: &str,
    body: Option<Value>,
    session: Option<usize>,
) {
    let session_header = session
        .map(|id| format!("Mcp-Session-Id: {id}\r\n"))
        .unwrap_or_default();
    let body = body.map(|v| v.to_string()).unwrap_or_default();
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n{session_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    // Runtime cancellation is allowed to close a response connection.
    let _ = stream.write_all(format!("{header}{body}").as_bytes()).await;
}

async fn serve(
    mut stream: TcpStream,
    state: Arc<Mutex<PeerState>>,
    mut notifications: broadcast::Receiver<String>,
    connected: Arc<Notify>,
    requests: mpsc::UnboundedSender<()>,
) {
    let mut bytes = Vec::new();
    let header_end = loop {
        let mut chunk = [0; 4096];
        let n = stream.read(&mut chunk).await.unwrap();
        if n == 0 {
            return;
        }
        bytes.extend_from_slice(&chunk[..n]);
        if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            break end + 4;
        }
        assert!(bytes.len() < 65_536, "oversized HTTP headers");
    };
    let header = String::from_utf8(bytes[..header_end].to_vec()).unwrap();
    let path = header.split_whitespace().nth(1).unwrap();
    let origin = format!("http://{}", stream.local_addr().unwrap());
    let metadata = match path {
        // Public initialization does not advertise a 401 challenge. Allow
        // restore to discover its issuer through the standard resource URL.
        "/.well-known/oauth-protected-resource/mcp" => Some(json!({
            "resource":format!("{origin}/mcp"), "authorization_servers":[origin]
        })),
        "/resource-metadata" | "/.well-known/oauth-protected-resource/private" => Some(json!({
            "resource":format!("{origin}/private"), "authorization_servers":[origin]
        })),
        "/.well-known/oauth-authorization-server" => Some(json!({
            "issuer":origin, "authorization_endpoint":format!("{origin}/authorize"),
            "token_endpoint":format!("{origin}/token"), "response_types_supported":["code"],
            "code_challenge_methods_supported":["S256"]
        })),
        "/token" => {
            wait_for_response_gate(&state).await;
            if std::mem::take(&mut state.lock().await.reject_first_token) {
                return response(
                    &mut stream,
                    "200 OK",
                    Some(json!({
                        "access_token":"expired-login", "token_type":"Bearer",
                        "refresh_token":"refresh-login", "expires_in":3600, "scope":"mcp.connect"
                    })),
                )
                .await;
            }
            Some(
                json!({"access_token":"test-login", "token_type":"Bearer", "expires_in":3600, "scope":"mcp.connect"}),
            )
        }
        "/private"
            if !header
                .to_ascii_lowercase()
                .contains("authorization: bearer test-login") =>
        {
            wait_for_response_gate(&state).await;
            let challenge = format!(
                "HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer resource_metadata=\"{origin}/resource-metadata\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(challenge.as_bytes()).await;
            return;
        }
        _ => None,
    };
    if metadata.is_some() {
        response(&mut stream, "200 OK", metadata).await;
        return;
    }
    let session = header.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.eq_ignore_ascii_case("mcp-session-id")
            .then(|| value.trim().parse::<usize>().unwrap())
    });
    if header.starts_with("GET ") {
        if state.lock().await.modern {
            response(&mut stream, "405 Method Not Allowed", None).await;
            return;
        }
        stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n").await.unwrap();
        let session = session.expect("legacy SSE requires an MCP session");
        state.lock().await.sessions[session].connected = true;
        connected.notify_one();
        loop {
            tokio::select! {
                notification = notifications.recv() => {
                    let Ok(notification) = notification else { return; };
                    let message: Value = serde_json::from_str(&notification).unwrap();
                    if message["method"] == "notifications/resources/updated" {
                        let state = state.lock().await;
                        let uri = message["params"]["uri"].as_str().unwrap();
                        if session + 1 != state.sessions.len()
                            || !state.sessions[session].resource_subscriptions.contains(uri)
                        {
                            continue;
                        }
                    }
                    if stream.write_all(format!("event: message\ndata: {notification}\n\n").as_bytes()).await.is_err() { return; }
                }
                read = stream.read_u8() => { if read.is_err() { return; } }
            }
        }
    }
    if header.starts_with("DELETE ") {
        let gate = state.lock().await.delete_gate.take();
        if let Some((started, release)) = gate {
            let _ = started.send(());
            let _ = release.await;
        }
        response(&mut stream, "200 OK", None).await;
        return;
    }
    let length = header
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap_or(0);
    while bytes.len() < header_end + length {
        let mut chunk = [0; 4096];
        let n = stream.read(&mut chunk).await.unwrap();
        if n == 0 {
            return;
        }
        bytes.extend_from_slice(&chunk[..n]);
    }
    let request: Value = serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
    let Some(id) = request.get("id") else {
        response(&mut stream, "202 Accepted", None).await;
        return;
    };
    let method = request["method"].as_str().unwrap();
    if matches!(method, "resources/read" | "resources/list")
        && let Some(token) = state.lock().await.required_resource_token
        && !header
            .to_ascii_lowercase()
            .contains(&format!("authorization: bearer {token}"))
    {
        let _ = stream.write_all(b"HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer error=\"invalid_token\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
        return;
    }
    let mut new_session = None;
    let result = match method {
        "server/discover" => {
            if !state.lock().await.modern {
                response(&mut stream, "200 OK", Some(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"legacy peer"}}))).await;
                return;
            }
            json!({"resultType":"complete","supportedVersions":["2026-07-28"],"capabilities":state.lock().await.capabilities.clone(),"ttlMs":0,"cacheScope":"private"})
        }
        "subscriptions/listen" => {
            let (error, gate) = {
                let mut state = state.lock().await;
                state.listen_requests += 1;
                (state.listen_error, state.listen_gate.take())
            };
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            if let Some(code) = error {
                response(
                    &mut stream,
                    "200 OK",
                    Some(json!({"jsonrpc":"2.0","id":id,
                    "error":{"code":code,"message":"listen rejected"}})),
                )
                .await;
                connected.notify_one();
                return;
            }
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n").await.unwrap();
            let ack = json!({"jsonrpc":"2.0","method":"notifications/subscriptions/acknowledged","params":{"_meta":{"io.modelcontextprotocol/subscriptionId":id},"notifications":request["params"]["notifications"]}});
            stream
                .write_all(format!("event: message\ndata: {ack}\n\n").as_bytes())
                .await
                .unwrap();
            connected.notify_one();
            while let Ok(notification) = notifications.recv().await {
                if notification == "disconnect" {
                    return;
                }
                let mut notification: Value = serde_json::from_str(&notification).unwrap();
                if notification["params"].is_null() {
                    notification["params"] = json!({});
                }
                if notification["method"] == "notifications/resources/updated"
                    && !request["params"]["notifications"]["resourceSubscriptions"]
                        .as_array()
                        .is_some_and(|uris| uris.contains(&notification["params"]["uri"]))
                {
                    continue;
                }
                notification["params"]["_meta"] =
                    json!({"io.modelcontextprotocol/subscriptionId":id});
                if stream
                    .write_all(format!("event: message\ndata: {notification}\n\n").as_bytes())
                    .await
                    .is_err()
                {
                    return;
                }
            }
            return;
        }
        "initialize" => {
            let mut state = state.lock().await;
            new_session = Some(state.sessions.len());
            state.sessions.push(LegacySession::default());
            json!({"protocolVersion":"2025-11-25","capabilities":state.capabilities.clone(),"serverInfo":{"name":"refresh-peer","version":"1"}})
        }
        "resources/list" => json!({"resources":[{"uri":"test://messages","name":"messages"}]}),
        "resources/templates/list" => json!({"resourceTemplates":[]}),
        "skills/list" => {
            let cursor = request["params"]["cursor"].as_str().map(str::to_owned);
            let (name, catalog, second_page, fail, gate, delay) = {
                let mut state = state.lock().await;
                state.skills.cursor_requests.push(cursor.clone());
                (
                    state.skills.name,
                    state.skills.catalog.clone(),
                    state.skills.second_page.clone(),
                    state.skills.fail,
                    state.skills.gate.take(),
                    state.skills.delay,
                )
            };
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            if fail || name.is_none() {
                response(
                    &mut stream,
                    "200 OK",
                    Some(json!({"jsonrpc":"2.0","id":id,
                    "error":{"code":-32603,"message":"no skills inventory"}})),
                )
                .await;
                return;
            }
            if let Some(catalog) = catalog {
                match (cursor.as_deref(), second_page) {
                    (None, Some(_)) => {
                        json!({"resultType":"complete","skills":catalog.as_ref(),"nextCursor":"second"})
                    }
                    (None, None) => json!({"resultType":"complete","skills":catalog.as_ref()}),
                    (Some("second"), Some(page)) if !page.is_empty() => {
                        json!({"resultType":"complete","skills":page.as_ref()})
                    }
                    _ => {
                        response(&mut stream, "200 OK", Some(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32603,"message":"continuation failed"}}))).await;
                        return;
                    }
                }
            } else {
                let name = name.unwrap();
                match cursor.as_deref() {
                    None => {
                        json!({"resultType":"complete","skills":[remote_skill(name)],"nextCursor":"second"})
                    }
                    Some("second") => {
                        if let Some(catalog) = second_page {
                            json!({"resultType":"complete","skills":catalog.as_ref()})
                        } else {
                            json!({"resultType":"complete","skills":[remote_skill(&format!("{name}-second"))]})
                        }
                    }
                    Some(other) => panic!("unexpected skill cursor: {other}"),
                }
            }
        }
        "resources/read" => {
            state.lock().await.skills.file_requests += 1;
            json!({"contents":[{"uri":request["params"]["uri"],"mimeType":"text/plain","text":"Hello from the subscribed resource"}]})
        }
        "resources/subscribe" | "resources/unsubscribe" => {
            let uri = request["params"]["uri"].as_str().unwrap().to_owned();
            let mut state = state.lock().await;
            let state = &mut state.sessions
                [session.expect("resource subscription requires an MCP session")];
            if request["method"] == "resources/subscribe" {
                state.resource_subscriptions.insert(uri);
            } else {
                state.resource_subscriptions.remove(&uri);
            }
            json!({})
        }
        "tools/list" => {
            if state.lock().await.scope_required {
                let challenge = format!(
                    "HTTP/1.1 403 Forbidden\r\nWWW-Authenticate: Bearer error=\"insufficient_scope\", scope=\"projects.read\", resource_metadata=\"{origin}/resource-metadata\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(challenge.as_bytes()).await;
                return;
            }
            let (tools, fail, gate) = {
                let mut state = state.lock().await;
                (state.tools.clone(), state.fail, state.gates.pop_front())
            };
            let _ = requests.send(());
            if let Some((gate, closed)) = gate {
                tokio::select! {
                    _ = gate => {},
                    _ = stream.read_u8() => {
                        let _ = closed.send(());
                        return;
                    }
                }
            }
            if fail {
                response(&mut stream, "200 OK", Some(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32603,"message":"catalog temporarily unavailable"}}))).await;
                return;
            }
            json!({"resultType":"complete","tools":tools})
        }
        "events/list" => {
            assert!(
                state.lock().await.events.is_some(),
                "events/list sent to an unadvertised peer"
            );
            events::list(&request, &header)
        }
        "events/poll" => {
            let sender = state.lock().await.events.clone().unwrap();
            let Some(result) =
                events::poll(&mut stream, sender, request["params"].clone(), &header).await
            else {
                return;
            };
            result
        }
        "tools/call" => json!({"content":[{"type":"text","text":"ordinary RPC works"}],
            "structuredContent":{"called":request["params"]["name"]},"isError":false}),
        "prompts/list" => json!({"resultType":"complete","prompts":[]}),
        "ping" => json!({}),
        other => panic!("unexpected MCP request: {other}"),
    };
    session_response(
        &mut stream,
        "200 OK",
        Some(json!({"jsonrpc":"2.0","id":id,"result":result})),
        new_session,
    )
    .await;
}

fn validate_search(runtime: &McpRuntime, response: &Value) {
    let tool = ToolSearch::new(runtime.clone(), std::env::temp_dir());
    jsonschema::validator_for(tool.spec.output_schema.as_ref().unwrap())
        .unwrap()
        .validate(response)
        .unwrap();
}

fn tool(name: &str, kind: &str) -> Value {
    json!({"name":name,"description":format!("{name} fixture"),"inputSchema":{"type":"object","properties":{"value":{"type":kind}}}})
}

fn config(path: &Path, peers: &[(&str, &Peer)]) {
    let servers = peers
        .iter()
        .map(|(name, peer)| ((*name).to_owned(), json!({"url":peer.url})))
        .collect::<Map<_, _>>();
    std::fs::write(path, json!({"mcpServers":servers}).to_string()).unwrap();
}

pub(crate) async fn runtime(path: &Path, peers: &[(&str, &Peer)]) -> McpRuntime {
    config(path, peers);
    let runtime = connect(Some(path), &[], false, CredentialStorage::Memory)
        .await
        .unwrap();
    runtime
        .initialize_servers(
            &peers
                .iter()
                .map(|(name, _)| (*name).to_owned())
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
    for (_, peer) in peers {
        tokio::time::timeout(Duration::from_secs(15), peer.connected.notified())
            .await
            .unwrap();
    }
    runtime
}

async fn eventually(mut condition: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if condition().await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("catalog did not reach the expected state");
}

fn schema(runtime: &McpRuntime, name: &str) -> Option<Value> {
    runtime
        .catalog()
        .get(&ToolName::new(name))
        .map(|entry| entry.spec().input_schema.clone())
}

#[tokio::test]
async fn modern_and_legacy_notifications_publish_add_remove_and_schema_changes() {
    for modern in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let peer = Peer::with_protocol(vec![tool("alpha", "string")], modern).await;
        let runtime = runtime(&directory.path().join("mcp.json"), &[("remote", &peer)]).await;
        assert!(schema(&runtime, "mcp_remote_alpha").is_some());
        peer.set(
            vec![tool("alpha", "integer"), tool("beta", "string")],
            "notifications/tools/list_changed",
        )
        .await;
        // Observe publication directly: a search must not be needed to drive refresh.
        eventually(async || {
            schema(&runtime, "mcp_remote_beta").is_some()
                && schema(&runtime, "mcp_remote_alpha").unwrap()["properties"]["value"]["type"]
                    == "integer"
        })
        .await;
        peer.set(
            vec![tool("beta", "boolean")],
            "notifications/tools/list_changed",
        )
        .await;
        eventually(async || {
            schema(&runtime, "mcp_remote_alpha").is_none()
                && schema(&runtime, "mcp_remote_beta").unwrap()["properties"]["value"]["type"]
                    == "boolean"
        })
        .await;
        let found = runtime.search("beta").await.unwrap();
        assert_eq!(found["servers"][0]["tools"][0]["name"], "mcp_remote_beta");
        let status = runtime.search("mcp").await.unwrap();
        validate_search(&runtime, &found);
        validate_search(&runtime, &status);
        if modern {
            let subscription = &status["servers"][0]["subscription"];
            assert_eq!(subscription["state"], "active");
            assert_eq!(subscription["requested"]["toolsListChanged"], true);
            assert_eq!(subscription["acknowledged"]["toolsListChanged"], true);
        } else {
            assert!(status["servers"][0].get("subscription").is_none());
        }
    }
}

#[tokio::test]
async fn failed_refresh_retains_last_good_catalog_and_retries_without_new_notification() {
    let directory = tempfile::tempdir().unwrap();
    let peer = Peer::new(vec![tool("alpha", "string")]).await;
    let runtime = runtime(&directory.path().join("mcp.json"), &[("remote", &peer)]).await;
    peer.state.lock().await.fail = true;
    peer.set(
        vec![tool("beta", "string")],
        "notifications/tools/list_changed",
    )
    .await;
    eventually(async || {
        let found = runtime.search("mcp").await.unwrap();
        validate_search(&runtime, &found);
        found["servers"][0]["catalog_stale"] == true
            && found["servers"][0]["catalog_error"].is_string()
    })
    .await;
    assert!(schema(&runtime, "mcp_remote_alpha").is_some());
    assert!(schema(&runtime, "mcp_remote_beta").is_none());
    peer.state.lock().await.fail = false;
    eventually(async || {
        schema(&runtime, "mcp_remote_beta").is_some()
            && schema(&runtime, "mcp_remote_alpha").is_none()
    })
    .await;
    eventually(async || {
        let found = runtime.search("mcp").await.unwrap();
        found["servers"][0]["catalog_stale"] != true
            && found["servers"][0]["catalog_error"].is_null()
    })
    .await;
}

#[tokio::test]
async fn notification_during_fetch_is_not_lost_and_slow_peer_does_not_block_other_work() {
    let directory = tempfile::tempdir().unwrap();
    let mut slow = Peer::new(vec![tool("alpha", "string")]).await;
    let fast = Peer::new(vec![tool("other", "string")]).await;
    let runtime = runtime(
        &directory.path().join("mcp.json"),
        &[("slow", &slow), ("fast", &fast)],
    )
    .await;
    slow.requested().await; // initial tools/list
    let (release, _closed) = slow.block_next().await;
    slow.set(
        vec![tool("intermediate", "string")],
        "notifications/tools/list_changed",
    )
    .await;
    slow.requested().await;
    let slow_connection = runtime
        .inner
        .manager
        .lock()
        .await
        .connected_server(&McpServerId::new("slow"))
        .unwrap()
        .connection();
    let before = slow_connection.catalog_revision();
    slow.set(
        vec![tool("final", "boolean")],
        "notifications/tools/list_changed",
    )
    .await;
    // Wait for the public connection invalidation revision, not merely the
    // fake peer's write. This proves the second notification was processed
    // while the first tools/list response is still withheld.
    eventually(async || slow_connection.catalog_revision() > before).await;
    fast.set(
        vec![tool("fresh", "string")],
        "notifications/tools/list_changed",
    )
    .await;
    // The blocked socket remains blocked throughout both assertions. Timeouts
    // are deadlock guards, not performance or exact-work-count assertions.
    eventually(async || schema(&runtime, "mcp_fast_fresh").is_some()).await;
    let found = tokio::time::timeout(Duration::from_secs(15), runtime.search("alpha"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found["servers"][0]["tools"][0]["name"], "mcp_slow_alpha");
    release.send(()).unwrap();
    eventually(async || {
        schema(&runtime, "mcp_slow_final").is_some()
            && schema(&runtime, "mcp_slow_intermediate").is_none()
            && schema(&runtime, "mcp_slow_alpha").is_none()
    })
    .await;
}

#[tokio::test]
async fn config_replacement_fences_an_inflight_old_catalog() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("mcp.json");
    let mut old = Peer::new(vec![tool("original", "string")]).await;
    let replacement = Peer::new(vec![tool("replacement", "boolean")]).await;
    let runtime = runtime(&path, &[("remote", &old)]).await;
    old.requested().await;
    let (_release, closed) = old.block_next().await;
    old.set(
        vec![tool("obsolete", "string")],
        "notifications/tools/list_changed",
    )
    .await;
    old.requested().await;
    config(&path, &[("remote", &replacement)]);
    tokio::time::timeout(Duration::from_secs(15), runtime.reload_config())
        .await
        .unwrap()
        .unwrap();
    runtime
        .initialize_servers(&["remote".to_owned()])
        .await
        .unwrap();
    eventually(async || schema(&runtime, "mcp_remote_replacement").is_some()).await;
    tokio::time::timeout(Duration::from_secs(15), closed)
        .await
        .expect("replacement must cancel the stale HTTP request")
        .unwrap();
    // After cancellation settles, verify replacement notifications still publish.
    tokio::time::timeout(Duration::from_secs(15), replacement.connected.notified())
        .await
        .unwrap();
    replacement
        .set(
            vec![tool("replacement", "integer")],
            "notifications/tools/list_changed",
        )
        .await;
    eventually(async || {
        schema(&runtime, "mcp_remote_replacement").unwrap()["properties"]["value"]["type"]
            == "integer"
    })
    .await;
    assert!(schema(&runtime, "mcp_remote_obsolete").is_none());
    assert!(schema(&runtime, "mcp_remote_original").is_none());
}

#[tokio::test]
async fn dropping_runtime_during_refresh_releases_its_ownership() {
    let directory = tempfile::tempdir().unwrap();
    let mut peer = Peer::new(vec![tool("alpha", "string")]).await;
    let runtime = runtime(&directory.path().join("mcp.json"), &[("remote", &peer)]).await;
    peer.requested().await;
    let (_release, closed) = peer.block_next().await;
    peer.set(
        vec![tool("beta", "string")],
        "notifications/tools/list_changed",
    )
    .await;
    peer.requested().await;
    let weak = Arc::downgrade(&runtime.inner);
    drop(runtime);
    eventually(async || weak.upgrade().is_none()).await;
    tokio::time::timeout(Duration::from_secs(15), closed)
        .await
        .expect("dropping the runtime must cancel its in-flight HTTP refresh")
        .unwrap();
}

async fn invoke_discovery(tool: &dyn Tool, input: Value) -> Result<Value, ToolError> {
    invoke_as(tool, "refresh-test", input).await
}

async fn invoke_as(tool: &dyn Tool, session: &str, input: Value) -> Result<Value, ToolError> {
    use agentkit_core::{SessionId, TurnId};
    use agentkit_tools_core::{AllowAllPermissions, OwnedToolContext};
    let context = OwnedToolContext {
        session_id: SessionId::new(session),
        turn_id: TurnId::new("turn"),
        metadata: MetadataMap::new(),
        permissions: Arc::new(AllowAllPermissions),
        resources: Arc::new(()),
        cancellation: None,
        execution_scope: None,
        approved_request: None,
    };
    let result = tool
        .invoke(
            ToolRequest::new(
                "discovery",
                tool.spec().name.clone(),
                input,
                session,
                "turn",
            ),
            &mut context.borrowed(),
        )
        .await?;
    let ToolOutput::Structured(value) = result.result.output else {
        panic!("expected structured discovery output");
    };
    Ok(value)
}

fn callback(pending: &Value) -> url::Url {
    let url = url::Url::parse(pending["url"].as_str().unwrap()).unwrap();
    let params = url.query_pairs().collect::<BTreeMap<_, _>>();
    let mut callback = url::Url::parse(&params["redirect_uri"]).unwrap();
    callback
        .query_pairs_mut()
        .append_pair("state", &params["state"])
        .append_pair("code", "test-code");
    callback
}

async fn sign_in(peer: &Peer) -> (tempfile::TempDir, McpRuntime, AuthTool) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("mcp.json");

    let config = json!({"mcpServers":{"remote":{
        "url":peer.url.replace("/mcp", "/private"),
        "auth":{"type":"oauth", "clientId":"kit-client"}
    }}});
    std::fs::write(&path, config.to_string()).unwrap();
    let runtime = connect(
        Some(&path),
        &[],
        true,
        CredentialStorage::Filesystem(directory.path().join("oauth")),
    )
    .await
    .unwrap();
    let auth = AuthTool::new(runtime.clone());
    let pending = invoke_discovery(&auth, json!({"name":"remote"}))
        .await
        .unwrap();
    reqwest::get(callback(&pending))
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    eventually(async || !runtime.inner.pending.lock().await.contains_key("remote")).await;
    (directory, runtime, auth)
}

#[tokio::test]
async fn catalog_scope_rejection_requests_browser_consent_with_the_required_scope() {
    let peer = Peer::new(vec![tool("inspect", "string")]).await;
    // Initialization rejects the first token with a plain 401. The refreshed
    // token passes initialization but tools/list requires additional scope.
    peer.state.lock().await.reject_first_token = true;
    peer.state.lock().await.scope_required = true;
    let (_directory, runtime, auth) = sign_in(&peer).await;
    assert!(matches!(
        runtime.inner.servers.read().await["remote"].status,
        ServerStatus::AuthenticationRequired
    ));
    assert_incremental_consent(&auth).await;
}

#[tokio::test]
async fn catalog_consent_after_restart_preserves_stored_grant() {
    let peer = Peer::new(vec![tool("inspect", "string")]).await;
    let (directory, runtime, auth) = sign_in(&peer).await;
    assert!(schema(&runtime, "mcp_remote_inspect").is_some());
    drop((auth, runtime));

    peer.state.lock().await.scope_required = true;
    let path = directory.path().join("mcp.json");
    let storage = CredentialStorage::Filesystem(directory.path().join("oauth"));
    let restarted = connect(Some(&path), &[], true, storage).await.unwrap();
    assert_incremental_consent(&AuthTool::new(restarted)).await;
}

async fn assert_incremental_consent(auth: &AuthTool) {
    let retry = invoke_discovery(auth, json!({"name":"remote"}))
        .await
        .unwrap();
    assert_eq!(retry["status"], "pending");
    let url = url::Url::parse(retry["url"].as_str().unwrap()).unwrap();
    let params = url.query_pairs().collect::<BTreeMap<_, _>>();
    let scopes = params["scope"].split_whitespace().collect::<BTreeSet<_>>();
    assert!(scopes.contains("mcp.connect"));
    assert!(scopes.contains("projects.read"));
}

#[tokio::test]
async fn oauth_survives_failed_initial_discovery_and_retries_without_browser() {
    let peer = Peer::new(vec![tool("inspect", "string")]).await;
    peer.state.lock().await.fail = true;
    let (_directory, runtime, auth) = sign_in(&peer).await;
    let servers = runtime.inner.servers.read().await;
    assert!(matches!(servers["remote"].status, ServerStatus::Error(_)));
    drop(servers);
    let owner = runtime.inner.oauth_sessions.lock().await["remote"].clone();
    peer.state.lock().await.fail = false;
    let retry = invoke_discovery(&auth, json!({"name":"remote"}))
        .await
        .unwrap();
    assert_eq!(retry["status"], "authenticated");
    assert!(Arc::ptr_eq(
        &owner,
        &runtime.inner.oauth_sessions.lock().await["remote"]
    ));
    assert!(schema(&runtime, "mcp_remote_inspect").is_some());
}

#[tokio::test]
async fn auth_actions_replace_a_live_login_and_clear_it_across_restarts() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("mcp.json");
    let peer = Peer::new(vec![tool("inspect", "string")]).await;
    let private = json!({"url":peer.url.replace("/mcp", "/private"), "auth":{"type":"oauth", "clientId":"kit-client"}});
    let mut other = private.clone();
    other["auth"]["clientId"] = json!("separate-client");
    let config = json!({"mcpServers":{"remote":private,"alias":private,"other":other}}).to_string();
    std::fs::write(&path, &config).unwrap();
    let storage = CredentialStorage::Filesystem(directory.path().join("oauth"));
    let runtime = connect(Some(&path), &[], true, storage.clone())
        .await
        .unwrap();
    let auth = AuthTool::new(runtime.clone());
    let login = async |name: &str, action: &str| {
        let pending = invoke_discovery(&auth, json!({"name":name,"action":action}))
            .await
            .unwrap();
        assert_eq!(pending["status"], "pending");
        if action == "reauthenticate" {
            let url = url::Url::parse(pending["url"].as_str().unwrap()).unwrap();
            assert!(url.query_pairs().any(|(key, value)| {
                key == "scope"
                    && value
                        .split_whitespace()
                        .any(|scope| scope == "projects.read")
            }));
        }
        let registration = runtime.inner.pending.lock().await[name].clone();
        let gate = runtime.operation_gate(name).await;
        let busy = gate.read().await;
        reqwest::get(callback(&pending))
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert_eq!(
            registration.response(name).await.unwrap(),
            json!({"server":name,"status":"pending","connecting":true})
        );
        drop(busy);
        eventually(async || {
            matches!(
                runtime.inner.servers.read().await[name].status,
                ServerStatus::Connected
            )
        })
        .await;
    };
    login("remote", "authenticate").await;
    login("other", "authenticate").await;
    let other = runtime.inner.oauth_sessions.lock().await["other"].clone();
    let old = runtime.inner.oauth_sessions.lock().await["remote"].clone();
    assert_eq!(
        invoke_discovery(&auth, json!({"name":"remote"}))
            .await
            .unwrap()["status"],
        "authenticated"
    );
    let mut protected = connect_auth_request("remote");
    protected
        .challenge
        .insert("required_scope".into(), json!("projects.read"));
    runtime
        .inner
        .challenges
        .lock()
        .await
        .insert("remote".into(), protected);
    login("remote", "reauthenticate").await;
    assert!(!old.login.as_ref().unwrap().valid().await.unwrap());
    runtime.search("mcp").await.unwrap();
    assert!(
        runtime
            .inner
            .oauth_sessions
            .lock()
            .await
            .contains_key("alias")
    );
    let clear = json!({"name":"remote","action":"clear"});
    // A failed delete must leave the current connection and owner usable.
    let current = runtime.inner.oauth_sessions.lock().await["remote"].clone();
    let store = directory.path().join("oauth");
    let backup = directory.path().join("saved-store");
    std::fs::rename(&store, &backup).unwrap();
    std::fs::write(&store, "not a directory").unwrap();
    assert!(invoke_discovery(&auth, clear.clone()).await.is_err());
    assert!(current.check_usable().is_ok());
    assert!(
        runtime
            .inner
            .manager
            .lock()
            .await
            .connected_server(&McpServerId::new("remote"))
            .is_some()
    );
    std::fs::remove_file(&store).unwrap();
    std::fs::rename(&backup, &store).unwrap();

    // An admitted alias operation can finish, but cannot delay sign-out in
    // another process. Release its gate only after the shared grant is gone.
    let gate = runtime.operation_gate("alias").await;
    let busy = gate.read().await;
    let (cleared, ()) = tokio::join!(invoke_discovery(&auth, clear.clone()), async {
        eventually(async || !current.login.as_ref().unwrap().valid().await.unwrap()).await;
        drop(busy);
    });
    assert_eq!(
        cleared.unwrap(),
        json!({"server":"remote","status":"cleared","affected_servers":["alias", "remote"]})
    );
    assert!(
        runtime
            .inner
            .manager
            .lock()
            .await
            .connected_server(&McpServerId::new("remote"))
            .is_none()
    );
    assert!(
        !runtime
            .inner
            .oauth_sessions
            .lock()
            .await
            .contains_key("remote")
    );
    assert!(Arc::ptr_eq(
        &other,
        &runtime.inner.oauth_sessions.lock().await["other"]
    ));
    runtime.initialize_uninitialized().await.unwrap();
    assert!(matches!(
        runtime.inner.servers.read().await["remote"].status,
        ServerStatus::AuthenticationRequired
    ));
    // A saved registration without a usable token must still permit ordinary
    // sign-in after the anonymous probe returns a challenge.
    let authority = runtime.inner.servers.read().await["remote"]
        .authority(&storage)
        .unwrap();
    let credentials::Claim::Owned(expired) =
        authority.claim(credentials::Intent::Replace).await.unwrap()
    else {
        panic!("expected pending claim")
    };
    expired
        .commit(rmcp::transport::auth::StoredCredentials::new(
            "kit-client".into(),
            None,
            vec![],
            None,
        ))
        .await
        .unwrap();
    let pending = invoke_discovery(&auth, json!({"name":"remote"}))
        .await
        .unwrap();
    assert_eq!(pending["status"], "pending");
    let flow = runtime.inner.pending.lock().await["remote"]
        .identity
        .clone();
    invoke_discovery(&auth, clear.clone()).await.unwrap();
    eventually(async || flow.check().is_err()).await;
    assert!(
        !runtime
            .inner
            .oauth_sessions
            .lock()
            .await
            .contains_key("alias")
    );
    assert!(!runtime.inner.pending.lock().await.contains_key("remote"));
    // A second runtime sees only the pending claim, never the first
    // browser URL. It can replace that flow or clear during an exchange.
    let second = connect(Some(&path), &[], true, storage.clone())
        .await
        .unwrap();
    let second_auth = AuthTool::new(second.clone());
    let pending = invoke_discovery(&auth, json!({"name":"remote"}))
        .await
        .unwrap();
    let elsewhere = invoke_discovery(&second_auth, json!({"name":"alias"}))
        .await
        .unwrap();
    assert_eq!(elsewhere["status"], "pending");
    assert_eq!(elsewhere["owned_by_current_runtime"], false);
    assert!(elsewhere.get("url").is_none());
    // Wait for the first flow to enter its callback loop. Otherwise replacement
    // can invalidate the claim before the listener starts accepting requests.
    let mut probe = callback(&pending);
    probe.set_query(None);
    let response = tokio::time::timeout(Duration::from_secs(10), reqwest::get(probe))
        .await
        .expect("first callback listener did not respond")
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
    let replacement = invoke_discovery(
        &second_auth,
        json!({"name":"alias","action":"reauthenticate"}),
    )
    .await
    .unwrap();
    assert_ne!(pending["url"], replacement["url"]);
    let rejected = reqwest::get(callback(&pending)).await.unwrap();
    assert_eq!(rejected.status(), reqwest::StatusCode::BAD_REQUEST);
    let still_pending = invoke_discovery(&second_auth, json!({"name":"alias"}))
        .await
        .unwrap();
    assert_eq!(still_pending["url"], replacement["url"]);
    let (release, started) = peer.block_next().await;
    let browser = tokio::spawn(reqwest::get(callback(&replacement)));
    tokio::time::timeout(Duration::from_secs(10), started)
        .await
        .unwrap()
        .unwrap();
    invoke_discovery(&auth, clear).await.unwrap();
    release.send(()).unwrap();
    assert_eq!(
        browser.await.unwrap().unwrap().status(),
        reqwest::StatusCode::BAD_REQUEST
    );
    drop(second_auth);
    drop(second);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), config);
    drop(auth);
    drop(runtime);
    let restarted = connect(Some(&path), &[], true, storage).await.unwrap();
    restarted.initialize_uninitialized().await.unwrap();
    let servers = restarted.inner.servers.read().await;
    assert!(matches!(
        servers["remote"].status,
        ServerStatus::AuthenticationRequired
    ));
    assert!(matches!(servers["other"].status, ServerStatus::Connected));
}

#[tokio::test]
async fn schema_reference_is_invalidated_by_a_live_catalog_change() {
    let directory = tempfile::tempdir().unwrap();
    let mut original = tool("inspect", "string");
    original["inputSchema"]["description"] = json!("large schema description ".repeat(1800));
    let peer = Peer::new(vec![original.clone()]).await;
    let runtime = runtime(&directory.path().join("mcp.json"), &[("remote", &peer)]).await;
    let search = ToolSearch::new(runtime.clone(), directory.path().into());
    let walker = ToolSchema::new(runtime.clone(), directory.path().into());
    let found = invoke_discovery(&search, json!({"query":"inspect"}))
        .await
        .unwrap();
    let reference = found["servers"][0]["tools"][0]["schema_ref"].clone();
    assert!(reference.is_string());
    invoke_discovery(&walker, json!({"schema_ref":reference}))
        .await
        .unwrap();
    original["inputSchema"]["properties"]["value"]["type"] = json!("integer");
    peer.set(vec![original], "notifications/tools/list_changed")
        .await;
    eventually(async || {
        schema(&runtime, "mcp_remote_inspect").unwrap()["properties"]["value"]["type"] == "integer"
    })
    .await;
    assert!(
        invoke_discovery(&walker, json!({"schema_ref":reference}))
            .await
            .is_err()
    );
    let found = invoke_discovery(&search, json!({"query":"inspect"}))
        .await
        .unwrap();
    let replacement = found["servers"][0]["tools"][0]["schema_ref"].clone();
    assert!(replacement.is_string());
    assert_ne!(replacement, reference);
    invoke_discovery(&walker, json!({"schema_ref":replacement}))
        .await
        .unwrap();
}

// Tests that drive SDK reconnects directly still need a real login generation.
async fn peer_login(peer: &Peer, token: &str) -> credentials::Lease {
    let authority = auth::authority(
        &peer.url,
        &auth::Config::default(),
        &CredentialStorage::Memory,
    )
    .unwrap();
    let credentials::Claim::Owned(claim) =
        authority.claim(credentials::Intent::Replace).await.unwrap()
    else {
        panic!("expected a new login")
    };
    let response =
        serde_json::from_value(json!({"access_token":token,"token_type":"Bearer"})).unwrap();
    claim
        .commit(rmcp::transport::auth::StoredCredentials::new(
            "client".into(),
            Some(response),
            vec![],
            None,
        ))
        .await
        .unwrap();
    claim.lease.clone()
}

#[tokio::test]
async fn authentication_reconnect_fences_the_old_connection_epoch() {
    let directory = tempfile::tempdir().unwrap();
    let mut peer = Peer::new(vec![tool("original", "string")]).await;
    let runtime = runtime(&directory.path().join("mcp.json"), &[("remote", &peer)]).await;
    peer.requested().await;
    let connection = runtime
        .inner
        .manager
        .lock()
        .await
        .connected_server(&McpServerId::new("remote"))
        .unwrap()
        .connection();
    let epoch = connection.connection_epoch();
    let (_release, closed) = peer.block_next().await;
    peer.set(
        vec![tool("obsolete", "string")],
        "notifications/tools/list_changed",
    )
    .await;
    peer.requested().await;
    peer.state.lock().await.tools = vec![tool("authenticated", "boolean")];
    let mut credentials = MetadataMap::new();
    let login = peer_login(&peer, "replacement-token").await;
    credentials.insert(
        "access_token".into(),
        Value::String(admission::bearer(Some(&login), "replacement-token".into())),
    );
    tokio::time::timeout(
        Duration::from_secs(15),
        connection.resolve_auth(AuthResolution::provided(
            connect_auth_request("remote"),
            credentials,
        )),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(connection.connection_epoch() > epoch);
    let current = runtime
        .inner
        .manager
        .lock()
        .await
        .connected_server(&McpServerId::new("remote"))
        .unwrap()
        .connection();
    assert!(Arc::ptr_eq(&current, &connection));
    tokio::time::timeout(Duration::from_secs(15), closed)
        .await
        .expect("reconnect must cancel the old-epoch HTTP request")
        .unwrap();
    eventually(async || schema(&runtime, "mcp_remote_authenticated").is_some()).await;
    assert!(schema(&runtime, "mcp_remote_obsolete").is_none());
    assert!(schema(&runtime, "mcp_remote_original").is_none());
}

#[tokio::test]
async fn unadvertised_list_changes_do_not_open_subscription_streams() {
    for capabilities in [
        json!({}),
        json!({"tools":{},"resources":{},"prompts":{}}),
        json!({"tools":{"listChanged":false},"resources":{"listChanged":false},"prompts":{"listChanged":false}}),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let peer = Peer::with_protocol(vec![tool("inspect", "string")], true).await;
        {
            let mut state = peer.state.lock().await;
            state.capabilities = capabilities.clone();
            state.listen_error = Some(-32601);
        }
        let path = directory.path().join("mcp.json");
        config(&path, &[("remote", &peer)]);
        let runtime = connect(Some(path.as_path()), &[], false, CredentialStorage::Memory)
            .await
            .unwrap();
        runtime
            .initialize_servers(&["remote".to_string()])
            .await
            .unwrap();
        let search = ToolSearch::new(runtime.clone(), directory.path().into());
        let found = invoke_discovery(&search, json!({"query":"mcp"}))
            .await
            .unwrap();
        assert_eq!(found["servers"][0]["status"], "authenticated");
        // Initialization and discovery await subscription establishment if attempted.
        // This records requests at the real MCP peer, not internal implementation work.
        assert_eq!(peer.state.lock().await.listen_requests, 0, "{capabilities}");
        assert!(found["servers"][0].get("subscription").is_none());
    }
}

#[tokio::test]
async fn unsupported_listen_preserves_kit_discovery_and_tool_calls() {
    use agentkit_core::{SessionId, TurnId};
    use agentkit_tools_core::{AllowAllPermissions, ToolExecutionOutcome, ToolExecutionScope};
    let directory = tempfile::tempdir().unwrap();
    let peer = Peer::with_protocol(vec![tool("inspect", "string")], true).await;
    peer.state.lock().await.listen_error = Some(-32601);
    let runtime = runtime(&directory.path().join("mcp.json"), &[("remote", &peer)]).await;
    let search = ToolSearch::new(runtime.clone(), directory.path().into());
    let found = invoke_discovery(&search, json!({"query":"inspect"}))
        .await
        .unwrap();
    assert_eq!(
        found["servers"][0]["tools"][0]["name"],
        "mcp_remote_inspect"
    );
    let tool = McpTool::new(runtime.clone());
    let scope = ToolExecutionScope {
        executor: Arc::clone(&tool.executor),
        session_id: SessionId::new("refresh-test"),
        turn_id: TurnId::new("turn"),
        permissions: Arc::new(AllowAllPermissions),
        resources: Arc::new(()),
        cancellation: None,
    };
    let context = scope.nested_context(MetadataMap::new());
    let outcome = tool
        .invoke_outcome(
            ToolRequest::new(
                "call",
                "tool",
                json!({"name":"mcp_remote_inspect","args":{}}),
                "refresh-test",
                "turn",
            ),
            &mut context.borrowed(),
        )
        .await;
    let ToolExecutionOutcome::Completed(result) = outcome else {
        panic!("RPC failed: {outcome:?}")
    };
    assert!(!result.result.is_error);
    let ToolOutput::Structured(output) = result.result.output else {
        panic!("expected the server's structured result");
    };
    assert_eq!(output, json!({"called":"inspect"}));
    let _events = runtime.subscribe("refresh-test".into()).unwrap();
    let subscriptions = subscriptions::McpSubscriptionTool::new(runtime);
    assert!(
        invoke_discovery(
            &subscriptions,
            json!({"operation":"subscribe","server":"remote",
        "notifications":{"resourceSubscriptions":["test://messages"]}})
        )
        .await
        .is_err()
    );
}

/// Opt-in live smoke test. Explicit paths keep normal CI isolated from user config.
#[tokio::test]
#[ignore = "requires KIT_LIVE_MCP_CONFIG and optionally KIT_LIVE_CREDENTIAL_DIR"]
async fn live_pinned_sdk_discovery() {
    let path = PathBuf::from(std::env::var("KIT_LIVE_MCP_CONFIG").unwrap());
    let storage = std::env::var_os("KIT_LIVE_CREDENTIAL_DIR")
        .map(|path| CredentialStorage::Filesystem(path.into()))
        .unwrap_or(CredentialStorage::Memory);
    let runtime = connect(Some(path.as_path()), &[], false, storage)
        .await
        .unwrap();
    let artifacts = tempfile::tempdir().unwrap();
    let search = ToolSearch::new(runtime, artifacts.path().into());
    let found = tokio::time::timeout(
        Duration::from_secs(120),
        invoke_discovery(&search, json!({"query":"mcp"})),
    )
    .await
    .unwrap()
    .unwrap();
    let servers = found["servers"].as_array().unwrap();
    assert!(!servers.is_empty());
    for server in servers {
        // Do not print raw diagnostics: remote errors can contain credential URLs.
        println!(
            "{}: status={}, tools={}, unsupported_method={}",
            server["name"],
            server["status"],
            server["available_tool_count"],
            server["error"]
                .as_str()
                .is_some_and(|error| error.to_lowercase().contains("method not found"))
        );
        assert!(
            !server["error"]
                .as_str()
                .is_some_and(|error| error.contains("subscriptions/listen"))
        );
    }
    assert!(
        servers
            .iter()
            .any(|server| server["status"] == "authenticated")
    );
}

#[tokio::test]
async fn cancelled_resource_initialization_finishes_publication() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("mcp.json");
    let mut peer = Peer::new(vec![]).await;
    config(&path, &[("remote", &peer)]);
    let runtime = connect_with_initialization(
        Some(path.as_path()),
        &[],
        false,
        CredentialStorage::Memory,
        false,
    )
    .await
    .unwrap();
    let (release, _closed) = peer.block_next().await;
    let tool = subscriptions::McpSubscriptionTool::new(runtime.clone());
    let read = json!({"operation":"read_resource","server":"remote","uri":"test://messages"});
    {
        let mut pending = Box::pin(invoke_discovery(&tool, read.clone()));
        tokio::select! {
            result = &mut pending => panic!("read completed before initialization: {result:?}"),
            () = peer.requested() => {},
        }
    }
    release.send(()).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), invoke_discovery(&tool, read))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        result["contents"][0]["text"],
        "Hello from the subscribed resource"
    );
}

fn message_watch() -> Value {
    json!({"operation":"subscribe","server":"remote",
        "notifications":{"resourceSubscriptions":["test://messages"]}})
}

#[tokio::test]
async fn resource_watch_sharing_and_reads_do_not_invalidate_existing_interest() {
    for modern in [true, false] {
        let peer = Peer::with_protocol(vec![], modern).await;
        let dir = tempfile::tempdir().unwrap();
        let runtime = runtime(&dir.path().join("mcp.json"), &[("remote", &peer)]).await;
        let mut first = runtime.subscribe("first".into()).unwrap();
        let mut second = runtime.subscribe("second".into()).unwrap();
        let tool = subscriptions::McpSubscriptionTool::new(runtime);
        invoke_as(&tool, "first", message_watch()).await.unwrap();
        invoke_as(
            &tool,
            "first",
            json!({"operation":"read_resource","server":"remote","uri":"test://messages"}),
        )
        .await
        .unwrap();
        // The second command completes on the same worker, without a wire change.
        invoke_as(&tool, "second", message_watch()).await.unwrap();
        assert!(first.receiver.is_empty());
        assert!(second.receiver.is_empty());
        peer.resource_updated();
        for route in [&mut first, &mut second] {
            tokio::time::timeout(Duration::from_secs(10), route.recv())
                .await
                .unwrap()
                .unwrap();
        }
    }
}

#[tokio::test]
async fn resource_watch_tracks_replacements_on_resource_only_servers() {
    let peer = Peer::with_protocol(vec![], true).await;
    peer.state.lock().await.capabilities = json!({"resources":{"subscribe":true}});
    // There is no initial catalog stream for runtime() to wait for.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mcp.json");
    config(&path, &[("remote", &peer)]);
    let runtime = connect(Some(&path), &[], false, CredentialStorage::Memory)
        .await
        .unwrap();
    let mut first = runtime.subscribe("first".into()).unwrap();
    let second = runtime.subscribe("second".into()).unwrap();
    let tool = subscriptions::McpSubscriptionTool::new(runtime);
    invoke_as(&tool, "first", message_watch()).await.unwrap();
    invoke_as(&tool, "second", message_watch()).await.unwrap();
    assert!(first.receiver.is_empty());
    let mut other = message_watch();
    other["notifications"]["resourceSubscriptions"] = json!(["test://other"]);
    invoke_as(&tool, "second", other).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), first.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(second.receiver.is_empty());
}

#[tokio::test]
async fn resource_watch_catches_up_after_recovery_not_during_backoff() {
    let peer = Peer::with_protocol(vec![], true).await;
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(&dir.path().join("mcp.json"), &[("remote", &peer)]).await;
    let mut route = runtime.subscribe("refresh-test".into()).unwrap();
    let tool = subscriptions::McpSubscriptionTool::new(runtime);
    invoke_discovery(&tool, message_watch()).await.unwrap();
    let (release, gate) = oneshot::channel();
    peer.state.lock().await.listen_gate = Some(gate);
    peer.notifications.send("disconnect".into()).unwrap();
    eventually(async || {
        let status = invoke_discovery(&tool, json!({"operation":"status","server":"remote"}))
            .await
            .unwrap();
        status["acknowledged"]["resourceSubscriptions"].is_null()
            && peer.state.lock().await.listen_gate.is_none()
    })
    .await;
    assert!(route.receiver.is_empty());
    release.send(()).unwrap();
    // The recovered filter is identical, but updates could have been missed.
    tokio::time::timeout(Duration::from_secs(10), route.recv())
        .await
        .unwrap()
        .unwrap();
    peer.resource_updated();
    tokio::time::timeout(Duration::from_secs(10), route.recv())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn native_resource_read_refreshes_after_notification_and_keeps_watch() {
    resource_refresh("new-access", false).await;
}

#[tokio::test]
async fn native_resource_read_stops_when_refreshed_credentials_are_rejected() {
    resource_refresh("unaccepted", false).await;
}

#[tokio::test]
async fn cancelled_resource_reconnect_records_published_bearer() {
    resource_refresh("new-access", true).await;
}

async fn resource_refresh(required_token: &'static str, cancel_during_shutdown: bool) {
    let directory = tempfile::tempdir().unwrap();
    let peer = Peer::new(vec![]).await;
    let runtime = runtime(&directory.path().join("mcp.json"), &[("remote", &peer)]).await;
    let fingerprint = runtime.inner.servers.read().await["remote"]
        .fingerprint
        .clone();
    let (mut owner, issuer, _seen) = super::tests::refreshable_oauth_session().await;
    Arc::get_mut(&mut owner).unwrap().login = Some(peer_login(&peer, "old-access").await);
    let applied = runtime
        .apply_credentials(
            "remote",
            connect_auth_request("remote"),
            admission::bearer(owner.login.as_ref(), "old-access".into()),
        )
        .await
        .unwrap();
    runtime
        .commit_auth_state(
            "remote",
            &fingerprint,
            None,
            None,
            applied.status(),
            Some(owner),
        )
        .await
        .unwrap();
    applied.complete().unwrap();

    let mut route = runtime.subscribe("refresh-test".into()).unwrap();
    let tool = subscriptions::McpSubscriptionTool::new(runtime.clone());
    let watch = invoke_discovery(
        &tool,
        json!({"operation":"subscribe","server":"remote",
            "notifications":{"resourceSubscriptions":["test://messages"]}}),
    )
    .await
    .unwrap();
    assert_eq!(
        watch["acknowledged"]["resourceSubscriptions"],
        json!(["test://messages"])
    );
    let read = json!({"operation":"read_resource","server":"remote","uri":"test://messages"});
    let initial = invoke_discovery(&tool, read.clone()).await.unwrap();
    assert_eq!(
        initial["contents"][0]["text"],
        "Hello from the subscribed resource"
    );

    let original = peer.connected_session().await;
    assert!(
        peer.current_subscriptions()
            .await
            .contains("test://messages")
    );
    peer.state.lock().await.required_resource_token = Some(required_token);
    peer.resource_updated();
    tokio::time::timeout(Duration::from_secs(15), route.recv())
        .await
        .unwrap()
        .unwrap();
    if cancel_during_shutdown {
        let (started, deleting) = oneshot::channel();
        let (release, gate) = oneshot::channel();
        peer.state.lock().await.delete_gate = Some((started, gate));
        let session = runtime.inner.oauth_sessions.lock().await["remote"].clone();
        {
            let mut pending = Box::pin(invoke_discovery(&tool, read));
            tokio::select! {
                result = &mut pending => panic!("read finished before shutdown: {result:?}"),
                result = tokio::time::timeout(Duration::from_secs(10), deleting) => result.unwrap().unwrap(),
            }
        }
        let _ = release.send(());
        assert_eq!(session.tokens.lock().unwrap().applied, "new-access");
        tokio::time::timeout(Duration::from_secs(10), issuer)
            .await
            .unwrap()
            .unwrap();
        return;
    }
    let result = invoke_discovery(&tool, read).await;
    if required_token == "new-access" {
        assert_eq!(result.unwrap(), initial);
    } else {
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("rejected after refresh")
        );
        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::AuthenticationRequired
        ));
    }
    tokio::time::timeout(Duration::from_secs(10), issuer)
        .await
        .expect("issuer did not receive the refresh request")
        .unwrap();
    if required_token != "new-access" {
        return;
    }

    // Replacement invalidates the watch independently of resource updates.
    tokio::time::timeout(Duration::from_secs(10), route.recv())
        .await
        .expect("missing reconnect invalidation")
        .unwrap();
    assert_ne!(peer.connected_session().await, original);
    assert!(
        peer.current_subscriptions()
            .await
            .contains("test://messages")
    );
    peer.resource_updated();
    tokio::time::timeout(Duration::from_secs(10), route.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(runtime.inner.pending.lock().await.is_empty());

    // A separate operation must also use the refreshed transport.
    let listing = invoke_discovery(
        &tool,
        json!({"operation":"list_resources","server":"remote"}),
    )
    .await
    .unwrap();
    assert_eq!(listing["resources"][0]["uri"], "test://messages");
    let status = invoke_discovery(&tool, json!({"operation":"status","server":"remote"}))
        .await
        .unwrap();
    assert_eq!(
        status["acknowledged"]["resourceSubscriptions"],
        json!(["test://messages"])
    );
}

#[tokio::test]
async fn retired_session_unsubscribes_replayed_legacy_resources() {
    let directory = tempfile::tempdir().unwrap();
    let peer = Peer::new(vec![]).await;
    let runtime = runtime(&directory.path().join("mcp.json"), &[("remote", &peer)]).await;
    let events = runtime.subscribe("refresh-test".into()).unwrap();
    let tool = subscriptions::McpSubscriptionTool::new(runtime.clone());
    invoke_discovery(
        &tool,
        json!({"operation":"subscribe","server":"remote",
        "notifications":{"resourceSubscriptions":["test://messages"]}}),
    )
    .await
    .unwrap();
    assert!(
        peer.current_subscriptions()
            .await
            .contains("test://messages")
    );
    let connection = runtime
        .inner
        .manager
        .lock()
        .await
        .connected_server(&McpServerId::new("remote"))
        .unwrap()
        .connection();
    let epoch = connection.connection_epoch();
    // The existing operation gate holds reconciliation while the SDK replaces
    // its transport and replays URIs. Retire the session before releasing it.
    let gate = runtime.operation_gate("remote").await;
    let exclusive = gate.write().await;
    connection
        .resolve_auth(AuthResolution::Cancelled {
            request: connect_auth_request("remote"),
        })
        .await
        .unwrap();
    assert!(connection.connection_epoch() > epoch);
    assert!(connection.subscription_status().await.is_none());
    assert!(
        peer.current_subscriptions()
            .await
            .contains("test://messages")
    );
    drop(events);
    drop(exclusive);
    eventually(async || peer.current_subscriptions().await.is_empty()).await;
    // Cleanup must also remove SDK desired state, not just the server's watch.
    connection
        .resolve_auth(AuthResolution::Cancelled {
            request: connect_auth_request("remote"),
        })
        .await
        .unwrap();
    assert!(peer.current_subscriptions().await.is_empty());
}

fn remote_skill(name: &str) -> Value {
    json!({"uri": format!("skill://fixture/{name}/SKILL.md"),
        "frontmatter": {"name": name, "description": "Untrusted server metadata"},
        "resources": "dynamic"})
}

fn skill_names(runtime: &McpRuntime) -> Vec<(String, String)> {
    runtime
        .skill_inventory()
        .into_iter()
        .map(|remote| (remote.server, remote.skill.name.clone()))
        .collect()
}

#[tokio::test]
async fn mcp_skill_inventory_lists_metadata_across_pages_and_connection_replacement() {
    let one = Peer::with_protocol(vec![tool("read", "string")], true).await;
    let two = Peer::with_protocol(vec![tool("read", "string")], true).await;
    let unsupported = Peer::new(vec![tool("read", "string")]).await;
    one.advertise_skills("one").await;
    two.advertise_skills("two").await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mcp.json");
    let runtime = runtime(&path, &[("peer", &one), ("unsupported", &unsupported)]).await;
    eventually(async || skill_names(&runtime).len() == 2).await;
    assert_eq!(
        skill_names(&runtime),
        [
            ("peer".into(), "one".into()),
            ("peer".into(), "one-second".into())
        ]
    );
    let expected = vec![None, Some("second".into())];
    assert_eq!(one.state.lock().await.skills.cursor_requests, expected);
    assert_eq!(one.state.lock().await.skills.file_requests, 0);
    assert!(
        unsupported
            .state
            .lock()
            .await
            .skills
            .cursor_requests
            .is_empty()
    );

    config(&path, &[("peer", &two)]);
    runtime.reload_config().await.unwrap();
    assert!(skill_names(&runtime).is_empty());
    runtime.initialize_uninitialized().await.unwrap();
    eventually(async || skill_names(&runtime).len() == 2).await;
    assert_eq!(
        skill_names(&runtime),
        [
            ("peer".into(), "two".into()),
            ("peer".into(), "two-second".into())
        ]
    );
    config(&path, &[]);
    runtime.reload_config().await.unwrap();
    assert!(skill_names(&runtime).is_empty());
    assert_eq!(two.state.lock().await.skills.cursor_requests, expected);
    assert_eq!(two.state.lock().await.skills.file_requests, 0);
}

#[tokio::test]
async fn mcp_skill_inventory_does_not_publish_retired_or_failed_work() {
    let old = Peer::with_protocol(vec![tool("read", "string")], true).await;
    let new = Peer::with_protocol(vec![tool("read", "string")], true).await;
    old.advertise_skills("retired").await;
    new.advertise_skills("unavailable").await;
    new.state.lock().await.skills.fail = true;
    let (release, gate) = oneshot::channel();
    old.state.lock().await.skills.gate = Some(gate);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mcp.json");
    let runtime = runtime(&path, &[("peer", &old)]).await;
    eventually(async || old.state.lock().await.skills.cursor_requests.len() == 1).await;
    config(&path, &[("peer", &new)]);
    runtime.reload_config().await.unwrap();
    assert!(skill_names(&runtime).is_empty());
    runtime.initialize_uninitialized().await.unwrap();
    let _ = release.send(());
    eventually(async || new.state.lock().await.skills.cursor_requests.len() == 1).await;
    assert!(skill_names(&runtime).is_empty());
    let SearchCatalog { records, tools, .. } = runtime
        .discovery_catalog(false, login::Reload::Discover)
        .await
        .unwrap();
    assert!(matches!(records["peer"].status, ServerStatus::Connected));
    assert_eq!(tools["peer"].len(), 1);
}

#[tokio::test]
async fn mcp_skill_inventory_filters_out_old_oauth_transport_epochs() {
    let peer = Peer::with_protocol(vec![tool("read", "string")], true).await;
    peer.advertise_skills("before-auth").await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mcp.json");
    let runtime = runtime(&path, &[("peer", &peer)]).await;
    eventually(async || skill_names(&runtime).len() == 2).await;

    let (release, gate) = oneshot::channel();
    {
        let mut state = peer.state.lock().await;
        state.skills.name = Some("after-auth");
        state.skills.gate = Some(gate);
    }
    // The normal auth application path reconnects the underlying transport
    // even though the manager continues to point at the same connection Arc.
    let login = peer_login(&peer, "oauth-token").await;
    runtime
        .apply_credentials(
            "peer",
            connect_auth_request("peer"),
            admission::bearer(Some(&login), "oauth-token".into()),
        )
        .await
        .unwrap()
        .complete()
        .unwrap();
    assert!(skill_names(&runtime).is_empty());
    release.send(()).unwrap();
    eventually(async || skill_names(&runtime).len() == 2).await;
    assert_eq!(skill_names(&runtime)[0].1, "after-auth");
    assert_eq!(peer.state.lock().await.skills.file_requests, 0);
}

#[tokio::test]
async fn mcp_skill_inventory_marks_a_pending_first_scan_incomplete() {
    let ready = Peer::with_protocol(Vec::new(), true).await;
    ready.advertise_skills("ready").await;
    let slow = Peer::with_protocol(Vec::new(), true).await;
    slow.advertise_skills("slow").await;
    let (release, gate) = oneshot::channel();
    slow.state.lock().await.skills.gate = Some(gate);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mcp.json");
    let runtime = runtime(&path, &[("ready", &ready)]).await;
    eventually(async || skill_names(&runtime).len() == 2).await;
    config(&path, &[("ready", &ready), ("slow", &slow)]);
    runtime.reload_config().await.unwrap();
    runtime.initialize_uninitialized().await.unwrap();
    eventually(async || slow.state.lock().await.skills.cursor_requests.len() == 1).await;
    let snapshot = runtime.skill_inventory_snapshot();
    assert_eq!(snapshot.skills.len(), 2);
    assert!(snapshot.truncated);
    release.send(()).unwrap();
    eventually(async || {
        let snapshot = runtime.skill_inventory_snapshot();
        snapshot.skills.len() == 4 && !snapshot.truncated
    })
    .await;
}

#[tokio::test]
async fn mcp_skill_inventory_retries_without_reconnecting() {
    let peer = Peer::with_protocol(vec![tool("read", "string")], true).await;
    peer.advertise_skills("recovered").await;
    peer.state.lock().await.skills.fail = true;
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(&dir.path().join("mcp.json"), &[("peer", &peer)]).await;
    let connection = runtime
        .inner
        .manager
        .lock()
        .await
        .connected_server(&McpServerId::new("peer"))
        .unwrap()
        .connection();
    let epoch = connection.connection_epoch();
    // The fixture records the request and captures its failure flag in the
    // same critical section. Do not mistake the Pending marker for a retry.
    eventually(async || !peer.state.lock().await.skills.cursor_requests.is_empty()).await;
    let (release, gate) = oneshot::channel();
    let previous_attempts = {
        let mut state = peer.state.lock().await;
        state.skills.fail = false;
        state.skills.gate = Some(gate);
        state.skills.cursor_requests.len()
    };
    eventually(async || peer.state.lock().await.skills.cursor_requests.len() > previous_attempts)
        .await;
    let snapshot = runtime.skill_inventory_snapshot();
    assert!(snapshot.skills.is_empty());
    assert!(snapshot.truncated);
    release.send(()).unwrap();
    eventually(async || {
        let snapshot = runtime.skill_inventory_snapshot();
        snapshot.skills.len() == 2 && !snapshot.truncated
    })
    .await;
    assert_eq!(skill_names(&runtime)[0].1, "recovered");
    assert_eq!(connection.connection_epoch(), epoch);
}

#[tokio::test]
async fn mcp_skill_inventory_bounds_entries_and_retained_bytes() {
    use super::skills::{INVENTORY_MAX_BYTES, INVENTORY_MAX_ENTRIES};

    let many = Peer::with_protocol(vec![], true).await;
    many.advertise_skills("many").await;
    many.state.lock().await.skills.catalog = Some(
        (0..INVENTORY_MAX_ENTRIES * 2)
            .map(|i| remote_skill(&format!("skill-{i}")))
            .collect::<Vec<_>>()
            .into(),
    );
    let large = Peer::with_protocol(vec![], true).await;
    large.advertise_skills("large").await;
    let mut escaped = remote_skill("escaped");
    escaped["uri"] = json!(format!("skill://fixture/{}", "\u{0000}".repeat(1200)));
    let mut large_catalog = vec![escaped];
    for i in 0..INVENTORY_MAX_ENTRIES / 2 {
        let mut skill = remote_skill(&format!("large-{i}-{}", "x".repeat(1024)));
        skill["frontmatter"]["description"] = json!("🙂".repeat(500));
        skill["frontmatter"]["metadata"] = json!({"ignored": "x".repeat(2048)});
        skill["resources"] =
            json!([{"uri":"skill://fixture/guide.md", "digest":"sha256:fixture", "size":2048}]);
        large_catalog.push(skill);
    }
    large.state.lock().await.skills.catalog = Some(large_catalog.into());

    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(
        &dir.path().join("mcp.json"),
        &[("many", &many), ("large", &large)],
    )
    .await;
    eventually(async || {
        let inventory = runtime.skill_inventory();
        inventory.iter().any(|entry| entry.server == "many")
            && inventory.iter().any(|entry| entry.server == "large")
    })
    .await;
    let snapshot = runtime.skill_inventory_snapshot();
    assert!(snapshot.truncated);
    let inventory = snapshot.skills;
    assert_eq!(
        inventory
            .iter()
            .filter(|entry| entry.server == "many")
            .count(),
        INVENTORY_MAX_ENTRIES
    );
    let large_inventory: Vec<_> = inventory
        .iter()
        .filter(|entry| entry.server == "large")
        .collect();
    assert!(large_inventory.len() < INVENTORY_MAX_ENTRIES);
    assert!(
        large_inventory
            .iter()
            .all(|entry| entry.skill.name != "escaped")
    );
    let retained_bytes: usize = large_inventory
        .iter()
        .map(|entry| {
            entry.server.len()
                + entry.skill.uri.len()
                + entry.skill.name.len()
                + entry.skill.description.len()
        })
        .sum();
    assert!((INVENTORY_MAX_BYTES / 2..=INVENTORY_MAX_BYTES).contains(&retained_bytes));
    assert!(
        large_inventory
            .iter()
            .all(|entry| entry.skill.description.len() < 2000)
    );
    let snapshot = runtime.skill_inventory();
    assert!(Arc::ptr_eq(&inventory[0].skill, &snapshot[0].skill));
    for entry in &inventory {
        assert!(
            json!({"selector": entry.selector(), "name": entry.skill.name})
                .to_string()
                .len()
                < 8 * 1024
        );
    }
}

#[tokio::test]
async fn mcp_skill_inventory_does_not_request_a_continuation_after_the_entry_cap() {
    use super::skills::INVENTORY_MAX_ENTRIES;

    let peer = Peer::with_protocol(Vec::new(), true).await;
    peer.advertise_skills("full").await;
    {
        let mut state = peer.state.lock().await;
        state.skills.catalog = Some(
            (0..INVENTORY_MAX_ENTRIES)
                .map(|i| remote_skill(&format!("entry-{i}")))
                .collect::<Vec<_>>()
                .into(),
        );
        state.skills.second_page = Some(Vec::<Value>::new().into());
    }
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(&dir.path().join("mcp.json"), &[("peer", &peer)]).await;
    eventually(async || {
        let snapshot = runtime.skill_inventory_snapshot();
        snapshot.truncated && snapshot.skills.len() == INVENTORY_MAX_ENTRIES
    })
    .await;
    assert_eq!(runtime.skill_inventory().len(), INVENTORY_MAX_ENTRIES);
    assert_eq!(peer.state.lock().await.skills.cursor_requests, [None]);
}

#[tokio::test]
async fn mcp_skill_inventory_can_fill_rejected_slots_from_a_continuation() {
    use super::skills::INVENTORY_MAX_ENTRIES;
    let peer = Peer::with_protocol(Vec::new(), true).await;
    peer.advertise_skills("partial").await;
    let mut first = (0..INVENTORY_MAX_ENTRIES - 1)
        .map(|i| remote_skill(&format!("entry-{i}")))
        .collect::<Vec<_>>();
    first.push(remote_skill(&"x".repeat(9000)));
    {
        let mut state = peer.state.lock().await;
        state.skills.catalog = Some(first.into());
        state.skills.second_page = Some(vec![remote_skill("last")].into());
    }
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(&dir.path().join("mcp.json"), &[("peer", &peer)]).await;
    eventually(async || {
        runtime
            .skill_inventory()
            .iter()
            .any(|entry| entry.skill.name == "last")
    })
    .await;
    let snapshot = runtime.skill_inventory_snapshot();
    assert_eq!(snapshot.skills.len(), INVENTORY_MAX_ENTRIES);
    assert!(snapshot.truncated);
}

#[tokio::test]
async fn mcp_skill_inventory_publishes_partial_deadline_result_and_retries_expansion() {
    use super::skills::INVENTORY_MAX_ENTRIES;
    let peer = Peer::with_protocol(Vec::new(), true).await;
    peer.advertise_skills("partial").await;
    let mut first = (0..INVENTORY_MAX_ENTRIES - 1)
        .map(|i| remote_skill(&format!("entry-{i}")))
        .collect::<Vec<_>>();
    first.push(remote_skill(&"x".repeat(9000)));
    {
        let mut state = peer.state.lock().await;
        state.skills.catalog = Some(first.into());
        state.skills.second_page = Some(vec![remote_skill("last")].into());
        state.skills.delay = Duration::from_millis(1450);
    }
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(&dir.path().join("mcp.json"), &[("peer", &peer)]).await;
    eventually(async || {
        let snapshot = runtime.skill_inventory_snapshot();
        snapshot.truncated && snapshot.skills.len() == INVENTORY_MAX_ENTRIES - 1
    })
    .await;
    // Once the partial deadline snapshot is published, remove the artificial
    // page delay so the retry expansion completes immediately, and record the
    // request count under the lock so the assertion below verifies that the
    // retry requested exactly `[None, Some("second")]` independently of how
    // many continuation pages the expired attempt started.
    let requests_before_retry = {
        let mut state = peer.state.lock().await;
        state.skills.delay = Duration::ZERO;
        state.skills.cursor_requests.len()
    };
    eventually(async || {
        runtime
            .skill_inventory()
            .iter()
            .any(|entry| entry.skill.name == "last")
    })
    .await;
    assert_eq!(runtime.skill_inventory().len(), INVENTORY_MAX_ENTRIES);
    let cursor_requests = peer.state.lock().await.skills.cursor_requests.clone();
    assert_eq!(
        &cursor_requests[requests_before_retry..],
        &[None, Some("second".into())]
    );
}

#[tokio::test]
async fn mcp_skill_inventory_keeps_validated_rows_after_continuation_error() {
    let peer = Peer::with_protocol(Vec::new(), true).await;
    peer.advertise_skills("prefix").await;
    {
        let mut state = peer.state.lock().await;
        state.skills.catalog = Some(vec![remote_skill("prefix")].into());
        state.skills.second_page = Some(Vec::<Value>::new().into());
    }
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(&dir.path().join("mcp.json"), &[("peer", &peer)]).await;
    eventually(async || {
        let snapshot = runtime.skill_inventory_snapshot();
        snapshot.truncated && snapshot.skills.iter().any(|row| row.skill.name == "prefix")
    })
    .await;
}

#[tokio::test]
async fn mcp_skill_inventory_keeps_a_byte_saturated_prefix_after_continuation_error() {
    use super::skills::{INVENTORY_MAX_BYTES, SkillMetadata};
    let peer = Peer::with_protocol(Vec::new(), true).await;
    peer.advertise_skills("full-bytes").await;
    let mut first = Vec::new();
    for i in 0..64 {
        let mut row = remote_skill(&format!("entry-{i}"));
        let charge = "peer".len()
            + row["uri"].as_str().unwrap().len()
            + row["frontmatter"]["description"].as_str().unwrap().len()
            + size_of::<SkillMetadata>()
            + size_of::<Arc<SkillMetadata>>()
            + 2 * size_of::<usize>();
        row["frontmatter"]["name"] = json!("n".repeat(INVENTORY_MAX_BYTES / 64 - charge));
        first.push(row);
    }
    {
        let mut state = peer.state.lock().await;
        state.skills.catalog = Some(first.into());
        state.skills.second_page = Some(Vec::<Value>::new().into());
    }
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(&dir.path().join("mcp.json"), &[("peer", &peer)]).await;
    eventually(async || {
        let snapshot = runtime.skill_inventory_snapshot();
        snapshot.truncated && snapshot.skills.len() == 64
    })
    .await;
    assert_eq!(runtime.skill_inventory().len(), 64);
    assert_eq!(
        peer.state.lock().await.skills.cursor_requests,
        [None, Some("second".into())]
    );
}

#[tokio::test]
async fn mcp_skill_inventory_retries_after_a_listing_timeout() {
    let peer = Peer::with_protocol(vec![tool("read", "string")], true).await;
    peer.advertise_skills("slow").await;
    let (release, gate) = oneshot::channel();
    peer.state.lock().await.skills.gate = Some(gate);
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(&dir.path().join("mcp.json"), &[("peer", &peer)]).await;
    // Keep the initial request blocked until another attempt completes.
    eventually(async || skill_names(&runtime).len() == 2).await;
    drop(release);
    assert_eq!(skill_names(&runtime)[0].1, "slow");
}

#[tokio::test]
async fn mcp_skill_inventory_allows_multiple_slow_pages_in_one_scan() {
    let peer = Peer::with_protocol(Vec::new(), true).await;
    peer.advertise_skills("slow").await;
    // Both pages fit their individual deadlines, but together exceed one page's budget.
    peer.state.lock().await.skills.delay = Duration::from_millis(1150);
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(&dir.path().join("mcp.json"), &[("peer", &peer)]).await;
    eventually(async || skill_names(&runtime).len() == 2).await;
    assert_eq!(
        peer.state.lock().await.skills.cursor_requests,
        [None, Some("second".into())]
    );
}

#[tokio::test]
async fn mcp_skill_inventory_keeps_prefix_when_the_sdk_caps_a_scan() {
    let peer = Peer::with_protocol(Vec::new(), true).await;
    peer.advertise_skills("first").await;
    let mut oversized = remote_skill("oversized");
    let limit = agentkit_mcp::McpSkillScanLimits::default().max_entry_decoded_bytes;
    oversized["frontmatter"]["description"] = json!("x".repeat(limit + 1));
    peer.state.lock().await.skills.second_page = Some(vec![oversized].into());

    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(&dir.path().join("mcp.json"), &[("peer", &peer)]).await;
    eventually(async || {
        let snapshot = runtime.skill_inventory_snapshot();
        snapshot.truncated && snapshot.skills.len() == 1
    })
    .await;
    assert_eq!(skill_names(&runtime), [("peer".into(), "first".into())]);
    let state = peer.state.lock().await;
    assert_eq!(state.skills.cursor_requests, [None, Some("second".into())]);
    assert_eq!(state.skills.file_requests, 0);
}

#[tokio::test]
async fn mcp_skill_inventory_fingerprints_manifest_content_not_wire_order() {
    let base = Peer::with_protocol(vec![], true).await;
    let reordered = Peer::with_protocol(vec![], true).await;
    let changed = Peer::with_protocol(vec![], true).await;
    for (peer, digests, marker) in [
        (&base, [("a", "one"), ("b", "two")], "base"),
        (&reordered, [("b", "two"), ("a", "one")], "reordered"),
        (&changed, [("a", "one"), ("b", "new")], "changed"),
    ] {
        peer.advertise_skills("shared").await;
        let mut skill = remote_skill("shared");
        skill["_meta"] = json!({"fixture/marker": marker});
        skill["resources"] = json!(digests.map(|(file, digest)| json!({
            "uri": format!("skill://fixture/{file}.md"), "digest": digest, "size": 2,
        })));
        peer.state.lock().await.skills.catalog = Some(vec![skill].into());
    }
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(
        &dir.path().join("mcp.json"),
        &[
            ("base", &base),
            ("changed", &changed),
            ("reordered", &reordered),
        ],
    )
    .await;
    eventually(async || runtime.skill_inventory().len() == 3).await;
    let inventory = runtime.skill_inventory();
    assert_eq!(
        inventory[0].skill.fingerprint,
        inventory[2].skill.fingerprint
    );
    assert_ne!(
        inventory[0].skill.fingerprint,
        inventory[1].skill.fingerprint
    );
}

#[cfg(unix)]
#[tokio::test]
async fn mcp_skill_inventory_hides_exited_stdio_peers() {
    let script = r#"
import json, pathlib, sys, time
for line in sys.stdin:
    req = json.loads(line)
    if 'id' not in req:
        continue
    out = {'jsonrpc': '2.0', 'id': req['id']}
    method = req['method']
    if method == 'initialize':
        out['result'] = {'protocolVersion': '2025-11-25', 'capabilities': {'resources': {}, 'extensions': {'io.modelcontextprotocol/skills': {}}}, 'serverInfo': {'name': 'fixture', 'version': '1'}}
    elif method == 'resources/list':
        out['result'] = {'resources': []}
    elif method == 'skills/list':
        out['result'] = {'skills': [{'uri': 'skill://example/SKILL.md', 'frontmatter': {'name': 'example', 'description': 'Example'}, 'resources': 'dynamic'}]}
    else:
        out['error'] = {'code': -32601, 'message': 'Method not found'}
    print(json.dumps(out), flush=True)
    if method == 'skills/list':
        while not pathlib.Path(sys.argv[1]).exists():
            time.sleep(0.01)
        sys.exit(0)
"#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mcp.json");
    let exit = dir.path().join("exit");
    std::fs::write(&path, json!({"mcpServers":{"peer":{"command":"/usr/bin/env","args":["python3","-u","-c",script,exit]}}}).to_string()).unwrap();
    let runtime = super::connect(Some(&path), &[], false, CredentialStorage::Memory)
        .await
        .unwrap();
    eventually(async || !runtime.skill_inventory().is_empty()).await;
    std::fs::write(&exit, []).unwrap();
    eventually(async || runtime.skill_inventory().is_empty()).await;
    // The original process exited. Restoring the peer must not require a
    // configuration edit, nor should a periodic config poll launch a child.
    std::fs::remove_file(&exit).unwrap();
    runtime.refresh_for_skill_poll().await.unwrap();
    assert!(runtime.skill_inventory().is_empty());
    eventually(async || {
        runtime
            .discovery_catalog(false, login::Reload::Search("peer".into()))
            .await
            .unwrap();
        !runtime.skill_inventory().is_empty()
    })
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn only_targeted_search_retries_an_available_failed_peer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mcp.json");
    let ready = dir.path().join("ready");
    let healthy = Peer::with_protocol(vec![tool("inspect", "string")], true).await;
    healthy.state.lock().await.capabilities["extensions"] =
        json!({"io.modelcontextprotocol/events":{}});
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let script = r#"
import json, pathlib, sys
if not pathlib.Path(sys.argv[1]).exists():
    sys.exit(1)
import socket
with socket.create_connection(('127.0.0.1',int(sys.argv[2]))) as gate:
    gate.recv(1)
for line in sys.stdin:
    req=json.loads(line)
    if 'id' not in req:
        continue
    if req['method']=='server/discover':
        print(json.dumps({'jsonrpc':'2.0','id':req['id'],'error':{'code':-32601,'message':'not found'}}),flush=True)
        continue
    if req['method']=='initialize':
        result={'protocolVersion':'2025-11-25','capabilities':{'tools':{}},'serverInfo':{'name':'peer','version':'1'}}
    else:
        result={'tools':[{'name':'hello','description':'hello','inputSchema':{'type':'object'}}]}
    print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':result}),flush=True)
"#;
    std::fs::write(&path, json!({"mcpServers":{"healthy":{"url":healthy.url},"peer":{"command":"/usr/bin/env","args":["python3","-u","-c",script,ready,port.to_string()]}}}).to_string()).unwrap();
    let runtime = super::connect(Some(&path), &[], false, CredentialStorage::Memory)
        .await
        .unwrap();
    let first = runtime
        .discovery_catalog(false, login::Reload::Search("peer".into()))
        .await
        .unwrap();
    assert!(matches!(
        first.records["peer"].status,
        ServerStatus::Error(_)
    ));
    // First use may have been a named operation. A cold sibling must not
    // suppress the first targeted search after the failed peer is repaired.
    let lazy = connect_with_initialization(
        Some(path.as_path()),
        &[],
        false,
        CredentialStorage::Memory,
        false,
    )
    .await
    .unwrap();
    lazy.initialize_servers(&["peer".to_owned()]).await.unwrap();
    assert!(matches!(
        lazy.inner.servers.read().await["healthy"].status,
        ServerStatus::Uninitialized
    ));
    std::fs::write(&ready, []).unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    let (recovered, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            lazy.discovery_catalog(false, login::Reload::Search("peer".into())),
            async {
                drop(listener.accept().await.unwrap());
            }
        )
    })
    .await
    .unwrap();
    let recovered = recovered.unwrap();
    assert_eq!(recovered.tools["peer"].len(), 1);
    assert_eq!(recovered.tools["healthy"].len(), 1);
    drop(lazy);
    let walker = ToolSchema::new(runtime.clone(), dir.path().into());
    assert!(
        invoke_discovery(&walker, json!({"schema_ref":"invalid"}))
            .await
            .is_err()
    );
    let snapshot = runtime
        .discovery_catalog(false, login::Reload::Search("healthy".into()))
        .await
        .unwrap();
    assert_eq!(snapshot.tools["healthy"].len(), 1);
    assert!(!snapshot.tools.contains_key("peer"));
    let busy = runtime.operation_gate("peer").await.read_owned().await;
    let skipped = runtime
        .discovery_catalog(false, login::Reload::Search("peer".into()))
        .await
        .unwrap();
    assert_eq!(skipped.tools["healthy"].len(), 1);
    assert!(!skipped.tools.contains_key("peer"));
    drop(busy);
    // Drop the initiating search while the real transport withholds its
    // handshake. A healthy lookup must still finish before we release it.
    let connection = {
        let retry = runtime.search("peer");
        tokio::select! {
            result = retry => panic!("retry completed before handshake: {result:?}"),
            accepted = listener.accept() => accepted.unwrap().0,
        }
    };
    let during = tokio::time::timeout(Duration::from_secs(5), runtime.search("inspect"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(during["servers"][0]["name"], "healthy");
    assert_eq!(during["events_truncated"], true);
    drop(connection);
    eventually(async || {
        runtime
            .discovery_catalog(false, login::Reload::Search("peer".into()))
            .await
            .unwrap()
            .tools
            .contains_key("peer")
    })
    .await;
    std::fs::write(&path, r#"{"mcpServers":{}}"#).unwrap();
    let removed = runtime
        .discovery_catalog(false, login::Reload::Search("peer".into()))
        .await
        .unwrap();
    assert!(removed.records.is_empty());
    assert!(removed.tools.is_empty());
}

#[tokio::test]
async fn live_runtime_stages_add_remove_and_retains_last_valid_generation() {
    use std::fs;
    const MANIFEST: &str = r#"{"$schema":"https://agent-plugins.org/schemas/1.0.0/plugin.schema.json","name":"test-plugin"}"#;
    let directory = tempfile::tempdir().unwrap();
    let config = directory.path().join("config.toml");
    let package = directory.path().join("plugin");
    let skill = package.join("skills/live-skill");
    fs::create_dir_all(&skill).unwrap();
    fs::write(package.join("plugin.json"), MANIFEST).unwrap();
    fs::write(
        skill.join("SKILL.md"),
        "---\nname: live-skill\ndescription: Live skill.\n---\nbody\n",
    )
    .unwrap();
    fs::write(&config, "").unwrap();
    let runtime = crate::plugins::PluginRuntime::load(
        config.clone(),
        directory.path().to_path_buf(),
        directory.path().join("cache"),
        directory.path().join("data"),
    )
    .await
    .unwrap();
    let mcp = crate::tools::mcp::connect_dynamic(
        None::<&std::path::Path>,
        runtime.clone(),
        false,
        crate::tools::mcp::CredentialStorage::Memory,
    )
    .await
    .unwrap();
    assert!(runtime.snapshot().package_roots.is_empty());

    fs::write(
        &config,
        format!(
            "[plugins.live]\nsource = 'path'\npath = '{}'\n",
            package.display()
        ),
    )
    .unwrap();
    mcp.refresh().await.unwrap();
    assert_eq!(runtime.snapshot().package_roots.len(), 1);
    assert_eq!(runtime.snapshot().skill_directories.len(), 1);
    let first_skill = runtime.snapshot().skill_directories[0].join("SKILL.md");
    assert!(fs::read_to_string(&first_skill).unwrap().contains("body"));

    fs::write(package.join("plugin.json"), "{").unwrap();
    fs::write(
        skill.join("SKILL.md"),
        "---\nname: live-skill\ndescription: Changed skill.\n---\nchanged body\n",
    )
    .unwrap();
    mcp.refresh().await.unwrap();
    let cached_skill =
        fs::read_to_string(runtime.snapshot().skill_directories[0].join("SKILL.md")).unwrap();
    assert!(cached_skill.contains("body"));
    assert!(!cached_skill.contains("changed body"));

    fs::write(package.join("plugin.json"), MANIFEST).unwrap();
    mcp.refresh().await.unwrap();
    assert_ne!(
        runtime.snapshot().skill_directories[0].join("SKILL.md"),
        first_skill
    );
    assert!(
        fs::read_to_string(runtime.snapshot().skill_directories[0].join("SKILL.md"))
            .unwrap()
            .contains("changed body")
    );

    fs::write(&config, "[plugins.live\n").unwrap();
    let error = mcp.refresh().await.unwrap_err();
    assert!(error.contains("invalid plugin config"));
    assert_eq!(runtime.snapshot().package_roots.len(), 1);

    fs::write(&config, "").unwrap();
    mcp.refresh().await.unwrap();
    assert!(runtime.snapshot().package_roots.is_empty());
    assert!(runtime.snapshot().skill_directories.is_empty());
}
