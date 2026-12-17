//! Real gateway + stdio bridge lifecycle; local fake inference only; no external credentials.
#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]

use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, process::Stdio, time::Duration};

use agent_client_protocol::{Channel, ConnectTo, TransportFrame};
use agent_client_protocol_http::HttpClient as AcpHttpClient;
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(20);
const TOKEN: &str = "gateway-integration-token";

struct Fixture {
    home: tempfile::TempDir,
    root: PathBuf,
    credential: PathBuf,
    client: reqwest::Client,
    provider_url: String,
}

impl Fixture {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().join("project");
        fs::create_dir(&root).unwrap();
        let root = root.canonicalize().unwrap();
        fs::create_dir(home.path().join(".kit")).unwrap();
        fs::write(
            home.path().join(".kit/config.toml"),
            "provider = \"openrouter\"\nmodel = \"test/model\"\ncredential_store = \"memory\"\n",
        )
        .unwrap();
        let credential = home.path().join("token");
        fs::write(&credential, TOKEN).unwrap();
        fs::set_permissions(&credential, fs::Permissions::from_mode(0o600)).unwrap();
        Self {
            home,
            root,
            credential,
            provider_url: "http://127.0.0.1:1".into(),
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(WAIT)
                .build()
                .unwrap(),
        }
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_kit"));
        command
            .env_clear()
            .env("HOME", self.home.path())
            .env("PATH", "/usr/bin:/bin")
            .env("OPENROUTER_API_KEY", "unused-local-test-key")
            // Any accidental inference call must fail locally, not reach a paid service.
            .env("OPENROUTER_BASE_URL", &self.provider_url)
            .stdin(Stdio::null())
            .kill_on_drop(true);
        command
    }

    async fn gateway(&self) -> (Child, String) {
        self.gateway_with_bind("127.0.0.1:0", &[]).await
    }

    async fn gateway_with_bind(&self, listen: &str, flags: &[&str]) -> (Child, String) {
        let mut child = self
            .command()
            .args(["gateway", "--listen", listen])
            .args(flags)
            .arg("--credential-file")
            .arg(&self.credential)
            .arg("--project")
            .arg(&self.root)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let url = timeout(WAIT, async {
            while let Some(line) = lines.next_line().await.unwrap() {
                if let Some(rest) = line.strip_prefix("Kit gateway listening on ") {
                    return rest.split_whitespace().next().unwrap().to_owned();
                }
            }
            panic!("gateway exited before listening");
        })
        .await
        .expect("gateway startup timed out");
        // Drain diagnostics so an actor can never block on its stderr pipe.
        tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                eprintln!("gateway: {line}");
            }
        });
        (child, url)
    }

    async fn catalog(&self, url: &str) -> Value {
        let mut client = SdkClient::connect(url).await;
        let response = client.request(2, "session/list", json!({})).await;
        assert!(response.get("error").is_none(), "{response}");
        client.detach().await;
        response["result"].clone()
    }

    fn bridge(&self, url: &str, session: Option<&str>) -> Bridge {
        self.bridge_options(url, session, false)
    }

    fn bridge_options(&self, url: &str, session: Option<&str>, no_replay: bool) -> Bridge {
        let mut command = self.command();
        command
            .args(["gateway", "bridge", "--url", url, "--credential-file"])
            .arg(&self.credential)
            .arg("--root")
            .arg(&self.root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        if let Some(session) = session {
            command.args(["--session", session]);
        }
        if no_replay {
            command.arg("--no-replay");
        }
        let mut child = command.spawn().unwrap();
        Bridge {
            updates: Vec::new(),
            stdin: child.stdin.take().unwrap(),
            stdout: BufReader::new(child.stdout.take().unwrap()).lines(),
            child,
        }
    }
}

/// Intentionally use the legacy public SDK transport to prove wire interoperability
/// independently of Kit's bounded stdio bridge.
struct SdkClient {
    channel: Channel,
    transport: tokio::task::JoinHandle<Result<(), agent_client_protocol::Error>>,
    updates: Vec<Value>,
}

impl SdkClient {
    async fn connect(url: &str) -> Self {
        Self::connect_with_capabilities(url, json!({})).await
    }

    async fn connect_with_capabilities(url: &str, capabilities: Value) -> Self {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::AUTHORIZATION,
            format!("Bearer {TOKEN}").parse().unwrap(),
        );
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .default_headers(headers)
            .build()
            .unwrap();
        let transport = AcpHttpClient::from_http_client(format!("{url}/acp/v2"), http).unwrap();
        let (channel, future) = transport.into_channel_and_future();
        let mut client = Self {
            channel,
            transport: tokio::spawn(future.expect("HTTP transport requires a connection driver")),
            updates: Vec::new(),
        };
        let response = client
            .request(
                1,
                "initialize",
                json!({
                    "protocolVersion": 2,
                    "info": {"name": "standard-sdk-test", "version": "0"},
                    "capabilities": capabilities
                }),
            )
            .await;
        assert_eq!(response["result"]["protocolVersion"], 2, "{response}");
        assert_eq!(
            response["result"]["capabilities"]["session"]["mcp"],
            json!({"stdio":{},"http":{},"_meta":{"kit/updateMcp":{"method":"_kit/session/update_mcp","upsert":true}}})
        );
        assert_eq!(
            response["result"]["_meta"]["kit/gateway"]["transport"],
            "bounded-http"
        );
        assert_eq!(
            response["result"]["_meta"]["kit/gateway"]["experimental"],
            true
        );
        client
    }

    async fn request(&mut self, id: u64, method: &str, params: Value) -> Value {
        self.channel
            .tx
            .unbounded_send(TransportFrame::Single(
                serde_json::from_value(
                    json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}),
                )
                .unwrap(),
            ))
            .unwrap();
        self.response(id).await
    }

    async fn response(&mut self, id: u64) -> Value {
        timeout(WAIT, async {
            while let Some(frame) = self.channel.rx.next().await {
                let TransportFrame::Single(message) = frame else {
                    panic!("unexpected SDK batch");
                };
                let message = serde_json::to_value(message).unwrap();
                if message["method"] == "session/update" {
                    self.updates.push(message["params"]["update"].clone());
                }
                if message["id"] == id {
                    return message;
                }
            }
            panic!("SDK transport closed before response");
        })
        .await
        .expect("SDK response timed out")
    }

    fn send(&self, message: Value) -> bool {
        self.channel
            .tx
            .unbounded_send(TransportFrame::Single(
                serde_json::from_value(message).unwrap(),
            ))
            .is_ok()
    }

    async fn assert_rejected_or_closed(&mut self, id: u64, method: &str, params: Value) {
        if !self.send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params})) {
            return;
        }
        timeout(WAIT, async {
            while let Some(frame) = self.channel.rx.next().await {
                let TransportFrame::Single(message) = frame else {
                    panic!("unexpected SDK batch");
                };
                let message = serde_json::to_value(message).unwrap();
                if message["id"] == id {
                    assert!(
                        message.get("error").is_some(),
                        "stale controller accepted: {message}"
                    );
                    return;
                }
            }
        })
        .await
        .expect("stale controller neither rejected request nor closed");
    }

    async fn detach(self) {
        self.channel.tx.close_channel();
        timeout(WAIT, self.transport)
            .await
            .expect("SDK transport did not close")
            .unwrap()
            .unwrap();
    }
}

struct Bridge {
    updates: Vec<Value>,
    child: Child,
    stdin: ChildStdin,
    stdout: Lines<BufReader<ChildStdout>>,
}

impl Bridge {
    async fn request(&mut self, id: u64, method: &str, params: Value) -> Value {
        let started = std::time::Instant::now();
        let mut bytes = serde_json::to_vec(
            &json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params}),
        )
        .unwrap();
        bytes.push(b'\n');
        self.stdin.write_all(&bytes).await.unwrap();
        timeout(WAIT, async {
            loop {
                let line = self
                    .stdout
                    .next_line()
                    .await
                    .unwrap()
                    .expect("bridge stdout closed");
                let message: Value = serde_json::from_str(&line).unwrap();
                if message["method"] == "session/update" {
                    self.updates.push(message["params"]["update"].clone());
                }
                if message["id"] == id {
                    assert!(
                        message.get("error").is_none(),
                        "{message}; {method} failed after {:?}, received {} updates",
                        started.elapsed(),
                        self.updates.len()
                    );
                    return message["result"].clone();
                }
            }
        })
        .await
        .expect("ACP response timed out")
    }

    async fn handshake(&mut self) -> String {
        let initialized = self.request(1, "initialize", json!({
            "protocolVersion":2, "info":{"name":"gateway-integration","version":"0"}, "capabilities":{}
        })).await;
        assert_eq!(initialized["protocolVersion"], 2);
        let session = self
            .request(2, "session/new", json!({"cwd":"/ignored", "mcpServers":[]}))
            .await;
        session["sessionId"].as_str().unwrap().to_owned()
    }

    async fn detach(self) {
        let Self {
            mut child,
            stdin,
            stdout: _,
            updates: _,
        } = self;
        drop(stdin);
        assert!(
            timeout(WAIT, child.wait())
                .await
                .expect("bridge did not detach")
                .unwrap()
                .success()
        );
    }
}

async fn stop_gateway(child: &mut Child) {
    let status = Command::new("/bin/kill")
        .args(["-INT", &child.id().unwrap().to_string()])
        .status()
        .await
        .unwrap();
    assert!(status.success());
    assert!(
        timeout(WAIT, child.wait())
            .await
            .expect("gateway did not stop")
            .unwrap()
            .success()
    );
}

#[tokio::test]
async fn sdk_session_mcp_validation_preserves_directory_boundaries() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    let stdio =
        json!({"type":"stdio","name":"fixture","command":"/usr/bin/python3","args":[],"env":[]});
    let cases = [
        (
            json!({"cwd":fixture.root,"mcpServers":[{"name":"missing-type","command":"/usr/bin/python3"}]}),
            "invalid mcpServers",
        ),
        (
            json!({"cwd":fixture.root,"mcpServers":[{"type":"sse","name":"unsupported","url":"http://127.0.0.1:1/mcp","headers":[]}]}),
            "stdio and HTTP",
        ),
        (
            json!({"cwd":fixture.root,"mcpServers":[stdio.clone(),stdio.clone()]}),
            "duplicate session MCP server",
        ),
        (
            json!({"cwd":fixture.root,"mcpServers":[stdio.clone()],"additionalDirectories":[fixture.home.path()]}),
            "directories are not supported",
        ),
        (
            json!({"cwd":fixture.home.path(),"mcpServers":[stdio]}),
            "project is not registered",
        ),
    ];
    for (params, expected) in cases {
        let mut sdk = SdkClient::connect(&url).await;
        let response = sdk.request(2, "session/new", params).await;
        assert!(response.get("error").is_some(), "{response}");
        assert!(response.to_string().contains(expected), "{response}");
        sdk.detach().await;
    }
    stop_gateway(&mut gateway).await;
}

#[tokio::test]
async fn sdk_session_mcp_new_reattach_and_restore() {
    // MCP connections are lazy. A local provider boundary requests discovery
    // through the real compose tool; no inference reaches a paid service.
    async fn inference(axum::Json(body): axum::Json<Value>) -> impl axum::response::IntoResponse {
        let finished = body["messages"].as_array().unwrap().last().unwrap()["role"] == "tool";
        let delta = if finished {
            json!({"role":"assistant","content":"MCP discovery complete"})
        } else {
            json!({"role":"assistant","tool_calls":[{"index":0,"id":"discover-mcp","type":"function","function":{"name":"compose","arguments":json!({"script":"stdio = tool_search({ query: \"session-fixture echo\" })\nhttp = tool_search({ query: \"session-http echo\" })\nreturn {stdio, http}"}).to_string()}}]})
        };
        let chunk = json!({"id":"local-mcp-test","choices":[{"index":0,"delta":delta,"finish_reason":if finished {"stop"} else {"tool_calls"}}]});
        (
            [("content-type", "text/event-stream")],
            format!("data: {chunk}\n\ndata: [DONE]\n\n"),
        )
    }
    let mut fixture = Fixture::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    fixture.provider_url = format!("http://{}/stream", listener.local_addr().unwrap());
    let provider = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(axum::routing::post(inference)),
        )
        .await
        .unwrap();
    });
    async fn http_mcp(
        axum::extract::State(seen): axum::extract::State<
            tokio::sync::mpsc::UnboundedSender<String>,
        >,
        headers: axum::http::HeaderMap,
        axum::Json(message): axum::Json<Value>,
    ) -> axum::response::Response {
        use axum::response::IntoResponse;
        assert_eq!(headers["x-mcp-fixture"], "local-fixture");
        let Some(id) = message.get("id") else {
            return axum::http::StatusCode::ACCEPTED.into_response();
        };
        let method = message["method"].as_str().unwrap();
        seen.send(method.to_owned()).unwrap();
        let result = match method {
            "initialize" => {
                json!({"protocolVersion":message["params"]["protocolVersion"],"capabilities":{"tools":{}},"serverInfo":{"name":"http-fixture","version":"1"}})
            }
            "tools/list" => {
                json!({"tools":[{"name":"echo","description":"Echo text","inputSchema":{"type":"object","properties":{}}}]})
            }
            // The fixture implements the initialized MCP lifecycle. Reject newer
            // discovery probes correctly so the real client can negotiate it.
            _ => return axum::Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"method not found"}})).into_response(),
        };
        axum::Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
    }
    let (http_seen, mut http_requests) = tokio::sync::mpsc::unbounded_channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let mcp_http = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new()
                .route("/mcp", axum::routing::post(http_mcp))
                .with_state(http_seen),
        )
        .await
        .unwrap();
    });
    let marker = fixture.home.path().join("mcp-started");
    let script = fixture.home.path().join("mcp.py");
    fs::write(&script, format!(
        "import os, runpy\nwith open(os.environ['MCP_MARKER'], 'a') as f: f.write(os.getcwd() + '\\n')\nrunpy.run_path({:?}, run_name='__main__')\n",
        format!("{}/fixtures/mock-mcp.py", env!("CARGO_MANIFEST_DIR"))
    )).unwrap();
    let servers = json!([{"type":"stdio","name":"session-fixture","command":"/usr/bin/python3","args":[script],"env":[{"name":"MCP_MARKER","value":marker}]},{"type":"http","name":"session-http","url":http_url,"headers":[{"name":"x-mcp-fixture","value":"local-fixture"}]}]);
    let (mut gateway, url) = fixture.gateway().await;
    let mut sdk = SdkClient::connect(&url).await;
    let created = sdk
        .request(
            2,
            "session/new",
            json!({"cwd":fixture.root,"mcpServers":servers}),
        )
        .await;
    assert!(created.get("error").is_none(), "{created}");
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    sdk.start_prompt(3, &id, "Discover the session MCP fixture")
        .await;
    sdk.wait_idle().await;
    assert_eq!(
        fs::read_to_string(&marker).unwrap(),
        format!("{}\n", fixture.root.display())
    );

    timeout(WAIT, async {
        while http_requests.recv().await.as_deref() != Some("tools/list") {}
    })
    .await
    .expect("native HTTP MCP discovery was not observed");

    // Invalid upsert must preserve the current controller and its overlay.
    let rejected = sdk
        .request(
            4,
            "_kit/session/update_mcp",
            json!({"sessionId":id,"mcpServers":[servers[0].clone(),servers[0].clone()]}),
        )
        .await;
    assert!(rejected.get("error").is_some(), "{rejected}");
    sdk.start_prompt(5, &id, "Confirm the original overlay remains available")
        .await;
    sdk.wait_idle().await;
    assert_eq!(fs::read_to_string(&marker).unwrap().lines().count(), 1);
    sdk.detach().await;

    // Omission retains the resident overlay and its existing connection.
    let mut sdk = SdkClient::connect(&url).await;
    let resumed = sdk
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root}),
        )
        .await;
    assert!(resumed.get("error").is_none(), "{resumed}");
    sdk.start_prompt(3, &id, "Discover the retained session MCP fixture")
        .await;
    sdk.wait_idle().await;
    assert_eq!(fs::read_to_string(&marker).unwrap().lines().count(), 1);

    // An empty upsert is a no-op and returns the extension's empty result, not a resume result.
    let unchanged = sdk
        .request(
            4,
            "_kit/session/update_mcp",
            json!({"sessionId":id,"mcpServers":[]}),
        )
        .await;
    assert_eq!(unchanged["result"], json!({}), "{unchanged}");
    sdk.start_prompt(5, &id, "Discover after the empty upsert")
        .await;
    sdk.wait_idle().await;
    assert_eq!(fs::read_to_string(&marker).unwrap().lines().count(), 1);
    sdk.detach().await;

    // Nonempty resident resume rejects; use the explicit update to upsert servers.
    let mut sdk = SdkClient::connect(&url).await;
    let resumed = sdk
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root,"mcpServers":servers}),
        )
        .await;
    assert!(
        resumed["error"]["message"]
            .as_str()
            .unwrap()
            .contains("_kit/session/update_mcp")
    );
    sdk.detach().await;
    let mut sdk = SdkClient::connect(&url).await;
    let resumed = sdk
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root}),
        )
        .await;
    assert_eq!(resumed["result"]["sessionId"], id, "{resumed}");
    let updated = sdk
        .request(
            4,
            "_kit/session/update_mcp",
            json!({"sessionId":id,"mcpServers":servers}),
        )
        .await;
    assert_eq!(updated["result"], json!({}), "{updated}");
    sdk.start_prompt(3, &id, "Discover the unchanged session MCP fixture")
        .await;
    sdk.wait_idle().await;
    assert_eq!(fs::read_to_string(&marker).unwrap().lines().count(), 1);
    sdk.detach().await;

    // Empty resident resume retains the overlay and its existing connections.
    let mut sdk = SdkClient::connect(&url).await;
    let resumed = sdk
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root,"mcpServers":[]}),
        )
        .await;
    assert!(resumed.get("error").is_none(), "{resumed}");
    sdk.start_prompt(3, &id, "Discover after resident retention")
        .await;
    sdk.wait_idle().await;
    assert_eq!(fs::read_to_string(&marker).unwrap().lines().count(), 1);
    sdk.detach().await;
    stop_gateway(&mut gateway).await;

    // A restorable session starts a new child, so its incoming MCP is applied.
    let (mut gateway, url) = fixture.gateway().await;
    let mut sdk = SdkClient::connect(&url).await;
    let resumed = sdk
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root,"mcpServers":servers}),
        )
        .await;
    assert!(resumed.get("error").is_none(), "{resumed}");
    sdk.start_prompt(3, &id, "Discover the restored session MCP fixture")
        .await;
    sdk.wait_idle().await;
    assert_eq!(fs::read_to_string(&marker).unwrap().lines().count(), 2);
    sdk.detach().await;
    stop_gateway(&mut gateway).await;
    mcp_http.abort();
    provider.abort();
}

#[tokio::test]
async fn bridge_creates_persists_reconnects_and_restores_session() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    let mut bridge = fixture.bridge(&url, None);
    let id = bridge.handshake().await;
    bridge.detach().await;

    let listed = timeout(
        WAIT,
        fixture
            .command()
            .args(["gateway", "list", "--url", &url, "--credential-file"])
            .arg(&fixture.credential)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        listed.status.success(),
        "{}",
        String::from_utf8_lossy(&listed.stderr)
    );
    let catalog: Value = serde_json::from_slice(&listed.stdout).unwrap();
    assert!(
        catalog["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["sessionId"] == id && row["_meta"]["kit.gateway.state"] == "resident")
    );
    let mut reconnected = fixture.bridge(&url, Some(&id));
    assert_eq!(reconnected.handshake().await, id);
    reconnected.detach().await;
    stop_gateway(&mut gateway).await;

    let (mut gateway, url) = fixture.gateway().await;
    let catalog = fixture.catalog(&url).await;
    assert!(
        catalog["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["sessionId"] == id && row["_meta"]["kit.gateway.state"] == "restorable"),
        "{catalog}"
    );
    let mut restored = fixture.bridge(&url, Some(&id));
    assert_eq!(restored.handshake().await, id);
    restored.detach().await;
    stop_gateway(&mut gateway).await;
}

#[tokio::test]
async fn standard_sdk_creates_lists_resumes_and_restores() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    let mut client = SdkClient::connect(&url).await;
    let created = client
        .request(
            2,
            "session/new",
            json!({"cwd":fixture.root,"mcpServers":[]}),
        )
        .await;
    assert!(created.get("error").is_none(), "{created}");
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let catalog = client.request(3, "session/list", json!({})).await;
    let row = catalog["result"]["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["sessionId"] == id)
        .unwrap();
    assert_eq!(row["cwd"], json!(fixture.root));
    assert!(row["title"].is_string(), "{row}");
    assert_eq!(row["_meta"]["kit.gateway.state"], "resident");
    client.detach().await;

    let mut client = SdkClient::connect(&url).await;
    let resumed = client
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root,"mcpServers":[],"replayFrom":{"type":"start"}}),
        )
        .await;
    assert!(resumed.get("error").is_none(), "{resumed}");
    client.detach().await;
    stop_gateway(&mut gateway).await;

    let (mut gateway, url) = fixture.gateway().await;
    let mut client = SdkClient::connect(&url).await;
    let restored = client
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root,"mcpServers":[],"replayFrom":{"type":"start"}}),
        )
        .await;
    assert!(restored.get("error").is_none(), "{restored}");
    client.detach().await;
    stop_gateway(&mut gateway).await;
}

// Discover only direct children of this fixture's still-running gateway. No
// global process-name matching: parallel tests and unrelated Kit users are safe.
async fn gateway_child_pids(gateway: &mut Child) -> Vec<u32> {
    assert!(gateway.try_wait().unwrap().is_none(), "gateway exited");
    let parent = gateway.id().unwrap();
    let output = Command::new("/bin/ps")
        .args(["-axo", "pid=,ppid="])
        .output()
        .await
        .unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let pid = fields.next()?.parse::<u32>().ok()?;
            let ppid = fields.next()?.parse::<u32>().ok()?;
            (ppid == parent).then_some(pid)
        })
        .collect()
}

#[tokio::test]
async fn exited_sessions_release_capacity_and_preserve_history_without_restart() {
    const ANSWER: &str = "History survives resident reclamation.";
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut catalog = SdkClient::connect(&url).await;
    let mut saved = None;

    // The production resident limit is 64. Every successful admission after
    // that many exits must reuse capacity in this SAME gateway process.
    for index in 0..65 {
        let mut client = SdkClient::connect(&url).await;
        let created = client
            .request(2, "session/new", json!({"cwd":fixture.root}))
            .await;
        assert!(created.get("error").is_none(), "session {index}: {created}");
        let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
        if index == 0 {
            client.start_prompt(3, &id, "Save this history").await;
            let (_, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
            release.send(ANSWER).unwrap();
            client.wait_idle().await;
            saved = Some(id.clone());
        }
        client.detach().await;

        let children = gateway_child_pids(&mut gateway).await;
        assert_eq!(
            children.len(),
            1,
            "expected only the current resident child"
        );
        let status = Command::new("/bin/kill")
            .args(["-KILL", &children[0].to_string()])
            .status()
            .await
            .unwrap();
        assert!(status.success());

        // Wait for actual OS reaping, not a fixed sleep. Do not list here:
        // each next Create must reclaim capacity without relying on List.
        timeout(WAIT, async {
            while !gateway_child_pids(&mut gateway).await.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("resident child was not reaped");
    }

    let saved = saved.unwrap();
    let listed = catalog.request(3, "session/list", json!({})).await;
    let row = listed["result"]["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["sessionId"] == saved)
        .expect("reclamation removed durable catalog history");
    assert_eq!(row["_meta"]["kit.gateway.state"], "restorable", "{row}");
    // Abrupt child exit leaves a stale durable lock, and HTTP resume has no
    // force option. This test is about registry reclamation, not stale-lock
    // recovery: remove only this fixture session's lock AFTER its child has
    // been reaped. Keep the transcript itself untouched for gateway restore.
    let lock_name = format!("{saved}.lock");
    let locks: Vec<_> = fs::read_dir(fixture.home.path().join(".kit/sessions"))
        .unwrap()
        .map(|workspace| workspace.unwrap().path().join(&lock_name))
        .filter(|path| path.exists())
        .collect();
    assert_eq!(locks.len(), 1, "expected the exited session's stale lock");
    fs::remove_file(&locks[0]).unwrap();
    let mut restored = SdkClient::connect(&url).await;
    let response = restored
        .request(
            2,
            "session/resume",
            json!({"sessionId":saved,"cwd":fixture.root,"replayFrom":{"type":"start"}}),
        )
        .await;
    assert!(response.get("error").is_none(), "{response}");
    assert_replayed_answer(&restored.updates, ANSWER);
    assert!(restored.updates.iter().any(|update| {
        update["sessionUpdate"] == "user_message"
            && update["content"].to_string().contains("Save this history")
    }));
    restored.detach().await;
    catalog.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn wildcard_bind_is_opt_in_and_not_public_address_permission() {
    let fixture = Fixture::new();
    for (address, flags) in [
        ("0.0.0.0:0", vec![]),
        ("[::]:0", vec![]),
        ("0.0.0.0:0", vec!["--allow-private-network"]),
        ("[::]:0", vec!["--allow-private-network"]),
        ("8.8.8.8:0", vec!["--allow-wildcard-bind"]),
        ("[2606:4700:4700::1111]:0", vec!["--allow-wildcard-bind"]),
        ("10.1.2.3:0", vec!["--allow-wildcard-bind"]),
    ] {
        let output = timeout(
            WAIT,
            fixture
                .command()
                .args(["gateway", "--listen", address])
                .args(flags)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{stderr}");
        assert!(
            stderr.contains("gateway must bind loopback"),
            "{address}: {stderr}"
        );
    }
}

#[tokio::test]
async fn wildcard_bind_still_requires_valid_credentials() {
    let fixture = Fixture::new();
    for address in ["0.0.0.0:0", "[::]:0"] {
        for (token, mode, expected) in [
            (None, 0o600, "--credential-file is required"),
            (Some(""), 0o600, "one non-empty ASCII bearer token"),
            (
                Some("two tokens"),
                0o600,
                "one non-empty ASCII bearer token",
            ),
            (Some(TOKEN), 0o644, "chmod 600"),
        ] {
            let mut command = fixture.command();
            command.args(["gateway", "--listen", address, "--allow-wildcard-bind"]);
            if let Some(token) = token {
                fs::write(&fixture.credential, token).unwrap();
                fs::set_permissions(&fixture.credential, fs::Permissions::from_mode(mode)).unwrap();
                command.arg("--credential-file").arg(&fixture.credential);
            }
            let output = timeout(WAIT, command.output()).await.unwrap().unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(!output.status.success(), "{stderr}");
            assert!(stderr.contains(expected), "{address}: {stderr}");
            assert!(!stderr.contains("Kit gateway listening"), "{stderr}");
        }
    }
}

#[tokio::test]
async fn wildcard_bind_authenticates_http_requests() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture
        .gateway_with_bind("0.0.0.0:0", &["--allow-wildcard-bind"])
        .await;
    let url = url.replace("0.0.0.0", "127.0.0.1");
    for path in ["/acp/v2", "/v1"] {
        for token in [None, Some("wrong-token")] {
            let request = fixture.client.post(format!("{url}{path}")).json(&json!({}));
            let request = if let Some(token) = token {
                request.bearer_auth(token)
            } else {
                request
            };
            assert_eq!(
                request.send().await.unwrap().status(),
                reqwest::StatusCode::UNAUTHORIZED
            );
        }
    }
    assert_eq!(fixture.catalog(&url).await["sessions"], json!([]));
    stop_gateway(&mut gateway).await;
}

#[tokio::test]
async fn gateway_denies_missing_or_wrong_auth_and_unregistered_roots() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    for token in [None, Some("wrong-token")] {
        let request = fixture
            .client
            .post(format!("{url}/acp/v2"))
            .json(&json!({"jsonrpc":"2.0", "id":1, "method":"initialize", "params":{"protocolVersion":2,"capabilities":{},"info":{"name":"auth-test","version":"0"}}}));
        let request = if let Some(token) = token {
            request.bearer_auth(token)
        } else {
            request
        };
        assert_eq!(
            request.send().await.unwrap().status(),
            reqwest::StatusCode::UNAUTHORIZED
        );
    }
    assert_eq!(
        fixture
            .client
            .post(format!("{url}/v1"))
            .bearer_auth(TOKEN)
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );
    let descendant = fixture.root.join("child");
    fs::create_dir(&descendant).unwrap();
    let mut client = SdkClient::connect(&url).await;
    for (index, root) in [descendant, fixture.home.path().to_path_buf()]
        .iter()
        .enumerate()
    {
        let response = client
            .request(
                index as u64 + 2,
                "session/new",
                json!({"cwd":root,"mcpServers":[]}),
            )
            .await;
        assert!(response.get("error").is_some(), "{response}");
    }
    client.detach().await;
    assert_eq!(fixture.catalog(&url).await["sessions"], json!([]));
    stop_gateway(&mut gateway).await;
}

// The fake is only the HTTP provider boundary, following session_reasoning_effort.rs.
// The gateway, bridge, ACP child, inference loop, and transcript writer are real.
async fn delayed_provider(
    answer: &'static str,
) -> (
    Fixture,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let mut fixture = Fixture::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    fixture.provider_url = format!("http://{}/stream", listener.local_addr().unwrap());
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let provider = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut buffer = [0; 4096];
        let body = loop {
            let n = stream.read(&mut buffer).await.unwrap();
            assert!(n > 0, "provider request closed early");
            request.extend_from_slice(&buffer[..n]);
            if let Some(end) = request.windows(4).position(|s| s == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&request[..end]);
                let length: usize = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().unwrap())
                    })
                    .unwrap();
                if request.len() >= end + 4 + length {
                    break serde_json::from_slice::<Value>(&request[end + 4..end + 4 + length])
                        .unwrap();
                }
            }
        };
        assert!(
            body["messages"].as_array().unwrap().iter().any(|message| {
                message["role"] == "user"
                    && message["content"].to_string().contains("Complete offline")
            }),
            "{body}"
        );
        started_tx.send(()).unwrap();
        release_rx.await.unwrap();
        let chunk = json!({"id":"offline-test","choices":[{"index":0,"delta":{"role":"assistant","content":answer},"finish_reason":"stop"}]});
        let body = format!("data: {chunk}\n\ndata: [DONE]\n\n");
        stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
    });
    (fixture, started_rx, release_tx, provider)
}

#[tokio::test]
async fn sdk_replacement_rejects_stale_control_and_preserves_new_controller() {
    const ANSWER: &str = "New controller completed despite stale cancellation.";
    let (fixture, started_rx, release_tx, provider) = delayed_provider(ANSWER).await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut old = SdkClient::connect(&url).await;
    let created = old
        .request(
            2,
            "session/new",
            json!({"cwd":fixture.root,"mcpServers":[]}),
        )
        .await;
    assert!(created.get("error").is_none(), "{created}");
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    let option = created["result"]["configOptions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|option| option["type"] == "select")
        .expect("host advertised no select config option");
    let config = serde_json::to_value(agentkit_acp::v2::wire::SetSessionConfigOptionRequest::new(
        id.clone(),
        option["configId"].as_str().unwrap(),
        option["currentValue"].as_str().unwrap(),
    ))
    .unwrap();
    let mut new = SdkClient::connect(&url).await;
    let invalid = new
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root,"replayFrom":{"type":"_unsupported"}}),
        )
        .await;
    assert!(invalid.get("error").is_some(), "{invalid}");
    // Invalid replay must be checked before replacing the original controller.
    let configured = old
        .request(3, "session/set_config_option", config.clone())
        .await;
    assert!(configured.get("error").is_none(), "{configured}");
    let other = old
        .request(5, "session/new", json!({"cwd":fixture.root}))
        .await;
    assert!(other.get("error").is_none(), "{other}");
    let mut other_config = config.clone();
    other_config["sessionId"] = other["result"]["sessionId"].clone();
    let resumed = new
        .request(
            3,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root,"replayFrom":{"type":"start"}}),
        )
        .await;
    assert!(resumed.get("error").is_none(), "{resumed}");
    let unaffected = old
        .request(6, "session/set_config_option", other_config)
        .await;
    assert!(
        unaffected.get("error").is_none(),
        "replacement detached unrelated session: {unaffected}"
    );
    new.updates.clear();
    assert!(new.send(json!({"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":id,"prompt":[{"type":"text","text":"Complete offline"}]}})));
    timeout(WAIT, started_rx)
        .await
        .expect("new controller prompt never reached provider")
        .unwrap();
    // A notification has no response: the real prompt result below proves this
    // stale cancel did not reach the child, even if transport teardown raced it.
    old.send(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":id}}));
    old.assert_rejected_or_closed(
        4,
        "session/prompt",
        json!({"sessionId":id,"prompt":[{"type":"text","text":"Stale controller must not run"}]}),
    )
    .await;
    // Close the SDK transport (including its DELETE), not the resident session.
    // Replacement can already have closed the old stream with a transport error.
    old.channel.tx.close_channel();
    let _closed = timeout(WAIT, old.transport)
        .await
        .expect("old SDK transport did not terminate")
        .unwrap();
    release_tx.send(()).unwrap();
    timeout(WAIT, provider).await.unwrap().unwrap();
    let completed = new.response(4).await;
    assert!(completed.get("error").is_none(), "{completed}");
    // ACP v2 acknowledges acceptance with an empty response. Completion is
    // a state update, not the v1 stopReason response.
    timeout(WAIT, async {
        while !new
            .updates
            .iter()
            .any(|update| update["sessionUpdate"] == "state_update" && update["state"] == "idle")
        {
            let frame = new
                .channel
                .rx
                .next()
                .await
                .expect("transport closed before idle");
            let TransportFrame::Single(message) = frame else {
                panic!("unexpected batch");
            };
            let message = serde_json::to_value(message).unwrap();
            if message["method"] == "session/update" {
                new.updates.push(message["params"]["update"].clone());
            }
        }
    })
    .await
    .expect("new controller prompt never completed");
    assert_replayed_answer(&new.updates, ANSWER);
    let configured = new.request(5, "session/set_config_option", config).await;
    assert!(
        configured.get("error").is_none(),
        "new controller detached by stale DELETE: {configured}"
    );
    new.detach().await;
    stop_gateway(&mut gateway).await;
}

#[tokio::test]
async fn running_prompt_finishes_unattached_and_replays_after_restart() {
    const ANSWER: &str = "Completed while nobody was attached.";
    let (fixture, started_rx, release_tx, provider) = delayed_provider(ANSWER).await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut bridge = fixture.bridge(&url, None);
    let id = bridge.handshake().await;
    let prompt = json!({"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":id,"prompt":[{"type":"text","text":"Complete offline"}]}});
    bridge
        .stdin
        .write_all(format!("{prompt}\n").as_bytes())
        .await
        .unwrap();
    timeout(WAIT, started_rx)
        .await
        .expect("provider was not called")
        .unwrap();
    // SIGKILL cannot send graceful transport teardown or cancel. The lost
    // controller must not own inference lifetime.
    bridge.child.kill().await.unwrap();
    drop(bridge);
    release_tx.send(()).unwrap();
    timeout(WAIT, provider).await.unwrap().unwrap();

    // Observe the real durable write before making ANY new gateway/ACP request.
    // This proves completion did not depend on attachment or a new command.
    timeout(WAIT, async {
        loop {
            let completed = fs::read_dir(fixture.home.path().join(".kit/sessions"))
                .unwrap()
                .flat_map(|workspace| fs::read_dir(workspace.unwrap().path()).unwrap())
                .filter_map(Result::ok)
                .filter(|entry| {
                    entry
                        .path()
                        .file_name()
                        .is_some_and(|name| name == format!("{id}.jsonl").as_str())
                })
                .any(|entry| fs::read_to_string(entry.path()).unwrap().contains(ANSWER));
            if completed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("detached prompt never persisted its answer");

    let mut reconnected = fixture.bridge(&url, Some(&id));
    assert_eq!(reconnected.handshake().await, id);
    assert_replayed_answer(&reconnected.updates, ANSWER);
    // Transcript persistence precedes the final live state notification. A
    // resumed stream can truthfully replay running, then deliver idle later.
    timeout(WAIT, async {
        while !reconnected
            .updates
            .iter()
            .rev()
            .find(|update| update["sessionUpdate"] == "state_update")
            .is_some_and(|update| update["state"] == "idle")
        {
            let line = reconnected
                .stdout
                .next_line()
                .await
                .unwrap()
                .expect("bridge closed before final idle");
            let message: Value = serde_json::from_str(&line).unwrap();
            if message["method"] == "session/update" {
                reconnected
                    .updates
                    .push(message["params"]["update"].clone());
            }
        }
    })
    .await
    .expect("resumed stream never reached idle");
    let state = reconnected
        .updates
        .iter()
        .rev()
        .find(|update| update["sessionUpdate"] == "state_update");
    assert_eq!(
        state.map(|update| &update["state"]),
        Some(&json!("idle")),
        "{:?}",
        reconnected.updates
    );
    reconnected.detach().await;
    let mut sdk = SdkClient::connect(&url).await;
    let resumed = sdk.request(2, "session/resume", json!({"sessionId":id,"cwd":fixture.root,"mcpServers":[],"replayFrom":{"type":"start"}})).await;
    assert!(resumed.get("error").is_none(), "{resumed}");
    assert_replayed_answer(&sdk.updates, ANSWER);
    sdk.detach().await;
    stop_gateway(&mut gateway).await;

    let (mut gateway, url) = fixture.gateway().await;
    let mut restored = fixture.bridge(&url, Some(&id));
    assert_eq!(restored.handshake().await, id);
    assert_replayed_answer(&restored.updates, ANSWER);
    assert!(
        restored.updates.iter().any(|update| {
            update["sessionUpdate"] == "user_message"
                && update["content"].to_string().contains("Complete offline")
        }),
        "{:?}",
        restored.updates
    );
    restored.detach().await;
    let mut sdk = SdkClient::connect(&url).await;
    let resumed = sdk.request(2, "session/resume", json!({"sessionId":id,"cwd":fixture.root,"mcpServers":[],"replayFrom":{"type":"start"}})).await;
    assert!(resumed.get("error").is_none(), "{resumed}");
    assert_replayed_answer(&sdk.updates, ANSWER);
    sdk.detach().await;
    stop_gateway(&mut gateway).await;
}

fn assert_replayed_answer(updates: &[Value], answer: &str) {
    // Live replay carries chunks; durable transcript replay carries whole messages.
    let mut text = String::new();
    for update in updates {
        match update["sessionUpdate"].as_str() {
            Some("agent_message") => {
                for block in update["content"].as_array().unwrap() {
                    if let Some(content) = block["text"].as_str() {
                        text.push_str(content);
                    }
                }
            }
            Some("agent_message_chunk") => {
                if let Some(chunk) = update["content"]["text"].as_str() {
                    text.push_str(chunk);
                }
            }
            _ => {}
        }
    }
    assert_eq!(text, answer, "{updates:?}");
}

#[tokio::test]
async fn shutdown_reaps_resident_with_live_http_controller() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    let mut client = SdkClient::connect(&url).await;
    let created = client
        .request(2, "session/new", json!({"cwd":fixture.root}))
        .await;
    assert!(created.get("error").is_none(), "{created}");
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    // Keep the SDK/SSE connection alive while stopping the supervisor. It must
    // not make graceful shutdown wait indefinitely or retain the transcript lock.
    stop_gateway(&mut gateway).await;
    client.channel.tx.close_channel();
    let _closed = timeout(WAIT, client.transport).await.unwrap().unwrap();
    let (mut gateway, url) = fixture.gateway().await;
    let mut client = SdkClient::connect(&url).await;
    let restored = client
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"replayFrom":{"type":"start"}}),
        )
        .await;
    assert!(restored.get("error").is_none(), "{restored}");
    client.detach().await;
    stop_gateway(&mut gateway).await;
}

// A genuine provider boundary: each HTTP inference request is observable and
// independently released, including requests abandoned by session/cancel.
type ProviderAnswer = (&'static str, Option<&'static str>);
struct ProviderRelease(tokio::sync::oneshot::Sender<ProviderAnswer>);

impl ProviderRelease {
    fn send(self, answer: &'static str) -> Result<(), ProviderAnswer> {
        self.0.send((answer, None))
    }

    fn send_chunks(self, [first, second]: [&'static str; 2]) -> Result<(), ProviderAnswer> {
        self.0.send((first, Some(second)))
    }
}

type ProviderRequest = (Value, ProviderRelease);
async fn controlled_provider() -> (
    Fixture,
    tokio::sync::mpsc::Receiver<ProviderRequest>,
    tokio::task::JoinHandle<()>,
) {
    async fn inference(
        axum::extract::State(requests): axum::extract::State<
            tokio::sync::mpsc::Sender<ProviderRequest>,
        >,
        axum::Json(body): axum::Json<Value>,
    ) -> impl axum::response::IntoResponse {
        let (release, answer) = tokio::sync::oneshot::channel();
        requests
            .send((body, ProviderRelease(release)))
            .await
            .unwrap();
        let (first, second) = answer.await.unwrap_or(("abandoned", None));
        let mut parts = std::iter::once(first).chain(second).peekable();
        // Keep individual ACP frames below the frame ceiling even when the
        // complete answer is large enough to saturate an HTTP mailbox.
        let mut events = String::new();
        while let Some(mut remaining) = parts.next() {
            while !remaining.is_empty() {
                let mut end = remaining.len().min(64 * 1024);
                while !remaining.is_char_boundary(end) {
                    end -= 1;
                }
                let (content, rest) = remaining.split_at(end);
                let finish = if rest.is_empty() && parts.peek().is_none() {
                    Some("stop")
                } else {
                    None
                };
                let chunk = json!({"id":"controlled-test","choices":[{"index":0,"delta":{"role":"assistant","content":content},"finish_reason":finish}]});
                events.push_str(&format!("data: {chunk}\n\n"));
                remaining = rest;
            }
        }
        events.push_str("data: [DONE]\n\n");
        ([("content-type", "text/event-stream")], events)
    }
    let mut fixture = Fixture::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    fixture.provider_url = format!("http://{}/stream", listener.local_addr().unwrap());
    let (requests, received) = tokio::sync::mpsc::channel(8);
    let router = axum::Router::new()
        .fallback(axum::routing::post(inference))
        // Cumulative-output tests send genuine growing conversation history.
        // This provider fixture must not impose Axum's unrelated 2 MiB body cap.
        .layer(axum::extract::DefaultBodyLimit::max(16 * 1024 * 1024))
        .with_state(requests);
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (fixture, received, task)
}

impl SdkClient {
    async fn wait_idle(&mut self) {
        timeout(WAIT, async {
            loop {
                // A resumed controller can still receive the previous turn's
                // final idle event. Only accept idle after this turn ran.
                let mut running = false;
                for update in &self.updates {
                    if update["sessionUpdate"] == "state_update" {
                        if update["state"] == "running" {
                            running = true;
                        } else if running && update["state"] == "idle" {
                            return;
                        }
                    }
                }
                let TransportFrame::Single(message) = self
                    .channel
                    .rx
                    .next()
                    .await
                    .expect("transport closed before idle")
                else {
                    panic!("unexpected batch");
                };
                let message = serde_json::to_value(message).unwrap();
                if message["method"] == "session/update" {
                    self.updates.push(message["params"]["update"].clone());
                }
            }
        })
        .await
        .expect("session did not become idle");
    }

    async fn fence_prompt_admission(&mut self, session: &str) {
        // Same-connection POSTs and child dispatch are ordered. Status can
        // respond while inference is blocked, unlike the held prompt itself.
        let status = self
            .request(100, "kit/session/status", json!({"sessionId":session}))
            .await;
        assert_eq!(status["result"]["foregroundActive"], true, "{status}");
    }

    async fn start_prompt(&mut self, request: u64, session: &str, text: &str) {
        self.updates.clear();
        let response = self
            .request(
                request,
                "session/prompt",
                json!({"sessionId":session,"prompt":[{"type":"text","text":text}]}),
            )
            .await;
        assert!(response.get("error").is_none(), "{response}");
    }
}

#[tokio::test]
async fn bridge_healthy_connection_exceeds_former_lifetime_output_limit() {
    // Every provider answer and live ACP content frame is modest. Receiving the
    // previous turn's idle event is the pacing boundary, not elapsed time or an
    // assumption about socket buffering. The same bridge/HTTP connection and
    // resident session remain alive for the entire sequence.
    static ANSWER: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| "x".repeat(64 * 1024));
    const TURNS: usize = 129;
    assert!(TURNS * ANSWER.len() > 8 * 1024 * 1024);

    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut bridge = fixture.bridge(&url, None);
    let id = bridge.handshake().await;
    let mut received_bytes = 0;
    for turn in 0..TURNS {
        bridge.updates.clear();
        bridge
            .request(
                3 + turn as u64,
                "session/prompt",
                json!({"sessionId":id,"prompt":[{"type":"text","text":"Next answer"}]}),
            )
            .await;
        let (_, release) = timeout(WAIT, requests.recv())
            .await
            .expect("prompt did not reach the provider")
            .unwrap();
        release.send(ANSWER.as_str()).unwrap();
        timeout(WAIT, async {
            loop {
                let line = bridge
                    .stdout
                    .next_line()
                    .await
                    .unwrap()
                    .expect("healthy bridge closed before idle");
                let message: Value = serde_json::from_str(&line).unwrap();
                if message["method"] == "session/update" {
                    let update = &message["params"]["update"];
                    let idle =
                        update["sessionUpdate"] == "state_update" && update["state"] == "idle";
                    bridge.updates.push(update.clone());
                    if idle {
                        break;
                    }
                }
            }
        })
        .await
        .expect("healthy connection did not complete the next turn");
        assert_replayed_answer(&bridge.updates, ANSWER.as_str());
        received_bytes += ANSWER.len();
    }
    assert!(received_bytes > 8 * 1024 * 1024);
    // Request/response still works after exceeding the former lifetime cap;
    // there is deliberately no reconnect, resume, or prompt retry here.
    let listed = bridge
        .request(3 + TURNS as u64, "session/list", json!({}))
        .await;
    assert!(
        listed["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|session| { session["sessionId"].as_str() == Some(id.as_str()) })
    );
    bridge.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn sdk_steering_delivers_then_accepts_subsequent_prompt() {
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut client = SdkClient::connect(&url).await;
    let created = client
        .request(
            2,
            "session/new",
            json!({"cwd":fixture.root,"mcpServers":[]}),
        )
        .await;
    let id = created["result"]["sessionId"].as_str().unwrap();
    client.start_prompt(3, id, "First instruction").await;
    let (_, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert!(client.send(json!({"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":id,"delivery":"steer","prompt":[{"type":"text","text":"Use the steered instruction"}]}})));
    client.fence_prompt_admission(id).await;
    release.send("Initial answer").unwrap();
    let steer = client.response(4).await;
    let message_id = steer["result"]["messageId"]
        .as_str()
        .expect("insertion receipt");
    let (body, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert!(
        body["messages"]
            .to_string()
            .contains("Use the steered instruction"),
        "{body}"
    );
    release.send("Steered answer").unwrap();
    client.wait_idle().await;
    assert_replayed_answer(&client.updates, "Initial answerSteered answer");
    let mut active = false;
    let mut found_steer = false;
    for update in &client.updates {
        if update["sessionUpdate"] == "state_update" {
            if update["state"] == "running" {
                active = true;
            } else if active && update["state"] == "idle" {
                assert!(
                    found_steer,
                    "the original turn became idle before the steer was inserted"
                );
                break;
            }
        }
        found_steer |=
            update["sessionUpdate"] == "user_message" && update["messageId"] == message_id;
    }
    assert!(found_steer, "steer receipt has no matching user_message");
    client.start_prompt(5, id, "Next independent prompt").await;
    let (body, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert!(
        body["messages"]
            .to_string()
            .contains("Next independent prompt")
    );
    release.send("Subsequent answer").unwrap();
    client.wait_idle().await;
    assert_replayed_answer(&client.updates, "Subsequent answer");
    client.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn sdk_cancel_settles_then_accepts_subsequent_prompt() {
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut client = SdkClient::connect(&url).await;
    let created = client
        .request(
            2,
            "session/new",
            json!({"cwd":fixture.root,"mcpServers":[]}),
        )
        .await;
    let id = created["result"]["sessionId"].as_str().unwrap();
    client
        .start_prompt(3, id, "Cancel this blocked inference")
        .await;
    let (_, abandoned) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert!(
        client.send(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":id}}))
    );
    // Cancellation must settle without waiting for the provider to complete.
    client.wait_idle().await;
    client.start_prompt(4, id, "Healthy after cancel").await;
    let (body, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert!(
        body["messages"]
            .to_string()
            .contains("Healthy after cancel")
    );
    release.send("Recovered after cancellation").unwrap();
    client.wait_idle().await;
    assert_replayed_answer(&client.updates, "Recovered after cancellation");
    drop(abandoned);
    client.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn sdk_transport_loss_preserves_running_prompt_and_replays() {
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut client = SdkClient::connect(&url).await;
    let created = client
        .request(
            2,
            "session/new",
            json!({"cwd":fixture.root,"mcpServers":[]}),
        )
        .await;
    let id = created["result"]["sessionId"].as_str().unwrap();
    client
        .start_prompt(3, id, "Survive lost HTTP transport")
        .await;
    let (_, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    // Abort the actual HTTP client driver, without DELETE or session/cancel.
    client.transport.abort();
    assert!(client.transport.await.unwrap_err().is_cancelled());
    drop(client.channel);
    release.send("Completed after HTTP transport loss").unwrap();
    // Observe durable completion before a new HTTP request can refresh a lease.
    timeout(WAIT, async {
        loop {
            let complete = fs::read_dir(fixture.home.path().join(".kit/sessions"))
                .unwrap()
                .flat_map(|workspace| fs::read_dir(workspace.unwrap().path()).unwrap())
                .filter_map(Result::ok)
                .filter(|entry| entry.file_name() == format!("{id}.jsonl").as_str())
                .any(|entry| {
                    fs::read_to_string(entry.path())
                        .unwrap()
                        .contains("Completed after HTTP transport loss")
                });
            if complete {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("lost HTTP transport cancelled inference");
    let mut resumed = SdkClient::connect(&url).await;
    let response = resumed
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root,"replayFrom":{"type":"start"}}),
        )
        .await;
    assert!(response.get("error").is_none(), "{response}");
    // Durable output can precede delivery of the final chunk to the resident
    // gateway actor. A resume may therefore receive it live rather than replay.
    resumed.wait_idle().await;
    assert_replayed_answer(&resumed.updates, "Completed after HTTP transport loss");
    resumed
        .start_prompt(3, id, "Healthy after transport loss")
        .await;
    let (_, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    release.send("New controller answer").unwrap();
    resumed.wait_idle().await;
    assert_replayed_answer(&resumed.updates, "New controller answer");
    resumed.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn sdk_keyed_steering_reuses_the_inserted_id_after_gateway_restart() {
    const CORRECTION: &str = "Apply this keyed correction once";
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut client = SdkClient::connect(&url).await;
    let created = client
        .request(2, "session/new", json!({"cwd":fixture.root}))
        .await;
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    client.start_prompt(3, &id, "Original work").await;
    let (_, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let params = json!({"sessionId":id,"delivery":"steer","idempotencyKey":"test-keyed-correction","prompt":[{"type":"text","text":CORRECTION}]});
    assert!(client.send(json!({"jsonrpc":"2.0","id":4,"method":"session/prompt","params":params})));
    client.fence_prompt_admission(&id).await;
    release.send("First answer").unwrap();
    let response = client.response(4).await;
    let inserted_id = response["result"]["messageId"]
        .as_str()
        .expect("insertion receipt");
    let (_, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    release.send("Corrected answer").unwrap();
    client.wait_idle().await;
    client.detach().await;
    stop_gateway(&mut gateway).await;

    let (mut gateway, url) = fixture.gateway().await;
    let mut resumed = SdkClient::connect(&url).await;
    let response = resumed
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root,"replayFrom":{"type":"start"}}),
        )
        .await;
    assert!(response.get("error").is_none(), "{response}");
    let retry = resumed.request(3, "session/prompt", params).await;
    assert_eq!(retry["result"]["messageId"], inserted_id, "{retry}");
    assert!(
        requests.try_recv().is_err(),
        "retry started another inference"
    );
    assert!(
        resumed
            .updates
            .iter()
            .all(|update| !update.to_string().contains("test-keyed-correction"))
    );
    resumed.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn sdk_queued_prompt_starts_a_separate_turn() {
    sdk_waiting_prompt_starts_a_separate_turn(Some("queue")).await;
}

#[tokio::test]
async fn sdk_ordinary_prompt_can_be_submitted_while_busy() {
    sdk_waiting_prompt_starts_a_separate_turn(None).await;
}

async fn sdk_waiting_prompt_starts_a_separate_turn(delivery: Option<&str>) {
    const FIRST: &str = "Finish this task first";
    const FOLLOW_UP: &str = "Do this after the first task";
    const FIRST_ANSWER: [&str; 1] = ["First answer"];
    const FOLLOW_UP_ANSWER: [&str; 2] = ["Follow-up ", "answer"];
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut client = SdkClient::connect(&url).await;
    let created = client
        .request(2, "session/new", json!({"cwd":fixture.root}))
        .await;
    let id = created["result"]["sessionId"].as_str().unwrap();
    client.updates.clear();
    let first = client
        .request(
            3,
            "session/prompt",
            json!({"sessionId":id,"prompt":[{"type":"text","text":FIRST}]}),
        )
        .await;
    let first_id = first["result"]["messageId"]
        .as_str()
        .expect("first insertion receipt");
    let (first_body, release_first) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let first_messages = first_body["messages"].to_string();
    assert!(first_messages.contains(FIRST) && !first_messages.contains(FOLLOW_UP));

    let mut params = json!({"sessionId":id,"prompt":[{"type":"text","text":FOLLOW_UP}]});
    if let Some(delivery) = delivery {
        params["delivery"] = json!(delivery);
    }
    assert!(client.send(json!({"jsonrpc":"2.0","id":4,"method":"session/prompt","params":params})));
    client.fence_prompt_admission(id).await;
    assert!(matches!(
        requests.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    release_first.send(FIRST_ANSWER[0]).unwrap();
    let queued = client.response(4).await;
    let queued_id = queued["result"]["messageId"]
        .as_str()
        .expect("queued insertion receipt");
    assert_ne!(first_id, queued_id);
    let (second_body, release_second) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert!(
        second_body["messages"].to_string().contains(FOLLOW_UP),
        "{second_body}"
    );
    release_second.send_chunks(FOLLOW_UP_ANSWER).unwrap();
    // A new session can also send an initial idle snapshot with no stop reason.
    let is_idle_snapshot = |update: &Value| {
        update["sessionUpdate"] == "state_update"
            && update["state"] == "idle"
            && update["stopReason"].is_null()
    };
    timeout(WAIT, async {
        let is_turn_idle = |update: &Value| {
            update["sessionUpdate"] == "state_update"
                && update["state"] == "idle"
                && !is_idle_snapshot(update)
        };
        let mut idle_count = client
            .updates
            .iter()
            .filter(|update| is_turn_idle(update))
            .count();
        while idle_count < 2 {
            let Some(TransportFrame::Single(message)) = client.channel.rx.next().await else {
                panic!("connection closed before queued work finished");
            };
            let message = serde_json::to_value(message).unwrap();
            if message["method"] == "session/update" {
                let update = &message["params"]["update"];
                idle_count += usize::from(is_turn_idle(update));
                client.updates.push(update.clone());
            }
        }
    })
    .await
    .expect("queued turn did not finish");

    // Ignore unrelated usage/metadata updates, but require both complete turn
    // lifecycles with no input or output leaking across the first idle boundary.
    let lifecycle: Vec<_> = client
        .updates
        .iter()
        .filter(|update| {
            matches!(
                update["sessionUpdate"].as_str(),
                Some("state_update" | "user_message" | "agent_message" | "agent_message_chunk")
            )
        })
        .skip_while(|update| is_idle_snapshot(update))
        .collect();
    assert_eq!(
        lifecycle.len(),
        6 + FIRST_ANSWER.len() + FOLLOW_UP_ANSWER.len(),
        "{lifecycle:?}"
    );
    let (first_turn, queued_turn) = lifecycle.split_at(3 + FIRST_ANSWER.len());
    let mut answer_ids = Vec::new();
    for (turn, receipt_id, prompt, answer) in [
        (first_turn, first_id, FIRST, FIRST_ANSWER.as_slice()),
        (
            queued_turn,
            queued_id,
            FOLLOW_UP,
            FOLLOW_UP_ANSWER.as_slice(),
        ),
    ] {
        let [running, input, chunks @ .., idle] = turn else {
            panic!("incomplete turn lifecycle: {turn:?}");
        };
        assert_eq!(running["sessionUpdate"], "state_update", "{turn:?}");
        assert_eq!(running["state"], "running", "{turn:?}");
        assert_eq!(input["sessionUpdate"], "user_message", "{turn:?}");
        assert_eq!(input["messageId"], receipt_id, "{turn:?}");
        assert_eq!(
            input["content"],
            json!([{"type":"text","text":prompt}]),
            "{turn:?}"
        );
        let answer_id = chunks[0]["messageId"].as_str().expect("answer message ID");
        for (chunk, text) in chunks.iter().zip(answer) {
            assert_eq!(chunk["sessionUpdate"], "agent_message_chunk", "{turn:?}");
            assert_eq!(chunk["messageId"], answer_id, "{turn:?}");
            assert_eq!(
                chunk["content"],
                json!({"type":"text","text":text}),
                "{turn:?}"
            );
        }
        answer_ids.push(answer_id);
        assert_eq!(idle["sessionUpdate"], "state_update", "{turn:?}");
        assert_eq!(idle["state"], "idle", "{turn:?}");
        assert_eq!(idle["stopReason"], "end_turn", "{turn:?}");
    }
    assert_ne!(answer_ids[0], answer_ids[1]);
    client.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn sdk_stop_keeps_a_pending_explicit_steer() {
    const CORRECTION: &str = "Act on the correction after Stop";
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut client = SdkClient::connect(&url).await;
    let created = client
        .request(2, "session/new", json!({"cwd":fixture.root}))
        .await;
    let id = created["result"]["sessionId"].as_str().unwrap();
    client.start_prompt(3, id, "Stop this work").await;
    let (_, _original_release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert!(client.send(json!({"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":id,"delivery":"steer","prompt":[{"type":"text","text":CORRECTION}]}})));
    assert!(
        client.send(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":id}}))
    );
    let inserted = client.response(4).await;
    assert!(inserted["result"]["messageId"].is_string(), "{inserted}");
    let cancelled = |update: &Value| {
        update["sessionUpdate"] == "state_update"
            && update["state"] == "idle"
            && update["stopReason"] == "cancelled"
    };
    if !client.updates.iter().any(cancelled) {
        timeout(WAIT, async {
            while let Some(TransportFrame::Single(message)) = client.channel.rx.next().await {
                let message = serde_json::to_value(message).unwrap();
                if message["method"] == "session/update" {
                    let update = message["params"]["update"].clone();
                    let stopped = cancelled(&update);
                    client.updates.push(update);
                    if stopped {
                        return;
                    }
                }
            }
            panic!("connection closed before the cancelled turn was reported");
        })
        .await
        .expect("cancelled turn was not reported");
    }
    let (body, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert!(body["messages"].to_string().contains(CORRECTION), "{body}");
    client.updates.retain(|update| update["state"] != "idle");
    release.send("Correction applied").unwrap();
    client.wait_idle().await;
    client.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn sdk_withdraws_a_held_steer_through_the_gateway() {
    const WITHDRAWN: &str = "Withdraw this instruction before inference";
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut client = SdkClient::connect(&url).await;
    let created = client
        .request(2, "session/new", json!({"cwd":fixture.root}))
        .await;
    let id = created["result"]["sessionId"].as_str().unwrap();
    client
        .start_prompt(3, id, "Run while a steer is pending")
        .await;
    let (_, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert!(client.send(json!({"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":id,"delivery":"steer","prompt":[{"type":"text","text":WITHDRAWN}]}})));
    assert!(
        client.send(json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":4}}))
    );
    let withdrawn = client.response(4).await;
    assert_eq!(withdrawn["error"]["code"], -32800, "{withdrawn}");
    release.send("Answer without withdrawn steer").unwrap();
    client.wait_idle().await;
    assert!(!client.updates.iter().any(|update| {
        update["sessionUpdate"] == "user_message" && update.to_string().contains(WITHDRAWN)
    }));
    client
        .start_prompt(5, id, "Continue after withdrawal")
        .await;
    let (body, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert!(!body["messages"].to_string().contains(WITHDRAWN), "{body}");
    release.send("Healthy after withdrawal").unwrap();
    client.wait_idle().await;
    client.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn sdk_cold_and_resident_replay_preference_matrix() {
    const ANSWER: &str = "History for the replay preference matrix";
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut seed = SdkClient::connect(&url).await;
    let created = seed
        .request(2, "session/new", json!({"cwd":fixture.root}))
        .await;
    let id = created["result"]["sessionId"].as_str().unwrap();
    seed.start_prompt(3, id, "Seed replay history").await;
    let (_, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    release.send(ANSWER).unwrap();
    seed.wait_idle().await;
    seed.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();

    // Each cold preference is followed by every resident preference, also
    // proving a no-replay cold restore still seeds the later full replay cache.
    for cold in [None, Some(Value::Null), Some(json!({"type":"start"}))] {
        let (mut gateway, url) = fixture.gateway().await;
        for (index, replay) in [cold, None, Some(Value::Null), Some(json!({"type":"start"}))]
            .into_iter()
            .enumerate()
        {
            let mut client = SdkClient::connect(&url).await;
            let mut params = json!({"sessionId":id,"cwd":fixture.root});
            if let Some(replay) = replay {
                params["replayFrom"] = replay;
            }
            let expected = params["replayFrom"] == json!({"type":"start"});
            let response = client.request(2, "session/resume", params.clone()).await;
            assert!(
                response.get("error").is_none(),
                "case {index}: {params}: {response}"
            );
            if expected {
                assert_replayed_answer(&client.updates, ANSWER);
            } else {
                assert!(
                    !client.updates.iter().any(|update| matches!(
                        update["sessionUpdate"].as_str(),
                        Some(
                            "user_message"
                                | "user_message_chunk"
                                | "agent_message"
                                | "agent_message_chunk"
                                | "agent_thought"
                                | "agent_thought_chunk"
                        )
                    )),
                    "case {index}: {params}: {:?}",
                    client.updates
                );
            }
            client.detach().await;
        }
        stop_gateway(&mut gateway).await;
    }
}

// Deterministic generic ACP HTTP fixture: no dependency on a control plane.
// Session streams use the SAME path plus Acp-Session-Id, not a sessions URL.
async fn next_event(response: &mut reqwest::Response, buffer: &mut String) -> Value {
    timeout(WAIT, async {
        loop {
            if let Some(end) = buffer.find("\n\n") {
                let event: String = buffer.drain(..end + 2).collect();
                if let Some(data) = event.lines().find_map(|line| line.strip_prefix("data: ")) {
                    return serde_json::from_str(data).unwrap();
                }
            } else {
                let bytes = response.chunk().await.unwrap().expect("SSE closed");
                buffer.push_str(std::str::from_utf8(&bytes).unwrap());
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn pinned_sdk_http_initialize_capabilities_and_session_stream_contract() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    let endpoint = format!("{url}/acp/v2");
    let initialize = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"generic-http-fixture","version":"1"},"capabilities":{}}});
    let response = fixture
        .client
        .post(&endpoint)
        .bearer_auth(TOKEN)
        .json(&initialize)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    let connection = response.headers()["acp-connection-id"]
        .to_str()
        .unwrap()
        .to_owned();
    assert!(!connection.is_empty());
    let initialized: Value = response.json().await.unwrap();
    assert_eq!(
        initialized,
        json!({"jsonrpc":"2.0","id":1,"result":{
            "protocolVersion":2,"info":{"name":"kit-gateway","version":env!("CARGO_PKG_VERSION")},
            "capabilities":{"_meta":{"kit/session/status":{},"kit/subagent/steer":{}},"session":{"prompt":{"image":{},"audio":{},"embeddedContext":{},"delivery":{"steer":{},"queue":{}}},"list":{},"mcp":{"stdio":{},"http":{},"_meta":{"kit/updateMcp":{"method":"_kit/session/update_mcp","upsert":true}}}}},
            "_meta":{"kit/gateway":{"experimental":true,"transport":"bounded-http","maxFrameBytes":1048576,"coreBufferedBytesPerDirection":16777216,"httpEgressBytesPerConnection":4194304,"liveReplayLimitBytes":8388608,"liveReplayLimitEvents":4093}}
        }})
    );
    let mut stream = fixture
        .client
        .get(&endpoint)
        .bearer_auth(TOKEN)
        .header("Acp-Connection-Id", &connection)
        .header("Accept", "text/event-stream")
        .send()
        .await
        .unwrap();
    assert_eq!(stream.status(), reqwest::StatusCode::OK);
    assert_eq!(stream.headers()["content-type"], "text/event-stream");
    assert_eq!(stream.headers()["acp-connection-id"], connection);
    let response = fixture
        .client
        .post(&endpoint)
        .bearer_auth(TOKEN)
        .header("Acp-Connection-Id", &connection)
        .json(&json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":fixture.root}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    let created = next_event(&mut stream, &mut String::new()).await;
    assert_eq!(created["id"], 2);
    let id = created["result"]["sessionId"].as_str().unwrap();
    let mut session = fixture
        .client
        .get(&endpoint)
        .bearer_auth(TOKEN)
        .header("Acp-Connection-Id", &connection)
        .header("Acp-Session-Id", id)
        .header("Accept", "text/event-stream")
        .send()
        .await
        .unwrap();
    assert_eq!(session.status(), reqwest::StatusCode::OK);
    assert_eq!(session.headers()["acp-session-id"], id);
    assert_eq!(session.headers()["acp-connection-id"], connection);
    assert_eq!(session.headers()["content-type"], "text/event-stream");
    // All HTTP entry points reject missing/wrong bearer before processing the
    // valid connection/session IDs, including prompt delivery requests.
    let invalid_prompt = json!({"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":id,"delivery":"interrupt","prompt":[{"type":"text","text":"not inserted"}]}});
    for token in [None, Some("wrong-token")] {
        for method in [
            reqwest::Method::GET,
            reqwest::Method::POST,
            reqwest::Method::DELETE,
        ] {
            let request = fixture
                .client
                .request(method.clone(), &endpoint)
                .header("Acp-Connection-Id", &connection)
                .header("Acp-Session-Id", id);
            let request = if method == reqwest::Method::POST {
                request.json(&invalid_prompt)
            } else {
                request
            };
            let request = if let Some(token) = token {
                request.bearer_auth(token)
            } else {
                request
            };
            assert_eq!(
                request.send().await.unwrap().status(),
                reqwest::StatusCode::UNAUTHORIZED
            );
        }
    }
    let response = fixture
        .client
        .post(&endpoint)
        .bearer_auth(TOKEN)
        .header("Acp-Connection-Id", &connection)
        .header("Acp-Session-Id", id)
        .json(&invalid_prompt)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    let mut buffer = String::new();
    let rejected = loop {
        let event = next_event(&mut session, &mut buffer).await;
        if event["id"] == 3 {
            break event;
        }
        assert_eq!(event["method"], "session/update");
        assert_eq!(event["params"]["sessionId"], id);
    };
    assert_eq!(rejected["error"]["code"], -32602, "{rejected}");
    let response = fixture
        .client
        .delete(&endpoint)
        .bearer_auth(TOKEN)
        .header("Acp-Connection-Id", &connection)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    drop(session);
    drop(stream);
    stop_gateway(&mut gateway).await;
}

fn limit_test_initialize() -> Value {
    json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"http-limit-test","version":"0"},"capabilities":{}}})
}

async fn initialize_limit_test_connection(fixture: &Fixture, endpoint: &str) -> String {
    let response = fixture
        .client
        .post(endpoint)
        .bearer_auth(TOKEN)
        .json(&limit_test_initialize())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let connection = response.headers()["acp-connection-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let initialized: Value = response.json().await.unwrap();
    assert_eq!(initialized["result"]["protocolVersion"], 2, "{initialized}");
    connection
}

#[tokio::test]
async fn bundled_catalog_releases_connection_slots_on_every_exit() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    // Exceed the simultaneous-connection limit using sequential real bounded
    // clients. Successful CLI exit must await DELETE, not leak logical slots.
    for _ in 0..65 {
        let output = timeout(
            WAIT,
            fixture
                .command()
                .args(["gateway", "list", "--url", &url, "--credential-file"])
                .arg(&fixture.credential)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let catalog: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(catalog["sessions"], json!([]));
    }
    stop_gateway(&mut gateway).await;
}

#[tokio::test]
async fn gateway_http_connection_limit_releases_slot_after_graceful_delete() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    let endpoint = format!("{url}/acp/v2");
    // Initialize only: no session actor or inference provider is involved. Consume
    // each response before the next POST so request admission is not the limit.
    let mut connections = Vec::new();
    for _ in 0..64 {
        let connection = initialize_limit_test_connection(&fixture, &endpoint).await;
        assert!(!connections.contains(&connection));
        connections.push(connection);
    }
    let rejected = fixture
        .client
        .post(&endpoint)
        .bearer_auth(TOKEN)
        .json(&limit_test_initialize())
        .send()
        .await
        .unwrap();
    // The bounded SDK reports connection admission exhaustion as explicit 429;
    // the gateway's separate concurrent-request admission uses 503.
    assert_eq!(rejected.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    let deleted = fixture
        .client
        .delete(&endpoint)
        .bearer_auth(TOKEN)
        .header("Acp-Connection-Id", &connections[0])
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), reqwest::StatusCode::ACCEPTED);
    let replacement = initialize_limit_test_connection(&fixture, &endpoint).await;
    assert!(!connections.contains(&replacement));
    // Replacing exactly the released slot fills the current limit again.
    let rejected = fixture
        .client
        .post(&endpoint)
        .bearer_auth(TOKEN)
        .json(&limit_test_initialize())
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    stop_gateway(&mut gateway).await;
}

#[tokio::test]
async fn gateway_http_rejects_streamed_body_over_one_mib_without_content_length() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    let endpoint = format!("{url}/acp/v2");
    // Valid JSON plus legal trailing whitespace isolates byte admission from
    // parsing. An unknown-length reqwest stream uses HTTP/1.1 chunked framing.
    let mut body = serde_json::to_vec(&limit_test_initialize()).unwrap();
    body.resize(1024 * 1024 + 1, b' ');
    let chunks: Vec<_> = body
        .chunks(16 * 1024)
        .map(|chunk| Ok::<_, std::io::Error>(chunk.to_vec()))
        .collect();
    let request = fixture
        .client
        .post(&endpoint)
        .bearer_auth(TOKEN)
        .version(reqwest::Version::HTTP_11)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(reqwest::Body::wrap_stream(futures_util::stream::iter(
            chunks,
        )))
        .build()
        .unwrap();
    assert!(
        !request
            .headers()
            .contains_key(reqwest::header::CONTENT_LENGTH)
    );
    assert_eq!(request.body().unwrap().as_bytes(), None);
    let rejected = fixture.client.execute(request).await.unwrap();
    assert_eq!(rejected.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
    // A rejected unknown-length initialization must not poison other connections.
    let mut unrelated = SdkClient::connect(&url).await;
    let listed = unrelated.request(2, "session/list", json!({})).await;
    assert!(listed.get("error").is_none(), "{listed}");
    assert!(listed.get("result").is_some(), "{listed}");
    unrelated.detach().await;
    stop_gateway(&mut gateway).await;
}

#[tokio::test]
async fn unread_session_mailbox_terminates_http_but_preserves_resident_prompt() {
    static ANSWER: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!("{}MAILBOX_SATURATION_COMPLETE", "x".repeat(80 * 64 * 1024))
    });
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let endpoint = format!("{url}/acp/v2");
    let connection = initialize_limit_test_connection(&fixture, &endpoint).await;
    let mut stream = fixture
        .client
        .get(&endpoint)
        .bearer_auth(TOKEN)
        .header("Acp-Connection-Id", &connection)
        .header("Accept", "text/event-stream")
        .send()
        .await
        .unwrap();
    assert_eq!(stream.status(), reqwest::StatusCode::OK);
    let mut buffer = String::new();
    let created = fixture.client.post(&endpoint).bearer_auth(TOKEN)
        .header("Acp-Connection-Id", &connection)
        .json(&json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":fixture.root,"mcpServers":[]}}))
        .send().await.unwrap();
    assert_eq!(created.status(), reqwest::StatusCode::ACCEPTED);
    let created = next_event(&mut stream, &mut buffer).await;
    assert_eq!(created["id"], 2);
    let id = created["result"]["sessionId"].as_str().unwrap();

    // Never open Acp-Session-Id SSE. The real SDK creates the session mailbox
    // when routing its first notification; only a session GET can drain it.
    // Connection SSE remains readable for EOF, with no socket-buffer or
    // scheduler-speed assumption about how slowly a connected reader consumes.
    // The session/prompt reply is session-routed too; the provider request below
    // proves the resident child accepted the turn without draining that reply.
    let accepted = fixture.client.post(&endpoint).bearer_auth(TOKEN)
        .header("Acp-Connection-Id", &connection)
        .json(&json!({"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":id,"prompt":[{"type":"text","text":"Finish despite unread session output"}]}}))
        .send().await.unwrap();
    assert_eq!(accepted.status(), reqwest::StatusCode::ACCEPTED);
    let (_, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    // More than 4 MiB / 64 frames, but each provider/ACP chunk is only 64 KiB.
    release.send(ANSWER.as_str()).unwrap();
    timeout(WAIT, async {
        while stream.chunk().await.unwrap().is_some() {}
    })
    .await
    .expect("saturated HTTP connection did not reach EOF");
    let rejected = fixture
        .client
        .post(&endpoint)
        .bearer_auth(TOKEN)
        .header("Acp-Connection-Id", &connection)
        .json(&json!({"jsonrpc":"2.0","id":4,"method":"session/list","params":{}}))
        .send()
        .await
        .unwrap();
    // Stream EOF can precede registry removal: the SDK rejects a registered
    // closing connection with 410, and a removed connection with 404.
    assert!(matches!(
        rejected.status(),
        reqwest::StatusCode::GONE | reqwest::StatusCode::NOT_FOUND
    ));

    // The accepted resident turn must finish durably without a new controller
    // refreshing its lease, even though its original HTTP connection is gone.
    timeout(WAIT, async {
        loop {
            let complete = fs::read_dir(fixture.home.path().join(".kit/sessions"))
                .unwrap()
                .flat_map(|workspace| fs::read_dir(workspace.unwrap().path()).unwrap())
                .filter_map(Result::ok)
                .filter(|entry| entry.file_name() == format!("{id}.jsonl").as_str())
                .any(|entry| {
                    fs::read_to_string(entry.path())
                        .unwrap()
                        .contains(ANSWER.as_str())
                });
            if complete {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("HTTP egress saturation cancelled the accepted resident prompt");

    // Durable content can precede the child's final idle notification. This
    // regression proves transport isolation, not a current-state/no-replay
    // snapshot: do not race a second prompt against uncertain resident state.
    let mut fresh = SdkClient::connect(&url).await;
    let listed = fresh.request(2, "session/list", json!({})).await;
    assert!(
        listed["result"]["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|session| session["sessionId"] == id)
    );
    fresh.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

// Real reverse proxy: successful frames, statuses, and headers come from the
// gateway process. A single-owner arbiter selects faults from parsed wire data.
#[derive(Clone)]
struct RecoveryProxyState {
    upstream: String,
    client: reqwest::Client,
    inspect: tokio::sync::mpsc::Sender<ProxyInspection>,
}
struct ProxyInspection {
    phase: &'static str,
    frame: Value,
    decision: tokio::sync::oneshot::Sender<bool>,
}
struct ProxyFault {
    phase: &'static str,
    pointer: &'static str,
    value: Value,
}
struct RecoveryProxy {
    url: String,
    server: tokio::task::JoinHandle<()>,
    arbiter: tokio::task::JoinHandle<()>,
    observed: tokio::sync::mpsc::UnboundedReceiver<Value>,
}
impl RecoveryProxyState {
    async fn drop_frame(&self, phase: &'static str, frame: Value) -> bool {
        let (decision, result) = tokio::sync::oneshot::channel();
        self.inspect
            .send(ProxyInspection {
                phase,
                frame,
                decision,
            })
            .await
            .unwrap();
        result.await.unwrap()
    }
}
fn broken_proxy_body() -> axum::body::Body {
    axum::body::Body::from_stream(futures_util::stream::once(async {
        Err::<axum::body::Bytes, _>(std::io::Error::other("intentional test transport loss"))
    }))
}
async fn recovery_proxy_forward(
    axum::extract::State(state): axum::extract::State<RecoveryProxyState>,
    request: axum::extract::Request,
) -> axum::response::Response {
    let (parts, body) = request.into_parts();
    let body = axum::body::to_bytes(body, 16 * 1024 * 1024).await.unwrap();
    if let Ok(frame) = serde_json::from_slice::<Value>(&body)
        && state.drop_frame("request", frame).await
    {
        return axum::response::Response::new(broken_proxy_body());
    }
    let mut headers = parts.headers;
    headers.remove("host");
    headers.remove("content-length");
    let response = state
        .client
        .request(parts.method, format!("{}{}", state.upstream, parts.uri))
        .headers(headers)
        .body(body)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let mut headers = response.headers().clone();
    headers.remove("content-length");
    headers.remove("transfer-encoding");
    let sse = headers
        .get("content-type")
        .is_some_and(|value| value == "text/event-stream");
    let body = if sse {
        let (send, receive) = tokio::sync::mpsc::channel::<Result<Vec<u8>, std::io::Error>>(8);
        tokio::spawn(async move {
            let mut stream = response.bytes_stream();
            let mut buffer = Vec::new();
            while let Some(chunk) = stream.next().await {
                let Ok(chunk) = chunk else {
                    let _ = send
                        .send(Err(std::io::Error::other("upstream closed")))
                        .await;
                    return;
                };
                buffer.extend_from_slice(&chunk);
                while let Some(end) = buffer.windows(2).position(|bytes| bytes == b"\n\n") {
                    let event: Vec<_> = buffer.drain(..end + 2).collect();
                    let text = std::str::from_utf8(&event).unwrap();
                    for data in text.lines().filter_map(|line| line.strip_prefix("data:")) {
                        let frame: Value = serde_json::from_str(data.trim()).unwrap();
                        if state.drop_frame("sse", frame).await {
                            let _ = send
                                .send(Err(std::io::Error::other("intentional SSE loss")))
                                .await;
                            return;
                        }
                    }
                    if send.send(Ok(event)).await.is_err() {
                        return;
                    }
                }
            }
        });
        axum::body::Body::from_stream(futures_util::stream::unfold(receive, |mut receive| async {
            receive.recv().await.map(|chunk| (chunk, receive))
        }))
    } else {
        axum::body::Body::from_stream(response.bytes_stream())
    };
    let mut response = axum::response::Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}
impl RecoveryProxy {
    async fn start(upstream: &str, faults: Vec<ProxyFault>) -> Self {
        let (inspect, mut inspections) = tokio::sync::mpsc::channel::<ProxyInspection>(32);
        let (observed, received) = tokio::sync::mpsc::unbounded_channel();
        let arbiter = tokio::spawn(async move {
            let mut faults = std::collections::VecDeque::from(faults);
            while let Some(inspection) = inspections.recv().await {
                let drop_frame = faults.front().is_some_and(|fault| {
                    fault.phase == inspection.phase
                        && inspection.frame.pointer(fault.pointer) == Some(&fault.value)
                });
                if drop_frame {
                    faults.pop_front();
                }
                let _ = observed.send(
                    json!({"phase":inspection.phase,"frame":inspection.frame,"dropped":drop_frame}),
                );
                let _ = inspection.decision.send(drop_frame);
            }
        });
        let state = RecoveryProxyState {
            upstream: upstream.into(),
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
            inspect,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new()
            .fallback(recovery_proxy_forward)
            .with_state(state);
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            url,
            server,
            arbiter,
            observed: received,
        }
    }
    fn observations(&mut self) -> Vec<Value> {
        let mut result = Vec::new();
        while let Ok(value) = self.observed.try_recv() {
            result.push(value);
        }
        result
    }
}
impl Drop for RecoveryProxy {
    fn drop(&mut self) {
        self.server.abort();
        self.arbiter.abort();
    }
}
impl Bridge {
    async fn send_wire(&mut self, message: Value) {
        self.stdin
            .write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
    }
    async fn read_wire(&mut self) -> Value {
        let line = timeout(WAIT, self.stdout.next_line())
            .await
            .expect("bridge wire output timed out")
            .unwrap()
            .expect("bridge stdout closed");
        serde_json::from_str(&line).unwrap()
    }
    async fn recovery_until(&mut self, kind: &str) -> Vec<Value> {
        timeout(WAIT, async {
            let mut frames = Vec::new();
            loop {
                let frame = self.read_wire().await;
                let done = frame["params"]["_meta"]["kit/gatewayRecovery"]["kind"] == kind;
                frames.push(frame);
                if done {
                    return frames;
                }
            }
        })
        .await
        .expect("recovery did not reach expected terminal boundary")
    }
}
fn wire_method_count(observed: &[Value], method: &str) -> usize {
    observed
        .iter()
        .filter(|entry| entry["phase"] == "request" && entry["frame"]["method"] == method)
        .count()
}
#[tokio::test]
async fn bridge_recovery_transient_preinitialize_drop() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    let mut proxy = RecoveryProxy::start(
        &url,
        vec![ProxyFault {
            phase: "request",
            pointer: "/method",
            value: json!("initialize"),
        }],
    )
    .await;
    let mut bridge = fixture.bridge(&proxy.url, None);
    let id = bridge.handshake().await;
    assert!(!id.is_empty());
    let observed = proxy.observations();
    assert_eq!(wire_method_count(&observed, "initialize"), 2);
    assert_eq!(wire_method_count(&observed, "session/new"), 1);
    bridge.detach().await;
    stop_gateway(&mut gateway).await;
}
#[tokio::test]
async fn bridge_recovery_lost_create_never_creates_again() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    let mut proxy = RecoveryProxy::start(
        &url,
        vec![ProxyFault {
            phase: "sse",
            pointer: "/id",
            value: json!(2),
        }],
    )
    .await;
    let mut bridge = fixture.bridge(&proxy.url, None);
    bridge.request(1, "initialize", json!({"protocolVersion":2,"info":{"name":"fault-test","version":"0"},"capabilities":{}})).await;
    bridge.send_wire(json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":fixture.root,"mcpServers":[]}})).await;
    let response = loop {
        let frame = bridge.read_wire().await;
        if frame["id"] == 2 {
            break frame;
        }
    };
    assert_eq!(
        response["error"]["data"]["reason"], "outcome_unknown",
        "{response}"
    );
    timeout(WAIT, bridge.child.wait())
        .await
        .expect("unknown create outcome must terminate without retry")
        .unwrap();
    let listed = fixture.catalog(&url).await;
    let sessions = listed["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 1, "{listed}");
    assert_eq!(sessions[0]["_meta"]["kit.gateway.state"], "resident");
    let observed = proxy.observations();
    assert_eq!(wire_method_count(&observed, "session/new"), 1);
    let id = sessions[0]["sessionId"].as_str().unwrap();
    let mut explicit = fixture.bridge(&url, Some(id));
    assert_eq!(explicit.handshake().await, id);
    explicit.detach().await;
    stop_gateway(&mut gateway).await;
}

async fn bridge_active_recovery_faults(interrupt_replay: bool) {
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut faults = vec![ProxyFault {
        phase: "sse",
        pointer: "/id",
        value: json!(3),
    }];
    if interrupt_replay {
        faults.push(ProxyFault {
            phase: "sse",
            pointer: "/params/update/state",
            value: json!("running"),
        });
    }
    let mut proxy = RecoveryProxy::start(&url, faults).await;
    let mut bridge = fixture.bridge(&proxy.url, None);
    let id = bridge.handshake().await;
    bridge.send_wire(json!({"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":id,"prompt":[{"type":"text","text":"Accepted exactly once"}]}})).await;
    // The real provider's response remains held while HTTP recovery executes.
    let (_, abandoned) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let frames = bridge.recovery_until("commit").await;
    let metadata: Vec<_> = frames
        .iter()
        .filter_map(|frame| frame["params"]["_meta"].get("kit/gatewayRecovery"))
        .collect();
    let committed = *metadata.last().unwrap();
    let epoch = committed["epoch"].as_u64().unwrap();
    assert!(epoch > 0);
    assert_eq!(committed["historyAvailable"], true);
    assert_eq!(committed["stateSnapshot"], true);
    assert_eq!(committed["configSnapshot"], true);
    assert_eq!(
        metadata
            .iter()
            .filter(|meta| meta["kind"] == "commit")
            .count(),
        1
    );
    assert!(
        metadata
            .iter()
            .any(|meta| meta["kind"] == "begin" && meta["epoch"] == epoch)
    );
    let candidate: Vec<_> = frames
        .iter()
        .filter(|frame| {
            let meta = &frame["params"]["_meta"]["kit/gatewayRecovery"];
            meta["kind"] == "replay" && meta["epoch"] == epoch
        })
        .collect();
    assert!(!candidate.is_empty());
    assert!(
        candidate
            .iter()
            .all(|frame| frame["params"]["sessionId"] == id)
    );
    assert!(
        candidate
            .iter()
            .any(|frame| frame["params"]["update"]["sessionUpdate"] == "config_option_update")
    );
    assert!(
        candidate
            .iter()
            .any(|frame| frame["params"]["update"]["state"] == "running")
    );
    assert!(candidate.iter().any(|frame| {
        frame["params"]["update"]
            .to_string()
            .contains("Accepted exactly once")
    }));
    assert_eq!(frames.iter().filter(|frame| frame["id"] == 3).count(), 1);
    let uncertain = frames.iter().find(|frame| frame["id"] == 3).unwrap();
    assert_eq!(uncertain["error"]["data"]["reason"], "outcome_unknown");
    assert_eq!(uncertain["error"]["data"]["method"], "session/prompt");
    assert_eq!(uncertain["error"]["data"]["sessionId"], id);
    if interrupt_replay {
        assert!(
            metadata
                .iter()
                .any(|meta| meta["kind"] == "begin" && meta["epoch"].as_u64().unwrap() < epoch)
        );
    }
    // Cancellation acts on the original accepted run, without releasing its
    // provider response. A subsequent prompt must be the second provider call.
    bridge
        .send_wire(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":id}}))
        .await;
    bridge.wait_wire_idle().await;
    bridge
        .request(
            4,
            "session/prompt",
            json!({"sessionId":id,"prompt":[{"type":"text","text":"Healthy after recovery"}]}),
        )
        .await;
    let (body, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    assert!(
        body["messages"]
            .to_string()
            .contains("Healthy after recovery"),
        "{body}"
    );
    release.send("Recovered exactly once").unwrap();
    let completed = bridge.wait_wire_idle().await;
    let updates: Vec<_> = completed
        .iter()
        .map(|frame| frame["params"]["update"].clone())
        .collect();
    assert_replayed_answer(&updates, "Recovered exactly once");
    assert!(requests.try_recv().is_err(), "unexpected extra inference");
    let observed = proxy.observations();
    let attempts = if interrupt_replay { 3 } else { 2 };
    assert_eq!(wire_method_count(&observed, "initialize"), attempts);
    assert_eq!(wire_method_count(&observed, "session/resume"), attempts - 1);
    assert_eq!(wire_method_count(&observed, "session/new"), 1);
    assert_eq!(wire_method_count(&observed, "session/prompt"), 2);
    assert_eq!(wire_method_count(&observed, "session/cancel"), 1);
    assert!(
        observed
            .iter()
            .filter(|entry| entry["frame"]["method"] == "session/resume")
            .all(|entry| entry["frame"]["params"]["sessionId"] == id)
    );
    drop(abandoned);
    bridge.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

impl Bridge {
    async fn wait_wire_idle(&mut self) -> Vec<Value> {
        timeout(WAIT, async {
            let mut frames = Vec::new();
            loop {
                let frame = self.read_wire().await;
                let idle = frame["params"]["update"]["sessionUpdate"] == "state_update"
                    && frame["params"]["update"]["state"] == "idle";
                frames.push(frame);
                if idle {
                    return frames;
                }
            }
        })
        .await
        .expect("recovered bridge did not become idle")
    }
}

#[tokio::test]
async fn bridge_recovery_lost_prompt_response_cancels_original_run() {
    bridge_active_recovery_faults(false).await;
}

#[tokio::test]
async fn bridge_recovery_interrupted_replay_commits_only_fresh_candidate() {
    bridge_active_recovery_faults(true).await;
}

#[tokio::test]
async fn bridge_recovery_wrong_auth_is_terminal_without_retry() {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    let mut proxy = RecoveryProxy::start(&url, vec![]).await;
    // The gateway has already read its credential; only this bridge reads the
    // changed isolated fixture file. The proxy forwards the actual HTTP 401.
    fs::write(&fixture.credential, "incorrect-test-token").unwrap();
    let mut bridge = fixture.bridge(&proxy.url, None);
    bridge.send_wire(json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"wrong-auth","version":"0"},"capabilities":{}}})).await;
    let response = loop {
        let frame = bridge.read_wire().await;
        if frame["id"] == 1 {
            break frame;
        }
    };
    assert!(response.get("error").is_some(), "{response}");
    let Bridge {
        stdin,
        mut stdout,
        mut child,
        ..
    } = bridge;
    drop(stdin);
    timeout(WAIT, async {
        while stdout.next_line().await.unwrap().is_some() {}
        child.wait().await.unwrap();
    })
    .await
    .expect("unauthorized bridge did not stop");
    let observed = proxy.observations();
    assert_eq!(wire_method_count(&observed, "initialize"), 1);
    assert_eq!(wire_method_count(&observed, "session/new"), 0);
    assert_eq!(wire_method_count(&observed, "session/resume"), 0);
    stop_gateway(&mut gateway).await;
}

#[tokio::test]
async fn bridge_recovery_replaced_controller_never_steals_session_back() {
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut proxy = RecoveryProxy::start(&url, vec![]).await;
    let mut old = fixture.bridge(&proxy.url, None);
    let id = old.handshake().await;
    let mut replacement = SdkClient::connect(&url).await;
    let resumed = replacement
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root,"replayFrom":{"type":"start"}}),
        )
        .await;
    assert!(resumed.get("error").is_none(), "{resumed}");
    let frames = old.recovery_until("failed").await;
    assert!(
        !frames
            .iter()
            .any(|frame| frame["params"]["_meta"]["kit/gatewayRecovery"]["kind"] == "commit")
    );
    replacement
        .start_prompt(3, &id, "Only replacement controls this session")
        .await;
    let (_, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    release.send("Replacement retained authority").unwrap();
    replacement.wait_idle().await;
    let observed = proxy.observations();
    assert_eq!(wire_method_count(&observed, "initialize"), 1);
    assert_eq!(wire_method_count(&observed, "session/resume"), 0);
    assert_eq!(wire_method_count(&observed, "session/new"), 1);
    let _ = old.child.kill().await;
    replacement.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn bridge_recovery_explicit_no_replay_oversized_history_snapshots_idle_and_running() {
    static ANSWER: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| "h".repeat(64 * 1024));
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut seed = SdkClient::connect(&url).await;
    let created = seed
        .request(
            2,
            "session/new",
            json!({"cwd":fixture.root,"mcpServers":[]}),
        )
        .await;
    let id = created["result"]["sessionId"].as_str().unwrap();
    // Pace every turn on actual idle, not socket buffering or a sleep. Each
    // individual turn fits egress while cumulative journal history exceeds 8MiB.
    for turn in 0..129 {
        seed.start_prompt(3 + turn, id, "Grow history").await;
        let (_, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
        release.send(ANSWER.as_str()).unwrap();
        seed.wait_idle().await;
    }
    seed.detach().await;
    let mut full = SdkClient::connect(&url).await;
    let denied = full
        .request(
            2,
            "session/resume",
            json!({"sessionId":id,"cwd":fixture.root,"replayFrom":{"type":"start"}}),
        )
        .await;
    assert!(
        denied.get("error").is_some(),
        "full replay unexpectedly succeeded"
    );
    full.detach().await;
    let mut idle = fixture.bridge_options(&url, Some(id), true);
    assert_no_replay_snapshot(&mut idle, id, "idle").await;
    idle.request(
        3,
        "session/prompt",
        json!({"sessionId":id,"prompt":[{"type":"text","text":"Remain running through snapshot"}]}),
    )
    .await;
    let (_, abandoned) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let mut active = fixture.bridge_options(&url, Some(id), true);
    assert_no_replay_snapshot(&mut active, id, "running").await;
    active
        .send_wire(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":id}}))
        .await;
    active.wait_wire_idle().await;
    drop(abandoned);
    let _ = idle.child.kill().await;
    active.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

async fn assert_no_replay_snapshot(bridge: &mut Bridge, id: &str, state: &str) {
    bridge.request(1, "initialize", json!({"protocolVersion":2,"info":{"name":"snapshot-test","version":"0"},"capabilities":{}})).await;
    bridge.send_wire(json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/ignored","mcpServers":[]}})).await;
    let frames = timeout(WAIT, async {
        let mut frames = Vec::new();
        let mut response = false;
        let mut commit = false;
        while !response || !commit {
            let frame = bridge.read_wire().await;
            if frame["id"] == 2 {
                assert!(frame.get("error").is_none(), "{frame}");
                assert_eq!(frame["result"]["sessionId"], id);
                response = true;
            }
            commit |= frame["params"]["_meta"]["kit/gatewayRecovery"]["kind"] == "commit";
            frames.push(frame);
        }
        frames
    })
    .await
    .expect("explicit no-replay resume did not commit");
    let commit = frames
        .iter()
        .find(|frame| frame["params"]["_meta"]["kit/gatewayRecovery"]["kind"] == "commit")
        .unwrap();
    let meta = &commit["params"]["_meta"]["kit/gatewayRecovery"];
    assert_eq!(meta["historyAvailable"], false);
    assert_eq!(meta["stateSnapshot"], true);
    assert_eq!(meta["configSnapshot"], true);
    let candidate: Vec<_> = frames
        .iter()
        .filter(|frame| frame["params"]["_meta"]["kit/gatewayRecovery"]["kind"] == "replay")
        .collect();
    assert_eq!(
        candidate.len(),
        2,
        "no-replay must contain only authoritative config and state"
    );
    assert!(
        candidate
            .iter()
            .all(|frame| frame["params"]["sessionId"] == id)
    );
    assert_eq!(
        candidate[0]["params"]["update"]["sessionUpdate"],
        "config_option_update"
    );
    assert!(candidate[0]["params"]["update"]["configOptions"].is_array());
    assert_eq!(
        candidate[1]["params"]["update"]["sessionUpdate"],
        "state_update"
    );
    assert_eq!(candidate[1]["params"]["update"]["state"], state);
}

#[path = "gateway_background_cancel/mod.rs"]
mod background_cancel;

// Seed durable history only after every writer has exited. No prompt or model
// request is needed: replay must work even when inference is unavailable.
async fn assert_bridge_replays_ready_history(records: usize) {
    let fixture = Fixture::new();
    let (mut gateway, url) = fixture.gateway().await;
    let mut bridge = fixture.bridge(&url, None);
    let id = bridge.handshake().await;
    bridge.detach().await;
    stop_gateway(&mut gateway).await;
    let path = fs::read_dir(fixture.home.path().join(".kit/sessions"))
        .unwrap()
        .flat_map(|workspace| fs::read_dir(workspace.unwrap().path()).unwrap())
        .filter_map(Result::ok)
        .find(|entry| entry.file_name() == format!("{id}.jsonl").as_str())
        .unwrap()
        .path();
    let mut transcript = fs::read_to_string(&path).unwrap();
    let mut record: Value = serde_json::from_str(transcript.lines().next().unwrap()).unwrap();
    let generation = transcript
        .lines()
        .map(|line| {
            serde_json::from_str::<Value>(line).unwrap()["generation"]
                .as_u64()
                .unwrap()
        })
        .max()
        .unwrap();
    for index in 0..records {
        record["generation"] = json!(generation + index as u64 + 1);
        record["item"] = json!({
            "kind":"Assistant", "id":format!("replay-{index}"),
            "created_at":1_700_000_000_000u64 + index as u64,
            "finish_reason":"Completed", "metadata":{}, "usage":null,
            "parts":[{"Text":{"text":format!("History entry {index:04}"),"metadata":{}}}]
        });
        transcript.push_str(&serde_json::to_string(&record).unwrap());
        transcript.push('\n');
    }
    fs::write(path, transcript).unwrap();
    let (mut gateway, url) = fixture.gateway().await;
    let mut bridge = fixture.bridge(&url, Some(&id));
    assert_eq!(bridge.handshake().await, id);
    let expected = (0..records)
        .map(|index| format!("History entry {index:04}"))
        .collect::<String>();
    assert_replayed_answer(&bridge.updates, &expected);
    // Each assistant record expands into multiple wire events; this exceeds
    // the incoming channel's fixed frame bound without increasing that bound.
    assert!(bridge.updates.len() >= records);
    bridge.detach().await;
    stop_gateway(&mut gateway).await;
}

#[tokio::test]
async fn bridge_replays_thirteen_short_history_records() {
    assert_bridge_replays_ready_history(13).await;
}

#[tokio::test]
async fn bridge_replays_160_short_history_records() {
    assert_bridge_replays_ready_history(160).await;
}

#[tokio::test]
async fn bridge_replays_1000_short_history_records() {
    assert_bridge_replays_ready_history(1000).await;
}

#[tokio::test]
async fn standard_close_releases_residency_and_preserves_explicit_resume() {
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;
    let mut client = SdkClient::connect(&url).await;
    let created = client
        .request(
            2,
            "session/new",
            json!({"cwd":fixture.root,"mcpServers":[]}),
        )
        .await;
    assert!(created.get("error").is_none(), "{created}");
    let id = created["result"]["sessionId"].as_str().unwrap().to_owned();
    client.start_prompt(10, &id, "Persist before closing").await;
    let (_, release) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    release.send("Durable answer before close.").unwrap();
    client.wait_idle().await;
    client.updates.clear();
    let closed = client
        .request(3, "session/close", json!({"sessionId":id}))
        .await;
    assert!(closed.get("error").is_none(), "{closed}");
    timeout(WAIT, async {
        loop {
            let catalog = client.request(4, "session/list", json!({})).await;
            if catalog["result"]["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| {
                    row["sessionId"] == id && row["_meta"]["kit.gateway.state"] == "restorable"
                })
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let resumed = client.request(5, "session/resume", json!({"sessionId":id,"cwd":fixture.root,"mcpServers":[],"replayFrom":{"type":"start"}})).await;
    assert!(resumed.get("error").is_none(), "{resumed}");
    assert_eq!(resumed["result"]["sessionId"], id);
    assert_replayed_answer(&client.updates, "Durable answer before close.");
    client.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn pinned_session_creates_fans_out_replays_current_turn_and_restores_across_restart() {
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture
        .gateway_with_bind("127.0.0.1:0", &["--pinned-session", "pinned-e2e"])
        .await;

    // Connect two real ACP HTTP SDK clients simultaneously.
    let mut c1 = SdkClient::connect(&url).await;
    let created = c1
        .request(
            2,
            "session/new",
            json!({"cwd": fixture.root, "mcpServers": []}),
        )
        .await;
    assert!(created.get("error").is_none(), "{created}");
    assert_eq!(created["result"]["sessionId"], "pinned-e2e");

    let mut c2 = SdkClient::connect(&url).await;
    let attached = c2
        .request(
            2,
            "session/resume",
            json!({"sessionId": "pinned-e2e", "cwd": fixture.root}),
        )
        .await;
    assert!(attached.get("error").is_none(), "{attached}");
    assert_eq!(attached["result"]["sessionId"], "pinned-e2e");

    // Turn 1: submitted by c1, updates fan out to BOTH c1 and c2.
    c1.start_prompt(10, "pinned-e2e", "First pinned question")
        .await;
    let (_, release1) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    release1.send("First pinned answer.").unwrap();
    c1.wait_idle().await;
    c2.wait_idle().await;
    assert_replayed_answer(&c1.updates, "First pinned answer.");
    assert_replayed_answer(&c2.updates, "First pinned answer.");

    // Turn 2: submitted by c2; then c3 joins with `_kit_current_turn` and sees Turn 2 only.
    c2.start_prompt(11, "pinned-e2e", "Second pinned question")
        .await;
    let (_, release2) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    release2.send("Second pinned answer.").unwrap();
    c1.wait_idle().await;
    c2.wait_idle().await;

    let mut c3 = SdkClient::connect(&url).await;
    let resumed_turn = c3
        .request(
            2,
            "session/resume",
            json!({
                "sessionId": "pinned-e2e",
                "cwd": fixture.root,
                "replayFrom": {"type": "_kit_current_turn"}
            }),
        )
        .await;
    assert!(resumed_turn.get("error").is_none(), "{resumed_turn}");
    assert_replayed_answer(&c3.updates, "Second pinned answer.");
    let c3_json = serde_json::to_string(&c3.updates).unwrap();
    assert!(
        !c3_json.contains("First pinned answer."),
        "current-turn replay should exclude Turn 1: {c3_json}"
    );

    c1.detach().await;
    c2.detach().await;
    c3.detach().await;
    stop_gateway(&mut gateway).await;

    // Restart gateway pinned to the same ID -> restores existing transcript from disk!
    let (mut gateway2, url2) = fixture
        .gateway_with_bind("127.0.0.1:0", &["--pinned-session", "pinned-e2e"])
        .await;
    let mut c4 = SdkClient::connect(&url2).await;
    let restored = c4
        .request(
            2,
            "session/resume",
            json!({
                "sessionId": "pinned-e2e",
                "cwd": fixture.root,
                "replayFrom": {"type": "start"}
            }),
        )
        .await;
    assert!(restored.get("error").is_none(), "{restored}");
    assert_eq!(restored["result"]["sessionId"], "pinned-e2e");
    assert_replayed_answer(&c4.updates, "First pinned answer.Second pinned answer.");

    c4.detach().await;
    stop_gateway(&mut gateway2).await;
    provider.abort();
}

#[tokio::test]
async fn pinned_real_child_detached_steer_retry_dedup_and_after_insertion_idempotency() {
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture
        .gateway_with_bind("127.0.0.1:0", &["--pinned-session", "pinned-steer-real"])
        .await;

    // Client 1 creates and starts a busy turn.
    let mut c1 = SdkClient::connect(&url).await;
    let created = c1
        .request(
            2,
            "session/new",
            json!({"cwd": fixture.root, "mcpServers": []}),
        )
        .await;
    assert!(created.get("error").is_none(), "{created}");
    c1.start_prompt(3, "pinned-steer-real", "Start initial turn")
        .await;
    let (_, release1) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();

    // Client 2 (deliverer 1) attaches, submits a keyed steer while turn is busy, fences, and detaches!
    let mut c2 = SdkClient::connect(&url).await;
    let attached2 = c2
        .request(
            2,
            "session/resume",
            json!({"sessionId": "pinned-steer-real", "cwd": fixture.root}),
        )
        .await;
    assert!(attached2.get("error").is_none(), "{attached2}");
    assert!(c2.send(json!({
        "jsonrpc": "2.0",
        "id": 10,
        "method": "session/prompt",
        "params": {
            "sessionId": "pinned-steer-real",
            "delivery": "steer",
            "idempotencyKey": "real-key-1",
            "prompt": [{"type": "text", "text": "Steered exactly once"}]
        }
    })));
    c2.fence_prompt_admission("pinned-steer-real").await;
    c2.detach().await;

    // Client 3 (deliverer 2) attaches and retries with the SAME idempotencyKey while still held!
    let mut c3 = SdkClient::connect(&url).await;
    let attached3 = c3
        .request(
            2,
            "session/resume",
            json!({"sessionId": "pinned-steer-real", "cwd": fixture.root}),
        )
        .await;
    assert!(attached3.get("error").is_none(), "{attached3}");
    assert!(c3.send(json!({
        "jsonrpc": "2.0",
        "id": 11,
        "method": "session/prompt",
        "params": {
            "sessionId": "pinned-steer-real",
            "delivery": "steer",
            "idempotencyKey": "real-key-1",
            "prompt": [{"type": "text", "text": "Steered exactly once"}]
        }
    })));
    c3.fence_prompt_admission("pinned-steer-real").await;

    // Release Turn 1 -> steer is inserted ONCE, c3 receives its receipt with messageId.
    release1.send("First part.").unwrap();
    let steer_receipt = c3.response(11).await;
    assert!(steer_receipt.get("error").is_none(), "{steer_receipt}");
    let message_id = steer_receipt["result"]["messageId"]
        .as_str()
        .expect("steer insertion receipt")
        .to_owned();

    let (body2, release2) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let body2_str = body2["messages"].to_string();
    assert_eq!(
        body2_str.matches("Steered exactly once").count(),
        1,
        "held steer + detached retry must insert exactly once: {body2_str}"
    );
    release2.send("Steered continuation.").unwrap();
    c1.wait_idle().await;
    c3.wait_idle().await;

    // After-insertion idempotency across attachments: Client 1 replays the same idempotencyKey
    // and receives the EXACT same messageId without invoking the provider again!
    let replay_receipt = c1
        .request(
            20,
            "session/prompt",
            json!({
                "sessionId": "pinned-steer-real",
                "delivery": "steer",
                "idempotencyKey": "real-key-1",
                "prompt": [{"type": "text", "text": "Steered exactly once"}]
            }),
        )
        .await;
    assert!(replay_receipt.get("error").is_none(), "{replay_receipt}");
    assert_eq!(replay_receipt["result"]["messageId"], message_id);
    assert!(
        requests.try_recv().is_err(),
        "after-insertion idempotent replay must not start a new provider turn"
    );

    c1.detach().await;
    c3.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn pinned_real_child_retry_storm_reparents_and_does_not_block_other_client() {
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture
        .gateway_with_bind("127.0.0.1:0", &["--pinned-session", "pinned-storm"])
        .await;

    // Client 1 creates the session and starts a busy turn.
    let mut c1 = SdkClient::connect(&url).await;
    let created = c1
        .request(
            2,
            "session/new",
            json!({"cwd": fixture.root, "mcpServers": []}),
        )
        .await;
    assert!(created.get("error").is_none(), "{created}");
    c1.start_prompt(3, "pinned-storm", "Start busy turn").await;
    let (_, release1) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();

    // Initial deliverer submits a held steer with idempotencyKey "storm-key", fences, and detaches.
    let mut first = SdkClient::connect(&url).await;
    let attached = first
        .request(
            2,
            "session/resume",
            json!({"sessionId": "pinned-storm", "cwd": fixture.root}),
        )
        .await;
    assert!(attached.get("error").is_none(), "{attached}");
    assert!(first.send(json!({
        "jsonrpc": "2.0",
        "id": 10,
        "method": "session/prompt",
        "params": {
            "sessionId": "pinned-storm",
            "delivery": "steer",
            "idempotencyKey": "storm-key",
            "prompt": [{"type": "text", "text": "Storm message once"}]
        }
    })));
    first.fence_prompt_admission("pinned-storm").await;
    first.detach().await;

    // 265 detached retries (> agentkit-acp's 256-attempt PendingPrompts ceiling!).
    // Re-parenting ensures zero extra child attempts are created, so neither the gateway
    // nor the real child's PendingPrompts table is exhausted.
    let mut retry_client = SdkClient::connect(&url).await;
    for attempt in 0..265u64 {
        let base_id = 100 + attempt * 10;
        let resumed = retry_client
            .request(
                base_id,
                "session/resume",
                json!({"sessionId": "pinned-storm", "cwd": fixture.root}),
            )
            .await;
        assert!(
            resumed.get("error").is_none(),
            "attempt {attempt}: {resumed}"
        );
        assert!(retry_client.send(json!({
            "jsonrpc": "2.0",
            "id": base_id + 1,
            "method": "session/prompt",
            "params": {
                "sessionId": "pinned-storm",
                "delivery": "steer",
                "idempotencyKey": "storm-key",
                "prompt": [{"type": "text", "text": "Storm message once"}]
            }
        })));
        // Local session/close detaches ONLY this attachment in FIFO order after session/prompt.
        let closed = retry_client
            .request(
                base_id + 2,
                "session/close",
                json!({"sessionId": "pinned-storm"}),
            )
            .await;
        assert!(closed.get("error").is_none(), "attempt {attempt}: {closed}");
    }
    retry_client.detach().await;

    // Final deliverer re-attaches, retries "storm-key", and stays attached for the receipt.
    let mut final_deliverer = SdkClient::connect(&url).await;
    let resumed_final = final_deliverer
        .request(
            2,
            "session/resume",
            json!({"sessionId": "pinned-storm", "cwd": fixture.root}),
        )
        .await;
    assert!(resumed_final.get("error").is_none(), "{resumed_final}");
    assert!(final_deliverer.send(json!({
        "jsonrpc": "2.0",
        "id": 50,
        "method": "session/prompt",
        "params": {
            "sessionId": "pinned-storm",
            "delivery": "steer",
            "idempotencyKey": "storm-key",
            "prompt": [{"type": "text", "text": "Storm message once"}]
        }
    })));
    final_deliverer.fence_prompt_admission("pinned-storm").await;

    // A second, completely different client submits a different steer -> must NOT be blocked!
    let mut other_client = SdkClient::connect(&url).await;
    let resumed_other = other_client
        .request(
            2,
            "session/resume",
            json!({"sessionId": "pinned-storm", "cwd": fixture.root}),
        )
        .await;
    assert!(resumed_other.get("error").is_none(), "{resumed_other}");
    assert!(other_client.send(json!({
        "jsonrpc": "2.0",
        "id": 60,
        "method": "session/prompt",
        "params": {
            "sessionId": "pinned-storm",
            "delivery": "steer",
            "idempotencyKey": "other-client-key",
            "prompt": [{"type": "text", "text": "Other client steer"}]
        }
    })));
    other_client.fence_prompt_admission("pinned-storm").await;

    // Release Turn 1 -> both distinct steers insert cleanly and each client gets its receipt!
    release1.send("First turn done.").unwrap();
    let storm_receipt = final_deliverer.response(50).await;
    assert!(storm_receipt.get("error").is_none(), "{storm_receipt}");
    assert!(storm_receipt["result"]["messageId"].as_str().is_some());

    let other_receipt = other_client.response(60).await;
    assert!(other_receipt.get("error").is_none(), "{other_receipt}");
    assert!(other_receipt["result"]["messageId"].as_str().is_some());

    let (body2, release2) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let body2_str = body2["messages"].to_string();
    assert_eq!(
        body2_str.matches("Storm message once").count(),
        1,
        "265 retries must insert storm message exactly once: {body2_str}"
    );
    assert_eq!(
        body2_str.matches("Other client steer").count(),
        1,
        "second client's steer must also be inserted: {body2_str}"
    );
    release2.send("Steered turn done.").unwrap();
    c1.wait_idle().await;
    final_deliverer.wait_idle().await;
    other_client.wait_idle().await;

    c1.detach().await;
    final_deliverer.detach().await;
    other_client.detach().await;
    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn default_gateway_capability_forwarding_and_replay_cursors_with_real_child() {
    let (fixture, mut requests, provider) = controlled_provider().await;
    let (mut gateway, url) = fixture.gateway().await;

    // 1. Default-mode client with capabilities: {} (e.g. headless/Go client) must NOT see ask_user.
    let mut headless = SdkClient::connect(&url).await;
    let created_headless = headless
        .request(
            2,
            "session/new",
            json!({"cwd": fixture.root, "mcpServers": []}),
        )
        .await;
    assert!(
        created_headless.get("error").is_none(),
        "{created_headless}"
    );
    let headless_id = created_headless["result"]["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    headless
        .start_prompt(3, &headless_id, "Check headless tools")
        .await;
    let (headless_body, release_h) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let headless_has_ask_user = headless_body["tools"]
        .as_array()
        .is_some_and(|tools| tools.iter().any(|t| t["function"]["name"] == "ask_user"));
    assert!(
        !headless_has_ask_user,
        "client with capabilities:{{}} must not receive ask_user tool: {headless_body}"
    );
    release_h.send("Headless ok.").unwrap();
    headless.wait_idle().await;
    headless.detach().await;

    // 2. Default-mode client declaring elicitation.form DOES see ask_user in the real child,
    //    AND can use _kit_current_turn and _kit_message replay cursors on session/resume!
    let mut interactive =
        SdkClient::connect_with_capabilities(&url, json!({"elicitation": {"form": {}}})).await;
    let created_interactive = interactive
        .request(
            2,
            "session/new",
            json!({"cwd": fixture.root, "mcpServers": []}),
        )
        .await;
    assert!(
        created_interactive.get("error").is_none(),
        "{created_interactive}"
    );
    let sid = created_interactive["result"]["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Turn 1
    interactive
        .start_prompt(3, &sid, "First default turn")
        .await;
    let (interactive_body, release1) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    let interactive_has_ask_user = interactive_body["tools"]
        .as_array()
        .is_some_and(|tools| tools.iter().any(|t| t["function"]["name"] == "ask_user"));
    assert!(
        interactive_has_ask_user,
        "client declaring elicitation.form must receive ask_user tool: {interactive_body}"
    );
    release1.send("First default answer.").unwrap();
    interactive.wait_idle().await;

    // Turn 2
    interactive
        .start_prompt(4, &sid, "Second default turn")
        .await;
    let (_, release2) = timeout(WAIT, requests.recv()).await.unwrap().unwrap();
    release2.send("Second default answer.").unwrap();
    interactive.wait_idle().await;
    let turn2_user_msg_id = interactive
        .updates
        .iter()
        .find_map(|u| {
            (u["sessionUpdate"] == "user_message"
                && u["content"].to_string().contains("Second default turn"))
            .then(|| u["messageId"].as_str().map(str::to_owned))
            .flatten()
        })
        .expect("Turn 2 user_message with messageId");
    interactive.detach().await;

    // Resume in default mode with _kit_current_turn -> Turn 2 only!
    let mut resumer1 = SdkClient::connect(&url).await;
    let resumed_turn = resumer1
        .request(
            2,
            "session/resume",
            json!({
                "sessionId": sid,
                "cwd": fixture.root,
                "replayFrom": {"type": "_kit_current_turn"}
            }),
        )
        .await;
    assert!(resumed_turn.get("error").is_none(), "{resumed_turn}");
    assert_replayed_answer(&resumer1.updates, "Second default answer.");
    assert!(
        !serde_json::to_string(&resumer1.updates)
            .unwrap()
            .contains("First default answer.")
    );
    resumer1.detach().await;

    // Resume in default mode with _kit_message(turn2_user_msg_id) -> Turn 2 inclusively!
    let mut resumer2 = SdkClient::connect(&url).await;
    let resumed_msg = resumer2
        .request(
            2,
            "session/resume",
            json!({
                "sessionId": sid,
                "cwd": fixture.root,
                "replayFrom": {
                    "type": "_kit_message",
                    "sessionId": sid,
                    "messageId": turn2_user_msg_id
                }
            }),
        )
        .await;
    assert!(resumed_msg.get("error").is_none(), "{resumed_msg}");
    assert_replayed_answer(&resumer2.updates, "Second default answer.");
    assert!(
        !serde_json::to_string(&resumer2.updates)
            .unwrap()
            .contains("First default answer.")
    );
    resumer2.detach().await;

    stop_gateway(&mut gateway).await;
    provider.abort();
}

#[tokio::test]
async fn pinned_cold_start_binds_to_existing_workspace_and_rejects_conflicting_or_ambiguous_projects()
 {
    let (fixture, _started, release, provider) = delayed_provider("Workspace A answer.").await;
    let _ = release.send(());
    let project_a = fixture.root.clone();
    let project_b = fixture.home.path().join("project-b");
    fs::create_dir(&project_b).unwrap();
    let project_b = project_b.canonicalize().unwrap();
    let project_b_str = project_b.to_string_lossy().into_owned();

    // 1. Start pinned gateway with both approved projects A and B, persist transcript in A.
    let (mut gw1, url1) = fixture
        .gateway_with_bind(
            "127.0.0.1:0",
            &["--project", &project_b_str, "--pinned-session", "pinned-ws"],
        )
        .await;
    let mut c1 = SdkClient::connect(&url1).await;
    let started = c1
        .request(
            2,
            "session/new",
            json!({"cwd": project_a, "mcpServers": []}),
        )
        .await;
    assert_eq!(started["result"]["sessionId"], "pinned-ws", "{started}");
    let prompted = c1
        .request(
            3,
            "session/prompt",
            json!({"sessionId": "pinned-ws", "prompt": [{"type": "text", "text": "Complete offline"}]}),
        )
        .await;
    assert!(prompted.get("error").is_none(), "{prompted}");
    c1.wait_idle().await;
    c1.detach().await;
    stop_gateway(&mut gw1).await;

    // 2. Cold restart with both approved projects A and B:
    //    - resume or new with conflicting cwd B MUST fail (not create a second empty session!)
    //    - session/list returns one row bound to project A
    //    - resume with project A restores the existing transcript.
    let (mut gw2, url2) = fixture
        .gateway_with_bind(
            "127.0.0.1:0",
            &["--project", &project_b_str, "--pinned-session", "pinned-ws"],
        )
        .await;
    let mut c2 = SdkClient::connect(&url2).await;
    let wrong_resume = c2
        .request(
            2,
            "session/resume",
            json!({"sessionId": "pinned-ws", "cwd": project_b}),
        )
        .await;
    assert!(
        wrong_resume.get("error").is_some(),
        "resume in wrong project B must fail: {wrong_resume}"
    );
    let wrong_new = c2
        .request(
            3,
            "session/new",
            json!({"cwd": project_b, "mcpServers": []}),
        )
        .await;
    assert!(
        wrong_new.get("error").is_some(),
        "new in wrong project B must fail: {wrong_new}"
    );
    let listed = c2.request(4, "session/list", json!({})).await;
    assert!(listed.get("error").is_none(), "{listed}");
    let sessions = listed["result"]["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 1, "{listed}");
    assert_eq!(sessions[0]["sessionId"], "pinned-ws");
    assert_eq!(sessions[0]["cwd"], project_a.to_string_lossy().as_ref());
    assert_eq!(sessions[0]["_meta"]["kit.gateway.state"], "restorable");

    let right_resume = c2
        .request(
            5,
            "session/resume",
            json!({
                "sessionId": "pinned-ws",
                "cwd": project_a,
                "replayFrom": {"type": "start"}
            }),
        )
        .await;
    assert!(right_resume.get("error").is_none(), "{right_resume}");
    assert_replayed_answer(&c2.updates, "Workspace A answer.");
    c2.detach().await;
    stop_gateway(&mut gw2).await;

    // 3. Create an identical pinned transcript in project B to simulate ambiguous ownership
    //    across approved roots -> both session/list and session/resume MUST reject it!
    let sessions_root = fixture.home.path().join(".kit/sessions");
    let mut transcript_a = None;
    for entry in fs::read_dir(&sessions_root).unwrap() {
        let path = entry.unwrap().path().join("pinned-ws.jsonl");
        if path.is_file() {
            transcript_a = Some(path);
            break;
        }
    }
    let transcript_a = transcript_a.expect("persisted transcript in project A");
    let dir_b = project_b.join(".kit/sessions");
    fs::create_dir_all(&dir_b).unwrap();
    let mut contents = fs::read_to_string(&transcript_a).unwrap();
    contents = contents.replace(
        project_a.to_string_lossy().as_ref(),
        project_b.to_string_lossy().as_ref(),
    );
    fs::write(dir_b.join("pinned-ws.jsonl"), contents).unwrap();

    let (mut gw3, url3) = fixture
        .gateway_with_bind(
            "127.0.0.1:0",
            &["--project", &project_b_str, "--pinned-session", "pinned-ws"],
        )
        .await;
    let mut c3 = SdkClient::connect(&url3).await;
    let ambiguous_list = c3.request(2, "session/list", json!({})).await;
    assert!(
        ambiguous_list.get("error").is_some(),
        "ambiguous ownership must fail session/list: {ambiguous_list}"
    );
    let ambiguous_resume = c3
        .request(
            3,
            "session/resume",
            json!({"sessionId": "pinned-ws", "cwd": project_a}),
        )
        .await;
    assert!(
        ambiguous_resume.get("error").is_some(),
        "ambiguous ownership must fail session/resume: {ambiguous_resume}"
    );
    c3.detach().await;
    stop_gateway(&mut gw3).await;
    provider.abort();
}

#[tokio::test]
async fn sdk_pinned_unbound_legacy_global_transcript_isolation() {
    let fixture = Fixture::new();
    let project_a = fixture.root.canonicalize().unwrap();
    let project_b_dir = tempfile::tempdir().unwrap();
    let project_b = project_b_dir.path().canonicalize().unwrap();
    let project_b_str = project_b.to_string_lossy().into_owned();

    let session_id = "pinned-legacy-global";
    let legacy_record = json!({
        "schema_version": 2,
        "session_id": session_id,
        "generation": 1,
        "item": agentkit_core::Item::text(agentkit_core::ItemKind::System, "legacy global"),
    });
    let global_dir = fixture.home.path().join(".kit/sessions");
    fs::create_dir_all(&global_dir).unwrap();
    fs::write(
        global_dir.join(format!("{session_id}.jsonl")),
        format!("{legacy_record}\n"),
    )
    .unwrap();

    // 1. Unbound legacy global transcript alone MUST NOT report multiple approved projects on a
    //    2-project pinned gateway, reports state="restorable", and requires explicit cwd.
    let (mut gw1, url1) = fixture
        .gateway_with_bind(
            "127.0.0.1:0",
            &["--project", &project_b_str, "--pinned-session", session_id],
        )
        .await;
    let mut c1 = SdkClient::connect(&url1).await;
    let listed = c1.request(2, "session/list", json!({})).await;
    assert!(listed.get("error").is_none(), "{listed}");
    let rows = listed["result"]["sessions"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["sessionId"], session_id);
    assert_eq!(rows[0]["_meta"]["kit.gateway.state"], "restorable");

    let missing_cwd = c1
        .request(3, "session/resume", json!({"sessionId": session_id}))
        .await;
    assert!(
        missing_cwd["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("cwd required"),
        "unbound multi-project pinned resume without cwd must fail: {missing_cwd}"
    );
    c1.detach().await;
    stop_gateway(&mut gw1).await;

    // 2. Adding a workspace-bound transcript in project A alongside the unbound global transcript
    //    MUST resolve cleanly to project A (not multi-project conflict) and reject project B.
    let dir_a = project_a.join(".kit/sessions");
    fs::create_dir_all(&dir_a).unwrap();
    fs::write(
        dir_a.join(format!("{session_id}.jsonl")),
        format!("{legacy_record}\n"),
    )
    .unwrap();

    let (mut gw2, url2) = fixture
        .gateway_with_bind(
            "127.0.0.1:0",
            &["--project", &project_b_str, "--pinned-session", session_id],
        )
        .await;
    let mut c2 = SdkClient::connect(&url2).await;
    let listed_bound = c2.request(2, "session/list", json!({})).await;
    assert!(listed_bound.get("error").is_none(), "{listed_bound}");
    assert_eq!(
        listed_bound["result"]["sessions"][0]["cwd"],
        project_a.to_string_lossy().as_ref()
    );
    assert_eq!(
        listed_bound["result"]["sessions"][0]["_meta"]["kit.gateway.state"],
        "restorable"
    );

    let wrong_project = c2
        .request(
            3,
            "session/resume",
            json!({"sessionId": session_id, "cwd": project_b}),
        )
        .await;
    assert_eq!(wrong_project["error"]["data"]["reason"], "root_denied");
    c2.detach().await;
    stop_gateway(&mut gw2).await;

    // 3. Adding a second workspace-bound transcript in project B MUST fail with conflict.
    let dir_b = project_b.join(".kit/sessions");
    fs::create_dir_all(&dir_b).unwrap();
    fs::write(
        dir_b.join(format!("{session_id}.jsonl")),
        format!("{legacy_record}\n"),
    )
    .unwrap();

    let (mut gw3, url3) = fixture
        .gateway_with_bind(
            "127.0.0.1:0",
            &["--project", &project_b_str, "--pinned-session", session_id],
        )
        .await;
    let mut c3 = SdkClient::connect(&url3).await;
    let conflict = c3.request(2, "session/list", json!({})).await;
    assert!(
        conflict["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("multiple approved projects"),
        "two distinct bound owners must fail with conflict: {conflict}"
    );
    c3.detach().await;
    stop_gateway(&mut gw3).await;
}
