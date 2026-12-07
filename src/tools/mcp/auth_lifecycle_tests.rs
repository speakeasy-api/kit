//! Cancellation coverage at the real streamable-HTTP session shutdown boundary.
use super::*;
use agentkit_core::{SessionId, ToolOutput, TurnId};
use agentkit_tools_core::{
    AllowAllPermissions, Tool, ToolExecutionOutcome, ToolExecutionScope, ToolRequest,
};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct DisconnectGate {
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

struct Peer {
    base: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Peer {
    async fn new(gate: DisconnectGate) -> Self {
        Self::with_gates(Some(gate), None).await
    }

    async fn with_gates(
        disconnect_gate: Option<DisconnectGate>,
        refresh_gate: Option<DisconnectGate>,
    ) -> Self {
        Self::with_call_gate(disconnect_gate, refresh_gate, None).await
    }

    async fn with_call_gate(
        mut disconnect_gate: Option<DisconnectGate>,
        mut refresh_gate: Option<DisconnectGate>,
        mut call_gate: Option<DisconnectGate>,
    ) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server_base = base.clone();
        // The accept loop alone owns the gates and OAuth refresh credential.
        // It consumes an old refresh token before transferring its response gate
        // to a handler. Reuse is rejected even while the response is held;
        // no mutex guard or partial transition spans a handler's socket IO.
        let oauth = refresh_gate.is_some();
        let task = tokio::spawn(async move {
            let mut valid_refresh = "old-refresh";
            let mut handlers = tokio::task::JoinSet::new();
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let header_end = loop {
                    let mut chunk = [0; 4096];
                    let n = stream.read(&mut chunk).await.unwrap();
                    if n == 0 {
                        break None;
                    }
                    bytes.extend_from_slice(&chunk[..n]);
                    if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                        break Some(end + 4);
                    }
                    assert!(bytes.len() < 65_536);
                };
                let Some(header_end) = header_end else {
                    continue;
                };
                let header = String::from_utf8(bytes[..header_end].to_vec()).unwrap();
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
                    assert_ne!(n, 0);
                    bytes.extend_from_slice(&chunk[..n]);
                }
                let disconnect = if header.starts_with("DELETE /remote ") {
                    disconnect_gate.take()
                } else {
                    None
                };
                let call = serde_json::from_slice::<Value>(&bytes[header_end..header_end + length])
                    .ok()
                    .filter(|request| request["method"] == "tools/call")
                    .and_then(|_| call_gate.take());
                let path = header.split_whitespace().nth(1).unwrap().to_owned();
                let token_response = if oauth && path == "/token" {
                    let form = url::form_urlencoded::parse(&bytes[header_end..header_end + length])
                        .into_owned()
                        .collect::<BTreeMap<_, _>>();
                    if form.get("grant_type").map(String::as_str) == Some("authorization_code")
                        || form.get("refresh_token").map(String::as_str) == Some(valid_refresh)
                    {
                        valid_refresh = "new-refresh";
                        Some((
                            "200 OK",
                            json!({"access_token":"new-access","refresh_token":"new-refresh","token_type":"Bearer","expires_in":3600}),
                            refresh_gate.take(),
                        ))
                    } else {
                        Some(("400 Bad Request", json!({"error":"invalid_grant"}), None))
                    }
                } else {
                    None
                };
                let server_base = server_base.clone();
                handlers.spawn(async move {
                    if let Some((status, response, gate)) = token_response {
                        if let Some(gate) = gate {
                            gate.entered.send(()).unwrap();
                            gate.release.await.unwrap();
                        }
                        respond(&mut stream, status, Some(response)).await;
                        return;
                    }
                    if oauth && path.contains(".well-known") {
                        let metadata = if path.contains("oauth-protected-resource") {
                            json!({"resource":format!("{server_base}/mcp"),"authorization_servers":[server_base]})
                        } else {
                            json!({"issuer":server_base,"authorization_endpoint":format!("{server_base}/authorize"),"token_endpoint":format!("{server_base}/token"),"response_types_supported":["code"],"code_challenge_methods_supported":["S256"]})
                        };
                        respond(&mut stream, "200 OK", Some(metadata)).await;
                        return;
                    }
                    if oauth && !header.to_ascii_lowercase().contains("authorization: bearer new-access\r\n") {
                        let _ = stream.write_all(format!(
                            "HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer resource_metadata=\"{server_base}/.well-known/oauth-protected-resource\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        ).as_bytes()).await;
                        return;
                    }
                    if let Some(gate) = disconnect {
                        assert!(header.to_ascii_lowercase().contains("mcp-session-id:"));
                        gate.entered.send(()).unwrap();
                        gate.release.await.unwrap();
                    }
                    if let Some(gate) = call {
                        gate.entered.send(()).unwrap();
                        gate.release.await.unwrap();
                    }
                    let (status, body) = if header.starts_with("GET ") {
                        ("405 Method Not Allowed", None)
                    } else if header.starts_with("DELETE ") {
                        ("200 OK", None)
                    } else {
                        let request: Value = serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
                        if let Some(id) = request.get("id") {
                            let result = match request["method"].as_str().unwrap() {
                                "initialize" => json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"lifecycle-peer","version":"1"}}),
                                "tools/list" => json!({"tools":[{"name":"inspect","description":"Inspect peer","inputSchema":{"type":"object"}}]}),
                                "tools/call" => json!({"content":[{"type":"text","text":"still connected"}],"structuredContent":{"connected":true}}),
                                _ => {
                                    respond(&mut stream, "200 OK", Some(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"unsupported"}}))).await;
                                    return;
                                }
                            };
                            ("200 OK", Some(json!({"jsonrpc":"2.0","id":id,"result":result})))
                        } else {
                            ("202 Accepted", None)
                        }
                    };
                    respond(&mut stream, status, body).await;
                });
            }
        });
        Self { base, task }
    }
}

async fn respond(stream: &mut tokio::net::TcpStream, status: &str, body: Option<Value>) {
    let body = body.map(|body| body.to_string()).unwrap_or_default();
    // A cancelled HTTP request can close the socket before its reply.
    let _ = stream.write_all(format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nMcp-Session-Id: lifecycle-test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()
    ).as_bytes()).await;
}

async fn call_server(runtime: &McpRuntime, name: &str) {
    let tool = McpTool::new(runtime.clone());
    let scope = ToolExecutionScope {
        executor: Arc::clone(&tool.executor),
        session_id: SessionId::new("lifecycle-test"),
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
                json!({"name":format!("mcp_{name}_inspect"),"args":{}}),
                "lifecycle-test",
                "turn",
            ),
            &mut context.borrowed(),
        )
        .await;
    let ToolExecutionOutcome::Completed(result) = outcome else {
        panic!("unrelated server call failed: {outcome:?}");
    };
    assert!(!result.result.is_error, "{:?}", result.result);
    let ToolOutput::Structured(output) = result.result.output else {
        panic!("expected structured MCP response");
    };
    assert_eq!(output, json!({"connected":true}));
}

#[tokio::test]
async fn cancelling_clear_at_http_disconnect_keeps_reset_owned_and_other_server_usable() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let (entered, deleting) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let peer = Peer::new(DisconnectGate {
            entered,
            release: released,
        })
        .await;
        let remote = format!("{}/remote", peer.base);
        let config = directory.path().join("mcp.json");
        std::fs::write(
            &config,
            json!({"mcpServers":{
                "remote":{"url":remote}, "other":{"url":format!("{}/other", peer.base)}
            }})
            .to_string(),
        )
        .unwrap();
        let runtime = connect(Some(config.as_path()), &[], false, storage.clone())
            .await
            .unwrap();
        runtime
            .initialize_servers(&["remote".into(), "other".into()])
            .await
            .unwrap();
        call_server(&runtime, "other").await;

        // Seed the current default OAuth identity after anonymous initialization:
        // this test exercises deletion, not token parsing or OAuth discovery.
        let current = storage.entry("mcp-oauth", &format!("{remote}\0\0\0[]"));
        current.save(b"persisted credential to retire").unwrap();
        assert!(current.load().unwrap().is_some());
        let gate = runtime.operation_gate("remote").await;
        let caller = tokio::spawn({
            let runtime = runtime.clone();
            async move {
                runtime
                    .authorize_action("remote", "lifecycle-test".into(), AuthAction::Clear)
                    .await
            }
        });
        deleting.await.unwrap();
        // Persisted invalidation must precede a potentially hanging disconnect.
        assert!(current.load().unwrap().is_none());
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        assert!(
            gate.try_write().is_err(),
            "cancellation released an unfinished reset's writer"
        );
        release.send(()).unwrap();
        // Acquiring the writer synchronizes with reset completion, rather than
        // guessing how long backend disconnect or publication will take.
        let completed = gate.write().await;
        assert!(current.load().unwrap().is_none());
        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::AuthenticationRequired
        ));
        runtime.ensure_healthy().unwrap();
        drop(completed);
        call_server(&runtime, "other").await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn aliases_restore_rotating_credentials_without_reusing_consumed_refresh_token() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let (entered, refreshing) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let peer = Peer::with_gates(
            None,
            Some(DisconnectGate {
                entered,
                release: released,
            }),
        )
        .await;
        let resource = format!("{}/mcp", peer.base);
        let config = directory.path().join("mcp.json");
        std::fs::write(
            &config,
            json!({"mcpServers":{
                "first":{"url":resource}, "second":{"url":resource}
            }})
            .to_string(),
        )
        .unwrap();
        let current = storage.entry("mcp-oauth", &format!("{resource}\0\0\0[]"));
        let token = serde_json::from_value(json!({
            "access_token":"old-access", "refresh_token":"old-refresh",
            "token_type":"Bearer", "expires_in":3600
        }))
        .unwrap();
        let expired = rmcp::transport::auth::StoredCredentials::new(
            "client".into(),
            Some(token),
            vec![],
            Some(0),
        );
        current
            .save(&serde_json::to_vec(&expired).unwrap())
            .unwrap();
        let runtime =
            connect_with_initialization(Some(config.as_path()), &[], false, storage, false)
                .await
                .unwrap();
        let initializing = tokio::spawn({
            let runtime = runtime.clone();
            async move {
                runtime
                    .initialize_servers(&["first".into(), "second".into()])
                    .await
            }
        });
        refreshing.await.unwrap();
        // The old credential has been consumed by the provider, but its rotated
        // replacement is not yet available to either alias's restore operation.
        let persisted: Value = serde_json::from_slice(&current.load().unwrap().unwrap()).unwrap();
        assert_eq!(persisted["token_response"]["refresh_token"], "old-refresh");
        release.send(()).unwrap();
        initializing.await.unwrap().unwrap();
        for name in ["first", "second"] {
            assert!(
                matches!(
                    runtime.inner.servers.read().await[name].status,
                    ServerStatus::Connected
                ),
                "alias {name} did not restore"
            );
            // The peer rejects anonymous requests and every stale access token.
            // Both real calls therefore require the successfully rotated token.
            call_server(&runtime, name).await;
        }
        let persisted: Value = serde_json::from_slice(&current.load().unwrap().unwrap()).unwrap();
        assert_eq!(persisted["token_response"]["refresh_token"], "new-refresh");
        runtime.ensure_healthy().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn clear_disconnect_does_not_block_another_runtimes_credential_refresh() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let (entered, deleting) = oneshot::channel();
        let (release_delete, released) = oneshot::channel();
        let peer = Peer::new(DisconnectGate {
            entered,
            release: released,
        })
        .await;
        let remote = format!("{}/remote", peer.base);
        let config = directory.path().join("reset.json");
        std::fs::write(
            &config,
            json!({"mcpServers":{"remote":{"url":remote}}}).to_string(),
        )
        .unwrap();
        let runtime = connect(Some(config.as_path()), &[], false, storage.clone())
            .await
            .unwrap();
        runtime
            .initialize_servers(&["remote".into()])
            .await
            .unwrap();
        let retired = storage.entry("mcp-oauth", &format!("{remote}\0\0\0[]"));
        retired.save(b"credential to retire").unwrap();

        let (entered, refreshing) = oneshot::channel();
        let (release_refresh, released) = oneshot::channel();
        let oauth_peer = Peer::with_gates(
            None,
            Some(DisconnectGate {
                entered,
                release: released,
            }),
        )
        .await;
        let resource = format!("{}/mcp", oauth_peer.base);
        let other_config = directory.path().join("restore.json");
        std::fs::write(
            &other_config,
            json!({"mcpServers":{"other":{"url":resource}}}).to_string(),
        )
        .unwrap();
        let current = storage.entry("mcp-oauth", &format!("{resource}\0\0\0[]"));
        let token = serde_json::from_value(json!({
            "access_token":"old-access", "refresh_token":"old-refresh",
            "token_type":"Bearer", "expires_in":3600
        }))
        .unwrap();
        let expired = rmcp::transport::auth::StoredCredentials::new(
            "client".into(),
            Some(token),
            vec![],
            Some(0),
        );
        current
            .save(&serde_json::to_vec(&expired).unwrap())
            .unwrap();
        let other =
            connect_with_initialization(Some(other_config.as_path()), &[], false, storage, false)
                .await
                .unwrap();
        let clearing = tokio::spawn({
            let runtime = runtime.clone();
            async move {
                runtime
                    .authorize_action("remote", "reset-test".into(), AuthAction::Clear)
                    .await
            }
        });
        deleting.await.unwrap();
        assert!(retired.load().unwrap().is_none());
        let initializing = tokio::spawn({
            let other = other.clone();
            async move { other.initialize_servers(&["other".into()]).await }
        });
        // A separate runtime and identity must restore and rotate its credential
        // in the same store while the first peer still withholds DELETE's reply.
        refreshing.await.unwrap();
        release_refresh.send(()).unwrap();
        initializing.await.unwrap().unwrap();
        call_server(&other, "other").await;
        let persisted: Value = serde_json::from_slice(&current.load().unwrap().unwrap()).unwrap();
        assert_eq!(persisted["token_response"]["refresh_token"], "new-refresh");
        assert!(!clearing.is_finished());
        release_delete.send(()).unwrap();
        clearing.await.unwrap().unwrap();
        runtime.ensure_healthy().unwrap();
        other.ensure_healthy().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn callback_waiting_for_disconnect_does_not_block_another_runtimes_credential_refresh() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let (entered, deleting) = oneshot::channel();
        let (release_delete, released) = oneshot::channel();
        let peer = Peer::new(DisconnectGate {
            entered,
            release: released,
        })
        .await;
        let remote = format!("{}/remote", peer.base);
        let (entered, callback_token_requested) = oneshot::channel();
        let (release_callback_token, released) = oneshot::channel();
        let callback_peer = Peer::with_gates(None, Some(DisconnectGate {
            entered, release: released,
        })).await;
        release_callback_token.send(()).unwrap();
        let callback_resource = format!("{}/mcp", callback_peer.base);
        let config = directory.path().join("reset.json");
        std::fs::write(
            &config,
            json!({"mcpServers":{"remote":{"url":remote},"callback":{"url":callback_resource,"auth":{"type":"oauth","clientId":"client"}}}}).to_string(),
        )
        .unwrap();
        let runtime = connect(Some(config.as_path()), &[], true, storage.clone())
            .await
            .unwrap();
        runtime
            .initialize_servers(&["remote".into()])
            .await
            .unwrap();
        let retired = storage.entry("mcp-oauth", &format!("{remote}\0\0\0[]"));
        retired.save(b"credential to retire").unwrap();

        let (entered, refreshing) = oneshot::channel();
        let (release_refresh, released) = oneshot::channel();
        let oauth_peer = Peer::with_gates(
            None,
            Some(DisconnectGate {
                entered,
                release: released,
            }),
        )
        .await;
        let resource = format!("{}/mcp", oauth_peer.base);
        let other_config = directory.path().join("restore.json");
        std::fs::write(
            &other_config,
            json!({"mcpServers":{"other":{"url":resource}}}).to_string(),
        )
        .unwrap();
        let current = storage.entry("mcp-oauth", &format!("{resource}\0\0\0[]"));
        let token = serde_json::from_value(json!({
            "access_token":"old-access", "refresh_token":"old-refresh",
            "token_type":"Bearer", "expires_in":3600
        }))
        .unwrap();
        let expired = rmcp::transport::auth::StoredCredentials::new(
            "client".into(),
            Some(token),
            vec![],
            Some(0),
        );
        current
            .save(&serde_json::to_vec(&expired).unwrap())
            .unwrap();
        let other =
            connect_with_initialization(Some(other_config.as_path()), &[], false, storage, false)
                .await
                .unwrap();
        let authorization = runtime.authorize_action("callback", "callback-test".into(), AuthAction::Reauthenticate).await.unwrap();
        let authorization = url::Url::parse(authorization["url"].as_str().unwrap()).unwrap();
        let query = authorization.query_pairs().collect::<BTreeMap<_, _>>();
        let mut callback = url::Url::parse(&query["redirect_uri"]).unwrap();
        callback.query_pairs_mut().append_pair("code", "code").append_pair("state", &query["state"]);
        let callback_operation = runtime.operation_gate("callback").await;
        let clearing = tokio::spawn({
            let runtime = runtime.clone();
            async move {
                runtime
                    .authorize_action("remote", "reset-test".into(), AuthAction::Clear)
                    .await
            }
        });
        deleting.await.unwrap();
        assert!(retired.load().unwrap().is_none());
        let response = reqwest::get(callback).await.unwrap();
        assert!(response.status().is_success());
        callback_token_requested.await.unwrap();
        // The browser has completed token exchange; wait until the callback owns
        // its operation gate rather than merely observing a registered listener.
        while callback_operation.try_read().is_ok() {
            tokio::task::yield_now().await;
        }
        assert!(runtime.inner.pending.lock().await.contains_key("callback"));
        assert!(!clearing.is_finished());
        let initializing = tokio::spawn({
            let other = other.clone();
            async move { other.initialize_servers(&["other".into()]).await }
        });
        // A separate runtime and identity must restore and rotate its credential
        // in the same store while the first peer still withholds DELETE's reply.
        refreshing.await.unwrap();
        release_refresh.send(()).unwrap();
        initializing.await.unwrap().unwrap();
        call_server(&other, "other").await;
        let persisted: Value = serde_json::from_slice(&current.load().unwrap().unwrap()).unwrap();
        assert_eq!(persisted["token_response"]["refresh_token"], "new-refresh");
        assert!(!clearing.is_finished());
        release_delete.send(()).unwrap();
        clearing.await.unwrap().unwrap();
        while runtime.inner.pending.lock().await.contains_key("callback") {
            tokio::task::yield_now().await;
        }
        call_server(&runtime, "callback").await;
        runtime.ensure_healthy().unwrap();
        other.ensure_healthy().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failed_clear_retires_matching_connections_and_preserves_other_server_calls() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let peer = Peer::with_gates(None, None).await;
        let remote = format!("{}/remote", peer.base);
        let config = directory.path().join("mcp.json");
        std::fs::write(
            &config,
            json!({"mcpServers": {
                "remote": {"url": remote}, "alias": {"url": remote},
                "other": {"url": format!("{}/other", peer.base)}
            }})
            .to_string(),
        )
        .unwrap();
        let runtime = connect(Some(config.as_path()), &[], false, storage.clone())
            .await
            .unwrap();
        runtime
            .initialize_servers(&["remote".into(), "alias".into(), "other".into()])
            .await
            .unwrap();
        call_server(&runtime, "remote").await;
        call_server(&runtime, "alias").await;
        let identity = format!("{remote}\0\0\0[]");
        storage.make_entry_undeletable_for_test("mcp-oauth", &identity);
        assert!(
            runtime
                .authorize_action("remote", "failure-test".into(), AuthAction::Clear)
                .await
                .is_err()
        );
        for name in ["remote", "alias"] {
            assert!(matches!(
                runtime.inner.servers.read().await[name].status,
                ServerStatus::AuthenticationRequired
            ));
            assert!(
                runtime
                    .inner
                    .manager
                    .lock()
                    .await
                    .connected_server(&McpServerId::new(name))
                    .is_none()
            );
        }
        runtime.ensure_healthy().unwrap();
        call_server(&runtime, "other").await;
        let current = storage.entry("mcp-oauth", &identity);
        std::fs::remove_dir(current.filesystem_path().unwrap()).unwrap();
        let result = runtime
            .authorize_action("alias", "failure-test".into(), AuthAction::Clear)
            .await
            .unwrap();
        assert_eq!(result["affected_servers"], json!(["alias", "remote"]));
        assert!(current.load().unwrap().is_none());
        call_server(&runtime, "other").await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reset_waiting_for_backend_call_does_not_block_another_runtimes_credential_refresh() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let (entered, call_started) = oneshot::channel();
        let (release_call, released) = oneshot::channel();
        let peer = Peer::with_call_gate(None, None, Some(DisconnectGate {
            entered,
            release: released,
        }))
        .await;
        let remote = format!("{}/remote", peer.base);
        let config = directory.path().join("reset.json");
        std::fs::write(
            &config,
            json!({"mcpServers":{"remote":{"url":remote},"reset":{"url":format!("{}/reset",peer.base)}}}).to_string(),
        )
        .unwrap();
        let runtime = connect_with_initialization(Some(config.as_path()), &[], false, storage.clone(), false)
            .await
            .unwrap();
        runtime
            .initialize_servers(&["remote".into(), "reset".into()])
            .await
            .unwrap();
        let retired = storage.entry("mcp-oauth", &format!("{}/reset\0\0\0[]",peer.base));
        retired.save(b"credential to retire").unwrap();

        let (entered, refreshing) = oneshot::channel();
        let (release_refresh, released) = oneshot::channel();
        let oauth_peer = Peer::with_gates(
            None,
            Some(DisconnectGate {
                entered,
                release: released,
            }),
        )
        .await;
        let resource = format!("{}/mcp", oauth_peer.base);
        let other_config = directory.path().join("restore.json");
        std::fs::write(
            &other_config,
            json!({"mcpServers":{"other":{"url":resource}}}).to_string(),
        )
        .unwrap();
        let current = storage.entry("mcp-oauth", &format!("{resource}\0\0\0[]"));
        let token = serde_json::from_value(json!({
            "access_token":"old-access", "refresh_token":"old-refresh",
            "token_type":"Bearer", "expires_in":3600
        }))
        .unwrap();
        let expired = rmcp::transport::auth::StoredCredentials::new(
            "client".into(),
            Some(token),
            vec![],
            Some(0),
        );
        current
            .save(&serde_json::to_vec(&expired).unwrap())
            .unwrap();
        let other =
            connect_with_initialization(Some(other_config.as_path()), &[], false, storage, false)
                .await
                .unwrap();
        let calling = tokio::spawn({
            let runtime = runtime.clone();
            async move {
                let manager = runtime.inner.manager.lock().await;
                manager.connected_server(&McpServerId::new("remote")).unwrap()
                    .connection().call_tool("inspect", json!({})).await
            }
        });
        call_started.await.unwrap();
        // Start reset and establish ownership of its setup gate. Keep driving
        // it concurrently below while the independent credential refresh runs.
        let mut clearing = Box::pin(runtime.clear_authentication("reset"));
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                assert!(futures_util::poll!(clearing.as_mut()).is_pending());
                if runtime.inner.auth_setup.try_lock().is_err() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
        assert!(retired.load().unwrap().is_some());
        let (cleared, ()) = tokio::join!(clearing, async {
            let initializing = tokio::spawn({
                let other = other.clone();
                async move { other.initialize_servers(&["other".into()]).await }
            });
            // The third identity rotates its credential in the same store while
            // the first runtime is blocked at a real backend invocation boundary.
            refreshing.await.unwrap();
            release_refresh.send(()).unwrap();
            initializing.await.unwrap().unwrap();
            call_server(&other, "other").await;
            let persisted: Value = serde_json::from_slice(&current.load().unwrap().unwrap()).unwrap();
            assert_eq!(persisted["token_response"]["refresh_token"], "new-refresh");
            assert!(retired.load().unwrap().is_some(), "reset must not mutate before backend admission");
            assert!(!calling.is_finished());
            release_call.send(()).unwrap();
            calling.await.unwrap().unwrap();
        });
        cleared.unwrap();
        assert!(retired.load().unwrap().is_none());
        runtime.ensure_healthy().unwrap();
        other.ensure_healthy().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn initialization_waiting_for_backend_call_does_not_block_another_runtimes_credential_refresh()
 {
    tokio::time::timeout(Duration::from_secs(20), async {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let (entered, call_started) = oneshot::channel();
        let (release_call, released) = oneshot::channel();
        let peer = Peer::with_call_gate(None, None, Some(DisconnectGate {
            entered,
            release: released,
        }))
        .await;
        let remote = format!("{}/remote", peer.base);
        let config = directory.path().join("reset.json");
        std::fs::write(
            &config,
            json!({"mcpServers":{"remote":{"url":remote},"reset":{"url":format!("{}/reset",peer.base)}}}).to_string(),
        )
        .unwrap();
        let runtime = connect_with_initialization(Some(config.as_path()), &[], false, storage.clone(), false)
            .await
            .unwrap();
        runtime
            .initialize_servers(&["remote".into()])
            .await
            .unwrap();

        let (entered, refreshing) = oneshot::channel();
        let (release_refresh, released) = oneshot::channel();
        let oauth_peer = Peer::with_gates(
            None,
            Some(DisconnectGate {
                entered,
                release: released,
            }),
        )
        .await;
        let resource = format!("{}/mcp", oauth_peer.base);
        let other_config = directory.path().join("restore.json");
        std::fs::write(
            &other_config,
            json!({"mcpServers":{"other":{"url":resource}}}).to_string(),
        )
        .unwrap();
        let current = storage.entry("mcp-oauth", &format!("{resource}\0\0\0[]"));
        let token = serde_json::from_value(json!({
            "access_token":"old-access", "refresh_token":"old-refresh",
            "token_type":"Bearer", "expires_in":3600
        }))
        .unwrap();
        let expired = rmcp::transport::auth::StoredCredentials::new(
            "client".into(),
            Some(token),
            vec![],
            Some(0),
        );
        current
            .save(&serde_json::to_vec(&expired).unwrap())
            .unwrap();
        let other =
            connect_with_initialization(Some(other_config.as_path()), &[], false, storage, false)
                .await
                .unwrap();
        let calling = tokio::spawn({
            let runtime = runtime.clone();
            async move {
                let manager = runtime.inner.manager.lock().await;
                manager.connected_server(&McpServerId::new("remote")).unwrap()
                    .connection().call_tool("inspect", json!({})).await
            }
        });
        call_started.await.unwrap();
        // Start OAuth initialization and establish its ownership. Keep driving
        // it concurrently below while the independent credential refresh runs.
        let names = ["reset".into()];
        let mut initializing_oauth = Box::pin(runtime.initialize_servers(&names));
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                assert!(futures_util::poll!(initializing_oauth.as_mut()).is_pending());
                if runtime.inner.initialization.try_lock().is_err() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
        let (initialized, ()) = tokio::join!(initializing_oauth, async {
            let initializing = tokio::spawn({
                let other = other.clone();
                async move { other.initialize_servers(&["other".into()]).await }
            });
            // The third identity rotates its credential in the same store while
            // the first runtime is blocked at a real backend invocation boundary.
            refreshing.await.unwrap();
            release_refresh.send(()).unwrap();
            initializing.await.unwrap().unwrap();
            call_server(&other, "other").await;
            let persisted: Value = serde_json::from_slice(&current.load().unwrap().unwrap()).unwrap();
            assert_eq!(persisted["token_response"]["refresh_token"], "new-refresh");
            assert!(!calling.is_finished());
            release_call.send(()).unwrap();
            calling.await.unwrap().unwrap();
        });
        initialized.unwrap();
        call_server(&runtime, "reset").await;
        runtime.ensure_healthy().unwrap();
        other.ensure_healthy().unwrap();
    })
    .await
    .unwrap();
}
