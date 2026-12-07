use super::*;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn connected_record() -> ServerRecord {
    ServerRecord {
        description: "Remote".into(),
        url: Some("https://example.com/mcp".into()),
        oauth: None,
        static_authorization: false,
        fingerprint: vec![1],
        plugin_owned: false,
        catalog_stale: false,
        catalog_error: None,
        subscription: None,
        status: ServerStatus::Connected,
    }
}

async fn runtime() -> McpRuntime {
    runtime_with_storage(CredentialStorage::Memory).await
}

async fn runtime_with_storage(storage: CredentialStorage) -> McpRuntime {
    let runtime = connect_with_initialization(None::<&Path>, &[], true, storage, false)
        .await
        .unwrap();
    let mut other = connected_record();
    other.url = Some("https://other.example.com/mcp".into());
    runtime.inner.servers.write().await.extend([
        ("remote".into(), connected_record()),
        ("other".into(), other),
    ]);
    for name in ["remote", "other"] {
        let url = runtime.inner.servers.read().await[name]
            .url
            .clone()
            .unwrap();
        runtime
            .inner
            .manager
            .lock()
            .await
            .register_server_with_options(
                McpServerConfig::new(
                    name,
                    McpTransportBinding::StreamableHttp(StreamableHttpTransportConfig::new(url)),
                ),
                McpServerOptions::new().with_timeout(CONNECT_TIMEOUT),
            );
    }
    runtime
}

async fn add_alias(runtime: &McpRuntime, source: &str, alias: &str) {
    let record = runtime.inner.servers.read().await[source].clone();
    let url = record.url.clone().unwrap();
    runtime
        .inner
        .servers
        .write()
        .await
        .insert(alias.into(), record);
    runtime
        .inner
        .manager
        .lock()
        .await
        .register_server_with_options(
            McpServerConfig::new(
                alias,
                McpTransportBinding::StreamableHttp(StreamableHttpTransportConfig::new(url)),
            ),
            McpServerOptions::new().with_timeout(CONNECT_TIMEOUT),
        );
}

// A real discovery endpoint and callback listener, without external OAuth services.
async fn discovery_server() -> (String, tokio::task::JoinHandle<()>) {
    oauth_server(None).await
}

// A token request owns its gate; no mutex or runtime guard spans network IO.
// Dropping the server aborts its handlers, including an unreleased token request.
struct TokenGate {
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    responded: oneshot::Sender<()>,
}

async fn oauth_server(mut token_gate: Option<TokenGate>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server_base = base.clone();
    let task = tokio::spawn(async move {
        let mut handlers = tokio::task::JoinSet::new();
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = [0; 4096];
            let read = stream.read(&mut bytes).await.unwrap();
            let request = std::str::from_utf8(&bytes[..read]).unwrap();
            let path = request.split_whitespace().nth(1).unwrap();
            if path == "/token" {
                let gate = token_gate.take().expect("only one token exchange expected");
                handlers.spawn(async move {
                    gate.entered.send(()).unwrap();
                    gate.release.await.unwrap();
                    let body = r#"{"access_token":"obsolete-token","token_type":"Bearer","expires_in":3600,"refresh_token":"obsolete-refresh"}"#;
                    // Cancellation may close the client before the server responds.
                    let _ = stream.write_all(format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    ).as_bytes()).await;
                    gate.responded.send(()).unwrap();
                });
                continue;
            }
            if path == "/mcp" {
                let challenge = format!(
                    "Bearer resource_metadata=\"{server_base}/resource-metadata\", scope=\"challenge.read challenge.write\""
                );
                stream.write_all(format!(
                    "HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: {challenge}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                ).as_bytes()).await.unwrap();
                continue;
            }
            let body = if path == "/resource-metadata" || path.contains("oauth-protected-resource")
            {
                json!({
                    "resource": format!("{server_base}/mcp"),
                    "authorization_servers": [server_base]
                })
            } else {
                json!({
                    "issuer": server_base,
                    "authorization_endpoint": format!("{server_base}/authorize"),
                    "token_endpoint": format!("{server_base}/token"),
                    "response_types_supported": ["code"],
                    "code_challenge_methods_supported": ["S256"]
                })
            }
            .to_string();
            stream.write_all(format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            ).as_bytes()).await.unwrap();
        }
    });
    (base, task)
}

#[tokio::test]
async fn clear_connected_server_preserves_configuration_and_other_servers() {
    let runtime = runtime().await;
    runtime.inner.challenges.lock().await.extend([
        ("remote".into(), connect_auth_request("remote")),
        ("other".into(), connect_auth_request("other")),
    ]);
    let result = runtime
        .authorize_action("remote", "session".into(), AuthAction::Clear)
        .await
        .unwrap();
    assert_eq!(
        result,
        json!({"server": "remote", "status": "cleared", "affected_servers": ["remote"]})
    );
    let records = runtime.inner.servers.read().await;
    assert_eq!(records.len(), 2);
    let target = &records["remote"];
    assert_eq!(target.url.as_deref(), Some("https://example.com/mcp"));
    assert_eq!(target.fingerprint, vec![1]);
    assert_eq!(target.description, "Remote");
    assert!(matches!(
        target.status,
        ServerStatus::AuthenticationRequired
    ));
    assert!(matches!(records["other"].status, ServerStatus::Connected));
    drop(records);
    let challenges = runtime.inner.challenges.lock().await;
    assert!(!challenges.contains_key("remote"));
    assert!(challenges.contains_key("other"));
    drop(challenges);
    // Clearing an already cleared target remains safe and retains its entry.
    runtime
        .authorize_action("remote", "session".into(), AuthAction::Clear)
        .await
        .unwrap();
}

#[tokio::test]
async fn reset_shared_identity_retires_aliases_and_reauthenticates_selected_entry() {
    for action in [AuthAction::Clear, AuthAction::Reauthenticate] {
        let (base, server) = discovery_server().await;
        let runtime = runtime().await;
        configure_oauth_record(&runtime, &base).await;
        add_alias(&runtime, "remote", "alias").await;
        add_alias(&runtime, "remote", "distinct-client").await;
        runtime
            .inner
            .servers
            .write()
            .await
            .get_mut("distinct-client")
            .unwrap()
            .oauth = Some(
            serde_json::from_value(json!({"type": "oauth", "clientId": "other-client"})).unwrap(),
        );
        let fingerprints = runtime
            .inner
            .servers
            .read()
            .await
            .iter()
            .map(|(name, record)| (name.clone(), record.fingerprint.clone()))
            .collect::<BTreeMap<_, _>>();
        runtime.inner.challenges.lock().await.extend([
            ("remote".into(), connect_auth_request("remote")),
            ("alias".into(), connect_auth_request("alias")),
            ("other".into(), connect_auth_request("other")),
        ]);
        let result = runtime
            .authorize_action("remote", "session".into(), action)
            .await
            .unwrap();
        assert_eq!(result["affected_servers"], json!(["alias", "remote"]));
        let records = runtime.inner.servers.read().await;
        assert_eq!(records.len(), 4);
        for (name, fingerprint) in fingerprints {
            assert_eq!(records[&name].fingerprint, fingerprint);
        }
        assert!(matches!(
            records["alias"].status,
            ServerStatus::AuthenticationRequired
        ));
        assert!(matches!(records["other"].status, ServerStatus::Connected));
        assert!(matches!(
            records["distinct-client"].status,
            ServerStatus::Connected
        ));
        if action == AuthAction::Clear {
            assert_eq!(result["status"], "cleared");
            assert!(matches!(
                records["remote"].status,
                ServerStatus::AuthenticationRequired
            ));
        } else {
            assert_eq!(result["status"], "pending");
            assert!(matches!(records["remote"].status, ServerStatus::Pending(_)));
        }
        drop(records);
        assert!(!runtime.inner.challenges.lock().await.contains_key("alias"));
        assert!(runtime.inner.challenges.lock().await.contains_key("other"));
        let pending = runtime.inner.pending.lock().await;
        assert_eq!(
            pending.len(),
            usize::from(action == AuthAction::Reauthenticate)
        );
        assert!(!pending.contains_key("alias"));
        drop(pending);
        // Clearing through either name also retires the selected entry's flow.
        runtime
            .authorize_action("alias", "session".into(), AuthAction::Clear)
            .await
            .unwrap();
        assert!(runtime.inner.pending.lock().await.is_empty());
        assert!(runtime.inner.healthy.load(Ordering::Acquire));
        server.abort();
    }
}

#[tokio::test]
async fn clear_disconnects_real_backend_without_disconnecting_other_server() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("mcp.json");
    let remote = super::refresh_tests::Peer::with_protocol(vec![], false).await;
    let other = super::refresh_tests::Peer::with_protocol(vec![], false).await;
    let runtime =
        super::refresh_tests::runtime(&path, &[("remote", &remote), ("other", &other)]).await;
    let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    config["mcpServers"]["alias"] = config["mcpServers"]["remote"].clone();
    std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    runtime.reload_config().await.unwrap();
    runtime.initialize_servers(&["alias".into()]).await.unwrap();
    let configuration = std::fs::read(&path).unwrap();
    let fingerprints = {
        let records = runtime.inner.servers.read().await;
        [
            records["remote"].fingerprint.clone(),
            records["other"].fingerprint.clone(),
        ]
    };
    {
        let manager = runtime.inner.manager.lock().await;
        assert!(
            manager
                .connected_server(&McpServerId::new("remote"))
                .is_some()
        );
        assert!(
            manager
                .connected_server(&McpServerId::new("other"))
                .is_some()
        );
    }
    let result = runtime
        .authorize_action("remote", "session".into(), AuthAction::Clear)
        .await
        .unwrap();
    assert_eq!(result["affected_servers"], json!(["alias", "remote"]));
    {
        let manager = runtime.inner.manager.lock().await;
        assert!(
            manager
                .connected_server(&McpServerId::new("remote"))
                .is_none()
        );
        assert!(
            manager
                .connected_server(&McpServerId::new("alias"))
                .is_none()
        );
        assert!(
            manager
                .connected_server(&McpServerId::new("other"))
                .is_some()
        );
    }
    assert_eq!(std::fs::read(&path).unwrap(), configuration);
    let records = runtime.inner.servers.read().await;
    assert_eq!(records.len(), 3);
    assert!(matches!(
        records["alias"].status,
        ServerStatus::AuthenticationRequired
    ));
    assert_eq!(records["remote"].fingerprint, fingerprints[0]);
    assert_eq!(records["other"].fingerprint, fingerprints[1]);
    assert!(matches!(
        records["remote"].status,
        ServerStatus::AuthenticationRequired
    ));
    assert!(matches!(records["other"].status, ServerStatus::Connected));
}

#[tokio::test]
async fn clear_waits_for_in_flight_invocation_without_blocking_other_servers() {
    let runtime = runtime().await;
    add_alias(&runtime, "remote", "alias").await;
    let invocation = runtime.acquire_invocation("mcp_alias_read").await.unwrap();
    let mut clear =
        Box::pin(runtime.authorize_action("remote", "session".into(), AuthAction::Clear));
    assert!(futures_util::poll!(clear.as_mut()).is_pending());
    assert!(matches!(
        runtime.inner.servers.read().await["remote"].status,
        ServerStatus::Connected
    ));
    runtime
        .authorize_action("other", "session".into(), AuthAction::Clear)
        .await
        .unwrap();
    assert!(futures_util::poll!(clear.as_mut()).is_pending());
    drop(invocation);
    assert_eq!(clear.await.unwrap()["status"], "cleared");
}

#[tokio::test]
async fn destructive_auth_rejects_local_static_and_machine_configuration() {
    for action in [AuthAction::Clear, AuthAction::Reauthenticate] {
        for kind in ["local", "static", "machine"] {
            let runtime = runtime().await;
            {
                let mut records = runtime.inner.servers.write().await;
                let record = records.get_mut("remote").unwrap();
                match kind {
                    "local" => record.url = None,
                    "static" => record.static_authorization = true,
                    "machine" => record.oauth = Some(serde_json::from_value(json!({
                        "type": "client_credentials",
                        "client_id": "machine-client",
                        "resource": "https://example.com/mcp",
                        "expected_issuer": "https://example.com",
                        "method": {"type": "client_secret", "client_secret_file": "/unused/secret"}
                    })).unwrap()),
                    _ => panic!("unknown test authentication kind"),
                }
            }
            let error = runtime
                .authorize_action("remote", "session".into(), action)
                .await
                .unwrap_err();
            assert!(
                matches!(error, ToolError::InvalidInput(_)),
                "{kind}: {error}"
            );
            assert!(matches!(
                runtime.inner.servers.read().await["remote"].status,
                ServerStatus::Connected
            ));
        }
    }
}

#[tokio::test]
async fn reauthenticate_connected_server_starts_pending_flow_and_clear_cancels_callback() {
    clear_pending_callback(false).await;
}

#[tokio::test]
async fn failed_clear_retires_pending_callback_and_recovers_after_storage_repair() {
    tokio::time::timeout(Duration::from_secs(15), clear_pending_callback(true))
        .await
        .unwrap();
}

async fn clear_pending_callback(fail_storage: bool) {
    let directory = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(directory.path().to_path_buf());
    let (base, server) = discovery_server().await;
    let runtime = runtime_with_storage(storage.clone()).await;
    configure_oauth_record(&runtime, &base).await;
    let result = runtime
        .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
        .await
        .unwrap();
    assert_eq!(result["status"], "pending");
    let url = url::Url::parse(result["url"].as_str().unwrap()).unwrap();
    let callback = url
        .query_pairs()
        .find(|(key, _)| key == "redirect_uri")
        .unwrap()
        .1
        .into_owned();
    let callback = url::Url::parse(&callback).unwrap();
    let flow = runtime.inner.pending.lock().await["remote"].clone();
    assert!(matches!(
        runtime.inner.servers.read().await["remote"].status,
        ServerStatus::Pending(_)
    ));
    let identity = format!("{base}/mcp\0kit-client\0\0[]");
    if fail_storage {
        storage.make_entry_undeletable_for_test("mcp-oauth", &identity);
    }
    let cleared = runtime
        .authorize_action("remote", "session".into(), AuthAction::Clear)
        .await;
    if fail_storage {
        assert!(cleared.is_err());
    } else {
        cleared.unwrap();
    }
    assert!(flow.identity.abandoned.load(Ordering::Acquire));
    assert!(!runtime.inner.pending.lock().await.contains_key("remote"));
    // Abort completion is asynchronous; wait on the existing task handle rather
    // than sleeping or assuming that abort synchronously drops the listener.
    while !flow.abort.is_finished() {
        tokio::task::yield_now().await;
    }
    assert!(
        tokio::net::TcpStream::connect((callback.host_str().unwrap(), callback.port().unwrap()))
            .await
            .is_err()
    );
    assert!(matches!(
        runtime.inner.servers.read().await["remote"].status,
        ServerStatus::AuthenticationRequired
    ));
    assert!(matches!(
        runtime.inner.servers.read().await["other"].status,
        ServerStatus::Connected
    ));
    if fail_storage {
        let current = storage.entry("mcp-oauth", &identity);
        std::fs::remove_dir(current.filesystem_path().unwrap()).unwrap();
        runtime
            .authorize_action("remote", "session".into(), AuthAction::Clear)
            .await
            .unwrap();
        assert!(current.load().unwrap().is_none());
        let retry = runtime
            .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
            .await
            .unwrap();
        assert_eq!(retry["status"], "pending");
        runtime
            .authorize_action("remote", "session".into(), AuthAction::Clear)
            .await
            .unwrap();
    }
    server.abort();
    let _ = server.await;
}

async fn reset_during_token_exchange(action: AuthAction, through_alias: bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().to_path_buf());
        let (entered, token_requested) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let (responded, token_responded) = oneshot::channel();
        let (base, server) = oauth_server(Some(TokenGate {
            entered,
            release: released,
            responded,
        }))
        .await;
        let runtime = runtime_with_storage(storage.clone()).await;
        let resource = format!("{base}/mcp");
        let config: auth::Config =
            serde_json::from_value(json!({"type": "oauth", "clientId": "kit-client"})).unwrap();
        configure_oauth_record(&runtime, &base).await;
        if through_alias {
            add_alias(&runtime, "remote", "alias").await;
        }
        let selected = if through_alias { "alias" } else { "remote" };
        let first = runtime
            .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
            .await
            .unwrap();
        let old_flow = runtime.inner.pending.lock().await["remote"].clone();
        let authorization = url::Url::parse(first["url"].as_str().unwrap()).unwrap();
        let query = authorization.query_pairs().collect::<BTreeMap<_, _>>();
        let mut callback = url::Url::parse(&query["redirect_uri"]).unwrap();
        callback
            .query_pairs_mut()
            .append_pair("code", "old-code")
            .append_pair("state", &query["state"]);
        let browser = tokio::spawn(async move { reqwest::get(callback).await });

        // This is an actual callback in handle_callback_url, suspended at the
        // remote token endpoint, not a callback listener that has never fired.
        token_requested.await.unwrap();
        let reset = runtime
            .authorize_action(selected, "session".into(), action)
            .await
            .unwrap();
        assert_eq!(
            reset["affected_servers"],
            if through_alias {
                json!(["alias", "remote"])
            } else {
                json!(["remote"])
            }
        );
        if action == AuthAction::Clear {
            assert_eq!(reset["status"], "cleared");
        } else {
            assert_eq!(reset["status"], "pending");
            assert_ne!(first["url"], reset["url"]);
        }
        release.send(()).unwrap();
        token_responded.await.unwrap();
        // Abort completion is asynchronous. The outer timeout bounds this
        // wait without relying on an arbitrary sleep to establish ordering.
        while !old_flow.abort.is_finished() {
            tokio::task::yield_now().await;
        }
        let _ = browser.await.unwrap();
        assert!(old_flow.identity.abandoned.load(Ordering::Acquire));
        assert!(
            auth::restore(&resource, &config, &storage)
                .await
                .unwrap()
                .is_none()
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
        {
            let records = runtime.inner.servers.read().await;
            assert!(matches!(records["other"].status, ServerStatus::Connected));
            if action == AuthAction::Clear {
                assert!(matches!(
                    records["remote"].status,
                    ServerStatus::AuthenticationRequired
                ));
            } else {
                assert!(matches!(records[selected].status, ServerStatus::Pending(_)));
            }
        }
        {
            let pending = runtime.inner.pending.lock().await;
            if action == AuthAction::Clear {
                assert!(!pending.contains_key("remote"));
            } else {
                let replacement = &pending[selected];
                assert_eq!(replacement.url, reset["url"].as_str().unwrap());
                assert!(!replacement.identity.abandoned.load(Ordering::Acquire));
                assert!(!replacement.abort.is_finished());
            }
        }
        // Explicitly retire the replacement listener before the fixture exits.
        if action == AuthAction::Reauthenticate {
            runtime
                .authorize_action("remote", "session".into(), AuthAction::Clear)
                .await
                .unwrap();
        }
        server.abort();
        let _ = server.await;
    })
    .await
    .expect("token-exchange reset must complete without waiting for the remote response");
}

#[tokio::test]
async fn clear_during_token_exchange_cannot_restore_credentials_or_connection() {
    reset_during_token_exchange(AuthAction::Clear, false).await;
}

#[tokio::test]
async fn second_forced_sign_in_invalidates_older_token_exchange() {
    reset_during_token_exchange(AuthAction::Reauthenticate, false).await;
}

#[tokio::test]
async fn alias_clear_fences_in_flight_token_exchange() {
    reset_during_token_exchange(AuthAction::Clear, true).await;
}

#[tokio::test]
async fn alias_reauthentication_fences_in_flight_token_exchange() {
    reset_during_token_exchange(AuthAction::Reauthenticate, true).await;
}

#[tokio::test]
async fn reset_includes_alias_published_while_waiting_for_an_invocation() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let remote = super::refresh_tests::Peer::with_protocol(vec![], false).await;
        let runtime = super::refresh_tests::runtime(&path, &[("remote", &remote)]).await;
        let gate = runtime.operation_gate("remote").await;
        let invocation = gate.read().await;
        let reset_runtime = runtime.clone();
        let reset = tokio::spawn(async move {
            reset_runtime
                .authorize_action("remote", "session".into(), AuthAction::Clear)
                .await
        });
        // Tokio's writer queue establishes that reset has captured the old group.
        while gate.try_read().is_ok() {
            tokio::task::yield_now().await;
        }
        let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        config["mcpServers"]["alias"] = config["mcpServers"]["remote"].clone();
        std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
        runtime.reload_config().await.unwrap();
        drop(invocation);
        let result = reset.await.unwrap().unwrap();
        assert_eq!(result["affected_servers"], json!(["alias", "remote"]));
        for name in ["alias", "remote"] {
            assert!(matches!(
                runtime.inner.servers.read().await[name].status,
                ServerStatus::AuthenticationRequired
            ));
        }
    })
    .await
    .expect("reset and config publication settle");
}

// Fail the real OS lease acquisition, rather than credential deletion inside
// an already-acquired transaction.
fn obstruct_refresh_lock(directory: &Path) -> PathBuf {
    let path = directory.join(".refresh.lock");
    if path.exists() {
        std::fs::remove_file(&path).unwrap();
    }
    std::fs::create_dir_all(&path).unwrap();
    path
}

async fn configure_oauth_record(runtime: &McpRuntime, base: &str) {
    let mut records = runtime.inner.servers.write().await;
    let record = records.get_mut("remote").unwrap();
    record.url = Some(format!("{base}/mcp"));
    record.oauth =
        Some(serde_json::from_value(json!({"type":"oauth", "clientId":"kit-client"})).unwrap());
    drop(records);
    runtime
        .inner
        .manager
        .lock()
        .await
        .register_server_with_options(
            McpServerConfig::new(
                "remote",
                McpTransportBinding::StreamableHttp(StreamableHttpTransportConfig::new(format!(
                    "{base}/mcp"
                ))),
            ),
            McpServerOptions::new().with_timeout(CONNECT_TIMEOUT),
        );
}

#[tokio::test]
async fn reauthentication_uses_fresh_http_challenge_metadata_and_scopes() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (base, server) = discovery_server().await;
        let runtime = runtime().await;
        configure_oauth_record(&runtime, &base).await;
        // No cached challenge: a synthetic empty challenge cannot discover the
        // non-default metadata endpoint (the well-known endpoint returns 404).
        let result = runtime
            .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
            .await
            .unwrap();
        assert_eq!(result["status"], "pending");
        let authorization = url::Url::parse(result["url"].as_str().unwrap()).unwrap();
        let query = authorization.query_pairs().collect::<BTreeMap<_, _>>();
        let scopes = query["scope"].split_whitespace().collect::<BTreeSet<_>>();
        assert_eq!(
            scopes,
            BTreeSet::from(["challenge.read", "challenge.write"])
        );
        runtime
            .authorize_action("remote", "session".into(), AuthAction::Clear)
            .await
            .unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn clear_lock_acquisition_failure_retires_pending_aliases() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let directory = tempfile::tempdir().unwrap();
        let (base, server) = discovery_server().await;
        let runtime =
            runtime_with_storage(CredentialStorage::Filesystem(directory.path().into())).await;
        configure_oauth_record(&runtime, &base).await;
        add_alias(&runtime, "remote", "alias").await;
        runtime
            .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
            .await
            .unwrap();
        let flow = runtime.inner.pending.lock().await["remote"].clone();
        let lock = obstruct_refresh_lock(directory.path());
        assert!(
            runtime
                .authorize_action("alias", "session".into(), AuthAction::Clear)
                .await
                .is_err()
        );
        assert!(runtime.inner.pending.lock().await.is_empty());
        assert!(flow.identity.abandoned.load(Ordering::Acquire));
        let records = runtime.inner.servers.read().await;
        for name in ["remote", "alias"] {
            assert!(matches!(
                records[name].status,
                ServerStatus::AuthenticationRequired
            ));
        }
        assert!(matches!(records["other"].status, ServerStatus::Connected));
        drop(records);
        std::fs::remove_dir(lock).unwrap();
        runtime
            .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
            .await
            .unwrap();
        runtime
            .authorize_action("remote", "session".into(), AuthAction::Clear)
            .await
            .unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn callback_lock_acquisition_failure_settles_pending_and_allows_retry() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let directory = tempfile::tempdir().unwrap();
        let (base, server) = discovery_server().await;
        let runtime =
            runtime_with_storage(CredentialStorage::Filesystem(directory.path().into())).await;
        configure_oauth_record(&runtime, &base).await;
        let result = runtime
            .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
            .await
            .unwrap();
        let flow = runtime.inner.pending.lock().await["remote"].clone();
        let authorization = url::Url::parse(result["url"].as_str().unwrap()).unwrap();
        let query = authorization.query_pairs().collect::<BTreeMap<_, _>>();
        let mut callback = url::Url::parse(&query["redirect_uri"]).unwrap();
        callback
            .query_pairs_mut()
            .append_pair("error", "access_denied")
            .append_pair("state", &query["state"]);
        // An explicit provider rejection makes auth::finish return without
        // attempting token persistence first. The commit must still retire the
        // consumed callback even when acquiring its credential lock fails.
        let lock = obstruct_refresh_lock(directory.path());
        let browser = tokio::spawn(async move { reqwest::get(callback).await });
        while !flow.abort.is_finished() {
            tokio::task::yield_now().await;
        }
        let _ = browser.await.unwrap();
        assert!(!runtime.inner.pending.lock().await.contains_key("remote"));
        assert!(matches!(
            runtime.inner.servers.read().await["remote"].status,
            ServerStatus::AuthenticationRequired
        ));
        std::fs::remove_dir(lock).unwrap();
        let retry = runtime
            .authorize_action("remote", "session".into(), AuthAction::Authenticate)
            .await
            .unwrap();
        assert_eq!(retry["status"], "pending");
        assert_ne!(retry["url"], result["url"]);
        runtime
            .authorize_action("remote", "session".into(), AuthAction::Clear)
            .await
            .unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn initialization_lock_failure_does_not_block_static_or_connected_servers() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let peer = super::refresh_tests::Peer::with_protocol(vec![], false).await;
        // Use the existing real protocol peer to obtain its configuration.
        let seed = super::refresh_tests::runtime(&path, &[("connected", &peer)]).await;
        let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        config["mcpServers"]["static"] = config["mcpServers"]["connected"].clone();
        config["mcpServers"]["static"]["headers"] = json!({"Authorization":"Bearer static-token"});
        config["mcpServers"]["oauth"] = config["mcpServers"]["connected"].clone();
        std::fs::write(&path, config.to_string()).unwrap();
        let credentials = directory.path().join("credentials");
        let runtime = connect(
            Some(path.as_path()),
            &[],
            false,
            CredentialStorage::Filesystem(credentials.clone()),
        )
        .await
        .unwrap();
        runtime
            .initialize_servers(&["connected".into()])
            .await
            .unwrap();
        let lock = obstruct_refresh_lock(&credentials);
        // Individual OAuth failures must not turn initialization of an unrelated
        // static-auth entry into a global failure, or poison a live connection.
        runtime
            .initialize_servers(&["oauth".into(), "static".into(), "connected".into()])
            .await
            .unwrap();
        let records = runtime.inner.servers.read().await;
        for name in ["static", "connected"] {
            assert!(
                matches!(records[name].status, ServerStatus::Connected),
                "{name} must remain connected"
            );
        }
        assert!(!matches!(
            records["oauth"].status,
            ServerStatus::Connected | ServerStatus::Uninitialized
        ));
        drop(records);
        let manager = runtime.inner.manager.lock().await;
        for name in ["static", "connected"] {
            assert!(manager.connected_server(&McpServerId::new(name)).is_some());
        }
        drop(manager);
        std::fs::remove_dir(lock).unwrap();
        drop(seed);
    })
    .await
    .unwrap();
}
