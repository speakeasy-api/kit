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
        discovery_hints: auth::DiscoveryHints::default(),
        cleared_interactive_login: false,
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

// Anonymous discovery succeeds. Only tools/call supplies OAuth discovery hints.
async fn anonymous_oauth_peer(
    metadata: bool,
    nondefault_only: bool,
) -> (
    String,
    tokio::sync::mpsc::UnboundedReceiver<Value>,
    tokio::task::JoinHandle<()>,
) {
    anonymous_oauth_peer_with_connect_challenge(metadata, nondefault_only, None).await
}

// After the tool challenge, unauthenticated connections can supply fresh hints.
// This state is owned solely by the peer task, never held behind a runtime lock.
async fn anonymous_oauth_peer_with_connect_challenge(
    metadata: bool,
    nondefault_only: bool,
    connect_metadata: Option<&'static str>,
) -> (
    String,
    tokio::sync::mpsc::UnboundedReceiver<Value>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server_base = base.clone();
    let (calls, received) = tokio::sync::mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        let mut tool_challenged = false;
        let mut reject_original_token = false;
        let mut fail_refresh = false;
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
            };
            let Some(header_end) = header_end else {
                continue;
            };
            let header = String::from_utf8(bytes[..header_end].to_vec()).unwrap();
            let path = header.split_whitespace().nth(1).unwrap();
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
            let authenticated = header.lines().any(|line| {
                line.split_once(':').is_some_and(|(key, value)| {
                    key.eq_ignore_ascii_case("authorization")
                        && (value.trim() == "Bearer refreshed-token"
                            || (value.trim() == "Bearer fresh-token" && !reject_original_token))
                })
            });
            let (status, extra, body) = if path == "/test/reject-token" {
                reject_original_token = true;
                fail_refresh = true;
                ("200 OK", String::new(), "{}".into())
            } else if path == "/test/recover-refresh" {
                fail_refresh = false;
                ("200 OK", String::new(), "{}".into())
            } else if path == "/mcp"
                && tool_challenged
                && !authenticated
                && let Some(metadata_path) = connect_metadata
            {
                let metadata_hint = if metadata_path.is_empty() {
                    String::new()
                } else {
                    format!("resource_metadata=\"{server_base}{metadata_path}\", ")
                };
                (
                    "401 Unauthorized",
                    format!("WWW-Authenticate: Bearer {metadata_hint}scope=\"private.read\"\r\n"),
                    String::new(),
                )
            } else if path == "/mcp" && header.starts_with("POST ") {
                let request: Value =
                    serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
                let id = request.get("id");
                match request["method"].as_str().unwrap() {
                    "tools/call" if authenticated => {
                        calls.send(request.clone()).unwrap();
                        ("200 OK", String::new(), json!({"jsonrpc":"2.0","id":id,"result":{"content":[{"type":"text","text":"protected success"}],"isError":false}}).to_string())
                    }
                    "tools/call" if reject_original_token => {
                        calls.send(request).unwrap();
                        ("401 Unauthorized", "WWW-Authenticate: Bearer error=\"invalid_token\"\r\n".into(), String::new())
                    }
                    "tools/call" => {
                        tool_challenged = true;
                        calls.send(request).unwrap();
                        let scopes = if connect_metadata.is_some() {
                            "private.write"
                        } else {
                            "private.read private.write"
                        };
                        ("401 Unauthorized", format!("WWW-Authenticate: Bearer resource_metadata=\"{server_base}/private-resource\", scope=\"{scopes}\"\r\n"), String::new())
                    }
                    "server/discover" => ("200 OK", String::new(), json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"legacy peer"}}).to_string()),
                    "initialize" => ("200 OK", String::new(), json!({"jsonrpc":"2.0","id":id,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"anonymous-auth-peer","version":"1"}}}).to_string()),
                    "tools/list" => ("200 OK", String::new(), json!({"jsonrpc":"2.0","id":id,"result":{"tools":[{"name":"private","description":"Private operation","inputSchema":{"type":"object"}}]}}).to_string()),
                    _ if id.is_none() => ("202 Accepted", String::new(), String::new()),
                    _ => ("200 OK", String::new(), json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"unsupported"}}).to_string()),
                }
            } else if path == "/mcp" {
                ("405 Method Not Allowed", String::new(), String::new())
            } else if path == "/token"
                && String::from_utf8_lossy(&bytes[header_end..header_end + length])
                    .contains("grant_type=refresh_token")
            {
                calls.send(json!({"refresh": true})).unwrap();
                if fail_refresh {
                    (
                        "503 Service Unavailable",
                        String::new(),
                        json!({"error":"temporarily_unavailable"}).to_string(),
                    )
                } else {
                    ("200 OK", String::new(), json!({"access_token":"refreshed-token","token_type":"Bearer","expires_in":3600,"refresh_token":"fresh-refresh"}).to_string())
                }
            } else if path == "/token" {
                (
                    "200 OK",
                    String::new(),
                    json!({"access_token":"fresh-token","token_type":"Bearer","expires_in":3600,"refresh_token":"fresh-refresh"})
                        .to_string(),
                )
            } else if metadata
                && (path == "/private-resource"
                    || path == "/replacement-resource"
                    || (!nondefault_only && path.contains("oauth-protected-resource")))
            {
                ("200 OK", String::new(), json!({"resource":format!("{server_base}/mcp"),"authorization_servers":[server_base]}).to_string())
            } else if metadata && path.contains("oauth-authorization-server") {
                ("200 OK", String::new(), json!({"issuer":server_base,"authorization_endpoint":format!("{server_base}/authorize"),"token_endpoint":format!("{server_base}/token"),"response_types_supported":["code"],"code_challenge_methods_supported":["S256"]}).to_string())
            } else {
                ("404 Not Found", String::new(), String::new())
            };
            let _ = stream.write_all(format!("HTTP/1.1 {status}\r\n{extra}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
        }
    });
    (base, received, task)
}

async fn anonymous_runtime(path: &Path, base: &str, invalid_other: bool) -> McpRuntime {
    let mut config = json!({"mcpServers":{"remote":{"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}}}});
    if invalid_other {
        config["mcpServers"]["invalid"] = json!({"url":format!("{base}/unrelated"),"auth":{"type":"oauth","clientId":"invalid-client","dynamicRegistration":true}});
    }
    std::fs::write(path, config.to_string()).unwrap();
    let runtime =
        connect_with_initialization(Some(path), &[], true, CredentialStorage::Memory, false)
            .await
            .unwrap();
    let names = if invalid_other {
        vec!["remote".into(), "invalid".into()]
    } else {
        vec!["remote".into()]
    };
    runtime.initialize_servers(&names).await.unwrap();
    assert!(
        runtime
            .inner
            .manager
            .lock()
            .await
            .connected_server(&McpServerId::new("remote"))
            .is_some()
    );
    runtime
}

async fn assert_anonymous_probe_retired(runtime: &McpRuntime) {
    assert!(
        runtime
            .inner
            .manager
            .lock()
            .await
            .connected_server(&McpServerId::new("remote"))
            .is_none()
    );
    let found = runtime.search("private").await.unwrap();
    assert!(
        found["servers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|server| { server["tools"].as_array().is_none_or(Vec::is_empty) }),
        "retired anonymous tools remain searchable: {found}"
    );
}

#[tokio::test]
async fn successful_anonymous_reauth_probe_is_retired_during_pending_and_after_callback_failure() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (base, _calls, server) = anonymous_oauth_peer(true, false).await;
        let directory = tempfile::tempdir().unwrap();
        let runtime = anonymous_runtime(&directory.path().join("mcp.json"), &base, false).await;
        let result = runtime
            .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
            .await
            .unwrap();
        assert_eq!(result["status"], "pending");
        assert_anonymous_probe_retired(&runtime).await;
        let flow = runtime.inner.pending.lock().await["remote"].clone();
        let authorization = url::Url::parse(result["url"].as_str().unwrap()).unwrap();
        let query = authorization.query_pairs().collect::<BTreeMap<_, _>>();
        let mut callback = url::Url::parse(&query["redirect_uri"]).unwrap();
        callback
            .query_pairs_mut()
            .append_pair("error", "access_denied")
            .append_pair("state", &query["state"]);
        let _ = reqwest::get(callback).await;
        while !flow.abort.is_finished() {
            tokio::task::yield_now().await;
        }
        assert!(!runtime.inner.pending.lock().await.contains_key("remote"));
        assert_anonymous_probe_retired(&runtime).await;
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn successful_anonymous_reauth_probe_is_retired_after_setup_failure() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (base, _calls, server) = anonymous_oauth_peer(false, false).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let runtime = anonymous_runtime(&path, &base, false).await;
        // OAuth setup cannot discover metadata from this peer, even though
        // MCP connects anonymously and advertises tools.
        let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        config["mcpServers"]["remote"]["auth"] =
            json!({"type":"oauth", "dynamicRegistration":true});
        std::fs::write(&path, config.to_string()).unwrap();
        runtime.reload_config().await.unwrap();
        runtime
            .initialize_servers(&["remote".into()])
            .await
            .unwrap();
        assert!(
            runtime
                .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
                .await
                .is_err()
        );
        assert!(!runtime.inner.pending.lock().await.contains_key("remote"));
        assert_anonymous_probe_retired(&runtime).await;
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reset_ignores_unrelated_invalid_interactive_oauth_configuration() {
    tokio::time::timeout(Duration::from_secs(15), async {
        for action in [AuthAction::Clear, AuthAction::Reauthenticate] {
            let (base, _calls, server) = anonymous_oauth_peer(true, false).await;
            let directory = tempfile::tempdir().unwrap();
            let runtime = anonymous_runtime(&directory.path().join("mcp.json"), &base, true).await;
            let error = runtime.inner.servers.read().await["invalid"]
                .status
                .error()
                .unwrap()
                .to_string();
            let invalid_error = runtime
                .authorize_action("invalid", "session".into(), AuthAction::Clear)
                .await
                .unwrap_err();
            assert!(
                invalid_error.to_string().contains("dynamicRegistration"),
                "{invalid_error}"
            );
            let result = runtime
                .authorize_action("remote", "session".into(), action)
                .await
                .unwrap();
            assert_eq!(result["affected_servers"], json!(["remote"]));
            assert_eq!(
                result["status"],
                if action == AuthAction::Clear {
                    "cleared"
                } else {
                    "pending"
                }
            );
            assert_eq!(
                runtime.inner.servers.read().await["invalid"].status.error(),
                Some(error.as_str())
            );
            assert_anonymous_probe_retired(&runtime).await;
            runtime
                .authorize_action("remote", "session".into(), AuthAction::Clear)
                .await
                .unwrap();
            server.abort();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn forced_reauth_retains_tool_discovery_hints_without_replaying_tool() {
    assert_repeated_reauth_hints(None).await;
}

#[tokio::test]
async fn fresh_connect_challenge_fills_missing_metadata_and_unions_scopes() {
    assert_repeated_reauth_hints(Some("")).await;
}

#[tokio::test]
async fn fresh_connect_challenge_unions_scopes_for_same_metadata() {
    assert_repeated_reauth_hints(Some("/private-resource")).await;
}

#[tokio::test]
async fn fresh_connect_challenge_replaces_different_metadata_without_old_scopes() {
    assert_repeated_reauth_hints(Some("/replacement-resource")).await;
}

async fn assert_repeated_reauth_hints(connect_metadata: Option<&'static str>) {
    use agentkit_core::{SessionId, TurnId};
    use agentkit_tools_core::{AllowAllPermissions, ToolExecutionScope};
    tokio::time::timeout(Duration::from_secs(15), async {
        let (base, mut calls, server) =
            anonymous_oauth_peer_with_connect_challenge(true, true, connect_metadata).await;
        let directory = tempfile::tempdir().unwrap();
        let runtime = anonymous_runtime(&directory.path().join("mcp.json"), &base, false).await;
        let tool = McpTool::new(runtime.clone());
        let scope = ToolExecutionScope {
            executor: Arc::clone(&tool.executor),
            session_id: SessionId::new("session"),
            turn_id: TurnId::new("turn"),
            permissions: Arc::new(AllowAllPermissions),
            resources: Arc::new(()),
            cancellation: None,
        };
        let context = scope.nested_context(MetadataMap::new());
        let _ = tool
            .invoke_outcome(
                ToolRequest::new(
                    "call",
                    "tool",
                    json!({"name":"mcp_remote_private","args":{"value":"never replay"}}),
                    "session",
                    "turn",
                ),
                &mut context.borrowed(),
            )
            .await;
        let original = calls.recv().await.unwrap();
        assert_eq!(original["params"]["arguments"]["value"], "never replay");
        let challenge = runtime.inner.challenges.lock().await["remote"].clone();
        assert!(matches!(
            challenge.operation,
            AuthOperation::McpToolCall { .. }
        ));
        assert!(
            challenge.challenge["www_authenticate"]
                .as_str()
                .unwrap()
                .contains("/private-resource")
        );
        // Complete each callback before reauthenticating again. The third cycle
        // also clears credentials explicitly: neither cleanup may discard hints.
        for cycle in 0..3 {
            if cycle == 2 {
                runtime
                    .authorize_action("remote", "session".into(), AuthAction::Clear)
                    .await
                    .unwrap();
                assert!(!runtime.inner.challenges.lock().await.contains_key("remote"));
            }
            let result = runtime
                .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
                .await
                .unwrap();
            assert_eq!(result["status"], "pending");
            assert_anonymous_probe_retired(&runtime).await;
            let fresh = runtime.inner.challenges.lock().await.get("remote").cloned();
            // Retained hints belong only to browser discovery, never to the
            // replayable challenge used to classify refresh versus consent.
            if let Some(metadata_path) = connect_metadata {
                let fresh = fresh.unwrap();
                assert!(matches!(fresh.operation, AuthOperation::McpConnect { .. }));
                let header = fresh.challenge["www_authenticate"].as_str().unwrap();
                assert!(header.contains("private.read"));
                assert!(!header.contains("private.write"));
                if metadata_path.is_empty() {
                    assert!(!header.contains("resource_metadata"));
                } else {
                    assert!(header.contains(metadata_path));
                }
            } else {
                assert!(fresh.is_none(), "anonymous setup is not a server challenge");
            }
            let authorization = url::Url::parse(result["url"].as_str().unwrap()).unwrap();
            let query = authorization.query_pairs().collect::<BTreeMap<_, _>>();
            assert_eq!(
                query["scope"].split_whitespace().collect::<BTreeSet<_>>(),
                if connect_metadata == Some("/replacement-resource") {
                    BTreeSet::from(["private.read"])
                } else {
                    BTreeSet::from(["private.read", "private.write"])
                }
            );
            let flow = runtime.inner.pending.lock().await["remote"].clone();
            let mut callback = url::Url::parse(&query["redirect_uri"]).unwrap();
            callback
                .query_pairs_mut()
                .append_pair("code", "fresh-code")
                .append_pair("state", &query["state"]);
            let _ = reqwest::get(callback).await;
            while !flow.abort.is_finished() {
                tokio::task::yield_now().await;
            }
            assert!(matches!(
                runtime.inner.servers.read().await["remote"].status,
                ServerStatus::Connected
            ));
            assert!(
                calls.try_recv().is_err(),
                "forced sign-in replayed the challenged tool"
            );
            assert!(
                !runtime.inner.challenges.lock().await.contains_key("remote"),
                "successful callback retained a replayable challenge in cycle {cycle}"
            );
        }
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn config_reload_retains_discovery_hints_only_for_unchanged_fingerprint() {
    use agentkit_core::{SessionId, TurnId};
    use agentkit_tools_core::{AllowAllPermissions, ToolExecutionScope};
    tokio::time::timeout(Duration::from_secs(15), async {
        let (base, mut calls, server) = anonymous_oauth_peer(true, true).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let runtime = anonymous_runtime(&path, &base, false).await;
        let tool = McpTool::new(runtime.clone());
        let scope = ToolExecutionScope {
            executor: Arc::clone(&tool.executor),
            session_id: SessionId::new("session"),
            turn_id: TurnId::new("turn"),
            permissions: Arc::new(AllowAllPermissions),
            resources: Arc::new(()),
            cancellation: None,
        };
        let context = scope.nested_context(MetadataMap::new());
        let _ = tool
            .invoke_outcome(
                ToolRequest::new(
                    "call",
                    "tool",
                    json!({"name":"mcp_remote_private","args":{"value":"never replay"}}),
                    "session",
                    "turn",
                ),
                &mut context.borrowed(),
            )
            .await;
        let original = calls.recv().await.unwrap();
        assert_eq!(original["params"]["arguments"]["value"], "never replay");
        let challenge = runtime.inner.challenges.lock().await["remote"].clone();
        assert!(matches!(
            challenge.operation,
            AuthOperation::McpToolCall { .. }
        ));
        assert!(
            challenge.challenge["www_authenticate"]
                .as_str()
                .unwrap()
                .contains("/private-resource")
        );
        // Remove the replayable challenge so only config-scoped hints remain.
        runtime
            .authorize_action("remote", "session".into(), AuthAction::Clear)
            .await
            .unwrap();
        assert!(!runtime.inner.challenges.lock().await.contains_key("remote"));
        let fingerprint = runtime.inner.servers.read().await["remote"]
            .fingerprint
            .clone();
        runtime.reload_config().await.unwrap();
        assert_eq!(
            runtime.inner.servers.read().await["remote"].fingerprint,
            fingerprint
        );
        let result = runtime
            .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
            .await
            .unwrap();
        assert_eq!(result["status"], "pending");
        let authorization = url::Url::parse(result["url"].as_str().unwrap()).unwrap();
        let query = authorization.query_pairs().collect::<BTreeMap<_, _>>();
        assert_eq!(
            query["scope"].split_whitespace().collect::<BTreeSet<_>>(),
            BTreeSet::from(["private.read", "private.write"])
        );
        runtime
            .authorize_action("remote", "session".into(), AuthAction::Clear)
            .await
            .unwrap();

        // Keep the same resource URL but replace its configured OAuth identity.
        // The replacement cannot discover this non-default metadata endpoint
        // unless hints accidentally leak from the old configuration owner.
        let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        config["mcpServers"]["remote"]["auth"]["clientId"] = json!("replacement-client");
        std::fs::write(&path, config.to_string()).unwrap();
        runtime.reload_config().await.unwrap();
        assert_ne!(
            runtime.inner.servers.read().await["remote"].fingerprint,
            fingerprint
        );
        assert!(
            runtime
                .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
                .await
                .is_err(),
            "replacement configuration reused the prior metadata hint"
        );
        assert!(!runtime.inner.pending.lock().await.contains_key("remote"));
        assert!(calls.try_recv().is_err(), "config reload replayed the tool");
        server.abort();
    })
    .await
    .unwrap();
}

async fn invoke_private(runtime: &McpRuntime, name: &str) -> String {
    use agentkit_core::{SessionId, TurnId};
    use agentkit_tools_core::{AllowAllPermissions, ToolExecutionScope};
    let tool = McpTool::new(runtime.clone());
    let scope = ToolExecutionScope {
        executor: Arc::clone(&tool.executor),
        session_id: SessionId::new("session"),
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
                json!({"name":format!("mcp_{name}_private"),"args":{}}),
                "session",
                "turn",
            ),
            &mut context.borrowed(),
        )
        .await;
    format!("{outcome:?}")
}

async fn finish_anonymous_callback(runtime: &McpRuntime, name: &str, result: &Value) {
    assert_eq!(result["status"], "pending");
    let authorization = url::Url::parse(result["url"].as_str().unwrap()).unwrap();
    let query = authorization.query_pairs().collect::<BTreeMap<_, _>>();
    let flow = runtime.inner.pending.lock().await[name].clone();
    let mut callback = url::Url::parse(&query["redirect_uri"]).unwrap();
    callback
        .query_pairs_mut()
        .append_pair("code", "fresh-code")
        .append_pair("state", &query["state"]);
    let _ = reqwest::get(callback).await;
    while !flow.abort.is_finished() {
        tokio::task::yield_now().await;
    }
    assert!(matches!(
        runtime.inner.servers.read().await[name].status,
        ServerStatus::Connected
    ));
}

#[tokio::test]
async fn clear_then_ordinary_auth_restores_tool_only_login_and_aliases() {
    tokio::time::timeout(Duration::from_secs(30), async {
        for through_alias in [false, true] {
            let (base, mut calls, server) = anonymous_oauth_peer(true, true).await;
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("mcp.json");
            let runtime = anonymous_runtime(&path, &base, false).await;
            if through_alias {
                let mut config: Value =
                    serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                config["mcpServers"]["alias"] = config["mcpServers"]["remote"].clone();
                std::fs::write(&path, config.to_string()).unwrap();
                runtime.reload_config().await.unwrap();
                runtime.initialize_servers(&["alias".into()]).await.unwrap();
            }
            let _ = invoke_private(&runtime, "remote").await;
            assert_eq!(calls.recv().await.unwrap()["method"], "tools/call");
            let initial = runtime
                .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
                .await
                .unwrap();
            finish_anonymous_callback(&runtime, "remote", &initial).await;
            assert!(
                invoke_private(&runtime, "remote")
                    .await
                    .contains("protected success")
            );
            let _ = calls.recv().await.unwrap();
            runtime
                .authorize_action("remote", "session".into(), AuthAction::Clear)
                .await
                .unwrap();
            let selected = if through_alias { "alias" } else { "remote" };
            let result = runtime.authorize(selected, "session".into()).await.unwrap();
            assert_eq!(
                result["status"], "pending",
                "cleared login must not authenticate anonymously"
            );
            finish_anonymous_callback(&runtime, selected, &result).await;
            assert!(
                invoke_private(&runtime, selected)
                    .await
                    .contains("protected success")
            );
            server.abort();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn lazy_clear_preserves_saved_login_provenance_for_all_aliases() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (base, _calls, server) = anonymous_oauth_peer(true, false).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let entry = json!({"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}});
        std::fs::write(&path, json!({"mcpServers":{"remote":entry,"alias":entry}}).to_string()).unwrap();
        let token = serde_json::from_value(json!({"access_token":"saved-access","refresh_token":"saved-refresh","token_type":"Bearer","expires_in":3600})).unwrap();
        let saved = rmcp::transport::auth::StoredCredentials::new("kit-client".into(), Some(token), vec![], None);
        let credential = storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"));
        credential.save(&serde_json::to_vec(&saved).unwrap()).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage, false).await.unwrap();
        assert!(runtime.inner.oauth_sessions.lock().await.is_empty());
        let cleared = runtime.authorize_action("remote", "session".into(), AuthAction::Clear).await.unwrap();
        assert_eq!(cleared["affected_servers"], json!(["alias", "remote"]));
        assert!(credential.load().unwrap().is_none());
        for name in ["alias", "remote"] {
            let result = runtime.authorize(name, "session".into()).await.unwrap();
            assert_eq!(result["status"], "pending", "saved login must not become anonymous for {name}");
        }
        runtime.authorize_action("remote", "session".into(), AuthAction::Clear).await.unwrap();
        server.abort();
    }).await.unwrap();
}

#[tokio::test]
async fn failed_durability_clear_preserves_saved_login_after_recovery_for_aliases() {
    const CHILD: &str = "KIT_TEST_RESET_DURABILITY_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tools::mcp::auth_reset_tests::failed_durability_clear_preserves_saved_login_after_recovery_for_aliases", "--nocapture"])
            .env(CHILD, "1").output().unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let blocked = Arc::new(AtomicBool::new(false));
    let filesystem = crate::resilient_fs::Fs::new(Arc::new(credentials::test_support::Backend {
        blocked: blocked.clone(),
    }));
    assert!(crate::resilient_fs::initialize_global(filesystem).is_ok());
    tokio::time::timeout(Duration::from_secs(30), async {
        let (base, _calls, server) = anonymous_oauth_peer(true, false).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let entry = json!({"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}});
        std::fs::write(&path, json!({"mcpServers":{"remote":entry,"alias":entry}}).to_string()).unwrap();
        let token = serde_json::from_value(json!({"access_token":"saved-access","refresh_token":"saved-refresh","token_type":"Bearer","expires_in":3600})).unwrap();
        let saved = rmcp::transport::auth::StoredCredentials::new("kit-client".into(), Some(token), vec![], None);
        let credential = storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"));
        credential.save(&serde_json::to_vec(&saved).unwrap()).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage, false).await.unwrap();
        assert!(runtime.inner.oauth_sessions.lock().await.is_empty());
        blocked.store(true, Ordering::SeqCst);
        let error = runtime.authorize_action("remote", "session".into(), AuthAction::Clear).await.unwrap_err();
        assert!(error.to_string().contains("retained only in this process"));
        assert!(credential.load().unwrap().is_none());
        blocked.store(false, Ordering::SeqCst);
        let cleared = runtime.authorize_action("remote", "session".into(), AuthAction::Clear).await.unwrap();
        assert_eq!(cleared["affected_servers"], json!(["alias", "remote"]));
        assert!(credential.load().unwrap().is_none());
        for name in ["alias", "remote"] {
            let result = runtime.authorize(name, "session".into()).await.unwrap();
            assert_eq!(result["status"], "pending", "saved login must not become anonymous for {name}");
        }
        runtime.authorize_action("remote", "session".into(), AuthAction::Clear).await.unwrap();
        server.abort();
    }).await.unwrap();
}

#[tokio::test]
async fn ordinary_auth_keeps_genuinely_public_server_connected() {
    let directory = tempfile::tempdir().unwrap();
    let peer = super::refresh_tests::Peer::with_protocol(vec![], false).await;
    let path = directory.path().join("mcp.json");
    let seed = super::refresh_tests::runtime(&path, &[("remote", &peer)]).await;
    drop(seed);
    let runtime =
        connect_with_initialization(Some(&path), &[], true, CredentialStorage::Memory, false)
            .await
            .unwrap();
    runtime
        .initialize_servers(&["remote".into()])
        .await
        .unwrap();
    runtime
        .authorize_action("remote", "session".into(), AuthAction::Clear)
        .await
        .unwrap();
    let result = runtime.authorize("remote", "session".into()).await.unwrap();
    assert_eq!(result["status"], "authenticated");
    assert!(runtime.inner.pending.lock().await.is_empty());
}

#[tokio::test]
async fn clear_remembers_a_genuine_generic_bearer_challenge_without_discovery_hints() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let _ = stream.read(&mut request).await;
            let _ = stream.write_all(b"HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
        }
    });
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("mcp.json");
    std::fs::write(
        &path,
        json!({"mcpServers":{"remote":{"url":url}}}).to_string(),
    )
    .unwrap();
    let runtime = connect_with_initialization(
        Some(path.as_path()),
        &[],
        true,
        CredentialStorage::Memory,
        false,
    )
    .await
    .unwrap();
    assert!(runtime.authorize("remote", "session".into()).await.is_err());
    assert!(runtime.inner.challenges.lock().await.contains_key("remote"));
    assert!(
        runtime.inner.servers.read().await["remote"]
            .discovery_hints
            .is_empty()
    );
    runtime
        .authorize_action("remote", "session".into(), AuthAction::Clear)
        .await
        .unwrap();
    assert!(runtime.inner.servers.read().await["remote"].cleared_interactive_login);
    server.abort();
}

#[tokio::test]
async fn failed_forced_sign_in_does_not_turn_public_server_into_oauth_server() {
    let directory = tempfile::tempdir().unwrap();
    let (base, _calls, server) = anonymous_oauth_peer(false, false).await;
    let runtime = anonymous_runtime(&directory.path().join("mcp.json"), &base, false).await;
    let path = directory.path().join("mcp.json");
    let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    config["mcpServers"]["remote"]["auth"] = json!({"type":"oauth", "dynamicRegistration":true});
    std::fs::write(&path, config.to_string()).unwrap();
    runtime.reload_config().await.unwrap();
    assert_eq!(
        runtime.authorize("remote", "session".into()).await.unwrap()["status"],
        "authenticated"
    );
    assert!(
        runtime
            .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
            .await
            .is_err()
    );
    assert!(
        runtime.inner.challenges.lock().await.is_empty(),
        "anonymous setup must not manufacture a server challenge"
    );
    runtime
        .authorize_action("remote", "session".into(), AuthAction::Clear)
        .await
        .unwrap();
    assert_eq!(
        runtime.authorize("remote", "session".into()).await.unwrap()["status"],
        "authenticated"
    );
    server.abort();
}

#[tokio::test]
async fn token_only_rejection_refreshes_despite_historical_scope_hints() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (base, mut calls, server) = anonymous_oauth_peer(true, true).await;
        let directory = tempfile::tempdir().unwrap();
        let runtime = anonymous_runtime(&directory.path().join("mcp.json"), &base, false).await;
        let _ = invoke_private(&runtime, "remote").await;
        let _ = calls.recv().await.unwrap();
        let initial = runtime
            .authorize_action("remote", "session".into(), AuthAction::Reauthenticate)
            .await
            .unwrap();
        let url = url::Url::parse(initial["url"].as_str().unwrap()).unwrap();
        assert!(
            url.query_pairs()
                .any(|(key, value)| key == "scope" && value.contains("private.write"))
        );
        finish_anonymous_callback(&runtime, "remote", &initial).await;
        reqwest::get(format!("{base}/test/reject-token"))
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(
            !invoke_private(&runtime, "remote")
                .await
                .contains("protected success")
        );
        let challenge = runtime.inner.challenges.lock().await["remote"].clone();
        assert_eq!(
            challenge.challenge["www_authenticate"],
            "Bearer error=\"invalid_token\""
        );
        assert!(!challenge.challenge.contains_key("required_scope"));
        assert!(!challenge.challenge.contains_key("insufficient_scope"));
        let mut saw_failed_refresh = false;
        while let Ok(call) = calls.try_recv() {
            saw_failed_refresh |= call["refresh"] == true;
        }
        assert!(
            saw_failed_refresh,
            "token-only rejection should attempt refresh before browser auth"
        );
        reqwest::get(format!("{base}/test/recover-refresh"))
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let result = runtime.authorize("remote", "session".into()).await.unwrap();
        assert_eq!(
            result["status"], "authenticated",
            "historical scopes must not turn token rejection into consent"
        );
        assert!(runtime.inner.pending.lock().await.is_empty());
        assert_eq!(calls.recv().await.unwrap()["refresh"], true);
        assert!(
            invoke_private(&runtime, "remote")
                .await
                .contains("protected success")
        );
        server.abort();
    })
    .await
    .unwrap();
}

#[path = "auth_initialization_tests.rs"]
mod initialization;

#[path = "auth_callback_admission_tests.rs"]
mod callback_admission;
