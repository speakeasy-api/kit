use super::*;

fn save_login(storage: &CredentialStorage, base: &str, received_at: Option<u64>) {
    let token = serde_json::from_value(json!({
        "access_token":"fresh-token", "refresh_token":"fresh-refresh",
        "token_type":"Bearer", "expires_in":3600
    }))
    .unwrap();
    let saved = rmcp::transport::auth::StoredCredentials::new(
        "kit-client".into(),
        Some(token),
        vec![],
        received_at,
    );
    storage
        .entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"))
        .save(&serde_json::to_vec(&saved).unwrap())
        .unwrap();
}

async fn configured_runtime(path: &Path, base: &str, storage: CredentialStorage) -> McpRuntime {
    std::fs::write(
        path,
        json!({"mcpServers":{"remote":{
            "url":format!("{base}/mcp"), "auth":{"type":"oauth","clientId":"kit-client"}
        }}})
        .to_string(),
    )
    .unwrap();
    connect_with_initialization(Some(path), &[], true, storage, false)
        .await
        .unwrap()
}

// Gates belong to HTTP handlers, not runtime locks. Arrival proves initialization
// is suspended at a real network boundary before checking independent progress.
#[tokio::test]
async fn anonymous_initialization_does_not_block_another_runtime_refresh() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let (base, mut calls, server) = anonymous_oauth_peer(true, false).await;
        save_login(&storage, &base, None);
        let live = configured_runtime(&directory.path().join("live.json"), &base, storage.clone()).await;
        live.initialize_servers(&["remote".into()]).await.unwrap();
        assert!(invoke_private(&live, "remote").await.contains("protected success"));
        while calls.try_recv().is_ok() {}
        for endpoint in ["reject-token", "recover-refresh"] {
            reqwest::get(format!("{base}/test/{endpoint}")).await.unwrap().error_for_status().unwrap();
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let anonymous_base = format!("http://{}", listener.local_addr().unwrap());
        let (entered, arrival) = oneshot::channel();
        let (release, released) = oneshot::channel::<()>();
        let blocked_server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request_line_prefix = [0; 10];
            stream.read_exact(&mut request_line_prefix).await.unwrap();
            assert_eq!(&request_line_prefix, b"POST /mcp ");
            entered.send(()).unwrap();
            let _ = released.await;
            let _ = stream.write_all(b"HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
        });
        let anonymous = configured_runtime(&directory.path().join("anonymous.json"), &anonymous_base, storage.clone()).await;
        let initialization = tokio::spawn(async move { anonymous.initialize_servers(&["remote".into()]).await });
        arrival.await.unwrap();
        let progress = tokio::time::timeout(Duration::from_secs(3), invoke_private(&live, "remote")).await;
        release.send(()).unwrap();
        initialization.abort();
        blocked_server.await.unwrap();
        server.abort();
        assert!(progress.expect("anonymous initialization held the shared credential refresh transaction").contains("protected success"));
        assert!(std::iter::from_fn(|| calls.try_recv().ok()).any(|call| call["refresh"] == true));
    }).await.unwrap();
}

async fn subscribe_resources(runtime: &McpRuntime) {
    use agentkit_core::{SessionId, TurnId};
    use agentkit_tools_core::{AllowAllPermissions, OwnedToolContext};
    let tool = subscriptions::McpSubscriptionTool::new(runtime.clone());
    let context = OwnedToolContext {
        session_id: SessionId::new("initialization-test"),
        turn_id: TurnId::new("turn"),
        metadata: MetadataMap::new(),
        permissions: Arc::new(AllowAllPermissions),
        resources: Arc::new(()),
        cancellation: None,
        execution_scope: None,
        approved_request: None,
    };
    tool.invoke(ToolRequest::new("subscribe", tool.spec().name.clone(),
        json!({"operation":"subscribe","server":"connected","notifications":{"resourceSubscriptions":["test://messages"]}}),
        "initialization-test", "turn"), &mut context.borrowed()).await.unwrap();
}

#[tokio::test]
async fn stalled_initialization_refresh_does_not_block_live_subscription() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let peer = super::super::refresh_tests::Peer::with_protocol(vec![], false).await;
        let seed = super::super::refresh_tests::runtime(&path, &[("connected", &peer)]).await;
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let runtime =
            connect_with_initialization(Some(path.as_path()), &[], true, storage.clone(), false)
                .await
                .unwrap();
        runtime
            .initialize_servers(&["connected".into()])
            .await
            .unwrap();
        drop(seed);
        let mut events = runtime.subscribe("initialization-test".into()).unwrap();
        subscribe_resources(&runtime).await;
        // Consume a real baseline event before stalling the token exchange.
        peer.resource_updated();
        assert!(
            events
                .recv()
                .await
                .unwrap()
                .message
                .contains("MCP subscription invalidated")
        );
        let (entered, arrival) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let (responded, response) = oneshot::channel();
        let (base, server) = oauth_server(Some(TokenGate {
            entered,
            release: released,
            responded,
        }))
        .await;
        save_login(&storage, &base, Some(0));
        let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        config["mcpServers"]["oauth"] =
            json!({"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}});
        std::fs::write(&path, config.to_string()).unwrap();
        runtime.reload_config().await.unwrap();
        let initializing = runtime.clone();
        let initialization =
            tokio::spawn(async move { initializing.initialize_servers(&["oauth".into()]).await });
        arrival.await.unwrap();
        peer.resource_updated();
        let progress = tokio::time::timeout(Duration::from_secs(3), events.recv()).await;
        release.send(()).unwrap();
        response.await.unwrap();
        initialization.abort();
        server.abort();
        let event = progress
            .expect("stalled OAuth restore held the backend needed by a live subscription")
            .unwrap();
        assert!(event.message.contains("MCP subscription invalidated"));
        assert!(event.message.contains("connected"));
    })
    .await
    .unwrap();
}
