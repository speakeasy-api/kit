use super::*;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

type Gate = (oneshot::Sender<()>, oneshot::Receiver<()>);

async fn gated_peer(
    discovery: Option<Gate>,
    initialize: Option<Gate>,
    refresh: Vec<(Gate, u64, &'static str)>,
    requests: mpsc::UnboundedSender<Option<String>>,
) -> (String, tokio::task::JoinHandle<()>) {
    peer_with_refresh(discovery, initialize, refresh, requests, None).await
}

async fn peer_with_refresh(
    discovery: Option<Gate>,
    initialize: Option<Gate>,
    refresh: Vec<(Gate, u64, &'static str)>,
    requests: mpsc::UnboundedSender<Option<String>>,
    rotating_issued: Option<mpsc::UnboundedSender<String>>,
) -> (String, tokio::task::JoinHandle<()>) {
    peer_with_alias_discovery(
        discovery,
        initialize,
        refresh,
        requests,
        rotating_issued,
        None,
    )
    .await
}

// The optional post-refresh gate catches discovery that would consume the
// refreshed token lifetime. Correct grouped staging finishes discovery first.
async fn peer_with_alias_discovery(
    discovery: Option<Gate>,
    mut initialize: Option<Gate>,
    refresh: Vec<(Gate, u64, &'static str)>,
    requests: mpsc::UnboundedSender<Option<String>>,
    rotating_issued: Option<mpsc::UnboundedSender<String>>,
    mut after_refresh: Option<Gate>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server_base = base.clone();
    let task = tokio::spawn(async move {
        let mut gate = discovery;
        let mut refresh = refresh.into_iter();
        let mut token_generation = 0;
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let header_end = loop {
                let mut buffer = [0; 4096];
                let count = stream.read(&mut buffer).await.unwrap();
                if count == 0 {
                    break None;
                }
                bytes.extend_from_slice(&buffer[..count]);
                if let Some(index) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                    break Some(index + 4);
                }
            };
            let Some(header_end) = header_end else {
                continue;
            };
            let header = String::from_utf8_lossy(&bytes[..header_end]).into_owned();
            let length = header
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            while bytes.len() < header_end + length {
                let mut buffer = [0; 4096];
                let count = stream.read(&mut buffer).await.unwrap();
                assert_ne!(count, 0);
                bytes.extend_from_slice(&buffer[..count]);
            }
            let path = header.split_whitespace().nth(1).unwrap();
            let (status, body) = if path == "/mcp" && header.starts_with("POST ") {
                let authorization = header.lines().find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("authorization")
                        .then(|| value.trim().to_owned())
                });
                requests.send(authorization).unwrap();
                let request: Value =
                    serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
                if request["method"] == "initialize"
                    && let Some((entered, release)) = initialize.take()
                {
                    entered.send(()).unwrap();
                    release.await.unwrap();
                }
                let id = request.get("id");
                match request["method"].as_str().unwrap() {
                    "initialize" => ("200 OK", json!({"jsonrpc":"2.0","id":id,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"fence-peer","version":"1"}}}).to_string()),
                    "tools/list" => ("200 OK", json!({"jsonrpc":"2.0","id":id,"result":{"tools":[]}}).to_string()),
                    _ if id.is_none() => ("202 Accepted", String::new()),
                    _ => ("200 OK", json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"unsupported"}}).to_string()),
                }
            } else if path == "/token" {
                assert!(header.starts_with("POST "));
                let form = String::from_utf8_lossy(&bytes[header_end..header_end + length]);
                assert!(form.contains("grant_type=refresh_token"));
                assert!(form.contains("refresh_token=saved-refresh"));
                let (expires_in, access_token) = if let Some(issued) = &rotating_issued {
                    token_generation += 1;
                    let access_token = format!("rotating-access-{token_generation}");
                    issued.send(access_token.clone()).unwrap();
                    (10, access_token)
                } else {
                    let ((entered, release), expires_in, access_token) =
                        refresh.next().expect("unexpected token refresh");
                    entered.send(()).unwrap();
                    release.await.unwrap();
                    (expires_in, access_token.to_owned())
                };
                if let Some(next_discovery) = after_refresh.take() {
                    assert!(gate.is_none());
                    gate = Some(next_discovery);
                }
                ("200 OK", json!({"access_token":access_token,"refresh_token":"saved-refresh","token_type":"Bearer","expires_in":expires_in}).to_string())
            } else if path == "/mcp" {
                ("405 Method Not Allowed", String::new())
            } else {
                if let Some((entered, release)) = gate.take() {
                    entered.send(()).unwrap();
                    release.await.unwrap();
                }
                let metadata = if path.contains("oauth-protected-resource") {
                    json!({"resource":format!("{server_base}/mcp"),"authorization_servers":[server_base]})
                } else {
                    json!({"issuer":server_base,"authorization_endpoint":format!("{server_base}/authorize"),"token_endpoint":format!("{server_base}/token"),"response_types_supported":["code"],"code_challenge_methods_supported":["S256"]})
                };
                ("200 OK", metadata.to_string())
            };
            stream.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        }
    });
    (base, task)
}

fn saved_token(access: &str) -> Vec<u8> {
    let token = serde_json::from_value(json!({"access_token":access,"refresh_token":"saved-refresh","token_type":"Bearer","expires_in":3600})).unwrap();
    let saved = rmcp::transport::auth::StoredCredentials::new(
        "kit-client".into(),
        Some(token),
        vec![],
        None,
    );
    serde_json::to_vec(&saved).unwrap()
}

async fn invalidates_staged_restore(rotate: bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let (requests_tx, mut requests_rx) = mpsc::unbounded_channel();
        let (base, server) = gated_peer(
            None,
            None,
            vec![((entered_tx, release_rx), 3600, "staged-access")],
            requests_tx,
        )
        .await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let config =
            json!({"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}});
        std::fs::write(
            &path,
            json!({"mcpServers":{"remote":config,"alias":config}}).to_string(),
        )
        .unwrap();
        let entry = storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"));
        let mut expired: rmcp::transport::auth::StoredCredentials =
            serde_json::from_slice(&saved_token("expired-access")).unwrap();
        expired.token_received_at = Some(0);
        entry.save(&serde_json::to_vec(&expired).unwrap()).unwrap();
        let runtime =
            connect_with_initialization(Some(path.as_path()), &[], true, storage.clone(), false)
                .await
                .unwrap();
        let other = connect_with_initialization(Some(path.as_path()), &[], true, storage, false)
            .await
            .unwrap();
        let backend = runtime.inner.manager.lock().await;
        let initializer = tokio::spawn({
            let runtime = runtime.clone();
            async move {
                runtime
                    .initialize_servers(&["remote".into(), "alias".into()])
                    .await
            }
        });
        entered_rx.await.unwrap();
        // Refresh runs inside staging's transaction. A mutation cannot finish
        // until staging has captured its snapshot and released that transaction.
        let mutation = tokio::spawn(async move {
            if rotate {
                credentials::with_refresh_lock(&other.inner.credential_storage, async {
                    entry.save(&saved_token("rotated-access")).unwrap();
                })
                .await
                .unwrap();
            } else {
                let result = other
                    .authorize_action("remote", "session".into(), AuthAction::Clear)
                    .await
                    .unwrap();
                assert_eq!(result["status"], "cleared");
                assert!(entry.load().unwrap().is_none());
            }
        });
        release_tx.send(()).unwrap();
        mutation.await.unwrap();
        assert!(
            requests_rx.try_recv().is_err(),
            "backend must still be blocked"
        );
        drop(backend);
        initializer.await.unwrap().unwrap();
        let mut observed = Vec::new();
        while let Ok(authorization) = requests_rx.try_recv() {
            observed.push(authorization);
        }
        assert!(
            !observed.is_empty(),
            "retry must actually connect to the peer"
        );
        let expected = rotate.then(|| "Bearer rotated-access".to_owned());
        assert!(
            observed
                .iter()
                .all(|authorization| authorization == &expected),
            "staged credential escaped its snapshot fence: {observed:?}"
        );
        let servers = runtime.inner.servers.read().await;
        for name in ["remote", "alias"] {
            assert!(
                matches!(servers[name].status, ServerStatus::Connected),
                "{name} must connect after grouped restaging"
            );
        }
        drop(servers);
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cross_runtime_clear_invalidates_restore_waiting_for_backend() {
    invalidates_staged_restore(false).await;
}

#[tokio::test]
async fn cross_runtime_rotation_invalidates_restore_waiting_for_backend() {
    invalidates_staged_restore(true).await;
}

#[tokio::test]
async fn saved_login_peers_initialize_concurrently() {
    mixed_login_peers_initialize_concurrently("saved").await;
}

#[tokio::test]
async fn static_and_saved_login_peers_initialize_concurrently() {
    mixed_login_peers_initialize_concurrently("static").await;
}

#[tokio::test]
async fn anonymous_and_saved_login_peers_initialize_concurrently() {
    mixed_login_peers_initialize_concurrently("anonymous").await;
}

async fn mixed_login_peers_initialize_concurrently(other_kind: &str) {
    // A timeout only guards against a serialized handshake deadlock. Both peers
    // must observe initialize before either is allowed to answer it.
    tokio::time::timeout(Duration::from_secs(30), async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let mut config = serde_json::Map::new();
        let mut peers = Vec::new();
        for name in ["first", "second"] {
            let (entered_tx, entered_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            let (requests_tx, requests_rx) = mpsc::unbounded_channel();
            let (base, server) = gated_peer(None, Some((entered_tx, release_rx)), vec![], requests_tx).await;
            let mut record = json!({"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}});
            if name == "first" || other_kind == "saved" {
                storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"))
                    .save(&saved_token(name)).unwrap();
            } else if other_kind == "static" {
                record.as_object_mut().unwrap().remove("auth");
                record["headers"] = json!({"Authorization":"Bearer second"});
            }
            config.insert(name.into(), record);
            peers.push((name, entered_rx, release_tx, requests_rx, server));
        }
        std::fs::write(&path, json!({"mcpServers":config}).to_string()).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage, false).await.unwrap();
        let initializer = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.initialize_servers(&["first".into(), "second".into()]).await }
        });
        for (_, entered, _, _, _) in &mut peers {
            entered.await.unwrap();
        }
        let mut servers = Vec::new();
        for (name, _, release, mut requests, server) in peers {
            let expected = if name == "second" && other_kind == "anonymous" {
                None
            } else {
                Some(format!("Bearer {name}"))
            };
            assert_eq!(requests.try_recv().unwrap(), expected);
            release.send(()).unwrap();
            // Keep the observation channel alive through the full handshake.
            servers.push((name, requests, server));
        }
        initializer.await.unwrap().unwrap();
        for (name, _requests, server) in servers {
            assert!(matches!(runtime.inner.servers.read().await[name].status, ServerStatus::Connected));
            server.abort();
        }
    }).await.unwrap();
}

#[tokio::test]
async fn ready_saved_and_static_peers_initialize_before_stale_saved_retry() {
    ready_peers_initialize_before_stale_saved_retry("static").await;
}

#[tokio::test]
async fn ready_saved_and_anonymous_peers_initialize_before_stale_saved_retry() {
    ready_peers_initialize_before_stale_saved_retry("anonymous").await;
}

async fn ready_peers_initialize_before_stale_saved_retry(other_kind: &str) {
    // The timeout only detects deadlock; all ordering comes from real peer
    // requests, the backend lock, and the credential-store transaction.
    tokio::time::timeout(Duration::from_secs(30), async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let mut config = serde_json::Map::new();
        let mut ready = Vec::new();
        for name in ["ready-saved", "ready-other"] {
            let (entered_tx, entered_rx) = oneshot::channel();
            let (release_tx, release_rx) = oneshot::channel();
            let (requests_tx, requests_rx) = mpsc::unbounded_channel();
            let (base, server) = gated_peer(None, Some((entered_tx, release_rx)), vec![], requests_tx).await;
            let mut record = json!({"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}});
            if name == "ready-saved" {
                storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"))
                    .save(&saved_token("healthy-access")).unwrap();
            } else if other_kind == "static" {
                record.as_object_mut().unwrap().remove("auth");
                record["headers"] = json!({"Authorization":"Bearer static-access"});
            }
            config.insert(name.into(), record);
            ready.push((name, entered_rx, release_tx, requests_rx, server));
        }
        let (initial_tx, initial_rx) = oneshot::channel();
        let (release_initial_tx, release_initial_rx) = oneshot::channel();
        let (retry_tx, mut retry_rx) = oneshot::channel();
        let (release_retry_tx, release_retry_rx) = oneshot::channel();
        let (stale_requests_tx, mut stale_requests_rx) = mpsc::unbounded_channel();
        let (stale_base, stale_server) = gated_peer(None, None, vec![
            ((initial_tx, release_initial_rx), 3600, "staged-access"),
            ((retry_tx, release_retry_rx), 3600, "retried-access"),
        ], stale_requests_tx).await;
        config.insert("stale".into(), json!({"url":format!("{stale_base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}}));
        let entry = storage.entry("mcp-oauth", &format!("{stale_base}/mcp\0kit-client\0\0[]"));
        let mut expired: rmcp::transport::auth::StoredCredentials = serde_json::from_slice(&saved_token("initial-expired-access")).unwrap();
        expired.token_received_at = Some(0);
        entry.save(&serde_json::to_vec(&expired).unwrap()).unwrap();
        std::fs::write(&path, json!({"mcpServers":config}).to_string()).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage.clone(), false).await.unwrap();
        let backend = runtime.inner.manager.lock().await;
        let initializer = tokio::spawn({
            let runtime = runtime.clone();
            // Stage the healthy saved identity before the stale identity.
            async move { runtime.initialize_servers(&["ready-saved".into(), "ready-other".into(), "stale".into()]).await }
        });
        initial_rx.await.unwrap();
        release_initial_tx.send(()).unwrap();
        {
            // Initial refresh holds this transaction through snapshot capture.
            // Replace its result only after staging, while admission is blocked.
            let _transaction = storage.lock_refresh().await.unwrap();
            let mut replacement: rmcp::transport::auth::StoredCredentials = serde_json::from_slice(&saved_token("replacement-expired-access")).unwrap();
            replacement.token_received_at = Some(0);
            entry.save(&serde_json::to_vec(&replacement).unwrap()).unwrap();
        }
        assert!(stale_requests_rx.try_recv().is_err());
        for (_, _, _, requests, _) in &mut ready {
            assert!(requests.try_recv().is_err(), "backend must still be blocked");
        }
        drop(backend);
        tokio::select! {
            biased;
            _ = &mut retry_rx => panic!("stale saved retry preempted the ready initialize batch"),
            _ = async {
                for (_, entered, _, _, _) in &mut ready {
                    entered.await.unwrap();
                }
            } => {}
        }
        // Neither ready peer has answered initialize yet: reaching both gates
        // proves concurrent admission, not merely eventual connection.
        assert!(matches!(retry_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        let mut servers = Vec::new();
        for (name, _, release, mut requests, server) in ready {
            let expected = if name == "ready-saved" {
                Some("Bearer healthy-access".to_owned())
            } else if other_kind == "static" {
                Some("Bearer static-access".to_owned())
            } else {
                None
            };
            assert_eq!(requests.try_recv().unwrap(), expected);
            release.send(()).unwrap();
            servers.push((name, expected, requests, server));
        }
        retry_rx.await.unwrap();
        for (name, _, _, _) in &servers {
            assert!(matches!(runtime.inner.servers.read().await[*name].status, ServerStatus::Connected));
        }
        assert!(stale_requests_rx.try_recv().is_err(), "stale snapshot must not reach MCP");
        release_retry_tx.send(()).unwrap();
        initializer.await.unwrap().unwrap();
        for (name, expected, mut requests, server) in servers {
            while let Ok(authorization) = requests.try_recv() {
                assert_eq!(authorization, expected);
            }
            assert!(matches!(runtime.inner.servers.read().await[name].status, ServerStatus::Connected));
            server.abort();
        }
        let mut observed = Vec::new();
        while let Ok(authorization) = stale_requests_rx.try_recv() {
            observed.push(authorization);
        }
        assert!(!observed.is_empty());
        assert!(observed.iter().all(|authorization| authorization.as_deref() == Some("Bearer retried-access")));
        assert!(matches!(runtime.inner.servers.read().await["stale"].status, ServerStatus::Connected));
        stale_server.abort();
    }).await.unwrap();
}

#[tokio::test]
async fn staged_token_aging_during_backend_wait_refreshes_outside_backend() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (discovery_tx, discovery_rx) = oneshot::channel();
        let (discovered_tx, discovered_rx) = oneshot::channel();
        let (refresh_tx, refresh_rx) = oneshot::channel();
        let (initial_tx, initial_rx) = oneshot::channel();
        let (initial_release_tx, initial_release_rx) = oneshot::channel();
        let (refreshed_tx, refreshed_rx) = oneshot::channel();
        let (requests_tx, mut requests_rx) = mpsc::unbounded_channel();
        let (base, server) = gated_peer(Some((discovery_tx, discovered_rx)), None, vec![((initial_tx, initial_release_rx), 3, "staged-access"), ((refresh_tx, refreshed_rx), 3600, "refreshed-access")], requests_tx).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        std::fs::write(&path, json!({"mcpServers":{"remote":{"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}}}}).to_string()).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage.clone(), false).await.unwrap();
        let identity = format!("{base}/mcp\0kit-client\0\0[]");
        let entry = storage.entry("mcp-oauth", &identity);
        let now = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
        let mut saved: rmcp::transport::auth::StoredCredentials = serde_json::from_slice(&saved_token("expired-access")).unwrap();
        saved.token_received_at = Some(0);
        entry.save(&serde_json::to_vec(&saved).unwrap()).unwrap();
        let backend = runtime.inner.manager.lock().await;
        let initializer = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.initialize_servers(&["remote".into()]).await }
        });
        discovery_rx.await.unwrap();
        discovered_tx.send(()).unwrap();
        // Start the token lifetime only at the real HTTP refresh response,
        // after all setup and discovery. Staging must finish its transaction
        // before admission; no setup-speed assumption or clock mocking is used.
        initial_rx.await.unwrap();
        initial_release_tx.send(()).unwrap();
        let (original, received_at) = credentials::with_refresh_lock(&storage, async {
            let stored: rmcp::transport::auth::StoredCredentials =
                serde_json::from_slice(&entry.load().unwrap().unwrap()).unwrap();
            let snapshot = credentials::snapshot(&storage, &identity).await.unwrap();
            (snapshot, stored.token_received_at.unwrap())
        }).await.unwrap();
        // This genuinely short-lived token was already inside the refresh
        // buffer when issued. Let it actually expire while admission is blocked.
        while now() - received_at < 3 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(credentials::snapshot(&storage, &identity).await.unwrap() == original);
        assert!(requests_rx.try_recv().is_err(), "backend must still be blocked");
        drop(backend);
        refresh_rx.await.unwrap();
        // The token endpoint is waiting for us: refreshing while holding the
        // backend would deadlock here, rather than merely run more slowly.
        let backend = runtime.inner.manager.lock().await;
        assert!(requests_rx.try_recv().is_err(), "MCP must wait for the fresh token");
        drop(backend);
        refreshed_tx.send(()).unwrap();
        initializer.await.unwrap().unwrap();
        let mut observed = Vec::new();
        while let Ok(authorization) = requests_rx.try_recv() {
            observed.push(authorization);
        }
        assert!(!observed.is_empty());
        assert!(observed.iter().all(|authorization| authorization.as_deref() == Some("Bearer refreshed-access")), "stale token reached MCP: {observed:?}");
        assert!(matches!(runtime.inner.servers.read().await["remote"].status, ServerStatus::Connected));
        server.abort();
    }).await.unwrap();
}

#[tokio::test]
async fn freshly_refreshed_short_lived_token_connects_without_refresh_loop() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (refresh_tx, refresh_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let (requests_tx, mut requests_rx) = mpsc::unbounded_channel();
        // The one-shot endpoint rejects a second refresh; this models a real
        // provider issuing tokens whose full lifetime is below rmcp's buffer.
        let (base, server) = gated_peer(None, None, vec![((refresh_tx, release_rx), 10, "refreshed-access")], requests_tx).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        std::fs::write(&path, json!({"mcpServers":{"remote":{"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}}}}).to_string()).unwrap();
        let mut saved: rmcp::transport::auth::StoredCredentials = serde_json::from_slice(&saved_token("expired-access")).unwrap();
        saved.token_received_at = Some(0);
        storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"))
            .save(&serde_json::to_vec(&saved).unwrap()).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage, false).await.unwrap();
        let initializer = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.initialize_servers(&["remote".into()]).await }
        });
        refresh_rx.await.unwrap();
        assert!(requests_rx.try_recv().is_err(), "expired token must not reach MCP");
        release_tx.send(()).unwrap();
        initializer.await.unwrap().unwrap();
        let mut observed = Vec::new();
        while let Ok(authorization) = requests_rx.try_recv() {
            observed.push(authorization);
        }
        assert!(!observed.is_empty());
        assert!(observed.iter().all(|authorization| authorization.as_deref() == Some("Bearer refreshed-access")));
        assert!(matches!(runtime.inner.servers.read().await["remote"].status, ServerStatus::Connected));
        server.abort();
    }).await.unwrap();
}

#[tokio::test]
async fn short_lived_rotating_aliases_connect_with_independent_owners() {
    tokio::time::timeout(Duration::from_secs(30), async {
        // The provider rotates on every refresh, without prescribing how many
        // exchanges the client may use. Both aliases must converge and connect.
        let (issued_tx, mut issued_rx) = mpsc::unbounded_channel();
        let (alias_tx, mut alias_rx) = mpsc::unbounded_channel();
        let (alias_base, alias_server) = peer_with_refresh(None, None, vec![], alias_tx, Some(issued_tx)).await;
        let (healthy_tx, mut healthy_rx) = mpsc::unbounded_channel();
        let (healthy_base, healthy_server) = gated_peer(None, None, vec![], healthy_tx).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let mut config = serde_json::Map::new();
        for (name, base) in [("alias-a", &alias_base), ("alias-b", &alias_base), ("healthy", &healthy_base)] {
            config.insert(name.into(), json!({"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}}));
        }
        std::fs::write(&path, json!({"mcpServers":config}).to_string()).unwrap();
        let mut expired: rmcp::transport::auth::StoredCredentials = serde_json::from_slice(&saved_token("expired-alias")).unwrap();
        expired.token_received_at = Some(0);
        storage.entry("mcp-oauth", &format!("{alias_base}/mcp\0kit-client\0\0[]"))
            .save(&serde_json::to_vec(&expired).unwrap()).unwrap();
        storage.entry("mcp-oauth", &format!("{healthy_base}/mcp\0kit-client\0\0[]"))
            .save(&saved_token("healthy-access")).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage, false).await.unwrap();
        let initializer = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.initialize_servers(&["alias-a".into(), "alias-b".into(), "healthy".into()]).await }
        });
        initializer.await.unwrap().unwrap();
        let servers = runtime.inner.servers.read().await;
        for name in ["alias-a", "alias-b", "healthy"] {
            assert!(matches!(servers[name].status, ServerStatus::Connected), "{name} did not connect");
        }
        drop(servers);
        let mut latest = None;
        while let Ok(token) = issued_rx.try_recv() {
            latest = Some(token);
        }
        let expected_alias = format!("Bearer {}", latest.expect("provider must issue a token"));
        let mut observed_alias = Vec::new();
        while let Ok(authorization) = alias_rx.try_recv() {
            observed_alias.push(authorization);
        }
        assert!(!observed_alias.is_empty());
        assert!(observed_alias.iter().all(|authorization| authorization.as_deref() == Some(expected_alias.as_str())), "stale credentials reached MCP: {observed_alias:?}");
        let mut observed_healthy = Vec::new();
        while let Ok(authorization) = healthy_rx.try_recv() {
            observed_healthy.push(authorization);
        }
        assert!(!observed_healthy.is_empty());
        assert!(observed_healthy.iter().all(|authorization| authorization.as_deref() == Some("Bearer healthy-access")));
        // Saved credentials are shared, but refresh/retirement ownership is not.
        // Clone under the registry lock and release it before reload acquires
        // the coordinated registries and isolates the removed configuration.
        let (alias_a, alias_b) = {
            let sessions = runtime.inner.oauth_sessions.lock().await;
            (sessions["alias-a"].clone(), sessions["alias-b"].clone())
        };
        assert!(!Arc::ptr_eq(&alias_a, &alias_b));
        alias_a.check_usable().unwrap();
        alias_b.check_usable().unwrap();
        config.remove("alias-a");
        std::fs::write(&path, json!({"mcpServers":config}).to_string()).unwrap();
        runtime.reload_config().await.unwrap();
        assert!(matches!(alias_a.check_usable(), Err(OAuthSessionError::Isolated)));
        alias_b.check_usable().unwrap();
        {
            let sessions = runtime.inner.oauth_sessions.lock().await;
            assert!(!sessions.contains_key("alias-a"));
            assert!(Arc::ptr_eq(&alias_b, &sessions["alias-b"]));
        }
        assert!(matches!(runtime.inner.servers.read().await["alias-b"].status, ServerStatus::Connected));
        alias_server.abort();
        healthy_server.abort();
    }).await.unwrap();
}

// Admission releases the store transaction, but retains local initialization.
async fn clear_during_saved_handshake(same_runtime: bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let (requests_tx, mut requests_rx) = mpsc::unbounded_channel();
        let (base, server) = gated_peer(None, Some((entered_tx, release_rx)), vec![], requests_tx).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let config = json!({"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}});
        std::fs::write(&path, json!({"mcpServers":{"remote":config,"alias":config}}).to_string()).unwrap();
        let entry = storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"));
        entry.save(&saved_token("admitted-access")).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage.clone(), false).await.unwrap();
        let clearing = if same_runtime {
            runtime.clone()
        } else {
            connect_with_initialization(Some(path.as_path()), &[], true, storage, false).await.unwrap()
        };
        let initializer = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.initialize_servers(&["remote".into()]).await }
        });
        entered_rx.await.unwrap();
        assert_eq!(requests_rx.try_recv().unwrap().as_deref(), Some("Bearer admitted-access"));
        let clear = clearing.authorize_action("remote", "session".into(), AuthAction::Clear);
        tokio::pin!(clear);
        let result = if same_runtime {
            // Poll Clear to its local guard wait, without a timing-based claim.
            tokio::select! {
                biased;
                result = &mut clear => panic!("local clear escaped initialization guard: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
            assert!(clearing.inner.initialization.try_lock().is_err());
            assert!(entry.load().unwrap().is_some());
            release_tx.send(()).unwrap();
            initializer.await.unwrap().unwrap();
            clear.await.unwrap()
        } else {
            // Completion before peer release proves the store is not held.
            let result = clear.await.unwrap();
            assert!(entry.load().unwrap().is_none());
            for name in ["remote", "alias"] {
                assert!(matches!(clearing.inner.servers.read().await[name].status, ServerStatus::AuthenticationRequired));
            }
            release_tx.send(()).unwrap();
            initializer.await.unwrap().unwrap();
            assert!(matches!(runtime.inner.servers.read().await["remote"].status, ServerStatus::Connected));
            result
        };
        assert_eq!(result["status"], "cleared");
        assert_eq!(result["affected_servers"], json!(["alias", "remote"]));
        for name in ["remote", "alias"] {
            assert!(matches!(clearing.inner.servers.read().await[name].status, ServerStatus::AuthenticationRequired));
            assert!(!clearing.inner.oauth_sessions.lock().await.contains_key(name));
        }
        // Completion must not resurrect the deleted credential.
        assert!(entry.load().unwrap().is_none());
        server.abort();
    }).await.unwrap();
}

#[tokio::test]
async fn cross_runtime_clear_finishes_during_admitted_saved_handshake() {
    clear_during_saved_handshake(false).await;
}

#[tokio::test]
async fn same_runtime_clear_waits_for_admitted_saved_handshake() {
    clear_during_saved_handshake(true).await;
}

#[tokio::test]
async fn unrelated_runtime_refresh_finishes_during_admitted_saved_handshake() {
    // The timeout guards a deadlock, not a performance expectation. Both the
    // real token request and refreshed connection must finish before release.
    tokio::time::timeout(Duration::from_secs(30), async {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let (saved_tx, mut saved_rx) = mpsc::unbounded_channel();
        let (saved_base, saved_server) = gated_peer(None, Some((entered_tx, release_rx)), vec![], saved_tx).await;
        let (refresh_tx, refresh_rx) = oneshot::channel();
        let (refreshed_tx, refreshed_rx) = oneshot::channel();
        let (requests_tx, mut requests_rx) = mpsc::unbounded_channel();
        let (other_base, other_server) = gated_peer(None, None, vec![((refresh_tx, refreshed_rx), 3600, "refreshed-access")], requests_tx).await;
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let saved_path = directory.path().join("saved.json");
        let other_path = directory.path().join("other.json");
        for (path, base) in [(&saved_path, &saved_base), (&other_path, &other_base)] {
            std::fs::write(path, json!({"mcpServers":{"remote":{"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}}}}).to_string()).unwrap();
        }
        let saved_entry = storage.entry("mcp-oauth", &format!("{saved_base}/mcp\0kit-client\0\0[]"));
        let original = saved_token("admitted-access");
        saved_entry.save(&original).unwrap();
        let other_entry = storage.entry("mcp-oauth", &format!("{other_base}/mcp\0kit-client\0\0[]"));
        let mut expired: rmcp::transport::auth::StoredCredentials = serde_json::from_slice(&saved_token("expired-access")).unwrap();
        expired.token_received_at = Some(0);
        other_entry.save(&serde_json::to_vec(&expired).unwrap()).unwrap();
        let runtime = connect_with_initialization(Some(saved_path.as_path()), &[], true, storage.clone(), false).await.unwrap();
        let other = connect_with_initialization(Some(other_path.as_path()), &[], true, storage, false).await.unwrap();
        let initializer = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.initialize_servers(&["remote".into()]).await }
        });
        entered_rx.await.unwrap();
        assert_eq!(saved_rx.try_recv().unwrap().as_deref(), Some("Bearer admitted-access"));
        let refreshing = tokio::spawn({
            let other = other.clone();
            async move { other.initialize_servers(&["remote".into()]).await }
        });
        refresh_rx.await.unwrap();
        assert!(requests_rx.try_recv().is_err(), "MCP must wait for the refresh response");
        refreshed_tx.send(()).unwrap();
        refreshing.await.unwrap().unwrap();
        assert!(matches!(other.inner.servers.read().await["remote"].status, ServerStatus::Connected));
        let mut observed = Vec::new();
        while let Ok(authorization) = requests_rx.try_recv() {
            observed.push(authorization);
        }
        assert!(!observed.is_empty());
        assert!(observed.iter().all(|authorization| authorization.as_deref() == Some("Bearer refreshed-access")));
        let persisted: Value = serde_json::from_slice(&other_entry.load().unwrap().unwrap()).unwrap();
        assert_eq!(persisted["token_response"]["access_token"], "refreshed-access");
        assert_eq!(saved_entry.load().unwrap().unwrap().as_slice(), original.as_slice());
        release_tx.send(()).unwrap();
        initializer.await.unwrap().unwrap();
        assert!(matches!(runtime.inner.servers.read().await["remote"].status, ServerStatus::Connected));
        saved_server.abort();
        other_server.abort();
    }).await.unwrap();
}

#[tokio::test]
async fn first_seen_identity_imports_legacy_before_scoped_migration() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (requests_tx, mut requests_rx) = mpsc::unbounded_channel();
        let (base, server) = gated_peer(None, None, vec![], requests_tx).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        std::fs::write(&path, json!({"mcpServers":{
            "a-default":{"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client","scopes":[]}},
            "z-reader":{"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client","scopes":["read"]}}
        }}).to_string()).unwrap();
        let legacy = storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0"));
        let default = storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"));
        let reader = storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[\"read\"]"));
        legacy.save(&saved_token("default-access")).unwrap();
        reader.save(&saved_token("reader-access")).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage, false).await.unwrap();
        runtime.initialize_servers(&["a-default".into(), "z-reader".into()]).await.unwrap();
        for name in ["a-default", "z-reader"] {
            assert!(matches!(runtime.inner.servers.read().await[name].status, ServerStatus::Connected), "{name} did not connect");
        }
        let mut observed = BTreeSet::new();
        while let Ok(authorization) = requests_rx.try_recv() {
            observed.insert(authorization);
        }
        assert_eq!(observed, BTreeSet::from([Some("Bearer default-access".to_owned()), Some("Bearer reader-access".to_owned())]));
        for (entry, expected) in [(default, "default-access"), (reader, "reader-access")] {
            let persisted: Value = serde_json::from_slice(&entry.load().unwrap().unwrap()).unwrap();
            assert_eq!(persisted["token_response"]["access_token"], expected);
        }
        assert!(legacy.load().unwrap().is_none());
        server.abort();
    }).await.unwrap();
}

#[tokio::test]
async fn unrelated_runtime_refresh_finishes_during_additional_alias_discovery() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let (representative_tx, representative_rx) = oneshot::channel();
        let (representative_release_tx, representative_release_rx) = oneshot::channel();
        let (alias_tx, mut alias_rx) = mpsc::unbounded_channel();
        let (base, server) = gated_peer(Some((entered_tx, release_rx)), None,
            vec![((representative_tx, representative_release_rx), 3600, "alias-access")],
            alias_tx).await;
        let (refresh_tx, refresh_rx) = oneshot::channel();
        let (refreshed_tx, refreshed_rx) = oneshot::channel();
        let (other_tx, mut other_rx) = mpsc::unbounded_channel();
        let (other_base, other_server) = gated_peer(None, None,
            vec![((refresh_tx, refreshed_rx), 3600, "other-access")], other_tx).await;
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let path = directory.path().join("aliases.json");
        let other_path = directory.path().join("other.json");
        let config = json!({"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}});
        std::fs::write(&path, json!({"mcpServers":{"alias-a":config,"alias-b":config}}).to_string()).unwrap();
        std::fs::write(&other_path, json!({"mcpServers":{"other":{"url":format!("{other_base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}}}}).to_string()).unwrap();
        for resource in [&base, &other_base] {
            let mut expired: rmcp::transport::auth::StoredCredentials = serde_json::from_slice(&saved_token("expired-access")).unwrap();
            expired.token_received_at = Some(0);
            storage.entry("mcp-oauth", &format!("{resource}/mcp\0kit-client\0\0[]")).save(&serde_json::to_vec(&expired).unwrap()).unwrap();
        }
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage.clone(), false).await.unwrap();
        let other = connect_with_initialization(Some(other_path.as_path()), &[], true, storage.clone(), false).await.unwrap();
        let initializer = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.initialize_servers(&["alias-a".into(), "alias-b".into()]).await }
        });
        entered_rx.await.unwrap();
        assert!(alias_rx.try_recv().is_err(), "alias discovery precedes backend admission");
        let refreshing = tokio::spawn({
            let other = other.clone();
            async move { other.initialize_servers(&["other".into()]).await }
        });
        refresh_rx.await.unwrap();
        refreshed_tx.send(()).unwrap();
        // Completing before releasing discovery proves the shared store is free.
        refreshing.await.unwrap().unwrap();
        assert!(matches!(other.inner.servers.read().await["other"].status, ServerStatus::Connected));
        let mut observed = Vec::new();
        while let Ok(authorization) = other_rx.try_recv() { observed.push(authorization); }
        assert!(!observed.is_empty());
        assert!(observed.iter().all(|authorization| authorization.as_deref() == Some("Bearer other-access")));
        let persisted: Value = serde_json::from_slice(&storage.entry("mcp-oauth", &format!("{other_base}/mcp\0kit-client\0\0[]")).load().unwrap().unwrap()).unwrap();
        assert_eq!(persisted["token_response"]["access_token"], "other-access");
        release_tx.send(()).unwrap();
        representative_rx.await.unwrap();
        representative_release_tx.send(()).unwrap();
        initializer.await.unwrap().unwrap();
        for name in ["alias-a", "alias-b"] {
            assert!(matches!(runtime.inner.servers.read().await[name].status, ServerStatus::Connected));
        }
        let mut observed = Vec::new();
        while let Ok(authorization) = alias_rx.try_recv() { observed.push(authorization); }
        assert!(!observed.is_empty());
        assert!(observed.iter().all(|authorization| authorization.as_deref() == Some("Bearer alias-access")));
        server.abort();
        other_server.abort();
    }).await.unwrap();
}

async fn invalidates_restore_during_alias_discovery(rotate: bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let (requests_tx, mut requests_rx) = mpsc::unbounded_channel();
        let (base, server) =
            gated_peer(Some((entered_tx, release_rx)), None, vec![], requests_tx).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("aliases.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let config =
            json!({"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}});
        std::fs::write(
            &path,
            json!({"mcpServers":{"alias-a":config,"alias-b":config}}).to_string(),
        )
        .unwrap();
        let entry = storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"));
        let mut expired: rmcp::transport::auth::StoredCredentials =
            serde_json::from_slice(&saved_token("expired-access")).unwrap();
        expired.token_received_at = Some(0);
        entry.save(&serde_json::to_vec(&expired).unwrap()).unwrap();
        let runtime =
            connect_with_initialization(Some(path.as_path()), &[], true, storage.clone(), false)
                .await
                .unwrap();
        let other =
            connect_with_initialization(Some(path.as_path()), &[], true, storage.clone(), false)
                .await
                .unwrap();
        let initializer = tokio::spawn({
            let runtime = runtime.clone();
            async move {
                runtime
                    .initialize_servers(&["alias-a".into(), "alias-b".into()])
                    .await
            }
        });
        entered_rx.await.unwrap();
        assert!(
            requests_rx.try_recv().is_err(),
            "mutation must precede backend admission"
        );
        if rotate {
            // Model another credential writer using the actual store transaction.
            let _transaction = storage.lock_refresh().await.unwrap();
            entry.save(&saved_token("rotated-access")).unwrap();
        } else {
            let result = other
                .authorize_action("alias-a", "session".into(), AuthAction::Clear)
                .await
                .unwrap();
            assert_eq!(result["status"], "cleared");
            assert!(entry.load().unwrap().is_none());
        }
        release_tx.send(()).unwrap();
        initializer.await.unwrap().unwrap();
        let mut observed = Vec::new();
        while let Ok(authorization) = requests_rx.try_recv() {
            observed.push(authorization);
        }
        assert!(!observed.is_empty(), "restaged aliases must connect");
        for name in ["alias-a", "alias-b"] {
            assert!(
                matches!(
                    runtime.inner.servers.read().await[name].status,
                    ServerStatus::Connected
                ),
                "restaged {name} did not connect"
            );
        }
        let expected = rotate.then(|| "Bearer rotated-access".to_owned());
        assert!(
            observed
                .iter()
                .all(|authorization| authorization == &expected),
            "stale representative escaped alias discovery fence: {observed:?}"
        );
        if rotate {
            let persisted: Value = serde_json::from_slice(&entry.load().unwrap().unwrap()).unwrap();
            assert_eq!(
                persisted["token_response"]["access_token"],
                "rotated-access"
            );
        } else {
            assert!(
                entry.load().unwrap().is_none(),
                "alias attachment resurrected cleared credentials"
            );
        }
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cross_runtime_clear_invalidates_restore_during_alias_discovery() {
    invalidates_restore_during_alias_discovery(false).await;
}

#[tokio::test]
async fn cross_runtime_rotation_invalidates_restore_during_alias_discovery() {
    invalidates_restore_during_alias_discovery(true).await;
}

#[tokio::test]
async fn alias_discovery_finishes_before_refresh_after_saved_token_expires() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (discovery_tx, discovery_rx) = oneshot::channel();
        let (discovered_tx, discovered_rx) = oneshot::channel();
        let (refresh_tx, mut refresh_rx) = oneshot::channel();
        let (refreshed_tx, refreshed_rx) = oneshot::channel();
        let (late_discovery_tx, late_discovery_rx) = oneshot::channel();
        let (late_release_tx, late_release_rx) = oneshot::channel();
        let (requests_tx, mut requests_rx) = mpsc::unbounded_channel();
        let (base, server) = peer_with_alias_discovery(
            Some((discovery_tx, discovered_rx)), None,
            vec![((refresh_tx, refreshed_rx), 10, "fresh-alias-access")],
            requests_tx, None, Some((late_discovery_tx, late_release_rx)),
        ).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("aliases.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let config = json!({"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}});
        std::fs::write(&path, json!({"mcpServers":{"alias-a":config,"alias-b":config}}).to_string()).unwrap();
        let entry = storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"));
        let token = serde_json::from_value(json!({"access_token":"aging-access","refresh_token":"saved-refresh","token_type":"Bearer","expires_in":3})).unwrap();
        let mut saved = rmcp::transport::auth::StoredCredentials::new("kit-client".into(), Some(token), vec![], None);
        let received_at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
        saved.token_received_at = Some(received_at);
        entry.save(&serde_json::to_vec(&saved).unwrap()).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage, false).await.unwrap();
        let mut initializer = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.initialize_servers(&["alias-a".into(), "alias-b".into()]).await }
        });
        discovery_rx.await.unwrap();
        // Let the actual persisted token expire while metadata is held. This is
        // a credential-lifetime condition, not a discovery performance budget.
        while std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() - received_at < 3 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(refresh_rx.try_recv().is_err(), "refresh must wait for alias discovery");
        assert!(requests_rx.try_recv().is_err(), "expired credentials must not reach MCP");
        discovered_tx.send(()).unwrap();
        refresh_rx.await.unwrap();
        refreshed_tx.send(()).unwrap();
        // The initial gate alone also delays the old representative-first path.
        // Arm a second gate at the real token response to distinguish that path:
        // no metadata discovery may remain after the short-lived token is issued.
        tokio::select! {
            result = &mut initializer => result.unwrap().unwrap(),
            result = late_discovery_rx => {
                result.unwrap();
                late_release_tx.send(()).unwrap();
                server.abort();
                initializer.abort();
                panic!("alias discovery occurred after representative refresh");
            }
        }
        for name in ["alias-a", "alias-b"] {
            assert!(matches!(runtime.inner.servers.read().await[name].status, ServerStatus::Connected), "{name} must connect after delayed discovery");
        }
        let mut observed = Vec::new();
        while let Ok(authorization) = requests_rx.try_recv() { observed.push(authorization); }
        assert!(!observed.is_empty());
        assert!(observed.iter().all(|authorization| authorization.as_deref() == Some("Bearer fresh-alias-access")), "stale token reached MCP: {observed:?}");
        server.abort();
    }).await.unwrap();
}
