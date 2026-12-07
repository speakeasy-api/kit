use super::*;

// The gate is at the real authenticated MCP handshake, after callback token
// storage and epoch admission. Anonymous probes and OAuth discovery stay live.
async fn gated_callback_peer(
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let issuer = base.clone();
    let task = tokio::spawn(async move {
        let mut gate = Some((entered, release));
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
            let (status, body) = if path == "/mcp" && header.starts_with("POST ") {
                let request: Value =
                    serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
                let id = request.get("id");
                let method = request["method"].as_str().unwrap();
                if method == "initialize"
                    && header
                        .to_ascii_lowercase()
                        .contains("authorization: bearer fresh-token")
                {
                    let (entered, release) = gate.take().expect("one authenticated handshake");
                    entered.send(()).unwrap();
                    release.await.unwrap();
                }
                match method {
                    "initialize" => ("200 OK", json!({"jsonrpc":"2.0","id":id,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"callback-peer","version":"1"}}}).to_string()),
                    "tools/list" => ("200 OK", json!({"jsonrpc":"2.0","id":id,"result":{"tools":[]}}).to_string()),
                    _ if id.is_none() => ("202 Accepted", String::new()),
                    _ => ("200 OK", json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"unsupported"}}).to_string()),
                }
            } else if path == "/mcp" {
                ("405 Method Not Allowed", String::new())
            } else if path == "/token" {
                ("200 OK", json!({"access_token":"fresh-token","token_type":"Bearer","expires_in":3600,"refresh_token":"fresh-refresh"}).to_string())
            } else if path.contains("oauth-protected-resource") {
                (
                    "200 OK",
                    json!({"resource":format!("{issuer}/mcp"),"authorization_servers":[issuer]})
                        .to_string(),
                )
            } else {
                ("200 OK", json!({"issuer":issuer,"authorization_endpoint":format!("{issuer}/authorize"),"token_endpoint":format!("{issuer}/token"),"response_types_supported":["code"],"code_challenge_methods_supported":["S256"]}).to_string())
            };
            let _ = stream.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
        }
    });
    (base, task)
}

#[tokio::test]
async fn admitted_callback_handshake_does_not_block_another_runtime_clear() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let (entered, arrival) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let (base, peer) = gated_callback_peer(entered, released).await;
        let path = directory.path().join("mcp.json");
        std::fs::write(&path, json!({"mcpServers":{"remote":{"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}}}}).to_string()).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage.clone(), false).await.unwrap();
        let other = connect_with_initialization(Some(path.as_path()), &[], true, storage.clone(), false).await.unwrap();
        let result = runtime.authorize_action("remote", "session".into(), AuthAction::Reauthenticate).await.unwrap();
        assert_eq!(result["status"], "pending");
        let authorization = url::Url::parse(result["url"].as_str().unwrap()).unwrap();
        let query = authorization.query_pairs().collect::<BTreeMap<_, _>>();
        let mut callback = url::Url::parse(&query["redirect_uri"]).unwrap();
        callback.query_pairs_mut().append_pair("code", "fresh-code").append_pair("state", &query["state"]);
        let flow = runtime.inner.pending.lock().await["remote"].clone();
        let browser = tokio::spawn(async move { reqwest::get(callback).await });
        arrival.await.unwrap();
        let progress = tokio::time::timeout(Duration::from_secs(3), other.authorize_action("remote", "session".into(), AuthAction::Clear)).await;
        // Always release the peer before asserting, including the old behavior's
        // failure path, so the test never strands a handshake on assertion panic.
        release.send(()).unwrap();
        assert_eq!(progress.expect("callback handshake held the store-wide credential transaction").unwrap()["status"], "cleared");
        let _ = browser.await.unwrap();
        while !flow.abort.is_finished() { tokio::task::yield_now().await; }
        assert!(!runtime.inner.pending.lock().await.contains_key("remote"));
        // An already-admitted callback may publish locally after cross-runtime
        // clear, but neither its completion nor validation may resurrect storage.
        assert!(matches!(runtime.inner.servers.read().await["remote"].status, ServerStatus::Connected));
        let config: auth::Config = serde_json::from_value(json!({"type": "oauth", "clientId": "kit-client"})).unwrap();
        assert!(auth::restore(&format!("{base}/mcp"), &config, &storage).await.unwrap().is_none());
        peer.abort();
    }).await.unwrap();
}

#[tokio::test]
async fn callback_rotated_before_admission_retires_pending_without_handshake() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let (entered, mut arrival) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let (base, peer) = gated_callback_peer(entered, released).await;
        let path = directory.path().join("mcp.json");
        std::fs::write(&path, json!({"mcpServers":{"remote":{"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}}}}).to_string()).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage.clone(), false).await.unwrap();
        let result = runtime.authorize_action("remote", "session".into(), AuthAction::Reauthenticate).await.unwrap();
        assert_eq!(result["status"], "pending");
        let authorization = url::Url::parse(result["url"].as_str().unwrap()).unwrap();
        let query = authorization.query_pairs().collect::<BTreeMap<_, _>>();
        let mut callback = url::Url::parse(&query["redirect_uri"]).unwrap();
        callback.query_pairs_mut().append_pair("code", "fresh-code").append_pair("state", &query["state"]);
        let flow = runtime.inner.pending.lock().await["remote"].clone();
        let operation = runtime.operation_gate("remote").await;
        let backend = runtime.inner.manager.lock().await;
        let browser = reqwest::get(callback).await.unwrap();
        assert!(browser.status().is_success());
        // The callback takes its local writer only after finish captures the
        // token. Backend ownership then keeps it strictly before admission.
        while operation.try_read().is_ok() { tokio::task::yield_now().await; }
        let entry = storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"));
        credentials::with_refresh_lock(&storage, async {
            let mut saved: Value = serde_json::from_slice(&entry.load().unwrap().unwrap()).unwrap();
            assert_eq!(saved["token_response"]["access_token"], "fresh-token");
            saved["token_response"]["access_token"] = json!("rotated-token");
            entry.save(&serde_json::to_vec(&saved).unwrap()).unwrap();
        }).await.unwrap();
        drop(backend);
        while !flow.abort.is_finished() { tokio::task::yield_now().await; }
        assert!(!runtime.inner.pending.lock().await.contains_key("remote"));
        assert!(matches!(runtime.inner.servers.read().await["remote"].status, ServerStatus::AuthenticationRequired));
        assert!(arrival.try_recv().is_err(), "stale callback reached the authenticated handshake");
        assert!(runtime.inner.manager.lock().await.connected_server(&McpServerId::new("remote")).is_none());
        let saved: Value = serde_json::from_slice(&entry.load().unwrap().unwrap()).unwrap();
        assert_eq!(saved["token_response"]["access_token"], "rotated-token");
        drop(release);
        peer.abort();
    }).await.unwrap();
}
