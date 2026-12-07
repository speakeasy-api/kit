use super::*;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

// The discovery gate is owned by the HTTP task, never by a shared mutex. It
// establishes that restore holds the credential transaction before a second
// runtime attempts a mutation. The backend guard stays local to the test.
async fn peer(
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    requests: mpsc::UnboundedSender<Option<String>>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server_base = base.clone();
    let task = tokio::spawn(async move {
        let mut gate = Some((entered, release));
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
                let id = request.get("id");
                match request["method"].as_str().unwrap() {
                    "initialize" => ("200 OK", json!({"jsonrpc":"2.0","id":id,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"fence-peer","version":"1"}}}).to_string()),
                    "tools/list" => ("200 OK", json!({"jsonrpc":"2.0","id":id,"result":{"tools":[]}}).to_string()),
                    _ if id.is_none() => ("202 Accepted", String::new()),
                    _ => ("200 OK", json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"unsupported"}}).to_string()),
                }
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
        let (base, server) = peer(entered_tx, release_rx, requests_tx).await;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        std::fs::write(&path, json!({"mcpServers":{"remote":{"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}}}}).to_string()).unwrap();
        let entry = storage.entry("mcp-oauth", &format!("{base}/mcp\0kit-client\0\0[]"));
        entry.save(&saved_token("staged-access")).unwrap();
        let runtime = connect_with_initialization(Some(path.as_path()), &[], true, storage.clone(), false).await.unwrap();
        let other = connect_with_initialization(Some(path.as_path()), &[], true, storage, false).await.unwrap();
        let backend = runtime.inner.manager.lock().await;
        let initializer = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.initialize_servers(&["remote".into()]).await }
        });
        entered_rx.await.unwrap();
        // Discovery runs inside staging's transaction. A mutation cannot finish
        // until staging has captured its snapshot and released that transaction.
        let mutation = tokio::spawn(async move {
            if rotate {
                credentials::with_refresh_lock(&other.inner.credential_storage, async {
                    entry.save(&saved_token("rotated-access")).unwrap();
                }).await.unwrap();
            } else {
                let result = other.authorize_action("remote", "session".into(), AuthAction::Clear).await.unwrap();
                assert_eq!(result["status"], "cleared");
                assert!(entry.load().unwrap().is_none());
            }
        });
        release_tx.send(()).unwrap();
        mutation.await.unwrap();
        assert!(requests_rx.try_recv().is_err(), "backend must still be blocked");
        drop(backend);
        initializer.await.unwrap().unwrap();
        let mut observed = Vec::new();
        while let Ok(authorization) = requests_rx.try_recv() {
            observed.push(authorization);
        }
        assert!(!observed.is_empty(), "retry must actually connect to the peer");
        let expected = rotate.then(|| "Bearer rotated-access".to_owned());
        assert!(observed.iter().all(|authorization| authorization == &expected), "staged credential escaped its snapshot fence: {observed:?}");
        assert!(matches!(runtime.inner.servers.read().await["remote"].status, ServerStatus::Connected));
        server.abort();
    }).await.unwrap();
}

#[tokio::test]
async fn cross_runtime_clear_invalidates_restore_waiting_for_backend() {
    invalidates_staged_restore(false).await;
}

#[tokio::test]
async fn cross_runtime_rotation_invalidates_restore_waiting_for_backend() {
    invalidates_staged_restore(true).await;
}
