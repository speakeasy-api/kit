#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]

use super::*;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn credential_presence_respects_legacy_scopes_and_logout_without_migration() {
    let directory = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
    // No server is needed: presence must not perform OAuth discovery.
    let resource = "http://127.0.0.1:1/mcp";
    let default: auth::Config = serde_json::from_value(json!({"type":"oauth"})).unwrap();
    let scoped: auth::Config =
        serde_json::from_value(json!({"type":"oauth","scopes":["read"]})).unwrap();
    let dynamic: auth::Config =
        serde_json::from_value(json!({"type":"oauth","dynamicRegistration":true})).unwrap();
    let legacy = storage.entry("mcp-oauth", &format!("{resource}\0\0"));
    let modern = storage.entry("mcp-oauth", &format!("{resource}\0\0\0[]"));
    let scoped_entry = storage.entry("mcp-oauth", &format!("{resource}\0\0\0[\"read\"]"));
    let dynamic_entry = storage.entry("mcp-oauth", &format!("{resource}\0\0\0[]\0dynamic"));
    assert!(
        !auth::has_restorable_credentials(resource, &default, &storage)
            .await
            .unwrap()
    );
    legacy.save(b"legacy credentials").unwrap();
    assert!(
        auth::has_restorable_credentials(resource, &default, &storage)
            .await
            .unwrap()
    );
    // Migration eligibility deliberately allows scoped default-mode identities.
    assert!(
        auth::has_restorable_credentials(resource, &scoped, &storage)
            .await
            .unwrap()
    );
    assert!(
        !auth::has_restorable_credentials(resource, &dynamic, &storage)
            .await
            .unwrap()
    );
    assert!(modern.load().unwrap().is_none());
    assert!(scoped_entry.load().unwrap().is_none());
    assert_eq!(
        legacy.load().unwrap().unwrap().as_slice(),
        b"legacy credentials"
    );

    let (removed, durable) = auth::clear(resource, &default, &storage).await.unwrap();
    assert!(!removed);
    durable.unwrap();
    assert!(
        !auth::has_restorable_credentials(resource, &default, &storage)
            .await
            .unwrap()
    );
    assert!(
        auth::has_restorable_credentials(resource, &scoped, &storage)
            .await
            .unwrap()
    );
    assert!(legacy.load().unwrap().is_some());
    // A fresh modern login remains eligible even after logout created an epoch.
    modern.save(b"new credentials").unwrap();
    dynamic_entry.save(b"dynamic credentials").unwrap();
    assert!(
        auth::has_restorable_credentials(resource, &default, &storage)
            .await
            .unwrap()
    );
    assert!(
        auth::has_restorable_credentials(resource, &dynamic, &storage)
            .await
            .unwrap()
    );
    legacy.delete().unwrap();
    assert!(
        !auth::has_restorable_credentials(resource, &scoped, &storage)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn restore_admission_rechecks_stale_miss_before_refresh_or_legacy_migration() {
    for legacy_login in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        // Any attempt to restore would require discovery against an unavailable peer.
        let resource = "http://127.0.0.1:1/mcp";
        let config: auth::Config = serde_json::from_value(json!({"type":"oauth"})).unwrap();
        let modern = storage.entry("mcp-oauth", &format!("{resource}\0\0\0[]"));
        let legacy = storage.entry("mcp-oauth", &format!("{resource}\0\0"));
        let hint = auth::has_restorable_credentials(resource, &config, &storage)
            .await
            .unwrap();
        assert!(!hint);
        assert!(matches!(
            auth::restore_prepared(resource, &config, &storage, hint)
                .await
                .unwrap(),
            auth::RestoreAdmission::Restored(None)
        ));

        // Model login winning between the advisory read and authoritative admission
        // using the real store transaction, without a scheduling hook or spy.
        let token = serde_json::from_value(json!({
            "access_token":"expired-access", "refresh_token":"refresh-once",
            "token_type":"Bearer", "expires_in":1
        }))
        .unwrap();
        let mut credentials = rmcp::transport::auth::StoredCredentials::new(
            "kit-client".into(),
            Some(token),
            vec![],
            None,
        );
        credentials.token_received_at = Some(0);
        let bytes = serde_json::to_vec(&credentials).unwrap();
        credentials::with_refresh_lock(&storage, async {
            let entry = if legacy_login { &legacy } else { &modern };
            entry.save(&bytes).unwrap();
        })
        .await
        .unwrap();
        assert!(matches!(
            auth::restore_prepared(resource, &config, &storage, hint)
                .await
                .unwrap(),
            auth::RestoreAdmission::PreparationNeeded
        ));
        let source = if legacy_login { &legacy } else { &modern };
        let other = if legacy_login { &modern } else { &legacy };
        assert_eq!(source.load().unwrap().unwrap().as_slice(), bytes.as_slice());
        assert!(other.load().unwrap().is_none());
    }
}

// Every metadata request waits behind a real HTTP gate, while public MCP
// requests are served concurrently. Empty-store startup must not need that gate.
async fn public_peer_with_gated_metadata() -> (
    String,
    Arc<tokio::sync::Semaphore>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let gate = release.clone();
    let task = tokio::spawn(async move {
        let mut handlers = tokio::task::JoinSet::new();
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let gate = gate.clone();
            handlers.spawn(async move {
                let mut bytes = Vec::new();
                let header_end = loop {
                    let mut buffer = [0; 4096];
                    let count = stream.read(&mut buffer).await.unwrap();
                    if count == 0 { return; }
                    bytes.extend_from_slice(&buffer[..count]);
                    if let Some(index) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                        break index + 4;
                    }
                };
                let header = String::from_utf8_lossy(&bytes[..header_end]).into_owned();
                let length = header.lines().find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length").then(|| value.trim().parse::<usize>().unwrap())
                }).unwrap_or(0);
                while bytes.len() < header_end + length {
                    let mut buffer = [0; 4096];
                    let count = stream.read(&mut buffer).await.unwrap();
                    assert_ne!(count, 0);
                    bytes.extend_from_slice(&buffer[..count]);
                }
                let path = header.split_whitespace().nth(1).unwrap();
                let (status, body) = if path == "/mcp" && header.starts_with("POST ") {
                    assert!(!header.lines().any(|line| line.to_ascii_lowercase().starts_with("authorization:")));
                    let request: Value = serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
                    let id = request.get("id");
                    match request["method"].as_str().unwrap() {
                        "initialize" => ("200 OK", json!({"jsonrpc":"2.0","id":id,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"public-peer","version":"1"}}}).to_string()),
                        "tools/list" => ("200 OK", json!({"jsonrpc":"2.0","id":id,"result":{"tools":[{"name":"public-tool","description":"Public tool","inputSchema":{"type":"object"}}]}}).to_string()),
                        _ if id.is_none() => ("202 Accepted", String::new()),
                        _ => ("200 OK", json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"unsupported"}}).to_string()),
                    }
                } else if path == "/mcp" {
                    ("405 Method Not Allowed", String::new())
                } else {
                    let _permit = gate.acquire().await;
                    ("404 Not Found", String::new())
                };
                let _ = stream.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
            });
        }
    });
    (base, release, task)
}

#[tokio::test]
async fn signed_out_public_aliases_initialize_and_discover_before_oauth_metadata_release() {
    let (base, release, server) = public_peer_with_gated_metadata().await;
    let directory = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
    let path = directory.path().join("mcp.json");
    let alias =
        json!({"url":format!("{base}/mcp"),"auth":{"type":"oauth","clientId":"kit-client"}});
    std::fs::write(
        &path,
        json!({"mcpServers":{"alias-a":alias,"alias-b":alias}}).to_string(),
    )
    .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        // Fresh runtimes exercise both explicit initialization and lazy discovery.
        for discover in [false, true] {
            let runtime = connect_with_initialization(
                Some(path.as_path()),
                &[],
                true,
                storage.clone(),
                false,
            )
            .await
            .unwrap();
            if discover {
                let catalog = runtime.search("public").await.unwrap();
                assert!(catalog.to_string().contains("public-tool"));
            } else {
                runtime
                    .initialize_servers(&["alias-a".into(), "alias-b".into()])
                    .await
                    .unwrap();
            }
            let servers = runtime.inner.servers.read().await;
            for name in ["alias-a", "alias-b"] {
                assert!(
                    matches!(servers[name].status, ServerStatus::Connected),
                    "{name} did not connect anonymously"
                );
            }
        }
    })
    .await;
    release.close();
    server.abort();
    result.expect("public aliases must initialize and discover without waiting for OAuth metadata");
}
