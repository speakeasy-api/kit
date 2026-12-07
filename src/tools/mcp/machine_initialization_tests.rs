//! Independent machine acquisitions must not wait for a sibling provider.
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

struct Provider {
    url: String,
    entered: oneshot::Receiver<()>,
    release: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Provider {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Provider {
    async fn gated() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let (entered, observed) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let task = tokio::spawn(async move {
            let (mut connection, _) = listener.accept().await.unwrap();
            // Gate a real machine discovery request at its TLS ClientHello. The
            // production manager uses system trust, with no test CA injection.
            // No certificate bypass or process-global trust mutation is needed:
            // after both acquisitions arrive we deliberately fail transport.
            assert_eq!(connection.read_u8().await.unwrap(), 0x16);
            entered.send(()).unwrap();
            released.await.unwrap();
            connection.shutdown().await.unwrap();
            drop(connection);
            // Discovery may try additional well-known metadata locations.
            loop {
                let (mut connection, _) = listener.accept().await.unwrap();
                connection.shutdown().await.unwrap();
            }
        });
        Self {
            url,
            entered: observed,
            release: Some(release),
            task,
        }
    }
}

#[tokio::test]
async fn independent_machine_acquisitions_start_before_either_provider_releases() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("mcp.json");
        let secret = directory.path().join("client-secret");
        std::fs::write(&secret, "test-secret").unwrap();
        let mut providers = [Provider::gated().await, Provider::gated().await];
        let names = ["first".to_owned(), "second".to_owned()];
        let mut config = serde_json::Map::new();
        for (name, provider) in names.iter().zip(&providers) {
            config.insert(
                name.clone(),
                json!({
                    "url": format!("{}/mcp", provider.url),
                    "auth": {
                        "type": "client_credentials",
                        "client_id": name,
                        "resource": format!("{}/mcp", provider.url),
                        "expected_issuer": provider.url,
                        "method": { "type": "client_secret", "client_secret_file": secret }
                    }
                }),
            );
        }
        std::fs::write(&path, json!({"mcpServers": config}).to_string()).unwrap();
        // Persistent storage makes sure machine records still use the independent
        // partition, rather than the serialized interactive credential fence.
        let storage = CredentialStorage::Filesystem(directory.path().join("credentials"));
        let runtime = connect_with_initialization(Some(&path), &[], true, storage, false)
            .await
            .unwrap();
        let (initialized, ()) = tokio::join!(runtime.initialize_servers(&names), async {
            // Neither provider can finish until both have started acquiring.
            // A serial restore deadlocks here; timeout is only a deadlock guard.
            for provider in &mut providers {
                (&mut provider.entered).await.unwrap();
            }
            for provider in &mut providers {
                provider.release.take().unwrap().send(()).unwrap();
            }
        });
        initialized.unwrap();
        let servers = runtime.inner.servers.read().await;
        for name in &names {
            assert!(matches!(servers[name].status, ServerStatus::Error(_)));
        }
    })
    .await
    .expect("independent machine providers must enter acquisition concurrently");
}

// Populate an actual manager through its credential-store boundary. This models
// a successful domain-stage result, not a replacement implementation of staging.
async fn staged_machine(
    resource: &str,
    token: &str,
    lifetime: u64,
) -> (InitializationRestore, machine::Deadlines) {
    use rmcp::transport::auth::{
        AuthorizationMetadata, CredentialStore, InMemoryCredentialStore, OAuthTokenResponse,
        StoredCredentials,
    };
    let store = InMemoryCredentialStore::new();
    let credentials: OAuthTokenResponse = serde_json::from_value(json!({
        "access_token": token,
        "token_type": "Bearer",
        "expires_in": lifetime,
    }))
    .unwrap();
    store
        .save(StoredCredentials::new(
            "client".into(),
            Some(credentials),
            Vec::new(),
            None,
        ))
        .await
        .unwrap();
    let mut manager = AuthorizationManager::new(resource).await.unwrap();
    let metadata: AuthorizationMetadata = serde_json::from_value(json!({
        "authorization_endpoint": format!("{resource}/authorize"),
        "token_endpoint": format!("{resource}/token"),
    }))
    .unwrap();
    manager.set_metadata(metadata);
    manager.set_credential_store(store);
    assert!(manager.initialize_from_store().await.unwrap());
    let deadline = machine::deadlines(&manager, machine::now()).await.unwrap();
    (Some(Ok(Some((token.into(), manager)))), deadline)
}

async fn machine_runtime(directory: &std::path::Path, resource: &str) -> McpRuntime {
    let secret = directory.join("client-secret");
    std::fs::write(&secret, "test-secret").unwrap();
    let path = directory.join("mcp.json");
    std::fs::write(
        &path,
        json!({"mcpServers": {"expiring": {
            "url": resource,
            "auth": {
                "type": "client_credentials",
                "client_id": "client",
                "resource": resource,
                "expected_issuer": resource,
                "method": {"type": "client_secret", "client_secret_file": secret}
            }
        }}})
        .to_string(),
    )
    .unwrap();
    connect_with_initialization(Some(&path), &[], true, CredentialStorage::Memory, false)
        .await
        .unwrap()
}

#[tokio::test]
async fn expired_staged_machine_reacquisition_failure_preserves_healthy_peer() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let directory = tempfile::tempdir().unwrap();
        let mut provider = Provider::gated().await;
        let runtime = machine_runtime(directory.path(), &provider.url).await;
        let records = runtime
            .inner
            .servers
            .read()
            .await
            .iter()
            .map(|(name, record)| (name.clone(), record.clone()))
            .collect::<Vec<_>>();
        let (expired, expired_deadline) = staged_machine(&provider.url, "old-access", 1).await;
        let (healthy, healthy_deadline) =
            staged_machine("https://healthy.example/mcp", "healthy-access", 3600).await;
        let healthy_expiry = healthy_deadline.expires_at;
        let mut staged = StagedInitialization {
            restores: vec![("expiring".into(), expired), ("healthy".into(), healthy)],
            machine_deadlines: BTreeMap::from([
                ("expiring".into(), expired_deadline),
                ("healthy".into(), healthy_deadline),
            ]),
        };
        // Let a successfully staged short-lived token really age before admission.
        // No fake clock or production instrumentation substitutes for expiry.
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert!(staged.machine_deadlines["expiring"].expires_at <= machine::now());
        let mut retried = BTreeSet::new();
        tokio::join!(
            runtime.restage_expired_machines(&records, &mut staged, &mut retried),
            async {
                (&mut provider.entered).await.unwrap();
                provider.release.take().unwrap().send(()).unwrap();
            }
        );
        assert_eq!(retried, BTreeSet::from(["expiring".to_owned()]));
        assert!(matches!(&staged.restores[0].1, Some(Err(_))));
        assert!(!staged.machine_deadlines.contains_key("expiring"));
        let Some(Ok(Some((token, manager)))) = &staged.restores[1].1 else {
            panic!("a failed sibling reacquisition must retain healthy credentials");
        };
        assert_eq!(token, "healthy-access");
        assert_eq!(manager.get_access_token().await.unwrap(), "healthy-access");
        assert_eq!(
            staged.machine_deadlines["healthy"].expires_at,
            healthy_expiry
        );
        // Failure is settled, not another invitation to reacquire next pass.
        runtime
            .restage_expired_machines(&records, &mut staged, &mut retried)
            .await;
        assert!(matches!(&staged.restores[0].1, Some(Err(_))));
    })
    .await
    .expect("expired machine must reacquire without discarding healthy peers");
}

#[tokio::test]
async fn repeated_machine_expiry_is_terminal_but_refresh_buffer_is_not_expiry() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = machine_runtime(directory.path(), "https://issuer.example").await;
    let (expired, expired_deadline) =
        staged_machine("https://issuer.example", "expired-again", 0).await;
    let (healthy, healthy_deadline) =
        staged_machine("https://healthy.example/mcp", "short-lived", 30).await;
    assert!(healthy_deadline.refresh_at <= machine::now());
    assert!(healthy_deadline.expires_at > machine::now());
    let mut staged = StagedInitialization {
        restores: vec![("expiring".into(), expired), ("healthy".into(), healthy)],
        machine_deadlines: BTreeMap::from([
            ("expiring".into(), expired_deadline),
            ("healthy".into(), healthy_deadline),
        ]),
    };
    // Model the domain state after one successful replacement has itself expired.
    // This checks the retry bound, not successful replacement HTTP issuance.
    let mut retried = BTreeSet::from(["expiring".to_owned()]);
    let records = runtime
        .inner
        .servers
        .read()
        .await
        .iter()
        .map(|(name, record)| (name.clone(), record.clone()))
        .collect::<Vec<_>>();
    tokio::time::timeout(
        Duration::from_secs(2),
        runtime.restage_expired_machines(&records, &mut staged, &mut retried),
    )
    .await
    .expect("already-retried tokens must fail without another network acquisition");
    let Some(Err(error)) = &staged.restores[0].1 else {
        panic!("second expiry must become a per-server error");
    };
    assert!(error.contains("expired repeatedly"));
    assert!(!staged.machine_deadlines.contains_key("expiring"));
    assert!(staged.machine_deadlines.contains_key("healthy"));
    assert_eq!(retried, BTreeSet::from(["expiring".to_owned()]));
    let Some(Ok(Some((token, manager)))) = &staged.restores[1].1 else {
        panic!("buffered refresh deadline must not reject a still-valid token");
    };
    assert_eq!(token, "short-lived");
    let (_, credentials) = manager.get_credentials().await.unwrap();
    assert_eq!(
        serde_json::to_value(credentials.unwrap()).unwrap()["access_token"],
        "short-lived"
    );
}
