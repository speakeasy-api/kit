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
