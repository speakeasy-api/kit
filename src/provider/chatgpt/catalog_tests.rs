//! Catalog discovery through the real credential store and HTTP boundary.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const WAIT: Duration = Duration::from_secs(5);
const CATALOG: &str =
    r#"{"models":[{"slug":"gpt-5.4","context_window":272000,"visibility":"list"}]}"#;

pub(super) async fn adapter() -> (OpenAiSubscriptionAdapter, TcpListener, tempfile::TempDir) {
    let directory = tempfile::tempdir().unwrap();
    let storage = crate::credentials::CredentialStorage::Filesystem(directory.path().into());
    let record = auth::test_support::token_record("loopback-only", "account", "generation");
    storage
        .entry("openai-subscription", "subscription")
        .save(&serde_json::to_vec(&record).unwrap())
        .unwrap();
    let mut adapter = OpenAiSubscriptionAdapter::new(
        SubscriptionConfig::new("gpt-5.4".into())
            .unwrap()
            .with_credential_storage(storage),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    adapter.catalog_client.endpoint = format!("http://{}/models", listener.local_addr().unwrap());
    (adapter, listener, directory)
}

pub(super) async fn request(listener: &TcpListener) -> TcpStream {
    tokio::time::timeout(WAIT, async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut header = Vec::new();
        while !header.ends_with(b"\r\n\r\n") {
            header.push(stream.read_u8().await.unwrap());
            assert!(header.len() < 8192);
        }
        let header = String::from_utf8(header).unwrap();
        assert!(
            header.starts_with("GET /models?client_version=0.177.1 HTTP/1.1\r\n"),
            "{header}"
        );
        stream
    })
    .await
    .expect("catalog request did not arrive")
}

pub(super) async fn respond(mut stream: TcpStream, status: &str, body: &str) {
    stream
        .write_all(
            format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
}

pub(super) async fn discovered(session: &OpenAiSubscriptionSession) {
    tokio::time::timeout(WAIT, async {
        while !session.context_window.worker.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("discovery did not finish");
    assert_eq!(session.context_window.value.get(), Some(&272_000));
}

pub(in crate::provider) async fn populated_catalog(
    body: &str,
) -> (
    crate::credentials::CredentialStorage,
    SubscriptionModelCatalogCache,
    tempfile::TempDir,
) {
    let (adapter, listener, directory) = adapter().await;
    let (catalog, ()) = tokio::join!(adapter.model_catalog(), async {
        respond(request(&listener).await, "200 OK", body).await;
    });
    catalog.unwrap();
    (
        adapter.config.credential_storage,
        adapter.model_catalog,
        directory,
    )
}

#[tokio::test]
async fn effort_presets_are_ordered_per_model_and_checked_at_session_start() {
    let (mut adapter, listener, _directory) = adapter().await;
    let xhigh = ReasoningEffort::from_id("xhigh").unwrap().unwrap();
    adapter.reasoning_effort = Some(xhigh);
    let (session, ()) = tokio::join!(adapter.start_session(SessionConfig::new("first")), async {
        let stream = request(&listener).await;
        assert_eq!(adapter.model_catalog.efforts("gpt-5.4"), None);
        respond(
            stream,
            "200 OK",
            r#"{"models":[
                {"slug":"gpt-5.4","supported_reasoning_levels":[
                    {"effort":"xhigh"},{"effort":"persistent"},{"effort":"ultra"},
                    {"effort":"default"},{"effort":"bad id"},{"effort":1},
                    {"effort":"low"},{"effort":"xhigh"}]},
                {"slug":"other","supported_reasoning_levels":[]},
                {"slug":"legacy"}
            ]}"#,
        )
        .await;
    });
    drop(session.unwrap());
    assert_eq!(
        adapter.model_catalog.efforts("gpt-5.4"),
        Some(vec![xhigh, ReasoningEffort::Low])
    );
    assert_eq!(adapter.model_catalog.efforts("other"), Some(Vec::new()));
    assert_eq!(adapter.model_catalog.efforts("legacy"), None);
    adapter.reasoning_effort = Some(ReasoningEffort::High);
    assert!(
        adapter
            .start_session(SessionConfig::new("unsupported"))
            .await
            .is_err()
    );

    let record = auth::test_support::token_record("new-token", "new-account", "new-generation");
    adapter
        .config
        .credential_storage
        .entry("openai-subscription", "subscription")
        .save(&serde_json::to_vec(&record).unwrap())
        .unwrap();
    adapter.reasoning_effort = Some(xhigh);
    let (next, ()) = tokio::join!(adapter.start_session(SessionConfig::new("next")), async {
        let stream = request(&listener).await;
        assert_eq!(adapter.model_catalog.efforts("gpt-5.4"), None);
        respond(stream, "200 OK", CATALOG).await;
    });
    assert!(next.is_err());
    assert_eq!(adapter.model_catalog.efforts("gpt-5.4"), None);
    adapter.reasoning_effort = Some(ReasoningEffort::High);
    adapter
        .start_session(SessionConfig::new("fallback"))
        .await
        .unwrap();
}

#[tokio::test]
async fn context_discovery_does_not_block_start_and_retries_failed_http() {
    let (adapter, listener, _directory) = adapter().await;
    // The peer cannot reply until startup returns: the timeout is only a
    // deadlock watchdog, not a wall-clock performance assertion.
    let session = tokio::time::timeout(WAIT, adapter.start_session(SessionConfig::new("session")))
        .await
        .expect("session start waited for catalog HTTP")
        .unwrap();
    let first = request(&listener).await;
    assert!(session.context_window.value.get().is_none());
    respond(first, "503 Service Unavailable", "").await;
    let retry = request(&listener).await;
    assert!(session.context_window.value.get().is_none());
    respond(retry, "200 OK", CATALOG).await;
    discovered(&session).await;
    // The picker and background discovery share the credential-bound result.
    let catalog = adapter.model_catalog().await.unwrap();
    assert_eq!(catalog.context_windows.get("gpt-5.4"), Some(&272_000));
}

#[tokio::test]
async fn context_discovery_cancellation_releases_cache_initialization() {
    let (adapter, listener, _directory) = adapter().await;
    let session = adapter
        .start_session(SessionConfig::new("first"))
        .await
        .unwrap();
    let mut pending = request(&listener).await;
    let worker = session.context_window.worker.abort_handle();
    drop(session);
    tokio::time::timeout(WAIT, async {
        while !worker.is_finished() {
            tokio::task::yield_now().await;
        }
        // The real pending HTTP request is cancelled, not detached.
        let mut byte = [0];
        assert_eq!(pending.read(&mut byte).await.unwrap(), 0);
    })
    .await
    .unwrap();
    let next = adapter
        .start_session(SessionConfig::new("next"))
        .await
        .unwrap();
    let retry = request(&listener).await;
    respond(retry, "200 OK", CATALOG).await;
    discovered(&next).await;
}

#[tokio::test]
async fn context_discovery_stops_when_credentials_change() {
    let (adapter, listener, _directory) = adapter().await;
    let session = adapter
        .start_session(SessionConfig::new("session"))
        .await
        .unwrap();
    let first = request(&listener).await;
    let record = auth::test_support::token_record("new-token", "new-account", "new-generation");
    adapter
        .config
        .credential_storage
        .entry("openai-subscription", "subscription")
        .save(&serde_json::to_vec(&record).unwrap())
        .unwrap();
    respond(first, "503 Service Unavailable", "").await;
    tokio::time::timeout(WAIT, async {
        while !session.context_window.worker.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(session.context_window.value.get().is_none());
    let next = adapter
        .start_session(SessionConfig::new("next"))
        .await
        .unwrap();
    respond(request(&listener).await, "200 OK", CATALOG).await;
    discovered(&next).await;
}

#[tokio::test]
async fn foreground_catalog_lookup_does_not_wait_out_background_discovery() {
    let (adapter, listener, _directory) = adapter().await;
    let session = adapter
        .start_session(SessionConfig::new("session"))
        .await
        .unwrap();
    // Background discovery now owns cache initialization and its request stalls.
    let _stalled = request(&listener).await;
    let started = std::time::Instant::now();
    let lookup = tokio::time::timeout(MODEL_CATALOG_BACKGROUND_TIMEOUT, adapter.model_catalog())
        .await
        .expect("foreground lookup waited for background discovery");
    assert!(lookup.is_err());
    assert!(started.elapsed() < MODEL_CATALOG_AUTH_TIMEOUT * 2);
    drop(session);
}

#[tokio::test]
async fn proxy_catalog_uses_the_sibling_models_url_and_only_the_proxy_token() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!(
        "http://{}/llm/openai/v1/responses",
        listener.local_addr().unwrap()
    );
    // No OpenAI login exists: the proxy holds the accounts.
    let adapter =
        OpenAiSubscriptionAdapter::new(SubscriptionConfig::new("gpt-5.4".into()).unwrap())
            .unwrap()
            .with_proxy(&endpoint, Authentication::bearer("proxy-token"))
            .unwrap();
    let lookup = tokio::spawn({
        let adapter = adapter.clone();
        async move { adapter.model_catalog().await }
    });
    let (mut stream, header) = tokio::time::timeout(WAIT, async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut header = Vec::new();
        while !header.ends_with(b"\r\n\r\n") {
            header.push(stream.read_u8().await.unwrap());
            assert!(header.len() < 8192);
        }
        (
            stream,
            String::from_utf8(header).unwrap().to_ascii_lowercase(),
        )
    })
    .await
    .expect("catalog request did not arrive");
    assert!(
        header.starts_with("get /llm/openai/v1/models?client_version=0.177.1 http/1.1\r\n"),
        "{header}"
    );
    assert!(header.contains("\r\nauthorization: bearer proxy-token\r\n"));
    assert!(!header.contains("chatgpt-account-id"));
    stream
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{CATALOG}",
                CATALOG.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let catalog = lookup.await.unwrap().unwrap();
    assert_eq!(catalog.visible_models(), ["gpt-5.4"]);
    // A session starts without an OpenAI login, bound to the proxy, and
    // reads its capacity from the catalog already fetched.
    let session = adapter
        .start_session(SessionConfig::new("session"))
        .await
        .unwrap();
    discovered(&session).await;
    assert!(session.authentication_binding.ends_with(":proxy"));
    assert!(!session.authentication_binding.contains("llm"));
}

#[test]
fn proxy_endpoint_must_be_a_responses_url() {
    let adapter =
        OpenAiSubscriptionAdapter::new(SubscriptionConfig::new("gpt-5.4".into()).unwrap()).unwrap();
    assert!(
        adapter
            .with_proxy("https://proxy.example/v1/chat", Authentication::bearer("t"))
            .is_err()
    );
}

/// Hands out `refused` first and `fresh` once a request is refused, like a
/// token command after the proxy rejects its token.
struct RotatingToken;

#[async_trait]
impl AuthenticationProvider for RotatingToken {
    async fn authenticate(
        &self,
        previous: Option<&AuthenticationAttempt>,
    ) -> Result<AuthenticationAttempt, HttpError> {
        let token = if previous.is_some() {
            "fresh"
        } else {
            "refused"
        };
        Authentication::bearer(token).authenticate(None).await
    }
}

#[tokio::test]
async fn proxy_catalog_refreshes_a_refused_token_once() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let adapter =
        OpenAiSubscriptionAdapter::new(SubscriptionConfig::new("gpt-5.4".into()).unwrap())
            .unwrap()
            .with_proxy(&endpoint, Authentication::new(RotatingToken))
            .unwrap();
    let lookup = tokio::spawn(async move { adapter.model_catalog().await });
    let mut bearers = Vec::new();
    for response in [
        "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned(),
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{CATALOG}",
            CATALOG.len()
        ),
    ] {
        let (mut stream, header) = tokio::time::timeout(WAIT, async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut header = Vec::new();
            while !header.ends_with(b"\r\n\r\n") {
                header.push(stream.read_u8().await.unwrap());
            }
            (
                stream,
                String::from_utf8(header).unwrap().to_ascii_lowercase(),
            )
        })
        .await
        .expect("catalog request did not arrive");
        bearers.push(
            header
                .lines()
                .find_map(|line| line.strip_prefix("authorization: bearer "))
                .unwrap()
                .to_owned(),
        );
        stream.write_all(response.as_bytes()).await.unwrap();
    }
    let catalog = lookup.await.unwrap().unwrap();
    assert_eq!(catalog.visible_models(), ["gpt-5.4"]);
    assert_eq!(bearers, ["refused", "fresh"]);
}
