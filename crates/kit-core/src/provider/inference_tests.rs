//! Real TLS exchanges against a scripted localhost authorization server.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]

use super::*;
use crate::request_budget::RequestBudget;
use crate::workload_auth::{Config, Grant};
use agentkit_core::{Item, ItemKind, MetadataMap, SessionId, TurnId};
use agentkit_loop::{ProviderFailureReason, ProviderRetryEvent};
use std::path::PathBuf;
use std::{collections::BTreeMap, sync::Arc};
use tokio::io::AsyncReadExt;
use tokio::{io::AsyncWriteExt, net::TcpListener, sync::mpsc, task::JoinHandle};
use tokio_rustls::{TlsAcceptor, rustls};

const CA: &[u8] = include_bytes!("../../../../fixtures/workload-auth/ca.pem");
const CERT: &[u8] = include_bytes!("../../../../fixtures/workload-auth/server.der");
const KEY: &[u8] = include_bytes!("../../../../fixtures/workload-auth/server-key.der");
const ASSERTION: &str = "private-header.private-payload.private-signature";

struct Reply {
    body_delay: Duration,
    status: u16,
    body: String,
    content_type: &'static str,
    challenge: Option<&'static str>,
}
impl Reply {
    fn json(body: serde_json::Value) -> Self {
        Self {
            status: 200,
            challenge: None,
            body_delay: Duration::ZERO,
            content_type: "application/json",
            body: body.to_string(),
        }
    }
    fn token(value: &str, expiry: u64) -> Self {
        Self::json(serde_json::json!({
            "access_token": value, "token_type": "Bearer", "expires_in": expiry,
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
            "refresh_token": "ignored-refresh-secret"
        }))
    }
    fn status(status: u16) -> Self {
        Self {
            status,
            challenge: None,
            body_delay: Duration::ZERO,
            content_type: "application/json",
            body: format!("server echoed {ASSERTION} access-secret"),
        }
    }
}

#[derive(Debug)]
struct Request {
    method: String,
    path: String,
    headers: String,
    body: String,
}
impl Request {
    fn form(&self) -> BTreeMap<String, String> {
        url::form_urlencoded::parse(self.body.as_bytes())
            .into_owned()
            .collect()
    }
}

struct Server {
    origin: String,
    client_timeout: Duration,
    replies: mpsc::UnboundedSender<(Duration, Reply)>,
    requests: mpsc::UnboundedReceiver<Request>,
    task: JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Server {
    async fn start() -> Self {
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![rustls::pki_types::CertificateDer::from(CERT.to_vec())],
                rustls::pki_types::PrivatePkcs8KeyDer::from(KEY.to_vec()).into(),
            )
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("https://{}", listener.local_addr().unwrap());
        let (replies, mut responses) = mpsc::unbounded_channel::<(Duration, Reply)>();
        let (records, requests) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let mut stream = acceptor.accept(socket).await.unwrap();
                let mut data = Vec::new();
                let (header_end, length) = loop {
                    let mut chunk = [0; 4096];
                    let n = stream.read(&mut chunk).await.unwrap();
                    assert!(n > 0, "request ended before headers");
                    data.extend_from_slice(&chunk[..n]);
                    assert!(data.len() < 32768);
                    if let Some(end) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                        let headers = std::str::from_utf8(&data[..end]).unwrap();
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                let (key, value) = line.split_once(':')?;
                                key.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().unwrap())
                            })
                            .unwrap_or(0);
                        break (end + 4, length);
                    }
                };
                while data.len() < header_end + length {
                    let mut chunk = [0; 4096];
                    let n = stream.read(&mut chunk).await.unwrap();
                    assert!(n > 0);
                    data.extend_from_slice(&chunk[..n]);
                }
                let headers = String::from_utf8(data[..header_end].to_vec()).unwrap();
                let mut line = headers.lines().next().unwrap().split_whitespace();
                let request = Request {
                    method: line.next().unwrap().into(),
                    path: line.next().unwrap().into(),
                    body: String::from_utf8(data[header_end..header_end + length].to_vec())
                        .unwrap(),
                    headers,
                };
                records.send(request).unwrap();
                // Do not block waiting for a scripted response.
                let (delay, reply) = responses
                    .try_recv()
                    .unwrap_or_else(|_| (Duration::ZERO, Reply::status(400)));
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                let challenge = reply
                    .challenge
                    .map(|value| format!("WWW-Authenticate: {value}\r\n"))
                    .unwrap_or_default();
                let response = format!(
                    "HTTP/1.1 {} Test\r\n{challenge}Content-Type: {}\r\nLocation: /redirect-target\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    reply.status,
                    reply.content_type,
                    reply.body.len(),
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                if !reply.body_delay.is_zero() {
                    stream.flush().await.unwrap();
                    tokio::time::sleep(reply.body_delay).await;
                }
                stream.write_all(reply.body.as_bytes()).await.unwrap();
                let _ = stream.shutdown().await;
            }
        });
        Self {
            origin,
            client_timeout: Duration::from_secs(5),
            replies,
            requests,
            task,
        }
    }
    fn enqueue(&self, reply: Reply) {
        self.replies.send((Duration::ZERO, reply)).unwrap();
    }
    fn discovery(&self) {
        self.enqueue(Reply::json(serde_json::json!({
            "issuer": format!("{}/tenant", self.origin),
            "token_endpoint": format!("{}/token", self.origin)
        })));
    }
    fn exchange(&self, token: &str, expiry: u64) {
        self.discovery();
        self.enqueue(Reply::token(token, expiry));
    }
    fn client(&self) -> reqwest::Client {
        reqwest::Client::builder()
            .tls_certs_only([reqwest::Certificate::from_pem(CA).unwrap()])
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .timeout(self.client_timeout)
            .build()
            .unwrap()
    }
    fn adapter(
        &self,
        path: PathBuf,
        resource: &str,
        name: ProviderKind,
        streaming: bool,
    ) -> KitAdapter {
        self.adapter_with_budget(path, resource, name, streaming, RequestBudget::default())
    }
    fn adapter_with_budget(
        &self,
        path: PathBuf,
        resource: &str,
        name: ProviderKind,
        streaming: bool,
        budget: RequestBudget,
    ) -> KitAdapter {
        let authentication = crate::provider::inference::test_support::authentication(
            Config {
                token_file: path,
                expected_issuer: format!("{}/tenant", self.origin),
                token_endpoint: format!("{}/token", self.origin),
                resource: resource.into(),
                grant: Grant::TokenExchange,
                ..Default::default()
            },
            self.client(),
        )
        .unwrap();
        let config = OpenRouterConfig::new(authentication, "test-model")
            .with_base_url(format!("{}/chat/completions", self.origin))
            .with_streaming(streaming);
        KitAdapter::Speakeasy(Box::new(SpeakeasyKitAdapter {
            provider: SpeakeasyProvider {
                openrouter: OpenRouterProvider::from(config),
                // Deliberately populate legacy values: federation must ignore them.
                api_key: "legacy-key-secret".into(),
                project: "legacy-project-secret".into(),
                chat_id: Some("legacy-chat-secret".into()),
                federation: true,
                name,
            },
            client: crate::provider::inference::workload_client(self.client(), budget),
        }))
    }
    fn drain(&mut self) -> Vec<Request> {
        let mut requests = Vec::new();
        while let Ok(request) = self.requests.try_recv() {
            requests.push(request);
        }
        requests
    }
}

fn source() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("assertion");
    std::fs::write(&path, format!("{ASSERTION}\n")).unwrap();
    (dir, path)
}

fn completion(streaming: bool) -> Reply {
    if streaming {
        Reply {
            status: 200,
            challenge: None,
            body_delay: Duration::ZERO,
            content_type: "text/event-stream",
            body: concat!(
                "data: {\"id\":\"test\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"test-model\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":null}]}\n\n",
                "data: {\"id\":\"test\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"test-model\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            ).into(),
        }
    } else {
        Reply::json(serde_json::json!({
            "id": "test", "object": "chat.completion", "created": 1,
            "model": "test-model",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}]
        }))
    }
}

async fn run_turn(adapter: &KitAdapter) -> Result<Vec<ModelTurnEvent>, LoopError> {
    let session = adapter
        .start_session(SessionConfig::new("federation-contract"))
        .await?;
    run_session(session).await
}

fn request() -> TurnRequest {
    TurnRequest {
        session_id: SessionId::new("federation-contract"),
        turn_id: TurnId::new("turn"),
        transcript: vec![Arc::new(Item::text(ItemKind::User, "hello"))],
        available_tools: Arc::default(),
        cache: None,
        metadata: MetadataMap::new(),
    }
}

async fn run_session(mut session: KitSession) -> Result<Vec<ModelTurnEvent>, LoopError> {
    let mut turn = session.begin_turn(request(), None).await?;
    let mut events = Vec::new();
    while let Some(event) = turn.next_event(None).await? {
        events.push(event);
    }
    Ok(events)
}

fn assert_exchange(request: &Request, resource: &str) {
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/token");
    let form = request.form();
    assert_eq!(
        form,
        BTreeMap::from([
            (
                "grant_type".into(),
                "urn:ietf:params:oauth:grant-type:token-exchange".into()
            ),
            ("subject_token".into(), ASSERTION.into()),
            (
                "subject_token_type".into(),
                "urn:ietf:params:oauth:token-type:jwt".into()
            ),
            (
                "requested_token_type".into(),
                "urn:ietf:params:oauth:token-type:access_token".into()
            ),
            ("resource".into(), resource.into()),
        ])
    );
    let headers = request.headers.to_ascii_lowercase();
    assert!(headers.contains("application/x-www-form-urlencoded"));
    assert!(!headers.contains("authorization:"));
}

fn assert_inference(request: &Request, token: &str, streaming: bool) {
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/chat/completions");
    let headers = request.headers.to_ascii_lowercase();
    assert_eq!(
        headers
            .lines()
            .filter(|line| line.starts_with("user-agent:"))
            .count(),
        1
    );
    assert!(headers.contains(&format!("authorization: bearer {token}\r\n")));
    for forbidden in [
        "gram-key:",
        "gram-project:",
        "gram-chat-id:",
        "legacy-",
        ASSERTION,
    ] {
        assert!(
            !headers.contains(forbidden),
            "unexpected header: {forbidden}"
        );
    }
    let body: Value = serde_json::from_str(&request.body).unwrap();
    assert_eq!(body["model"], "test-model");
    assert_eq!(body["messages"][0]["content"], "hello");
    assert_eq!(
        body.get("stream").and_then(Value::as_bool).unwrap_or(false),
        streaming
    );
    assert!(!request.body.contains(ASSERTION));
    assert!(!request.body.contains(token));
}

#[tokio::test]
async fn api_key_stream_reopen_retries_rejections_with_same_body() {
    let mut server = Server::start().await;
    let config = OpenRouterConfig::new("test-key", "test-model")
        .with_base_url(format!("{}/chat/completions", server.origin))
        .with_streaming(true);
    let adapter = CompletionsAdapter::with_client(
        OpenRouterProvider::from(config),
        RequestBudget::default().inference_client(server.client()),
    )
    .with_resilience(RequestBudget::default().resilience());
    let inner = adapter
        .start_session(SessionConfig::new("federation-contract"))
        .await
        .unwrap();
    server.enqueue(Reply {
        status: 200,
        challenge: None,
        body_delay: Duration::ZERO,
        content_type: "text/event-stream",
        body: String::new(),
    });
    server.enqueue(Reply::status(530));
    server.enqueue(Reply::status(401));
    server.enqueue(completion(true));
    let session = KitSession::OpenRouter(OpenRouterKitSession {
        inner,
        context_window: None,
        system_prompt_cache: crate::provider::adapter::SystemPromptProjectionCache::default(),
    });
    let events = tokio::time::timeout(Duration::from_secs(5), run_session(session))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(events.last(), Some(ModelTurnEvent::Finished(_))));
    let requests = server.drain();
    assert_eq!(requests.len(), 4);
    assert!(requests.iter().all(|r| r.body == requests[0].body));
}

#[tokio::test]
async fn federation_completion_stream_and_nonstream_use_exchanged_bearer_only() {
    for name in [ProviderKind::Speakeasy, ProviderKind::OpenRouter] {
        for streaming in [false, true] {
            let mut server = Server::start().await;
            let (_dir, path) = source();
            let resource = "https://inference.example/resource";
            let adapter = server.adapter(path, resource, name, streaming);
            server.exchange("inference-secret", 3600);
            server.enqueue(completion(streaming));
            let events = run_turn(&adapter).await.unwrap();
            assert!(
                events
                    .iter()
                    .any(|event| matches!(event, ModelTurnEvent::Finished(_)))
            );
            let requests = server.drain();
            assert_eq!(requests.len(), 3);
            assert_eq!(requests[0].method, "GET");
            assert_exchange(&requests[1], resource);
            assert_inference(&requests[2], "inference-secret", streaming);
            assert_eq!(
                requests[2]
                    .headers
                    .to_ascii_lowercase()
                    .contains("x-gram-source: kit"),
                name == ProviderKind::Speakeasy
            );
        }
    }
}

#[tokio::test]
async fn finite_federation_budget_retries_unclassified_rejections() {
    for streaming in [false, true] {
        for rejection in [400, 402, 403].map(Reply::status) {
            let budget = RequestBudget::try_from(60).unwrap();
            let mut server = Server::start().await;
            let (_dir, path) = source();
            let adapter = server.adapter_with_budget(
                path,
                "https://inference.example/resource",
                ProviderKind::OpenRouter,
                streaming,
                budget,
            );
            let status = rejection.status;
            server.exchange("access-secret", 3600);
            server.enqueue(rejection);
            server.enqueue(completion(streaming));
            let (session, retries) = federation_session(adapter, budget.resilience()).await;
            let events = run_session(session).await.unwrap();
            assert!(!format!("{events:?}").contains("access-secret"));
            let retries = serde_json::to_string(&*retries.lock().unwrap()).unwrap();
            assert!(retries.contains(&status.to_string()), "{retries}");
            assert!(!retries.contains("access-secret"));
            let requests = server.drain();
            assert_eq!(requests.len(), 4, "HTTP {status}");
            for request in &requests[2..] {
                assert_inference(request, "access-secret", streaming);
                assert_eq!(request.body, requests[2].body);
            }
        }
    }
}

#[tokio::test]
async fn exhausted_federation_budget_reports_the_final_rejection_without_leaking() {
    use agentkit_loop::UpstreamErrorKind;
    for (streaming, quota) in [(false, false), (true, false), (true, true)] {
        // Jitter picks any delay up to the cap, so make one within the budget
        // practically impossible.
        let resilience = agentkit_http::ResilienceConfig {
            retry_budget: Duration::from_secs(1),
            initial_backoff: Duration::from_secs(u32::MAX as u64),
            max_backoff: Duration::from_secs(u32::MAX as u64),
            ..RequestBudget::default().resilience()
        };
        let mut server = Server::start().await;
        let (_dir, path) = source();
        let adapter = server.adapter(
            path,
            "https://inference.example/resource",
            ProviderKind::Speakeasy,
            streaming,
        );
        server.exchange("access-secret", 3600);
        let (status, code) = if quota {
            let raw = r#"{"error":{"code":"insufficient_quota","message":"access-secret"}}"#;
            server.enqueue(Reply {
                status: 429,
                ..Reply::json(serde_json::json!({"error":{"code":429,"metadata":{"raw":raw}}}))
            });
            (429, UpstreamErrorKind::InsufficientQuota)
        } else {
            server.enqueue(Reply::status(400));
            (400, UpstreamErrorKind::Unknown)
        };
        let (session, retries) = federation_session(adapter, resilience).await;
        let error = match run_session(session).await {
            Ok(_) => panic!("a rejection beyond the budget unexpectedly succeeded"),
            Err(error) => error,
        };
        let failure = error.provider_failure().unwrap();
        assert_eq!(
            failure.reason,
            if quota {
                ProviderFailureReason::Stopped(
                    agentkit_loop::inference::StopReason::QuotaUnavailable,
                )
            } else {
                ProviderFailureReason::RetryBudget
            }
        );
        assert_eq!(failure.upstream.http_status, Some(status));
        assert_eq!(failure.upstream.code, code);
        let retries = serde_json::to_string(&*retries.lock().unwrap()).unwrap();
        for reported in [format!("{error:?} {error}"), retries] {
            for secret in [
                ASSERTION,
                "access-secret",
                "server echoed",
                "legacy-key-secret",
            ] {
                assert!(!reported.contains(secret), "credential leaked in refusal");
            }
        }
        assert_eq!(server.drain().len(), 3);
    }
}

#[tokio::test]
async fn explicit_single_attempt_federation_refusals_are_redacted() {
    for streaming in [false, true] {
        for status in [400, 401, 402, 403] {
            let mut server = Server::start().await;
            let (_dir, path) = source();
            let adapter = server.adapter_with_budget(
                path,
                "https://inference.example/resource",
                ProviderKind::Speakeasy,
                streaming,
                RequestBudget::try_from(60).unwrap(),
            );
            server.exchange("access-secret", 3600);
            server.enqueue(Reply::status(status));
            let (session, _) =
                federation_session(adapter, agentkit_http::ResilienceConfig::no_retries()).await;
            let error = run_session(session).await.unwrap_err();
            assert_eq!(
                error.provider_failure().unwrap().upstream.http_status,
                Some(status)
            );
            let error = format!("{error:?}");
            for secret in [
                ASSERTION,
                "access-secret",
                "server echoed",
                "legacy-key-secret",
            ] {
                assert!(!error.contains(secret), "credential leaked in refusal");
            }
            let requests = server.drain();
            assert_eq!(
                requests.len(),
                3,
                "HTTP {status} must not replay inference or exchange"
            );
            assert_inference(&requests[2], "access-secret", streaming);
        }
    }
}

#[tokio::test]
async fn federation_providers_keep_independent_tokens_and_cached_grants() {
    let mut server = Server::start().await;
    let (_dir, path) = source();
    let first = server.adapter(
        path.clone(),
        "https://inference.example/first",
        ProviderKind::Speakeasy,
        false,
    );
    let second = server.adapter(
        path,
        "https://inference.example/second",
        ProviderKind::OpenRouter,
        false,
    );
    for (adapter, token, resource) in [
        (&first, "first-secret", "https://inference.example/first"),
        (&second, "second-secret", "https://inference.example/second"),
    ] {
        server.exchange(token, 3600);
        server.enqueue(completion(false));
        run_turn(adapter).await.unwrap();
        let requests = server.drain();
        assert_eq!(requests.len(), 3);
        assert_exchange(&requests[1], resource);
        assert_inference(&requests[2], token, false);
    }
    for (adapter, token) in [(&first, "first-secret"), (&second, "second-secret")] {
        server.enqueue(completion(false));
        run_turn(adapter).await.unwrap();
        let requests = server.drain();
        assert_eq!(
            requests.len(),
            1,
            "provider must reuse only its own cached grant"
        );
        assert_inference(&requests[0], token, false);
    }
}

/// Federation over a retry policy the public request budget cannot express.
async fn federation_session(
    adapter: KitAdapter,
    resilience: agentkit_http::ResilienceConfig,
) -> (KitSession, Arc<std::sync::Mutex<Vec<ProviderRetryEvent>>>) {
    let KitAdapter::Speakeasy(adapter) = adapter else {
        panic!("expected a workload adapter")
    };
    let inner = CompletionsAdapter::with_client(adapter.provider, adapter.client)
        .with_resilience(resilience)
        .start_session(SessionConfig::new("federation-contract"))
        .await
        .unwrap();
    let mut session = KitSession::Speakeasy(SpeakeasyKitSession {
        inner,
        context_window: None,
        federation: true,
        system_prompt_cache: crate::provider::adapter::SystemPromptProjectionCache::default(),
    });
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = events.clone();
    session.set_retry_observer(Some(Arc::new(move |event| {
        captured.lock().unwrap().push(event);
    })));
    (session, events)
}

#[tokio::test]
async fn federation_success_status_error_frames_are_redacted() {
    for (streaming, body) in [
        (
            true,
            "event: error\ndata: access-secret private-header.private-payload.private-signature\n\n",
        ),
        (
            true,
            "data: {\"error\":{\"message\":\"access-secret\"}}\n\n",
        ),
        (
            true,
            "event: error\ndata: {\"message\":\"access-secret\"}\n\n",
        ),
        (false, "{\"error\":{\"message\":\"access-secret\"}}"),
        (false, "access-secret malformed response"),
    ] {
        let mut server = Server::start().await;
        let (_dir, path) = source();
        let adapter = server.adapter(
            path,
            "https://inference.example/resource",
            ProviderKind::OpenRouter,
            streaming,
        );
        // The default policy would retry these failures until cancelled.
        let (session, events) = federation_session(
            adapter,
            agentkit_http::ResilienceConfig {
                max_retries: 1,
                initial_backoff: Duration::ZERO,
                ..RequestBudget::default().resilience()
            },
        )
        .await;
        server.exchange("access-secret", 3600);
        let sends = 2;
        for _ in 0..sends {
            server.enqueue(Reply {
                status: 200,
                challenge: None,
                body_delay: Duration::ZERO,
                content_type: if streaming {
                    "text/event-stream"
                } else {
                    "application/json"
                },
                body: body.into(),
            });
        }
        let error = match run_session(session).await {
            Ok(_) => panic!("error frame unexpectedly succeeded"),
            Err(error) => error,
        };
        assert!(
            error.provider_failure().is_some_and(|failure| {
                failure.reason == ProviderFailureReason::RetryExhausted
                    && matches!(
                        failure.last_attempt_reason,
                        Some(
                            ProviderFailureReason::ResponseFailed | ProviderFailureReason::Protocol
                        )
                    )
            }) || error
                .to_string()
                .contains("workload inference response failed"),
            "{error:?}"
        );
        let events = events.lock().unwrap();
        let (last, scheduled) = events.split_last().unwrap();
        assert!(matches!(last, ProviderRetryEvent::Stopped(_)), "{last:?}");
        assert_eq!(scheduled.len(), sends - 1);
        for reported in [
            format!("{error:?} {error}"),
            serde_json::to_string(&*events).unwrap(),
        ] {
            assert!(!reported.contains("access-secret"), "{reported}");
            assert!(!reported.contains(ASSERTION), "{reported}");
        }
        assert_eq!(server.drain().len(), 2 + sends);
    }
}

#[tokio::test]
async fn unbounded_federation_retries_are_visible_spaced_and_cancellable() {
    let mut server = Server::start().await;
    let (_dir, path) = source();
    let adapter = server.adapter(
        path,
        "https://inference.example/resource",
        ProviderKind::OpenRouter,
        true,
    );
    let policy = RequestBudget::default().resilience();
    assert!(policy.is_unbounded());
    let (initial, longest) = (policy.initial_backoff, policy.max_backoff);
    let (mut session, _) = federation_session(adapter, policy).await;
    let controller = agentkit_core::CancellationController::new();
    let cancellation = controller.handle().checkpoint();
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = events.clone();
    session.set_retry_observer(Some(Arc::new(move |event| {
        let mut events = captured.lock().unwrap();
        events.push(event);
        if events.len() == 3 {
            controller.interrupt();
        }
    })));
    server.exchange("access-secret", 3600);
    // Once this reply is used, the server refuses every request with HTTP 400.
    server.enqueue(Reply {
        content_type: "text/event-stream",
        ..Reply::json(serde_json::json!(null))
    });
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        let mut turn = session.begin_turn(request(), Some(&cancellation)).await?;
        while turn.next_event(Some(&cancellation)).await?.is_some() {}
        Ok::<_, LoopError>(())
    })
    .await
    .expect("cancellation did not stop the retries");
    assert!(matches!(result, Err(LoopError::Cancelled)), "{result:?}");

    let events = events.lock().unwrap();
    let (last, scheduled) = events.split_last().unwrap();
    assert!(
        matches!(last, ProviderRetryEvent::Stopped(failure)
            if failure.reason == ProviderFailureReason::Cancelled),
        "{last:?}"
    );
    assert_eq!(scheduled.len(), 3);
    for event in scheduled {
        let ProviderRetryEvent::Scheduled(progress) = event else {
            panic!("unexpected event: {event:?}")
        };
        let retry = u32::try_from(progress.accounting.attempts).unwrap();
        let ceiling = initial
            .saturating_mul(1 << (retry - 1).min(16))
            .min(longest);
        assert!(progress.next_delay <= ceiling, "{progress:?}");
    }
    // Quick retries are throttled in the notices, never in the send count.
    assert!(server.drain().len() >= 2 + scheduled.len());
}

#[tokio::test]
async fn federation_speakeasy_explicit_jwt_bearer_contract_and_no_auth_replay() {
    let mut server = Server::start().await;
    let (_dir, path) = source();
    let authentication = crate::provider::inference::test_support::authentication(
        Config {
            token_file: path,
            token_endpoint: format!("{}/token", server.origin),
            endpoint_mode: crate::workload_auth::EndpointMode::Explicit,
            resource: "urn:speakeasy:inference".into(),
            extensions: BTreeMap::from([(
                "project_id".into(),
                "00000000-0000-0000-0000-000000000001".into(),
            )]),
            ..Default::default()
        },
        server.client(),
    )
    .unwrap();
    let previous = agentkit_http::Authentication::bearer("old-secret")
        .authenticate(None)
        .await
        .unwrap();
    let error = authentication
        .authenticate(Some(&previous))
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("not replayed"));
    assert!(!error.contains("old-secret"));
    assert!(server.drain().is_empty());
    let config = OpenRouterConfig::new(authentication, "test-model")
        .with_base_url(format!("{}/chat/completions", server.origin))
        .with_streaming(false);
    let adapter = KitAdapter::Speakeasy(Box::new(SpeakeasyKitAdapter {
        provider: SpeakeasyProvider {
            openrouter: OpenRouterProvider::from(config),
            api_key: String::new(),
            project: String::new(),
            chat_id: None,
            federation: true,
            name: ProviderKind::Speakeasy,
        },
        client: crate::provider::inference::workload_client(
            server.client(),
            RequestBudget::default(),
        ),
    }));
    server.enqueue(Reply::json(serde_json::json!({
        "access_token": "speakeasy-secret", "token_type": "Bearer",
        "expires_in": 900, "authorization_expires_in": 900
    })));
    server.enqueue(completion(false));
    run_turn(&adapter).await.unwrap();
    let requests = server.drain();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0].form(),
        BTreeMap::from([
            (
                "grant_type".into(),
                "urn:ietf:params:oauth:grant-type:jwt-bearer".into()
            ),
            ("assertion".into(), ASSERTION.into()),
            ("resource".into(), "urn:speakeasy:inference".into()),
            (
                "project_id".into(),
                "00000000-0000-0000-0000-000000000001".into()
            ),
        ])
    );
    assert_inference(&requests[1], "speakeasy-secret", false);
}

fn workload_config(endpoint: &str) -> crate::provider::inference::Config {
    crate::provider::inference::Config {
        endpoint: endpoint.into(),
        token_command: None,
        workload: Some(Config {
            token_file: PathBuf::from("/missing/projected-assertion"),
            token_endpoint: "https://issuer.example/token".into(),
            endpoint_mode: crate::workload_auth::EndpointMode::Explicit,
            resource: "urn:speakeasy:inference".into(),
            ..Default::default()
        }),
    }
}

fn proxy_config(endpoint: &str) -> crate::provider::inference::Config {
    crate::provider::inference::Config {
        endpoint: endpoint.into(),
        workload: None,
        token_command: Some(vec!["proxy-cli".into(), "token".into()]),
    }
}

#[test]
fn subscription_proxy_configuration_is_validated_and_provider_scoped() {
    use crate::provider::inference::Instances;
    let proxy = "https://proxy.example/llm/openai/v1/responses";
    let instances = Instances::new(BTreeMap::from([(
        "openai-subscription".into(),
        proxy_config(proxy),
    )]))
    .unwrap();
    assert!(instances.get(ProviderKind::OpenAiSubscription).is_some());
    assert!(instances.get(ProviderKind::OpenRouter).is_none());
    let adapter = SelectableAdapter::new(ProviderKind::OpenAiSubscription, "gpt-5.4")
        .unwrap()
        .with_inference(instances);
    assert_eq!(
        adapter.catalog_providers().first(),
        Some(&ProviderKind::OpenAiSubscription)
    );
    let refused = [
        // Not a Responses URL, so there is no sibling model catalog.
        (
            "openai-subscription",
            proxy_config("https://proxy.example/v1/chat"),
        ),
        (
            "openai-subscription",
            proxy_config("http://proxy.example/v1/responses"),
        ),
        // A token command only stands in for a subscription login.
        ("speakeasy", proxy_config(proxy)),
        // A subscription proxy needs the command, not a workload exchange.
        ("openai-subscription", workload_config(proxy)),
        (
            "openai-subscription",
            crate::provider::inference::Config {
                token_command: Some(Vec::new()),
                ..proxy_config(proxy)
            },
        ),
    ];
    for (name, config) in refused {
        assert!(Instances::new(BTreeMap::from([(name.into(), config)])).is_err());
    }
}

#[test]
fn subscription_proxy_endpoint_is_stored_in_parsed_form() {
    use crate::provider::inference::Instances;
    // Parsing drops the trailing space; the stored endpoint must too, or
    // the sibling model catalog URL cannot be derived from it.
    let instances = Instances::new(BTreeMap::from([(
        "openai-subscription".into(),
        proxy_config("https://proxy.example/v1/responses "),
    )]))
    .unwrap();
    let proxy = instances.get(ProviderKind::OpenAiSubscription).unwrap();
    assert_eq!(proxy.endpoint, "https://proxy.example/v1/responses");
}

#[test]
fn federation_configuration_is_validated_redacted_and_provider_scoped() {
    use crate::provider::inference::Instances;
    for endpoint in [
        "http://inference.example/chat/completions",
        "https://secret@inference.example/chat/completions",
        "https://inference.example/chat/completions?token=secret",
        "https://inference.example/chat/completions#secret",
    ] {
        let error = Instances::new(BTreeMap::from([(
            "speakeasy".into(),
            workload_config(endpoint),
        )]))
        .err()
        .unwrap();
        assert!(!error.contains("secret"));
    }
    assert!(
        Instances::new(BTreeMap::from([(
            "anthropic".into(),
            workload_config("https://inference.example")
        )]))
        .is_err()
    );
    let config = workload_config("https://inference.example/chat/completions");
    let debug = format!("{config:?}");
    assert!(!debug.contains("inference.example"));
    assert!(!debug.contains("projected-assertion"));
    let instances = Instances::new(BTreeMap::from([("speakeasy".into(), config)])).unwrap();
    assert!(instances.get(ProviderKind::OpenRouter).is_none());
    assert!(instances.get(ProviderKind::Speakeasy).is_some());
    let adapter = SelectableAdapter::new(ProviderKind::Speakeasy, "test-model")
        .unwrap()
        .with_inference(instances);
    assert!(
        adapter
            .catalog_providers()
            .contains(&ProviderKind::Speakeasy)
    );
    adapter
        .select(ModelSelection::new(
            ProviderKind::Speakeasy,
            "another-model",
        ))
        .unwrap();
    adapter
        .select_reasoning_effort(Some(ReasoningEffort::Low))
        .unwrap();
}

#[tokio::test]
async fn federation_missing_assertion_fails_without_legacy_credentials() {
    let instances = crate::provider::inference::Instances::new(BTreeMap::from([(
        "speakeasy".into(),
        workload_config("https://inference.example/chat/completions"),
    )]))
    .unwrap();
    let adapter = KitAdapter::new_with_inference(
        ProviderKind::Speakeasy,
        "test-model".into(),
        Default::default(),
        None,
        None,
        Default::default(),
        Default::default(),
        Default::default(),
        &instances,
        None,
    )
    .unwrap();
    let error = match run_turn(&adapter).await {
        Ok(_) => panic!("missing assertion unexpectedly succeeded"),
        Err(error) => error.to_string(),
    };
    assert!(
        error.contains("could not open workload token file"),
        "{error}"
    );
    assert!(!error.contains("projected-assertion"));
    assert!(!error.contains("login"));
}

#[tokio::test]
async fn workload_stops_on_hard_quota_and_retries_gateway_failure() {
    let mut server = Server::start().await;
    let (_dir, path) = source();
    let adapter = server.adapter(
        path,
        "https://inference.example/resource",
        ProviderKind::OpenRouter,
        true,
    );
    server.exchange("access-secret", 3600);
    server.enqueue(Reply {
        status: 429,
        ..Reply::json(
            serde_json::json!({"error":{"code":"insufficient_quota","message":"access-secret"}}),
        )
    });
    let rejection = run_turn(&adapter).await.unwrap_err();
    assert_eq!(
        rejection.provider_failure().unwrap().reason,
        ProviderFailureReason::Stopped(agentkit_loop::inference::StopReason::QuotaUnavailable)
    );
    assert!(!format!("{rejection:?}").contains("access-secret"));
    server.enqueue(Reply::status(530));
    server.enqueue(completion(true));
    let events = run_turn(&adapter).await.unwrap();
    assert!(!format!("{events:?}").contains("access-secret"));
    let requests = server.drain();
    assert_eq!(requests.len(), 5);
    for request in &requests[2..] {
        assert_inference(request, "access-secret", true);
        assert_eq!(request.body, requests[2].body);
    }
}

#[tokio::test]
async fn workload_finite_budget_stops_on_direct_and_nested_quota_refusals() {
    for nested in [false, true] {
        let mut server = Server::start().await;
        let (_dir, path) = source();
        let budget = RequestBudget::try_from(2).unwrap();
        let KitAdapter::Speakeasy(adapter) = server.adapter_with_budget(
            path,
            "https://inference.example/resource",
            ProviderKind::OpenRouter,
            true,
            budget,
        ) else {
            panic!("expected a workload adapter")
        };
        let inner = CompletionsAdapter::with_client(adapter.provider, adapter.client)
            .with_resilience(budget.resilience())
            .start_session(SessionConfig::new("federation-contract"))
            .await
            .unwrap();
        let session = KitSession::Speakeasy(SpeakeasyKitSession {
            inner,
            context_window: None,
            federation: true,
            system_prompt_cache: crate::provider::adapter::SystemPromptProjectionCache::default(),
        });
        server.exchange("access-secret", 3600);
        let quota =
            serde_json::json!({"error":{"code":"insufficient_quota", "message":"access-secret"}});
        let body = if nested {
            serde_json::json!({"error":{"code":429, "metadata":{"raw":quota.to_string()}}})
        } else {
            quota
        };
        server.enqueue(Reply {
            status: 429,
            // Headers are immediate. The nested refusal arrives after the
            // one-second header window but within the classifier's budget.
            body_delay: if nested {
                Duration::from_millis(1200)
            } else {
                Duration::ZERO
            },
            ..Reply::json(body)
        });
        let error = run_session(session).await.unwrap_err();
        let upstream = error.provider_failure().unwrap().upstream;
        assert_eq!(upstream.http_status, Some(429));
        assert_eq!(
            upstream.code,
            agentkit_loop::UpstreamErrorKind::InsufficientQuota
        );
        assert!(!format!("{error:?}").contains("access-secret"));
        assert_eq!(server.drain().len(), 3);
    }
}

#[tokio::test]
async fn federation_refreshes_expired_grants_before_retry_and_stream_reopen() {
    let run_case = |streaming: bool| async move {
        let mut server = Server::start().await;
        let (_dir, path) = source();
        let adapter = server.adapter(
            path,
            "https://inference.example/resource",
            ProviderKind::OpenRouter,
            streaming,
        );
        server.exchange("short-lived", 1);
        let interrupted = if streaming {
            Reply {
                status: 200,
                challenge: None,
                body_delay: Duration::ZERO,
                content_type: "text/event-stream",
                body: String::new(),
            }
        } else {
            Reply::status(503)
        };
        // The cache uses the issuer's wall clock. Hold the first response
        // until its grant has expired, irrespective of retry jitter.
        server
            .replies
            .send((Duration::from_secs(1), interrupted))
            .unwrap();
        server.exchange("fresh-grant", 3600);
        server.enqueue(Reply::status(503));
        server.enqueue(completion(streaming));
        run_turn(&adapter).await.unwrap();
        let requests = server.drain();
        assert_eq!(requests.len(), 7);
        assert_inference(&requests[2], "short-lived", streaming);
        for request in &requests[5..] {
            assert_inference(request, "fresh-grant", streaming);
            assert!(!request.headers.contains("short-lived"));
            assert_eq!(request.body, requests[2].body);
        }
    };
    futures_util::future::join(run_case(false), run_case(true)).await;
}

#[tokio::test]
async fn federation_retries_status_with_the_same_grant_and_body() {
    for (name, streaming, status) in [
        (ProviderKind::OpenRouter, true, 429),
        (ProviderKind::Speakeasy, false, 503),
        (ProviderKind::Speakeasy, true, 402),
        (ProviderKind::OpenRouter, false, 530),
    ] {
        let mut server = Server::start().await;
        let (_dir, path) = source();
        let adapter = server.adapter(path, "https://inference.example/resource", name, streaming);
        server.exchange("access-secret", 3600);
        server.enqueue(Reply::status(status));
        server.enqueue(completion(streaming));
        let events = run_turn(&adapter).await.unwrap();
        assert!(
            events
                .iter()
                .any(|event| matches!(event, ModelTurnEvent::Finished(_)))
        );
        let requests = server.drain();
        assert_eq!(requests.len(), 4);
        assert_inference(&requests[2], "access-secret", streaming);
        assert_inference(&requests[3], "access-secret", streaming);
        assert_eq!(requests[2].body, requests[3].body);
    }
}

#[tokio::test]
async fn federation_policy_denials_stop_without_evicting_the_shared_grant() {
    let mut server = Server::start().await;
    let (_dir, path) = source();
    let adapter = server.adapter(
        path,
        "https://inference.example/resource",
        ProviderKind::OpenRouter,
        true,
    );
    server.exchange("shared-secret", 3600);
    for challenge in [
        None,
        Some(
            r#"Bearer realm="inference, error=invalid_token, example", error="insufficient_scope""#,
        ),
    ] {
        server.enqueue(Reply {
            status: 403,
            challenge,
            ..Reply::json(serde_json::json!({"error": {"code": "content_policy_violation", "message": "shared-secret"}}))
        });
    }
    for _ in 0..2 {
        let denial = run_turn(&adapter).await.unwrap_err();
        assert_eq!(
            denial.provider_failure().unwrap().reason,
            ProviderFailureReason::Stopped(agentkit_loop::inference::StopReason::AccessDenied)
        );
        assert!(!format!("{denial:?}").contains("shared-secret"));
    }
    // A later turn on the same adapter must still find the original grant.
    for _ in 0..2 {
        server.enqueue(completion(true));
        let events = run_turn(&adapter).await.unwrap();
        assert!(!format!("{events:?}").contains("shared-secret"));
    }
    let requests = server.drain();
    assert_eq!(requests.len(), 6);
    for request in &requests[2..] {
        assert_inference(request, "shared-secret", true);
    }
}

#[tokio::test]
async fn federation_renewal_does_not_shorten_the_next_send_timeout() {
    let mut server = Server::start().await;
    server.client_timeout = Duration::from_secs(60);
    let (_dir, path) = source();
    let adapter = server.adapter(
        path,
        "https://inference.example/resource",
        ProviderKind::Speakeasy,
        true,
    );
    server.exchange("refused-secret", 3600);
    server.enqueue(Reply::status(401));
    server.discovery();
    // Each response fits its own deadline (15s renewal, 30s send), but the
    // two together exceed the send timeout. Advance only after TLS setup.
    let renewal = Duration::from_secs(10);
    let send = Duration::from_secs(25);
    server
        .replies
        .send((renewal, Reply::token("fresh-secret", 3600)))
        .unwrap();
    server.replies.send((send, completion(true))).unwrap();
    let advance = async {
        for _ in 0..4 {
            server.requests.recv().await.unwrap();
        }
        for (path, delay) in [("/token", renewal), ("/chat/completions", send)] {
            let request = server.requests.recv().await.unwrap();
            assert_eq!(request.path, path);
            tokio::time::pause();
            tokio::time::advance(delay).await;
            tokio::time::resume();
        }
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(45), async {
        tokio::join!(run_turn(&adapter), advance)
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(server.drain().is_empty());
}

#[tokio::test]
async fn federation_refusal_renews_the_grant_before_replaying_in_the_same_turn() {
    for (status, streaming) in [(401, false), (403, false), (401, true)] {
        let mut server = Server::start().await;
        let (_dir, path) = source();
        let adapter = server.adapter(
            path.clone(),
            "https://inference.example/resource",
            ProviderKind::Speakeasy,
            streaming,
        );
        server.exchange("refused-secret", 3600);
        server.enqueue(completion(streaming));
        run_turn(&adapter).await.unwrap();
        std::fs::write(path, "rotated.payload.signature").unwrap();
        if streaming {
            // A stream ending before output reopens during next_event, after begin_turn.
            server.enqueue(Reply {
                status: 200,
                challenge: None,
                body_delay: Duration::ZERO,
                content_type: "text/event-stream",
                body: String::new(),
            });
        }
        server.enqueue(Reply {
            challenge: (status == 403).then_some(concat!(
                r#"Bearer realm="gateway", error="insufficient_scope", "#,
                r#"Bearer realm="inference", error="invalid_token""#,
            )),
            ..Reply::status(status)
        });
        server.exchange("renewed-secret", 3600);
        server.enqueue(completion(streaming));
        run_turn(&adapter).await.unwrap();
        let requests = server.drain();
        let offset = if streaming { 5 } else { 4 };
        assert_eq!(requests.len(), offset + 3);
        for request in &requests[2..offset] {
            assert_inference(request, "refused-secret", streaming);
        }
        assert_eq!(
            requests[offset + 1].form()["subject_token"],
            "rotated.payload.signature"
        );
        assert_inference(&requests[offset + 2], "renewed-secret", streaming);
        assert_eq!(requests[3].body, requests[offset + 2].body);
    }
}

#[tokio::test]
async fn federation_refused_grant_renewal_stops_without_replaying_the_exchange() {
    let mut server = Server::start().await;
    let (_dir, path) = source();
    let adapter = server.adapter(
        path,
        "https://inference.example/resource",
        ProviderKind::Speakeasy,
        false,
    );
    server.exchange("refused-secret", 3600);
    server.enqueue(Reply::status(401));
    server.discovery();
    server.enqueue(Reply::status(403));
    let error = run_turn(&adapter).await.unwrap_err();
    for secret in ["refused-secret", "server echoed", ASSERTION] {
        assert!(!format!("{error:?}").contains(secret));
    }
    let requests = server.drain();
    assert_eq!(requests.len(), 5);
    assert_inference(&requests[2], "refused-secret", false);
    assert_exchange(&requests[4], "https://inference.example/resource");
}

#[tokio::test]
async fn federation_repeated_status_failures_are_cancellable() {
    let mut server = Server::start().await;
    let (_dir, path) = source();
    let adapter = server.adapter(
        path,
        "https://inference.example/resource",
        ProviderKind::OpenRouter,
        true,
    );
    server.exchange("access-secret", 3600);
    server.enqueue(Reply::status(530));
    server.enqueue(Reply::status(402));
    let mut session = adapter
        .start_session(SessionConfig::new("federation-contract"))
        .await
        .unwrap();
    let controller = agentkit_core::CancellationController::new();
    let checkpoint = controller.handle().checkpoint();
    let turn = session.begin_turn(request(), Some(&checkpoint));
    let cancel = async {
        let mut sends = 0;
        while let Some(request) = server.requests.recv().await {
            if request.path == "/chat/completions" {
                sends += 1;
                if sends == 3 {
                    controller.interrupt();
                    break;
                }
            }
        }
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(turn, cancel)
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(LoopError::Cancelled)));
}

#[tokio::test]
async fn federation_and_legacy_catalogs_keep_the_same_provider_order() {
    let dir = tempfile::tempdir().unwrap();
    let storage = crate::credentials::CredentialStorage::Filesystem(dir.path().join("credentials"));
    storage
        .entry("speakeasy", "default")
        .save(
            &serde_json::to_vec(&serde_json::json!({
                "api_key": format!("gram_live_{}", "ab".repeat(32)), "project": "test-project",
                "email": null, "organization_id": null
            }))
            .unwrap(),
        )
        .unwrap();
    let instances = crate::provider::inference::Instances::new(BTreeMap::from([(
        "openrouter".into(),
        workload_config("https://inference.example/chat/completions"),
    )]))
    .unwrap();
    let adapter = SelectableAdapter::new_with_credentials_effort_and_openrouter_key(
        ProviderKind::OpenRouter,
        "test-model",
        storage,
        None,
        Some(OpenRouterApiKey::non_empty("legacy-test-key").unwrap()),
    )
    .unwrap()
    .with_inference(instances);
    let current = ModelSelection::new(ProviderKind::OpenRouter, "test-model");
    let groups = adapter.model_catalog(&current).await;
    assert_eq!(
        groups
            .iter()
            .map(|group| group.provider)
            .collect::<Vec<_>>(),
        adapter.catalog_providers()
    );
}

#[tokio::test]
async fn completions_context_overflow_is_not_replayed() {
    for workload in [true, false] {
        let mut server = Server::start().await;
        let (_dir, path) = source();
        let body = serde_json::json!({"error":{"code":"context_length_exceeded", "message":"private-input"}});
        let session = if workload {
            server.exchange("test-token", 3600);
            server
                .adapter(
                    path,
                    "https://inference.example/resource",
                    ProviderKind::OpenRouter,
                    true,
                )
                .start_session(SessionConfig::new("federation-contract"))
                .await
                .unwrap()
        } else {
            let config = OpenRouterConfig::new("test-key", "test-model")
                .with_base_url(format!("{}/chat/completions", server.origin));
            let inner = CompletionsAdapter::with_client(
                OpenRouterProvider::from(config),
                RequestBudget::default().inference_client(server.client()),
            )
            .with_resilience(RequestBudget::default().resilience())
            .start_session(SessionConfig::new("federation-contract"))
            .await
            .unwrap();
            KitSession::OpenRouter(OpenRouterKitSession {
                inner,
                context_window: None,
                system_prompt_cache: crate::provider::adapter::SystemPromptProjectionCache::default(
                ),
            })
        };
        server.enqueue(Reply {
            status: 400,
            ..Reply::json(if workload {
                serde_json::json!({"error":{"metadata":{"raw":body.to_string()}}})
            } else {
                body
            })
        });
        let error = tokio::time::timeout(Duration::from_secs(5), run_session(session))
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.is_context_length_exceeded());
        assert!(!format!("{error:?}").contains("private-input"));
        assert_eq!(
            server
                .drain()
                .iter()
                .filter(|r| r.path == "/chat/completions")
                .count(),
            1
        );
    }
}
