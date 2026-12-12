use super::*;
use agentkit_mcp::McpSseStream;
use async_trait::async_trait;
use axum::{
    Json, Router,
    extract::Request,
    response::{IntoResponse, Response as HttpResponse},
};
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
};

async fn peer<F>(reply: F) -> (String, JoinHandle<()>)
where
    F: Fn(&str, reqwest::header::HeaderMap, Value) -> HttpResponse + Send + Sync + Clone + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().fallback(move |request: Request| {
        let reply = reply.clone();
        async move {
            let (parts, body) = request.into_parts();
            assert_eq!(parts.method, reqwest::Method::POST);
            let body = axum::body::to_bytes(body, 1024 * 1024).await.unwrap();
            let request: Value = serde_json::from_slice(&body).unwrap();
            let meta = &request["params"]["_meta"];
            assert_eq!(
                meta["io.modelcontextprotocol/protocolVersion"],
                PROTOCOL_VERSION
            );
            assert_eq!(parts.headers["mcp-protocol-version"], PROTOCOL_VERSION);
            assert_eq!(
                parts.headers["mcp-method"].to_str().unwrap(),
                request["method"].as_str().unwrap()
            );
            reply(parts.uri.path(), parts.headers, request)
        }
    });
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (origin, task)
}

fn rpc(request: &Value, result: Value) -> HttpResponse {
    Json(json!({"jsonrpc":"2.0","id":request["id"],"result":result})).into_response()
}

#[tokio::test]
async fn lookup_follows_same_origin_post_redirect_and_skips_later_pages() {
    let (origin, peer) = peer(|path, headers, request| {
        assert_eq!(headers["authorization"], "Bearer example-token");
        assert_eq!(headers["x-tenant"], "tenant-a");
        assert!(!headers.contains_key("mcp-name"));
        if path == "/redirect" {
            return (StatusCode::TEMPORARY_REDIRECT, [("location", "/mcp")]).into_response();
        }
        assert_eq!(path, "/mcp");
        if request["params"].get("cursor").is_some() {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        rpc(&request, json!({"resultType":"complete","events":[{"name":"issue.opened","inputSchema":{}}],"nextCursor":"unavailable"}))
    }).await;
    let config = StreamableHttpTransportConfig::new(format!("{origin}/redirect"))
        .with_bearer_token("example-token")
        .with_header("x-tenant", "tenant-a")
        .unwrap();
    let client = Client::new(&config, false).unwrap();
    assert_eq!(
        client.lookup(&["issue.opened"]).await.unwrap()[0]["name"],
        "issue.opened"
    );
    assert!(matches!(client.list().await, Err(Failure::Retry)));
    peer.abort();
}

#[tokio::test]
async fn anonymous_admission_client_preserves_configured_events_host() {
    use crate::{
        credentials::CredentialStorage,
        tools::mcp::{admission, credentials::Authority},
    };

    let (origin, peer) = peer(|_, headers, request| {
        assert_eq!(headers["host"], "events.example");
        assert!(!headers.contains_key("authorization"));
        rpc(&request, json!({"resultType":"complete","events":[]}))
    })
    .await;
    let authority = Authority::new(
        &CredentialStorage::Memory,
        "anonymous-events-host".into(),
        None,
    );
    let mut config = StreamableHttpTransportConfig::new(origin)
        .with_header("host", "events.example")
        .unwrap();
    admission::install(&mut config, authority).unwrap();
    let client = Client::new(&config, true).unwrap();
    assert!(client.list().await.unwrap().is_empty());
    peer.abort();
}

#[tokio::test]
async fn interactive_events_retry_store_errors_and_stop_on_confirmed_retirement() {
    use crate::{
        credentials::CredentialStorage,
        tools::mcp::{
            admission,
            credentials::{Authority, Claim},
        },
    };
    use rmcp::transport::auth::StoredCredentials;

    let (origin, peer) = peer(|path, headers, request| {
        assert_eq!(headers["authorization"], "Bearer event-token");
        assert_eq!(headers["x-tenant"], "tenant-a");
        if path == "/redirect" {
            return (StatusCode::PERMANENT_REDIRECT, [("location", "/mcp")]).into_response();
        }
        assert_eq!(path, "/mcp");
        rpc(&request, json!({"resultType":"complete","events":[]}))
    })
    .await;
    let directory = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(directory.path().to_owned());
    let authority = Authority::new(&storage, "interactive-events".into(), None);
    let Claim::Owned(lease) = authority
        .claim(crate::tools::mcp::credentials::Intent::Challenge(None))
        .await
        .unwrap()
    else {
        panic!("expected to own the login claim");
    };
    let token = serde_json::from_value(json!({"access_token":"event-token","token_type":"Bearer"}))
        .unwrap();
    lease
        .commit(StoredCredentials::new(
            "client".into(),
            Some(token),
            vec![],
            None,
        ))
        .await
        .unwrap();
    let mut config = StreamableHttpTransportConfig::new(format!("{origin}/redirect"))
        .with_bearer_token(admission::bearer(Some(&lease), "event-token".into()))
        .with_header("x-tenant", "tenant-a")
        .unwrap();
    admission::install(&mut config, authority.clone()).unwrap();
    let client = Client::new(&config, true).unwrap();
    assert!(client.list().await.unwrap().is_empty());

    let entry = storage.entry("mcp-oauth", authority.identity());
    let saved = entry.load().unwrap().unwrap();
    entry.save(b"{").unwrap();
    assert!(matches!(client.list().await, Err(Failure::Retry)));
    entry.save(&saved).unwrap();
    assert!(client.list().await.unwrap().is_empty());

    authority.clear().await.unwrap();
    assert!(
        matches!(client.list().await, Err(Failure::Stop(message)) if message.contains("rediscover"))
    );
    peer.abort();
}

struct CustomTransport(reqwest::Client);

#[async_trait]
impl McpHttpClient for CustomTransport {
    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<reqwest::Error>> {
        assert!(auth_header.is_none());
        assert!(!headers.contains_key(&AUTHORIZATION));
        assert!(!headers.contains_key(&HOST));
        self.0
            .post_message(
                uri,
                message,
                session_id,
                Some("custom-token".into()),
                headers,
            )
            .await
    }

    async fn delete_session(
        &self,
        _uri: Arc<str>,
        _session_id: Arc<str>,
        _auth_header: Option<String>,
        _headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(), StreamableHttpError<reqwest::Error>> {
        panic!("stateless Events should not issue a DELETE")
    }

    async fn get_stream(
        &self,
        _uri: Arc<str>,
        _session_id: Option<Arc<str>>,
        _last_event_id: Option<String>,
        _auth_header: Option<String>,
        _headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<McpSseStream, StreamableHttpError<reqwest::Error>> {
        panic!("stateless Events should not issue a GET")
    }
}

#[tokio::test]
async fn poll_shrinks_oversized_pages_without_advancing_cursor() {
    let payload = "x".repeat(2 * 1024);
    let (origin, peer) = peer(move |_, headers, request| {
        let params = &request["params"];
        assert_eq!(headers["authorization"], "Bearer custom-token");
        assert_eq!(headers["x-tenant"], "tenant-a");
        assert_eq!(headers["mcp-name"], "issue.opened");
        assert_eq!(headers["mcp-param-number"], "1.0");
        assert_eq!(params["cursor"], "original");
        let max = params["maxEvents"].as_u64().unwrap();
        assert!(matches!(max, 50 | 20));
        let events = (0..max.min(40)).map(|id| json!({
            "name":"issue.opened","eventId":format!("event-{id}"),"timestamp":"2026-11-17T12:30:00Z",
            "data":{"description":payload},
        })).collect::<Vec<_>>();
        rpc(&request, json!({"resultType":"complete","events":events,"cursor":"next","truncated":false,"hasMore":max < 40,"nextPollMs":1000}))
    }).await;
    let config = StreamableHttpTransportConfig::new(origin)
        .with_header("x-tenant", "tenant-a")
        .unwrap()
        .with_header("authorization", "Bearer must-not-send")
        .unwrap()
        .with_header("host", "untrusted.example")
        .unwrap()
        .with_header("mcp-name", "incorrect")
        .unwrap()
        .with_http_client(Arc::new(CustomTransport(reqwest::Client::new())));
    let client = Client::new(&config, false).unwrap();
    let schema = json!({"type":"object","properties":{"number":{"type":"integer","x-mcp-header":"Number"}},
        "dependentRequired":{"x-mcp-header":["number"]}});
    let batch = client
        .poll(
            "issue.opened",
            &json!({"number":1.0}),
            Some("original"),
            &schema,
        )
        .await
        .unwrap();
    assert_eq!(batch.events.len(), 20);
    assert_eq!(batch.cursor.as_deref(), Some("next"));
    assert!(batch.has_more);
    assert!(param_headers(&schema, &json!({"number":1.5})).is_err());
    peer.abort();
}

#[tokio::test]
async fn rate_limit_preserves_both_retry_after_formats() {
    for value in ["90", "Thu, 01 Jan 2099 00:00:00 GMT", "invalid"] {
        let (origin, server) = peer(move |_, _, _| {
            (StatusCode::TOO_MANY_REQUESTS, [("retry-after", value)]).into_response()
        })
        .await;
        let client = Client::new(&StreamableHttpTransportConfig::new(origin), false).unwrap();
        let result = client.list().await;
        server.abort();
        match value {
            "90" => assert!(
                matches!(result, Err(Failure::RetryAfter(delay)) if delay == Duration::from_secs(90))
            ),
            "invalid" => assert!(matches!(result, Err(Failure::Retry))),
            _ => assert!(
                matches!(result, Err(Failure::RetryAfter(delay)) if delay > Duration::from_secs(60))
            ),
        }
    }
}

#[tokio::test]
async fn auth_rejection_is_distinct_from_a_retryable_interrupted_response() {
    let (origin, peer) = peer(|_, _, _| StatusCode::UNAUTHORIZED.into_response()).await;
    let client = Client::new(&StreamableHttpTransportConfig::new(origin), false).unwrap();
    assert!(matches!(client.list().await, Err(Failure::Auth)));
    peer.abort();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut headers = Vec::new();
        while !headers.ends_with(b"\r\n\r\n") {
            headers.push(stream.read_u8().await.unwrap());
        }
        let len = std::str::from_utf8(&headers)
            .unwrap()
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find_map(|(key, value)| key.eq_ignore_ascii_case("content-length").then_some(value))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        stream.read_exact(&mut vec![0; len]).await.unwrap();
        stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 200\r\nConnection: close\r\n\r\n{").await.unwrap();
    });
    let client = Client::new(&StreamableHttpTransportConfig::new(origin), false).unwrap();
    assert!(matches!(client.list().await, Err(Failure::Retry)));
    peer.await.unwrap();
}
