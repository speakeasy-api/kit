use super::*;
use axum::{Json, Router, http, response::IntoResponse, routing::post};
use serde_json::json;

async fn hosted_apps(
    headers: header::HeaderMap,
    Json(request): Json<Value>,
) -> axum::response::Response {
    assert_eq!(headers[header::AUTHORIZATION], "Bearer test-token");
    assert_eq!(headers["chatgpt-account-id"], "test-account");
    assert_eq!(headers["originator"], "kit");
    let reply = |value: Value| Json(json!({"jsonrpc":"2.0","id":request["id"],"result":value}));
    if request["method"] == "initialize" {
        assert_eq!(request["params"]["clientInfo"]["name"], "kit");
        return (
            [(SESSION_ID, "test-session")],
            reply(json!({"protocolVersion":VERSION})),
        )
            .into_response();
    }
    assert_eq!(headers[SESSION_ID], "test-session");
    assert_eq!(headers["mcp-protocol-version"], VERSION);
    match request["method"].as_str().unwrap() {
        "notifications/initialized" => {
            assert!(request.get("id").is_none());
            StatusCode::NO_CONTENT.into_response()
        }
        "tools/list" => {
            let result = if request["params"].get("cursor").is_none() {
                json!({"tools":[{"name":"sound.generate_audio"},{"name":"sound.unapproved"}],"nextCursor":""})
            } else {
                assert_eq!(request["params"]["cursor"], "");
                json!({"tools":[{"name":"other.read"},{"name":"sound.list_voices"}]})
            };
            reply(result).into_response()
        }
        "tools/call" => match request["params"]["arguments"]["seconds"].as_u64().unwrap() {
            5 => reply(json!({"content":[{"type":"text","text":"done"}]})).into_response(),
            6 => (
                StatusCode::TEMPORARY_REDIRECT,
                [(header::LOCATION, "/redirected")],
            )
                .into_response(),
            8 if request["id"] == 2 => StatusCode::SERVICE_UNAVAILABLE.into_response(),
            _ => StatusCode::UNAUTHORIZED.into_response(),
        },
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

fn save(storage: &CredentialStorage, token: &str, account: &str, generation: &str) {
    let record = auth::test_support::token_record(token, account, generation);
    storage
        .entry("openai-subscription", "subscription")
        .save(&serde_json::to_vec(&record).unwrap())
        .unwrap();
}

async fn fixture() -> (tempfile::TempDir, Login) {
    let temp = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(temp.path().to_owned());
    save(&storage, "test-token", "test-account", "test-generation");
    (temp, Login::bind(&storage).await.unwrap())
}

async fn mock_server() -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
    let router = Router::new()
        .route("/mcp", post(hosted_apps))
        .route("/redirected", post(|| async { StatusCode::BAD_REQUEST }));
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (endpoint, server)
}

#[tokio::test]
async fn discovers_only_allowed_tools_and_keeps_calls_on_the_original_endpoint() {
    let (_temp, login) = fixture().await;
    let (endpoint, server) = mock_server().await;
    let session = Session::open(&login, &endpoint).await.unwrap();
    let tools = session.discover().await.unwrap();
    assert_eq!(
        tools,
        vec![
            json!({"name":"sound.generate_audio"}),
            json!({"name":"sound.list_voices"})
        ]
    );
    for (seconds, expected) in [
        (5, None),
        (6, Some("307")),
        (7, Some("401")),
        (8, Some("503")),
    ] {
        let mut operation = Operation {
            endpoint: &endpoint,
            session: Some(Session::open(&login, &endpoint).await.unwrap()),
            ..Operation::new(&login)
        };
        let result = operation
            .call("sound.generate_audio", json!({"seconds":seconds}))
            .await;
        match expected {
            Some(code) => {
                let error = result.unwrap_err().to_string();
                assert!(error.contains(code));
                assert!(error.contains("do not resubmit"));
            }
            None => assert_eq!(result.unwrap()["content"][0]["text"], "done"),
        }
    }
    server.abort();
}

#[tokio::test]
async fn refuses_account_switch_between_handshake_and_submission() {
    let (_temp, login) = fixture().await;
    let (endpoint, server) = mock_server().await;
    let mut operation = Operation {
        endpoint: &endpoint,
        session: Some(Session::open(&login, &endpoint).await.unwrap()),
        ..Operation::new(&login)
    };
    save(
        &login.storage,
        "other-token",
        "other-account",
        "test-generation",
    );
    let error = operation
        .call("sound.generate_audio", json!({"seconds":5}))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("login changed"));
    assert!(!error.to_string().contains("outcome unknown"));
    assert_eq!(login.account(), "test-account");
    server.abort();
}

#[tokio::test]
async fn refuses_same_account_relogin_before_poll() {
    let (_temp, login) = fixture().await;
    let (endpoint, server) = mock_server().await;
    let mut operation = Operation {
        endpoint: &endpoint,
        session: Some(Session::open(&login, &endpoint).await.unwrap()),
        ..Operation::new(&login)
    };
    let poll_login = login.clone();
    save(
        &login.storage,
        "new-token",
        "test-account",
        "new-generation",
    );
    let error = operation
        .call("sound.get_audio_result", json!({"task_id":"test-id"}))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("login changed"));
    // An expired session must also reconnect under the original login.
    let error = ToolError::from(Session::open(&poll_login, &endpoint).await.err().unwrap());
    assert!(error.to_string().contains("login changed"));
    server.abort();
}

#[tokio::test]
async fn refreshes_only_once_per_lookup_without_replaying_the_submission() {
    let (_temp, login) = fixture().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let storage = login.storage.clone();
    let router = Router::new().route(
        "/mcp",
        post(
            move |headers: header::HeaderMap, Json(request): Json<Value>| async move {
                if request["method"] != "tools/call" {
                    return hosted_apps(headers, Json(request)).await;
                }
                assert_eq!(headers[SESSION_ID], "test-session");
                let name = request["params"]["name"].as_str().unwrap();
                let token = headers[header::AUTHORIZATION].to_str().unwrap();
                tx.send((name.to_owned(), token.to_owned())).unwrap();
                let reply = |status: &str| {
                    Json(json!({"jsonrpc":"2.0","id":request["id"],"result":{"status":status}}))
                        .into_response()
                };
                if name == "sound.generate_audio" {
                    return reply("pending");
                }
                if token == "Bearer rotated" && request["params"]["arguments"]["task_id"] == "job" {
                    return reply("completed");
                }
                // Simulate a concurrent refresh before returning the 401. Each
                // rejected token already has a replacement in this login's store.
                let next = match token {
                    "Bearer test-token" => "rotated",
                    "Bearer rotated" => "again",
                    "Bearer again" => "final",
                    _ => return StatusCode::BAD_REQUEST.into_response(),
                };
                save(&storage, next, "test-account", "test-generation");
                StatusCode::UNAUTHORIZED.into_response()
            },
        ),
    );
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut op = Operation {
        endpoint: &endpoint,
        ..Operation::new(&login)
    };
    op.call("sound.generate_audio", json!({"seconds":5}))
        .await
        .unwrap();
    let lookup = "sound.get_audio_result";
    let result = op.call(lookup, json!({"task_id":"job"})).await.unwrap();
    assert_eq!(result["status"], "completed");
    let error = op
        .call(lookup, json!({"task_id":"rejected"}))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("401"));
    for (name, token) in [
        ("sound.generate_audio", "Bearer test-token"),
        (lookup, "Bearer test-token"),
        (lookup, "Bearer rotated"),
        (lookup, "Bearer rotated"),
        (lookup, "Bearer again"),
    ] {
        let call = rx.try_recv().unwrap();
        assert_eq!((call.0.as_str(), call.1.as_str()), (name, token));
    }
    assert!(rx.try_recv().is_err());
    server.abort();
}

#[tokio::test]
async fn rejects_a_different_login_during_unauthorized_refresh() {
    let (_temp, login) = fixture().await;
    let rejected = login.token(None).await.unwrap();
    save(
        &login.storage,
        "other-token",
        "other-account",
        "new-generation",
    );
    let error = login.token(Some(rejected)).await.err().unwrap();
    assert!(error.to_string().contains("login changed"));
}

#[tokio::test]
async fn accepts_rotated_token_within_the_same_login() {
    let (_temp, login) = fixture().await;
    save(&login.storage, "rotated", "test-account", "test-generation");
    assert_eq!(login.token(None).await.unwrap().access_token(), "rotated");
}

#[tokio::test]
async fn rejects_non_sound_tools_before_dispatch() {
    let (_temp, login) = fixture().await;
    let result = Operation::new(&login)
        .call("sound.unapproved", json!({}))
        .await;
    assert!(matches!(result, Err(ToolError::InvalidInput(_))));
}

#[tokio::test]
async fn handles_split_sse_and_stops_at_the_matching_response() {
    let (_temp, login) = fixture().await;
    let (endpoint, server) = mock_server().await;
    let session = Session::open(&login, &endpoint).await.unwrap();
    let chunks = [
        "\u{feff}data:\r\rdata\r",
        "\n\r",
        ": ping\r\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\"}\r\n\r\n",
        "data: {\"id\":7,\"jsonrpc\":\"2.0\",\"result\":{}}\n\nda",
        "ta: {\"jsonrpc\":\"2.0\",\"id\":2,\r\nda",
        "ta: \"result\":{\"ok\":true}}\r\n\r\n",
        "data: invalid\n\n",
    ];
    let body = reqwest::Body::wrap_stream(futures_util::stream::iter(
        chunks.map(Ok::<_, std::io::Error>),
    ));
    let response = http::Response::builder()
        .header(header::CONTENT_TYPE, "Text/Event-Stream; charset=utf-8")
        .body(body)
        .unwrap();
    let mut remaining = 1024;
    assert_eq!(
        session
            .read_result(response.into(), 2, &mut remaining)
            .await
            .unwrap(),
        json!({"ok":true})
    );
    server.abort();
}

#[tokio::test]
async fn limits_bytes_across_pages_and_hides_server_errors() {
    let (_temp, login) = fixture().await;
    let (endpoint, server) = mock_server().await;
    let session = Session::open(&login, &endpoint).await.unwrap();
    let response = || {
        Response::from(
            http::Response::builder()
                .header(header::CONTENT_TYPE, "Application/JSON")
                .body(r#"{"jsonrpc":"2.0","id":2,"result":{}}"#)
                .unwrap(),
        )
    };
    let mut remaining = 60;
    session
        .read_result(response(), 2, &mut remaining)
        .await
        .unwrap();
    assert!(
        ToolError::from(
            session
                .read_result(response(), 2, &mut remaining)
                .await
                .unwrap_err()
        )
        .to_string()
        .contains("too large")
    );
    let err = session
        .parse_message(
            br#"{"jsonrpc":"2.0","id":2,"error":{"message":"secret-url"}}"#,
            2,
        )
        .await
        .unwrap_err();
    server.abort();
    assert!(!ToolError::from(err).to_string().contains("secret-url"));
}

#[tokio::test]
#[ignore = "uses the ChatGPT login from KIT_SOUND_CREDENTIAL_DIR or the OS keychain; discovery only"]
async fn live_sound_catalog() {
    let storage = std::env::var_os("KIT_SOUND_CREDENTIAL_DIR")
        .map_or(CredentialStorage::Keychain, |path| {
            CredentialStorage::Filesystem(path.into())
        });
    let login = Login::bind(&storage).await.unwrap();
    let tools = discover(&login).await.unwrap();
    for name in NAMES {
        assert!(
            tools
                .iter()
                .any(|t| t["name"] == *name && t["inputSchema"].is_object()),
            "missing {name}"
        );
    }
}

#[tokio::test]
async fn one_session_answers_pings_retries_only_lookup_and_closes_on_cancel() {
    use tokio::sync::mpsc;
    let (_temp, login) = fixture().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
    let (tx, mut rx) = mpsc::unbounded_channel::<Value>();
    let deleted = tx.clone();
    async fn mock_call(
        axum::extract::State(tx): axum::extract::State<mpsc::UnboundedSender<Value>>,
        headers: header::HeaderMap,
        Json(request): Json<Value>,
    ) -> axum::response::Response {
        tx.send(request.clone()).unwrap();
        if matches!(
            request["method"].as_str(),
            Some("initialize" | "notifications/initialized")
        ) {
            return hosted_apps(headers, Json(request)).await;
        }
        assert_eq!(headers[SESSION_ID], "test-session");
        assert_eq!(headers[header::AUTHORIZATION], "Bearer test-token");
        if request.get("result").is_some() {
            return StatusCode::ACCEPTED.into_response();
        }
        match request["id"].as_u64().unwrap() {
            2 => (
                [(header::CONTENT_TYPE, "Text/Event-Stream")],
                concat!(
                    "\u{feff}data: {\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\r\r",
                    "data:\r\rdata: {\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"status\":\"pending\"}}\r\r",
                ),
            ).into_response(),
            3 => StatusCode::SERVICE_UNAVAILABLE.into_response(),
            4 => StatusCode::NOT_FOUND.into_response(),
            5 => Json(json!({"jsonrpc":"2.0","id":5,"result":{"status":"completed"}})).into_response(),
            6 => std::future::pending().await,
            _ => StatusCode::BAD_REQUEST.into_response(),
        }
    }
    let router = Router::new()
        .route(
            "/mcp",
            post(mock_call).delete(move |headers: header::HeaderMap| async move {
                assert_eq!(headers[SESSION_ID], "test-session");
                assert_eq!(headers[header::AUTHORIZATION], "Bearer test-token");
                deleted.send(json!("closed")).unwrap();
                StatusCode::METHOD_NOT_ALLOWED
            }),
        )
        .with_state(tx);
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = tokio::spawn(async move {
        let mut operation = Operation {
            endpoint: &endpoint,
            ..Operation::new(&login)
        };
        let first = operation
            .call("sound.generate_audio", json!({"seconds":5}))
            .await
            .unwrap();
        assert_eq!(first["status"], "pending");
        let poll = json!({"task_id":"job"});
        let completed = operation
            .call("sound.get_audio_result", poll.clone())
            .await
            .unwrap();
        assert_eq!(completed["status"], "completed");
        let _ = operation.call("sound.get_audio_result", poll).await;
    });
    tokio::time::timeout(Duration::from_secs(12), async {
        let mut closed = 0;
        let mut posts = Vec::new();
        while closed < 2 {
            let msg = rx.recv().await.unwrap();
            if msg == "closed" {
                closed += 1;
                continue;
            }
            if msg["id"] == 6 {
                client.abort();
            }
            posts.push(msg);
        }
        assert_eq!(posts[0]["method"], "initialize");
        assert_eq!(posts[1]["method"], "notifications/initialized");
        assert_eq!(posts[2]["params"]["name"], "sound.generate_audio");
        assert_eq!(posts[3], json!({"id":2,"jsonrpc":"2.0","result":{}}));
        assert_eq!(posts[4]["id"], 3);
        assert_eq!(posts[5]["id"], 4);
        assert_eq!(posts[6]["method"], "initialize");
        assert_eq!(posts[7]["method"], "notifications/initialized");
        assert_eq!(posts[8]["id"], 5);
        for i in [4, 5, 8, 9] {
            assert_eq!(posts[i]["params"]["name"], "sound.get_audio_result");
        }
    })
    .await
    .unwrap();
    assert!(client.await.unwrap_err().is_cancelled());
    server.abort();
}
