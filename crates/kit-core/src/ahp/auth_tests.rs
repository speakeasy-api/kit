use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

use agenthooksprotocol::{
    adapters::registered::{AuthChallenge, AuthContext, AuthProvider, AuthPurpose},
    auth::{AuthErrorCode, StoredCredentials},
};
use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::Mutex,
};
use tokio_rustls::{TlsAcceptor, rustls};

use super::{
    HookLoginOptions, KitCredentialStore,
    commands::{
        CallbackOutcome, hook_login_with_handler, parse_callback_query, resolve_effective_scopes,
        safe_endpoint_label,
    },
    credential_identity,
    discovery::{
        self, extract_bearer_resource_metadata_url, validate_as_metadata, validate_oauth_endpoint,
        validate_prm_resource, validate_resolved_ips,
    },
    hook_logout, hook_status, list_hooks, resolve_secret_ref,
};
use crate::credentials::CredentialStorage;
use crate::oauth::browser::validate_cimd_url;

const TEST_CA: &[u8] = include_bytes!("../../../../fixtures/workload-auth/ca.pem");
const TEST_CERT: &[u8] = include_bytes!("../../../../fixtures/workload-auth/server.der");
const TEST_KEY: &[u8] = include_bytes!("../../../../fixtures/workload-auth/server-key.der");

fn write_hooks_json(root: &std::path::Path, hooks: Value) {
    let dir = root.join(".agents");
    std::fs::create_dir_all(&dir).unwrap();
    let payload = json!({
        "protocolVersion": "draft",
        "hooks": hooks,
    });
    std::fs::write(dir.join("hooks.json"), payload.to_string()).unwrap();
}

#[derive(Clone)]
struct MockOAuthState {
    issuer: String,
    resource: String,
    cimd_supported: bool,
    registered_clients: Arc<Mutex<Vec<Value>>>,
    token_requests: Arc<Mutex<Vec<String>>>,
    token_counter: Arc<AtomicUsize>,
    token_started: Arc<tokio::sync::Notify>,
    token_response: Arc<Mutex<()>>,
    throttle: Arc<Mutex<Option<&'static str>>>,
}

async fn start_mock_oauth_http_server(cimd_supported: bool) -> (String, MockOAuthState) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let origin = format!("http://{addr}");
    let resource = format!("{origin}/hooks");
    let state = MockOAuthState {
        issuer: origin.clone(),
        resource,
        cimd_supported,
        registered_clients: Arc::new(Mutex::new(Vec::new())),
        token_requests: Arc::new(Mutex::new(Vec::new())),
        token_counter: Arc::new(AtomicUsize::new(0)),
        token_started: Arc::default(),
        token_response: Arc::default(),
        throttle: Arc::default(),
    };

    let app = Router::new()
        .route(
            "/hooks",
            post(|State(state): State<MockOAuthState>, Json(body): Json<Value>| async move {
                if body.get("method").and_then(|v| v.as_str()) != Some("hooks/configuration")
                    || body
                        .get("params")
                        .and_then(|p| p.get("protocolVersion"))
                        .and_then(|v| v.as_str())
                        != Some(agenthooksprotocol::PROTOCOL_VERSION)
                {
                    return (
                        StatusCode::BAD_REQUEST,
                        [("www-authenticate", String::new())],
                        "invalid configuration request",
                    );
                }
                let header = format!(
                    "Bearer resource_metadata=\"{}/.well-known/oauth-protected-resource/hooks\"",
                    state.issuer
                );
                (
                    StatusCode::UNAUTHORIZED,
                    [("www-authenticate", header)],
                    "unauthorized",
                )
            }),
        )
        .route(
            "/.well-known/oauth-protected-resource/hooks",
            get(|State(state): State<MockOAuthState>| async move {
                Json(json!({
                    "resource": state.resource,
                    "authorization_servers": [format!("{}/unsupported", state.issuer), state.issuer],
                    "scopes_supported": ["hooks:read", "hooks:write"]
                }))
            }),
        )
        // First issuer is valid but offers neither CIMD nor dynamic registration.
        .route(
            "/.well-known/oauth-authorization-server/unsupported",
            get(|State(state): State<MockOAuthState>| async move {
                Json(json!({
                    "issuer": format!("{}/unsupported", state.issuer),
                    "authorization_endpoint": format!("{}/unsupported/authorize", state.issuer),
                    "token_endpoint": format!("{}/unsupported/token", state.issuer)
                }))
            }),
        )
        .route(
            "/.well-known/oauth-authorization-server",
            get(|State(state): State<MockOAuthState>| async move {
                Json(json!({
                    "issuer": state.issuer,
                    "authorization_endpoint": format!("{}/authorize", state.issuer),
                    "token_endpoint": format!("{}/token", state.issuer),
                    "registration_endpoint": format!("{}/register", state.issuer),
                    "code_challenge_methods_supported": ["S256"],
                    "client_id_metadata_document_supported": state.cimd_supported,
                    "authorization_response_iss_parameter_supported": state.cimd_supported,
                    "grant_types_supported": ["authorization_code", "refresh_token", "client_credentials"]
                }))
            }),
        )
        .route(
            "/register",
            post(|State(state): State<MockOAuthState>, Json(body): Json<Value>| async move {
                state.registered_clients.lock().await.push(body);
                (
                    StatusCode::CREATED,
                    Json(json!({
                        "client_id": "dcr-client-123",
                        "client_secret": "issued-dcr-secret",
                        "token_endpoint_auth_method": "client_secret_post"
                    })),
                )
            }),
        )
        .route(
            "/token",
            post(|State(state): State<MockOAuthState>, body: String| async move {
                state.token_requests.lock().await.push(body.clone());
                let seq = state.token_counter.fetch_add(1, Ordering::SeqCst) + 1;
                state.token_started.notify_one();
                let _response = state.token_response.lock().await;
                if let Some(delay) = state.throttle.lock().await.take() {
                    return (StatusCode::TOO_MANY_REQUESTS, [("retry-after", delay)], Json(json!({"error":"invalid_client"}))).into_response();
                }
                Json(json!({
                    "access_token": format!("access-token-{seq}"),
                    "token_type": "Bearer",
                    "refresh_token": format!("refresh-token-{seq}"),
                    "expires_in": 3600,
                    "scope": "hooks:read hooks:write"
                }))
                .into_response()
            }),
        )
        .with_state(state.clone());

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    (origin, state)
}

struct HttpsTestServer {
    origin: String,
    token_calls: Arc<AtomicUsize>,
    last_token_body: Arc<Mutex<Option<String>>>,
    last_token_auth_header: Arc<Mutex<Option<String>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for HttpsTestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl HttpsTestServer {
    fn client() -> reqwest::Client {
        let cert = reqwest::Certificate::from_pem(TEST_CA).unwrap();
        reqwest::Client::builder()
            .tls_certs_only([cert])
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .unwrap()
    }

    async fn start() -> Self {
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![rustls::pki_types::CertificateDer::from(TEST_CERT.to_vec())],
                rustls::pki_types::PrivatePkcs8KeyDer::from(TEST_KEY.to_vec()).into(),
            )
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("https://{}", listener.local_addr().unwrap());
        let token_calls = Arc::new(AtomicUsize::new(0));
        let last_token_body = Arc::new(Mutex::new(None));
        let last_token_auth_header = Arc::new(Mutex::new(None));

        let origin_clone = origin.clone();
        let token_calls_clone = Arc::clone(&token_calls);
        let last_body_clone = Arc::clone(&last_token_body);
        let last_auth_clone = Arc::clone(&last_token_auth_header);

        let task = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                let origin = origin_clone.clone();
                let token_calls = Arc::clone(&token_calls_clone);
                let last_body = Arc::clone(&last_body_clone);
                let last_auth = Arc::clone(&last_auth_clone);
                tokio::spawn(async move {
                    let Ok(mut stream) = acceptor.accept(socket).await else {
                        return;
                    };
                    let mut buf = Vec::new();
                    let (header_end, content_length) = loop {
                        let mut chunk = [0u8; 4096];
                        let Ok(n) = stream.read(&mut chunk).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            let headers = std::str::from_utf8(&buf[..end]).unwrap_or("");
                            let len = headers
                                .lines()
                                .find_map(|line| {
                                    let (k, v) = line.split_once(':')?;
                                    k.eq_ignore_ascii_case("content-length")
                                        .then(|| v.trim().parse::<usize>().ok())
                                        .flatten()
                                })
                                .unwrap_or(0);
                            break (end + 4, len);
                        }
                    };
                    while buf.len() < header_end + content_length {
                        let mut chunk = [0u8; 4096];
                        let Ok(n) = stream.read(&mut chunk).await else {
                            return;
                        };
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    let headers_str = std::str::from_utf8(&buf[..header_end]).unwrap_or("");
                    let request_line = headers_str.lines().next().unwrap_or("");
                    let path = request_line.split_whitespace().nth(1).unwrap_or("/");
                    let auth_header = headers_str.lines().find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        k.eq_ignore_ascii_case("authorization")
                            .then(|| v.trim().to_owned())
                    });
                    let body = std::str::from_utf8(&buf[header_end..header_end + content_length])
                        .unwrap_or("")
                        .to_owned();

                    let (status, resp_body) = if path == "/.well-known/oauth-authorization-server" {
                        (
                            "200 OK",
                            json!({
                                "issuer": origin,
                                "authorization_endpoint": format!("{origin}/authorize"),
                                "token_endpoint": format!("{origin}/token"),
                                "client_id_metadata_document_supported": true,
                                "code_challenge_methods_supported": ["S256"],
                                "grant_types_supported": ["authorization_code", "refresh_token", "client_credentials"]
                            })
                            .to_string(),
                        )
                    } else if path == "/token" {
                        *last_body.lock().await = Some(body);
                        *last_auth.lock().await = auth_header;
                        let seq = token_calls.fetch_add(1, Ordering::SeqCst) + 1;
                        (
                            "200 OK",
                            json!({
                                "access_token": format!("machine-token-{seq}"),
                                "token_type": "Bearer",
                                "expires_in": 60,
                                "scope": "hooks:write"
                            })
                            .to_string(),
                        )
                    } else {
                        ("404 Not Found", "{}".to_owned())
                    };

                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        Self {
            origin,
            token_calls,
            last_token_body,
            last_token_auth_header,
            task,
        }
    }
}

fn unbound_identity(id: &str, url: &str) -> String {
    credential_identity(id, AuthPurpose::Event, url, url, None, None, None).unwrap()
}

fn unbound_event(id: &str, destination: impl Into<String>) -> AuthContext {
    AuthContext {
        backend_id: id.into(),
        authentication: None,
        destination: destination.into(),
        purpose: AuthPurpose::Event,
        deadline: Instant::now() + std::time::Duration::from_secs(30),
    }
}

fn unauthorized(attempt_id: Option<String>) -> AuthChallenge {
    AuthChallenge {
        status: 401,
        headers: BTreeMap::new(),
        attempt_id,
    }
}

fn test_provider(storage: CredentialStorage) -> super::AuthProviders {
    super::providers(storage, Default::default(), Arc::default(), None)
}

impl KitCredentialStore {
    fn entry(&self) -> super::CredentialEntry {
        self.storage
            .entry(super::NAMESPACE, self.authority.identity())
    }
    async fn save(&self, credentials: StoredCredentials) -> Result<(), String> {
        self.claim()
            .await?
            .commit(super::StoredHookGrant::new(credentials, None)?)
            .await
    }
    async fn load(&self) -> Result<Option<StoredCredentials>, String> {
        Ok(self
            .load_grant()
            .await
            .map_err(|e| e.to_string())?
            .map(|grant| grant.credentials))
    }
}

#[tokio::test]
async fn credential_store_roundtrip_filesystem_and_memory() {
    let dir = tempfile::tempdir().unwrap();
    for storage in [
        CredentialStorage::Memory,
        CredentialStorage::Filesystem(dir.path().join("creds")),
    ] {
        let store = KitCredentialStore::for_hook(&storage, "test-hook", "test-hook-identity");
        assert!(store.load().await.unwrap().is_none());

        let creds = StoredCredentials {
            client_id: "client-1".into(),
            client_secret: None,
            access_token: Some("tok-123".into()),
            refresh_token: Some("ref-456".into()),
            expires_at: Some(9_999_999_999),
            scope: Some("hooks:read".into()),
            issuer: Some("https://issuer.example".into()),
            resource: Some("https://hook.example/ahp".into()),
        };
        store.save(creds.clone()).await.unwrap();
        assert_eq!(store.load().await.unwrap(), Some(creds));

        super::clear_indexed_hook_identities(&storage, "test-hook", None)
            .await
            .unwrap();
        assert!(store.load().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn hook_grants_upgrade_on_mutation_and_reject_malformed_envelopes() {
    let storage = CredentialStorage::Memory;
    let store = KitCredentialStore::for_hook(&storage, "legacy-hook", "legacy-binding");
    let credentials = StoredCredentials {
        client_id: "legacy".into(),
        client_secret: None,
        access_token: Some("token".into()),
        refresh_token: None,
        expires_at: None,
        scope: None,
        issuer: None,
        resource: None,
    };
    let plain = json!(credentials);
    let wrapped = json!({"generation":"attempt", "credentials": credentials, "token_endpoint_auth_method":"client_secret_post"});
    for old in [&plain, &wrapped] {
        let bytes = serde_json::to_vec(old).unwrap();
        store.entry().save(&bytes).unwrap();
        assert_eq!(store.load().await.unwrap().as_ref(), Some(&credentials));
        assert_eq!(*store.entry().load().unwrap().unwrap(), bytes);
        let (_, grant) = store.authority.active_grant().await.unwrap().unwrap();
        if old == &wrapped {
            assert_eq!(grant.generation, "attempt");
            assert_eq!(
                grant.token_endpoint_auth_method.as_deref(),
                Some("client_secret_post")
            );
        }
        let current: Value =
            serde_json::from_slice(&store.entry().load().unwrap().unwrap()).unwrap();
        assert_eq!(current["state"], "active");
        assert_eq!(current["credentials"]["credentials"], plain);
    }
    let mut mixed = wrapped;
    mixed["state"] = json!("active");
    store
        .entry()
        .save(&serde_json::to_vec(&mixed).unwrap())
        .unwrap();
    assert!(store.load().await.is_err());
    assert!(store.authority.active_grant().await.is_err());
}

#[tokio::test]
async fn malformed_history_does_not_block_current_grant_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(dir.path().join("store"));
    let current = KitCredentialStore::for_hook(&storage, "owner", "current");
    let pending = current.claim().await.unwrap();
    let index = storage.entry(super::INDEX_NAMESPACE, "owner");
    index.save(b"malformed").unwrap();
    assert!(
        super::clear_indexed_hook_identities(&storage, "owner", Some("current"))
            .await
            .is_err()
    );
    assert!(current.authority.pending().await.unwrap().is_none());
    assert_eq!(index.load().unwrap().unwrap().as_slice(), b"malformed");
    drop(pending);
}

#[tokio::test]
async fn failed_deletion_preserves_history_but_does_not_block_other_grants() {
    let dir = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(dir.path().join("store"));
    let blocked = KitCredentialStore::for_hook(&storage, "owner", "a");
    let other = KitCredentialStore::for_hook(&storage, "owner", "b");
    let _pending = other.claim().await.unwrap();
    let index = storage.entry(super::INDEX_NAMESPACE, "owner");
    super::record_hook_identity_blocking(&index, blocked.authority.identity()).unwrap();
    let entry = blocked.entry();
    let path = entry.filesystem_path().unwrap();
    std::fs::create_dir(path).unwrap();
    assert!(
        super::clear_indexed_hook_identities(&storage, "owner", None)
            .await
            .is_err()
    );
    assert!(other.authority.pending().await.unwrap().is_none());
    assert!(
        super::indexed_identities(&index)
            .unwrap()
            .contains(blocked.authority.identity())
    );
    std::fs::remove_dir(path).unwrap();
    super::clear_indexed_hook_identities(&storage, "owner", None)
        .await
        .unwrap();
    assert!(index.load().unwrap().is_none());
}

#[test]
fn keychain_notification_is_durable_and_registration_specific() {
    let dir = tempfile::tempdir().unwrap();
    let backend = CredentialStorage::Filesystem(dir.path().join("markers"));
    let entry = backend.entry("ahp-oauth-optin", "first");
    super::publish_revision(&entry).unwrap();
    let revision = super::read_revision(&entry).unwrap();
    assert_ne!(revision, 0);
    super::ensure_opt_in(&entry).unwrap();
    assert_eq!(super::read_revision(&entry), Some(revision));
    super::publish_revision(&entry).unwrap();
    assert_ne!(super::read_revision(&entry).unwrap(), revision);
    assert_eq!(
        super::read_revision(&backend.entry("ahp-oauth-optin", "second")),
        Some(0)
    );
}

#[tokio::test]
async fn resolve_secret_ref_supports_file_and_rejects_invalid_paths() {
    let dir = tempfile::tempdir().unwrap();
    let secret_file = dir.path().join("client.secret");
    std::fs::write(&secret_file, "super-secret-value\n").unwrap();

    let resolved = resolve_secret_ref(&format!("file:{}", secret_file.display()))
        .await
        .unwrap();
    assert_eq!(resolved.as_str(), "super-secret-value");

    assert!(
        resolve_secret_ref("file:relative/secret.txt")
            .await
            .is_err()
    );
    assert!(resolve_secret_ref("env:123INVALID").await.is_err());
    assert!(resolve_secret_ref("unsupported://foo").await.is_err());
}

#[test]
fn credential_identity_distinguishes_fields_and_normalizes_destination_and_scopes() {
    use AuthPurpose::{Event, Upload};
    let url = "https://hooks.example/";
    let key = |purpose, destination: &str, scopes: Option<&[String]>| {
        credential_identity(
            "org.example.a",
            purpose,
            destination,
            url,
            Some("https://issuer.example"),
            Some("cid"),
            scopes,
        )
        .unwrap()
    };
    let scopes = ["read".to_owned()];
    let read = Some(scopes.as_slice());
    let event = key(Event, url, read);
    assert_ne!(event, key(Upload, url, read));
    assert_ne!(event, key(Event, url, Some(&["write".into()])));
    assert_ne!(event, key(Event, "https://other.example/", read));
    assert_eq!(event, key(Event, "https://hooks.example", read));
    assert_eq!(
        key(Event, url, Some(&["a".into(), "b".into()])),
        key(Event, url, Some(&["b".into(), "a".into()]))
    );
    assert_ne!(key(Event, url, None), key(Event, url, Some(&[])));
}

#[tokio::test]
async fn interactive_unbound_hook_oauth_cimd_login_status_and_logout() {
    let (origin, state) = start_mock_oauth_http_server(true).await;
    let dir = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(dir.path().join("creds"));
    let hook_url = format!("{origin}/hooks");
    write_hooks_json(
        dir.path(),
        json!([
            {
                "id": "org.example.cimd",
                "transport": { "type": "http", "url": hook_url },
                "subscriptions": []
            }
        ]),
    );

    // Before login: status reports not signed in, provider yields None.
    let status_before = hook_status(dir.path(), Some("org.example.cimd"), &storage)
        .await
        .unwrap();
    assert!(status_before.contains("not signed in"), "{status_before}");

    let (registration, owners) = super::super::load_registration(dir.path()).unwrap();
    let revisions = super::Preparations::new(
        &storage,
        &owners,
        &super::interactive_login_backend_ids(&registration),
    );
    let revisions = Arc::new(revisions);
    let provider = super::providers(storage.clone(), owners, revisions.clone(), None);
    let ctx = unbound_event("org.example.cimd", hook_url.clone());
    assert!(provider.credential(ctx.clone()).await.unwrap().is_none());

    let origin_for_cb = origin.clone();
    // Drive interactive login via loopback callback (simulating browser redirect).
    let login_output = hook_login_with_handler(
        dir.path(),
        "org.example.cimd",
        &storage,
        HookLoginOptions::default(),
        None,
        move |authorize_url| async move {
            let parsed = url::Url::parse(&authorize_url).unwrap();
            let params: BTreeMap<String, String> = parsed.query_pairs().into_owned().collect();
            assert_eq!(
                params.get("client_id").map(String::as_str),
                Some(crate::oauth::browser::CLIENT_METADATA_URL)
            );
            assert_eq!(
                params.get("code_challenge_method").map(String::as_str),
                Some("S256")
            );
            assert!(params.contains_key("code_challenge"));
            assert_eq!(
                params.get("resource").map(String::as_str),
                Some(hook_url.as_str())
            );
            let redirect_uri = params.get("redirect_uri").unwrap().clone();
            let parsed_redirect = url::Url::parse(&redirect_uri).unwrap();
            assert_eq!(parsed_redirect.path(), "/callback");
            let state_param = params.get("state").unwrap().clone();
            let iss_encoded: String =
                url::form_urlencoded::byte_serialize(origin_for_cb.as_bytes()).collect();
            tokio::spawn(async move {
                let callback = format!(
                    "{redirect_uri}?code=auth-code-xyz&state={state_param}&iss={iss_encoded}"
                );
                let resp = reqwest::get(&callback).await.unwrap();
                assert_eq!(resp.status(), StatusCode::OK);
            });
            Ok(())
        },
    )
    .await
    .unwrap();
    assert!(
        login_output.contains("Authenticated hook `org.example.cimd`"),
        "{login_output}"
    );
    assert_eq!(provider.preparations(&ctx), 0);
    revisions.observe();
    assert_eq!(provider.preparations(&ctx), 1);
    // CIMD was used, so DCR endpoint was NOT called.
    assert!(state.registered_clients.lock().await.is_empty());

    // Provider now returns the persisted Bearer token.
    let cred = provider.credential(ctx.clone()).await.unwrap().unwrap();
    assert_eq!(cred.token, "access-token-1");

    // Status shows signed in with issuer and scopes.
    let status_after = list_hooks(dir.path(), &storage).await.unwrap();
    assert!(status_after.contains("signed in"), "{status_after}");
    assert!(
        status_after.contains("hooks:read hooks:write"),
        "{status_after}"
    );

    // Logout clears credentials.
    let logout_msg = hook_logout(dir.path(), "org.example.cimd", &storage)
        .await
        .unwrap();
    assert!(
        logout_msg.contains("Cleared OAuth credentials"),
        "{logout_msg}"
    );
    assert!(provider.credential(ctx.clone()).await.unwrap().is_none());

    revisions.observe();
    assert_eq!(provider.preparations(&ctx), 2);
    // 401 challenge after logout reports InteractionRequired.
    let challenge_err = provider
        .challenge(ctx, unauthorized(None))
        .await
        .unwrap_err();
    assert_eq!(
        challenge_err.auth_code(),
        Some(AuthErrorCode::InteractionRequired)
    );
}

#[tokio::test]
async fn interactive_unbound_hook_falls_back_to_dcr_when_cimd_unsupported() {
    let (origin, state) = start_mock_oauth_http_server(false).await;
    let dir = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(dir.path().join("creds"));
    let hook_url = format!("{origin}/hooks");
    write_hooks_json(
        dir.path(),
        json!([
            {
                "id": "org.example.dcr",
                "transport": { "type": "http", "url": hook_url },
                "subscriptions": []
            }
        ]),
    );

    hook_login_with_handler(
        dir.path(),
        "org.example.dcr",
        &storage,
        HookLoginOptions::default(),
        None,
        |authorize_url| async move {
            let parsed = url::Url::parse(&authorize_url).unwrap();
            let params: BTreeMap<String, String> = parsed.query_pairs().into_owned().collect();
            assert_eq!(
                params.get("client_id").map(String::as_str),
                Some("dcr-client-123")
            );
            let redirect_uri = params.get("redirect_uri").unwrap().clone();
            let parsed_redirect = url::Url::parse(&redirect_uri).unwrap();
            assert!(
                parsed_redirect.path().starts_with("/callback/"),
                "{}",
                parsed_redirect.path()
            );
            let state_param = params.get("state").unwrap().clone();
            tokio::spawn(async move {
                let callback = format!("{redirect_uri}?code=dcr-code&state={state_param}");
                let resp = reqwest::get(&callback).await.unwrap();
                assert_eq!(resp.status(), StatusCode::OK);
            });
            Ok(())
        },
    )
    .await
    .unwrap();

    assert_eq!(state.registered_clients.lock().await.len(), 1);
    let (_, owners) = super::super::load_registration(dir.path()).unwrap();
    let provider = super::providers(storage, owners, Arc::default(), None);
    let context = unbound_event("org.example.dcr", hook_url);
    let cred = provider.credential(context.clone()).await.unwrap().unwrap();
    assert_eq!(cred.token, "access-token-1");
    provider
        .challenge(context.clone(), unauthorized(Some(cred.attempt_id)))
        .await
        .unwrap();
    assert_eq!(
        provider.credential(context).await.unwrap().unwrap().token,
        "access-token-2"
    );
    let requests = state.token_requests.lock().await;
    assert_eq!(requests.len(), 2);
    for body in requests.iter() {
        assert!(body.contains("client_secret=issued-dcr-secret"));
    }
}

#[tokio::test]
async fn expired_interactive_token_refreshes_automatically_on_credential_and_401() {
    let (origin, state) = start_mock_oauth_http_server(true).await;
    let dir = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(dir.path().join("creds"));
    let hook_url = format!("{origin}/hooks");

    let identity = unbound_identity("org.example.refresh", &hook_url);
    let store = KitCredentialStore::for_hook(&storage, "org.example.refresh", &identity);
    store
        .save(StoredCredentials {
            client_id: "client-refresh".into(),
            client_secret: None,
            access_token: Some("expired-token".into()),
            refresh_token: Some("stored-refresh-token".into()),
            expires_at: Some(1), // already expired
            scope: Some("hooks:read".into()),
            issuer: Some(origin.clone()),
            resource: Some(hook_url.clone()),
        })
        .await
        .unwrap();

    let provider = test_provider(storage.clone());
    let ctx = unbound_event("org.example.refresh", hook_url);

    // Competing sessions share one refresh while a browser upgrade is in flight.
    let pending = store.claim().await.unwrap();
    assert!(store.claim().await.is_err());
    let peer = test_provider(storage.clone());
    let (first, second) = tokio::join!(
        provider.credential(ctx.clone()),
        peer.credential(ctx.clone())
    );
    let cred = first.unwrap().unwrap();
    assert_eq!(second.unwrap().unwrap().attempt_id, cred.attempt_id);
    assert_eq!(cred.token, "access-token-1");
    assert_eq!(state.token_counter.load(Ordering::SeqCst), 1);

    // The challenge retires the token. Only a replay should trigger another exchange.
    provider
        .challenge(ctx.clone(), unauthorized(Some(cred.attempt_id)))
        .await
        .unwrap();
    assert_eq!(state.token_counter.load(Ordering::SeqCst), 1);
    let refreshed = provider.credential(ctx).await.unwrap().unwrap();
    assert_eq!(state.token_counter.load(Ordering::SeqCst), 2);
    assert_eq!(refreshed.token, "access-token-2");
    let mut replacement = store.load().await.unwrap().unwrap();
    replacement.access_token = Some("browser-token".into());
    pending
        .commit(super::StoredHookGrant::new(replacement, None).unwrap())
        .await
        .unwrap();
    assert_eq!(
        store.load().await.unwrap().unwrap().access_token.as_deref(),
        Some("browser-token")
    );
}

#[tokio::test]
async fn only_unavailable_endpoints_and_provisionable_secret_files_are_retryable() {
    let lookup = discovery::EndpointError::Lookup("temporary failure".into());
    assert_eq!(
        lookup.hook_error().auth_code(),
        Some(AuthErrorCode::DiscoveryFailed)
    );
    let private = discovery::validate_oauth_endpoint_resolved("https://10.0.0.1", "issuer")
        .await
        .unwrap_err();
    assert_eq!(
        private.hook_error().auth_code(),
        Some(AuthErrorCode::UntrustedDestination)
    );
    let invalid = super::resolve_runtime_secret("file:relative")
        .await
        .unwrap_err();
    assert_eq!(
        invalid.auth_code(),
        Some(AuthErrorCode::CredentialUnavailable)
    );
}

#[tokio::test]
async fn client_credentials_acquires_token_without_touching_persistent_store() {
    let server = HttpsTestServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let cred_dir = dir.path().join("creds");
    let storage = CredentialStorage::Filesystem(cred_dir.clone());
    let secret_file = dir.path().join("cc.secret");

    let provider = super::providers(
        storage.clone(),
        Default::default(),
        Arc::default(),
        Some(HttpsTestServer::client()),
    );
    let resource = "urn:example:hooks:Read%2FWrite";
    let ctx = AuthContext {
        backend_id: "org.example.machine".into(),
        authentication: Some(json!({
            "type": "oauth",
            "flow": "client_credentials",
            "issuer": server.origin,
            "resource": resource,
            "clientId": "https://svc.example/client.json",
            "clientSecretRef": format!("file:{}", secret_file.display()),
            "scopes": ["hooks:write"]
        })),
        destination: format!("{}/hooks", server.origin),
        purpose: AuthPurpose::Event,
        deadline: Instant::now() + std::time::Duration::from_secs(30),
    };

    let initial = provider.preparations(&ctx);
    let missing = provider.credential(ctx.clone()).await.err().unwrap();
    assert_eq!(missing.auth_code(), Some(AuthErrorCode::ProviderFailed));
    std::fs::write(&secret_file, "my-machine-secret\n").unwrap();
    let cred = provider.credential(ctx.clone()).await.unwrap().unwrap();
    assert_eq!(cred.token, "machine-token-1");
    assert_eq!(server.token_calls.load(Ordering::SeqCst), 1);
    let token_body = server.last_token_body.lock().await.clone().unwrap();
    assert!(
        token_body.contains("grant_type=client_credentials"),
        "{token_body}"
    );
    assert!(token_body.contains("scope=hooks%3Awrite"), "{token_body}");
    assert!(
        url::form_urlencoded::parse(token_body.as_bytes())
            .any(|(key, value)| key == "resource" && value == resource)
    );
    assert!(server.last_token_auth_header.lock().await.is_some());

    // Subsequent call reuses cached in-memory token without hitting /token again.
    let cached = provider.credential(ctx.clone()).await.unwrap().unwrap();
    assert_eq!(cached.token, "machine-token-1");
    assert_eq!(server.token_calls.load(Ordering::SeqCst), 1);

    // Persistent credential directory was never written to.
    assert!(!cred_dir.exists());

    // 401 challenge forces re-acquisition of a fresh machine token.
    provider
        .challenge(ctx.clone(), unauthorized(Some(cached.attempt_id)))
        .await
        .unwrap();
    assert_eq!(server.token_calls.load(Ordering::SeqCst), 1);
    let rotated = provider.credential(ctx.clone()).await.unwrap().unwrap();
    assert_eq!(rotated.token, "machine-token-2");
    assert_eq!(server.token_calls.load(Ordering::SeqCst), 2);
    assert_eq!(provider.preparations(&ctx), initial);
}

#[tokio::test]
async fn static_bearer_and_403_insufficient_scope_behave_as_expected() {
    let dir = tempfile::tempdir().unwrap();
    let secret_file = dir.path().join("bearer.token");

    let provider = test_provider(CredentialStorage::Memory);
    let bearer_ctx = AuthContext {
        backend_id: "org.example.bearer".into(),
        authentication: Some(json!({
            "type": "bearer",
            "tokenRef": format!("file:{}", secret_file.display())
        })),
        destination: "https://hooks.example/events".into(),
        purpose: AuthPurpose::Event,
        deadline: Instant::now() + std::time::Duration::from_secs(30),
    };
    let missing = provider.credential(bearer_ctx.clone()).await.err().unwrap();
    assert_eq!(missing.auth_code(), Some(AuthErrorCode::ProviderFailed));
    std::fs::write(&secret_file, "static-secret-token\n").unwrap();
    let cred = provider.credential(bearer_ctx).await.unwrap().unwrap();
    assert_eq!(cred.token, "static-secret-token");

    // 403 insufficient_scope on an unbound hook parses required scopes.
    let mut headers = BTreeMap::new();
    headers.insert(
        "www-authenticate".into(),
        "Bearer error=\"insufficient_scope\", scope=\"hooks:admin hooks:write\"".into(),
    );
    let unbound_ctx = unbound_event("org.example.unbound", "https://hooks.example/events");
    let err = provider
        .challenge(
            unbound_ctx,
            AuthChallenge {
                status: 403,
                headers,
                attempt_id: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.auth_code(), Some(AuthErrorCode::InteractionRequired));
    assert_eq!(err.required_scopes(), &["hooks:admin", "hooks:write"]);
}

#[tokio::test]
async fn interactive_login_rejects_client_credentials_and_stdio_hooks() {
    let dir = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(dir.path().join("creds"));
    write_hooks_json(
        dir.path(),
        json!([
            {
                "id": "org.example.stdio",
                "transport": { "type": "stdio", "command": "/bin/true", "lifecycle": "persistent" },
                "subscriptions": []
            },
            {
                "id": "org.example.cc",
                "transport": { "type": "http", "url": "https://hooks.example/events" },
                "authentication": {
                    "type": "oauth",
                    "flow": "client_credentials",
                    "issuer": "https://auth.example",
                    "resource": "https://hooks.example/events",
                    "clientId": "svc"
                },
                "subscriptions": []
            }
        ]),
    );

    let err_stdio = hook_login_with_handler(
        dir.path(),
        "org.example.stdio",
        &storage,
        HookLoginOptions::default(),
        None,
        |_| async { Ok(()) },
    )
    .await
    .unwrap_err();
    assert!(err_stdio.contains("stdio"), "{err_stdio}");

    let err_cc = hook_login_with_handler(
        dir.path(),
        "org.example.cc",
        &storage,
        HookLoginOptions::default(),
        None,
        |_| async { Ok(()) },
    )
    .await
    .unwrap_err();
    assert!(err_cc.contains("client_credentials"), "{err_cc}");
}

#[test]
fn probe_headers_resolve_environment_and_do_not_forward_authorization() {
    let backend = |headers: Value| {
        serde_json::from_value::<agenthooksprotocol::Backend>(json!({
            "id": "org.example.probe",
            "transport": {"type": "http", "url": "https://hooks.example", "headers": headers},
            "subscriptions": []
        }))
        .unwrap()
    };
    let configured = backend(
        json!({"Authorization": "omitted", "x-tenant": {"valueEnv":"PATH"}, "x-literal": "configured"}),
    );
    let headers = discovery::probe_headers(&configured).unwrap();
    assert_eq!(
        headers["x-tenant"].as_bytes(),
        std::env::var("PATH").unwrap().as_bytes()
    );
    assert_eq!(headers["x-literal"], "configured");
    assert!(!headers.contains_key("authorization"));
    let unresolved = backend(json!({"x-tenant":{"valueRef":"not-provisioned"}}));
    assert!(discovery::probe_headers(&unresolved).is_err());
}

#[tokio::test]
async fn callback_support_tracks_the_complete_selected_issuer_document() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let incomplete =
        json!({"issuer": origin, "authorization_response_iss_parameter_supported": false});
    let complete = json!({"issuer": origin, "token_endpoint": format!("{origin}/token"),
        "authorization_endpoint": format!("{origin}/authorize"),
        "authorization_response_iss_parameter_supported": true});
    let app = Router::new()
        .route(
            "/.well-known/oauth-authorization-server",
            get(move || async move { Json(incomplete) }),
        )
        .route(
            "/.well-known/openid-configuration",
            get(move || async move { Json(complete) }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = reqwest::Client::new();
    let manager = super::build_manager(&origin, &origin, Some(&client)).unwrap();
    let selected = manager.discover_metadata(Some(&origin)).await.unwrap();
    assert_eq!(
        selected.authorization_response_iss_parameter_supported,
        Some(true)
    );
    server.abort();
}

#[test]
fn probe_uses_only_unambiguous_bearer_metadata_and_preserves_resource_query() {
    let header = "Bearer realm=hooks, resource_metadata \t= \"https://hooks.example/metadata\"";
    assert_eq!(
        extract_bearer_resource_metadata_url([header])
            .unwrap()
            .as_deref(),
        Some("https://hooks.example/metadata")
    );
    let gateway = "Bearer realm=gateway";
    let other = r#"Bearer resource_metadata="https://other.example/metadata""#;
    for sep in [", ", "\n"] {
        let combined = [gateway, header, header].join(sep);
        assert_eq!(
            extract_bearer_resource_metadata_url(combined.lines())
                .unwrap()
                .as_deref(),
            Some("https://hooks.example/metadata")
        );
        let conflicting = [header, other].join(sep);
        assert!(extract_bearer_resource_metadata_url(conflicting.lines()).is_err());
    }
    for malformed in [
        r#"Bearer resource_metadata="https://hooks.example/a", RESOURCE_METADATA="https://hooks.example/b""#,
        r#"Bearer resource_metadata="https://hooks.example/a"junk"#,
        r#"Bearer resource_metadata="https://hooks.example/a"#,
    ] {
        assert!(
            extract_bearer_resource_metadata_url([malformed])
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(
        discovery::query_metadata_url("https://hooks.example/path?a=b%2Fc")
            .unwrap()
            .as_deref(),
        Some("https://hooks.example/.well-known/oauth-protected-resource/path?a=b%2Fc")
    );
    assert_eq!(
        discovery::query_metadata_url("https://hooks.example/path").unwrap(),
        None
    );
}

#[test]
fn endpoint_issuer_prm_cimd_and_scope_validations() {
    // Endpoint validation: rejects remote HTTP, fragments, userinfo, private IPs, and .local.
    assert!(validate_oauth_endpoint("https://auth.example/token?a=1", "token").is_ok());
    assert!(validate_oauth_endpoint("http://auth.example/token", "token").is_err());
    assert!(validate_oauth_endpoint("https://auth.example/token#frag", "token").is_err());
    assert!(validate_oauth_endpoint("https://user:pass@auth.example/token", "token").is_err());
    assert!(validate_oauth_endpoint("https://10.0.0.1/token", "token").is_err());
    assert!(validate_oauth_endpoint("https://169.254.169.254/token", "token").is_err());
    assert!(validate_oauth_endpoint("https://internal.local/token", "token").is_err());

    // Resolved-IP destination policy rejects private/loopback/link-local/IPv4-mapped-IPv6/empty and allows public IPs.
    assert!(validate_resolved_ips(&[], "token").is_err());
    assert!(validate_resolved_ips(&["127.0.0.1:443".parse().unwrap()], "token").is_err());
    assert!(validate_resolved_ips(&["169.254.169.254:443".parse().unwrap()], "token").is_err());
    assert!(validate_resolved_ips(&["10.0.0.1:443".parse().unwrap()], "token").is_err());
    assert!(validate_resolved_ips(&["[::ffff:127.0.0.1]:443".parse().unwrap()], "token").is_err());
    assert!(
        validate_resolved_ips(&["[::ffff:169.254.169.254]:443".parse().unwrap()], "token").is_err()
    );
    assert!(validate_resolved_ips(&["93.184.216.34:443".parse().unwrap()], "token").is_ok());

    // Cross-origin token_endpoint is rejected.
    let cross_origin_meta = agenthooksprotocol::auth::AuthorizationMetadata {
        issuer: "https://auth.example".into(),
        authorization_endpoint: Some("https://auth.example/authorize".into()),
        token_endpoint: "https://evil.example/token".into(),
        registration_endpoint: None,
        jwks_uri: None,
        scopes_supported: None,
        response_types_supported: None,
        grant_types_supported: None,
        token_endpoint_auth_methods_supported: None,
        code_challenge_methods_supported: None,
        client_id_metadata_document_supported: None,
        authorization_response_iss_parameter_supported: None,
    };
    assert!(validate_as_metadata("https://auth.example", &cross_origin_meta, true).is_err());

    // RFC 9110 WWW-Authenticate Bearer-scoped resource_metadata extraction.
    assert_eq!(
        extract_bearer_resource_metadata_url([
            r#"Basic realm="x", resource_metadata="https://evil.example/rm""#
        ])
        .unwrap(),
        None
    );
    assert_eq!(
        extract_bearer_resource_metadata_url([
            r#"Basic realm="x", Bearer realm="ahp", resource_metadata="https://hooks.example/.well-known/oauth-protected-resource""#
        ]).unwrap()
        .as_deref(),
        Some("https://hooks.example/.well-known/oauth-protected-resource")
    );

    // Exact issuer match: rejects trailing-slash difference.
    let mut meta = agenthooksprotocol::auth::AuthorizationMetadata {
        issuer: "https://auth.example/".into(),
        authorization_endpoint: Some("https://auth.example/authorize".into()),
        token_endpoint: "https://auth.example/token".into(),
        registration_endpoint: None,
        jwks_uri: None,
        scopes_supported: None,
        response_types_supported: None,
        grant_types_supported: None,
        token_endpoint_auth_methods_supported: None,
        code_challenge_methods_supported: None,
        client_id_metadata_document_supported: None,
        authorization_response_iss_parameter_supported: None,
    };
    assert!(validate_as_metadata("https://auth.example", &meta, true).is_err());
    assert!(validate_as_metadata("https://auth.example/", &meta, true).is_ok());

    assert!(discovery::validate_issuer("https://auth.example/?tenant=x").is_err());
    let mut machine = meta.clone();
    machine.registration_endpoint = Some("https://unused.example/register".into());
    machine.authorization_endpoint = Some("http://unused.example/authorize".into());
    assert!(validate_as_metadata(&machine.issuer, &machine, false).is_ok());
    let options = HookLoginOptions::default();
    let selection = discovery::LoginRegistration {
        explicit_client_id: Some("kit"),
        options: &options,
        pinned: false,
    };
    assert!(selection.select(&meta).is_err());
    meta.authorization_response_iss_parameter_supported = Some(true);
    assert_eq!(selection.select(&meta).unwrap().as_deref(), Some("kit"));
    machine.grant_types_supported = Some(vec!["client_credentials".into()]);
    assert!(selection.select(&machine).is_err());

    // PRM resource must match expected resource.
    let prm = agenthooksprotocol::auth::ProtectedResourceMetadata {
        resource: "https://other.example/hooks".into(),
        authorization_servers: vec!["https://auth.example".into()],
        scopes_supported: None,
        bearer_methods_supported: None,
        resource_name: None,
        resource_documentation: None,
    };
    assert!(validate_prm_resource("https://hooks.example/hooks", &prm).is_err());
    assert!(validate_prm_resource("https://other.example/hooks", &prm).is_ok());

    // CIMD URL validation: rejects dot segments, root path, non-HTTPS, fragment, userinfo.
    assert!(validate_cimd_url("https://kitagent.dev/oauth/client.json").is_ok());
    for invalid in [
        "HTTPS://kitagent.dev/a/../b",
        "https://@kitagent.dev/a",
        "https://kitagent.dev/a/%2e./b",
    ] {
        assert!(validate_cimd_url(invalid).is_err());
    }
    assert!(validate_cimd_url("https://kitagent.dev/").is_err());
    assert!(validate_cimd_url("http://kitagent.dev/oauth/client.json").is_err());
    assert!(validate_cimd_url("https://kitagent.dev/oauth/../client.json").is_err());
    assert!(validate_cimd_url("https://kitagent.dev/oauth/./client.json").is_err());
    assert!(validate_cimd_url("https://kitagent.dev/oauth/client.json#frag").is_err());
    assert!(validate_cimd_url("https://u:p@kitagent.dev/oauth/client.json").is_err());

    // Scope resolution: enforces preset and RFC 6749 §3.3 grammar.
    let preset = vec!["hooks:read".to_owned(), "hooks:write".to_owned()];
    assert_eq!(
        resolve_effective_scopes(Some(&preset), &["hooks:write".into(), "hooks:read".into()])
            .unwrap(),
        preset
    );
    assert!(resolve_effective_scopes(Some(&preset), &["hooks:admin".into()]).is_err());
    assert!(resolve_effective_scopes(Some(&["read".into(), "read".into()]), &[]).is_err());
    assert!(resolve_effective_scopes(Some(&[]), &["hooks:read".into()]).is_err());
    assert!(resolve_effective_scopes(None, &["bad scope".into()]).is_err());

    // Safe endpoint label omits path, query, userinfo, fragment.
    assert_eq!(
        safe_endpoint_label("https://user:pass@hooks.example:8443/secret/path?token=xyz#frag"),
        "https://hooks.example:8443"
    );
}

#[test]
fn only_definitive_invalid_client_rejections_allow_method_fallback() {
    for (status, code, fallback) in [
        (401, "invalid_client", true),
        (400, "invalid_grant", false),
        (400, "vendor_throttle", false),
        (408, "invalid_client", false),
        (429, "invalid_client", false),
        (503, "invalid_client", false),
    ] {
        let error = agenthooksprotocol::auth::AuthError::TokenEndpoint {
            status,
            error: Some(code.into()),
            retry_after: None,
            refresh: true,
        };
        assert_eq!(
            super::is_invalid_client_error(&error),
            fallback,
            "{status} {code}"
        );
    }
}

#[test]
fn callback_query_parser_validates_state_duplicates_and_rfc9207_iss() {
    // Valid code + state + iss when iss supported.
    assert!(matches!(
        parse_callback_query(
            "code=abc&state=s1&iss=https%3A%2F%2Fauth.example",
            "s1",
            "https://auth.example",
            true,
        ),
        CallbackOutcome::Code(c) if c == "abc"
    ));
    // Missing iss when supported -> Ignore.
    assert!(matches!(
        parse_callback_query("code=abc&state=s1", "s1", "https://auth.example", true),
        CallbackOutcome::Ignore
    ));
    // Mismatched iss -> Ignore.
    assert!(matches!(
        parse_callback_query(
            "code=abc&state=s1&iss=https%3A%2F%2Fevil.example",
            "s1",
            "https://auth.example",
            false,
        ),
        CallbackOutcome::Ignore
    ));
    // Wrong state on error -> Ignore (must not abort pending login).
    assert!(matches!(
        parse_callback_query(
            "error=access_denied&state=wrong",
            "s1",
            "https://auth.example",
            false,
        ),
        CallbackOutcome::Ignore
    ));
    // Matching state on error -> Error.
    assert!(matches!(
        parse_callback_query(
            "error=access_denied&state=s1",
            "s1",
            "https://auth.example",
            false,
        ),
        CallbackOutcome::Error { code, .. } if code == "access_denied"
    ));
    // Repeated state or both code & error -> Ignore.
    assert!(matches!(
        parse_callback_query(
            "code=abc&state=s1&state=s2",
            "s1",
            "https://auth.example",
            false,
        ),
        CallbackOutcome::Ignore
    ));
    assert!(matches!(
        parse_callback_query(
            "code=abc&error=access_denied&state=s1",
            "s1",
            "https://auth.example",
            false,
        ),
        CallbackOutcome::Ignore
    ));
}

#[tokio::test]
async fn expired_unbound_grant_without_refresh_requires_login_instead_of_guest() {
    let dir = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(dir.path().join("creds"));
    let hook_url = "https://hooks.example/events";
    let identity = unbound_identity("org.example.expired", hook_url);
    let store = KitCredentialStore::for_hook(&storage, "org.example.expired", &identity);
    store
        .save(StoredCredentials {
            client_id: "cid".into(),
            client_secret: None,
            access_token: Some("expired-tok".into()),
            refresh_token: None,
            expires_at: Some(1),
            scope: None,
            issuer: Some("https://auth.example".into()),
            resource: Some(hook_url.into()),
        })
        .await
        .unwrap();

    let provider = test_provider(storage);
    let Err(err) = provider
        .credential(unbound_event("org.example.expired", hook_url))
        .await
    else {
        panic!("expected InteractionRequired error");
    };
    assert_eq!(err.auth_code(), Some(AuthErrorCode::InteractionRequired));
}

#[tokio::test]
async fn staged_login_preserves_existing_grant_on_abort_and_logout_clears_retired_grants() {
    let (origin, _state) = start_mock_oauth_http_server(false).await;
    let dir = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(dir.path().join("creds"));
    let hook_url = format!("{origin}/hooks");
    write_hooks_json(
        dir.path(),
        json!([
            {
                "id": "org.example.staged",
                "transport": { "type": "http", "url": hook_url },
                "subscriptions": []
            }
        ]),
    );

    // Seed an existing working grant.
    let identity = unbound_identity("org.example.staged", &hook_url);
    let store = KitCredentialStore::for_hook(
        &storage,
        &super::super::owner_key(dir.path(), "org.example.staged"),
        &identity,
    );
    store
        .save(StoredCredentials {
            client_id: "original-client".into(),
            client_secret: None,
            access_token: Some("working-token".into()),
            refresh_token: Some("working-refresh".into()),
            expires_at: Some(9_999_999_999),
            scope: None,
            issuer: Some(origin.clone()),
            resource: Some(hook_url.clone()),
        })
        .await
        .unwrap();

    // Start a DCR re-login and abort before consent.
    let err = hook_login_with_handler(
        dir.path(),
        "org.example.staged",
        &storage,
        HookLoginOptions::default(),
        None,
        |_auth_url| async { Err("user canceled login".into()) },
    )
    .await
    .unwrap_err();
    assert!(err.contains("user canceled"), "{err}");

    assert!(store.authority.pending().await.unwrap().is_none());
    let retry = store.claim().await.unwrap();
    retry.abandon().await.unwrap();

    // Existing working grant must be completely untouched.
    let preserved = store.load().await.unwrap().unwrap();
    assert_eq!(preserved.client_id, "original-client");
    assert_eq!(preserved.access_token.as_deref(), Some("working-token"));

    // Even an identical binding in another project has a different lease.
    let other = tempfile::tempdir().unwrap();
    let peer = KitCredentialStore::for_hook(
        &storage,
        &super::super::owner_key(other.path(), "org.example.staged"),
        &identity,
    );
    assert!(peer.load().await.unwrap().is_none());
    peer.save(preserved.clone()).await.unwrap();
    let pending = peer.claim().await.unwrap();

    // A malformed replacement URL must not prevent clearing the historical grant.
    write_hooks_json(
        dir.path(),
        json!([
            {
                "id": "org.example.staged",
                "transport": { "type": "http", "url": "not a URL" },
                "subscriptions": []
            }
        ]),
    );
    let msg = hook_logout(dir.path(), "org.example.staged", &storage)
        .await
        .unwrap();
    assert!(msg.contains("Cleared OAuth credentials"), "{msg}");
    assert!(store.load().await.unwrap().is_none());
    assert_eq!(peer.load().await.unwrap(), Some(preserved.clone()));
    pending
        .commit(super::StoredHookGrant::new(preserved, None).unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn list_hooks_continues_past_corrupt_grant_and_redacts_url() {
    let dir = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(dir.path().join("creds"));
    let corrupt_url = "https://corrupt.example/secret-webhook?api_key=leak";
    write_hooks_json(
        dir.path(),
        json!([
            {
                "id": "org.example.corrupt",
                "transport": { "type": "http", "url": corrupt_url },
                "subscriptions": []
            },
            {
                "id": "org.example.healthy",
                "transport": { "type": "stdio", "command": "/bin/true", "lifecycle": "persistent" },
                "subscriptions": []
            }
        ]),
    );
    let identity = unbound_identity("org.example.corrupt", corrupt_url);
    KitCredentialStore::for_hook(
        &storage,
        &super::super::owner_key(dir.path(), "org.example.corrupt"),
        &identity,
    )
    .entry()
    .save(b"not-valid-json")
    .unwrap();

    // Untargeted list continues past the corrupt hook and redacts secret URL path/query.
    let output = list_hooks(dir.path(), &storage).await.unwrap();
    assert!(output.contains("org.example.healthy"), "{output}");
    assert!(output.contains("credential store error"), "{output}");
    assert!(output.contains("https://corrupt.example"), "{output}");
    assert!(!output.contains("secret-webhook"), "{output}");
    assert!(!output.contains("api_key=leak"), "{output}");

    // Targeted status still returns an error for the corrupt hook.
    assert!(
        hook_status(dir.path(), Some("org.example.corrupt"), &storage)
            .await
            .is_err()
    );
}

#[test]
fn configuration_skipped_diagnostics_cover_local_secret_and_client_credentials() {
    use agenthooksprotocol::{
        auth::{AuthErrorCode, AuthRecovery},
        hooks::ConfigurationSkipCode,
    };
    let local_secret_msg = crate::ahp::format_configuration_skipped_fields(
        "org.example.legacy",
        ConfigurationSkipCode::LocalSecret,
        None,
        None,
        true,
    );
    assert!(
        local_secret_msg.contains("local `hooks.json`"),
        "{local_secret_msg}"
    );

    let cc_msg = crate::ahp::format_configuration_skipped_fields(
        "org.example.cc",
        ConfigurationSkipCode::Unavailable,
        Some(AuthErrorCode::InteractionRequired),
        Some(AuthRecovery::Login),
        false,
    );
    assert!(!cc_msg.contains("kit hooks login"), "{cc_msg}");

    let pkce_msg = crate::ahp::format_configuration_skipped_fields(
        "org.example.pkce",
        ConfigurationSkipCode::Unavailable,
        Some(AuthErrorCode::InteractionRequired),
        Some(AuthRecovery::Login),
        true,
    );
    assert!(
        pkce_msg.contains("kit hooks login org.example.pkce"),
        "{pkce_msg}"
    );
}

#[tokio::test]
async fn logout_invalidates_pending_first_login_and_callback_reports_failure() {
    let (origin, _state) = start_mock_oauth_http_server(true).await;
    let dir = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(dir.path().join("creds"));
    let hook_url = format!("{origin}/hooks");
    write_hooks_json(
        dir.path(),
        json!([
            {
                "id": "org.example.firstlogin",
                "transport": { "type": "http", "url": hook_url },
                "subscriptions": []
            }
        ]),
    );

    let root_for_cb = dir.path().to_path_buf();
    let storage_for_cb = storage.clone();
    let origin_for_cb = origin.clone();
    let cb_status = Arc::new(Mutex::new(None::<(StatusCode, String)>));
    let cb_status_clone = Arc::clone(&cb_status);

    let result = hook_login_with_handler(
        dir.path(),
        "org.example.firstlogin",
        &storage,
        HookLoginOptions::default(),
        None,
        move |authorize_url| async move {
            // Run logout while first login is paused at consent (no grant exists yet).
            hook_logout(&root_for_cb, "org.example.firstlogin", &storage_for_cb)
                .await
                .unwrap();

            let parsed = url::Url::parse(&authorize_url).unwrap();
            let params: BTreeMap<String, String> = parsed.query_pairs().into_owned().collect();
            let redirect_uri = params.get("redirect_uri").unwrap().clone();
            let parsed_redirect = url::Url::parse(&redirect_uri).unwrap();
            assert_eq!(parsed_redirect.path(), "/callback");
            let state_param = params.get("state").unwrap().clone();
            let iss_encoded: String =
                url::form_urlencoded::byte_serialize(origin_for_cb.as_bytes()).collect();
            tokio::spawn(async move {
                let callback = format!(
                    "{redirect_uri}?code=auth-code-xyz&state={state_param}&iss={iss_encoded}"
                );
                let resp = reqwest::get(&callback).await.unwrap();
                let status = resp.status();
                let body = resp.text().await.unwrap();
                *cb_status_clone.lock().await = Some((status, body));
            });
            Ok(())
        },
    )
    .await;

    let err = result.unwrap_err();
    assert!(err.contains("expired or was replaced"), "{err}");

    // Grant must NOT be saved after logout.
    let identity = unbound_identity("org.example.firstlogin", &hook_url);
    let store = KitCredentialStore::for_hook(
        &storage,
        &super::super::owner_key(dir.path(), "org.example.firstlogin"),
        &identity,
    );
    assert!(store.load().await.unwrap().is_none());

    // Wait briefly for callback HTTP response to be recorded and verify it was NOT 200 OK.
    for _ in 0..20 {
        if cb_status.lock().await.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let (status, body) = cb_status.lock().await.clone().unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(!body.contains("Authentication successful"), "{body}");
}

#[tokio::test]
async fn delayed_401_does_not_refresh_newer_grant_and_retires_unrenewable_token() {
    let (origin, state) = start_mock_oauth_http_server(true).await;
    let dir = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(dir.path().join("creds"));
    let hook_url = format!("{origin}/hooks");
    let identity = unbound_identity("org.example.delayed", &hook_url);
    let store = KitCredentialStore::for_hook(&storage, "org.example.delayed", &identity);
    store
        .save(StoredCredentials {
            client_id: "cid".into(),
            client_secret: None,
            access_token: Some("fresh-token".into()),
            refresh_token: Some("refresh-1".into()),
            expires_at: Some(9_999_999_999),
            scope: None,
            issuer: Some(origin.clone()),
            resource: Some(hook_url.clone()),
        })
        .await
        .unwrap();

    let provider = test_provider(storage.clone());
    let ctx = unbound_event("org.example.delayed", hook_url.clone());

    // Delayed 401 with an older attempt_id must NOT trigger a refresh.
    provider
        .challenge(ctx.clone(), unauthorized(Some("stale-generation".into())))
        .await
        .unwrap();
    assert_eq!(state.token_counter.load(Ordering::SeqCst), 0);

    // Unexpired grant without refresh_token: 401 with matching attempt_id must retire access_token.
    store
        .save(StoredCredentials {
            client_id: "cid".into(),
            client_secret: None,
            access_token: Some("unrenewable-token".into()),
            refresh_token: None,
            expires_at: Some(9_999_999_999),
            scope: None,
            issuer: Some(origin),
            resource: Some(hook_url),
        })
        .await
        .unwrap();
    let cred = provider.credential(ctx.clone()).await.unwrap().unwrap();
    let err = provider
        .challenge(ctx.clone(), unauthorized(Some(cred.attempt_id)))
        .await
        .unwrap_err();
    assert_eq!(err.auth_code(), Some(AuthErrorCode::InteractionRequired));
    // Next credential() call must NOT reuse the retired token.
    let Err(next_err) = provider.credential(ctx).await else {
        panic!("expected InteractionRequired after token retirement");
    };
    assert_eq!(
        next_err.auth_code(),
        Some(AuthErrorCode::InteractionRequired)
    );
}

#[tokio::test]
async fn unbound_hook_fails_closed_when_filesystem_storage_cannot_be_inspected() {
    let dir = tempfile::tempdir().unwrap();
    let hook_url = "https://anon.example/events";

    // A failed directory inspection is not evidence that a grant is absent.
    let blocked_dir = dir.path().join("not-a-dir");
    std::fs::write(&blocked_dir, b"file-blocking-dir").unwrap();
    let broken_storage = CredentialStorage::Filesystem(blocked_dir);
    let anon_provider = test_provider(broken_storage);
    let ctx = unbound_event("org.example.anon", hook_url);
    assert!(anon_provider.credential(ctx.clone()).await.is_err());

    // 2. Previously authenticated hook in a FRESH process whose existing grant file
    //    is corrupt/unreadable -> fails closed (Err).
    let storage = CredentialStorage::Filesystem(dir.path().join("creds"));
    let identity = unbound_identity("org.example.anon", hook_url);
    KitCredentialStore::for_hook(&storage, "org.example.anon", &identity)
        .entry()
        .save(b"not-json")
        .unwrap();
    let fresh_provider = test_provider(storage);
    assert!(fresh_provider.credential(ctx).await.is_err());
}

#[tokio::test]
async fn refresh_respects_issuer_retry_after_without_blocking_other_hooks() {
    for delay in ["90", "Thu, 01 Jan 2099 00:00:00 GMT"] {
        let (issuer, server) = start_mock_oauth_http_server(true).await;
        let storage = CredentialStorage::Memory;
        let provider = test_provider(storage.clone());
        *server.throttle.lock().await = Some(delay);
        for hook in ["limited", "independent"] {
            let identity = unbound_identity(hook, &server.resource);
            let store = KitCredentialStore::for_hook(&storage, hook, &identity);
            store
                .save(StoredCredentials {
                    client_id: "worker".into(),
                    refresh_token: Some("original".into()),
                    issuer: Some(issuer.clone()),
                    resource: Some(server.resource.clone()),
                    ..Default::default()
                })
                .await
                .unwrap();
            let ctx = unbound_event(hook, server.resource.clone());
            if hook == "limited" {
                for _ in 0..2 {
                    let error = provider.credential(ctx.clone()).await.err().unwrap();
                    assert_eq!(error.auth_code(), Some(AuthErrorCode::ProviderFailed));
                }
                assert_eq!(server.token_counter.load(Ordering::SeqCst), 1);
            } else {
                assert!(provider.credential(ctx).await.unwrap().is_some());
            }
        }
    }
}

#[tokio::test]
async fn cancelled_waiter_preserves_rotation_but_logout_and_login_fence_it() {
    enum DuringRefresh {
        Cancel,
        Shutdown,
        Logout,
        Login,
    }
    use DuringRefresh::{Cancel, Login, Logout, Shutdown};
    for action in [Cancel, Shutdown, Logout, Login] {
        let (issuer, server) = start_mock_oauth_http_server(true).await;
        let dir = tempfile::tempdir().unwrap();
        let storage = CredentialStorage::Filesystem(dir.path().join("credentials"));
        let resource = format!("{issuer}/hooks");
        let identity = unbound_identity("worker", &resource);
        let store = KitCredentialStore::for_hook(&storage, "worker", &identity);
        let provider = test_provider(storage.clone());
        store
            .save(StoredCredentials {
                client_id: "worker".into(),
                client_secret: None,
                access_token: Some("rejected".into()),
                refresh_token: Some("original".into()),
                expires_at: Some(9_999_999_999),
                scope: None,
                issuer: Some(issuer),
                resource: Some(resource.clone()),
            })
            .await
            .unwrap();
        let grant = store.required_grant().await.unwrap();
        let challenge = unauthorized(Some(grant.generation.clone()));
        let ctx = unbound_event("worker", resource.clone());
        let (gate, _, _) = store.lock_current().await.unwrap();
        let mut retirement = provider.challenge(ctx, challenge);
        assert!(futures_util::poll!(&mut retirement).is_pending());
        drop(retirement);
        drop(gate);
        let blocked = server.token_response.lock().await;
        let mut delivery = provider.credential(unbound_event("worker", resource));
        tokio::select! {
            _ = server.token_started.notified() => (),
            _ = &mut delivery => panic!("exchange finished before response"),
        }
        assert!(store.load().await.unwrap().unwrap().access_token.is_none());
        match action {
            Cancel => {
                drop(delivery);
                drop(blocked);
                // Acquiring the same gate waits for publication without driving another refresh.
                let (_gate, _, current) = store.lock_current().await.unwrap();
                assert_eq!(
                    current.credentials.refresh_token.as_deref(),
                    Some("refresh-token-1")
                );
            }
            Shutdown => {
                drop(delivery);
                drop(provider);
                let (_gate, _, current) = store.lock_current().await.unwrap();
                assert_eq!(
                    current.credentials.refresh_token.as_deref(),
                    Some("original")
                );
                drop(blocked);
            }
            Logout => {
                super::clear_indexed_hook_identities(&storage, "worker", None)
                    .await
                    .unwrap();
                drop(blocked);
                assert!(delivery.await.is_err());
                assert!(store.load().await.unwrap().is_none());
            }
            Login => {
                let mut replacement = store.load().await.unwrap().unwrap();
                replacement.refresh_token = Some("new-login".into());
                store.save(replacement).await.unwrap();
                drop(blocked);
                assert!(delivery.await.is_err());
                assert_eq!(
                    store
                        .load()
                        .await
                        .unwrap()
                        .unwrap()
                        .refresh_token
                        .as_deref(),
                    Some("new-login")
                );
            }
        }
    }
}

#[tokio::test]
async fn refresh_requires_an_issuer_bound_to_the_grant_or_configuration() {
    let (_, server) = start_mock_oauth_http_server(true).await;
    let credentials = StoredCredentials {
        client_id: "legacy".into(),
        client_secret: None,
        access_token: None,
        refresh_token: Some("legacy-refresh".into()),
        expires_at: None,
        scope: None,
        issuer: None,
        resource: Some(server.resource.clone()),
    };
    let storage = CredentialStorage::Memory;
    let identity = unbound_identity("legacy", &server.resource);
    let store = KitCredentialStore::for_hook(&storage, "legacy", &identity);
    store.save(credentials).await.unwrap();
    let provider = test_provider(storage);
    let Err(error) = provider
        .credential(unbound_event("legacy", server.resource.clone()))
        .await
    else {
        panic!("refresh accepted a grant without an issuer")
    };
    assert_eq!(error.auth_code(), Some(AuthErrorCode::InteractionRequired));
    assert_eq!(server.token_counter.load(Ordering::SeqCst), 0);
}

#[test]
fn retry_after_prunes_expired_entries_on_new_backoff() {
    let oauth = super::HookOAuth {
        storage: CredentialStorage::Memory,
        owners: super::super::RegistrationOwners::default(),
        preparations: Arc::new(super::Preparations::default()),
        http_client: None,
        machine_slots: super::Sessions::default(),
        refreshes: Arc::default(),
        retirements: Arc::default(),
        retry_after: std::sync::Mutex::default(),
        known_oauth_bindings: std::sync::Mutex::default(),
    };
    let past = tokio::time::Instant::now()
        .checked_sub(std::time::Duration::from_secs(10))
        .unwrap_or_else(tokio::time::Instant::now);
    {
        let mut retries = oauth.retry_after.lock().unwrap();
        for index in 0..super::RETRY_AFTER_PRUNE_MIN {
            retries.entries.insert(format!("stale-{index}"), past);
        }
    }
    let _ = oauth.token_failure(
        "active",
        super::AuthError::TokenEndpoint {
            status: 503,
            error: None,
            retry_after: Some("60".into()),
            refresh: false,
        },
    );
    let retries = oauth.retry_after.lock().unwrap();
    assert_eq!(retries.entries.len(), 1);
    assert!(retries.entries.contains_key("active"));
    assert_eq!(retries.next_prune_len, super::RETRY_AFTER_PRUNE_MIN);
}

#[tokio::test]
async fn cancelled_refresh_waiter_clears_completed_task_from_registry() {
    let (issuer, server) = start_mock_oauth_http_server(true).await;
    let dir = tempfile::tempdir().unwrap();
    let storage = CredentialStorage::Filesystem(dir.path().join("credentials"));
    let resource = format!("{issuer}/hooks");
    let identity = unbound_identity("worker", &resource);
    let store = KitCredentialStore::for_hook(&storage, "worker", &identity);
    let oauth = Arc::new(super::HookOAuth {
        storage: storage.clone(),
        owners: super::super::RegistrationOwners::default(),
        preparations: Arc::new(super::Preparations::default()),
        http_client: None,
        machine_slots: super::Sessions::default(),
        refreshes: Arc::default(),
        retirements: Arc::default(),
        retry_after: std::sync::Mutex::default(),
        known_oauth_bindings: std::sync::Mutex::default(),
    });
    let provider = super::AuthProviders::builder()
        .bearer(agenthooksprotocol::auth::BearerAuth::new(Arc::new(
            super::KitBearerResolver,
        )))
        .oauth(oauth.clone())
        .unbound(oauth.clone())
        .build();
    store
        .save(StoredCredentials {
            client_id: "worker".into(),
            client_secret: None,
            access_token: None,
            refresh_token: Some("original".into()),
            expires_at: None,
            scope: None,
            issuer: Some(issuer),
            resource: Some(resource.clone()),
        })
        .await
        .unwrap();
    let blocked = server.token_response.lock().await;
    let mut delivery = provider.credential(unbound_event("worker", resource));
    tokio::select! {
        _ = server.token_started.notified() => (),
        _ = &mut delivery => panic!("exchange finished before response"),
    }
    assert_eq!(oauth.refreshes.lock().unwrap().len(), 1);
    drop(delivery);
    drop(blocked);
    // Wait for publication to complete, then verify the finished task is removed.
    let (_gate, _, current) = store.lock_current().await.unwrap();
    assert_eq!(
        current.credentials.refresh_token.as_deref(),
        Some("refresh-token-1")
    );
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while !oauth.refreshes.lock().unwrap().is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "cancelled refresh waiter left completed task in refreshes registry"
        );
        tokio::task::yield_now().await;
    }
}
