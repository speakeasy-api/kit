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

pub(in crate::provider) async fn adapter()
-> (OpenAiSubscriptionAdapter, TcpListener, tempfile::TempDir) {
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
    assert_eq!(
        session
            .context_window
            .value
            .get()
            .and_then(|model| model.window),
        Some(272_000)
    );
}

#[tokio::test]
async fn title_catalog_requires_matching_login_and_advertised_low_effort() {
    let (mut adapter, listener, _directory) = adapter().await;
    adapter.config.model = "gpt-5.4-mini".into();
    adapter.reasoning_effort = Some(ReasoningEffort::Low);
    let record = auth::test_support::token_record("loopback-only", "account", "generation");
    let binding = binding_string(&record.binding().unwrap());
    let low = r#"{"models":[{"slug":"gpt-5.4-mini","visibility":"list","supported_reasoning_levels":[{"effort":"low"}]}]}"#;
    // Mismatched foreground binding fails before touching the network.
    assert!(adapter.title_binding(Some("another-login")).await.is_err());
    for (expected, catalog, eligible) in [
        (Some(binding.as_str()), low, Some(true)),
        (None, low, Some(true)),
        (Some(binding.as_str()), CATALOG, Some(false)),
        (
            None,
            r#"{"models":[{"slug":"gpt-5.4-mini","visibility":"list","supported_reasoning_levels":[{"effort":"high"}]}]}"#,
            Some(false),
        ),
        (
            None,
            r#"{"models":[{"slug":"gpt-5.4-mini","visibility":"list"}]}"#,
            None,
        ),
    ] {
        let (result, ()) = tokio::join!(adapter.title_binding(expected), async {
            respond(request(&listener).await, "200 OK", catalog).await;
        });
        assert_eq!(
            result.ok(),
            eligible.map(|available| available.then(|| binding.clone()))
        );
    }
}

#[tokio::test]
async fn title_catalog_reuses_fresh_live_cache_and_refreshes_disk_cache() {
    let (adapter, listener, directory) = adapter().await;
    let record = auth::test_support::token_record("loopback-only", "account", "generation");
    let credential_binding = record.binding().unwrap();
    let binding = binding_string(&credential_binding);
    let body = r#"{"models":[{"slug":"gpt-5.4","context_window":272000,"visibility":"list"},{"slug":"gpt-5.4-mini","visibility":"list","supported_reasoning_levels":[{"effort":"low"}]}]}"#;

    // Populate the shared catalog cache via a live foreground fetch.
    let (catalog, ()) = tokio::join!(adapter.model_catalog(), async {
        respond(request(&listener).await, "200 OK", body).await;
    });
    assert!(!catalog.unwrap().from_disk);

    // Title discovery sharing the same cache reuses the fresh live catalog with no HTTP call.
    let mut title_adapter = OpenAiSubscriptionAdapter::new_with_reasoning_effort_and_catalog(
        SubscriptionConfig::new("gpt-5.4-mini".into())
            .unwrap()
            .with_credential_storage(adapter.config.credential_storage.clone()),
        Some(ReasoningEffort::Low),
        adapter.model_catalog.clone(),
    )
    .unwrap();
    title_adapter.catalog_client.endpoint = adapter.catalog_client.endpoint.clone();
    assert_eq!(
        title_adapter.title_binding(Some(&binding)).await.unwrap(),
        Some(binding.clone())
    );

    // A disk-backed (from_disk = true) cached entry must not satisfy title discovery without
    // a live fetch; once refreshed live, the upgraded cache serves subsequent title calls.
    let disk_catalog =
        CachedSubscriptionCatalog::from(adapter.model_catalog.cached().unwrap().unwrap().as_ref())
            .into_catalog();
    assert!(disk_catalog.from_disk);
    adapter
        .model_catalog
        .publish_if_same_binding(
            &credential_binding,
            Arc::new(disk_catalog),
            super::super::catalog_cache::now_secs(),
        )
        .await;
    let (refreshed, ()) = tokio::join!(title_adapter.title_binding(Some(&binding)), async {
        respond(request(&listener).await, "200 OK", body).await;
    });
    assert_eq!(refreshed.unwrap(), Some(binding.clone()));
    assert_eq!(
        title_adapter.title_binding(Some(&binding)).await.unwrap(),
        Some(binding)
    );

    // Credential replacement invalidates the previous binding's live cache.
    let replacement =
        auth::test_support::token_record("new-token", "new-account", "new-generation");
    let new_binding = binding_string(&replacement.binding().unwrap());
    crate::credentials::CredentialStorage::Filesystem(directory.path().into())
        .entry("openai-subscription", "subscription")
        .save(&serde_json::to_vec(&replacement).unwrap())
        .unwrap();
    let (replaced, ()) = tokio::join!(title_adapter.title_binding(Some(&new_binding)), async {
        respond(request(&listener).await, "200 OK", body).await;
    });
    assert_eq!(replaced.unwrap(), Some(new_binding));
}

#[tokio::test]
async fn title_cache_confirms_omissions_live_and_published_reads_are_binding_scoped() {
    let (adapter, listener, _directory) = adapter().await;
    let record = auth::test_support::token_record("loopback-only", "account", "generation");
    let credential_binding = record.binding().unwrap();
    let binding = binding_string(&credential_binding);

    // Seed cache with a live catalog that omits gpt-5.4-mini.
    let (catalog, ()) = tokio::join!(adapter.model_catalog(), async {
        respond(request(&listener).await, "200 OK", CATALOG).await;
    });
    assert!(catalog.is_ok());

    // Published snapshot reads succeed even while the async entry mutex is held,
    // and `cached_for_binding` only exposes catalogs for the matching binding.
    let _held = adapter.model_catalog.entry.lock().await;
    assert!(adapter.model_catalog.cached().unwrap().is_some());
    assert!(adapter.model_catalog.cached_for_binding(&binding).is_some());
    assert!(
        adapter
            .model_catalog
            .cached_for_binding("other-account:other-generation")
            .is_none()
    );
    drop(_held);

    // Cached omission must confirm live and pick up newly advertised title model.
    let mut title_adapter = OpenAiSubscriptionAdapter::new_with_reasoning_effort_and_catalog(
        SubscriptionConfig::new("gpt-5.4-mini".into())
            .unwrap()
            .with_credential_storage(adapter.config.credential_storage.clone()),
        Some(ReasoningEffort::Low),
        adapter.model_catalog.clone(),
    )
    .unwrap();
    title_adapter.catalog_client.endpoint = adapter.catalog_client.endpoint.clone();
    let with_title = r#"{"models":[{"slug":"gpt-5.4","context_window":272000,"visibility":"list"},{"slug":"gpt-5.4-mini","visibility":"list","supported_reasoning_levels":[{"effort":"low"}]}]}"#;
    let (result, ()) = tokio::join!(title_adapter.title_binding(Some(&binding)), async {
        respond(request(&listener).await, "200 OK", with_title).await;
    });
    assert_eq!(result.unwrap(), Some(binding));
}

#[tokio::test]
async fn empty_background_refresh_preserves_usable_catalog_and_retries() {
    let (adapter, listener, _directory) = adapter().await;
    let record = auth::test_support::token_record("loopback-only", "account", "generation");
    let credential_binding = record.binding().unwrap();

    // Seed a usable live catalog first, then mark its timestamp stale so the next
    // lookup triggers a background refresh.
    let (initial, ()) = tokio::join!(adapter.model_catalog(), async {
        respond(request(&listener).await, "200 OK", CATALOG).await;
    });
    let initial = initial.unwrap();
    let stale_ts = super::super::catalog_cache::now_secs()
        .saturating_sub(super::super::catalog_cache::FRESH_TTL.as_secs() + 60);
    adapter
        .model_catalog
        .publish_if_same_binding(&credential_binding, Arc::clone(&initial), stale_ts)
        .await;

    // Background refresh returns an empty listing: usable snapshot stays intact
    // and `refreshing` is cleared so a subsequent lookup retries.
    let (first_stale, ()) = tokio::join!(adapter.model_catalog(), async {
        respond(request(&listener).await, "200 OK", r#"{"models":[]}"#).await;
    });
    assert_eq!(first_stale.unwrap().visible_models(), vec!["gpt-5.4"]);
    for _ in 0..50 {
        let still_refreshing = adapter
            .model_catalog
            .entry
            .lock()
            .await
            .as_ref()
            .is_some_and(|e| e.refreshing);
        if !still_refreshing {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !adapter
            .model_catalog
            .entry
            .lock()
            .await
            .as_ref()
            .unwrap()
            .refreshing
    );

    // Subsequent lookup triggers a retry and publishes the recovered catalog.
    let recovered =
        r#"{"models":[{"slug":"gpt-5.5","context_window":272000,"visibility":"list"}]}"#;
    let (_second_stale, ()) = tokio::join!(adapter.model_catalog(), async {
        respond(request(&listener).await, "200 OK", recovered).await;
    });
    for _ in 0..50 {
        if adapter
            .model_catalog
            .cached()
            .unwrap()
            .is_some_and(|c| c.visible_models.iter().any(|m| m == "gpt-5.5"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        adapter
            .model_catalog
            .cached()
            .unwrap()
            .unwrap()
            .visible_models
            .iter()
            .any(|m| m == "gpt-5.5")
    );
}

#[tokio::test]
async fn overlapping_catalog_prefetch_coalesces_with_session_start_into_single_request() {
    let (mut adapter, listener, _directory) = adapter().await;
    adapter.reasoning_effort = Some(ReasoningEffort::High);
    let body = r#"{"models":[{"slug":"gpt-5.4","context_window":272000,"visibility":"list","supported_reasoning_levels":[{"effort":"high"}]}]}"#;

    // Start a prefetch task sharing the same SubscriptionModelCatalogCache, then
    // start a session while that HTTP request is still in flight. Both must share
    // the single OnceCell fetch (exactly one HTTP GET arrives on `listener`).
    let prefetch_adapter = adapter.clone();
    let prefetch = tokio::spawn(async move { prefetch_adapter.prefetch_native_catalog().await });
    let incoming = request(&listener).await;
    let start = tokio::spawn(async move {
        adapter
            .start_session(SessionConfig::new("coalesced-start"))
            .await
    });
    tokio::task::yield_now().await;
    respond(incoming, "200 OK", body).await;

    assert!(prefetch.await.unwrap().is_ok());
    assert!(start.await.unwrap().is_ok());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err(),
        "no second catalog HTTP request should be sent"
    );
}

#[tokio::test]
async fn prefetch_subscription_catalog_triggers_for_configured_ultra_mode_without_explicit_effort()
{
    let adapter = crate::provider::SelectableAdapter::new_with_credentials_and_effort(
        crate::provider::ProviderKind::OpenAiSubscription,
        "gpt-5.4",
        crate::credentials::CredentialStorage::Filesystem(
            tempfile::tempdir().unwrap().path().to_path_buf(),
        ),
        None,
    )
    .unwrap();
    assert!(
        adapter
            .prefetch_subscription_catalog(None, Default::default())
            .is_none()
    );
    let ultra = crate::ExecutionModes {
        ultra: true,
        persistent: false,
    };
    adapter.select_execution_modes(ultra).unwrap();
    let guard = adapter.prefetch_subscription_catalog(None, adapter.execution_modes().unwrap());
    assert!(guard.is_some());
    drop(guard);
}

#[tokio::test]
async fn effort_validation_on_cold_start_and_resume() {
    use crate::provider::{ModelSelection, ProviderKind, SelectableAdapter, inference};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let instances = inference::test_support::subscription_proxy(format!(
        "http://{}/responses",
        listener.local_addr().unwrap()
    ));
    let provider = ProviderKind::OpenAiSubscription;
    let create = |effort| {
        SelectableAdapter::new_with_credentials_and_effort(
            provider,
            "a",
            Default::default(),
            Some(effort),
        )
        .unwrap()
        .with_inference(instances.clone())
    };
    let body = r#"{"models":[{"slug":"a","supported_reasoning_levels":[{"effort":"xhigh"}]},
                          {"slug":"b","supported_reasoning_levels":[]}]}"#;
    let reply = async |status: &str| respond(request(&listener).await, status, body).await;
    let explicit = create(ReasoningEffort::High);
    let (rejected, ()) = tokio::join!(
        explicit.start_session(SessionConfig::new("explicit")),
        reply("200 OK")
    );
    assert!(rejected.is_err());
    assert_eq!(
        explicit.reasoning_effort().unwrap(),
        Some(ReasoningEffort::High)
    );

    let resumed = create(ReasoningEffort::High).with_repair_inherited_effort(true);
    let (result, ()) = tokio::join!(
        resumed.start_session(SessionConfig::new("resumed")),
        reply("200 OK")
    );
    result.unwrap();
    assert_eq!(resumed.reasoning_effort().unwrap(), None);
    let xhigh = ReasoningEffort::from_id("xhigh").unwrap().unwrap();
    assert_eq!(resumed.reasoning_efforts(), [xhigh]);
    resumed.select_reasoning_effort(Some(xhigh)).unwrap();
    assert!(resumed.select(ModelSelection::new(provider, "b")).is_err());
    assert_eq!(resumed.selection().unwrap().model, "a");
    assert_eq!(resumed.reasoning_effort().unwrap(), Some(xhigh));
    resumed.select_reasoning_effort(None).unwrap();
    resumed.select(ModelSelection::new(provider, "b")).unwrap();
    assert!(resumed.reasoning_efforts().is_empty());

    let saved = create(xhigh);
    let (failed, ()) = tokio::join!(
        saved.start_session(SessionConfig::new("failed")),
        reply("503 Service Unavailable")
    );
    assert!(failed.is_err());
    assert_eq!(saved.reasoning_effort().unwrap(), Some(xhigh));
    let (retry, ()) = tokio::join!(
        saved.start_session(SessionConfig::new("retry")),
        reply("200 OK")
    );
    retry.unwrap();
    assert_eq!(saved.reasoning_effort().unwrap(), Some(xhigh));

    let inherited = create(xhigh).with_repair_inherited_effort(true);
    let (attached, ()) = tokio::join!(
        inherited.start_session(SessionConfig::new("offline")),
        reply("503 Service Unavailable")
    );
    drop(attached.unwrap());
    assert_eq!(inherited.reasoning_effort().unwrap(), None);
}

#[tokio::test]
async fn rediscovery_blocks_an_unsupported_effort_before_the_next_turn() {
    use crate::provider::{ProviderKind, SelectableAdapter, inference};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let adapter = SelectableAdapter::new_with_credentials_and_effort(
        ProviderKind::OpenAiSubscription,
        "a",
        Default::default(),
        Some(ReasoningEffort::High),
    )
    .unwrap()
    .with_inference(inference::test_support::subscription_proxy(format!(
        "http://{}/responses",
        listener.local_addr().unwrap()
    )));
    let (session, ()) = tokio::join!(adapter.start_session(SessionConfig::new("late")), async {
        respond(request(&listener).await, "503 Service Unavailable", "").await;
    });
    let mut session = session.unwrap();
    respond(
        request(&listener).await,
        "200 OK",
        r#"{"models":[{"slug":"a","supported_reasoning_levels":[]}]}"#,
    )
    .await;
    tokio::time::timeout(WAIT, async {
        while !adapter.reasoning_efforts().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let turn = TurnRequest {
        session_id: agentkit_core::SessionId::new("late"),
        turn_id: agentkit_core::TurnId::new("first"),
        transcript: vec![],
        available_tools: Arc::default(),
        cache: None,
        metadata: Default::default(),
    };
    let error = session.begin_turn(turn, None).await.err().unwrap();
    assert!(error.to_string().contains("/effort default"));
    adapter.select_reasoning_effort(None).unwrap();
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
                    {"effort":"X-Experimental"},{"effort":"experimental_reasoning_effort_v123"},
                    {"effort":"low"},{"effort":"xhigh"}]},
                {"slug":"other","supported_reasoning_levels":[]},
                {"slug":"legacy"}
            ]}"#,
        )
        .await;
    });
    drop(session.unwrap());
    let levels = adapter.model_catalog.efforts("gpt-5.4").unwrap();
    assert_eq!(
        levels
            .iter()
            .map(ReasoningEffort::wire_id)
            .collect::<Vec<_>>(),
        [
            "xhigh",
            "default",
            "X-Experimental",
            "experimental_reasoning_effort_v123",
            "low"
        ]
    );
    assert_eq!(levels[1].as_str(), "wire:default");
    for level in levels {
        assert_eq!(
            ReasoningEffort::from_id(level.as_str()).unwrap(),
            Some(level)
        );
    }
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
    let wall_started = std::time::Instant::now();
    tokio::time::pause();
    let virtual_started = tokio::time::Instant::now();
    let lookup = tokio::time::timeout(MODEL_CATALOG_BACKGROUND_TIMEOUT, adapter.model_catalog())
        .await
        .expect("foreground lookup waited for background discovery");
    assert!(lookup.is_err());
    assert!(virtual_started.elapsed() < MODEL_CATALOG_AUTH_TIMEOUT * 2);
    tokio::time::resume();
    assert!(wall_started.elapsed() < MODEL_CATALOG_AUTH_TIMEOUT * 2);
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

#[tokio::test]
async fn execution_modes_only_use_confirmed_model_capabilities() {
    let (adapter, _listener, _directory) = adapter().await;
    let both = crate::ExecutionModes {
        ultra: true,
        persistent: true,
    };
    let ultra = crate::ExecutionModes {
        ultra: true,
        persistent: false,
    };
    let persistent = crate::ExecutionModes {
        ultra: false,
        persistent: true,
    };
    for (modes, levels, preferred, expected) in [
        (both, vec!["persistent", "max"], "max", Some("disabled")),
        (persistent, vec!["disabled", "high"], "high", None),
        (both, vec!["xhigh", "max", "high"], "high", Some("high")),
        (ultra, vec!["xhigh", "max", "high"], "low", Some("max")),
        (ultra, vec!["xhigh", "high"], "ultra", Some("xhigh")),
        (ultra, vec!["high", "medium"], "max", Some("high")),
        (ultra, vec!["persistent", "medium"], "persistent", None),
    ] {
        let levels: Vec<_> = levels
            .into_iter()
            .map(|id| serde_json::json!({"effort": id}))
            .collect();
        let catalog = parse_model_catalog(&serde_json::json!({"models":[{
            "slug": "gpt-5.4",
            "supported_reasoning_levels": levels,
            "multi_agent_reasoning_effort": preferred,
        }]}))
        .unwrap();
        let effort = adapter
            .clone()
            .with_execution_modes(modes)
            .resolve_effort(async { Ok(Arc::new(catalog)) })
            .await
            .unwrap();
        assert_eq!(effort.as_ref().map(ReasoningEffort::wire_id), expected);
    }
}

#[tokio::test]
async fn execution_modes_defer_to_explicit_effort_and_default_on_outage() {
    let (adapter, _listener, _directory) = adapter().await;
    assert_eq!(
        adapter
            .resolve_effort(async { panic!("default must skip lookup") })
            .await
            .unwrap(),
        None
    );
    let mut adapter = adapter.with_execution_modes(crate::ExecutionModes {
        ultra: true,
        persistent: true,
    });
    assert_eq!(
        adapter
            .resolve_effort(async { Err(protocol("offline")) })
            .await
            .unwrap(),
        None
    );
    let catalog = Arc::new(
        parse_model_catalog(&serde_json::json!({"models":[{
            "slug": "gpt-5.4",
            "supported_reasoning_levels": [{"effort":"low"},{"effort":"persistent"}]
        }]}))
        .unwrap(),
    );
    adapter.reasoning_effort = Some(ReasoningEffort::ProviderDefault);
    assert_eq!(
        adapter
            .resolve_effort(async { panic!("explicit default must skip mode hints") })
            .await
            .unwrap(),
        None
    );
    adapter.reasoning_effort = Some(ReasoningEffort::Low);
    assert_eq!(
        adapter
            .resolve_effort(async { Ok(catalog.clone()) })
            .await
            .unwrap(),
        Some(ReasoningEffort::Low)
    );
    adapter.reasoning_effort = Some(ReasoningEffort::High);
    assert!(adapter.resolve_effort(async { Ok(catalog) }).await.is_err());
}
