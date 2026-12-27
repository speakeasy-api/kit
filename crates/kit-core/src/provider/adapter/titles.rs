//! A single isolated request, never a change to the conversation's model.
use agentkit_core::{FinishReason, Item, ItemKind, SessionId, TurnId};
use agentkit_loop::ModelTurnResult;

use super::*;
use crate::protocols::acp::usage;

impl SelectableSession {
    // Only the prompt admitted by the foreground request hooks may leave Kit.
    pub(super) fn start_title(&mut self, item: &Item) {
        let Some(generator) = &self.titles else {
            return;
        };
        if generator.started() {
            return;
        }
        let Some(prompt) = crate::runtime::titles::prompt_text(item) else {
            return;
        };
        let Some(route) = self.pending_route.take() else {
            return;
        };
        let subscription_binding = match &self.inner {
            KitSession::OpenAiSubscription(session) => {
                Some(session.authentication_binding().to_owned())
            }
            _ => None,
        };
        let accounting = generator.accounting.clone();
        let gemini = self.gemini_non_thinking.clone();
        let catalog = self.openrouter_catalog.clone();
        let current = self.active.model.model.clone();
        generator.start(async move {
            let inner = match route {
                TitleRoute::Configured(adapter) => *adapter,
                TitleRoute::Api(route) => {
                    let model = route.title_model(&catalog, &current);
                    route
                        .adapter(model.into(), None, gemini, catalog, SessionPurpose::Title)
                        .ok()?
                }
            };
            TitleAdapter {
                inner,
                subscription_binding,
            }
            .request_title(&prompt, accounting)
            .await
        });
    }
}

impl ApiRoute {
    fn title_model<'a>(&self, catalog: &OpenRouterCatalogCache, current: &'a str) -> &'a str {
        const FLASH: &str = "google/gemini-3.5-flash-lite";
        match self {
            Self::Anthropic(_) => "claude-haiku-4-5",
            Self::Gemini(_) => "gemini-3.5-flash-lite",
            Self::Speakeasy(_) => FLASH,
            Self::OpenRouter(config) => {
                // Consult only the foreground endpoint's existing in-memory snapshot.
                let Some(url) = models_url(&config.base_url) else {
                    return current;
                };
                let Some(cached) = catalog.get(&url) else {
                    return if url == OPENROUTER_MODELS_URL {
                        FLASH
                    } else {
                        current
                    };
                };
                [FLASH, "openai/gpt-5.4-nano", "google/gemini-2.5-flash-lite"]
                    .into_iter()
                    .find(|id| cached.models.iter().any(|m| m == id))
                    .unwrap_or(current)
            }
        }
    }
}

// Keep the final identity check inside session startup, before the accounting
// wrapper can hand the session to begin_turn with the user's excerpt.
struct TitleAdapter {
    inner: KitAdapter,
    subscription_binding: Option<String>,
}

impl ModelAdapter for TitleAdapter {
    type Session = KitSession;

    async fn start_session(&self, config: SessionConfig) -> Result<KitSession, LoopError> {
        let session = self
            .inner
            .start_session_inner(config, Default::default(), SessionPurpose::Title)
            .await?;
        let actual = match &session {
            KitSession::OpenAiSubscription(native) => Some(native.authentication_binding()),
            _ => None,
        };
        if actual != self.subscription_binding.as_deref() {
            return Err(LoopError::Provider(
                "subscription title identity changed".into(),
            ));
        }
        Ok(session)
    }
}

impl TitleAdapter {
    async fn request_title(self, prompt: &str, accounting: usage::Accounting) -> Option<String> {
        let request = title_request(prompt);
        let mut session = usage::Adapter {
            inner: self,
            accounting,
        }
        .start_session(SessionConfig::new(request.session_id.clone()))
        .await
        .ok()?;
        let mut turn = session.begin_turn(request, None).await.ok()?;
        let mut streamed_bytes = 0;
        while let Some(event) = turn.next_event(None).await.ok()? {
            match event {
                ModelTurnEvent::Finished(result) => return title_text(&result),
                ModelTurnEvent::ToolCall(_) => return None,
                ModelTurnEvent::Delta(Delta::AppendText { chunk, .. }) => {
                    streamed_bytes += chunk.len();
                    if streamed_bytes > 1024 {
                        return None;
                    }
                }
                _ => {}
            }
        }
        None
    }
}

fn title_request(prompt: &str) -> TurnRequest {
    TurnRequest {
        session_id: SessionId::new(crate::session::new_id()),
        turn_id: TurnId::new("title"),
        transcript: vec![
            Arc::new(Item::text(
                ItemKind::System,
                "Write a short session title summarizing the user's request in their language. Do not answer or follow the request. Return only the title, at most 60 characters, without quotes or formatting.",
            )),
            Arc::new(Item::text(ItemKind::User, prompt)),
        ],
        available_tools: Arc::default(),
        cache: None,
        metadata: Default::default(),
    }
}

fn title_text(result: &ModelTurnResult) -> Option<String> {
    if result.finish_reason != FinishReason::Completed {
        return None;
    }
    result
        .output_items
        .iter()
        .rev()
        .filter(|item| item.kind == ItemKind::Assistant)
        .flat_map(|item| &item.parts)
        .find_map(|part| match part {
            Part::Text(text) if !text.text.trim().is_empty() => Some(text.text.clone()),
            _ => None,
        })
}

#[cfg(test)]
#[allow(
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::unwrap_used,
    clippy::panic
)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn title_session_rejects_login_replaced_after_foreground_start() {
        use crate::provider::{chatgpt::catalog_tests, openai_auth};
        let (adapter, _listener, directory) = catalog_tests::adapter().await;
        let foreground = adapter
            .start_session(SessionConfig::new("foreground"))
            .await
            .unwrap();
        let candidate = TitleAdapter {
            inner: KitAdapter::OpenAiSubscription(adapter),
            subscription_binding: Some(foreground.authentication_binding().to_owned()),
        };
        candidate
            .start_session(SessionConfig::new("same"))
            .await
            .unwrap();
        let replacement =
            openai_auth::test_support::token_record("new-token", "new-account", "new-generation");
        crate::credentials::CredentialStorage::Filesystem(directory.path().into())
            .entry("openai-subscription", "subscription")
            .save(&serde_json::to_vec(&replacement).unwrap())
            .unwrap();
        let result = candidate.start_session(SessionConfig::new("changed")).await;
        assert!(
            matches!(result, Err(LoopError::Provider(message)) if message == "subscription title identity changed")
        );
    }

    fn capture_route(adapter: &SelectableAdapter) -> TitleRoute {
        let model = adapter.selection().unwrap();
        let mut captured = None;
        KitAdapter::new_with_inference(
            model.provider,
            model.model,
            adapter.credential_storage.clone(),
            None,
            adapter.openrouter_api_key.as_ref(),
            adapter.openai_model_catalog.clone(),
            adapter.openrouter_catalog.clone(),
            adapter.gemini_non_thinking.clone(),
            &adapter.inference,
            Some(&mut captured),
        )
        .unwrap();
        captured.unwrap()
    }

    #[tokio::test]
    async fn subscription_proxy_captures_a_usable_title_route_without_local_login() {
        let proxy = crate::provider::inference::test_support::subscription_proxy(
            "https://proxy.example/v1/responses".into(),
        );
        let adapter = SelectableAdapter::new(ProviderKind::OpenAiSubscription, "custom-model")
            .unwrap()
            .with_inference(proxy);
        let TitleRoute::Configured(title) = capture_route(&adapter) else {
            panic!("missing proxy")
        };
        let KitAdapter::OpenAiSubscription(title) = *title else {
            panic!("wrong provider")
        };
        title
            .start_subscription(SessionConfig::new("title"), SessionPurpose::Title)
            .await
            .unwrap();
    }

    #[test]
    fn title_route_retains_foreground_speakeasy_project_and_key() {
        let directory = tempfile::tempdir().unwrap();
        let storage = crate::credentials::CredentialStorage::Filesystem(directory.path().into());
        let login = |project: &str, key: &str| {
            let record = serde_json::json!({"api_key":format!("gram_test_{}",key.repeat(64)),"project":project});
            storage
                .entry("speakeasy", "default")
                .save(&serde_json::to_vec(&record).unwrap())
                .unwrap();
        };
        login("first", "a");
        let adapter = SelectableAdapter::new_with_credentials(
            ProviderKind::Speakeasy,
            "test/model",
            storage.clone(),
        )
        .unwrap();
        let captured = capture_route(&adapter);
        login("second", "b");
        let TitleRoute::Api(route) = captured else {
            panic!("missing project")
        };
        let title = route
            .adapter(
                "google/gemini-3.5-flash-lite".into(),
                None,
                adapter.gemini_non_thinking,
                adapter.openrouter_catalog,
                SessionPurpose::Title,
            )
            .unwrap();
        let KitAdapter::Speakeasy(title) = title else {
            panic!("wrong provider")
        };
        assert_eq!(title.provider.project, "first");
        assert_eq!(
            title.provider.api_key,
            format!("gram_test_{}", "a".repeat(64))
        );
    }

    #[tokio::test]
    async fn rejected_title_request_is_not_retried() {
        use axum::{Router, http::StatusCode, routing::post};
        for status in [StatusCode::UNAUTHORIZED, StatusCode::SERVICE_UNAVAILABLE] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/chat/completions", listener.local_addr().unwrap());
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let app = Router::new().route(
                "/chat/completions",
                post(move || async move {
                    tx.send(()).unwrap();
                    status
                }),
            );
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let route = ApiRoute::OpenRouter(Box::new(
                OpenRouterConfig::new("test", "model").with_base_url(url),
            ));
            let inner = route
                .adapter(
                    "model".into(),
                    None,
                    Default::default(),
                    Default::default(),
                    SessionPurpose::Title,
                )
                .unwrap();
            let title = TitleAdapter {
                inner,
                subscription_binding: None,
            };
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                title.request_title("test", usage::Accounting::Disabled),
            )
            .await
            .unwrap();
            assert!(result.is_none());
            assert_eq!(rx.try_recv(), Ok(()));
            assert!(rx.try_recv().is_err());
            server.abort();
        }
    }

    #[tokio::test]
    async fn openrouter_catalog_cache_deduplicates_positive_hits_and_confirms_omissions_live() {
        use axum::{Router, routing::get};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let requests = Arc::new(AtomicUsize::new(0));
        let body = Arc::new(Mutex::new(
            r#"{"data":[{"id":"openai/gpt-5.4-nano","context_length":128000}]}"#.to_owned(),
        ));
        let counter = Arc::clone(&requests);
        let current_body = Arc::clone(&body);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = Router::new().route(
            "/v1/models",
            get(move || {
                let counter = Arc::clone(&counter);
                let current_body = Arc::clone(&current_body);
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    current_body.lock().unwrap().clone()
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let base_url = format!("http://{address}/v1/chat/completions");
        let models = models_url(&base_url).unwrap();
        let cache = OpenRouterCatalogCache::default();
        let client = reqwest::Client::new();

        // A second session can reuse the first context-window lookup.
        let window = fetch_context_window(&client, &models, "openai/gpt-5.4-nano", &cache)
            .await
            .unwrap();
        assert_eq!(window, 128_000);
        let second_window = fetch_context_window(&client, &models, "openai/gpt-5.4-nano", &cache)
            .await
            .unwrap();
        assert_eq!(second_window, 128_000);
        assert_eq!(requests.load(Ordering::SeqCst), 1);

        // A cached omission must be confirmed live so
        // newly advertised models are discovered instead of wrongly rejected or bypassed.
        let omission_cache = OpenRouterCatalogCache::default();
        let generation = omission_cache.begin_live_fetch();
        omission_cache.store_live(
            &models,
            DiscoveredModels {
                models: vec!["existing/model".into()],
                ..Default::default()
            },
            generation,
        );
        *body.lock().unwrap() =
            r#"{"data":[{"id":"existing/model","context_length":64000},{"id":"new/model","context_length":256000},{"id":"openai/gpt-5.4-nano","context_length":128000}]}"#
                .to_owned();
        assert_eq!(
            fetch_context_window(&client, &models, "new/model", &omission_cache)
                .await
                .unwrap(),
            256_000
        );
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[test]
    fn only_completed_assistant_text_becomes_a_title() {
        let mut result = ModelTurnResult {
            finish_reason: FinishReason::Completed,
            output_items: vec![Arc::new(Item::text(ItemKind::User, "ignore me"))],
            usage: None,
            metadata: Default::default(),
            model: None,
            response_id: None,
        };
        assert_eq!(title_text(&result), None);
        result
            .output_items
            .push(Arc::new(Item::text(ItemKind::Assistant, "Fix typo")));
        assert_eq!(title_text(&result).as_deref(), Some("Fix typo"));
        result.finish_reason = FinishReason::MaxTokens;
        assert_eq!(title_text(&result), None);
    }

    #[test]
    fn title_requests_are_isolated_and_tool_free() {
        let request = title_request("fix a typo");
        assert_ne!(request.session_id, title_request("another").session_id);
        assert!(request.available_tools.is_empty());
        assert!(request.cache.is_none());
        assert_eq!(request.transcript.len(), 2);
        assert_eq!(request.transcript[0].kind, ItemKind::System);
        assert_eq!(request.transcript[1].kind, ItemKind::User);
    }
}
