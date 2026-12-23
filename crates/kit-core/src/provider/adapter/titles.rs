//! A single isolated request, never a change to the conversation's model.
use agentkit_core::{FinishReason, Item, ItemKind, SessionId, TurnId};
use agentkit_loop::ModelTurnResult;

use super::*;
use crate::protocols::acp::usage;
use ProviderKind::{Anthropic, Gemini, OpenAiSubscription, OpenRouter, Speakeasy};

// Only a foreground Speakeasy session establishes the project for its title.
const FALLBACK: [ProviderKind; 4] = [OpenAiSubscription, Gemini, OpenRouter, Anthropic];
const SUBSCRIPTION_MODEL: &str = "gpt-5.4-mini";

fn title_model(provider: ProviderKind, models: &[String]) -> Option<ModelSelection> {
    let candidates: &[&str] = match provider {
        OpenAiSubscription => return None, // Requires authenticated effort discovery.
        Anthropic => &["claude-haiku-4-5", "claude-haiku-4-5-20251001"],
        Gemini => &["gemini-2.5-flash-lite"],
        OpenRouter | Speakeasy => &["google/gemini-2.5-flash-lite", "openai/gpt-5.4-nano"],
    };
    candidates
        .iter()
        .find(|candidate| models.iter().any(|model| model == **candidate))
        .map(|id| ModelSelection::new(provider, *id))
}

impl ApiRoute {
    // Only a successful, live catalog can establish absence. Picker catalogs
    // may contain stale or synthetic entries and can hide discovery errors.
    async fn discover_title(
        &self,
        openrouter_catalog: &OpenRouterCatalogCache,
    ) -> Result<Option<ModelSelection>, ()> {
        tokio::time::timeout(
            Duration::from_secs(3),
            self.title_catalog(openrouter_catalog),
        )
        .await
        .map_err(|_| ())?
        .map_err(|_| ())
    }

    async fn title_catalog(
        &self,
        openrouter_catalog: &OpenRouterCatalogCache,
    ) -> Result<Option<ModelSelection>, String> {
        use crate::provider::{anthropic_catalog, gemini_catalog};
        let (provider, models) = match self {
            Self::Anthropic(credentials) => (
                Anthropic,
                anthropic_catalog::discover(anthropic_catalog::MODELS_URL, credentials.api_key())
                    .await?
                    .into_iter()
                    .map(|m| m.id)
                    .collect(),
            ),
            Self::Gemini(credentials) => (
                Gemini,
                gemini_catalog::discover(gemini_catalog::MODELS_URL, credentials.api_key())
                    .await?
                    .iter()
                    .filter(|m| m.supports_generate_content())
                    .map(|m| m.id().to_owned())
                    .collect(),
            ),
            // Advisory only: the project may still refuse the model. A refusal
            // ends the request; it never authorizes a different project.
            Self::Speakeasy(_) => {
                if let Some(cached) = openrouter_catalog.get(OPENROUTER_MODELS_URL)
                    && let Some(selection) = title_model(Speakeasy, &cached.models)
                {
                    return Ok(Some(selection));
                }
                let generation = openrouter_catalog.begin_live_fetch();
                let live = fetch_model_ids_live(OPENROUTER_MODELS_URL).await?;
                openrouter_catalog.store_live(OPENROUTER_MODELS_URL, live.clone(), generation);
                (Speakeasy, live.models)
            }
            Self::OpenRouter(config) => {
                let url = models_url(&config.base_url).ok_or("no catalog for endpoint")?;
                if let Some(cached) = openrouter_catalog.get(&url)
                    && let Some(selection) = title_model(OpenRouter, &cached.models)
                {
                    return Ok(Some(selection));
                }
                let generation = openrouter_catalog.begin_live_fetch();
                let live = fetch_model_ids_live(&url).await?;
                openrouter_catalog.store_live(&url, live.clone(), generation);
                (OpenRouter, live.models)
            }
        };
        // A completely empty catalog cannot confirm absence for an active
        // provider: some picker parsers discard malformed entries.
        if models.is_empty() {
            return Err("empty model catalog".into());
        }
        Ok(title_model(provider, &models))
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
        let session = self.inner.start_session(config).await?;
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

impl SelectableAdapter {
    async fn subscription_title(
        &self,
        foreground: Option<&str>,
    ) -> Result<Option<TitleAdapter>, ()> {
        if self.inference.get(OpenAiSubscription).is_some() {
            return Err(());
        }
        let config = SubscriptionConfig::new(SUBSCRIPTION_MODEL.into())
            .map_err(|_| ())?
            .with_credential_storage(self.credential_storage.clone());
        // Native subscriptions do not support max_output_tokens. Require low
        // effort, the outer title deadline, and the streamed text limit below.
        let adapter = OpenAiSubscriptionAdapter::new_with_reasoning_effort_and_catalog(
            config,
            Some(ReasoningEffort::Low),
            self.openai_model_catalog.clone(),
        )
        .map_err(|_| ())?;
        let binding =
            tokio::time::timeout(Duration::from_secs(3), adapter.title_binding(foreground))
                .await
                .map_err(|_| ())?
                .map_err(|_| ())?;
        Ok(binding.map(|binding| TitleAdapter {
            inner: KitAdapter::OpenAiSubscription(adapter),
            subscription_binding: Some(binding),
        }))
    }

    async fn api_title(&self, route: &ApiRoute) -> Result<Option<TitleAdapter>, ()> {
        let Some(model) = route.discover_title(&self.openrouter_catalog).await? else {
            return Ok(None);
        };
        let effort = (model.model == "openai/gpt-5.4-nano").then_some(ReasoningEffort::Low);
        let mut inner = route
            .adapter(
                model.model,
                effort,
                self.gemini_non_thinking.clone(),
                self.openrouter_catalog.clone(),
                Some(64),
            )
            .map_err(|_| ())?;
        if let KitAdapter::OpenRouter(adapter) = &mut inner {
            adapter.models_url = None;
        }
        Ok(Some(TitleAdapter {
            inner,
            subscription_binding: None,
        }))
    }

    pub(crate) fn generate_title(
        self: &Arc<Self>,
        cross_provider_fallback: bool,
        accounting: usage::Accounting,
    ) -> impl std::future::Future<Output = Option<String>> + Send + 'static {
        // Register synchronously so even a fast foreground dispatch is seen.
        let mut inputs = self.foreground_route.subscribe();
        let owner = Arc::downgrade(self);
        async move {
            let input = inputs.recv().await.ok()?;
            // Drop the strong adapter reference (and its SessionObserver/writer)
            // before eligibility I/O and title network work.
            let (observer, snapshot, revision) = {
                let active = owner.upgrade()?;
                let observer = active.session_observer();
                let (snapshot, revision) = active.compaction_snapshot().ok()?;
                (observer, snapshot, revision)
            };
            if input.revision != revision {
                return None;
            }
            let eligible = tokio::task::spawn_blocking(move || {
                observer.is_some_and(|observer| observer.can_save_generated_title())
            })
            .await;
            if !matches!(eligible, Ok(true)) {
                return None;
            }
            let provider = snapshot.selection().ok()?.provider;
            tokio::time::timeout(
                std::time::Duration::from_secs(10),
                snapshot.title_on_route(
                    &input.route,
                    provider,
                    &input.prompt,
                    cross_provider_fallback,
                    accounting,
                ),
            )
            .await
            .ok()?
        }
    }

    async fn title_on_route(
        &self,
        route: &ForegroundRoute,
        foreground_provider: ProviderKind,
        prompt: &str,
        cross_provider_fallback: bool,
        accounting: usage::Accounting,
    ) -> Option<String> {
        let primary = match route {
            ForegroundRoute::Unsupported => return None,
            ForegroundRoute::ChatGpt(binding) => self.subscription_title(Some(binding)).await,
            ForegroundRoute::Api(route) => self.api_title(route).await,
        }
        .ok()?;
        if let Some(adapter) = primary {
            return adapter.request_title(prompt, accounting).await;
        }
        if !cross_provider_fallback || foreground_provider == Speakeasy {
            return None;
        }

        // Overlap only fallback discovery, retaining priority order. Workload
        // grants don't provide catalog access; never substitute a local login.
        let mut candidates = futures_util::stream::FuturesOrdered::new();
        for provider in FALLBACK {
            if provider == foreground_provider || self.inference.get(provider).is_some() {
                continue;
            }
            candidates.push_back(async move {
                if provider == OpenAiSubscription {
                    return self.subscription_title(None).await.ok()?;
                }
                let route = ApiRoute::resolve(
                    provider,
                    &self.credential_storage,
                    self.openrouter_api_key.as_ref(),
                )
                .ok()?;
                self.api_title(&route).await.ok()?
            });
        }
        while let Some(candidate) = candidates.next().await {
            if let Some(adapter) = candidate {
                // Never replay the excerpt on another route after dispatch.
                return adapter.request_title(prompt, accounting).await;
            }
        }
        None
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
    async fn title_session_rejects_login_replaced_after_catalog_discovery() {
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

    #[tokio::test]
    async fn title_route_retains_foreground_speakeasy_project_and_key() {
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
        let adapter =
            SelectableAdapter::new_with_credentials(Speakeasy, "test/model", storage.clone())
                .unwrap();
        let mut session = adapter
            .start_session(SessionConfig::new("foreground"))
            .await
            .unwrap();
        login("second", "b");
        let mut inputs = adapter.foreground_route.subscribe();
        session.publish_title_route(&Item::text(ItemKind::User, "admitted"));
        let input = inputs.try_recv().unwrap();
        assert_eq!(input.prompt, "admitted");
        let ForegroundRoute::Api(route) = &input.route else {
            panic!("missing project")
        };
        let title = route
            .adapter(
                "google/gemini-2.5-flash-lite".into(),
                None,
                adapter.gemini_non_thinking,
                adapter.openrouter_catalog,
                Some(64),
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
    async fn discovery_distinguishes_confirmed_absence_from_unavailable_catalogs() {
        use axum::{Router, routing::get};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = Router::new()
            .route(
                "/other/models",
                get(|| async { r#"{"data":[{"id":"other/model"}]}"# }),
            )
            .route("/invalid/models", get(|| async { r#"{"data":[{}]}"# }))
            .route(
                "/match/models",
                get(|| async { r#"{"data":[{"id":"openai/gpt-5.4-nano"}]}"# }),
            );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let route = |path: &str| {
            ApiRoute::OpenRouter(Box::new(
                OpenRouterConfig::new("test", "test/model")
                    .with_base_url(format!("http://{address}/{path}/chat/completions")),
            ))
        };
        let empty = OpenRouterCatalogCache::default();
        assert!(route("missing").discover_title(&empty).await.is_err());
        assert!(route("invalid").discover_title(&empty).await.is_err());
        assert_eq!(route("other").discover_title(&empty).await, Ok(None));
        assert_eq!(
            route("match").discover_title(&empty).await,
            Ok(Some(ModelSelection::new(OpenRouter, "openai/gpt-5.4-nano")))
        );
        server.abort();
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

        // First context-window lookup populates live cache; positive title discovery and
        // second-session context lookup both reuse memory without extra GET /v1/models calls.
        let window = fetch_context_window(&client, &models, "openai/gpt-5.4-nano", &cache)
            .await
            .unwrap();
        assert_eq!(window, 128_000);
        let route = ApiRoute::OpenRouter(Box::new(
            OpenRouterConfig::new("test", "openai/gpt-5.4-nano").with_base_url(base_url.clone()),
        ));
        assert_eq!(
            route.discover_title(&cache).await,
            Ok(Some(ModelSelection::new(OpenRouter, "openai/gpt-5.4-nano")))
        );
        let second_window = fetch_context_window(&client, &models, "openai/gpt-5.4-nano", &cache)
            .await
            .unwrap();
        assert_eq!(second_window, 128_000);
        assert_eq!(requests.load(Ordering::SeqCst), 1);

        // A cached omission (missing model or missing title model) must confirm live so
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
        assert_eq!(
            route.discover_title(&omission_cache).await,
            Ok(Some(ModelSelection::new(OpenRouter, "openai/gpt-5.4-nano")))
        );
        // The live refresh populated the new model + title model, so discover_title hits cache.
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[test]
    fn subscriptions_require_more_than_public_model_ids_and_speakeasy_is_not_a_fallback() {
        assert_eq!(
            title_model(OpenAiSubscription, &[SUBSCRIPTION_MODEL.into()]),
            None
        );
        assert_eq!(FALLBACK.first(), Some(&OpenAiSubscription));
        assert!(!FALLBACK.contains(&Speakeasy));
    }

    #[test]
    fn only_advertised_low_cost_models_qualify() {
        for (provider, id) in [
            (Speakeasy, "google/gemini-2.5-flash-lite"),
            (Gemini, "gemini-2.5-flash-lite"),
            (Anthropic, "claude-haiku-4-5-20251001"),
            (OpenRouter, "openai/gpt-5.4-nano"),
        ] {
            assert_eq!(
                title_model(provider, &[id.into()]),
                Some(ModelSelection::new(provider, id))
            );
            assert!(title_model(provider, &[]).is_none());
            assert!(
                title_model(provider, &["gpt-5.5".into(), format!("{id}-expensive")]).is_none()
            );
        }
        let preferred = "google/gemini-2.5-flash-lite";
        assert_eq!(
            title_model(
                OpenRouter,
                &["openai/gpt-5.4-nano".into(), preferred.into()]
            ),
            Some(ModelSelection::new(OpenRouter, preferred))
        );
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
