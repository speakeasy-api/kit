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
    async fn discover_title(&self) -> Result<Option<ModelSelection>, ()> {
        tokio::time::timeout(Duration::from_secs(3), self.title_catalog())
            .await
            .map_err(|_| ())?
            .map_err(|_| ())
    }

    async fn title_catalog(&self) -> Result<Option<ModelSelection>, String> {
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
            Self::Speakeasy(_) => (
                Speakeasy,
                fetch_model_ids_live(OPENROUTER_MODELS_URL).await?.models,
            ),
            Self::OpenRouter(config) => {
                let url = models_url(&config.base_url).ok_or("no catalog for endpoint")?;
                (OpenRouter, fetch_model_ids_live(&url).await?.models)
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
        let adapter = OpenAiSubscriptionAdapter::new_with_reasoning_effort(
            config,
            Some(ReasoningEffort::Low),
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
        let Some(model) = route.discover_title().await? else {
            return Ok(None);
        };
        let effort = (model.model == "openai/gpt-5.4-nano").then_some(ReasoningEffort::Low);
        let mut inner = route
            .adapter(
                model.model,
                effort,
                self.gemini_non_thinking.clone(),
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

    pub(crate) fn title_snapshot(&self) -> Option<Self> {
        let (mut snapshot, _) = self.compaction_snapshot().ok()?;
        snapshot.foreground_route = self.foreground_route.clone();
        Some(snapshot)
    }

    pub(crate) fn has_title_route(&self) -> bool {
        self.foreground_route.borrow().is_some()
    }

    pub(crate) async fn generate_title(
        &self,
        prompt: &str,
        cross_provider_fallback: bool,
        accounting: usage::Accounting,
    ) -> Option<String> {
        let selected = self.selection_snapshot().ok()?;
        let mut routes = self.foreground_route.subscribe();
        let (revision, route) = routes.wait_for(Option::is_some).await.ok()?.clone()?;
        if selected.revision != revision {
            return None;
        }
        // Foreground admission is independent of the title inference budget.
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            self.title_on_route(
                &route,
                selected.model.provider,
                prompt,
                cross_provider_fallback,
                accounting,
            ),
        )
        .await
        .ok()?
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
        let snapshot = adapter.title_snapshot().unwrap();
        session.publish_title_route();
        let (_, route) = snapshot.foreground_route.borrow().clone().unwrap();
        let ForegroundRoute::Api(route) = route.as_ref() else {
            panic!("missing project")
        };
        let title = route
            .adapter(
                "google/gemini-2.5-flash-lite".into(),
                None,
                snapshot.gemini_non_thinking,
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
        assert!(route("missing").discover_title().await.is_err());
        assert!(route("invalid").discover_title().await.is_err());
        assert_eq!(route("other").discover_title().await, Ok(None));
        assert_eq!(
            route("match").discover_title().await,
            Ok(Some(ModelSelection::new(OpenRouter, "openai/gpt-5.4-nano")))
        );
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
