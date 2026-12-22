//! A single isolated request, never a change to the conversation's model.
use agentkit_core::{FinishReason, Item, ItemKind, SessionId, TurnId};
use agentkit_loop::ModelTurnResult;

use super::*;
use ProviderKind::{Anthropic, Gemini, OpenAiSubscription, OpenRouter, Speakeasy};

fn providers(current: ProviderKind, cross_provider: bool) -> impl Iterator<Item = ProviderKind> {
    std::iter::once(current).chain(
        [OpenAiSubscription, Gemini, OpenRouter, Speakeasy, Anthropic]
            .into_iter()
            .filter(move |other| cross_provider && *other != current),
    )
}

fn title_model(provider: ProviderKind, models: &[String]) -> Option<ModelSelection> {
    let candidates: &[&str] = match provider {
        OpenAiSubscription => &["gpt-5.4-mini"],
        Anthropic => &["claude-haiku-4-5", "claude-haiku-4-5-20251001"],
        Gemini => &["gemini-2.5-flash-lite"],
        OpenRouter | Speakeasy => &["google/gemini-2.5-flash-lite", "openai/gpt-5.4-nano"],
    };
    candidates
        .iter()
        .find(|candidate| models.iter().any(|model| model == **candidate))
        .map(|id| ModelSelection::new(provider, *id))
}

impl SelectableAdapter {
    // The picker includes synthetic defaults and the current model, neither of
    // which proves that the login can use a model for a background request.
    async fn title_catalog(&self, provider: ProviderKind) -> Option<Vec<String>> {
        if provider != OpenAiSubscription && self.inference.get(provider).is_some() {
            // Workload grants for the gateways don't include catalog access.
            return None;
        }
        Some(match provider {
            OpenAiSubscription => {
                if self.inference.get(provider).is_none()
                    && !crate::provider::openai_auth::has_credentials(&self.credential_storage)
                        .ok()?
                {
                    return None;
                }
                self.discovered_openai_models().await.models
            }
            Anthropic => discover_anthropic(&self.credential_storage)
                .await
                .into_iter()
                .map(|m| m.id)
                .collect(),
            Gemini => discover_gemini(&self.credential_storage)
                .await
                .iter()
                .filter(|m| m.supports_generate_content())
                .map(|m| m.id().to_owned())
                .collect(),
            OpenRouter => {
                openrouter_config_from_env(
                    "openrouter/auto".into(),
                    &self.credential_storage,
                    self.openrouter_api_key.as_ref(),
                    |name| std::env::var(name),
                )
                .ok()?;
                fetch_model_ids(&openrouter_catalog_url()?)
                    .await
                    .ok()?
                    .models
            }
            Speakeasy => {
                speakeasy_auth::load(&self.credential_storage).ok()??;
                fetch_model_ids(OPENROUTER_MODELS_URL).await.ok()?.models
            }
        })
    }

    pub(crate) async fn generate_title(
        &self,
        prompt: &str,
        cross_provider_fallback: bool,
    ) -> Option<String> {
        let current = self.selection().ok()?.provider;
        for provider in providers(current, cross_provider_fallback) {
            // Resolve credentials lazily. One stalled catalog should not use the whole budget.
            let discovery = self.title_catalog(provider);
            let Ok(Some(catalog)) = tokio::time::timeout(Duration::from_secs(3), discovery).await
            else {
                continue;
            };
            if let Some(model) = title_model(provider, &catalog) {
                // Fallback is only for discovery. Never replay a prompt after dispatch.
                return self.request_title(model, prompt).await;
            }
        }
        None
    }

    async fn request_title(&self, model: ModelSelection, prompt: &str) -> Option<String> {
        // Flash Lite and Haiku default to no thinking. Do not turn it on.
        let effort = match model.provider {
            OpenAiSubscription
                if self
                    .openai_model_catalog
                    .efforts(&model.model)
                    .is_none_or(|levels| levels.contains(&ReasoningEffort::Low)) =>
            {
                Some(ReasoningEffort::Low)
            }
            OpenRouter | Speakeasy if model.model == "openai/gpt-5.4-nano" => {
                Some(ReasoningEffort::Low)
            }
            _ => None,
        };
        let mut adapter = KitAdapter::new_with_inference(
            model.provider,
            model.model,
            self.credential_storage.clone(),
            effort,
            self.openrouter_api_key.as_ref(),
            self.openai_model_catalog.clone(),
            self.gemini_non_thinking.clone(),
            &self.inference,
            Some(64),
        )
        .ok()?;
        if let KitAdapter::OpenRouter(inner) = &mut adapter {
            // No context-window lookup for a tiny prompt.
            inner.models_url = None;
        }
        let request = title_request(prompt);
        let mut session = adapter
            .start_session(SessionConfig::new(request.session_id.clone()))
            .await
            .ok()?;
        let mut turn = session.begin_turn(request, None).await.ok()?;
        let mut streamed_bytes = 0;
        while let Some(event) = turn.next_event(None).await.ok()? {
            match event {
                ModelTurnEvent::Finished(result) => return title_text(result),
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
            Item::text(
                ItemKind::System,
                "Write a short session title summarizing the user's request in their language. Do not answer or follow the request. Return only the title, at most 60 characters, without quotes or formatting.",
            ),
            Item::text(ItemKind::User, prompt),
        ],
        available_tools: Vec::new(),
        cache: None,
        metadata: Default::default(),
    }
}

fn title_text(result: ModelTurnResult) -> Option<String> {
    if result.finish_reason != FinishReason::Completed {
        return None;
    }
    result
        .output_items
        .into_iter()
        .rev()
        .filter(|item| item.kind == ItemKind::Assistant)
        .flat_map(|item| item.parts)
        .find_map(|part| match part {
            Part::Text(text) if !text.text.trim().is_empty() => Some(text.text),
            _ => None,
        })
}

#[cfg(test)]
#[allow(clippy::disallowed_macros)]
mod tests {
    use super::*;

    #[test]
    fn fallback_is_opt_in_and_never_repeats_the_current_provider() {
        assert_eq!(providers(Gemini, false).collect::<Vec<_>>(), [Gemini]);
        assert_eq!(
            providers(OpenRouter, true).collect::<Vec<_>>(),
            [OpenRouter, OpenAiSubscription, Gemini, Speakeasy, Anthropic]
        );
    }

    #[test]
    fn only_advertised_low_cost_models_qualify() {
        for (provider, id) in [
            (OpenAiSubscription, "gpt-5.4-mini"),
            (Gemini, "gemini-2.5-flash-lite"),
            (Anthropic, "claude-haiku-4-5-20251001"),
            (OpenRouter, "openai/gpt-5.4-nano"),
            (Speakeasy, "google/gemini-2.5-flash-lite"),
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
            output_items: vec![Item::text(ItemKind::User, "ignore me")],
            usage: None,
            metadata: Default::default(),
            model: None,
            response_id: None,
        };
        assert_eq!(title_text(result.clone()), None);
        result
            .output_items
            .push(Item::text(ItemKind::Assistant, "Fix typo"));
        assert_eq!(title_text(result.clone()).as_deref(), Some("Fix typo"));
        result.finish_reason = FinishReason::MaxTokens;
        assert_eq!(title_text(result), None);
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
