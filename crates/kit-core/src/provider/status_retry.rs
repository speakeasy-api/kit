//! Model inference only. A provider can reopen a stream inside next_event,
//! so handling rejected sends at begin_turn alone misses later HTTP errors.
use super::ProviderKind;
use crate::request_budget::RequestBudget;
use agentkit_http::{Http, HttpClient, HttpError, HttpRequest, HttpResponse};
use async_trait::async_trait;
use futures_util::StreamExt;
use std::time::Duration;

pub(super) fn inference_client(client: reqwest::Client, provider: ProviderKind) -> Http {
    with_budget(client, provider, RequestBudget::current())
}

pub(super) fn with_budget(
    client: impl HttpClient,
    provider: ProviderKind,
    budget: RequestBudget,
) -> Http {
    let policy = budget.resilience();
    if !policy.is_unbounded() {
        return Http::new(client);
    }
    Http::new(StatusRetry {
        client,
        provider,
        policy,
    })
}

struct StatusRetry<C> {
    client: C,
    provider: ProviderKind,
    policy: agentkit_http::ResilienceConfig,
}

#[async_trait]
impl<C: HttpClient> HttpClient for StatusRetry<C> {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        // The adapter owns cancellation and the per-attempt timeout. Cloning
        // a wire request shares its serialized body, even for large transcripts.
        let mut retries = 0usize;
        loop {
            let response = HttpClient::execute(&self.client, request.clone()).await?;
            let status = response.status();
            // Delegate the adapter's existing retries (including Retry-After)
            // unless it can veto them based on the rejection body.
            if status.is_success()
                || (self.provider != ProviderKind::Gemini
                    && status != reqwest::StatusCode::TOO_MANY_REQUESTS
                    && agentkit_http::is_retryable_status(status))
            {
                return Ok(response);
            }
            let delay = self
                .policy
                .retry_delay(retries, None)
                .max(agentkit_http::retry_hint(response.headers()).unwrap_or_default());
            if status.as_u16() == 400
                && matches!(
                    self.provider,
                    ProviderKind::Gemini | ProviderKind::Anthropic
                )
            {
                if let Some(overflow) = context_rejection(self.provider, response).await {
                    return Ok(overflow);
                }
            } else {
                drop(response);
            }
            tracing::warn!(
                status = status.as_u16(),
                ?delay,
                "inference request rejected; retrying"
            );
            retries = retries.saturating_add(1);
            tokio::time::sleep(delay).await;
        }
    }
}

// Pass structured context overflows to AgentKit's context-recovery path. Only
// inspect a bounded rejection envelope, never a successful streaming body.
async fn context_rejection(provider: ProviderKind, response: HttpResponse) -> Option<HttpResponse> {
    let status = response.status();
    let headers = response.headers().clone();
    let url = response.url().to_owned();
    let bytes = tokio::time::timeout(Duration::from_secs(2), async move {
        let mut stream = response.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.ok()?;
            if bytes.len().saturating_add(chunk.len()) > 64 * 1024 {
                return None;
            }
            bytes.extend_from_slice(&chunk);
        }
        Some(bytes)
    })
    .await
    .ok()??;
    let value: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    let error = value.get("error")?;
    let message = error.get("message")?.as_str()?;
    let overflow = match provider {
        ProviderKind::Anthropic => {
            value["type"] == "error"
                && error["type"] == "invalid_request_error"
                && message.starts_with("prompt is too long: ")
        }
        ProviderKind::Gemini => {
            let lower = message.to_ascii_lowercase();
            error["status"] == "INVALID_ARGUMENT"
                && error["code"].as_u64().is_none_or(|code| code == 400)
                && ((lower.contains("input token count")
                    && lower.contains("exceeds the maximum number of tokens"))
                    || lower.contains("exceeds the maximum number of tokens allowed")
                    || lower.contains("request payload size exceeds the limit"))
        }
        _ => false,
    };
    overflow.then(|| {
        HttpResponse::new(
            status,
            headers,
            url,
            Box::pin(futures_util::stream::once(async move { Ok(bytes.into()) })),
        )
    })
}
