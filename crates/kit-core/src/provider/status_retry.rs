//! Model inference only. A provider can reopen a stream inside next_event,
//! so handling rejected sends at begin_turn alone misses later HTTP errors.
use super::ProviderKind;
use crate::request_budget::RequestBudget;
use agentkit_http::{Http, HttpClient, HttpError, HttpRequest, HttpResponse};
use async_trait::async_trait;
use futures_util::StreamExt;
use std::time::Duration;

// An unbounded request can wait longer than the timeout of a single send.
// Keep the timeout on each transport call, not on the surrounding backoff.
pub(super) fn adapter_resilience() -> agentkit_http::ResilienceConfig {
    let mut policy = RequestBudget::current().resilience();
    if policy.is_unbounded() {
        policy.attempt_timeout = None;
    }
    policy
}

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
        // The adapter cancels this future. Each send gets its own timeout;
        // the serialized request body is shared across attempts.
        let mut retries = 0usize;
        loop {
            let response = agentkit_http::run_bounded(
                self.client.execute(request.clone()),
                self.policy.attempt_timeout,
                None,
                "HTTP request attempt",
            )
            .await?;
            let status = response.status();
            if status.is_success() {
                return Ok(response);
            }
            if agentkit_http::is_retryable_status(status) {
                if self.provider == ProviderKind::Gemini {
                    // Keep retry accounting and google.rpc.RetryInfo parsing
                    // inside the adapter, including during stream reopens.
                    return Ok(gemini_rejection(response).await);
                }
                if status != reqwest::StatusCode::TOO_MANY_REQUESTS {
                    return Ok(response);
                }
            }
            let delay = self
                .policy
                .retry_delay(retries, None)
                .max(agentkit_http::retry_hint(response.headers()).unwrap_or_default());
            if status == reqwest::StatusCode::BAD_REQUEST {
                if let Some(overflow) = context_rejection(self.provider, response).await? {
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

// Never buffer a successful streaming body. Bound both the size and time of
// the optional inspection, independently of a previous send or backoff.
async fn rejection_body(response: HttpResponse) -> Option<Vec<u8>> {
    tokio::time::timeout(Duration::from_secs(2), async move {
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
    .ok()?
}

async fn gemini_rejection(response: HttpResponse) -> HttpResponse {
    let status = response.status();
    let headers = response.headers().clone();
    let url = response.url().to_owned();
    let mut bytes = rejection_body(response).await.unwrap_or_default();
    // AgentKit treats some Google error kinds and QuotaFailure details as
    // permanent. Preserve retry timing details without that terminal veto.
    if let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(&bytes)
        && let Some(error) = value.get_mut("error").and_then(|v| v.as_object_mut())
    {
        if matches!(
            error.get("status").and_then(|v| v.as_str()),
            Some("UNAUTHENTICATED" | "INVALID_ARGUMENT" | "PERMISSION_DENIED")
        ) {
            error.remove("status");
        }
        if let Some(details) = error.get_mut("details").and_then(|d| d.as_array_mut()) {
            details
                .retain(|detail| detail["@type"] != "type.googleapis.com/google.rpc.QuotaFailure");
        }
        bytes = value.to_string().into_bytes();
    }
    HttpResponse::new(
        status,
        headers,
        url,
        Box::pin(futures_util::stream::once(async move { Ok(bytes.into()) })),
    )
}

async fn context_rejection(
    provider: ProviderKind,
    response: HttpResponse,
) -> Result<Option<HttpResponse>, HttpError> {
    let status = response.status();
    let headers = response.headers().clone();
    let url = response.url().to_owned();
    let Some(bytes) = rejection_body(response).await else {
        return Ok(None);
    };
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return Ok(None);
    };
    let error = &value["error"];
    let message = error["message"].as_str().unwrap_or_default();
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
        ProviderKind::OpenRouter | ProviderKind::Speakeasy => {
            let raw = error.pointer("/metadata/raw");
            let nested = raw
                .and_then(|v| v.as_str())
                .and_then(|v| serde_json::from_str::<serde_json::Value>(v).ok());
            if [Some(error), nested.as_ref().or(raw)]
                .into_iter()
                .flatten()
                .any(|v| {
                    let inner = v.get("error").unwrap_or(v);
                    inner["code"] == "context_length_exceeded"
                        || inner["type"] == "context_length_exceeded"
                })
            {
                super::inference::record_context_overflow();
                return Err(HttpError::Other(
                    "inference context length exceeded; compact the session before retrying".into(),
                ));
            }
            false
        }
        _ => false,
    };
    Ok(overflow.then(|| {
        HttpResponse::new(
            status,
            headers,
            url,
            Box::pin(futures_util::stream::once(async move { Ok(bytes.into()) })),
        )
    }))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;
    use tokio::time::{Instant, sleep};

    struct Gateway(Instant);

    #[async_trait]
    impl HttpClient for Gateway {
        async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
            let mut headers = agentkit_http::HeaderMap::new();
            let status = if self.0.elapsed().is_zero() {
                headers.insert(
                    "retry-after",
                    agentkit_http::HeaderValue::from_static("120"),
                );
                reqwest::StatusCode::TOO_MANY_REQUESTS
            } else {
                assert!(self.0.elapsed() >= Duration::from_secs(120));
                sleep(Duration::from_secs(25)).await;
                reqwest::StatusCode::OK
            };
            Ok(HttpResponse::new(
                status,
                headers,
                request.url,
                Box::pin(futures_util::stream::empty()),
            ))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn server_backoff_does_not_consume_the_next_attempt_timeout() {
        let http = with_budget(
            Gateway(Instant::now()),
            ProviderKind::OpenRouter,
            RequestBudget::default(),
        );
        let result = agentkit_http::run_bounded(
            http.post("https://example.invalid").send(),
            adapter_resilience().attempt_timeout,
            None,
            "HTTP request attempt",
        )
        .await
        .unwrap();
        assert!(result.status().is_success());
    }
}
