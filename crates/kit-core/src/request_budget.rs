//! Process-wide provider request budget, resolved once before starting runtimes.
use std::{sync::OnceLock, time::Duration};

/// Optional total inference budget, including streamed bodies and retries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(try_from = "u64")]
pub struct RequestBudget(Option<u64>);

impl TryFrom<u64> for RequestBudget {
    type Error = String;
    fn try_from(seconds: u64) -> Result<Self, Self::Error> {
        if (1..=3600).contains(&seconds) {
            Ok(Self(Some(seconds)))
        } else {
            Err("request budget must be between 1 and 3600 seconds".into())
        }
    }
}

impl std::str::FromStr for RequestBudget {
    type Err = String;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value == "unbounded" {
            return Ok(Self::default());
        }
        value.parse::<u64>().map_err(|e| e.to_string())?.try_into()
    }
}

static BUDGET: OnceLock<RequestBudget> = OnceLock::new();

tokio::task_local! {
    static PREPARATION_SECONDS: u64;
}

// Only the wait for HTTP headers is timed here. The adapter owns the body
// stream, where each incoming chunk starts a fresh inactivity window.
struct HeaderTimeout<C> {
    client: C,
    budget: RequestBudget,
}

#[async_trait::async_trait]
impl<C: agentkit_http::HttpClient> agentkit_http::HttpClient for HeaderTimeout<C> {
    async fn execute(
        &self,
        request: agentkit_http::HttpRequest,
    ) -> Result<agentkit_http::HttpResponse, agentkit_http::HttpError> {
        self.budget.send(&self.client, request).await
    }
}

impl RequestBudget {
    /// Legacy ACP children accept only numeric budgets.
    pub fn seconds(self) -> u64 {
        self.0.unwrap_or(60)
    }

    /// Foreground compaction and context recovery must finish even for unbounded inference.
    pub(crate) fn compaction_seconds(self) -> u64 {
        self.timing_seconds().unwrap_or(120)
    }

    fn timing_seconds(self) -> Option<u64> {
        PREPARATION_SECONDS
            .try_with(|seconds| *seconds)
            .ok()
            .or(self.0)
    }

    /// Scope compaction and provider timers without changing retry eligibility.
    pub(crate) async fn during_preparation<F: Future>(seconds: u64, operation: F) -> F::Output {
        PREPARATION_SECONDS.scope(seconds, operation).await
    }

    pub(crate) fn cli_value(self) -> String {
        self.0
            .map_or_else(|| "unbounded".to_owned(), |seconds| seconds.to_string())
    }

    /// A generation retry starts a new adapter request. Never restart an explicit
    /// logical request budget after a provider has returned an error.
    pub(crate) fn agent<M: agentkit_loop::ModelAdapter>(self) -> agentkit_loop::AgentBuilder<M> {
        let builder = agentkit_loop::Agent::builder();
        if self.0.is_none() {
            builder.inference_recovery(agentkit_loop::InferenceRecoveryPolicy::unbounded())
        } else {
            builder
        }
    }

    /// Set once at process startup, before creating any provider or child.
    pub fn initialize(self) -> Result<(), String> {
        match BUDGET.set(self) {
            Ok(()) => Ok(()),
            Err(_) if BUDGET.get() == Some(&self) => Ok(()),
            Err(_) => Err("request budget already initialized with a different value".into()),
        }
    }

    pub(crate) fn current() -> Self {
        BUDGET.get().copied().unwrap_or_default()
    }

    pub(crate) async fn send(
        self,
        client: &impl agentkit_http::HttpClient,
        request: agentkit_http::HttpRequest,
    ) -> Result<agentkit_http::HttpResponse, agentkit_http::HttpError> {
        // A pooled client can serve both inference and background preparation.
        let send = client.execute(request);
        let Some(seconds) = self.timing_seconds() else {
            return send.await;
        };
        let timeout = Duration::from_secs(seconds) / 2;
        tokio::time::timeout(timeout, send).await.map_err(|_| {
            agentkit_http::HttpError::Timeout {
                operation: "inference response headers",
                timeout,
            }
        })?
    }

    pub(crate) fn inference_client(
        self,
        client: impl agentkit_http::HttpClient,
    ) -> agentkit_http::Http {
        self.inference_transport(HeaderTimeout {
            client,
            budget: self,
        })
    }

    /// For transports that already call `send` before inspecting the response.
    pub(crate) fn inference_transport(
        self,
        client: impl agentkit_http::HttpClient,
    ) -> agentkit_http::Http {
        let http = agentkit_http::Http::new(client);
        if self.0.is_none() {
            http.with_retry_policy(agentkit_http::HttpRetryPolicy::AllRejections)
        } else {
            http
        }
    }

    pub(crate) fn resilience(self) -> agentkit_http::ResilienceConfig {
        let mut policy = agentkit_http::ResilienceConfig::unbounded();
        if let Some(seconds) = self.timing_seconds() {
            policy.retry_budget = Duration::from_secs(seconds);
            // Leave room to retry silence without cutting off an active attempt.
            policy.stream_idle_timeout = policy
                .stream_idle_timeout
                .map(|idle| idle.min(policy.retry_budget / 2));
        }
        policy
    }

    pub(crate) fn subscription_resilience(self) -> agentkit_http::ResilienceConfig {
        agentkit_http::ResilienceConfig {
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            ..self.resilience()
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, clippy::disallowed_macros)]
mod tests {
    use super::*;

    #[test]
    fn foreground_compaction_respects_explicit_budgets() {
        assert_eq!(RequestBudget::default().compaction_seconds(), 120);
        for seconds in [1, 60, 300, 3600] {
            assert_eq!(
                RequestBudget::try_from(seconds)
                    .unwrap()
                    .compaction_seconds(),
                seconds
            );
        }
    }

    #[tokio::test]
    async fn preparation_preserves_inference_retries() {
        for budget in [
            RequestBudget::default(),
            RequestBudget::try_from(30).unwrap(),
        ] {
            let original = budget.subscription_resilience().retry_budget;
            let retries = budget
                .inference_client(reqwest::Client::new())
                .retries_all_rejections();
            RequestBudget::during_preparation(300, async {
                assert_eq!(budget.compaction_seconds(), 300);
                assert_eq!(budget.resilience().retry_budget, Duration::from_secs(300));
                assert_eq!(
                    budget.subscription_resilience().retry_budget,
                    Duration::from_secs(300)
                );
                assert_eq!(
                    budget
                        .inference_client(reqwest::Client::new())
                        .retries_all_rejections(),
                    retries
                );
            })
            .await;
            assert_eq!(budget.subscription_resilience().retry_budget, original);
        }
    }

    #[test]
    fn finite_budget_reserves_time_after_silence_without_an_attempt_limit() {
        let budget = RequestBudget::default();
        let default = budget.resilience();
        assert!(default.is_unbounded());
        for (budget, idle_seconds) in [(budget, 300), (RequestBudget::try_from(60).unwrap(), 30)] {
            let api = budget.resilience();
            let client = budget.inference_client(reqwest::Client::new());
            assert_eq!(client.retries_all_rejections(), api.is_unbounded());
            let subscription = budget.subscription_resilience();
            assert_eq!(api.retry_budget, subscription.retry_budget);
            for policy in [api, subscription] {
                assert_eq!(policy.attempt_timeout, None);
                assert_eq!(
                    policy.stream_idle_timeout,
                    Some(Duration::from_secs(idle_seconds))
                );
            }
        }
        assert_eq!(budget.cli_value().parse::<RequestBudget>().unwrap(), budget);
        assert_eq!(budget.seconds(), 60);
        assert!(
            !RequestBudget::try_from(60)
                .unwrap()
                .resilience()
                .is_unbounded()
        );
        let mut expected = default;
        expected.retry_budget = Duration::from_secs(300);
        expected.stream_idle_timeout = Some(Duration::from_secs(150));
        assert_eq!(RequestBudget::try_from(300).unwrap().resilience(), expected);
        for invalid in [0, 3601, u64::MAX] {
            assert!(RequestBudget::try_from(invalid).is_err());
        }
    }
}
