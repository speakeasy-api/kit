//! Only serialize AgentKit's allowlisted diagnostics, never the request,
//! response body, error text, or arbitrary headers.
use agentkit_http::{Http, RetryCause, RetryObservation};
use serde::Serialize;

#[derive(Serialize)]
pub(super) struct Decision<'a> {
    event: &'static str,
    cause: &'static str,
    http_status: Option<u16>,
    provider_request_id: Option<&'a str>,
    aws_request_id: Option<&'a str>,
    error_type: Option<&'static str>,
    classification: Option<&'static str>,
    retry_number: Option<usize>,
    delay_ms: Option<u128>,
}

impl<'a> Decision<'a> {
    pub(super) fn new(observation: &'a RetryObservation, status: Option<u16>) -> Self {
        let cause = match &observation.cause {
            RetryCause::HttpRejection(_) => "http_rejection",
            RetryCause::ProviderFailure => "provider_failure",
            RetryCause::Transport => "transport",
            RetryCause::StreamIdle => "stream_idle",
            RetryCause::StreamInterrupted => "stream_interrupted",
            RetryCause::TruncatedStream => "truncated_stream",
            _ => "unknown",
        };
        let rejection = match &observation.cause {
            RetryCause::HttpRejection(rejection) => Some(rejection),
            _ => None,
        };
        Self {
            event: if observation.retry_number.is_some() {
                "retry_scheduled"
            } else {
                "terminal_rejection"
            },
            cause,
            http_status: rejection.map(|r| r.status.as_u16()).or(status),
            provider_request_id: rejection.and_then(|r| r.provider_request_id.as_deref()),
            aws_request_id: rejection.and_then(|r| r.aws_request_id.as_deref()),
            error_type: rejection.and_then(|r| r.error_type),
            classification: rejection.and_then(|r| r.classification),
            retry_number: observation.retry_number,
            delay_ms: observation.delay.map(|delay| delay.as_millis()),
        }
    }
}

// Gemini and Responses already emit scheduled retries through the loop's
// ProviderRetry observer. Only add the terminal HTTP rejection here.
pub(super) fn with_terminal_log(client: Http, session: String, provider: &'static str) -> Http {
    #[derive(Serialize)]
    struct Terminal<'a> {
        provider: &'static str,
        elapsed_ms: u128,
        #[serde(flatten)]
        decision: Decision<'a>,
    }
    client.with_retry_observer(move |observation| {
        if observation.retry_number.is_none() {
            let event = Terminal {
                provider,
                elapsed_ms: observation.elapsed.as_millis(),
                decision: Decision::new(&observation, None),
            };
            crate::fatal::append_retry(&session, "http-rejections.jsonl", &event);
        }
    })
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::unwrap_used
)]
mod tests {
    use super::*;
    use agentkit_http::{HttpRejection, HttpResponse, StatusCode};
    use std::time::{Duration, Instant};

    #[test]
    fn terminal_log_skips_retries_already_observed_by_the_loop() {
        const CHILD: &str = "KIT_TEST_HTTP_REJECTION_LOG";
        const SESSION: &str = "http-rejection";
        if std::env::var_os(CHILD).is_none() {
            let home = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "provider::retry::tests::terminal_log_skips_retries_already_observed_by_the_loop"])
                .env(CHILD, "1")
                .env("HOME", home.path())
                .status().unwrap();
            assert!(status.success());
            let log = std::fs::read_to_string(
                home.path()
                    .join(".kit/errors")
                    .join(SESSION)
                    .join("http-rejections.jsonl"),
            )
            .unwrap();
            let entry: serde_json::Value = serde_json::from_str(&log).unwrap();
            assert_eq!(entry["event"]["event"], "terminal_rejection");
            assert_eq!(entry["event"]["provider"], "gemini");
            assert_eq!(entry["event"]["http_status"], 403);
            assert!(!log.contains("private"));
            return;
        }
        let client = with_terminal_log(Http::new(reqwest::Client::new()), SESSION.into(), "gemini");
        let response = HttpResponse::new(
            StatusCode::FORBIDDEN,
            Default::default(),
            "https://example.invalid/private".into(),
            Box::pin(futures_util::stream::empty()),
        );
        let rejection = HttpRejection::from_response(&response);
        let started = Instant::now();
        client.observe_retry(
            started,
            0,
            Duration::ZERO,
            RetryCause::HttpRejection(rejection.clone()),
        );
        client.observe_rejection(started, rejection);
    }
}
