//! Anthropic's adapter measures time between model events. Enforce inactivity
//! one layer lower so SSE pings and partial frames keep a live stream open.
use std::{future::poll_fn, time::Duration};

use agentkit_http::{BodyStream, HttpClient, HttpError, HttpRequest, HttpResponse};
use futures_util::{StreamExt, stream};
use tokio::time::Instant;

use crate::request_budget::RequestBudget;

pub(super) fn transport(
    client: impl HttpClient,
    budget: RequestBudget,
) -> (agentkit_http::Http, agentkit_http::ResilienceConfig) {
    let long = budget.subscription_resilience();
    let mut policy = budget.resilience();
    // Leave room for replay inside a short explicit deadline. The logical
    // deadline still covers the entire request, including all retry waits.
    let window = policy.retry_budget / 2;
    policy.attempt_timeout = long.attempt_timeout.map(|limit| limit.min(window));
    let idle = long.stream_idle_timeout.map(|limit| limit.min(window));
    // Nonempty chunks reset the normal idle timer. Keep a separate backstop
    // for abandoned streams that send only heartbeats for half an hour.
    policy.stream_idle_timeout = Some(Duration::from_secs(30 * 60));
    (budget.inference_client(Transport { client, idle }), policy)
}

struct Transport<C> {
    client: C,
    idle: Option<Duration>,
}

#[async_trait::async_trait]
impl<C: HttpClient> HttpClient for Transport<C> {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let _ = CURRENT.try_with(|trace| trace.borrow_mut().start_attempt());
        let response = self.client.execute(request).await.inspect_err(|_| {
            record_failure("transport");
        })?;
        let status = response.status();
        let _ = CURRENT.try_with(|trace| {
            let mut trace = trace.borrow_mut();
            trace.status = Some(status.as_u16());
            trace.reason = if status.is_success() {
                "stream_replay"
            } else {
                "http_status"
            };
        });
        Ok(HttpResponse::new(
            status,
            response.headers().clone(),
            response.url().to_owned(),
            activity_stream(response.bytes_stream(), self.idle),
        ))
    }
}

fn activity_stream(body: BodyStream, idle: Option<Duration>) -> BodyStream {
    let Some(idle) = idle else { return body };
    // Empty chunks carry no activity. Keep the timer in the stream so a
    // cancelled event poll cannot restart the inactivity window.
    let body = body
        .filter(|item| std::future::ready(!matches!(item, Ok(bytes) if bytes.is_empty())))
        .boxed();
    stream::try_unfold(body, move |mut body| async move {
        match tokio::time::timeout(idle, body.next()).await {
            Ok(Some(Ok(bytes))) => Ok(Some((bytes, body))),
            Ok(None) => Ok(None),
            Ok(Some(Err(error))) => {
                record_failure("body_read");
                Err(error)
            }
            Err(_) => {
                record_failure("idle_timeout");
                Err(HttpError::Timeout {
                    operation: "Anthropic body activity",
                    timeout: idle,
                })
            }
        }
    })
    .boxed()
}

fn record_failure(reason: &'static str) {
    let _ = CURRENT.try_with(|trace| trace.borrow_mut().reason = reason);
}

// The adapter retries internally, including during next_event. Scope accounting
// to the logical request, not the session or the lifetime of one event poll.
tokio::task_local! {
    static CURRENT: std::cell::RefCell<Trace>;
}

#[derive(Default)]
pub(super) struct Trace {
    session: String,
    turn_id: Option<String>,
    request_id: String,
    model: Option<String>,
    started: Option<Instant>,
    attempt: u64,
    visible: Option<(u64, Option<u16>)>,
    status: Option<u16>,
    reason: &'static str,
}

impl Trace {
    pub(super) fn new(session: String, turn_id: String, model: Option<&str>) -> Self {
        let model = model.filter(|name| {
            name.len() <= 128
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-:".contains(&b))
        });
        Self {
            session,
            turn_id: crate::session::validate_id(&turn_id)
                .is_ok()
                .then_some(turn_id),
            // A single turn can issue several model calls. Generate one ID
            // per call, shared by all of its HTTP attempts and supersessions.
            request_id: format!("req-{}", crate::session::new_id()),
            model: model.map(str::to_owned),
            started: Some(Instant::now()),
            ..Self::default()
        }
    }

    pub(super) async fn run<T>(&mut self, future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        // A cancelled next_event poll can leave a live replay in the adapter.
        // Restore its counters before each Pending, not just on completion.
        poll_fn(|cx| {
            CURRENT.sync_scope(std::mem::take(self).into(), || {
                let result = future.as_mut().poll(cx);
                *self = CURRENT.with(std::cell::RefCell::take);
                result
            })
        })
        .await
    }

    fn start_attempt(&mut self) {
        if self.attempt > 0 {
            self.record("retry", self.attempt, self.status, Some(self.reason));
        }
        self.attempt += 1;
        self.status = None;
        // If execute is dropped by the adapter's attempt deadline it never
        // returns an HTTP error. Only a subsequent send confirms a retry.
        self.reason = "attempt_timeout";
    }

    pub(super) fn observe(&mut self, event: &agentkit_loop::ModelTurnEvent) {
        // Supersession arrives only after a replacement stream opens. There
        // may have been several failed HTTP sends since the visible output.
        if matches!(
            event,
            agentkit_loop::ModelTurnEvent::ResponseAttemptSuperseded
        ) {
            if let Some((attempt, status)) = self.visible.take() {
                self.record("output_superseded", attempt, status, None);
            }
        } else {
            self.visible = Some((self.attempt, self.status));
        }
    }

    fn record(&self, event: &str, attempt: u64, status: Option<u16>, reason: Option<&str>) {
        #[derive(serde::Serialize)]
        struct Observation<'a> {
            provider: &'static str,
            turn_id: Option<&'a str>,
            request_id: &'a str,
            model: Option<&'a str>,
            event: &'a str,
            attempt: u64,
            elapsed_ms: Option<u128>,
            http_status: Option<u16>,
            reason: Option<&'a str>,
        }
        let observation = Observation {
            provider: "anthropic",
            turn_id: self.turn_id.as_deref(),
            request_id: &self.request_id,
            model: self.model.as_deref(),
            event,
            attempt,
            elapsed_ms: self.started.map(|t| t.elapsed().as_millis()),
            http_status: status,
            reason,
        };
        crate::fatal::append_retry(&self.session, "anthropic-retries.jsonl", &observation);
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;
    use agentkit_http::{Bytes, StatusCode};
    use agentkit_loop::{
        ModelAdapter, ModelSession, ModelTurn, ModelTurnEvent, SessionConfig, TurnRequest,
    };
    use agentkit_provider_anthropic::{AnthropicAdapter, AnthropicConfig};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Responses(AtomicUsize);

    #[async_trait::async_trait]
    impl HttpClient for Responses {
        async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
            let mut status = StatusCode::OK;
            let body: BodyStream = match self.0.fetch_add(1, Ordering::Relaxed) {
                0 | 2 => {
                    status = StatusCode::SERVICE_UNAVAILABLE;
                    stream::once(async { Ok(Bytes::from_static(b"private server error")) }).boxed()
                }
                1 => stream::once(async {
                    Ok(Bytes::from_static(b"event: content_block_start\ndata: {\"index\":0,\"content_block\":{\"type\":\"text\"}}\n\n"))
                }).chain(stream::pending()).boxed(),
                3 => stream::iter([
                    ": keepalive\n\n",
                    "event: ping\ndata: {}\n\n",
                    "event: message_",
                    "stop\ndata: {}\n\n",
                ])
                .then(|chunk| async move {
                    tokio::time::sleep(Duration::from_secs(200)).await;
                    Ok(Bytes::from_static(chunk.as_bytes()))
                })
                .boxed(),
                _ => panic!("live stream replayed"),
            };
            Ok(HttpResponse::new(
                status,
                Default::default(),
                request.url,
                body,
            ))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn silent_stream_replays_but_keepalives_and_split_frames_extend_activity() {
        const CHILD: &str = "KIT_TEST_ANTHROPIC_REPLAY_LOG";
        const SESSION: &str = "anthropic-activity";
        if std::env::var_os(CHILD).is_none() {
            let home = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    concat!(
                        "provider::anthropic_transport::tests::",
                        "silent_stream_replays_but_keepalives_and_split_frames_extend_activity"
                    ),
                ])
                .env(CHILD, "1")
                .env("HOME", home.path())
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            let log = std::fs::read_to_string(
                home.path()
                    .join(".kit/errors")
                    .join(SESSION)
                    .join("anthropic-retries.jsonl"),
            )
            .unwrap();
            assert!(!log.contains("private"));
            let entries: Vec<serde_json::Value> = log
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(entries.len(), 8);
            assert_ne!(
                entries[0]["event"]["request_id"],
                entries[4]["event"]["request_id"]
            );
            for entries in entries.as_chunks::<4>().0 {
                let request_id = entries[0]["event"]["request_id"].as_str().unwrap();
                assert!(!request_id.is_empty());
                for entry in entries {
                    assert_eq!(entry["event"]["turn_id"], "turn");
                    assert_eq!(entry["event"]["request_id"], request_id);
                }
                assert_eq!(entries[2]["event"]["http_status"], 503);
                assert_eq!(entries[3]["event"]["event"], "output_superseded");
                assert_eq!(entries[3]["event"]["attempt"], 2);
                assert_eq!(entries[0]["event"]["http_status"], 503);
                assert_eq!(entries[0]["event"]["reason"], "http_status");
                let idle = &entries[1]["event"];
                assert_eq!(idle["reason"], "idle_timeout");
                assert_eq!(idle["attempt"], 2);
                assert_eq!(idle["model"], "claude-test");
                assert_eq!(idle["elapsed_ms"], 300_000);
            }
            return;
        }
        for _ in 0..2 {
            let id = SESSION.to_owned();
            let (http, mut policy) =
                transport(Responses(AtomicUsize::new(0)), RequestBudget::default());
            assert_eq!(policy.attempt_timeout, Some(Duration::from_secs(600)));
            assert_eq!(policy.stream_idle_timeout, Some(Duration::from_secs(1800)));
            policy.max_backoff = Duration::ZERO;
            let adapter = AnthropicAdapter::with_client(
                AnthropicConfig::new("private-client-key", "claude-test", 1024).unwrap(),
                http,
            )
            .with_resilience(policy);
            let session = adapter
                .start_session(SessionConfig::new(id.clone()).with_response_attempt_supersession())
                .await
                .unwrap();
            let request = TurnRequest {
                session_id: agentkit_core::SessionId::new(id.clone()),
                turn_id: agentkit_core::TurnId::new("turn"),
                transcript: vec![],
                available_tools: std::sync::Arc::from([]),
                cache: None,
                metadata: Default::default(),
            };
            let mut session = crate::provider::KitSession::Anthropic(session, None);
            let mut turn = session.begin_turn(request, None).await.unwrap();
            assert!(matches!(
                turn.next_event(None).await.unwrap(),
                Some(ModelTurnEvent::Delta(_))
            ));
            // Dropping an event poll must not reset the pending body timer.
            assert!(
                tokio::time::timeout(Duration::from_secs(250), turn.next_event(None))
                    .await
                    .is_err()
            );
            let mut finished = false;
            while let Some(event) = turn.next_event(None).await.unwrap() {
                finished |= matches!(event, ModelTurnEvent::Finished(_));
            }
            assert!(finished);
        }
    }

    struct StalledThenHealthy(AtomicUsize);

    #[async_trait::async_trait]
    impl HttpClient for StalledThenHealthy {
        async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
            let body = match self.0.fetch_add(1, Ordering::Relaxed) {
                0 => return std::future::pending().await,
                1 => stream::pending().boxed(),
                2 => stream::repeat_with(|| Ok(Bytes::from_static(b"event: ping\ndata: {}\n\n")))
                    .then(|ping| async move {
                        tokio::task::yield_now().await;
                        ping
                    })
                    .boxed(),
                3 => stream::once(async {
                    Ok(Bytes::from_static(b"event: message_stop\ndata: {}\n\n"))
                })
                .boxed(),
                _ => panic!("unexpected replay after a healthy response"),
            };
            Ok(HttpResponse::new(
                StatusCode::OK,
                Default::default(),
                request.url,
                body,
            ))
        }
    }

    #[tokio::test]
    async fn stalled_headers_and_heartbeat_only_streams_replay_within_one_budget() {
        let (http, mut policy) = transport(
            StalledThenHealthy(AtomicUsize::new(0)),
            RequestBudget::try_from(60).unwrap(),
        );
        assert_eq!(policy.attempt_timeout, Some(Duration::from_secs(30)));
        // Exercise the real adapter timers on a shorter scale. The activity timer
        // is tested separately with paused time.
        policy.attempt_timeout = Some(Duration::from_millis(50));
        policy.stream_idle_timeout = Some(Duration::from_millis(100));
        policy.max_backoff = Duration::ZERO;
        let mut session = AnthropicAdapter::with_client(
            AnthropicConfig::new("test", "claude-test", 1024).unwrap(),
            http,
        )
        .with_resilience(policy)
        .start_session(SessionConfig::new("stalls"))
        .await
        .unwrap();
        let mut turn = session
            .begin_turn(
                TurnRequest {
                    session_id: agentkit_core::SessionId::new("stalls"),
                    turn_id: agentkit_core::TurnId::new("turn"),
                    transcript: vec![],
                    available_tools: std::sync::Arc::from([]),
                    cache: None,
                    metadata: Default::default(),
                },
                None,
            )
            .await
            .unwrap();
        assert!(matches!(
            turn.next_event(None).await.unwrap(),
            Some(ModelTurnEvent::Finished(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn finite_budget_reserves_another_attempt_after_body_silence() {
        let (http, _) = transport(
            StalledThenHealthy(AtomicUsize::new(1)),
            RequestBudget::try_from(60).unwrap(),
        );
        let mut body = http
            .execute(HttpRequest::new(
                agentkit_http::Method::POST,
                "https://example.invalid",
            ))
            .await
            .unwrap()
            .bytes_stream();
        let error = body.next().await.unwrap().unwrap_err();
        assert!(
            matches!(error, HttpError::Timeout { timeout, .. } if timeout == Duration::from_secs(30))
        );
    }

    #[test]
    fn activity_does_not_replace_explicit_total_budget() {
        let (_, policy) = transport(
            Responses(AtomicUsize::new(0)),
            RequestBudget::try_from(7).unwrap(),
        );
        assert_eq!(policy.attempt_timeout, Some(Duration::from_millis(3500)));
        assert_eq!(policy.retry_budget, Duration::from_secs(7));
        assert!(policy.logical_deadline().is_some());
    }
}
