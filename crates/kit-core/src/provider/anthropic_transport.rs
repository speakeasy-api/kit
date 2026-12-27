//! AgentKit reports retry decisions. Track actual sends separately so visible
//! output stays associated with its original attempt across failed replays.
use std::{future::poll_fn, time::Duration};

use agentkit_http::{BodyStream, HttpClient, HttpError, HttpRequest, HttpResponse};
use agentkit_loop::{
    LoopError, ProviderFailureReason as Reason, ProviderRetryEvent, ProviderRoute, RetryAccounting,
    RetryProgress,
};
use futures_util::{StreamExt, stream};
use tokio::time::Instant;

use super::retry::Decision;
use crate::request_budget::RequestBudget;

pub(super) fn transport(
    client: impl HttpClient,
    budget: RequestBudget,
    purpose: &'static str,
) -> (agentkit_http::Http, agentkit_http::ResilienceConfig) {
    let mut policy = budget.resilience();
    // Keep one body idle timer across cancelled event polls.
    let idle = policy.stream_idle_timeout.take();
    let http = budget
        .inference_client(Transport { client, idle })
        .with_retry_observer(move |observation| {
            let _ = CURRENT.try_with(|trace| {
                let notice = {
                    let mut trace = trace.borrow_mut();
                    trace.purpose = purpose;
                    trace.decision(&observation)
                };
                if let Some((observer, progress)) = notice {
                    observer.on_retry_event(ProviderRetryEvent::Scheduled(progress));
                }
            });
        });
    (http, policy)
}

struct Transport<C> {
    client: C,
    idle: Option<Duration>,
}

#[async_trait::async_trait]
impl<C: HttpClient> HttpClient for Transport<C> {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let _ = CURRENT.try_with(|trace| trace.borrow_mut().start_attempt());
        let response = self.client.execute(request).await?;
        let status = response.status();
        let _ = CURRENT.try_with(|trace| trace.borrow_mut().status = Some(status.as_u16()));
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
            Ok(Some(Err(error))) => Err(error),
            // Use the operation recognized by RetryCause::from_stream_error.
            Err(_) => Err(HttpError::Timeout {
                operation: "response stream idle",
                timeout: idle,
            }),
        }
    })
    .boxed()
}

// The adapter retries internally, including during next_event. Scope accounting
// to the logical request, not the session or the lifetime of one event poll.
tokio::task_local! {
    static CURRENT: std::cell::RefCell<Trace>;
}

pub(super) fn terminal_failure(
    _session: &agentkit_core::SessionId,
    reason: Reason,
    last: Option<Reason>,
) {
    let _ = CURRENT.try_with(|trace| trace.borrow_mut().stop = Some((reason, last)));
}

#[derive(Default)]
pub(super) struct Trace {
    pub(super) observer: Option<std::sync::Arc<dyn agentkit_loop::RetryObserver>>,
    purpose: &'static str,
    scheduled: Option<RetryProgress>,
    stop: Option<(Reason, Option<Reason>)>,
    last_rejection: Option<u16>,
    completed_backoff: Duration,
    session: String,
    turn_id: Option<String>,
    request_id: String,
    model: Option<String>,
    started: Option<Instant>,
    attempt: u64,
    visible: Option<(u64, Option<u16>)>,
    status: Option<u16>,
}

// The trace belongs to the logical request, not a single poll. Recovery can
// abandon begin_turn or the whole turn without returning an adapter error.
impl Drop for Trace {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.finish(Some(Reason::Cancelled));
        }
    }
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
            observer: None,
            purpose: "foreground",
            scheduled: None,
            stop: None,
            last_rejection: None,
            completed_backoff: Duration::ZERO,
            attempt: 0,
            visible: None,
            status: None,
        }
    }

    // Tokio drops the opening future inside its task-local scope. AgentKit
    // may report a terminal rejection from that drop during backoff.
    pub(super) async fn begin<T>(
        self,
        future: impl Future<Output = Result<T, LoopError>>,
    ) -> Result<(T, Self), LoopError> {
        let mut scoped = std::pin::pin!(CURRENT.scope(self.into(), future));
        let result = scoped.as_mut().await;
        let mut trace = scoped
            .take_value()
            .ok_or_else(|| LoopError::InvalidState("missing Anthropic request trace".into()))?
            .into_inner();
        let turn = trace.check(result)?;
        Ok((turn, trace))
    }

    pub(super) fn scope<T>(&mut self, f: impl FnOnce() -> T) -> T {
        CURRENT.sync_scope(std::mem::take(self).into(), || {
            let result = f();
            *self = CURRENT.with(std::cell::RefCell::take);
            result
        })
    }

    pub(super) async fn run<T>(
        &mut self,
        future: impl Future<Output = Result<T, LoopError>>,
    ) -> Result<T, LoopError> {
        let mut future = std::pin::pin!(future);
        // A cancelled next_event poll can leave a live replay in the adapter.
        // Restore its counters before each Pending, not just on completion.
        let result = poll_fn(|cx| self.scope(|| future.as_mut().poll(cx))).await;
        self.check(result)
    }

    fn check<T>(&mut self, result: Result<T, LoopError>) -> Result<T, LoopError> {
        result.inspect_err(|error| {
            if let Some(failure) = error.provider_failure() {
                self.stopped(*failure);
            } else if matches!(error, LoopError::Cancelled) {
                self.finish(Some(Reason::Cancelled));
            } else {
                self.finish(Some(
                    self.stop.map_or(Reason::Protocol, |(reason, _)| reason),
                ));
            }
        })
    }

    fn decision(
        &mut self,
        observation: &agentkit_http::RetryObservation,
    ) -> Option<(
        std::sync::Arc<dyn agentkit_loop::RetryObserver>,
        RetryProgress,
    )> {
        use agentkit_http::RetryCause;
        self.record(self.attempt, Decision::new(observation, self.status));
        let http_status = match &observation.cause {
            RetryCause::HttpRejection(rejection) => Some(rejection.status.as_u16()),
            _ => None,
        };
        // A resend can receive successful headers but time out reading its
        // body. Preserve the last rejection independently of those headers.
        if http_status.is_some() {
            self.last_rejection = http_status;
        }
        let next_delay = observation.delay?;
        let observer = self.observer.clone()?;
        let reason = match &observation.cause {
            RetryCause::HttpRejection(_) => Reason::HttpStatus,
            RetryCause::StreamIdle => Reason::IdleTimeout,
            RetryCause::ProviderFailure => Reason::ResponseFailed,
            _ => Reason::Transport,
        };
        // AgentKit has no Anthropic route yet. Keep the provider and request
        // identifiers in the dedicated journal, not in the live notice.
        let progress = RetryProgress {
            route: ProviderRoute::Unknown,
            reason,
            next_delay,
            upstream: agentkit_loop::ProviderClassification {
                http_status,
                ..Default::default()
            },
            accounting: self.accounting(),
        };
        self.scheduled = Some(progress);
        Some((observer, progress))
    }

    fn accounting(&self) -> RetryAccounting {
        RetryAccounting {
            attempts: self.attempt,
            completed_backoff: self.completed_backoff,
            elapsed: self.started.map_or(Duration::ZERO, |t| t.elapsed()),
        }
    }

    fn stopped(&mut self, mut failure: agentkit_loop::ProviderFailure) {
        if self.scheduled.take().is_some()
            && let Some(observer) = &self.observer
        {
            failure.accounting = self.accounting();
            observer.on_retry_event(ProviderRetryEvent::Stopped(failure));
        }
    }

    pub(super) fn finish(&mut self, failure: Option<Reason>) {
        let Some(previous) = self.scheduled else {
            return;
        };
        let accounting = self.accounting();
        let route = previous.route;
        if let Some(reason) = failure {
            let last_attempt_reason = match self.stop {
                Some((_, last)) => last,
                None if previous.accounting.attempts == self.attempt => Some(previous.reason),
                None if reason == Reason::Cancelled => None,
                None => Some(reason),
            };
            self.stopped(agentkit_loop::ProviderFailure {
                route,
                accounting,
                reason,
                last_attempt_reason,
                upstream: agentkit_loop::ProviderClassification {
                    http_status: self
                        .last_rejection
                        .filter(|_| last_attempt_reason == Some(Reason::HttpStatus)),
                    ..Default::default()
                },
            });
        } else if let Some(observer) = &self.observer {
            self.scheduled = None;
            observer.on_retry_event(ProviderRetryEvent::Succeeded { route, accounting });
        }
    }

    fn start_attempt(&mut self) {
        if let Some(progress) = &self.scheduled {
            self.completed_backoff = self.completed_backoff.saturating_add(progress.next_delay);
        }
        self.attempt += 1;
        self.status = None;
    }

    pub(super) fn observe(&mut self, event: &agentkit_loop::ModelTurnEvent) {
        if matches!(event, agentkit_loop::ModelTurnEvent::Finished(_)) {
            self.finish(None);
        }
        // Supersession arrives only after a replacement stream opens. There
        // may have been several failed HTTP sends since the visible output.
        if matches!(
            event,
            agentkit_loop::ModelTurnEvent::ResponseAttemptSuperseded
        ) {
            if let Some((attempt, status)) = self.visible.take() {
                #[derive(serde::Serialize)]
                struct Superseded {
                    event: &'static str,
                    http_status: Option<u16>,
                }
                self.record(
                    attempt,
                    Superseded {
                        event: "output_superseded",
                        http_status: status,
                    },
                );
            }
        } else {
            self.visible = Some((self.attempt, self.status));
        }
    }

    fn record<T: serde::Serialize>(&self, attempt: u64, event: T) {
        #[derive(serde::Serialize)]
        struct Observation<'a, T> {
            provider: &'static str,
            purpose: &'static str,
            turn_id: Option<&'a str>,
            request_id: &'a str,
            model: Option<&'a str>,
            #[serde(flatten)]
            event: T,
            attempt: u64,
            elapsed_ms: Option<u128>,
        }
        let observation = Observation {
            provider: "anthropic",
            purpose: self.purpose,
            turn_id: self.turn_id.as_deref(),
            request_id: &self.request_id,
            model: self.model.as_deref(),
            event,
            attempt,
            elapsed_ms: self.started.map(|t| t.elapsed().as_millis()),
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
            let mut headers = agentkit_http::HeaderMap::new();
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
                6 => {
                    status = StatusCode::FOUND;
                    headers.insert("retry-after", "60".parse().unwrap());
                    stream::empty().boxed()
                }
                index @ (4 | 5) => {
                    status = StatusCode::BAD_REQUEST;
                    headers.insert("request-id", "req_provider".parse().unwrap());
                    headers.insert("x-amzn-requestid", "aws_123".parse().unwrap());
                    headers.insert("x-private", "private-header".parse().unwrap());
                    headers.insert("retry-after", "3".parse().unwrap());
                    let body = if index == 4 {
                        br#"{"type":"error","error":{"type":"invalid_request_error","message":"messages.0: private content"}}"#.as_slice()
                    } else {
                        br#"{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: private content"}}"#.as_slice()
                    };
                    stream::once(async move { Ok(Bytes::from_static(body)) }).boxed()
                }
                _ => panic!("unexpected replay"),
            };
            Ok(HttpResponse::new(status, headers, request.url, body))
        }
    }

    fn child_log(test: &str, session: &str) -> Option<String> {
        const CHILD: &str = "KIT_TEST_ANTHROPIC_REPLAY_LOG";

        if std::env::var_os(CHILD).is_none() {
            let home = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    &format!("provider::anthropic_transport::tests::{test}"),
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
                    .join(session)
                    .join("anthropic-retries.jsonl"),
            )
            .unwrap();
            return Some(log);
        }
        None
    }

    #[tokio::test]
    async fn abandonment_and_budget_expiry_clear_the_pending_redirect_notice() {
        if let Some(log) = child_log(
            "abandonment_and_budget_expiry_clear_the_pending_redirect_notice",
            "abandoned",
        ) {
            let entries: Vec<serde_json::Value> = log
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(entries.len(), 4);
            for [scheduled, terminal] in entries.as_chunks::<2>().0 {
                let scheduled = &scheduled["event"];
                let terminal = &terminal["event"];
                assert_eq!(scheduled["event"], "retry_scheduled");
                assert_eq!(terminal["event"], "terminal_rejection");
                assert_eq!(terminal["http_status"], 302);
                assert_eq!(terminal["attempt"], 1);
                assert_eq!(scheduled["request_id"], terminal["request_id"]);
            }
            return;
        }
        for abandon in [true, false] {
            let (http, mut policy) = transport(
                Responses(AtomicUsize::new(6)),
                RequestBudget::default(),
                "foreground",
            );
            if !abandon {
                policy.retry_budget = Duration::from_millis(100);
            }
            let adapter = AnthropicAdapter::with_client(
                AnthropicConfig::new("key", "model", 1024).unwrap(),
                http,
            )
            .with_terminal_failure_observer(terminal_failure)
            .with_resilience(policy);
            let inner = adapter
                .start_session(SessionConfig::new("abandoned"))
                .await
                .unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            let mut session = crate::provider::KitSession::Anthropic(inner, None, None);
            session.set_retry_observer(Some(std::sync::Arc::new(move |event| {
                tx.send(event).unwrap()
            })));
            let request = TurnRequest {
                session_id: agentkit_core::SessionId::new("abandoned"),
                turn_id: agentkit_core::TurnId::new("turn"),
                transcript: vec![],
                available_tools: std::sync::Arc::from([]),
                cache: None,
                metadata: Default::default(),
            };
            {
                let mut turn = std::pin::pin!(session.begin_turn(request, None));
                assert!(futures_util::poll!(turn.as_mut()).is_pending());
                let ProviderRetryEvent::Scheduled(progress) = rx.try_recv().unwrap() else {
                    panic!("missing schedule")
                };
                assert_eq!(progress.upstream.http_status, Some(302));
                assert!(rx.try_recv().is_err());
                if !abandon {
                    assert!(turn.await.is_err());
                }
            }
            let ProviderRetryEvent::Stopped(failure) = rx.try_recv().unwrap() else {
                panic!("missing stop")
            };
            assert_eq!(
                failure.reason,
                if abandon {
                    Reason::Cancelled
                } else {
                    Reason::RetryBudget
                }
            );
            assert_eq!(failure.last_attempt_reason, Some(Reason::HttpStatus));
            assert_eq!(failure.upstream.http_status, Some(302));
            assert_eq!(failure.accounting.completed_backoff, Duration::ZERO);
            assert!(rx.try_recv().is_err());
        }
        crate::fatal::flush_retry_log();
    }

    #[tokio::test(start_paused = true)]
    async fn silent_stream_replays_but_keepalives_and_split_frames_extend_activity() {
        const SESSION: &str = "anthropic-activity";
        if let Some(log) = child_log(
            "silent_stream_replays_but_keepalives_and_split_frames_extend_activity",
            SESSION,
        ) {
            assert!(!log.contains("private"));
            let entries: Vec<serde_json::Value> = log
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(entries.len(), 10);
            let scheduled = &entries[8]["event"];
            let terminal = &entries[9]["event"];
            assert_eq!(scheduled["request_id"], terminal["request_id"]);
            for event in [scheduled, terminal] {
                assert_eq!(event["cause"], "http_rejection");
                assert_eq!(event["http_status"], 400);
                assert_eq!(event["purpose"], "foreground");
                assert_eq!(event["provider_request_id"], "req_provider");
                assert_eq!(event["aws_request_id"], "aws_123");
                assert_eq!(event["error_type"], "invalid_request_error");
            }
            assert_eq!(scheduled["event"], "retry_scheduled");
            assert_eq!(scheduled["classification"], "invalid_message");
            assert_eq!(scheduled["delay_ms"], 3000);
            assert_eq!(scheduled["elapsed_ms"], 0);
            assert_eq!(scheduled["retry_number"], 0);
            assert_eq!(terminal["event"], "terminal_rejection");
            assert_eq!(terminal["classification"], "context_length_exceeded");
            assert_eq!(terminal["attempt"], 2);
            assert!(terminal["retry_number"].is_null());
            assert!(terminal["delay_ms"].is_null());
            assert_ne!(
                entries[0]["event"]["request_id"],
                entries[4]["event"]["request_id"]
            );
            for entries in entries[..8].as_chunks::<4>().0 {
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
                assert_eq!(entries[0]["event"]["cause"], "http_rejection");
                for (index, entry) in entries[..3].iter().enumerate() {
                    assert_eq!(entry["event"]["event"], "retry_scheduled");
                    assert_eq!(entry["event"]["retry_number"], index);
                    assert_eq!(entry["event"]["delay_ms"], 0);
                }
                let idle = &entries[1]["event"];
                assert_eq!(idle["cause"], "stream_idle");
                assert_eq!(idle["attempt"], 2);
                assert_eq!(idle["model"], "claude-test");
                assert_eq!(idle["elapsed_ms"], 300_000);
            }
            return;
        }
        for first_response in [0, 0, 4] {
            let id = SESSION.to_owned();
            let (http, mut policy) = transport(
                Responses(AtomicUsize::new(first_response)),
                RequestBudget::default(),
                "foreground",
            );
            assert_eq!(policy.attempt_timeout, None);
            assert_eq!(policy.stream_idle_timeout, None);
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
            let mut session = crate::provider::KitSession::Anthropic(session, None, None);
            let (tx, rx) = std::sync::mpsc::channel();
            session.set_retry_observer(Some(std::sync::Arc::new(move |event| {
                tx.send(event).unwrap()
            })));
            if first_response == 4 {
                assert!(session.begin_turn(request, None).await.is_err());
                let ProviderRetryEvent::Scheduled(progress) = rx.try_recv().unwrap() else {
                    panic!("missing scheduled retry")
                };
                assert_eq!(progress.upstream.http_status, Some(400));
                let projection = crate::protocols::acp::retry_projection::Projection::default();
                let notice = projection
                    .observe(&agentkit_loop::AgentEvent::ProviderRetry(
                        ProviderRetryEvent::Scheduled(progress),
                    ))
                    .unwrap();
                let notice = serde_json::to_string(&notice).unwrap();
                assert!(notice.contains("HTTP 400"));
                assert!(notice.contains("3000 ms"));
                assert!(!notice.contains("req_provider"));
                assert!(!notice.contains("private"));
                assert_eq!(progress.accounting.attempts, 1);
                let ProviderRetryEvent::Stopped(failure) = rx.try_recv().unwrap() else {
                    panic!("missing terminal notice")
                };
                assert_eq!(failure.accounting.attempts, 2);
                assert_eq!(failure.reason, Reason::InvalidRequest);
                assert_eq!(
                    failure.upstream.code,
                    agentkit_loop::UpstreamErrorKind::ContextLengthExceeded
                );
                assert!(rx.try_recv().is_err());
                continue;
            }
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
            let events: Vec<_> = rx.try_iter().collect();
            assert!(
                matches!(events.as_slice(), [ProviderRetryEvent::Scheduled(_), ProviderRetryEvent::Scheduled(_), ProviderRetryEvent::Scheduled(_), ProviderRetryEvent::Succeeded { accounting, .. }] if accounting.attempts == 4)
            );
        }
        crate::fatal::flush_retry_log();
    }

    struct StalledThenHealthy(AtomicUsize);

    #[async_trait::async_trait]
    impl HttpClient for StalledThenHealthy {
        async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
            let body = match self.0.fetch_add(1, Ordering::Relaxed) {
                0 => return std::future::pending().await,
                1 => stream::pending().boxed(),
                2 => stream::iter(
                    std::iter::repeat_n("event: ping\ndata: {}\n\n", 10)
                        .chain(["event: message_stop\ndata: {}\n\n"]),
                )
                .then(|chunk| async move {
                    tokio::time::sleep(Duration::from_secs(200)).await;
                    Ok(Bytes::from_static(chunk.as_bytes()))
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

    #[tokio::test(start_paused = true)]
    async fn silent_body_replays_but_heartbeats_keep_the_next_stream_alive() {
        let (http, mut policy) = transport(
            StalledThenHealthy(AtomicUsize::new(1)),
            RequestBudget::default(),
            "foreground",
        );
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
    async fn finite_budget_reserves_another_attempt_after_silent_headers_or_body() {
        let (http, _) = transport(
            StalledThenHealthy(AtomicUsize::new(0)),
            RequestBudget::try_from(60).unwrap(),
            "foreground",
        );
        let error = http
            .execute(HttpRequest::new(
                agentkit_http::Method::POST,
                "https://example.invalid",
            ))
            .await
            .unwrap_err();
        assert!(
            matches!(error, HttpError::Timeout { timeout, .. } if timeout == Duration::from_secs(30))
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
            "foreground",
        );
        assert_eq!(policy.attempt_timeout, None);
        assert_eq!(policy.retry_budget, Duration::from_secs(7));
        assert!(policy.logical_deadline().is_some());
    }
}
