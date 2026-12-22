//! A subscription turn can survive repeated status failures and one protocol
//! replay. AgentKit owns transport retries within each attempt.
use super::*;
use agentkit_core::{CancellationController, TurnCancellation};
use agentkit_loop::{
    ProviderFailure, ProviderFailureReason as Reason, ProviderRetryEvent as Event, RetryAccounting,
    RetryObserver, RetryProgress,
};
use futures_util::{
    FutureExt as _,
    future::{BoxFuture, Either, select},
};
use std::pin::pin;
use tokio::{
    sync::{Mutex, OwnedMutexGuard},
    time::{Instant, sleep_until},
};

pub(super) struct ResponsesSession {
    live: Arc<Mutex<OpenAIResponsesSession>>,
    pub(super) model: Option<String>,
    replace: bool,
    observer: Option<Arc<dyn RetryObserver>>,
    pub(super) budget: Duration,
}

impl ResponsesSession {
    pub(super) async fn start(
        adapter: OpenAIResponsesAdapter,
        config: SessionConfig,
    ) -> Result<Self, LoopError> {
        let replace = config.consumer_capabilities.response_attempt_supersession;
        let live = adapter.start_session(config).await?;
        Ok(Self {
            model: live.model_name().map(str::to_owned),
            live: Arc::new(Mutex::new(live)),
            replace,
            observer: None,
            budget: subscription_resilience().retry_budget,
        })
    }

    pub(super) fn set_retry_observer(&mut self, observer: Option<Arc<dyn RetryObserver>>) {
        self.observer = observer;
    }

    pub(super) async fn begin(
        &self,
        request: TurnRequest,
        cancel: Option<TurnCancellation>,
    ) -> Result<ResponsesTurn, LoopError> {
        // A non-waiting lease extends upstream's exclusive checkout across the
        // gap between a failed stream and its replacement. No callback can wait
        // on the lease. Error, cancellation and drop release it automatically.
        let mut live = self
            .live
            .clone()
            .try_lock_owned()
            .map_err(|_| protocol("Responses session already in use"))?;
        let tracker = Arc::new(Attempt {
            observer: self.observer.clone(),
            started: Instant::now(),
            prior: RetryAccounting::default(),
            stopped: OnceLock::new(),
        });
        tracker.install(&mut live);
        let (result, hint) = with_hint(live.begin_turn(request.clone(), cancel.clone())).await;
        let mut turn = ResponsesTurn {
            inner: None,
            deadline: tracker.started.checked_add(self.budget),
            tracker,
            replay: Some(Replay {
                live,
                request,
                replace: self.replace,
            }),
            pending: None,
            emitted: false,
            done: false,
            protocol_replayed: false,
        };
        match result {
            Ok(inner) => turn.inner = Some(inner),
            Err(error) => {
                turn.schedule(error, false, hint)?;
                turn.reopen(cancel.as_ref()).await?;
            }
        }
        Ok(turn)
    }
}

// Upstream sends Stopped synchronously before returning an error. Hold that
// one snapshot until we know whether the error is terminal for the caller.
struct Attempt {
    observer: Option<Arc<dyn RetryObserver>>,
    started: Instant,
    prior: RetryAccounting,
    stopped: OnceLock<ProviderFailure>,
}

impl Attempt {
    // The session outlives individual turns. Do not retain or destroy the
    // caller's observer on a later checkout of the session.
    fn install(self: &Arc<Self>, live: &mut OpenAIResponsesSession) {
        let weak = Arc::downgrade(self);
        live.set_retry_observer(Some(Arc::new(move |event| {
            if let Some(attempt) = weak.upgrade() {
                attempt.on_retry_event(event);
            }
        })));
    }

    fn emit(&self, event: Event) {
        if let Some(observer) = &self.observer {
            observer.on_retry_event(event);
        }
    }

    fn add_prior(&self, accounting: &mut RetryAccounting) {
        accounting.attempts += self.prior.attempts;
        accounting.completed_backoff += self.prior.completed_backoff;
        accounting.elapsed = self.started.elapsed();
    }

    fn finish(&self, error: LoopError, reason: Option<Reason>) -> LoopError {
        let Some(mut failure) = self.stopped.get().copied() else {
            return error;
        };
        if let Some(reason) = reason {
            failure.reason = reason;
        }
        failure.accounting.elapsed = self.started.elapsed();
        self.emit(Event::Stopped(failure));
        if failure.reason == Reason::Cancelled {
            LoopError::Cancelled
        } else {
            LoopError::ProviderFailure(Box::new(failure))
        }
    }
}

impl RetryObserver for Attempt {
    fn on_retry_event(&self, mut event: Event) {
        match &mut event {
            Event::Stopped(failure) => {
                self.add_prior(&mut failure.accounting);
                let _ = self.stopped.set(*failure);
                return;
            }
            Event::Scheduled(progress) => self.add_prior(&mut progress.accounting),
            Event::Succeeded { accounting, .. } => self.add_prior(accounting),
            _ => {}
        }
        self.emit(event);
    }
}

// The upstream tracker retains historical status codes on authentication
// and protocol stops. Only HttpStatus identifies a rejected HTTP send. A
// ResponseFailed frame on a reused socket may belong to the preceding turn.
fn retry_status(failure: &ProviderFailure) -> bool {
    failure.reason == Reason::HttpStatus
        && failure
            .upstream
            .http_status
            .is_some_and(|status| !(200..300).contains(&status))
        && failure.upstream.code != agentkit_loop::UpstreamErrorKind::ContextLengthExceeded
}

// The adapter does not include headers in its terminal snapshot. Carry just
// the normalized delay from the last HTTP response within this operation.
tokio::task_local! {
    pub(super) static RETRY_HINT: std::cell::Cell<Option<Duration>>;
}

async fn with_hint<F: Future>(operation: F) -> (F::Output, Option<Duration>) {
    RETRY_HINT
        .scope(std::cell::Cell::new(None), async {
            (operation.await, RETRY_HINT.with(std::cell::Cell::get))
        })
        .await
}

struct Replay {
    live: OwnedMutexGuard<OpenAIResponsesSession>,
    request: TurnRequest,
    replace: bool,
}

type OpenResult = (
    Replay,
    Result<UpstreamOpenAIResponsesTurn, LoopError>,
    Option<Duration>,
);

enum Pending {
    Backoff {
        until: Instant,
        delay: Duration,
    },
    Opening {
        controller: CancellationController,
        future: BoxFuture<'static, OpenResult>,
    },
}

// timeout_at polls the operation first. Check the clock on every wake, even
// when the socket is ready and the timer driver hasn't fired yet.
async fn before_deadline<F: Future>(deadline: Option<Instant>, operation: F) -> Option<F::Output> {
    let Some(deadline) = deadline else {
        return Some(operation.await);
    };
    let timer = sleep_until(deadline);
    tokio::pin!(timer, operation);
    std::future::poll_fn(|cx| {
        if Instant::now() >= deadline || timer.as_mut().poll(cx).is_ready() {
            return std::task::Poll::Ready(None);
        }
        operation.as_mut().poll(cx).map(Some)
    })
    .await
}

pub(super) struct ResponsesTurn {
    inner: Option<UpstreamOpenAIResponsesTurn>,
    protocol_replayed: bool,
    tracker: Arc<Attempt>,
    deadline: Option<Instant>,
    replay: Option<Replay>,
    pending: Option<Pending>,
    emitted: bool,
    done: bool,
}

impl ResponsesTurn {
    fn stop(&mut self, error: LoopError, reason: Option<Reason>) -> LoopError {
        self.done = true;
        self.replay = None;
        self.tracker.finish(error, reason)
    }

    fn interrupt(&mut self, reason: Reason) -> LoopError {
        if let Some(Pending::Opening { controller, future }) = self.pending.take() {
            // Agentkit checks the cancellation generation before polling each
            // suspended operation. One synchronous poll finalizes its tracker
            // without driving the pending send or waiting inside on_cancelled.
            controller.interrupt();
            if let Some((_, Ok(mut turn), _)) = future.now_or_never() {
                turn.on_cancelled();
            }
        } else if let Some(inner) = &mut self.inner {
            inner.on_cancelled();
        }
        self.stop(LoopError::Cancelled, Some(reason))
    }

    pub(super) fn on_cancelled(&mut self) {
        if !self.done {
            let _ = self.interrupt(Reason::Cancelled);
        }
    }

    fn schedule(
        &mut self,
        error: LoopError,
        streaming: bool,
        hint: Option<Duration>,
    ) -> Result<(), LoopError> {
        let Some(failure) = self.tracker.stopped.get().copied().filter(|failure| {
            self.replay.is_some()
                && failure.accounting.attempts > 0
                && ((self.deadline.is_none() && retry_status(failure))
                    || (streaming && !self.protocol_replayed && failure.reason == Reason::Protocol))
        }) else {
            return Err(self.stop(error, None));
        };
        self.protocol_replayed |= failure.reason == Reason::Protocol;
        let delay = subscription_resilience()
            .retry_delay(self.tracker.prior.attempts as usize, None)
            .max(hint.unwrap_or_default());
        let until = Instant::now() + delay;
        if self.deadline.is_some_and(|end| until >= end) {
            return Err(self.stop(error, Some(Reason::RetryBudget)));
        }
        self.pending = Some(Pending::Backoff { until, delay });
        self.tracker.emit(Event::Scheduled(RetryProgress {
            route: failure.route,
            reason: failure.reason,
            upstream: failure.upstream,
            accounting: failure.accounting,
            next_delay: delay,
        }));
        Ok(())
    }

    async fn reopen(&mut self, cancel: Option<&TurnCancellation>) -> Result<(), LoopError> {
        while self.pending.is_some() {
            self.open_once(cancel).await?;
        }
        Ok(())
    }

    async fn open_once(&mut self, cancel: Option<&TurnCancellation>) -> Result<(), LoopError> {
        let interrupted = async {
            if let Some(cancel) = cancel {
                cancel.cancelled().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::pin!(interrupted);
        if let Some(Pending::Backoff { until, delay }) = self.pending {
            if let Either::Left(_) = select(&mut interrupted, pin!(sleep_until(until))).await {
                return Err(self.interrupt(Reason::Cancelled));
            }
            if self.deadline.is_some_and(|end| Instant::now() >= end) {
                return Err(self.interrupt(Reason::RetryBudget));
            }
            let Some(mut replay) = self.replay.take() else {
                return Err(self.interrupt(Reason::ReplayUnsafe));
            };
            let Some(failure) = self.tracker.stopped.get() else {
                return Err(protocol("Missing Responses retry accounting"));
            };
            let mut prior = failure.accounting;
            prior.completed_backoff += delay;
            self.tracker = Arc::new(Attempt {
                observer: self.tracker.observer.clone(),
                started: self.tracker.started,
                prior,
                stopped: OnceLock::new(),
            });
            self.tracker.install(&mut replay.live);
            // Keep the lease and in-flight request on the turn. Dropping one
            // next_event poll must neither lose accounting nor repeat the send.
            let controller = CancellationController::new();
            let checkpoint = controller.handle().checkpoint();
            self.pending = Some(Pending::Opening {
                controller,
                future: Box::pin(async move {
                    let (result, hint) = with_hint(
                        replay
                            .live
                            .begin_turn(replay.request.clone(), Some(checkpoint)),
                    )
                    .await;
                    (replay, result, hint)
                }),
            });
        }
        let Some(Pending::Opening { future, .. }) = &mut self.pending else {
            return Err(self.interrupt(Reason::ReplayUnsafe));
        };
        let outcome = match select(interrupted, pin!(before_deadline(self.deadline, future))).await
        {
            Either::Left(_) => Err(Reason::Cancelled),
            Either::Right((None, _)) => Err(Reason::RetryBudget),
            Either::Right((Some(result), _)) => Ok(result),
        };
        let (replay, result, hint) = outcome.map_err(|reason| self.interrupt(reason))?;
        self.pending = None;
        self.replay = Some(replay);
        match result {
            Ok(inner) => self.inner = Some(inner),
            Err(error) => self.schedule(error, false, hint)?,
        }
        Ok(())
    }

    pub(super) async fn next_event(
        &mut self,
        cancel: Option<TurnCancellation>,
    ) -> Result<Option<ModelTurnEvent>, LoopError> {
        if self.done {
            return Ok(None);
        }
        loop {
            if self.pending.is_some() {
                self.reopen(cancel.as_ref()).await?;
            }
            let inner = self
                .inner
                .as_mut()
                .ok_or_else(|| protocol("Missing Responses turn"))?;
            let next = with_hint(inner.next_event(cancel.clone()));
            let (result, hint) = if self.tracker.prior.attempts == 0 {
                next.await
            } else {
                let Some(result) = before_deadline(self.deadline, next).await else {
                    return Err(self.interrupt(Reason::RetryBudget));
                };
                result
            };
            match result {
                Ok(event) => {
                    self.done = matches!(event, None | Some(ModelTurnEvent::Finished(_)));
                    self.emitted =
                        !matches!(event, Some(ModelTurnEvent::ResponseAttemptSuperseded));
                    if self.done || self.replay.as_ref().is_some_and(|r| !r.replace) {
                        self.replay = None;
                    }
                    return Ok(event);
                }
                Err(error) => {
                    self.schedule(error, true, hint)?;
                    if std::mem::take(&mut self.emitted) {
                        return Ok(Some(ModelTurnEvent::ResponseAttemptSuperseded));
                    }
                }
            }
        }
    }
}
