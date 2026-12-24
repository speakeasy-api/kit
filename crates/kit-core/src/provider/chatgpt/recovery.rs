//! One protocol replay inside a subscription turn. Agentkit owns transport
//! retries, but finalizes its tracker and releases its socket on malformed input.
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
    pub(super) allow_replay: bool,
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
            allow_replay: true,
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
        cancel: Option<&TurnCancellation>,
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
        let inner = live
            .begin_turn(request.clone(), cancel)
            .await
            .map_err(|error| tracker.finish(error, None))?;
        Ok(ResponsesTurn {
            inner,
            deadline: tracker.started.checked_add(self.budget),
            tracker,
            replay: self.allow_replay.then_some(Replay {
                live,
                request,
                replace: self.replace,
            }),
            pending: None,
            emitted: false,
            done: false,
        })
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

struct Replay {
    live: OwnedMutexGuard<OpenAIResponsesSession>,
    request: TurnRequest,
    replace: bool,
}

enum Pending {
    Backoff {
        until: Instant,
        delay: Duration,
    },
    Opening {
        controller: CancellationController,
        future: BoxFuture<'static, Result<UpstreamOpenAIResponsesTurn, LoopError>>,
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
    inner: UpstreamOpenAIResponsesTurn,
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
            if let Some(Ok(mut turn)) = future.now_or_never() {
                turn.on_cancelled();
            }
        } else {
            self.inner.on_cancelled();
        }
        self.stop(LoopError::Cancelled, Some(reason))
    }

    pub(super) fn on_cancelled(&mut self) {
        if !self.done {
            let _ = self.interrupt(Reason::Cancelled);
        }
    }

    async fn reopen(&mut self, cancel: Option<&TurnCancellation>) -> Result<(), LoopError> {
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
            let Some(Replay {
                mut live, request, ..
            }) = self.replay.take()
            else {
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
            self.tracker.install(&mut live);
            // Keep the lease and in-flight request on the turn. Dropping one
            // next_event poll must neither lose accounting nor repeat the send.
            let controller = CancellationController::new();
            let checkpoint = controller.handle().checkpoint();
            self.pending = Some(Pending::Opening {
                controller,
                future: Box::pin(async move { live.begin_turn(request, Some(&checkpoint)).await }),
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
        let result = outcome.map_err(|reason| self.interrupt(reason))?;
        self.pending = None;
        let mut replacement = result.map_err(|error| self.stop(error, None))?;
        replacement.inherit_unclassified_retries(&self.inner);
        self.inner = replacement;
        Ok(())
    }

    pub(super) fn drain_ready(&mut self, out: &mut std::collections::VecDeque<ModelTurnEvent>) {
        if self.done || self.pending.is_some() || self.tracker.prior.attempts > 0 {
            return;
        }
        let before = out.len();
        self.inner.drain_ready(out);
        if out.len() > before {
            self.emitted = true;
            if self.replay.as_ref().is_some_and(|r| !r.replace) {
                self.replay = None;
            }
        }
    }

    pub(super) async fn next_event(
        &mut self,
        cancel: Option<&TurnCancellation>,
    ) -> Result<Option<ModelTurnEvent>, LoopError> {
        if self.done {
            return Ok(None);
        }
        loop {
            if self.pending.is_some() {
                Box::pin(self.reopen(cancel)).await?;
            }
            let next = self.inner.next_event(cancel);
            let result = if self.tracker.prior.attempts == 0 {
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
                    let Some(failure) = self.tracker.stopped.get().copied().filter(|failure| {
                        self.replay.is_some()
                            && failure.reason == Reason::Protocol
                            && failure.accounting.attempts > 0
                    }) else {
                        return Err(self.stop(error, None));
                    };
                    let delay = subscription_resilience().retry_delay(0, None);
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
                    if self.emitted {
                        return Ok(Some(ModelTurnEvent::ResponseAttemptSuperseded));
                    }
                }
            }
        }
    }
}
