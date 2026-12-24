//! Speculation owns only snapshots and a cancellable task, never live transcripts.
use super::{context_window, latest_context_tokens, policy::CompactionConfig};
use agentkit_compaction::{CompactionError, CompactionReason, Compactor, StrategyCompactor};
use agentkit_core::{Item, Part, TurnCancellation};
use futures_util::future::{Either, select};
use std::{
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::task::JoinHandle;

type Factory = dyn Fn() -> Result<(StrategyCompactor, u64), String> + Send + Sync;
type Revision = dyn Fn() -> Result<u64, String> + Send + Sync;

const MAX_ATTEMPTS: u8 = 3;

// A single bounded FIFO preserves transition order without blocking the runtime
// on the home filesystem. Diagnostics are best effort when the queue fills.
type Write = Box<dyn FnOnce() + Send>;
fn writer() -> Option<&'static std::sync::mpsc::SyncSender<Write>> {
    use std::sync::{OnceLock, mpsc};
    static WRITER: OnceLock<Option<mpsc::SyncSender<Write>>> = OnceLock::new();
    WRITER
        .get_or_init(|| {
            let (sender, receiver) = mpsc::sync_channel::<Write>(256);
            std::thread::Builder::new()
                .name("precompaction-log".into())
                .spawn(move || {
                    for write in receiver {
                        write();
                    }
                })
                .ok()?;
            Some(sender)
        })
        .as_ref()
}

fn enqueue(directory: &std::path::Path, event: impl serde::Serialize + Send + 'static) {
    let at = std::time::SystemTime::now();
    if let Some(writer) = writer() {
        let directory = directory.to_owned();
        let _ = writer.try_send(Box::new(move || {
            crate::fatal::append_diagnostic(&directory, "precompaction.jsonl", &event, at);
        }));
    }
}

// Never include model output, provider errors or transcript contents in diagnostics.
#[derive(Clone)]
struct Attempt {
    // Only the worker and its owner share this gate. Publish to the bounded
    // queue in transition order, never under the registry lock. Poison disables
    // further outcome reporting for this attempt, not checkpoint delivery.
    reported: Arc<Mutex<bool>>,
    directory: Option<std::path::PathBuf>,
    number: u8,
    ticket: u64,
    started: tokio::time::Instant,
    timeout_seconds: u64,
}

impl Attempt {
    fn finish(&self, outcome: &'static str) {
        if let Ok(mut reported) = self.reported.lock()
            && !*reported
        {
            *reported = true;
            self.record(outcome);
        }
    }

    fn record(&self, outcome: &'static str) {
        let Some(directory) = &self.directory else {
            return;
        };
        #[derive(serde::Serialize)]
        struct Event {
            attempt: u8,
            ticket: u64,
            timeout_seconds: u64,
            elapsed_ms: u128,
            outcome: &'static str,
        }
        let event = Event {
            attempt: self.number,
            ticket: self.ticket,
            timeout_seconds: self.timeout_seconds,
            elapsed_ms: self.started.elapsed().as_millis(),
            outcome,
        };
        enqueue(directory, event);
    }
}

pub(super) struct Preparation {
    directory: Option<std::path::PathBuf>,
    factory: Box<Factory>,
    revision: Box<Revision>,
    state: Mutex<State>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Checkpoint {
    usage_position: usize,
    used: u64,
    window: u64,
    generation: Option<u64>,
    revision: u64,
}

#[derive(Default)]
struct State {
    // Writers: arm reserves/publishes, take transfers ownership, cancel invalidates.
    // Reservations survive callback failure/unwind. A distinct usage checkpoint,
    // cancellation generation, or selection revision can reserve another
    // attempt up to MAX_ATTEMPTS; only successful foreground compaction resets the cycle.
    // All guarded fields are scalars except task, which is always moved out before
    // drop. Task/Preparation destruction and unwinding abort without a held guard.
    attempts: u8,
    checkpoint: Option<Checkpoint>,
    ticket: u64,
    task: Option<Task>,
}

struct Task {
    attempt: Attempt,
    snapshot: Arc<[Arc<Item>]>,
    revision: u64,
    cancellation: Option<TurnCancellation>,
    deadline: tokio::time::Instant,
    // Completion outcome only; not a second ownership registry. The worker is
    // the sole writer and publishes success before returning. Readers use it
    // only after handle.is_finished(); panic/abort leave the default false.
    // No destructor or unwind path acquires the registry lock.
    succeeded: Arc<AtomicBool>,
    handle: JoinHandle<Result<Vec<Arc<Item>>, CompactionError>>,
}

impl Task {
    fn discard(&self, reason: &'static str) {
        self.handle.abort();
        if let Ok(mut reported) = self.attempt.reported.lock() {
            *reported = true;
            self.attempt.record(reason);
        }
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        self.handle.abort();
        self.attempt.finish("aborted");
    }
}

impl Preparation {
    pub(super) fn new(
        session_id: String,
        factory: impl Fn() -> Result<(StrategyCompactor, u64), String> + Send + Sync + 'static,
        revision: impl Fn() -> Result<u64, String> + Send + Sync + 'static,
    ) -> Self {
        Self {
            directory: crate::fatal::diagnostic_directory(&session_id),
            factory: Box::new(factory),
            revision: Box::new(revision),
            state: Mutex::new(State::default()),
        }
    }

    pub(super) fn cancel(&self, reset: bool) {
        let task = if let Ok(mut state) = self.state.lock() {
            state.ticket = state.ticket.wrapping_add(1);
            if reset {
                state.attempts = 0;
                state.checkpoint = None;
            }
            state.task.take()
        } else {
            None
        };
        // Task abort/drop and all callbacks run outside the state lock. Poison
        // disables speculation; we never repair or trust a poisoned registry.
        if let Some(task) = task {
            task.discard("cancelled");
        }
    }

    pub(super) fn arm(
        &self,
        live: &[Arc<Item>],
        policy: &CompactionConfig,
        cancellation: Option<TurnCancellation>,
    ) {
        let started = tokio::time::Instant::now();
        let deadline = started + Duration::from_secs(policy.precompute_timeout_seconds);
        let Ok(revision) = (self.revision)() else {
            self.cancel(false);
            return;
        };
        // Provider measurements alone determine eligibility; resolve policy and
        // inspect the immutable transcript before taking the registry lock.
        let Some(used) = latest_context_tokens(live) else {
            return;
        };
        let Some(window) = context_window(live) else {
            return;
        };
        let thresholds = policy.resolve(window);
        let eligible = used >= thresholds.prepare_tokens
            && used < thresholds.apply_tokens
            && !cancellation
                .as_ref()
                .is_some_and(TurnCancellation::is_cancelled);
        let checkpoint = Checkpoint {
            usage_position: live
                .iter()
                .rposition(|item| item.usage.is_some())
                .unwrap_or(0),
            used,
            window,
            generation: cancellation.as_ref().map(TurnCancellation::generation),
            revision,
        };
        let (ticket, old_task, eligible, number) = {
            let Ok(mut state) = self.state.lock() else {
                return;
            };
            let invalid = state.task.as_ref().is_some_and(|task| {
                task.revision != revision
                    // New provider usage permits a retry of a completed
                    // failure, never replacement of a paid successful summary.
                    || (eligible
                        && state.attempts < MAX_ATTEMPTS
                        && task.handle.is_finished()
                        && !task.succeeded.load(Ordering::Acquire)
                        && state.checkpoint != Some(checkpoint))
                    || task
                        .cancellation
                        .as_ref()
                        .is_some_and(TurnCancellation::is_cancelled)
            });
            let old_task = if invalid { state.task.take() } else { None };
            let eligible = eligible
                && state.task.is_none()
                && state.attempts < MAX_ATTEMPTS
                && state.checkpoint != Some(checkpoint);
            if invalid || eligible {
                state.ticket = state.ticket.wrapping_add(1);
            }
            if eligible {
                state.attempts += 1;
                state.checkpoint = Some(checkpoint);
            }
            (state.ticket, old_task, eligible, state.attempts)
        };
        if let Some(task) = old_task {
            task.discard(if task.revision != revision {
                "selection_changed"
            } else if task
                .cancellation
                .as_ref()
                .is_some_and(TurnCancellation::is_cancelled)
            {
                "cancelled"
            } else {
                "retrying"
            });
        }
        if !eligible {
            return;
        }
        let attempt = Attempt {
            reported: Arc::new(Mutex::new(false)),
            directory: self.directory.clone(),
            number,
            ticket,
            started,
            timeout_seconds: policy.precompute_timeout_seconds,
        };
        attempt.record("started");
        let Ok((compactor, frozen_revision)) = (self.factory)() else {
            attempt.record("snapshot_failed");
            return;
        };
        if frozen_revision != revision {
            attempt.record("selection_changed");
            return;
        }
        let snapshot: Arc<[Arc<Item>]> = live
            .iter()
            .filter(|item| !crate::protocols::acp::model_switch::is_compact_marker(item))
            .cloned()
            .collect();
        let input = Arc::clone(&snapshot);
        let arm_cancellation = cancellation.clone();
        let succeeded = Arc::new(AtomicBool::new(false));
        let completion = succeeded.clone();
        let worker = attempt.clone();
        let handle = tokio::spawn(async move {
            let cancelled = async {
                if let Some(cancellation) = &cancellation {
                    cancellation.cancelled().await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            let compact = compactor.compact(
                &input,
                CompactionReason::Custom("speculative context preparation".into()),
                cancellation.clone(),
            );
            // Poll cancellation first when both futures are ready.
            let compact = crate::request_budget::RequestBudget::during_preparation(
                worker.timeout_seconds,
                compact,
            );
            let compact = tokio::time::timeout_at(deadline, compact);
            let result = match select(pin!(cancelled), pin!(compact)).await {
                Either::Left(_) => Err(CompactionError::Cancelled),
                Either::Right((Ok(result), _)) => result,
                Either::Right((Err(_), _)) => {
                    worker.finish("timed_out");
                    return Err(CompactionError::Failed(
                        "preparation request budget expired".into(),
                    ));
                }
            };
            worker.finish(match &result {
                Ok(items) if items.is_empty() => "empty",
                Ok(_) => "completed",
                Err(CompactionError::Cancelled) => "cancelled",
                Err(_) if tokio::time::Instant::now() >= deadline => "timed_out",
                Err(_) => "failed",
            });
            completion.store(
                result.as_ref().is_ok_and(|items| !items.is_empty()),
                Ordering::Release,
            );
            result
        });
        let mut task = Some(Task {
            attempt,
            snapshot,
            revision,
            cancellation: arm_cancellation,
            deadline,
            succeeded,
            handle,
        });
        if let Ok(mut state) = self.state.lock()
            && state.ticket == ticket
            && state.task.is_none()
        {
            state.task = task.take();
        }
        if let Some(task) = task {
            task.discard("cancelled");
        }
    }

    fn valid(&self, task: &Task, cancellation: Option<&TurnCancellation>) -> bool {
        if cancellation.is_some_and(TurnCancellation::is_cancelled)
            || task.cancellation.as_ref().is_some_and(|c| c.is_cancelled())
        {
            task.discard("cancelled");
            return false;
        }
        if (self.revision)().ok() != Some(task.revision) {
            task.discard("selection_changed");
            return false;
        }
        true
    }

    pub(super) async fn take(
        &self,
        live: &[Arc<Item>],
        cancellation: Option<TurnCancellation>,
        recovery: bool,
    ) -> Option<Vec<Arc<Item>>> {
        let (task, attempts) = {
            let mut state = self.state.lock().ok()?;
            state.ticket = state.ticket.wrapping_add(1);
            (state.task.take(), state.attempts)
        };
        let Some(mut task) = task else {
            #[derive(serde::Serialize)]
            struct Unavailable {
                outcome: &'static str,
                attempts: u8,
            }
            enqueue(
                self.directory.as_deref()?,
                Unavailable {
                    outcome: "unavailable",
                    attempts,
                },
            );
            return None;
        };
        if !self.valid(&task, cancellation.as_ref()) {
            return None;
        }
        // Forced recovery has its own shorter deadline. Preserve it for a
        // fresh summary if a prepared checkpoint isn't immediately available.
        if recovery && !task.handle.is_finished() {
            task.discard("pending_at_recovery");
            return None;
        }
        if !live.starts_with(&task.snapshot) {
            task.discard("prefix_changed");
            return None;
        }
        let cancelled = async {
            if let Some(cancellation) = &cancellation {
                cancellation.cancelled().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        // The whole preparation shares one request budget measured from arm,
        // including multi-step/subscription pipelines. Taking never extends it.
        // Timeout polls the handle first: an already completed result remains
        // reusable after this computation deadline, which is not a cache TTL.
        // Timeout drops Task (aborting it), allowing foreground fallback.
        let wait = tokio::time::timeout_at(task.deadline, &mut task.handle);
        let outcome = match select(pin!(cancelled), pin!(wait)).await {
            Either::Left(_) => Err("cancelled"),
            Either::Right((Err(_), _)) => Err("wait_timed_out"),
            Either::Right((Ok(Err(_)), _)) => Err("join_failed"),
            Either::Right((Ok(Ok(result)), _)) => result.map_err(|_| "fallback"),
        };
        let compacted = outcome.map_err(|reason| task.discard(reason)).ok()?;
        if !self.valid(&task, cancellation.as_ref()) {
            return None;
        }
        let Some(candidate) = merge(&task.snapshot, compacted, live) else {
            task.attempt.record("merge_failed");
            return None;
        };
        if recovery {
            let is_directive = |item: &&Arc<Item>| {
                item.kind == agentkit_core::ItemKind::User && !super::is_compaction_summary(item)
            };
            if let Some(directive) = live.iter().rev().find(is_directive)
                && !candidate
                    .iter()
                    .filter(is_directive)
                    .any(|item| item.parts == directive.parts)
            {
                task.attempt.record("missing_directive");
                return None;
            }
        }
        task.attempt.record("reused");
        Some(candidate)
    }
}

fn merge(
    snapshot: &[Arc<Item>],
    mut compacted: Vec<Arc<Item>>,
    live: &[Arc<Item>],
) -> Option<Vec<Arc<Item>>> {
    if compacted.is_empty() || !live.starts_with(snapshot) {
        return None;
    }
    for mut item in live[snapshot.len()..].iter().cloned() {
        if item
            .parts
            .iter()
            .any(|part| matches!(part, Part::Reasoning(_)))
        {
            Arc::make_mut(&mut item)
                .parts
                .retain(|part| !matches!(part, Part::Reasoning(_)));
        }
        if !item.parts.is_empty() || crate::modes::is_marker(&item) {
            compacted.push(item);
        }
    }
    // Pipeline output should already be clean, but never retain stale occupancy.
    for item in &mut compacted {
        if item.usage.is_some() {
            Arc::make_mut(item).usage = None;
        }
    }
    Some(compacted)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_macros,
    clippy::disallowed_methods
)]
mod tests {
    use super::*;
    use agentkit_compaction::{
        CompactionContext, CompactionPipeline, CompactionRequest, CompactionResult,
        CompactionStrategy, DropReasoningStrategy,
    };
    use agentkit_core::{CancellationController, ItemKind, MetadataMap, TokenUsage, Usage};
    use async_trait::async_trait;
    use std::sync::Arc;
    use tokio::sync::Notify;

    fn response(used: u64) -> Arc<Item> {
        let mut metadata = MetadataMap::new();
        metadata.insert("context_window".into(), 200_000u64.into());
        metadata.insert("context_used".into(), used.into());
        Item::text(ItemKind::Assistant, "response")
            .with_usage(Usage::new(TokenUsage::new(used, 0)).with_metadata(metadata))
            .into()
    }

    #[test]
    fn exact_prefix_required_even_when_item_identity_matches() {
        let snapshot = vec![response(145_000)];
        let mut live = snapshot.clone();
        Arc::make_mut(&mut live[0]).parts = vec![Part::text("edited in place")];
        assert!(
            merge(
                &snapshot,
                vec![Item::text(ItemKind::Assistant, "summary").into()],
                &live,
            )
            .is_none()
        );
    }

    #[test]
    fn merges_new_tail_without_stale_usage() {
        let snapshot = vec![response(145_000)];
        let mut live = snapshot.clone();
        live.push(response(160_000));
        live.push(Item::text(ItemKind::User, "new instruction").into());
        let result = merge(
            &snapshot,
            vec![Item::text(ItemKind::Assistant, "summary").into()],
            &live,
        )
        .unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result[2], live[2]);
        assert!(result.iter().all(|item| item.usage.is_none()));
    }

    #[test]
    fn merge_preserves_legacy_metadata_only_reminder_but_not_other_empty_items() {
        let snapshot = vec![response(145_000)];
        let mut live = snapshot.clone();
        let mut reminder = Item::new(ItemKind::Notification, vec![]);
        reminder.metadata.insert(
            "kit.persistent.reminder".into(),
            serde_json::json!({"review":true}),
        );
        live.push(Item::new(ItemKind::Notification, vec![]).into());
        live.push(reminder.clone().into());
        let result = merge(&snapshot, vec![response(1)], &live).unwrap();
        assert_eq!(&result[1..], &[reminder.into()]);
    }

    #[tokio::test]
    async fn unmeasured_tail_does_not_override_provider_usage() {
        let (preparation, started, dropped) = pending();
        let mut live = vec![response(145_000)];
        live.push(Item::text(ItemKind::User, "x".repeat(200_000)).into());
        preparation.arm(&live, &CompactionConfig::default(), None);
        observed(&started).await;
        let result = merge(
            &live[..1],
            vec![Item::text(ItemKind::Assistant, "summary").into()],
            &live,
        )
        .unwrap();
        assert_eq!(result[1], live[1]);
        preparation.cancel(false);
        observed(&dropped).await;
    }

    struct Pending {
        started: Arc<Notify>,
        dropped: Arc<Notify>,
    }
    struct OnDrop(Arc<Notify>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }
    #[async_trait]
    impl CompactionStrategy for Pending {
        async fn apply(
            &self,
            _: CompactionRequest,
            _: &mut CompactionContext<'_>,
        ) -> Result<CompactionResult, CompactionError> {
            let _guard = OnDrop(self.dropped.clone());
            self.started.notify_one();
            std::future::pending().await
        }
    }

    fn pending() -> (Preparation, Arc<Notify>, Arc<Notify>) {
        let started = Arc::new(Notify::new());
        let dropped = Arc::new(Notify::new());
        let (start, drop) = (started.clone(), dropped.clone());
        let preparation = Preparation::new(
            String::new(),
            move || {
                Ok((
                    StrategyCompactor::new(
                        |_, _| None,
                        Pending {
                            started: start.clone(),
                            dropped: drop.clone(),
                        },
                    ),
                    0,
                ))
            },
            || Ok(0),
        );
        (preparation, started, dropped)
    }

    fn enable_diagnostics(preparation: &mut Preparation) -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        preparation.directory = Some(root.path().to_owned());
        root
    }

    fn diagnostics(preparation: &Preparation) -> Vec<serde_json::Value> {
        let (tx, rx) = std::sync::mpsc::channel();
        writer()
            .unwrap()
            .send(Box::new(move || tx.send(()).unwrap()))
            .unwrap();
        rx.recv().unwrap();
        let file = preparation
            .directory
            .as_ref()
            .unwrap()
            .join("precompaction.jsonl");
        std::fs::read_to_string(file)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["event"].clone())
            .collect()
    }

    async fn observed(notify: &Notify) {
        tokio::time::timeout(std::time::Duration::from_secs(5), notify.notified())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn cancellation_drops_pending_pipeline() {
        let (preparation, started, dropped) = pending();
        let cancellation = CancellationController::new();
        preparation.arm(
            &[response(145_000)],
            &CompactionConfig::default(),
            Some(cancellation.handle().checkpoint()),
        );
        observed(&started).await;
        cancellation.interrupt();
        observed(&dropped).await;
    }

    #[tokio::test]
    async fn dropping_owner_aborts_pipeline() {
        let (preparation, started, dropped) = pending();
        preparation.arm(&[response(145_000)], &CompactionConfig::default(), None);
        observed(&started).await;
        drop(preparation);
        observed(&dropped).await;
    }

    #[tokio::test]
    async fn current_turn_cancellation_interrupts_pending_candidate() {
        let (preparation, started, dropped) = pending();
        let live = [response(145_000)];
        let mut preparation = preparation;
        let _root = enable_diagnostics(&mut preparation);
        preparation.arm(&live, &CompactionConfig::default(), None);
        observed(&started).await;
        let cancellation = CancellationController::new();
        let checkpoint = cancellation.handle().checkpoint();
        cancellation.interrupt();
        assert!(
            preparation
                .take(&live, Some(checkpoint), false)
                .await
                .is_none()
        );
        observed(&dropped).await;
        assert_eq!(
            diagnostics(&preparation).last().unwrap()["outcome"],
            "cancelled"
        );
    }

    #[tokio::test]
    async fn manual_cancellation_spends_attempt_until_foreground_success() {
        let (preparation, started, dropped) = pending();
        preparation.arm(&[response(145_000)], &CompactionConfig::default(), None);
        observed(&started).await;
        preparation.cancel(false);
        observed(&dropped).await;
        assert_eq!(preparation.state.lock().unwrap().attempts, 1);
        preparation.cancel(true);
        assert_eq!(preparation.state.lock().unwrap().attempts, 0);
    }

    #[tokio::test]
    async fn ready_candidate_is_reused_only_at_same_revision() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let revision = Arc::new(AtomicU64::new(0));
        let current = revision.clone();
        let preparation = Preparation::new(
            String::new(),
            || {
                Ok((
                    StrategyCompactor::new(
                        |_, _| None,
                        CompactionPipeline::new().with_strategy(DropReasoningStrategy::new()),
                    ),
                    0,
                ))
            },
            move || Ok(current.load(Ordering::SeqCst)),
        );
        let live = [response(145_000)];
        preparation.arm(&live, &CompactionConfig::default(), None);
        // Join completion is an explicit task boundary, not a timing assumption.
        loop {
            if preparation
                .state
                .lock()
                .unwrap()
                .task
                .as_ref()
                .unwrap()
                .handle
                .is_finished()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        revision.store(1, Ordering::SeqCst);
        assert!(preparation.take(&live, None, false).await.is_none());
    }

    struct Gated {
        started: Arc<Notify>,
        release: Arc<Notify>,
    }
    #[async_trait]
    impl CompactionStrategy for Gated {
        async fn apply(
            &self,
            _: CompactionRequest,
            _: &mut CompactionContext<'_>,
        ) -> Result<CompactionResult, CompactionError> {
            self.started.notify_one();
            self.release.notified().await;
            Ok(CompactionResult {
                transcript: vec![Item::text(ItemKind::Assistant, "prepared summary").into()],
                replaced_items: 1,
                metadata: MetadataMap::new(),
            })
        }
    }

    fn gated() -> (Preparation, Arc<Notify>, Arc<Notify>) {
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let (start, gate) = (started.clone(), release.clone());
        let preparation = Preparation::new(
            String::new(),
            move || {
                Ok((
                    StrategyCompactor::new(
                        |_, _| None,
                        Gated {
                            started: start.clone(),
                            release: gate.clone(),
                        },
                    ),
                    0,
                ))
            },
            || Ok(0),
        );
        (preparation, started, release)
    }

    #[tokio::test]
    async fn arms_without_waiting_and_reuses_pending_pipeline() {
        let (preparation, started, release) = gated();
        let mut live = vec![response(145_000)];
        preparation.arm(&live, &CompactionConfig::default(), None);
        observed(&started).await;
        live.push(Item::text(ItemKind::User, "appended instruction").into());
        let take = preparation.take(&live, None, false);
        let release_work = async {
            release.notify_one();
        };
        let (result, ()) = tokio::join!(take, release_work);
        let result = result.unwrap();
        assert_eq!(result[0].parts, vec![Part::text("prepared summary")]);
        assert_eq!(result[1], live[1]);
    }

    #[tokio::test]
    async fn ready_result_is_discarded_after_arm_turn_cancelled() {
        let (preparation, started, release) = gated();
        let cancellation = CancellationController::new();
        let live = [response(145_000)];
        preparation.arm(
            &live,
            &CompactionConfig::default(),
            Some(cancellation.handle().checkpoint()),
        );
        observed(&started).await;
        release.notify_one();
        loop {
            if preparation
                .state
                .lock()
                .unwrap()
                .task
                .as_ref()
                .unwrap()
                .handle
                .is_finished()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        cancellation.interrupt();
        assert!(
            preparation
                .take(&live, Some(cancellation.handle().checkpoint()), false)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn live_prefix_edit_cancels_pending_candidate() {
        let (preparation, started, dropped) = pending();
        let mut live = [response(145_000)];
        preparation.arm(&live, &CompactionConfig::default(), None);
        observed(&started).await;
        Arc::make_mut(&mut live[0]).parts.push(Part::text("edited"));
        assert!(preparation.take(&live, None, false).await.is_none());
        observed(&dropped).await;
    }

    #[test]
    fn media_and_files_are_preserved_in_prepared_output_and_tail() {
        use agentkit_core::{DataRef, Modality};
        for part in [
            Part::media(
                Modality::Image,
                "image/png",
                DataRef::Uri("https://x/i".into()),
            ),
            Part::file(DataRef::Uri("https://x/f".into())),
            Part::media(
                Modality::Image,
                "image/png",
                DataRef::InlineBytes(vec![1, 2, 3]),
            ),
        ] {
            let snapshot = vec![response(145_000)];
            let item = Arc::new(Item::new(ItemKind::User, vec![part]));
            let mut live = snapshot.clone();
            live.push(item.clone());
            let result = merge(&snapshot, vec![item.clone()], &live).unwrap();
            assert_eq!(result, vec![item.clone(), item]);
        }
    }

    #[test]
    fn large_retained_system_message_does_not_reject_prepared_output() {
        let snapshot = vec![response(145_000)];
        let system = Item::new(ItemKind::System, vec![Part::text("x".repeat(1_000_000))]);
        let prepared = vec![
            system.into(),
            Item::new(ItemKind::Assistant, vec![Part::text("summary")]).into(),
        ];
        assert_eq!(
            merge(&snapshot, prepared.clone(), &snapshot),
            Some(prepared)
        );
    }

    #[test]
    fn appended_reasoning_is_removed_before_installation() {
        let snapshot = vec![response(145_000)];
        let mut live = snapshot.clone();
        live.push(
            Item::new(
                ItemKind::Assistant,
                vec![Part::reasoning("private"), Part::text("answer")],
            )
            .into(),
        );
        let result = merge(
            &snapshot,
            vec![Item::text(ItemKind::Assistant, "summary").into()],
            &live,
        )
        .unwrap();
        assert_eq!(result[1].parts, vec![Part::text("answer")]);
    }

    #[test]
    fn factory_unwind_spends_reservation_without_poisoning_registry() {
        let preparation = Preparation::new(String::new(), || panic!("factory failed"), || Ok(0));
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            preparation.arm(&[response(145_000)], &CompactionConfig::default(), None);
        }));
        assert!(outcome.is_err());
        assert!(!preparation.state.is_poisoned());
        let state = preparation.state.lock().unwrap();
        assert_eq!(state.attempts, 1);
        assert!(state.task.is_none());
        drop(state);
        // A second boundary cannot call the panicking factory again this cycle.
        preparation.arm(&[response(145_000)], &CompactionConfig::default(), None);
    }

    #[tokio::test]
    async fn dropping_take_future_aborts_owned_pending_pipeline() {
        let (mut preparation, started, dropped) = pending();
        let _root = enable_diagnostics(&mut preparation);
        let live = [response(145_000)];
        let policy = CompactionConfig::default();
        preparation.arm(&live, &policy, None);
        observed(&started).await;
        let mut take = Box::pin(preparation.take(&live, None, false));
        assert!(futures_util::poll!(&mut take).is_pending());
        drop(take);
        observed(&dropped).await;
        assert!(preparation.state.lock().unwrap().task.is_none());
        assert_eq!(
            diagnostics(&preparation).last().unwrap()["outcome"],
            "aborted"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn forced_recovery_skips_a_stalled_preparation() {
        let (mut preparation, started, dropped) = pending();
        let _root = enable_diagnostics(&mut preparation);
        let live = [response(145_000)];
        preparation.arm(&live, &CompactionConfig::default(), None);
        observed(&started).await;
        tokio::time::advance(Duration::from_secs(90)).await;
        let before = tokio::time::Instant::now();
        assert!(preparation.take(&live, None, true).await.is_none());
        assert_eq!(before.elapsed(), Duration::ZERO);
        observed(&dropped).await;
        assert_eq!(
            diagnostics(&preparation).last().unwrap()["outcome"],
            "pending_at_recovery"
        );
    }

    #[tokio::test]
    async fn recovery_accepts_only_ready_candidates_preserving_the_directive() {
        for retained in [false, true] {
            let (mut preparation, started, release) = gated();
            let _root = enable_diagnostics(&mut preparation);
            let mut live = vec![
                Item::text(ItemKind::User, "directive").into(),
                response(145_000),
            ];
            preparation.arm(&live, &CompactionConfig::default(), None);
            observed(&started).await;
            release.notify_one();
            while !preparation
                .state
                .lock()
                .unwrap()
                .task
                .as_ref()
                .unwrap()
                .handle
                .is_finished()
            {
                tokio::task::yield_now().await;
            }
            if retained {
                live.push(Item::text(ItemKind::User, "new instruction").into());
            }
            assert_eq!(
                preparation.take(&live, None, true).await.is_some(),
                retained
            );
            let events = diagnostics(&preparation);
            let outcomes: Vec<_> = events
                .iter()
                .map(|event| event["outcome"].as_str().unwrap())
                .collect();
            let expected = if retained {
                "reused"
            } else {
                "missing_directive"
            };
            assert_eq!(outcomes, ["started", "completed", expected]);
        }
    }

    #[tokio::test]
    async fn poisoned_registry_disables_speculation_and_drop_still_aborts() {
        let (preparation, started, dropped) = pending();
        preparation.arm(&[response(145_000)], &CompactionConfig::default(), None);
        observed(&started).await;
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = preparation.state.lock().unwrap();
            panic!("registry poisoned");
        }));
        assert!(outcome.is_err());
        assert!(preparation.state.is_poisoned());
        preparation.cancel(true);
        preparation.arm(&[response(145_000)], &CompactionConfig::default(), None);
        assert!(
            preparation
                .take(&[response(145_000)], None, false)
                .await
                .is_none()
        );
        drop(preparation);
        observed(&dropped).await;
    }

    #[tokio::test]
    async fn revision_change_while_awaiting_rejects_completed_candidate() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let revision = Arc::new(AtomicU64::new(0));
        let current = revision.clone();
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let (start, gate) = (started.clone(), release.clone());
        let preparation = Preparation::new(
            String::new(),
            move || {
                Ok((
                    StrategyCompactor::new(
                        |_, _| None,
                        Gated {
                            started: start.clone(),
                            release: gate.clone(),
                        },
                    ),
                    0,
                ))
            },
            move || Ok(current.load(Ordering::SeqCst)),
        );
        let live = [response(145_000)];
        let policy = CompactionConfig::default();
        let mut preparation = preparation;
        let _root = enable_diagnostics(&mut preparation);
        preparation.arm(&live, &policy, None);
        observed(&started).await;
        let mut take = Box::pin(preparation.take(&live, None, false));
        assert!(futures_util::poll!(&mut take).is_pending());
        revision.store(1, Ordering::SeqCst);
        release.notify_one();
        assert!(take.await.is_none());
        assert!(
            diagnostics(&preparation)
                .iter()
                .any(|event| event["outcome"] == "selection_changed")
        );
    }
    #[tokio::test(start_paused = true)]
    async fn preparation_expires_without_a_taker() {
        let (preparation, started, dropped) = pending();
        let mut preparation = preparation;
        let _root = enable_diagnostics(&mut preparation);
        preparation.arm(&[response(145_000)], &CompactionConfig::default(), None);
        observed(&started).await;
        tokio::time::advance(Duration::from_secs(
            CompactionConfig::default().precompute_timeout_seconds,
        ))
        .await;
        observed(&dropped).await;
        assert!(
            preparation
                .take(&[response(145_000)], None, false)
                .await
                .is_none()
        );
        let events = diagnostics(&preparation);
        assert_eq!(events[0]["outcome"], "started");
        assert_eq!(events[0]["attempt"], 1);
        assert_eq!(events[0]["timeout_seconds"], 300);
        assert_eq!(events[1]["outcome"], "timed_out");
        assert_eq!(events[1]["elapsed_ms"], 300_000);
        assert_eq!(events[2]["outcome"], "fallback");
    }

    #[tokio::test(start_paused = true)]
    async fn take_waits_only_for_remaining_arm_budget() {
        let (preparation, started, dropped) = pending();
        let live = [response(145_000)];
        let policy = CompactionConfig {
            precompute_timeout_seconds: 17,
            ..Default::default()
        };
        preparation.arm(&live, &policy, None);
        observed(&started).await;
        let budget = Duration::from_secs(17);
        tokio::time::advance(budget - Duration::from_millis(1)).await;
        let mut take = Box::pin(preparation.take(&live, None, false));
        assert!(futures_util::poll!(&mut take).is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(take.await.is_none());
        observed(&dropped).await;
    }

    #[tokio::test]
    async fn cancellation_rearms_twice_on_new_checkpoints_not_each_boundary() {
        let (preparation, started, dropped) = pending();
        let policy = CompactionConfig::default();
        let mut live = vec![response(145_000)];
        preparation.arm(&live, &policy, None);
        observed(&started).await;
        preparation.cancel(false);
        observed(&dropped).await;
        preparation.arm(&live, &policy, None);
        assert!(preparation.state.lock().unwrap().task.is_none());
        live.push(response(145_001));
        preparation.arm(&live, &policy, None);
        observed(&started).await;
        preparation.cancel(false);
        observed(&dropped).await;
        live.push(response(145_002));
        preparation.arm(&live, &policy, None);
        observed(&started).await;
        preparation.cancel(false);
        observed(&dropped).await;
        live.push(response(145_003));
        preparation.arm(&live, &policy, None);
        assert!(preparation.state.lock().unwrap().task.is_none());
        preparation.cancel(true);
        preparation.arm(&live, &policy, None);
        observed(&started).await;
    }

    #[tokio::test]
    async fn cancelled_generation_rearms_without_new_usage() {
        let (preparation, started, dropped) = pending();
        let controller = CancellationController::new();
        let live = [response(145_000)];
        let policy = CompactionConfig::default();
        preparation.arm(&live, &policy, Some(controller.handle().checkpoint()));
        observed(&started).await;
        controller.interrupt();
        observed(&dropped).await;
        preparation.arm(&live, &policy, Some(controller.handle().checkpoint()));
        observed(&started).await;
        assert_eq!(preparation.state.lock().unwrap().attempts, 2);
    }

    #[test]
    fn factory_failure_rearms_only_on_new_usage_checkpoint() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let preparation = Preparation::new(
            String::new(),
            move || {
                count.fetch_add(1, Ordering::SeqCst);
                Err("unavailable".into())
            },
            || Ok(0),
        );
        let policy = CompactionConfig::default();
        let mut live = vec![response(145_000)];
        let mut preparation = preparation;
        let _root = enable_diagnostics(&mut preparation);
        preparation.arm(&live, &policy, None);
        preparation.arm(&live, &policy, None);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        live.push(response(145_000));
        preparation.arm(&live, &policy, None);
        live.push(response(145_000));
        preparation.arm(&live, &policy, None);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        let events = diagnostics(&preparation);
        assert_eq!(events.last().unwrap()["outcome"], "snapshot_failed");
        assert_eq!(events.last().unwrap()["attempt"], 3);
        assert!(!format!("{events:?}").contains("unavailable"));
    }
    #[tokio::test]
    async fn selection_revision_can_rearm_after_failure_without_new_usage() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let revision = Arc::new(AtomicU64::new(0));
        let factory_revision = revision.clone();
        let current = revision.clone();
        let preparation = Preparation::new(
            String::new(),
            move || {
                if factory_revision.load(Ordering::SeqCst) == 0 {
                    return Err("old selection unavailable".into());
                }
                Ok((
                    StrategyCompactor::new(|_, _| None, DropReasoningStrategy::new()),
                    1,
                ))
            },
            move || Ok(current.load(Ordering::SeqCst)),
        );
        let live = [response(145_000)];
        preparation.arm(&live, &CompactionConfig::default(), None);
        revision.store(1, Ordering::SeqCst);
        preparation.arm(&live, &CompactionConfig::default(), None);
        assert!(preparation.take(&live, None, false).await.is_some());
    }

    #[tokio::test]
    async fn only_provider_prepare_band_arms() {
        let (preparation, _, _) = pending();
        let policy = CompactionConfig::default();
        for live in [
            vec![Item::text(ItemKind::User, "x".repeat(200_000)).into()],
            vec![
                response(1),
                Item::text(ItemKind::User, "x".repeat(200_000)).into(),
            ],
            vec![response(160_000)],
        ] {
            preparation.arm(&live, &policy, None);
            assert!(preparation.state.lock().unwrap().task.is_none());
        }
        assert_eq!(preparation.state.lock().unwrap().attempts, 0);
    }

    #[tokio::test]
    async fn cancellation_while_taking_aborts_pending_task() {
        let (preparation, started, dropped) = pending();
        let live = [response(145_000)];
        preparation.arm(&live, &CompactionConfig::default(), None);
        observed(&started).await;
        let controller = CancellationController::new();
        let mut take =
            Box::pin(preparation.take(&live, Some(controller.handle().checkpoint()), false));
        assert!(futures_util::poll!(&mut take).is_pending());
        controller.interrupt();
        assert!(take.await.is_none());
        observed(&dropped).await;
    }
    #[tokio::test(start_paused = true)]
    async fn completed_summary_remains_reusable_after_preparation_deadline() {
        let (preparation, started, release) = gated();
        let live = [response(145_000)];
        let mut preparation = preparation;
        let _root = enable_diagnostics(&mut preparation);
        preparation.arm(&live, &CompactionConfig::default(), None);
        observed(&started).await;
        release.notify_one();
        loop {
            if preparation
                .state
                .lock()
                .unwrap()
                .task
                .as_ref()
                .unwrap()
                .handle
                .is_finished()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_secs(
            CompactionConfig::default().precompute_timeout_seconds + 1,
        ))
        .await;
        assert!(preparation.take(&live, None, false).await.is_some());
        assert!(
            diagnostics(&preparation)
                .iter()
                .any(|event| event["outcome"] == "reused")
        );
    }
    #[tokio::test(start_paused = true)]
    async fn timed_out_task_rearms_at_new_usage_checkpoint() {
        let (preparation, started, dropped) = pending();
        let mut live = vec![response(145_000)];
        let policy = CompactionConfig::default();
        for attempt in 1..=3 {
            preparation.arm(&live, &policy, None);
            observed(&started).await;
            tokio::time::advance(Duration::from_secs(policy.precompute_timeout_seconds)).await;
            observed(&dropped).await;
            while !preparation
                .state
                .lock()
                .unwrap()
                .task
                .as_ref()
                .unwrap()
                .handle
                .is_finished()
            {
                tokio::task::yield_now().await;
            }
            live.push(response(145_000 + attempt));
        }
        preparation.arm(&live, &policy, None);
        assert!(preparation.take(&live, None, false).await.is_none());
        assert_eq!(preparation.state.lock().unwrap().attempts, 3);
    }
    #[tokio::test]
    async fn successful_preparation_survives_new_usage_on_any_attempt() {
        for cancellations in 0..3 {
            let (preparation, started, release) = gated();
            let policy = CompactionConfig::default();
            let mut live = vec![response(145_000)];
            for n in 0..cancellations {
                preparation.arm(&live, &policy, None);
                observed(&started).await;
                preparation.cancel(false);
                live.push(response(145_001 + u64::from(n)));
            }
            preparation.arm(&live, &policy, None);
            observed(&started).await;
            release.notify_one();
            loop {
                if preparation
                    .state
                    .lock()
                    .unwrap()
                    .task
                    .as_ref()
                    .unwrap()
                    .handle
                    .is_finished()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
            let snapshot_len = live.len();
            for used in [146_000, 147_000, 160_000] {
                live.push(response(used));
                preparation.arm(&live, &policy, None);
            }
            let result = preparation.take(&live, None, false).await.unwrap();
            assert_eq!(result[0].parts, vec![Part::text("prepared summary")]);
            assert_eq!(result.len(), 1 + live.len() - snapshot_len);
            for (actual, expected) in result[1..].iter().zip(&live[snapshot_len..]) {
                assert_eq!(actual.parts, expected.parts);
                assert!(actual.usage.is_none());
            }
            assert_eq!(
                preparation.state.lock().unwrap().attempts,
                cancellations + 1
            );
        }
    }
}
