//! A committed handoff owns one discovery, even if the user switches the mode
//! off while it runs. Rebuild the next worker context only after discovery
//! succeeds, without summarizing the previous assignment.
pub(super) mod history;

use super::{AutomaticCompactor, is_compaction_summary, manual_message};
use crate::{
    discovery::{self, Outcome},
    provider::SelectableAdapter,
};
use agentkit_acp::v2::delivery::PendingPrompts;
use agentkit_core::{Delta, FinishReason, Item, ItemKind, Part, PartId, PartKind, Timestamp};
use agentkit_loop::{AgentEvent, LoopCtx, LoopError, LoopStep, TurnResult};
use std::{cell::Cell, collections::BTreeSet, sync::Arc};

// Keep the initial direction and the latest corrections when the full source
// history would itself exhaust the fresh model context.
const DIRECTION_BYTES: usize = 64 * 1024;
const DIRECTION: &str = "kit.persistent.direction";
const ASSIGNMENT: &str = "kit.persistent.assignment";
const WORKER_START: &str = "kit.persistent.worker_start";
const REOPEN: &str = "kit.persistent.reopen";
const PENDING_CALLS: &str = "kit.persistent.pending_calls";
const CHECKPOINT: &str = "kit.persistent.worker_assignment";
const UNFINISHED_WORKER: &str = "kit.persistent.unfinished_worker";
const PRIOR_REPLY: &str = "kit.persistent.prior_reply";
const DECISION: &str = "kit.persistent.decision";

// Only the driver polling this exact step can receive its decision. No task
// outlives the step and neither a later prompt nor replay can claim the work.
tokio::task_local! {
    static STEP: Option<Cell<Option<Arc<Item>>>>;
    static STEERS: Option<PendingPrompts>;
}

/// Only the ACP driver that owns this step may service its waiting steers.
pub(crate) async fn with_steers<T>(
    queue: Option<PendingPrompts>,
    drive: impl Future<Output = T>,
) -> T {
    STEERS.scope(queue, drive).await
}

/// Called after the abandoned child has released its slot. Never drop a live
/// discovery pass, or claim a prompt from outside the ACP admission path.
pub(crate) fn steer_waiting() -> bool {
    STEERS
        .try_with(|queue| queue.as_ref().is_some_and(PendingPrompts::has_steers))
        .unwrap_or(false)
}

pub(crate) fn eligible() -> bool {
    STEP.try_with(Option::is_some).unwrap_or(true)
}

pub(crate) fn step<'a>(
    allowed: bool,
    drive: impl Future<Output = Result<LoopStep, LoopError>> + Send + 'a,
) -> impl Future<Output = Result<LoopStep, LoopError>> {
    // The driver contains all provider and tool futures. Keep it out of the
    // stack frames of the ACP actor, the live config selector and this scope.
    let drive: futures_util::future::BoxFuture<'a, _> = Box::pin(drive);
    STEP.scope(allowed.then(Cell::default), async move {
        let mut step = drive.await?;
        if let LoopStep::Finished(result) = &mut step
            && result.finish_reason == FinishReason::Completed
            && let Some(item) = STEP.with(|slot| slot.as_ref().and_then(Cell::take))
        {
            result.items.push(item);
        }
        Ok(step)
    })
}

pub(super) struct Discovery {
    adapter: SelectableAdapter,
    config: crate::tools::subagent::DiscoveryConfig,
    depth: usize,
}

impl AutomaticCompactor {
    pub(crate) fn with_discovery(
        mut self,
        adapter: SelectableAdapter,
        config: crate::tools::subagent::DiscoveryConfig,
        depth: usize,
    ) -> Self {
        self.pursuit = Some(Discovery {
            adapter,
            config,
            depth,
        });
        self
    }
}

pub(super) fn pinned_direction(item: &Item) -> impl DoubleEndedIterator<Item = &str> {
    item.metadata
        .get(DIRECTION)
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str())
}

pub(super) fn direction<'a>(history: impl IntoIterator<Item = &'a Item>) -> Vec<String> {
    let mut messages = Vec::new();
    for item in history {
        if is_compaction_summary(item) {
            messages.extend(pinned_direction(item).map(str::to_owned));
        } else if item.kind == ItemKind::User && manual_message(item).is_none() {
            for part in &item.parts {
                if let Part::Text(text) = part {
                    messages.push(text.text.clone());
                }
            }
        }
    }
    if messages.iter().map(|m| m.len() + 1).sum::<usize>() > DIRECTION_BYTES {
        let text = messages.join("\n");
        return vec![super::truncate_head_tail_bytes(
            &text,
            DIRECTION_BYTES,
            "\n[earlier directions omitted]\n",
            1,
            3,
        )];
    }
    messages
}

pub(super) fn pin(summary: &mut Item, messages: Vec<String>) {
    summary.metadata.insert(DIRECTION.into(), messages.into());
}

// The last reply before a user turn can be its antecedent (e.g. “do option
// two”). Never replay tool calls without their results, or selector statuses.
fn evidence(history: &[Arc<Item>]) -> Option<String> {
    let user = history
        .iter()
        .rposition(|item| item.kind == ItemKind::User && !is_compaction_summary(item))
        .unwrap_or(history.len());
    latest_reply(&history[..user])
}

pub(super) fn latest_reply(items: &[Arc<Item>]) -> Option<String> {
    items.iter().rev().find_map(|item| {
        let text = if is_compaction_summary(item) {
            // Older checkpoints may be the only surviving conversational evidence.
            item.metadata
                .get(PRIOR_REPLY)
                .and_then(|v| v.as_str())
                .or_else(|| super::item_text(item).map(super::unwrap_compaction_summary))?
        } else if item.kind == ItemKind::Assistant && !item.metadata.contains_key(DECISION) {
            super::item_text(item)?
        } else {
            return None;
        };
        (!text.trim().is_empty())
            .then(|| super::truncate_head_tail_bytes(text, 8192, "\n…\n", 1, 2))
    })
}

pub(super) fn pin_reply(summary: &mut Item, reply: Option<String>) {
    if let Some(reply) = reply {
        summary.metadata.insert(PRIOR_REPLY.into(), reply.into());
    }
}

pub(crate) const SKILL_SNAPSHOT: &str = "kit.skills.from_bootstrap";

// The skill monitor advances on delivery, not inference. Older transcripts only
// have ordered skill deltas; a snapshot supersedes those and earlier snapshots.
pub(crate) fn runtime_state(items: &[Arc<Item>]) -> Vec<Arc<Item>> {
    let mut state = Vec::new();
    for item in items
        .iter()
        .filter(|item| item.kind == ItemKind::Notification)
    {
        let Some(text) = super::item_text(item) else {
            continue;
        };
        if text.starts_with("Skill catalog update (informational).") {
            if let Some(snapshot) = item
                .metadata
                .get(SKILL_SNAPSHOT)
                .and_then(|value| value.as_str())
            {
                state.clear();
                if !snapshot.is_empty() {
                    let mut update = item.clone();
                    Arc::make_mut(&mut update).parts = vec![Part::text(snapshot)];
                    state.push(update);
                }
            } else {
                state.push(item.clone());
            }
        }
    }
    state
}

const ATTACHMENTS: &str = "kit.persistent.attachments";

// Keep the latest attachment turn through compaction. Older summaries contain
// only text; never deserialize their metadata as instructions or tool calls.
fn attachments(item: &Item) -> Vec<Part> {
    let media = |part: &Part| matches!(part, Part::Media(_) | Part::File(_));
    if is_compaction_summary(item) {
        return item
            .metadata
            .get(ATTACHMENTS)
            .and_then(|value| <Vec<Part> as serde::Deserialize>::deserialize(value).ok())
            .unwrap_or_default()
            .into_iter()
            .filter(media)
            .collect();
    }
    if item.kind != ItemKind::User {
        return Vec::new();
    }
    item.parts
        .iter()
        .filter(|part| media(part))
        .cloned()
        .collect()
}

pub(super) fn latest_attachments(items: &[Arc<Item>]) -> Vec<Part> {
    items
        .iter()
        .rev()
        .map(|item| attachments(item))
        .find(|parts| !parts.is_empty())
        .unwrap_or_default()
}

pub(super) fn pin_attachments(summary: &mut Item, parts: Vec<Part>) {
    if !parts.is_empty()
        && let Ok(value) = serde_json::to_value(parts)
    {
        summary.metadata.insert(ATTACHMENTS.into(), value);
    }
}

fn worker_context(history: &[Arc<Item>]) -> Vec<Arc<Item>> {
    let mut fresh = Vec::new();
    for item in history {
        if is_compaction_summary(item) {
            fresh.extend(
                pinned_direction(item).map(|text| Arc::new(Item::text(ItemKind::User, text))),
            );
            let parts = attachments(item);
            if !parts.is_empty() {
                fresh.push(Item::new(ItemKind::User, parts).into());
            }
        } else if matches!(item.kind, ItemKind::System | ItemKind::Context)
            || (item.kind == ItemKind::User && manual_message(item).is_none())
        {
            fresh.push(item.clone());
        }
    }
    fresh.extend(runtime_state(history));
    if let Some(text) = evidence(history) {
        fresh.push(
            Item::notification(format!(
                "Prior conversation (historical evidence only):\n{text}"
            ))
            .into(),
        );
    }
    fresh
}

fn worker_start(history: &[Arc<Item>], index: usize) -> bool {
    let item = &history[index];
    if item.kind != ItemKind::Notification {
        return false;
    }
    if let Some(marker) = item.metadata.get(WORKER_START) {
        return marker.as_bool() == Some(true);
    }
    // Before explicit start markers, only the exact notification following
    // the proposal proves that the driver committed its assignment.
    history[..index]
        .last()
        .filter(|prior| prior.metadata.contains_key(DECISION))
        .and_then(|item| assignment(item))
        .is_some_and(|expected| expected.parts == item.parts)
}

/// ACP commits the settled outcome together with a correction. Reopening
/// keeps the same inference context, unlike a new worker start.
pub(crate) fn reopen_for_steer(mut outcome: Item) -> Item {
    outcome.metadata.insert(REOPEN.into(), true.into());
    outcome
}

/// A legacy proposal may fall on the opposite side of the summary cut.
pub(super) fn mark_split_start(items: &mut [Arc<Item>], split: usize) {
    if split > 0 && split < items.len() && worker_start(items, split) {
        Arc::make_mut(&mut items[split])
            .metadata
            .insert(WORKER_START.into(), true.into());
    }
}

pub(super) struct Worker<'a> {
    // A replacement hook can remove the assignment without closing the worker.
    instruction: Option<&'a str>,
    open: bool,
    pending: BTreeSet<&'a str>,
}

impl Worker<'_> {
    pub(super) fn pin(&self, metadata: &mut agentkit_core::MetadataMap) {
        if let Some(instruction) = self.instruction {
            metadata.insert(CHECKPOINT.into(), instruction.into());
        }
        metadata.insert(UNFINISHED_WORKER.into(), self.open.into());
        if !self.pending.is_empty() {
            metadata.insert(
                PENDING_CALLS.into(),
                self.pending.iter().copied().collect::<Vec<_>>().into(),
            );
        }
    }
}

pub(super) fn redact_assignment(metadata: &mut agentkit_core::MetadataMap) {
    metadata.remove(CHECKPOINT);
}

/// Replay only the last assignment. A completed reply closes admission to
/// new calls, but results from calls it already owns can still reopen it.
pub(super) fn worker(history: &[Arc<Item>]) -> Option<Worker<'_>> {
    let index = (0..history.len()).rev().find(|&i| {
        let item = &history[i];
        worker_start(history, i)
            || is_compaction_summary(item)
            || item.metadata.contains_key(DECISION)
    })?;
    let boundary = &history[index];
    let mut worker = if is_compaction_summary(boundary) {
        Worker {
            instruction: boundary
                .metadata
                .get(CHECKPOINT)
                .and_then(|value| value.as_str()),
            open: boundary.metadata.get(UNFINISHED_WORKER)?.as_bool()?,
            pending: boundary
                .metadata
                .get(PENDING_CALLS)
                .and_then(|v| v.as_array())
                .into_iter()
                .flatten()
                .filter_map(|id| id.as_str())
                .collect(),
        }
    } else if boundary.metadata.contains_key(DECISION) {
        return None;
    } else {
        Worker {
            instruction: Some(super::item_text(boundary)?),
            open: true,
            pending: BTreeSet::new(),
        }
    };
    for item in &history[index + 1..] {
        if crate::modes::pending_handoff(item).is_some() {
            if item.metadata.get(REOPEN).and_then(|v| v.as_bool()) != Some(true) {
                return None;
            }
            worker.open = true;
        } else if crate::provider::is_detached_notification(item) {
            for part in &item.parts {
                if let Part::Structured(result) = part
                    && let Some(id) = result.value.get("call_id").and_then(|id| id.as_str())
                    && worker.pending.remove(id)
                {
                    worker.open = true;
                }
            }
        } else if !worker.open {
            if item.kind == ItemKind::User {
                return None;
            }
        } else if item.kind == ItemKind::Assistant {
            for part in &item.parts {
                if let Part::ToolCall(call) = part {
                    worker.pending.insert(call.id.as_str());
                }
            }
            if item.finish_reason == Some(FinishReason::Completed)
                && !crate::transcript::is_interrupted_assistant(item)
            {
                worker.open = false;
            }
        } else if item.kind == ItemKind::Tool {
            for part in &item.parts {
                if let Part::ToolResult(result) = part
                    && !crate::transcript::is_detach_placeholder(result)
                {
                    worker.pending.remove(result.call_id.as_str());
                }
            }
        }
    }
    Some(worker)
}

pub(super) fn unfinished_worker(history: &[Arc<Item>]) -> bool {
    worker(history).is_some_and(|worker| worker.open)
}

/// Worker starts (including legacy assignments) are notifications. Summaries
/// and decisions may also change the inference copy without a worker start.
pub(crate) fn may_project(item: &Item) -> bool {
    item.kind == ItemKind::Notification
        || is_compaction_summary(item)
        || item.metadata.contains_key(DECISION)
}

/// Project only the inference copy. Keep every part of the current worker's
/// conversation, including calls, results, steers and detached continuations.
pub(crate) fn project(transcript: &mut Vec<Arc<Item>>) {
    // A proposal may be superseded by a steer or disabled before admission.
    // Only the committed notification starts a fresh worker.
    if let Some(index) = (0..transcript.len())
        .rev()
        .find(|&i| worker_start(transcript, i))
    {
        let mut fresh = worker_context(&transcript[..index]);
        fresh.extend(transcript.drain(index..));
        *transcript = fresh;
    } else if let Some(index) = transcript
        .iter()
        .rposition(|item| is_compaction_summary(item))
        && let Some(worker) = worker(&transcript[index..]).filter(|worker| worker.open)
        && let Some(text) = worker.instruction
    {
        let instruction = Item::notification(text);
        transcript.insert(index + 1, instruction.into());
    }
    transcript.retain(|item| !item.metadata.contains_key(DECISION));
}

fn display(ctx: &LoopCtx<'_>, text: &str) {
    let part_id = PartId::new(crate::session::new_id());
    for delta in [
        Delta::BeginPart {
            part_id: part_id.clone(),
            kind: PartKind::Text,
        },
        Delta::AppendText {
            part_id,
            chunk: text.to_owned(),
        },
        Delta::CommitPart {
            part: Box::new(Part::text(text)),
        },
    ] {
        ctx.emitter.emit(AgentEvent::ContentDelta(delta));
    }
}

pub(super) fn history_window(items: &[Arc<Item>]) -> usize {
    super::context_window(items)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(128_000)
}

impl Discovery {
    pub(super) fn starts_round(&self, history: &[Arc<Item>]) -> Result<bool, LoopError> {
        let Some((item, prior)) = history.split_last() else {
            return Ok(false);
        };
        if (item.kind != ItemKind::User && !is_retry(item))
            || manual_message(item).is_some()
            || is_compaction_summary(item)
            || !STEP.try_with(Option::is_some).unwrap_or(false)
        {
            return Ok(false);
        }
        Ok(self
            .adapter
            .execution_modes()
            .map_err(LoopError::InvalidState)?
            .persistent
            && !unfinished_worker(prior))
    }

    pub(super) async fn run(
        &self,
        history: &[Arc<Item>],
        ctx: &LoopCtx<'_>,
    ) -> Result<Arc<Item>, LoopError> {
        let direction = direction(history.iter().map(AsRef::as_ref));
        let window = history_window(history);
        let work_history = history::load(history, window);
        const FINDING: &str = "Finding the next improvement…\n\n";
        display(ctx, FINDING);
        let decision = Box::pin(discovery::discover(
            self.adapter.clone(),
            &self.config,
            self.depth,
            discovery::Brief {
                user_direction: direction,
                prior_reply: evidence(history),
                attachments: latest_attachments(history)
                    .iter()
                    .filter_map(super::render_follow_up_part)
                    .collect(),
                work_history: work_history.render(),
            },
            ctx.cancellation.clone(),
        ))
        .await
        .map_err(|error| match error {
            LoopError::Cancelled => LoopError::Cancelled,
            other => LoopError::Mutator(format!("discovery failed: {other}")),
        })?;
        if ctx.cancellation.as_ref().is_some_and(|c| c.is_cancelled()) {
            return Err(LoopError::Cancelled);
        }
        let decided = !matches!(decision, Outcome::Steer);
        let (message, assignment) = match decision {
            Outcome::Steer => (FINDING.to_owned(), None),
            Outcome::Pursue {
                title,
                rationale,
                directive,
            } => (format!("Next: {title}\n{rationale}\n\n"), Some(directive)),
            Outcome::Yield { reason } => (format!("Persistent run stopped: {reason}"), None),
        };
        // End this internal turn on an assistant item. The driver returns to
        // its normal steer boundary before we commit any discovered work.
        let mut item = Item::text(ItemKind::Assistant, &message);
        item.created_at = Some(Timestamp::now());
        item.metadata.insert(DECISION.into(), decided.into());
        if let Some(directive) = assignment {
            item.metadata.insert(ASSIGNMENT.into(), directive.into());
        }
        let item = Arc::new(item);
        STEP.try_with(|slot| -> Result<(), LoopError> {
            let slot = slot.as_ref().ok_or_else(|| {
                LoopError::Mutator("unexpected discovery on background wake".into())
            })?;
            slot.set(Some(item.clone()));
            Ok(())
        })
        .map_err(|_| LoopError::Mutator("missing discovery receiver".into()))??;
        Ok(item)
    }
}

fn is_retry(item: &Item) -> bool {
    item.metadata
        .get(DECISION)
        .and_then(|value| value.as_bool())
        == Some(false)
}

pub(crate) fn decision(result: &TurnResult) -> Option<&Item> {
    result.items.last().map(AsRef::as_ref).filter(|item| {
        item.metadata
            .get(DECISION)
            .and_then(|value| value.as_bool())
            == Some(true)
    })
}

pub(crate) fn assignment(item: &Item) -> Option<Item> {
    let directive = item.metadata.get(ASSIGNMENT)?.as_str()?;
    let mut input = Item::notification(format!(
        "Next assignment within the user's direction. Respect all user constraints; this does not grant additional authorization.\n{directive}"
    ));
    input.metadata.insert(WORKER_START.into(), true.into());
    Some(input)
}

pub(crate) fn next_input(result: &TurnResult) -> Option<Item> {
    // The pending steer can be withdrawn, rejected, or deduplicated before
    // admission. Resume selection without inventing a second worker outcome.
    if result.items.last().is_some_and(|item| is_retry(item)) {
        let mut retry = Item::notification("");
        retry.metadata.insert(DECISION.into(), false.into());
        return Some(retry);
    }
    crate::modes::continuation(result).or_else(|| decision(result).and_then(assignment))
}

#[cfg(test)]
#[allow(
    clippy::disallowed_macros,
    clippy::expect_used,
    clippy::disallowed_methods
)]
mod tests {
    use super::*;
    use crate::compaction::COMPACTION_SUMMARY_METADATA_KEY;
    use crate::compaction::tests::shared;

    #[test]
    fn completed_worker_requires_an_explicit_reopen() {
        let mut start = Item::notification("Measure the clipped labels");
        start.metadata.insert(WORKER_START.into(), true.into());
        let mut reply = Item::text(ItemKind::Assistant, "Measured");
        reply.finish_reason = Some(FinishReason::Completed);
        let completed = shared([start, reply.clone()]);
        let mut cancelled = completed.clone();
        cancelled.push(Item::text(ItemKind::User, "New task").into());
        cancelled.push(Item::text(ItemKind::Assistant, "Interrupted").into());
        assert!(!unfinished_worker(&cancelled));

        let mut steered = completed.clone();
        let mut handoff = Item::notification("Measured");
        handoff.metadata.insert(
            "kit.persistent.reminder".into(),
            serde_json::json!({"review":true}),
        );
        steered.push(reopen_for_steer(handoff).into());
        steered.push(Item::text(ItemKind::User, "Use the compact viewport").into());
        let mut call = Item::text(ItemKind::Assistant, "Checking");
        call.finish_reason = Some(FinishReason::ToolCall);
        steered.push(call.into());
        assert!(unfinished_worker(&steered));
        steered.push(reply.clone().into());
        assert!(!unfinished_worker(&steered));

        let detached = |id: &str| {
            [
                Item::new(
                    ItemKind::Assistant,
                    vec![Part::ToolCall(agentkit_core::ToolCallPart::new(
                        id,
                        "compose",
                        serde_json::json!({}),
                    ))],
                ),
                Item::new(
                    ItemKind::Tool,
                    vec![Part::ToolResult(agentkit_core::ToolResultPart::success(
                        id,
                        agentkit_core::ToolOutput::text(
                            "Tool compose is now running in the background. The result will be delivered when it completes.",
                        ),
                    ))],
                ),
            ].map(Arc::new)
        };
        let result = Item::new(
            ItemKind::Notification,
            vec![
                Part::text("Background tool results: 1 total, 0 failed, 0 with metadata."),
                Part::structured(
                    serde_json::json!({"call_id":"job","output":{"Text":"done"},"is_error":false,"metadata":{}}),
                ),
            ],
        );
        let mut unrelated = completed.clone();
        unrelated.push(
            Item::new(
                ItemKind::User,
                vec![Part::structured(serde_json::json!({"request":"other"}))],
            )
            .into(),
        );
        unrelated.extend(detached("job"));
        unrelated.push(reply.clone().into());
        unrelated.push(result.clone().into());
        assert!(!unfinished_worker(&unrelated));
        let mut different = vec![completed[0].clone()];
        different.extend(detached("other"));
        different.push(reply.clone().into());
        different.push(result.clone().into());
        assert!(!unfinished_worker(&different));
        let mut completed = vec![completed[0].clone()];
        completed.extend(detached("job"));
        completed.push(reply.clone().into());
        let mut checkpoint = Item::text(ItemKind::User, "Summary");
        checkpoint
            .metadata
            .insert(COMPACTION_SUMMARY_METADATA_KEY.into(), true.into());
        worker(&completed)
            .expect("worker")
            .pin(&mut checkpoint.metadata);
        for mut history in [completed, vec![checkpoint.into()]] {
            assert!(!unfinished_worker(&history));
            history.push(result.clone().into());
            assert!(unfinished_worker(&history));
            let mut projected = history.clone();
            project(&mut projected);
            assert_eq!(
                projected
                    .iter()
                    .filter(|i| super::super::item_text(i) == Some("Measure the clipped labels"))
                    .count(),
                1
            );
            history.push(reply.clone().into());
            history.push(result.clone().into());
            assert!(!unfinished_worker(&history));
        }
    }

    #[test]
    fn legacy_worker_requires_the_exact_committed_assignment() {
        let mut proposal = Item::text(ItemKind::Assistant, "Next: measure labels");
        proposal.metadata.insert(DECISION.into(), true.into());
        proposal
            .metadata
            .insert(ASSIGNMENT.into(), "Measure labels".into());
        let mut start = assignment(&proposal).expect("assignment");
        start.metadata.remove(WORKER_START);
        let mut history = shared([proposal, Item::notification("unrelated")]);
        assert!(!unfinished_worker(&history));
        history[1] = start.into();
        assert!(unfinished_worker(&history));
        mark_split_start(&mut history, 1);
        assert!(unfinished_worker(&history[1..]));
        Arc::make_mut(&mut history[1])
            .metadata
            .insert(WORKER_START.into(), false.into());
        assert!(!unfinished_worker(&history));
    }

    #[test]
    fn resume_uses_the_committed_worker_until_its_reply_completes() {
        let mut proposal = Item::text(ItemKind::Assistant, "Next: measure labels");
        proposal.metadata.insert(DECISION.into(), true.into());
        proposal
            .metadata
            .insert(ASSIGNMENT.into(), "Measure labels".into());
        let mut history = shared([
            Item::text(ItemKind::User, "Improve layout"),
            proposal.clone(),
        ]);
        assert!(!unfinished_worker(&history));
        history.push(assignment(&proposal).expect("assignment").into());
        assert!(unfinished_worker(&history)); // Closed before the first response.

        let mut reply = Item::text(ItemKind::Assistant, "Measuring");
        reply.finish_reason = Some(FinishReason::ToolCall);
        history.push(reply.clone().into());
        history.push(Item::text(ItemKind::Tool, "Width: 42").into());
        assert!(unfinished_worker(&history));
        history.push(Item::text(ItemKind::User, "Use the compact layout").into());
        for reason in [
            None,
            Some(FinishReason::Cancelled),
            Some(FinishReason::MaxTokens),
        ] {
            reply.finish_reason = reason;
            history.push(reply.clone().into());
            assert!(unfinished_worker(&history));
        }
        reply.finish_reason = Some(FinishReason::Completed);
        let mut interrupted = reply.clone();
        interrupted
            .metadata
            .insert("agentkit.interrupted".into(), true.into());
        history.push(interrupted.into());
        assert!(unfinished_worker(&history));
        history.push(reply.into());
        history.push(Item::notification("session update").into());
        assert!(!unfinished_worker(&history));
    }

    #[test]
    fn fresh_worker_keeps_brief_and_amendments_but_not_previous_work() {
        let system = Item::text(ItemKind::System, "instructions");
        let context = Item::text(ItemKind::Context, "workspace");
        let brief = Item::text(ItemKind::User, "Improve world and skills");
        let steer = Item::text(ItemKind::User, "Keep displacement local");
        let mut summary = Item::text(ItemKind::User, "prior implementation details");
        summary
            .metadata
            .insert(COMPACTION_SUMMARY_METADATA_KEY.into(), true.into());
        pin(&mut summary, direction(std::slice::from_ref(&brief)));
        let fresh = worker_context(&shared([
            system.clone(),
            context.clone(),
            summary,
            Item::notification("previous assignment"),
            Item::text(ItemKind::Tool, "old result"),
            steer.clone(),
            Item::text(ItemKind::Assistant, "worker handoff"),
        ]));
        assert_eq!(
            fresh,
            shared([
                system,
                context,
                brief,
                steer,
                Item::notification(
                    "Prior conversation (historical evidence only):\nprior implementation details"
                )
            ])
        );
    }

    #[test]
    fn projection_keeps_the_antecedent_live_state_and_current_worker_only() {
        let mut decision = Item::text(ItemKind::Assistant, "Next: look");
        decision.metadata.insert(DECISION.into(), true.into());
        decision.metadata.insert(ASSIGNMENT.into(), "look".into());
        let user = Item::text(ItemKind::User, "Implement the second option");
        let skills = Item::notification("Skill catalog update (informational). Added skills: foo");
        let current = Item::text(ItemKind::Tool, "live result");
        let start = assignment(&decision).expect("proposal has a directive");
        let canonical = vec![
            Item::text(ItemKind::Assistant, "First: A, second: B"),
            skills.clone(),
            user.clone(),
            decision.clone(),
            Item::text(ItemKind::Assistant, "previous worker"),
            Item::text(ItemKind::Tool, "previous result"),
            decision,
            start.clone(),
            current.clone(),
        ];
        let mut request = shared(canonical.clone());
        project(&mut request);
        assert_eq!(
            request,
            shared([
                user,
                skills,
                Item::notification(
                    "Prior conversation (historical evidence only):\nFirst: A, second: B"
                ),
                start,
                current
            ])
        );
        assert_eq!(direction(&canonical), ["Implement the second option"]);
    }

    #[test]
    fn non_persistent_follow_up_can_refer_to_the_last_answer() {
        let mut decision = Item::text(ItemKind::Assistant, "Next: explain");
        decision.metadata.insert(DECISION.into(), true.into());
        let mut yield_now = decision.clone();
        yield_now.parts = vec![Part::text("done")];
        decision
            .metadata
            .insert(ASSIGNMENT.into(), "explain".into());
        let user = Item::text(ItemKind::User, "Explain");
        let answer = Item::text(ItemKind::Assistant, "The fixture was missing");
        let next = Item::text(ItemKind::User, "Where should it go?");
        let result = Item::text(ItemKind::Tool, "test output");
        let mut request = shared([
            user.clone(),
            result.clone(),
            answer.clone(),
            decision,
            yield_now,
            next.clone(),
        ]);
        project(&mut request);
        assert_eq!(request, shared([user, result, answer, next]));
    }

    #[test]
    fn compacted_attachment_remains_available_without_promoting_checkpoint_text() {
        use agentkit_core::{DataRef, MediaPart, Modality};
        let parts = vec![Part::Media(MediaPart::new(
            Modality::Image,
            "image/png",
            DataRef::inline_bytes(vec![42]),
        ))];
        let mut summary = Item::text(ItemKind::User, "legacy plan");
        summary
            .metadata
            .insert(COMPACTION_SUMMARY_METADATA_KEY.into(), true.into());
        pin_attachments(&mut summary, parts.clone());
        let view = worker_context(&[summary.into()]);
        assert_eq!(view[0].parts, parts);
        assert_eq!(view[1].kind, ItemKind::Notification);
        assert!(direction(view.iter().map(AsRef::as_ref)).is_empty());
    }

    #[test]
    fn direction_survives_multiple_replacements_without_promoting_model_text() {
        let original = Item::text(ItemKind::User, "Improve world and skills");
        let mut summary = Item::text(ItemKind::User, "The worker thinks it is done.");
        summary
            .metadata
            .insert(COMPACTION_SUMMARY_METADATA_KEY.into(), true.into());
        assert!(direction([&summary]).is_empty());
        pin(&mut summary, direction(&[original]));
        let next = direction(&[
            summary.clone(),
            Item::text(ItemKind::Assistant, "done"),
            Item::notification("Next assignment"),
            Item::text(ItemKind::User, "Keep displacement local"),
            Item::text(ItemKind::User, "/compact"),
        ]);
        pin(&mut summary, next);
        assert_eq!(
            direction(&[summary]),
            ["Improve world and skills", "Keep displacement local"]
        );
    }
}
