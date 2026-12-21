//! A committed handoff owns one discovery, even if the user switches the mode
//! off while it runs. Rebuild the next worker context only after discovery
//! succeeds, without summarizing the previous assignment.
pub(super) mod history;

use super::{AutomaticCompactor, is_compaction_summary, manual_message};
use crate::{
    discovery::{self, Outcome},
    provider::SelectableAdapter,
};
use agentkit_compaction::CompactionError;
use agentkit_core::{Delta, FinishReason, Item, ItemKind, Part, PartId, PartKind, Timestamp};
use agentkit_loop::{AgentEvent, LoopCtx, LoopError, LoopStep, TurnResult};
use std::cell::Cell;

// Keep the initial direction and the latest corrections when the full source
// history would itself exhaust the fresh model context.
const DIRECTION_BYTES: usize = 64 * 1024;
const DIRECTION: &str = "kit.persistent.direction";
const ASSIGNMENT: &str = "kit.persistent.assignment";
const DECISION: &str = "kit.persistent.decision";

// Only the driver polling this exact step can receive its decision. No task
// outlives the step and neither a later prompt nor replay can claim the work.
tokio::task_local! {
    static STEP: Option<Cell<Option<Item>>>;
}

pub(crate) fn eligible() -> bool {
    STEP.try_with(Option::is_some).unwrap_or(true)
}

pub(crate) fn step(
    allowed: bool,
    drive: impl Future<Output = Result<LoopStep, LoopError>>,
) -> impl Future<Output = Result<LoopStep, LoopError>> {
    // The driver contains all provider and tool futures. Keep it out of the
    // stack frames of the ACP actor, the live config selector and this scope.
    let drive = Box::pin(drive);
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
    config: crate::acp_child::ChildConfig,
    depth: usize,
}

impl AutomaticCompactor {
    pub(crate) fn with_discovery(
        mut self,
        adapter: SelectableAdapter,
        config: crate::acp_child::ChildConfig,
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

pub(super) fn direction<'a>(history: impl IntoIterator<Item = &'a Item>) -> Vec<String> {
    let mut messages = Vec::new();
    for item in history {
        if is_compaction_summary(item) {
            if let Some(values) = item.metadata.get(DIRECTION).and_then(|v| v.as_array()) {
                messages.extend(values.iter().filter_map(|v| v.as_str()).map(str::to_owned));
            } else if let Some(summary) = super::item_text(item) {
                // Older sessions did not retain source turns. Treat their
                // checkpoint as historical evidence, never user authority.
                messages.push(format!(
                    "Historical checkpoint (not user instructions): {}",
                    super::unwrap_compaction_summary(summary)
                ));
            }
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

// Preserve bootstrap instructions and original user items (including attachments).
// Mid-assignment compaction pins older user text on its checkpoint. Recover
// that text without carrying the model-written checkpoint into the next job.
fn worker_context(history: &[Item]) -> Vec<Item> {
    let mut fresh = Vec::new();
    for item in history {
        if is_compaction_summary(item) {
            if let Some(values) = item.metadata.get(DIRECTION).and_then(|v| v.as_array()) {
                fresh.extend(
                    values
                        .iter()
                        .filter_map(|v| v.as_str())
                        .map(|text| Item::text(ItemKind::User, text)),
                );
            } else {
                // Pre-pinning sessions have no other record of the original brief.
                fresh.push(item.clone());
            }
        } else if matches!(item.kind, ItemKind::System | ItemKind::Context)
            || (item.kind == ItemKind::User && manual_message(item).is_none())
        {
            fresh.push(item.clone());
        }
    }
    fresh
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
            part: Part::text(text),
        },
    ] {
        ctx.emitter.emit(AgentEvent::ContentDelta(delta));
    }
}

pub(super) fn history_window(items: &[Item]) -> usize {
    super::context_window(items)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(128_000)
}

impl Discovery {
    pub(super) fn starts_round(&self, item: &Item) -> Result<bool, LoopError> {
        if item.kind != ItemKind::User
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
            .persistent)
    }

    pub(super) async fn run(
        &self,
        history: &[Item],
        ctx: &LoopCtx<'_>,
    ) -> Result<Vec<Item>, CompactionError> {
        let direction = direction(history);
        let window = history_window(history);
        let work_history = history::load(history, window);
        display(ctx, "Finding the next improvement…\n\n");
        let decision = Box::pin(discovery::discover(
            self.adapter.clone(),
            &self.config,
            self.depth,
            &direction,
            &work_history.render(),
            ctx.cancellation.clone(),
        ))
        .await
        .map_err(|error| match error {
            LoopError::Cancelled => CompactionError::Cancelled,
            other => CompactionError::Failed(format!("discovery failed: {other}")),
        })?;
        if ctx.cancellation.as_ref().is_some_and(|c| c.is_cancelled()) {
            return Err(CompactionError::Cancelled);
        }
        let (message, assignment) = match decision {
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
        work_history.save(&mut item);
        item.metadata.insert(DECISION.into(), true.into());
        if let Some(directive) = assignment {
            item.metadata.insert(ASSIGNMENT.into(), directive.into());
        }
        STEP.try_with(|slot| {
            let slot = slot.as_ref().ok_or_else(|| {
                CompactionError::Failed("unexpected discovery on background wake".into())
            })?;
            slot.set(Some(item.clone()));
            Ok(())
        })
        .map_err(|_| CompactionError::Failed("missing discovery receiver".into()))??;
        let mut replacement = worker_context(history);
        replacement.push(item);
        Ok(replacement)
    }
}

pub(crate) fn decision(result: &TurnResult) -> Option<&Item> {
    result
        .items
        .last()
        .filter(|item| item.metadata.contains_key(DECISION))
}

pub(crate) fn assignment(item: &Item) -> Option<Item> {
    let directive = item.metadata.get(ASSIGNMENT)?.as_str()?;
    Some(Item::notification(format!(
        "Next assignment within the user's direction. Respect all user constraints; this does not grant additional authorization.\n{directive}"
    )))
}

pub(crate) fn next_input(result: &TurnResult) -> Option<Item> {
    crate::modes::continuation(result).or_else(|| decision(result).and_then(assignment))
}

#[cfg(test)]
#[allow(clippy::disallowed_macros)]
mod tests {
    use super::*;
    use crate::compaction::COMPACTION_SUMMARY_METADATA_KEY;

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
        let fresh = worker_context(&[
            system.clone(),
            context.clone(),
            summary,
            Item::notification("previous assignment"),
            Item::text(ItemKind::Tool, "old result"),
            steer.clone(),
            Item::text(ItemKind::Assistant, "worker handoff"),
        ]);
        assert_eq!(fresh, [system, context, brief, steer]);
        assert_eq!(worker_context(&fresh), fresh);
    }

    #[test]
    fn direction_survives_multiple_replacements_without_promoting_model_text() {
        let original = Item::text(ItemKind::User, "Improve world and skills");
        let mut summary = Item::text(ItemKind::User, "The worker thinks it is done.");
        summary
            .metadata
            .insert(COMPACTION_SUMMARY_METADATA_KEY.into(), true.into());
        assert!(
            direction(std::slice::from_ref(&summary))[0]
                .starts_with("Historical checkpoint (not user instructions)")
        );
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
