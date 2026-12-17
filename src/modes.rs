//! Execution policies are independent of the model's reasoning effort.
use std::time::{Duration, Instant};

use agentkit_core::{FinishReason, Item, ItemKind, Part};
use agentkit_loop::{ModelTurnEvent, TurnRequest, TurnResult};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionModes {
    pub ultra: bool,
    pub persistent: bool,
}

/// Explicit startup flags, kept separate from defaults so that an omitted
/// flag preserves the corresponding setting on resume.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExecutionModeOverrides {
    pub ultra: Option<bool>,
    pub persistent: Option<bool>,
}

impl ExecutionModeOverrides {
    pub fn apply(self, base: ExecutionModes) -> ExecutionModes {
        ExecutionModes {
            ultra: self.ultra.unwrap_or(base.ultra),
            persistent: self.persistent.unwrap_or(base.persistent),
        }
    }
}

const ULTRA: &str = "Ultra mode: For substantial tasks, decompose independent work and proactively \
    run subagent or fork calls in parallel through compose. Give each agent a bounded assignment and \
    disjoint write ownership. Work on the critical path yourself. Use an independent reviewer for \
    consequential changes, verify the evidence, reconcile disagreements, and synthesize one answer. \
    Handle simple or tightly coupled tasks directly. Respect user limits on delegation.";
const PERSISTENT: &str = "Persistent mode: Finish authorized work and verify outcomes. Send concise \
    progress updates while work is underway. Use background compose for long waits; completion will \
    wake you, so do not poll. If sampled again without a new user request, close only a concrete \
    outstanding loop within the original scope. Do not repeat an answer, question, or approval \
    request. If blocked or finished, stop. A follow-up is not new authorization.";
pub(crate) const BACKGROUND_NOTICE: &str = "is now running in the background";
const PERSISTENT_KEY: &str = "kit.persistent";

impl ExecutionModes {
    /// Edit only this inference's copy, never the saved or forked transcript.
    pub(crate) fn apply(self, request: &mut TurnRequest) -> FollowUp {
        if self == Self::default() {
            return FollowUp::Off;
        }
        let mut instructions = String::new();
        if self.ultra {
            instructions.push_str(ULTRA);
        }
        if self.persistent {
            if !instructions.is_empty() {
                instructions.push_str("\n\n");
            }
            instructions.push_str(PERSISTENT);
        }
        if let Some(Part::Text(text)) = request
            .transcript
            .iter_mut()
            .filter(|item| item.kind == ItemKind::System)
            .flat_map(|item| &mut item.parts)
            .find(|part| matches!(part, Part::Text(_)))
        {
            text.text.push_str("\n\n");
            text.text.push_str(&instructions);
        } else {
            request
                .transcript
                .insert(0, Item::text(ItemKind::System, instructions));
        }
        if !self.persistent {
            return FollowUp::Off;
        }
        // A plain answer (e.g. a greeting) does not warrant another inference.
        let mut follow_up = FollowUp::TruncationOnly;
        for item in request.transcript.iter().rev() {
            match item.kind {
                ItemKind::User | ItemKind::Notification => break,
                ItemKind::Tool => {
                    // Detached work has its own wake-up. A speculative review
                    // would race the actual result and can lead to polling.
                    if item.parts.iter().any(|part| {
                        matches!(part, Part::ToolResult(result)
                            if matches!(&result.output, agentkit_core::ToolOutput::Text(text)
                                if text.contains(BACKGROUND_NOTICE)))
                    }) {
                        return FollowUp::TruncationOnly;
                    }
                    follow_up = FollowUp::Review;
                }
                _ => {}
            }
        }
        follow_up
    }
}

#[derive(Clone, Copy)]
pub(crate) enum FollowUp {
    Off,
    TruncationOnly,
    Review,
}

impl FollowUp {
    /// Carry the selection captured at inference start through the model wrappers.
    pub(crate) fn stamp(self, event: &mut Option<ModelTurnEvent>) {
        if let Some(ModelTurnEvent::Finished(result)) = event {
            result.metadata.remove(PERSISTENT_KEY);
            if !matches!(self, Self::Off) {
                result
                    .metadata
                    .insert(PERSISTENT_KEY.into(), matches!(self, Self::Review).into());
            }
        }
    }
}

/// One budget per host prompt. Tool rounds, retries and steers cannot renew it.
pub(crate) struct Continuations {
    deadline: Instant,
    remaining: u8,
    reviewed: bool,
}

impl Continuations {
    pub(crate) fn new() -> Self {
        Self {
            deadline: Instant::now() + Duration::from_secs(900),
            remaining: 2,
            reviewed: false,
        }
    }

    pub(crate) fn next(&mut self, result: &TurnResult) -> Option<Item> {
        let review = result.metadata.get(PERSISTENT_KEY)?.as_bool()?;
        let seconds = self
            .deadline
            .checked_duration_since(Instant::now())?
            .as_secs();
        if seconds == 0 || self.remaining == 0 {
            return None;
        }
        let instruction = match result.finish_reason {
            FinishReason::MaxTokens => {
                "Your last response was truncated. Continue from the cutoff without repeating earlier output."
            }
            FinishReason::Completed if review && !self.reviewed => {
                self.reviewed = true;
                "No new user request. Check for a concrete unverified outcome or outstanding result from the work just performed. Only report new, material findings. If nothing remains, finish silently."
            }
            _ => return None,
        };
        self.remaining -= 1;
        Some(Item::text(
            ItemKind::Notification,
            format!(
                "{instruction} Persistent follow-up: {seconds}s left to start further follow-ups, at most {} more.",
                self.remaining
            ),
        ))
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_macros, clippy::disallowed_methods)]
mod tests {
    use super::*;
    use agentkit_core::{MetadataMap, TurnId};

    fn finished(reason: FinishReason) -> TurnResult {
        TurnResult {
            turn_id: TurnId::new("test"),
            finish_reason: reason,
            items: Vec::new(),
            usage: None,
            metadata: MetadataMap::from([(PERSISTENT_KEY.into(), true.into())]),
        }
    }

    #[test]
    fn persistent_budget_never_restarts_or_continues_a_stop() {
        let mut budget = Continuations::new();
        for reason in [
            FinishReason::Cancelled,
            FinishReason::Blocked,
            FinishReason::Error,
            FinishReason::ToolCall,
        ] {
            assert!(budget.next(&finished(reason)).is_none());
        }
        let review = finished(FinishReason::Completed);
        assert!(budget.next(&review).is_some());
        assert!(budget.next(&review).is_none());
        let truncated = finished(FinishReason::MaxTokens);
        assert!(budget.next(&truncated).is_some());
        assert!(budget.next(&truncated).is_none());
        let mut expired = Continuations::new();
        expired.deadline = Instant::now();
        assert!(expired.next(&review).is_none());
        assert!(expired.next(&truncated).is_none());
    }

    #[test]
    fn execution_modes_only_review_current_work() {
        let mut request = TurnRequest {
            session_id: "test".into(),
            turn_id: TurnId::new("test"),
            transcript: vec![
                Item::text(ItemKind::Tool, "old"),
                Item::text(ItemKind::User, "hello"),
            ],
            available_tools: Vec::new(),
            cache: None,
            metadata: MetadataMap::new(),
        };
        let modes = ExecutionModes {
            ultra: true,
            persistent: true,
        };
        assert!(matches!(
            modes.apply(&mut request),
            FollowUp::TruncationOnly
        ));
        assert_eq!(request.transcript[0].kind, ItemKind::System);
        let text = serde_json::to_string(&request.transcript[0]).unwrap();
        assert!(text.contains("Ultra mode") && text.contains("Persistent mode"));
        request
            .transcript
            .push(Item::text(ItemKind::Tool, "current"));
        assert!(matches!(modes.apply(&mut request), FollowUp::Review));
        request
            .transcript
            .push(Item::text(ItemKind::Notification, "background completion"));
        assert!(matches!(
            modes.apply(&mut request),
            FollowUp::TruncationOnly
        ));
        assert!(matches!(
            ExecutionModes::default().apply(&mut request),
            FollowUp::Off
        ));
    }
}
