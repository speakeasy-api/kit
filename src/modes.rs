//! Execution policies are independent of the model's reasoning effort.
use std::collections::HashSet;
use std::time::{Duration, Instant};

use agentkit_core::{FinishReason, Item, ItemKind, Part, ToolOutput, ToolResultPart};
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

// AgentKit 0.11.3 adds no metadata in append_detach_placeholder. Only
// compose can detach, and its ordinary successful results are structured.
// Match the synthetic result shape AND its outstanding call, never a log line.
pub(crate) fn detached_results(items: &mut [Item]) -> impl Iterator<Item = &mut ToolResultPart> {
    const PLACEHOLDER: &str = "Tool compose is now running in the background. \
        The result will be delivered when it completes.";
    let mut compose = HashSet::new();
    items.iter_mut().filter_map(move |item| {
        if item.kind == ItemKind::Assistant {
            for part in &item.parts {
                if let Part::ToolCall(call) = part
                    && call.name == agentkit_tool_compose::COMPOSE_TOOL_NAME
                {
                    compose.insert(call.id.clone());
                }
            }
        }
        if item.kind != ItemKind::Tool {
            return None;
        }
        let [Part::ToolResult(result)] = item.parts.as_mut_slice() else {
            return None;
        };
        (compose.remove(&result.call_id)
            && !result.is_error
            && result.metadata.is_empty()
            && matches!(&result.output, ToolOutput::Text(text) if text == PLACEHOLDER))
        .then_some(result)
    })
}

const REMINDER_KEY: &str = "kit.persistent.reminder";

#[derive(Serialize, Deserialize)]
struct Reminder {
    review: bool,
    seconds: u64,
    remaining: u8,
}

impl Reminder {
    fn is_marker(item: &Item) -> bool {
        item.kind == ItemKind::Notification && item.metadata.contains_key(REMINDER_KEY)
    }

    fn into_input(self) -> Item {
        let instruction = if self.review {
            "No new user request. Check for a concrete unverified outcome or outstanding result from the work just performed. Only report new, material findings. If nothing remains, finish silently."
        } else {
            "Your last response was truncated. Continue from the cutoff without repeating earlier output."
        };
        Item::text(
            ItemKind::Notification,
            format!(
                "{instruction} Persistent follow-up: {}s left to start further follow-ups, at most {} more.",
                self.seconds, self.remaining
            ),
        )
    }
}

const PERSISTENT_KEY: &str = "kit.persistent";

impl ExecutionModes {
    /// Edit only this inference's copy, never the saved or forked transcript.
    pub(crate) fn apply(self, request: &mut TurnRequest) -> FollowUp {
        // The driver needs committed input to start another turn. Keep only a
        // marker in history; materialize instructions on the request copy only
        // while the marker is the newest input, never after a reply or steer.
        let reminder = request
            .transcript
            .last()
            .filter(|item| Reminder::is_marker(item))
            .and_then(|item| item.metadata.get(REMINDER_KEY))
            .and_then(|value| serde_json::from_value::<Reminder>(value.clone()).ok());
        request.transcript.retain(|item| !Reminder::is_marker(item));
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
        let start = request
            .transcript
            .iter()
            .rposition(|item| matches!(item.kind, ItemKind::User | ItemKind::Notification))
            .map_or(0, |index| index + 1);
        let current = &mut request.transcript[start..];
        // Detached work has its own wake-up; don't race it with a review.
        let review = current.iter().any(|item| item.kind == ItemKind::Tool)
            && detached_results(current).next().is_none();
        if let Some(reminder) = reminder {
            request.transcript.push(reminder.into_input());
        }
        if review {
            FollowUp::Review
        } else {
            FollowUp::TruncationOnly
        }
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

    pub(crate) fn reviewed(&self) -> bool {
        self.reviewed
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
        let review = match result.finish_reason {
            FinishReason::MaxTokens => false,
            FinishReason::Completed if review && !self.reviewed => true,
            _ => return None,
        };
        self.reviewed |= review;
        self.remaining -= 1;
        let reminder = Reminder {
            review,
            seconds,
            remaining: self.remaining,
        };
        let mut marker = Item::new(ItemKind::Notification, Vec::new());
        marker
            .metadata
            .insert(REMINDER_KEY.into(), serde_json::to_value(reminder).ok()?);
        Some(marker)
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
    fn truncation_reminder_is_request_only_and_preserves_tool_work() {
        let modes = ExecutionModes {
            persistent: true,
            ultra: false,
        };
        let mut budget = Continuations::new();
        let retry = budget.next(&finished(FinishReason::MaxTokens)).unwrap();
        assert!(!budget.reviewed());
        assert!(retry.parts.is_empty());
        let mut history = TurnRequest {
            session_id: "test".into(),
            turn_id: TurnId::new("retry"),
            transcript: vec![
                Item::text(ItemKind::User, "work"),
                Item::text(ItemKind::Tool, "result"),
                Item::text(ItemKind::Assistant, "partial"),
                retry,
            ],
            available_tools: Vec::new(),
            cache: None,
            metadata: MetadataMap::new(),
        };
        let mut request = history.clone();
        assert!(matches!(modes.apply(&mut request), FollowUp::Review));
        assert!(
            serde_json::to_string(&request)
                .unwrap()
                .contains("Continue from the cutoff")
        );
        history
            .transcript
            .push(Item::text(ItemKind::Assistant, "done"));
        let verification = budget.next(&finished(FinishReason::Completed)).unwrap();
        assert!(budget.reviewed());
        history.transcript.push(verification);
        let mut request = history.clone();
        modes.apply(&mut request);
        let text = serde_json::to_string(&request).unwrap();
        assert!(text.contains("No new user request"));
        assert!(!text.contains("Continue from the cutoff"));
        assert!(
            !serde_json::to_string(&history)
                .unwrap()
                .contains("Persistent follow-up")
        );

        let mut disabled = history.clone();
        ExecutionModes::default().apply(&mut disabled);
        assert!(!disabled.transcript.iter().any(Reminder::is_marker));
        history.session_id = "fork".into();
        history
            .transcript
            .push(Item::text(ItemKind::User, "different work"));
        assert!(matches!(
            modes.apply(&mut history),
            FollowUp::TruncationOnly
        ));
        assert!(
            !history
                .transcript
                .iter()
                .any(|item| item.kind == ItemKind::Notification)
        );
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
