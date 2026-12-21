//! Execution policies are independent of the model's reasoning effort.
use std::collections::HashSet;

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
const PERSISTENT: &str = "Complete and verify the assignment within the user's instructions. \
    Exercise judgment about implementation and scope. Your final response becomes one entry in the \
    work history. Write a short title describing the outcome of the entire assignment, including \
    any unresolved problem. Omit routine verification and commit details.";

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

const TRUNCATED: &str =
    "Your last response was truncated. Continue from the cutoff without repeating earlier output.";

pub(crate) fn is_marker(item: &Item) -> bool {
    item.kind == ItemKind::Notification && item.metadata.contains_key(REMINDER_KEY)
}

/// Only a new text-bearing boundary carries a handoff. Historical empty
/// reminders have no pending work when a session is opened again.
pub(crate) fn pending_handoff(item: &Item) -> Option<&str> {
    if !is_marker(item) || !item.metadata.get(REMINDER_KEY)?.get("review")?.as_bool()? {
        return None;
    }
    match item.parts.as_slice() {
        [Part::Text(text)] => Some(&text.text),
        _ => None,
    }
}

const PERSISTENT_KEY: &str = "kit.persistent";

// A failed inference has no Finished event to carry its follow-up stamp.
// Track the actual request mode only for the lifetime of this driver poll.
tokio::task_local! {
    static WORKER_REQUEST: std::cell::Cell<bool>;
}

pub(crate) async fn observe_worker<T>(drive: impl Future<Output = T>) -> (T, bool) {
    WORKER_REQUEST
        .scope(std::cell::Cell::new(false), async move {
            let result = drive.await;
            (result, WORKER_REQUEST.with(std::cell::Cell::get))
        })
        .await
}

impl ExecutionModes {
    /// Edit only this inference's copy, never the saved or forked transcript.
    pub(crate) fn apply(self, request: &mut TurnRequest) -> FollowUp {
        let _ = WORKER_REQUEST.try_with(|worker| worker.set(self.persistent));
        // Handoffs belong to discovery. Only a fresh truncation reminder is
        // model input; keep it even if the user switched persistence off.
        let resume = request
            .transcript
            .last()
            .is_some_and(|item| is_marker(item) && item.metadata[REMINDER_KEY]["review"] == false);
        request.transcript.retain(|item| !is_marker(item));
        if resume {
            request
                .transcript
                .push(Item::text(ItemKind::Notification, TRUNCATED));
        }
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
        self.follow_up()
    }

    pub(crate) fn follow_up(self) -> FollowUp {
        if self.persistent {
            FollowUp::Persistent
        } else {
            FollowUp::Off
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum FollowUp {
    Off,
    Persistent,
}

impl FollowUp {
    pub(crate) fn stamp(self, event: &mut Option<ModelTurnEvent>) {
        if let Some(ModelTurnEvent::Finished(result)) = event {
            result.metadata.remove(PERSISTENT_KEY);
            if self == Self::Persistent {
                result.metadata.insert(PERSISTENT_KEY.into(), true.into());
            }
        }
    }
}

pub(crate) fn is_handoff(result: &TurnResult) -> bool {
    result.finish_reason == FinishReason::Completed
        && result
            .metadata
            .get(PERSISTENT_KEY)
            .and_then(|v| v.as_bool())
            == Some(true)
}

pub(crate) fn continuation(result: &TurnResult) -> Option<Item> {
    if !result.metadata.get(PERSISTENT_KEY)?.as_bool()? {
        return None;
    }
    let text = match result.finish_reason {
        FinishReason::MaxTokens => TRUNCATED.to_owned(),
        FinishReason::Completed => result
            .items
            .iter()
            .filter(|item| item.kind == ItemKind::Assistant)
            .flat_map(|item| &item.parts)
            .filter_map(|part| match part {
                Part::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
            .collect::<String>(),
        _ => return None,
    };
    let mut marker = Item::text(ItemKind::Notification, text);
    marker.metadata.insert(
        REMINDER_KEY.into(),
        serde_json::Value::Object(serde_json::Map::from_iter([(
            "review".into(),
            (result.finish_reason == FinishReason::Completed).into(),
        )])),
    );
    Some(marker)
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
    fn persistent_repeats_without_a_pass_limit_but_respects_stops() {
        for reason in [
            FinishReason::Cancelled,
            FinishReason::Blocked,
            FinishReason::Error,
            FinishReason::ToolCall,
        ] {
            assert!(continuation(&finished(reason)).is_none());
        }
        for _ in 0..10 {
            assert!(continuation(&finished(FinishReason::Completed)).is_some());
            assert!(continuation(&finished(FinishReason::MaxTokens)).is_some());
        }
    }

    #[test]
    fn handoff_preserves_worker_text_and_stays_out_of_provider_history() {
        let mut result = finished(FinishReason::Completed);
        let empty = continuation(&result).unwrap();
        assert_eq!(pending_handoff(&empty), Some(""));
        let mut legacy = empty;
        legacy.parts.clear();
        assert_eq!(pending_handoff(&legacy), None);
        result.items = vec![
            Item::text(ItemKind::Assistant, "Known limits:\n"),
            Item::text(ItemKind::Assistant, "unverified NPCs"),
        ];
        let marker = continuation(&result).unwrap();
        assert_eq!(
            pending_handoff(&marker),
            Some("Known limits:\nunverified NPCs")
        );
        let mut request = TurnRequest {
            session_id: "test".into(),
            turn_id: TurnId::new("test"),
            transcript: vec![legacy, marker, Item::text(ItemKind::User, "steer")],
            available_tools: Vec::new(),
            cache: None,
            metadata: MetadataMap::new(),
        };
        let modes = ExecutionModes {
            ultra: true,
            persistent: true,
        };
        modes.apply(&mut request);
        let text = serde_json::to_string(&request.transcript).unwrap();
        assert!(text.contains("Ultra mode") && text.contains("outcome of the entire assignment"));
        assert!(!text.contains("unverified NPCs"));
        assert!(!request.transcript.iter().any(is_marker));
        assert!(request.available_tools.is_empty());

        let truncated = continuation(&finished(FinishReason::MaxTokens)).unwrap();
        assert_eq!(pending_handoff(&truncated), None);
        request.transcript.push(truncated);
        ExecutionModes::default().apply(&mut request);
        assert_eq!(
            request.transcript.last().unwrap().parts,
            vec![Part::text(TRUNCATED)]
        );
    }
}
