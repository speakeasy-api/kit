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
const PERSISTENT: &str = "You are operating in Persistent mode.

Proactively pursue the user's goal beyond the immediate request. Take initiative, follow through on outstanding work, verify outcomes, resolve issues you discover, and identify constructive next steps.

Delivering an answer does not end your work. Communicate meaningful progress, findings, and results as you go. Avoid repetitive updates and unnecessary narration.

Use your judgment to determine what advances the user's goal. Do not invent unrelated work or expand the scope of the user's authorization.

Bound your work by its purpose, scope, and outcome, not an arbitrary number of steps or checks.";

const YIELD: &str = "yield";

fn yield_tool() -> agentkit_tools_core::ToolSpec {
    use serde_json::{Map, Value};
    let reason = Value::Object(Map::from_iter([
        ("type".into(), "string".into()),
        ("minLength".into(), 1.into()),
        ("description".into(), "Explain why no further constructive action is possible without new user input, authorization, or an external event.".into()),
    ]));
    agentkit_tools_core::ToolSpec::new(
        YIELD,
        "End the current turn and relinquish control to the user. DO NOT USE unless there is no further constructive action you can take to advance the user's goal. Before yielding, consider whether you can make further progress, verify your work, resolve outstanding issues, or pursue useful follow-ups within the user's authorized scope. Delivering an answer is not a reason to yield. Do not invent unnecessary work to avoid yielding.",
        Value::Object(Map::from_iter([
            ("type".into(), "object".into()),
            (
                "properties".into(),
                Value::Object(Map::from_iter([("reason".into(), reason)])),
            ),
            ("required".into(), Value::from(vec!["reason"])),
            ("additionalProperties".into(), false.into()),
        ])),
    )
}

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
}

impl Reminder {
    fn is_marker(item: &Item) -> bool {
        item.kind == ItemKind::Notification && item.metadata.contains_key(REMINDER_KEY)
    }

    fn into_input(self) -> Item {
        let instruction = if self.review {
            "Continue pursuing the user's goal."
        } else {
            "Your last response was truncated. Continue from the cutoff without repeating earlier output."
        };
        Item::text(ItemKind::Notification, instruction)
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
        if let Some(reminder) = reminder {
            request.transcript.push(reminder.into_input());
        }
        request.available_tools.retain(|tool| tool.name.0 != YIELD);
        request.available_tools.push(yield_tool());
        FollowUp::Persistent
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum FollowUp {
    Off,
    Persistent,
}

impl FollowUp {
    // Consume the control call before AgentKit schedules tools. Neither the
    // reason nor an unmatched call should be replayed to the next provider.
    pub(crate) fn stamp(self, event: &mut Option<ModelTurnEvent>) {
        let Some(ModelTurnEvent::Finished(result)) = event else {
            return;
        };
        result.metadata.remove(PERSISTENT_KEY);
        if self == Self::Off {
            return;
        }
        let mut yielded = false;
        let mut other_tools = false;
        let mut control = false;
        result.output_items.retain_mut(|item| {
            let before = item.parts.len();
            item.parts.retain(|part| {
                let Part::ToolCall(call) = part else {
                    return true;
                };
                if call.name != YIELD {
                    other_tools = true;
                    return true;
                }
                control = true;
                yielded |= call.input.as_object().is_some_and(|args| {
                    args.len() == 1
                        && args
                            .get("reason")
                            .and_then(|r| r.as_str())
                            .is_some_and(|reason| !reason.trim().is_empty())
                });
                false
            });
            if before != item.parts.len()
                && item.finish_reason == Some(FinishReason::ToolCall)
                && !other_tools
            {
                item.finish_reason = Some(FinishReason::Completed);
            }
            before == 0 || !item.parts.is_empty()
        });
        // If batched with real tools, let the model see their results first.
        if control && !other_tools && result.finish_reason == FinishReason::ToolCall {
            result.finish_reason = FinishReason::Completed;
        }
        if !yielded || other_tools {
            result.metadata.insert(PERSISTENT_KEY.into(), true.into());
        }
    }
}

pub(crate) fn continuation(result: &TurnResult) -> Option<Item> {
    if !result.metadata.get(PERSISTENT_KEY)?.as_bool()? {
        return None;
    }
    let review = match result.finish_reason {
        FinishReason::MaxTokens => false,
        FinishReason::Completed => true,
        _ => return None,
    };
    let mut marker = Item::new(ItemKind::Notification, Vec::new());
    marker.metadata.insert(
        REMINDER_KEY.into(),
        serde_json::to_value(Reminder { review }).ok()?,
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
    fn pursue_requires_a_valid_yield_and_keeps_real_calls() {
        use agentkit_core::ToolCallPart;
        use agentkit_loop::ModelTurnResult;
        for (reason, mixed, continuing) in [
            ("done", false, false),
            (" ", false, true),
            ("done", true, true),
        ] {
            let mut parts = vec![Part::ToolCall(ToolCallPart::new(
                "end",
                YIELD,
                serde_json::json!({"reason":reason}),
            ))];
            if mixed {
                parts.push(Part::ToolCall(ToolCallPart::new(
                    "work",
                    "compose",
                    serde_json::json!({}),
                )));
            }
            let mut event = Some(ModelTurnEvent::Finished(ModelTurnResult {
                model: None,
                response_id: None,
                finish_reason: FinishReason::ToolCall,
                output_items: vec![Item::new(ItemKind::Assistant, parts)],
                usage: None,
                metadata: MetadataMap::new(),
            }));
            FollowUp::Persistent.stamp(&mut event);
            let Some(ModelTurnEvent::Finished(result)) = event else {
                panic!("expected a finished event")
            };
            assert_eq!(result.metadata.contains_key(PERSISTENT_KEY), continuing);
            if mixed {
                assert_eq!(result.finish_reason, FinishReason::ToolCall);
                assert!(
                    matches!(&result.output_items[0].parts[..], [Part::ToolCall(call)] if call.name == "compose")
                );
            } else {
                assert_eq!(result.finish_reason, FinishReason::Completed);
                assert!(result.output_items.is_empty());
            }
        }
    }

    #[test]
    fn pursue_nudges_without_tool_work_and_keeps_control_out_of_history() {
        let mut history = TurnRequest {
            session_id: "test".into(),
            turn_id: TurnId::new("test"),
            transcript: vec![Item::text(ItemKind::User, "hello")],
            available_tools: Vec::new(),
            cache: None,
            metadata: MetadataMap::new(),
        };
        let modes = ExecutionModes {
            ultra: true,
            persistent: true,
        };
        for _ in 0..4 {
            history
                .transcript
                .push(Item::text(ItemKind::Assistant, "progress"));
            history
                .transcript
                .push(continuation(&finished(FinishReason::Completed)).unwrap());
            let mut request = history.clone();
            assert!(matches!(modes.apply(&mut request), FollowUp::Persistent));
            assert_eq!(request.available_tools, vec![yield_tool()]);
            let text = serde_json::to_string(&request.transcript).unwrap();
            assert_eq!(
                text.matches("Continue pursuing the user's goal.").count(),
                1
            );
            assert!(text.contains("Ultra mode") && text.contains("Persistent mode"));
        }
        history.transcript.push(Item::text(ItemKind::User, "steer"));
        let mut request = history.clone();
        modes.apply(&mut request);
        assert!(
            !serde_json::to_string(&request)
                .unwrap()
                .contains("Continue pursuing")
        );
        assert!(matches!(
            ExecutionModes::default().apply(&mut history),
            FollowUp::Off
        ));
        assert!(history.available_tools.is_empty());
        assert!(!history.transcript.iter().any(Reminder::is_marker));
    }
}
