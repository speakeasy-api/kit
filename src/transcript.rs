//! Repair for stored transcripts that lost a tool result.
//!
//! The loop answers every call it abandons, so a transcript Kit writes is
//! sound when it leaves memory. Nothing defends it after that: a session file
//! is plain JSONL a user can edit or truncate, a disk can lose the tail of a
//! write, and either leaves a tool call with no result. Providers reject that
//! history outright — OpenAI answers "No tool output found for function call
//! ..." — so the session is stranded for good unless the pair is completed.
//! Nothing about that is provider-specific: the agent loop enforces the same
//! invariant on every transcript mutation.
//!
//! The missing half is reconstructed rather than dropped: the call is part of
//! what the model already said, and removing it would rewrite history the
//! model can see. A result recording the absent outcome is the truthful pair.

use std::collections::{HashMap, HashSet};

use agentkit_core::{
    Item, ItemKind, MetadataMap, Part, Timestamp, ToolCallId, ToolOutput, ToolResultPart,
};
use serde_json::Value;

const OPENAI_RESPONSES_CONTINUATION: &str = "openai.responses.continuation.v1";
const OPENAI_SUBSCRIPTION_CONTINUATION: &str = "openai.subscription.v1";

const MISSING: &str = "No result for this tool call survived in the stored transcript. The work \
                       it started may or may not have completed; check before assuming either \
                       way.";

/// Answers every tool call the stored transcript left open, in place.
///
/// Each synthesized result is inserted directly after the item holding its
/// call, since a result may not precede the call it answers. The synthesized
/// items are returned in transcript order so a caller holding the transcript's
/// write lock can persist them.
pub fn repair_unanswered_tool_calls(transcript: &mut Vec<Item>) -> Vec<Item> {
    if !has_unanswered_tool_calls(transcript) {
        return Vec::new();
    }
    let answered = answered_calls(transcript)
        .into_iter()
        .map(str::to_owned)
        .collect::<HashSet<_>>();
    let mut synthesized = Vec::new();
    let mut repaired = Vec::with_capacity(transcript.len() + 1);
    for item in transcript.drain(..) {
        let missing = item
            .parts
            .iter()
            .filter_map(|part| match part {
                Part::ToolCall(call) if !answered.contains(call.id.0.as_str()) => {
                    Some(missing_result_part(call.id.clone()))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        repaired.push(item);
        if !missing.is_empty() {
            let result = Item::new(ItemKind::Tool, missing).with_created_at(Timestamp::now());
            synthesized.push(result.clone());
            repaired.push(result);
        }
    }
    *transcript = repaired;
    synthesized
}

/// Rebinds provider continuation state to a fork's new session identity.
///
/// Encrypted reasoning stays replayable under the same account binding, which the
/// provider still checks, so a fork keeps the source's request prefix intact.
pub(crate) fn rebind_forked_transcript(transcript: &mut [Item], session_id: &str) {
    for item in transcript {
        let assistant = item.kind == ItemKind::Assistant;
        item.parts.retain_mut(|part| {
            let is_media = matches!(part, Part::Media(_));
            let metadata = match part {
                Part::ToolCall(call) => Some(&mut call.metadata),
                Part::Reasoning(reasoning) => Some(&mut reasoning.metadata),
                Part::Media(media) => Some(&mut media.metadata),
                _ => None,
            };
            let Some(metadata) = metadata else {
                return true;
            };
            metadata.remove(OPENAI_SUBSCRIPTION_CONTINUATION);
            let rebound = match metadata.get_mut(OPENAI_RESPONSES_CONTINUATION) {
                Some(serde_json::Value::Object(continuation)) => {
                    continuation.insert("session_id".into(), session_id.into());
                    true
                }
                Some(_) => {
                    metadata.remove(OPENAI_RESPONSES_CONTINUATION);
                    false
                }
                None => false,
            };
            !(assistant && is_media && !rebound)
        });
    }
}

/// Kind of safe fork boundary inside a canonical transcript.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ForkBoundaryKind {
    /// Immediately before a committed user message with durable message identity
    /// (`prefix_len` excludes the user item).
    BeforeUserMessage(String),
    /// Immediately after a committed assistant message with durable message
    /// identity and no open tool calls (`prefix_len` includes the assistant item).
    AfterAgentMessage(String),
    /// Immediately after the tool-result item that completes a tool-call batch
    /// (`prefix_len` includes the completed tool-result item), anchored to the
    /// final answered tool call ID of that batch.
    AfterToolCall(String),
}

/// One validated, unambiguous fork point in a canonical transcript.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ForkBoundary {
    pub(crate) kind: ForkBoundaryKind,
    /// Number of items in `transcript` kept when forking at this boundary
    /// (`transcript[..prefix_len]`). Always at least 1 and at most `transcript.len()`.
    pub(crate) prefix_len: usize,
}

/// Computes every safe, unambiguous fork boundary in `transcript` in timeline order.
///
/// Boundaries are anchored only to durable persisted identities (`message_id_key`
/// on user/assistant text parts, or `ToolCallPart.id` on completed tool batches)
/// and never cut through an incomplete tool-call batch, a multi-item streamed
/// assistant message, a compaction summary, or a duplicate/ambiguous identity.
pub(crate) fn fork_boundaries(
    transcript: &[Item],
    message_id_key: &str,
    is_replayable_part: impl Fn(&Part) -> bool,
) -> Vec<ForkBoundary> {
    let mut user_id_counts: HashMap<&str, usize> = HashMap::new();
    let mut agent_id_last_index: HashMap<&str, usize> = HashMap::new();
    let mut agent_id_runs: HashMap<&str, usize> = HashMap::new();
    let mut active_agent_id: Option<&str> = None;
    let mut tool_call_id_counts: HashMap<&str, usize> = HashMap::new();
    let mut tool_result_id_counts: HashMap<&str, usize> = HashMap::new();

    for (idx, item) in transcript.iter().enumerate() {
        if crate::protocols::acp::model_switch::is_compact_marker(item) {
            continue;
        }
        match item.kind {
            ItemKind::User if !crate::compaction::is_compaction_summary(item) => {
                active_agent_id = None;
                if let Some(id) = item
                    .metadata
                    .get(message_id_key)
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                {
                    *user_id_counts.entry(id).or_default() += 1;
                }
            }
            ItemKind::Assistant => {
                let mut saw_text_id = false;
                for part in &item.parts {
                    match part {
                        Part::Text(text) => {
                            if let Some(id) = text
                                .metadata
                                .get(message_id_key)
                                .and_then(Value::as_str)
                                .filter(|id| !id.is_empty())
                            {
                                saw_text_id = true;
                                if active_agent_id != Some(id) {
                                    *agent_id_runs.entry(id).or_default() += 1;
                                    active_agent_id = Some(id);
                                }
                                agent_id_last_index.insert(id, idx);
                            }
                        }
                        Part::ToolCall(call) if !call.id.0.is_empty() => {
                            *tool_call_id_counts.entry(call.id.0.as_str()).or_default() += 1;
                        }
                        _ => {}
                    }
                }
                if !saw_text_id {
                    active_agent_id = None;
                }
            }
            ItemKind::Tool => {
                active_agent_id = None;
                for part in &item.parts {
                    if let Part::ToolResult(result) = part
                        && !result.call_id.0.is_empty()
                    {
                        *tool_result_id_counts
                            .entry(result.call_id.0.as_str())
                            .or_default() += 1;
                    }
                }
            }
            _ => {
                active_agent_id = None;
            }
        }
    }

    let mut boundaries = Vec::new();
    let mut open_calls: HashSet<&str> = HashSet::new();
    let mut tainted = false;
    let mut has_non_marker_prefix = false;

    for (idx, item) in transcript.iter().enumerate() {
        if crate::protocols::acp::model_switch::is_compact_marker(item) {
            continue;
        }
        match item.kind {
            ItemKind::User => {
                if !open_calls.is_empty() {
                    tainted = true;
                }
                if !crate::compaction::is_compaction_summary(item)
                    && !tainted
                    && open_calls.is_empty()
                    && has_non_marker_prefix
                    && item.parts.iter().any(&is_replayable_part)
                    && let Some(id) = item
                        .metadata
                        .get(message_id_key)
                        .and_then(Value::as_str)
                        .filter(|id| !id.is_empty() && user_id_counts.get(*id) == Some(&1))
                {
                    boundaries.push(ForkBoundary {
                        kind: ForkBoundaryKind::BeforeUserMessage(id.to_owned()),
                        prefix_len: idx,
                    });
                }
            }
            ItemKind::Assistant => {
                let mut calls = Vec::new();
                let mut last_text_id = None;
                for part in &item.parts {
                    match part {
                        Part::ToolCall(call) => calls.push(call.id.0.as_str()),
                        Part::Text(text) if is_replayable_part(part) => {
                            if let Some(id) = text
                                .metadata
                                .get(message_id_key)
                                .and_then(Value::as_str)
                                .filter(|id| !id.is_empty())
                            {
                                last_text_id = Some(id);
                            }
                        }
                        _ => {}
                    }
                }
                if !calls.is_empty() {
                    if !open_calls.is_empty() {
                        tainted = true;
                    }
                    for call_id in calls {
                        if call_id.is_empty()
                            || tool_call_id_counts.get(call_id) != Some(&1)
                            || !open_calls.insert(call_id)
                        {
                            tainted = true;
                        }
                    }
                } else if !tainted
                    && open_calls.is_empty()
                    && let Some(id) = last_text_id
                    && agent_id_runs.get(id) == Some(&1)
                    && agent_id_last_index.get(id) == Some(&idx)
                {
                    boundaries.push(ForkBoundary {
                        kind: ForkBoundaryKind::AfterAgentMessage(id.to_owned()),
                        prefix_len: idx + 1,
                    });
                }
            }
            ItemKind::Tool => {
                let mut answered_any = false;
                let mut last_answered = None;
                for part in &item.parts {
                    if let Part::ToolResult(result) = part {
                        let call_id = result.call_id.0.as_str();
                        if open_calls.remove(call_id) {
                            answered_any = true;
                            last_answered = Some(call_id);
                        } else {
                            tainted = true;
                        }
                    }
                }
                if answered_any
                    && open_calls.is_empty()
                    && !tainted
                    && let Some(call_id) = last_answered
                    && tool_call_id_counts.get(call_id) == Some(&1)
                    && tool_result_id_counts.get(call_id) == Some(&1)
                {
                    boundaries.push(ForkBoundary {
                        kind: ForkBoundaryKind::AfterToolCall(call_id.to_owned()),
                        prefix_len: idx + 1,
                    });
                }
            }
            ItemKind::System | ItemKind::Developer | ItemKind::Context | ItemKind::Notification => {
            }
        }
        has_non_marker_prefix = true;
    }

    boundaries
}

/// Reports whether any tool call in `transcript` is still unanswered.
#[must_use]
pub fn has_unanswered_tool_calls(transcript: &[Item]) -> bool {
    let answered = answered_calls(transcript);
    transcript
        .iter()
        .flat_map(|item| &item.parts)
        .any(|part| match part {
            Part::ToolCall(call) => !answered.contains(call.id.0.as_str()),
            _ => false,
        })
}

fn missing_result_part(call_id: impl Into<ToolCallId>) -> Part {
    Part::ToolResult(
        ToolResultPart::error(call_id, ToolOutput::text(MISSING))
            .with_metadata(missing_result_metadata()),
    )
}

fn answered_calls(transcript: &[Item]) -> HashSet<&str> {
    transcript
        .iter()
        .flat_map(|item| &item.parts)
        .filter_map(|part| match part {
            Part::ToolResult(result) => Some(result.call_id.0.as_str()),
            _ => None,
        })
        .collect()
}

fn missing_result_metadata() -> MetadataMap {
    let mut metadata = MetadataMap::new();
    metadata.insert("kit.tool_result.repaired".to_owned(), Value::Bool(true));
    metadata
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;
    use agentkit_core::ToolCallPart;
    use serde_json::json;

    fn call(id: &str) -> Item {
        Item::new(
            ItemKind::Assistant,
            vec![Part::ToolCall(ToolCallPart::new(id, "compose", json!({})))],
        )
    }

    fn result(id: &str) -> Item {
        Item::new(
            ItemKind::Tool,
            vec![Part::ToolResult(ToolResultPart::success(
                id,
                ToolOutput::text("done"),
            ))],
        )
    }

    #[test]
    fn fork_removes_session_bound_continuations_and_generated_images() {
        let mut continuation = MetadataMap::new();
        continuation.insert(
            OPENAI_RESPONSES_CONTINUATION.into(),
            json!({ "session_id": "source" }),
        );
        continuation.insert(
            OPENAI_SUBSCRIPTION_CONTINUATION.into(),
            json!({ "session_id": "source" }),
        );
        continuation.insert("preserved".into(), true.into());
        let user_media = Part::media(
            agentkit_core::Modality::Image,
            "image/png",
            agentkit_core::DataRef::InlineBytes(vec![3]),
        );
        let mut transcript = vec![
            Item::new(
                ItemKind::Assistant,
                vec![
                    Part::ToolCall(
                        ToolCallPart::new("call-1", "compose", json!({}))
                            .with_metadata(continuation.clone()),
                    ),
                    Part::media(
                        agentkit_core::Modality::Image,
                        "image/png",
                        agentkit_core::DataRef::InlineBytes(vec![1]),
                    ),
                    Part::Media(
                        agentkit_core::MediaPart::new(
                            agentkit_core::Modality::Image,
                            "image/png",
                            agentkit_core::DataRef::InlineBytes(vec![2]),
                        )
                        .with_metadata(continuation),
                    ),
                ],
            ),
            Item::new(ItemKind::User, vec![user_media.clone()]),
        ];

        rebind_forked_transcript(&mut transcript, "s-fork");

        assert_eq!(transcript[0].parts.len(), 2);
        let Part::ToolCall(call) = &transcript[0].parts[0] else {
            panic!("expected tool call");
        };
        assert_eq!(call.metadata["preserved"], true);
        assert!(!call.metadata.contains_key(OPENAI_SUBSCRIPTION_CONTINUATION));
        assert_eq!(
            call.metadata[OPENAI_RESPONSES_CONTINUATION]["session_id"],
            "s-fork"
        );
        let Part::Media(media) = &transcript[0].parts[1] else {
            panic!("expected continued media");
        };
        assert_eq!(
            media.metadata[OPENAI_RESPONSES_CONTINUATION]["session_id"],
            "s-fork"
        );
        assert_eq!(transcript[1].parts, vec![user_media]);
    }

    #[test]
    fn answers_an_unanswered_call_in_place() {
        let mut transcript = vec![
            Item::text(ItemKind::User, "go"),
            call("call-1"),
            Item::text(ItemKind::User, "still there?"),
        ];

        let synthesized = repair_unanswered_tool_calls(&mut transcript);

        assert_eq!(synthesized.len(), 1);
        assert!(synthesized[0].created_at.is_some());
        assert_eq!(synthesized[0].created_at, transcript[2].created_at);
        assert_eq!(
            transcript.iter().map(|item| item.kind).collect::<Vec<_>>(),
            [
                ItemKind::User,
                ItemKind::Assistant,
                ItemKind::Tool,
                ItemKind::User
            ],
            "the result must directly follow the call it answers"
        );
        let Part::ToolResult(repaired) = &transcript[2].parts[0] else {
            panic!("expected a tool result");
        };
        assert_eq!(repaired.call_id.0, "call-1");
        assert!(repaired.is_error);
        assert!(!has_unanswered_tool_calls(&transcript));
    }

    #[test]
    fn leaves_answered_calls_alone() {
        let mut transcript = vec![call("call-1"), result("call-1")];
        let before = transcript.clone();

        assert!(repair_unanswered_tool_calls(&mut transcript).is_empty());

        assert_eq!(transcript, before);
    }

    #[test]
    fn answers_every_call_of_a_parallel_round() {
        let mut transcript = vec![
            Item::new(
                ItemKind::Assistant,
                vec![
                    Part::ToolCall(ToolCallPart::new("call-1", "compose", json!({}))),
                    Part::ToolCall(ToolCallPart::new("call-2", "compose", json!({}))),
                ],
            ),
            result("call-2"),
        ];

        let synthesized = repair_unanswered_tool_calls(&mut transcript);

        assert_eq!(synthesized.len(), 1, "only the unanswered call is repaired");
        assert!(!has_unanswered_tool_calls(&transcript));
    }

    #[test]
    fn fork_boundaries_identifies_safe_points_and_rejects_partial_or_ambiguous_cuts() {
        const KEY: &str = "dev.kit.acp.message_id";
        let user = |text: &str, id: &str| {
            let mut item = Item::text(ItemKind::User, text);
            item.metadata.insert(KEY.into(), json!(id));
            item
        };
        let agent = |text: &str, id: &str| {
            let mut item = Item::text(ItemKind::Assistant, text);
            if let Part::Text(part) = &mut item.parts[0] {
                part.metadata.insert(KEY.into(), json!(id));
            }
            item
        };
        let mut assistant_with_calls = agent("running tools", "a-calls");
        assistant_with_calls
            .parts
            .push(Part::ToolCall(ToolCallPart::new(
                "c1",
                "compose",
                json!({}),
            )));
        assistant_with_calls
            .parts
            .push(Part::ToolCall(ToolCallPart::new(
                "c2",
                "compose",
                json!({}),
            )));

        let transcript = vec![
            Item::text(ItemKind::System, "system"),
            user("first", "u1"),
            assistant_with_calls,
            result("c1"),
            result("c2"),
            agent("part 1 ", "a-multi"),
            agent("part 2", "a-multi"),
            user("second", "u2"),
            agent("done", "a-final"),
        ];

        let boundaries = fork_boundaries(&transcript, KEY, |part| {
            matches!(part, Part::Text(_) | Part::Media(_))
        });
        assert_eq!(
            boundaries,
            vec![
                ForkBoundary {
                    kind: ForkBoundaryKind::BeforeUserMessage("u1".into()),
                    prefix_len: 1,
                },
                ForkBoundary {
                    kind: ForkBoundaryKind::AfterToolCall("c2".into()),
                    prefix_len: 5,
                },
                ForkBoundary {
                    kind: ForkBoundaryKind::AfterAgentMessage("a-multi".into()),
                    prefix_len: 7,
                },
                ForkBoundary {
                    kind: ForkBoundaryKind::BeforeUserMessage("u2".into()),
                    prefix_len: 7,
                },
                ForkBoundary {
                    kind: ForkBoundaryKind::AfterAgentMessage("a-final".into()),
                    prefix_len: 9,
                },
            ]
        );

        // Leading user without preceding system item cannot produce an empty prefix.
        let no_system = vec![user("only", "u0")];
        assert!(fork_boundaries(&no_system, KEY, |_| true).is_empty());

        // Duplicate message IDs are excluded as ambiguous.
        let dup_user = vec![
            Item::text(ItemKind::System, "system"),
            user("first", "dup"),
            agent("ok", "a1"),
            user("second", "dup"),
        ];
        assert_eq!(
            fork_boundaries(&dup_user, KEY, |_| true),
            vec![ForkBoundary {
                kind: ForkBoundaryKind::AfterAgentMessage("a1".into()),
                prefix_len: 3,
            }]
        );

        // Orphan tool results taint subsequent boundaries.
        let orphan_tool = vec![
            Item::text(ItemKind::System, "system"),
            user("first", "u1"),
            result("orphan"),
            user("second", "u2"),
        ];
        assert_eq!(
            fork_boundaries(&orphan_tool, KEY, |_| true),
            vec![ForkBoundary {
                kind: ForkBoundaryKind::BeforeUserMessage("u1".into()),
                prefix_len: 1,
            }]
        );
    }
}
