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
    FinishReason, Item, ItemKind, MetadataMap, Part, Timestamp, ToolCallId, ToolCallPart,
    ToolOutput, ToolResultPart,
};
use serde_json::Value;

const INTERRUPTED_METADATA_KEY: &str = "agentkit.interrupted";
const REPAIRED_TOOL_RESULT_METADATA_KEY: &str = "kit.tool_result.repaired";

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
                Part::ToolCall(call) if !answered.contains(call.id.as_str()) => {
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
#[cfg(test)]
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
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ForkBoundary {
    pub(crate) kind: ForkBoundaryKind,
    /// Number of items in `transcript` kept when forking at this boundary
    /// (`transcript[..prefix_len]`). Always at least 1 and at most `transcript.len()`.
    pub(crate) prefix_len: usize,
    /// Stable BLAKE3 digest binding this boundary to its fixed occurrence in
    /// the transcript so a revoked cursor cannot match a later reused ID.
    pub(crate) occurrence_digest: String,
}

pub(crate) fn is_detach_placeholder(result: &ToolResultPart) -> bool {
    if result.is_error || !result.metadata.is_empty() {
        return false;
    }
    matches!(
        &result.output,
        ToolOutput::Text(text)
            if text.starts_with("Tool ")
                && text.ends_with(" is now running in the background. The result will be delivered when it completes.")
    )
}

fn is_repaired_tool_result(result: &ToolResultPart) -> bool {
    result
        .metadata
        .get(REPAIRED_TOOL_RESULT_METADATA_KEY)
        .and_then(Value::as_bool)
        == Some(true)
}

pub(crate) fn is_interrupted_assistant(item: &Item) -> bool {
    item.metadata
        .get(INTERRUPTED_METADATA_KEY)
        .and_then(Value::as_bool)
        == Some(true)
        || matches!(
            item.finish_reason,
            Some(FinishReason::Cancelled | FinishReason::Error)
        )
}

fn hash_value(hasher: &mut blake3::Hasher, scratch: &mut Vec<u8>, value: &impl serde::Serialize) {
    scratch.clear();
    if serde_json::to_writer(&mut *scratch, value).is_ok() {
        hasher.update(&(scratch.len() as u64).to_le_bytes());
        hasher.update(scratch);
    }
}

fn user_occurrence_digest(scratch: &mut Vec<u8>, id: &str, item: &Item) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"kit-fork-occ-v1:bu:");
    hasher.update(id.as_bytes());
    hash_value(&mut hasher, scratch, &item.id);
    hash_value(&mut hasher, scratch, &item.created_at);
    hash_value(&mut hasher, scratch, &item.parts);
    hasher.finalize().to_hex().to_string()
}

fn agent_occurrence_digest(scratch: &mut Vec<u8>, id: &str, items: &[&Item]) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"kit-fork-occ-v1:aa:");
    hasher.update(id.as_bytes());
    for item in items {
        hash_value(&mut hasher, scratch, &item.id);
        hash_value(&mut hasher, scratch, &item.created_at);
        hash_value(&mut hasher, scratch, &item.parts);
    }
    hasher.finalize().to_hex().to_string()
}

fn tool_occurrence_digest(
    scratch: &mut Vec<u8>,
    call_id: &str,
    call_item: &Item,
    call: &ToolCallPart,
    result_item: &Item,
) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"kit-fork-occ-v1:at:");
    hasher.update(call_id.as_bytes());
    hash_value(&mut hasher, scratch, &call_item.id);
    hash_value(&mut hasher, scratch, &call_item.created_at);
    hash_value(&mut hasher, scratch, &call_item.parts);
    hash_value(&mut hasher, scratch, &call.name);
    hash_value(&mut hasher, scratch, &call.input);
    hash_value(&mut hasher, scratch, &result_item.id);
    hash_value(&mut hasher, scratch, &result_item.created_at);
    hasher.finalize().to_hex().to_string()
}

pub(crate) enum ForkBoundarySource<'a> {
    BeforeUserMessage {
        id: &'a str,
        item: &'a Item,
    },
    AfterAgentMessage {
        id: &'a str,
        items: &'a [&'a Item],
    },
    AfterToolCall {
        call_id: &'a str,
        call_item: &'a Item,
        call: &'a ToolCallPart,
        result_item: &'a Item,
    },
}

impl ForkBoundarySource<'_> {
    pub(crate) fn occurrence_digest(&self, scratch: &mut Vec<u8>) -> String {
        match *self {
            Self::BeforeUserMessage { id, item } => user_occurrence_digest(scratch, id, item),
            Self::AfterAgentMessage { id, items } => agent_occurrence_digest(scratch, id, items),
            Self::AfterToolCall {
                call_id,
                call_item,
                call,
                result_item,
            } => tool_occurrence_digest(scratch, call_id, call_item, call, result_item),
        }
    }
}

/// Computes every safe, unambiguous fork boundary in `transcript` in timeline order.
///
/// Boundaries are anchored only to durable persisted identities (`message_id_key`
/// on user/assistant text parts, or `ToolCallPart.id` on completed tool batches).
/// Consecutive assistant items are evaluated as one provider response, before-user
/// cuts exclude contiguous attached prompt `Context` items, recovery-absorbed user
/// directives and interrupted responses are excluded, and detached/repaired tool
/// placeholders never establish completed tool boundaries.
#[cfg(test)]
pub(crate) fn fork_boundaries(
    transcript: &[Item],
    message_id_key: &str,
    is_replayable_part: impl Fn(&Part) -> bool,
) -> Vec<ForkBoundary> {
    let mut hash_scratch = Vec::with_capacity(4096);
    let mut boundaries = Vec::new();
    scan_fork_boundaries(
        transcript,
        message_id_key,
        is_replayable_part,
        None,
        |source, prefix_len, _source_end_idx| {
            let kind = match source {
                ForkBoundarySource::BeforeUserMessage { id, .. } => {
                    ForkBoundaryKind::BeforeUserMessage(id.to_owned())
                }
                ForkBoundarySource::AfterAgentMessage { id, .. } => {
                    ForkBoundaryKind::AfterAgentMessage(id.to_owned())
                }
                ForkBoundarySource::AfterToolCall { call_id, .. } => {
                    ForkBoundaryKind::AfterToolCall(call_id.to_owned())
                }
            };
            boundaries.push(ForkBoundary {
                kind,
                prefix_len,
                occurrence_digest: source.occurrence_digest(&mut hash_scratch),
            });
        },
    );
    boundaries
}

/// Identities that can invalidate a previously scanned prefix. Include even
/// ambiguous and unannounced anchors: they still count against uniqueness.
#[derive(Default)]
pub(crate) struct ForkAppendIndex {
    users_and_groups: HashSet<String>,
    agents: HashSet<String>,
    indexed_len: usize,
    settled: bool,
}

impl ForkAppendIndex {
    /// A new user separates assistant runs. With fresh identities and a settled
    /// prefix, a plain text exchange cannot change any earlier boundary.
    pub(crate) fn visit_append(
        &mut self,
        suffix: &[impl std::borrow::Borrow<Item>],
        base: usize,
        message_id_key: &str,
        mut visit: impl FnMut(ForkBoundarySource<'_>, usize, usize),
    ) -> bool {
        let [user, agent] = suffix else { return false };
        let (user, agent) = (user.borrow(), agent.borrow());
        if !self.settled
            || user.kind != ItemKind::User
            || agent.kind != ItemKind::Assistant
            || !matches!(user.parts.as_slice(), [Part::Text(_)])
            || is_interrupted_assistant(agent)
            || [user, agent].into_iter().any(|item| {
                crate::compaction::is_compaction_summary(item)
                    || crate::protocols::acp::model_switch::is_compact_marker(item)
            })
        {
            return false;
        }
        let [Part::Text(text)] = agent.parts.as_slice() else {
            return false;
        };
        let Some(user_id) = user.metadata.get(message_id_key).and_then(Value::as_str) else {
            return false;
        };
        let Some(agent_id) = text.metadata.get(message_id_key).and_then(Value::as_str) else {
            return false;
        };
        if user_id.is_empty()
            || agent_id.is_empty()
            || self.users_and_groups.contains(user_id)
            || self.agents.contains(agent_id)
        {
            return false;
        }
        self.indexed_len = base + 2;
        self.users_and_groups.insert(user_id.to_owned());
        self.agents.insert(agent_id.to_owned());
        visit(
            ForkBoundarySource::BeforeUserMessage {
                id: user_id,
                item: user,
            },
            base,
            base,
        );
        visit(
            ForkBoundarySource::AfterAgentMessage {
                id: agent_id,
                items: &[agent],
            },
            base + 2,
            base + 1,
        );
        true
    }
}

/// Scans every safe, unambiguous fork boundary in `transcript` in timeline order,
/// invoking `visit(source, prefix_len, source_end_idx)` without computing digests
/// up front so callers can hash selectively or reuse cached prefix digests.
pub(crate) fn scan_fork_boundaries(
    transcript: &[impl std::borrow::Borrow<Item>],
    message_id_key: &str,
    is_replayable_part: impl Fn(&Part) -> bool,
    mut append_index: Option<&mut ForkAppendIndex>,
    mut visit: impl FnMut(ForkBoundarySource<'_>, usize, usize),
) {
    let prompt_group_key = crate::protocols::acp::v2::identity::PROMPT_GROUP_KEY;
    let mut active = Vec::with_capacity(transcript.len());
    for (idx, item) in transcript.iter().enumerate() {
        if !crate::protocols::acp::model_switch::is_compact_marker(item.borrow()) {
            active.push(idx);
        }
    }

    // On append-only fallback (e.g. a resource prompt), the full scan still
    // counts every occurrence, but only the suffix can add new identities.
    let indexed_len = append_index
        .as_ref()
        .map_or(usize::MAX, |index| index.indexed_len);
    // Pass 1: count entity identities across the transcript to reject ambiguous
    // anchors without letting a later duplicate tool ID taint an earlier prefix.
    let approx_turns = active.len() / 4;
    let mut user_id_counts: HashMap<&str, u32> = HashMap::with_capacity(approx_turns);
    let mut prompt_group_counts: HashMap<&str, u32> = HashMap::new();
    let mut agent_id_runs: HashMap<&str, u32> = HashMap::with_capacity(approx_turns);
    // (call_count, result_count) per tool call ID.
    let mut tool_id_counts: HashMap<&str, (u32, u32)> = HashMap::with_capacity(approx_turns);
    let mut seen_agent_ids: HashSet<&str> = HashSet::new();

    let mut pos = 0;
    while pos < active.len() {
        let item = transcript[active[pos]].borrow();
        match item.kind {
            ItemKind::User if !crate::compaction::is_compaction_summary(item) => {
                if let Some(id) = item
                    .metadata
                    .get(message_id_key)
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                {
                    if active[pos] >= indexed_len
                        && let Some(index) = &mut append_index
                        && !index.users_and_groups.contains(id)
                    {
                        index.users_and_groups.insert(id.to_owned());
                    }
                    *user_id_counts.entry(id).or_default() += 1;
                }
                pos += 1;
            }
            ItemKind::Context => {
                if let Some(group) = item
                    .metadata
                    .get(prompt_group_key)
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                {
                    if active[pos] >= indexed_len
                        && let Some(index) = &mut append_index
                        && !index.users_and_groups.contains(group)
                    {
                        index.users_and_groups.insert(group.to_owned());
                    }
                    *prompt_group_counts.entry(group).or_default() += 1;
                }
                pos += 1;
            }
            ItemKind::Assistant => {
                let mut first_agent_id: Option<&str> = None;
                seen_agent_ids.clear();
                while pos < active.len()
                    && transcript[active[pos]].borrow().kind == ItemKind::Assistant
                {
                    let run_item = transcript[active[pos]].borrow();
                    for part in &run_item.parts {
                        match part {
                            Part::Text(text) if is_replayable_part(part) => {
                                if let Some(id) = text
                                    .metadata
                                    .get(message_id_key)
                                    .and_then(Value::as_str)
                                    .filter(|id| !id.is_empty())
                                {
                                    if active[pos] >= indexed_len
                                        && let Some(index) = &mut append_index
                                        && !index.agents.contains(id)
                                    {
                                        index.agents.insert(id.to_owned());
                                    }
                                    match first_agent_id {
                                        None => first_agent_id = Some(id),
                                        Some(first) if first == id => {}
                                        Some(first) => {
                                            if seen_agent_ids.is_empty() {
                                                seen_agent_ids.insert(first);
                                            }
                                            seen_agent_ids.insert(id);
                                        }
                                    }
                                }
                            }
                            Part::ToolCall(call) if !call.id.0.is_empty() => {
                                tool_id_counts.entry(call.id.as_str()).or_default().0 += 1;
                            }
                            _ => {}
                        }
                    }
                    pos += 1;
                }
                if !seen_agent_ids.is_empty() {
                    for id in seen_agent_ids.drain() {
                        *agent_id_runs.entry(id).or_default() += 1;
                    }
                } else if let Some(id) = first_agent_id {
                    *agent_id_runs.entry(id).or_default() += 1;
                }
            }
            ItemKind::Tool => {
                for part in &item.parts {
                    if let Part::ToolResult(result) = part
                        && !result.call_id.0.is_empty()
                    {
                        tool_id_counts.entry(result.call_id.as_str()).or_default().1 += 1;
                    }
                }
                pos += 1;
            }
            _ => {
                pos += 1;
            }
        }
    }

    // Pass 2: walk timeline by complete provider responses and tool batches.
    let mut open_calls: HashSet<&str> = HashSet::new();
    let mut pending_detached_calls: HashSet<&str> = HashSet::new();
    let mut absorbed_user_ids: HashSet<&str> = HashSet::new();
    let mut batch_calls: HashMap<&str, (usize, &ToolCallPart)> = HashMap::new();
    let mut batch_last_displayed_call: Option<&str> = None;
    let mut batch_had_synthetic_result = false;
    let mut prefix_tainted = false;
    let mut calls: Vec<(usize, &ToolCallPart)> = Vec::new();
    let mut run_items: Vec<&Item> = Vec::new();

    let mut pos = 0;
    while pos < active.len() {
        let idx = active[pos];
        let item = transcript[idx].borrow();

        if crate::compaction::is_compaction_summary(item) {
            if let Some(ids) = item
                .metadata
                .get(crate::compaction::COMPACTION_ABSORBED_USERS_METADATA_KEY)
                .and_then(Value::as_array)
            {
                for id in ids.iter().filter_map(Value::as_str) {
                    if !id.is_empty() {
                        if idx >= indexed_len
                            && let Some(index) = &mut append_index
                            && !index.users_and_groups.contains(id)
                        {
                            index.users_and_groups.insert(id.to_owned());
                        }
                        absorbed_user_ids.insert(id);
                    }
                }
            }
            pos += 1;
            continue;
        }

        match item.kind {
            ItemKind::User => {
                if !open_calls.is_empty() {
                    prefix_tainted = true;
                }
                if !prefix_tainted
                    && open_calls.is_empty()
                    && pending_detached_calls.is_empty()
                    && item.parts.iter().any(&is_replayable_part)
                    && let Some(id) = item
                        .metadata
                        .get(message_id_key)
                        .and_then(Value::as_str)
                        .filter(|id| {
                            !id.is_empty()
                                && user_id_counts.get(*id) == Some(&1)
                                && !absorbed_user_ids.contains(*id)
                        })
                {
                    let mut group_start = pos;
                    while group_start > 0 {
                        let prev = transcript[active[group_start - 1]].borrow();
                        if prev.kind == ItemKind::Context
                            && prev.metadata.get(prompt_group_key).and_then(Value::as_str)
                                == Some(id)
                        {
                            group_start -= 1;
                        } else {
                            break;
                        }
                    }
                    let contiguous_context = pos - group_start;
                    let total_context = prompt_group_counts.get(id).copied().unwrap_or(0) as usize;
                    if contiguous_context == total_context && group_start > 0 {
                        visit(
                            ForkBoundarySource::BeforeUserMessage { id, item },
                            active[group_start],
                            idx,
                        );
                    }
                }
                pos += 1;
            }
            ItemKind::Assistant => {
                calls.clear();
                run_items.clear();
                let mut last_text_id: Option<&str> = None;
                let mut run_interrupted = false;
                while pos < active.len()
                    && transcript[active[pos]].borrow().kind == ItemKind::Assistant
                {
                    let run_idx = active[pos];
                    let run_item = transcript[run_idx].borrow();
                    run_items.push(run_item);
                    if is_interrupted_assistant(run_item) {
                        run_interrupted = true;
                    }
                    for part in &run_item.parts {
                        match part {
                            Part::ToolCall(call) => calls.push((run_idx, call)),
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
                    pos += 1;
                }
                let run_end_idx = active[pos - 1];
                if !calls.is_empty() {
                    if !open_calls.is_empty() {
                        prefix_tainted = true;
                    }
                    batch_calls.clear();
                    batch_last_displayed_call = None;
                    batch_had_synthetic_result = false;
                    for (call_item_idx, call) in calls.drain(..) {
                        let call_id = call.id.as_str();
                        if call_id.is_empty() || !open_calls.insert(call_id) {
                            prefix_tainted = true;
                        } else {
                            batch_calls.insert(call_id, (call_item_idx, call));
                            batch_last_displayed_call = Some(call_id);
                        }
                    }
                } else if !prefix_tainted
                    && open_calls.is_empty()
                    && pending_detached_calls.is_empty()
                    && !run_interrupted
                    && let Some(id) = last_text_id
                    && agent_id_runs.get(id) == Some(&1)
                {
                    visit(
                        ForkBoundarySource::AfterAgentMessage {
                            id,
                            items: &run_items,
                        },
                        run_end_idx + 1,
                        run_end_idx,
                    );
                }
            }
            ItemKind::Tool => {
                let mut answered_any = false;
                for part in &item.parts {
                    if let Part::ToolResult(result) = part {
                        let call_id = result.call_id.as_str();
                        if open_calls.remove(call_id) {
                            answered_any = true;
                            if is_repaired_tool_result(result) {
                                batch_had_synthetic_result = true;
                            } else if is_detach_placeholder(result) {
                                batch_had_synthetic_result = true;
                                pending_detached_calls.insert(call_id);
                            }
                        } else {
                            prefix_tainted = true;
                        }
                    }
                }
                if answered_any
                    && open_calls.is_empty()
                    && pending_detached_calls.is_empty()
                    && !batch_had_synthetic_result
                    && !prefix_tainted
                    && let Some(anchor_id) = batch_last_displayed_call
                    && tool_id_counts.get(anchor_id) == Some(&(1, 1))
                    && let Some(&(call_item_idx, call)) = batch_calls.get(anchor_id)
                {
                    visit(
                        ForkBoundarySource::AfterToolCall {
                            call_id: anchor_id,
                            call_item: transcript[call_item_idx].borrow(),
                            call,
                            result_item: item,
                        },
                        idx + 1,
                        idx,
                    );
                }
                pos += 1;
            }
            ItemKind::Notification => {
                if matches!(item.parts.first(), Some(Part::Text(text)) if text.text.starts_with("Background tool results: "))
                {
                    for part in &item.parts {
                        if let Part::Structured(structured) = part
                            && let Some(call_id) =
                                structured.value.get("call_id").and_then(Value::as_str)
                        {
                            pending_detached_calls.remove(call_id);
                        }
                    }
                }
                pos += 1;
            }
            ItemKind::System | ItemKind::Developer | ItemKind::Context => {
                pos += 1;
            }
        }
    }
    if let Some(index) = append_index {
        index.indexed_len = transcript.len();
        index.settled = !active.is_empty()
            && !prefix_tainted
            && open_calls.is_empty()
            && pending_detached_calls.is_empty();
    }
}

/// Reports whether any tool call in `transcript` is still unanswered.
#[must_use]
pub fn has_unanswered_tool_calls(transcript: &[Item]) -> bool {
    let answered = answered_calls(transcript);
    transcript
        .iter()
        .flat_map(|item| &item.parts)
        .any(|part| match part {
            Part::ToolCall(call) => !answered.contains(call.id.as_str()),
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
            Part::ToolResult(result) => Some(result.call_id.as_str()),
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
        assert_eq!(repaired.call_id.as_str(), "call-1");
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
        let replayable =
            |part: &Part| matches!(part, Part::Text(_) | Part::Media(_) | Part::File(_));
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
        let cuts_of = |items: &[Item]| -> Vec<(ForkBoundaryKind, usize)> {
            fork_boundaries(items, KEY, replayable)
                .into_iter()
                .map(|b| (b.kind, b.prefix_len))
                .collect()
        };

        // Multi-item OpenAI Responses style: text preamble + separate call items + results.
        let multi_item = vec![
            Item::text(ItemKind::System, "system"),
            agent("Checking", "msg"),
            call("A"),
            call("B"),
            result("A"),
            result("B"),
            agent("Done", "final"),
        ];
        let multi_cuts = cuts_of(&multi_item);
        assert!(!multi_cuts.contains(&(ForkBoundaryKind::AfterAgentMessage("msg".into()), 2)));
        assert!(multi_cuts.contains(&(ForkBoundaryKind::AfterToolCall("B".into()), 6)));
        assert!(multi_cuts.contains(&(ForkBoundaryKind::AfterAgentMessage("final".into()), 7)));

        // Text split by a reasoning item inside one provider response stays one reply,
        // while interrupted assistant responses are excluded.
        let reasoning_item = Item::new(
            ItemKind::Assistant,
            vec![Part::Reasoning(agentkit_core::ReasoningPart::summary(
                "thinking",
            ))],
        );
        let mut interrupted = agent("partial", "interrupted-msg");
        interrupted
            .metadata
            .insert(INTERRUPTED_METADATA_KEY.into(), Value::Bool(true));
        let split_reply = vec![
            Item::text(ItemKind::System, "system"),
            agent("part 1", "reply"),
            reasoning_item,
            agent("part 2", "reply"),
            user("next", "u2"),
            interrupted,
        ];
        assert_eq!(
            cuts_of(&split_reply),
            vec![
                (ForkBoundaryKind::AfterAgentMessage("reply".into()), 4),
                (ForkBoundaryKind::BeforeUserMessage("u2".into()), 4),
            ]
        );

        // Prompt group with attached Context items cuts before the first Context item,
        // and a split group suppresses the before-user cursor.
        let mut attached_ctx = Item::text(ItemKind::Context, "file contents");
        attached_ctx.metadata.insert(
            crate::protocols::acp::v2::identity::PROMPT_GROUP_KEY.into(),
            json!("u-attached"),
        );
        let attached_prompt = vec![
            Item::text(ItemKind::System, "system"),
            attached_ctx.clone(),
            user("Review this", "u-attached"),
        ];
        assert_eq!(
            cuts_of(&attached_prompt),
            vec![(ForkBoundaryKind::BeforeUserMessage("u-attached".into()), 1)]
        );
        let split_prompt = vec![
            Item::text(ItemKind::System, "system"),
            attached_ctx,
            agent("other", "a-between"),
            user("Review this", "u-attached"),
        ];
        assert!(
            !cuts_of(&split_prompt)
                .iter()
                .any(|(kind, _)| *kind == ForkBoundaryKind::BeforeUserMessage("u-attached".into()))
        );

        // Recovery compaction summary absorbing a user directive suppresses its before-user cursor
        // even when a continuation copy of the directive survives after the summary.
        let mut summary = Item::text(
            ItemKind::User,
            "<compaction-summary>...</compaction-summary>",
        );
        summary.metadata.insert(
            crate::compaction::COMPACTION_SUMMARY_METADATA_KEY.into(),
            Value::Bool(true),
        );
        summary.metadata.insert(
            crate::compaction::COMPACTION_ABSORBED_USERS_METADATA_KEY.into(),
            json!(["u-absorbed"]),
        );
        let retained_copy = user("Original request", "u-absorbed");
        let recovery_items = vec![
            Item::text(ItemKind::System, "system"),
            summary,
            retained_copy,
            agent("Continuing", "a-cont"),
        ];
        assert!(!cuts_of(&recovery_items).iter().any(|(kind, _)| {
            *kind == ForkBoundaryKind::BeforeUserMessage("u-absorbed".into())
        }));
        assert!(
            cuts_of(&recovery_items)
                .contains(&(ForkBoundaryKind::AfterAgentMessage("a-cont".into()), 4))
        );

        // Detached tool placeholders and repaired results never establish completed tool
        // boundaries, and cuts while detached work is still pending are rejected.
        let detach_placeholder = Item::new(
            ItemKind::Tool,
            vec![Part::ToolResult(ToolResultPart::success(
                "job",
                ToolOutput::text(
                    "Tool compose is now running in the background. The result will be delivered when it completes.",
                ),
            ))],
        );
        let terminal_notification = Item::new(
            ItemKind::Notification,
            vec![
                Part::text("Background tool results: 1 total, 0 failed, 0 with metadata."),
                Part::structured(json!({
                    "call_id": "job",
                    "output": { "Text": "done" },
                    "is_error": false,
                    "metadata": {}
                })),
            ],
        );
        let detached_items = vec![
            Item::text(ItemKind::System, "system"),
            call("job"),
            detach_placeholder,
            agent("Still waiting", "waiting"),
            terminal_notification,
            agent("All done", "done"),
        ];
        let detached_cuts = cuts_of(&detached_items);
        assert!(!detached_cuts.iter().any(|(_, len)| (3..5).contains(len)));
        assert!(detached_cuts.contains(&(ForkBoundaryKind::AfterAgentMessage("done".into()), 6)));

        let mut repaired_transcript = vec![Item::text(ItemKind::System, "system"), call("lost")];
        repair_unanswered_tool_calls(&mut repaired_transcript);
        assert!(
            !cuts_of(&repaired_transcript)
                .iter()
                .any(|(kind, _)| matches!(kind, ForkBoundaryKind::AfterToolCall(_)))
        );

        // Out-of-order tool results anchor to the last displayed call while cutting after the final result.
        let out_of_order = vec![
            Item::text(ItemKind::System, "system"),
            Item::new(
                ItemKind::Assistant,
                vec![
                    Part::ToolCall(ToolCallPart::new("A", "compose", json!({}))),
                    Part::ToolCall(ToolCallPart::new("B", "compose", json!({}))),
                ],
            ),
            result("B"),
            result("A"),
        ];
        assert_eq!(
            cuts_of(&out_of_order),
            vec![(ForkBoundaryKind::AfterToolCall("B".into()), 4)]
        );

        // A later reused tool ID does not invalidate unrelated earlier cuts.
        let reused_tool = vec![
            Item::text(ItemKind::System, "system"),
            call("A"),
            result("A"),
            agent("Done", "reply"),
            user("Again", "u2"),
            call("A"),
            result("A"),
        ];
        assert_eq!(
            cuts_of(&reused_tool),
            vec![
                (ForkBoundaryKind::AfterAgentMessage("reply".into()), 4),
                (ForkBoundaryKind::BeforeUserMessage("u2".into()), 4),
            ]
        );

        // Leading user without preceding system item cannot produce an empty prefix.
        let no_system = vec![user("only", "u0")];
        assert!(cuts_of(&no_system).is_empty());

        // Duplicate user IDs are excluded as ambiguous.
        let dup_user = vec![
            Item::text(ItemKind::System, "system"),
            user("first", "dup"),
            agent("ok", "a1"),
            user("second", "dup"),
        ];
        assert_eq!(
            cuts_of(&dup_user),
            vec![(ForkBoundaryKind::AfterAgentMessage("a1".into()), 3)]
        );

        // Orphan tool results taint subsequent boundaries.
        let orphan_tool = vec![
            Item::text(ItemKind::System, "system"),
            user("first", "u1"),
            result("orphan"),
            user("second", "u2"),
        ];
        assert_eq!(
            cuts_of(&orphan_tool),
            vec![(ForkBoundaryKind::BeforeUserMessage("u1".into()), 1)]
        );
    }
}
