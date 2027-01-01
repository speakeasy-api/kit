//! Execution policies are independent of the model's reasoning effort.
use std::{
    collections::HashSet,
    sync::{Arc, Weak},
};

use agentkit_core::{FinishReason, Item, ItemKind, Part, ToolOutput, ToolResultPart};
use agentkit_loop::{LoopError, LoopStep, ModelTurnEvent, TurnRequest, TurnResult};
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
    run subagent calls in parallel through compose. Give each agent a bounded assignment and \
    disjoint write ownership. Work on the critical path yourself. Use an independent reviewer for \
    consequential changes, verify the evidence, reconcile disagreements, and synthesize one answer. \
    Handle simple or tightly coupled tasks directly. Respect user limits on delegation.";
const PERSISTENT: &str = "Complete and verify the assignment within the user's instructions. \
    Exercise judgment about implementation and scope. Report the outcome of the entire assignment, \
    including any unresolved problem, in one short factual line. If the user requested an answer \
    or other deliverable in chat, provide it below that line.";

// AgentKit 0.12 adds no metadata in append_detach_placeholder. Only
// compose can detach, and its ordinary successful results are structured.
// Match the synthetic result shape AND its outstanding call, never a log line.
pub(crate) fn detached_results(
    items: &mut [Arc<Item>],
) -> impl Iterator<Item = &mut ToolResultPart> {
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
        let [Part::ToolResult(result)] = item.parts.as_slice() else {
            return None;
        };
        if !compose.remove(&result.call_id)
            || result.is_error
            || !result.metadata.is_empty()
            || !matches!(&result.output, ToolOutput::Text(text) if text == PLACEHOLDER)
        {
            return None;
        }
        match Arc::make_mut(item).parts.as_mut_slice() {
            [Part::ToolResult(result)] => Some(result),
            _ => None,
        }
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

/// A worker owns its tool, truncation and detached-result continuations.
/// The live preference governs only the next assignment.
#[derive(Default)]
pub(crate) struct Assignment {
    active: bool,
    outcome: String,
    truncated: bool,
    in_body: bool,
}

impl Assignment {
    pub(crate) fn restart_worker(&mut self) {
        *self = Self {
            active: true,
            ..Self::default()
        };
    }

    pub(crate) fn step<'a>(
        &'a mut self,
        allowed: bool,
        drive: impl Future<Output = Result<LoopStep, LoopError>> + Send + 'a,
    ) -> impl Future<Output = Result<LoopStep, LoopError>> {
        // A steer during an assignment belongs to its worker, not discovery.
        let step = crate::compaction::pursuit::step(allowed && !self.active, drive);
        async move {
            let (result, worker) = WORKER_REQUEST
                .scope(std::cell::Cell::new(self.active), async move {
                    let result = step.await;
                    (result, WORKER_REQUEST.with(std::cell::Cell::get))
                })
                .await;
            self.active = worker;
            if let Ok(LoopStep::Finished(turn)) = &result {
                self.active |=
                    turn.metadata.get(PERSISTENT_KEY).and_then(|v| v.as_bool()) == Some(true);
                if self.active
                    && matches!(
                        turn.finish_reason,
                        FinishReason::Completed | FinishReason::MaxTokens
                    )
                {
                    self.record(turn);
                }
            }
            result
        }
    }

    pub(crate) fn can_probe_detached(&self, error: &LoopError) -> bool {
        use agentkit_loop::{ProviderFailureReason as Reason, inference::StopReason};

        self.active
            && match error {
                LoopError::ProviderFailure(failure) => {
                    failure.reason == Reason::Protocol
                        || (failure.reason == Reason::Stopped(StopReason::OutputIrrevocable)
                            && failure.last_attempt_reason == Some(Reason::Protocol))
                }
                // The completions adapter still flattens its protocol errors.
                LoopError::Provider(message) => message.starts_with("protocol error:"),
                _ => false,
            }
    }

    fn record(&mut self, turn: &TurnResult) {
        // The worker's first line is its outcome. The remaining answer goes
        // to the user, not the next selector. Either may span truncations.
        const LIMIT: usize = 512;
        let mut continuing = self.truncated;
        for text in turn
            .items
            .iter()
            .filter(|item| item.kind == ItemKind::Assistant)
            .flat_map(|item| &item.parts)
            .filter_map(|part| match part {
                Part::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
        {
            if self.in_body {
                break;
            }
            let text = if continuing { text } else { text.trim_start() };
            if text.is_empty() {
                continue;
            }
            let line = if let Some((line, _)) = text.split_once('\n') {
                self.in_body = true;
                line
            } else {
                text
            };
            if !continuing && !self.outcome.is_empty() {
                self.outcome.push(' ');
            }
            self.outcome.push_str(line);
            if self.outcome.len() > LIMIT {
                const OMITTED: &str = "…";
                let keep = (LIMIT - OMITTED.len()) / 2;
                let start = self.outcome.floor_char_boundary(keep);
                let end = self.outcome.ceil_char_boundary(self.outcome.len() - keep);
                self.outcome.replace_range(start..end, OMITTED);
            }
            continuing = true;
        }
        self.truncated = turn.finish_reason == FinishReason::MaxTokens;
        self.in_body &= self.truncated;
    }

    pub(crate) fn next_input(&self, result: &TurnResult) -> Option<Item> {
        let mut input = crate::compaction::pursuit::next_input(result)?;
        if is_handoff(result) {
            input.parts = vec![Part::text(&self.outcome)];
        }
        Some(input)
    }
}

/// Session-scoped memoization for the mode-augmented system prompt `Arc<Item>`
/// so repeated turns reuse the exact same `Arc` pointer and hit AgentKit's
/// append-only wire-fragment prefix cache.
#[derive(Default)]
pub(crate) struct SystemModeCache {
    source: Option<Weak<Item>>,
    modes: ExecutionModes,
    projected: Option<Arc<Item>>,
}

impl ExecutionModes {
    /// Edit only this inference's copy, never the saved or forked transcript.
    #[cfg(test)]
    pub(crate) fn apply(self, request: &mut TurnRequest) -> FollowUp {
        self.apply_with_cache(request, None)
    }

    pub(crate) fn apply_with_cache(
        mut self,
        request: &mut TurnRequest,
        cache: Option<&mut SystemModeCache>,
    ) -> FollowUp {
        let _ = WORKER_REQUEST.try_with(|worker| {
            self.persistent |= worker.get();
            worker.set(self.persistent);
        });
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
                .push(Item::text(ItemKind::Notification, TRUNCATED).into());
        }
        if self == Self::default() {
            return FollowUp::Off;
        }
        let target_idx = request.transcript.iter().position(|item| {
            item.kind == ItemKind::System
                && item.parts.iter().any(|part| matches!(part, Part::Text(_)))
        });
        if let Some(idx) = target_idx {
            let slot = &mut request.transcript[idx];
            if let Some(cache) = cache.as_ref()
                && cache.modes == self
                && let Some(source) = &cache.source
                && source.strong_count() > 0
                && std::ptr::eq(source.as_ptr(), Arc::as_ptr(slot))
                && let Some(projected) = &cache.projected
            {
                *slot = Arc::clone(projected);
                return self.follow_up();
            }
            let source_weak = Arc::downgrade(slot);
            let instructions = self.instructions();
            if let Some(Part::Text(text)) = Arc::make_mut(slot)
                .parts
                .iter_mut()
                .find(|part| matches!(part, Part::Text(_)))
            {
                text.text.push_str("\n\n");
                text.text.push_str(&instructions);
            }
            if let Some(cache) = cache {
                cache.source = Some(source_weak);
                cache.modes = self;
                cache.projected = Some(Arc::clone(slot));
            }
        } else {
            if let Some(cache) = cache.as_ref()
                && cache.modes == self
                && cache.source.is_none()
                && let Some(projected) = &cache.projected
            {
                request.transcript.insert(0, Arc::clone(projected));
                return self.follow_up();
            }
            let inserted: Arc<Item> = Item::text(ItemKind::System, self.instructions()).into();
            if let Some(cache) = cache {
                cache.source = None;
                cache.modes = self;
                cache.projected = Some(Arc::clone(&inserted));
            }
            request.transcript.insert(0, inserted);
        }
        self.follow_up()
    }

    fn instructions(self) -> String {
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
        instructions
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
        if let Some(event) = event {
            self.stamp_event(event);
        }
    }

    pub(crate) fn stamp_event(self, event: &mut ModelTurnEvent) {
        if let ModelTurnEvent::Finished(result) = event {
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
        FinishReason::Completed => String::new(),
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
#[allow(
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::panic,
    clippy::unwrap_used
)]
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

    #[tokio::test]
    async fn disabled_mode_finishes_truncated_assignment_before_stopping() {
        let mut assignment = Assignment::default();
        let mut request = TurnRequest {
            session_id: "worker".into(),
            turn_id: TurnId::new("test"),
            transcript: vec![Item::text(ItemKind::User, "task").into()],
            available_tools: Arc::default(),
            cache: None,
            metadata: MetadataMap::new(),
        };
        let mut modes = ExecutionModes {
            persistent: true,
            ..Default::default()
        };
        for reason in [FinishReason::MaxTokens, FinishReason::Completed] {
            let step = assignment
                .step(true, async {
                    let follow_up = modes.apply(&mut request);
                    modes.persistent = false;
                    let mut event = Some(ModelTurnEvent::Finished(Box::new(
                        agentkit_loop::ModelTurnResult {
                            model: None,
                            response_id: None,
                            finish_reason: reason.clone(),
                            output_items: Vec::new(),
                            usage: None,
                            metadata: MetadataMap::new(),
                        },
                    )));
                    follow_up.stamp(&mut event);
                    let Some(ModelTurnEvent::Finished(result)) = event else {
                        panic!("missing worker result")
                    };
                    let mut turn = finished(reason);
                    turn.metadata = result.metadata;
                    Ok(LoopStep::Finished(turn))
                })
                .await
                .unwrap();
            let LoopStep::Finished(turn) = step else {
                panic!("expected a model turn")
            };
            request
                .transcript
                .push(assignment.next_input(&turn).unwrap().into());
        }
        assert_eq!(
            request
                .transcript
                .iter()
                .filter_map(|item| pending_handoff(item))
                .count(),
            1
        );
        assert!(modes.apply(&mut request) == FollowUp::Off);
    }

    #[tokio::test]
    async fn assignment_keeps_truncated_blocker_through_silent_completion() {
        let mut assignment = Assignment::default();
        let mut first = finished(FinishReason::MaxTokens);
        first.items.push(
            Item::text(
                ItemKind::Assistant,
                format!("Blocked: {}", "事".repeat(800)),
            )
            .into(),
        );
        let mut second = finished(FinishReason::Completed);
        second
            .items
            .push(Item::text(ItemKind::Assistant, "missing approval").into());
        for turn in [first, second] {
            assignment
                .step(true, async { Ok(LoopStep::Finished(turn)) })
                .await
                .unwrap();
        }
        let silent = finished(FinishReason::Completed);
        assignment.record(&silent);
        let marker = assignment.next_input(&silent).unwrap();
        let outcome = pending_handoff(&marker).unwrap();
        assert!(outcome.starts_with("Blocked:") && outcome.ends_with("missing approval"));
        assert!(outcome.len() <= 512);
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
            Item::text(ItemKind::Assistant, "Known limits: ").into(),
            Item::text(ItemKind::Assistant, "unverified NPCs\nUser-facing details").into(),
        ];
        let mut assignment = Assignment::default();
        assignment.record(&result);
        let marker = assignment.next_input(&result).unwrap();
        assert_eq!(
            pending_handoff(&marker),
            Some("Known limits: unverified NPCs")
        );
        let system = Arc::new(Item::text(ItemKind::System, "base instructions"));
        let mut request = TurnRequest {
            session_id: "test".into(),
            turn_id: TurnId::new("test"),
            transcript: vec![
                Arc::clone(&system),
                legacy.into(),
                marker.into(),
                Item::text(ItemKind::User, "steer").into(),
            ],
            available_tools: Arc::default(),
            cache: None,
            metadata: MetadataMap::new(),
        };
        let modes = ExecutionModes {
            ultra: true,
            persistent: true,
        };
        modes.apply(&mut request);
        assert_eq!(system.parts, vec![Part::text("base instructions")]);
        let text = serde_json::to_string(&request.transcript).unwrap();
        assert!(text.contains("Ultra mode") && text.contains("outcome of the entire assignment"));
        assert!(!text.contains("unverified NPCs"));
        assert!(!request.transcript.iter().any(|item| is_marker(item)));
        assert!(request.available_tools.is_empty());

        // Cached mode application reuses the exact same Arc<Item> pointer across turns.
        let mut mode_cache = SystemModeCache::default();
        let mut turn1 = TurnRequest {
            session_id: "test".into(),
            turn_id: TurnId::new("t1"),
            transcript: vec![Arc::clone(&system), Item::text(ItemKind::User, "hi").into()],
            available_tools: Arc::default(),
            cache: None,
            metadata: MetadataMap::new(),
        };
        let mut turn2 = TurnRequest {
            session_id: "test".into(),
            turn_id: TurnId::new("t2"),
            transcript: vec![Arc::clone(&system), Item::text(ItemKind::User, "hi").into()],
            available_tools: Arc::default(),
            cache: None,
            metadata: MetadataMap::new(),
        };
        modes.apply_with_cache(&mut turn1, Some(&mut mode_cache));
        modes.apply_with_cache(&mut turn2, Some(&mut mode_cache));
        assert!(Arc::ptr_eq(&turn1.transcript[0], &turn2.transcript[0]));

        let truncated = continuation(&finished(FinishReason::MaxTokens)).unwrap();
        assert_eq!(pending_handoff(&truncated), None);
        request.transcript.push(truncated.into());
        ExecutionModes::default().apply(&mut request);
        assert_eq!(
            request.transcript.last().unwrap().parts,
            vec![Part::text(TRUNCATED)]
        );
    }
}
