#[tokio::test]
async fn confirmed_tool_call_still_precedes_finished() {
    let model = identity::Adapter {
        enabled: true,
        inner: TestAdapter {
            outcome: TestOutcome::ToolThenContent,
            turns: Arc::default(),
            interrupt: None,
        },
    };
    let mut session = model
        .start_session(SessionConfig::new("tools").with_response_attempt_supersession())
        .await
        .unwrap();
    let mut turn = session
        .begin_turn(
            TurnRequest {
                session_id: SessionId::new("tools"),
                turn_id: agentkit_core::TurnId::new("turn"),
                transcript: vec![],
                available_tools: Default::default(),
                cache: None,
                metadata: MetadataMap::new(),
            },
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(turn.next_event(None).await.unwrap(), Some(ModelTurnEvent::ToolCall(call)) if call.id.to_string() == "boundary-call")
    );
    assert!(
        matches!(turn.next_event(None).await.unwrap(), Some(ModelTurnEvent::Finished(result)) if result.finish_reason == FinishReason::ToolCall)
    );
}

struct Model(bool, bool);
struct Session(bool, bool);
struct Turn(VecDeque<ModelTurnEvent>, bool);
impl ModelAdapter for Model {
    type Session = Session;
    async fn start_session(&self, _: SessionConfig) -> Result<Session, LoopError> {
        Ok(Session(self.0, self.1))
    }
}
impl ModelSession for Session {
    type Turn = Turn;
    async fn begin_turn(
        &mut self,
        _: TurnRequest,
        _: Option<&TurnCancellation>,
    ) -> Result<Turn, LoopError> {
        let mut events = VecDeque::new();
        let mut parts = Vec::new();
        for attempt in 0..=usize::from(self.0) {
            if attempt > 0 {
                events.push_back(ModelTurnEvent::ToolCall(agentkit_core::ToolCallPart::new(
                    "discarded",
                    "compose",
                    json!({"script": "return 1"}),
                )));
                events.push_back(ModelTurnEvent::ResponseAttemptSuperseded);
                parts.clear();
            }
            for (index, (kind, text)) in [
                (PartKind::Reasoning, "first thought"),
                (PartKind::Reasoning, "second thought"),
                (PartKind::Text, "answer"),
                (PartKind::Reasoning, "third thought"),
                (PartKind::Text, " continued"),
            ]
            .into_iter()
            .enumerate()
            {
                let part_id = PartId::new(format!("part-{index}"));
                let part = if kind == PartKind::Text {
                    Part::text(text)
                } else {
                    Part::Reasoning(agentkit_core::ReasoningPart::summary(text))
                };
                events.push_back(ModelTurnEvent::Delta(Delta::BeginPart {
                    part_id: part_id.clone(),
                    kind,
                }));
                events.push_back(ModelTurnEvent::Delta(Delta::AppendText {
                    part_id,
                    chunk: text.into(),
                }));
                events.push_back(ModelTurnEvent::Delta(Delta::CommitPart {
                    part: Box::new(part.clone()),
                }));
                parts.push(part);
            }
        }
        // Responses emits separate summary-index streams, then aggregates the
        // first two into one final reasoning item before a subsequent item.
        let mut aggregated = agentkit_core::ReasoningPart::summary("first thought\nsecond thought");
        aggregated
            .metadata
            .insert("provider.continuation".into(), json!("opaque-token"));
        parts.splice(0..2, [Part::Reasoning(aggregated)]);
        events.push_back(ModelTurnEvent::Finished(Box::new(ModelTurnResult {
            finish_reason: FinishReason::Completed,
            output_items: parts
                .into_iter()
                .map(|part| Item::new(ItemKind::Assistant, vec![part]).into())
                .collect(),
            usage: None,
            metadata: MetadataMap::new(),
            model: None,
            response_id: None,
        })));
        if self.1 {
            events.pop_back();
        }
        Ok(Turn(events, self.1))
    }
}
impl ModelTurn for Turn {
    async fn next_event(
        &mut self,
        _: Option<&TurnCancellation>,
    ) -> Result<Option<ModelTurnEvent>, LoopError> {
        match self.0.pop_front() {
            None if self.1 => Err(LoopError::Cancelled),
            event => Ok(event),
        }
    }
}

#[tokio::test]
async fn cold_restore_preserves_live_user_agent_and_separate_thought_ids() {
    for (replacement, cancelled) in [(false, false), (true, false), (false, true), (true, true)] {
        let root = tempfile::tempdir().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let session_id = wire::SessionId::new("persisted-identity");
        let loop_id = SessionId::new("persisted-identity");
        let recording = RecordingSink::default();
        {
            let opened = crate::session::open_in(
                root.path(),
                directory.path(),
                "persisted-identity",
                false,
                false,
                vec![Item::text(ItemKind::System, "test system")],
            )
            .unwrap();
            let sink = ResponseReplacementSink::new(recording.clone());
            let integration = AcpIntegration::default();
            let _handle = integration
                .bind_session(AcpSessionBinding::new(
                    session_id.clone(),
                    loop_id.clone(),
                    sink.clone(),
                ))
                .unwrap();
            let activity = native_activity(session_id.clone(), sink.clone());
            let observer = ResponseReplacementObserver::new(
                integration.clone(),
                sink.clone(),
                session_id.clone(),
                activity,
            );
            let mut driver = Agent::builder()
                .model(identity::Adapter {
                    inner: Model(replacement, cancelled),
                    enabled: true,
                })
                .observer(observer)
                .cancellation(_handle.cancellation_handle())
                .transcript_observer(opened.observer)
                .transcript(opened.transcript)
                .build()
                .unwrap()
                .start(SessionConfig::new(loop_id).with_response_attempt_supersession())
                .await
                .unwrap();
            let mut input = vec![Item::text(ItemKind::User, "question")];
            let user_id = identity::stamp_user(&mut input);
            driver.submit_input(input).unwrap();
            integration.begin_prompt(&session_id).unwrap();
            sink.update(wire::UpdateSessionNotification::new(
                session_id.clone(),
                wire::SessionUpdate::UserMessage(wire::UserMessage::new(user_id).content(vec![
                    wire::ContentBlock::Text(wire::TextContent::new("question")),
                ])),
            ))
            .unwrap();
            while !matches!(driver.next().await.unwrap(), LoopStep::Finished(_)) {}
        }
        // No driver, binding, adapter or writer survives the reopen.
        let restored = crate::session::open_in(
            root.path(),
            directory.path(),
            "persisted-identity",
            true,
            false,
            vec![],
        )
        .unwrap();
        let replay = transcript_replay(&session_id, &restored.transcript);
        let mut live_ids = Vec::new();
        let mut live_content = HashMap::new();
        let mut interrupted = Vec::new();
        for notification in recording.updates.lock().unwrap().iter() {
            let id = match &notification.update {
                wire::SessionUpdate::ToolCallUpdate(_) => {
                    panic!("discarded attempt published a tool")
                }
                wire::SessionUpdate::AgentMessage(m) => {
                    assert!(m.content.value().is_some_and(Vec::is_empty));
                    assert!(live_content.remove(&m.message_id).is_some());
                    continue;
                }
                wire::SessionUpdate::AgentThought(m) => {
                    assert!(m.content.value().is_some_and(Vec::is_empty));
                    assert!(live_content.remove(&m.message_id).is_some());
                    continue;
                }
                wire::SessionUpdate::Notice(n) if n.title == "Response interrupted" => {
                    assert!(replacement && interrupted.is_empty());
                    assert_eq!(live_ids.len(), 5);
                    interrupted = live_ids.split_off(1);
                    assert!(interrupted.iter().all(|id| !live_content.contains_key(id)));
                    continue;
                }
                wire::SessionUpdate::UserMessage(m) => {
                    if let MaybeUndefined::Value(content) = &m.content {
                        live_content.insert(m.message_id.clone(), content.clone());
                    }
                    &m.message_id
                }
                wire::SessionUpdate::AgentMessageChunk(m)
                | wire::SessionUpdate::AgentThoughtChunk(m) => {
                    live_content
                        .entry(m.message_id.clone())
                        .or_default()
                        .push(m.content.clone());
                    &m.message_id
                }
                _ => continue,
            };
            assert!(!interrupted.contains(id));
            if !live_ids.contains(id) {
                live_ids.push(id.clone());
            }
        }
        assert_eq!(!interrupted.is_empty(), replacement);
        let replay_ids = replay
            .iter()
            .filter_map(|notification| match &notification.update {
                wire::SessionUpdate::UserMessage(m) => Some(m.message_id.clone()),
                wire::SessionUpdate::AgentMessage(m) => Some(m.message_id.clone()),
                wire::SessionUpdate::AgentThought(m) => Some(m.message_id.clone()),
                _ => None,
            })
            .collect::<Vec<_>>();
        for notification in &replay {
            let (id, content) = match &notification.update {
                wire::SessionUpdate::UserMessage(m) => (&m.message_id, &m.content),
                wire::SessionUpdate::AgentMessage(m) => (&m.message_id, &m.content),
                wire::SessionUpdate::AgentThought(m) => (&m.message_id, &m.content),
                _ => continue,
            };
            let MaybeUndefined::Value(content) = content else {
                panic!("missing replay content");
            };
            // Cancellation may combine adjacent text deltas into one text part.
            let text = |blocks: &[wire::ContentBlock]| {
                blocks
                    .iter()
                    .map(|block| match block {
                        wire::ContentBlock::Text(text) => text.text.as_str(),
                        _ => panic!("unexpected content"),
                    })
                    .collect::<String>()
            };
            assert_eq!(text(content), text(&live_content[id]));
        }
        assert_eq!(live_ids.len(), 5);
        if !cancelled {
            let reasoning = restored
                .transcript
                .iter()
                .flat_map(|item| &item.parts)
                .find_map(|part| match part {
                    Part::Reasoning(reasoning) => Some(reasoning),
                    _ => None,
                })
                .unwrap();
            assert_eq!(
                reasoning.summary.as_deref(),
                Some("first thought\nsecond thought")
            );
            assert_eq!(
                reasoning.metadata["provider.continuation"],
                json!("opaque-token")
            );
        }
        assert_eq!(
            replay_ids, live_ids,
            "replacement={replacement}, cancelled={cancelled}"
        );
    }
}

#[test]
fn legacy_replay_ignores_malformed_optional_identity_metadata() {
    let session_id = wire::SessionId::new("legacy");
    let legacy = vec![
        Item::text(ItemKind::User, "question"),
        Item::text(ItemKind::Assistant, "answer"),
    ];
    let mut malformed = legacy.clone();
    malformed[0]
        .metadata
        .insert(identity::KEY.into(), json!(42));
    if let Part::Text(text) = &mut malformed[1].parts[0] {
        text.metadata
            .insert(identity::KEY.into(), json!({"unexpected": true}));
    }
    assert_eq!(
        serde_json::to_value(transcript_replay(&session_id, &legacy)).unwrap(),
        serde_json::to_value(transcript_replay(&session_id, &malformed)).unwrap()
    );
}
